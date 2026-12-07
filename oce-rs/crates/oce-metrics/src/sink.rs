//! 带缓冲的 MetricsSink（对应 Python `SqlMetricsSink`）。
//!
//! 采集侧只做「加锁 push」，绝不阻塞、不报错；后台任务按间隔批量落库，
//! 某类缓冲达到 `flush_max_buffer` 时立即唤醒后台任务。

use std::mem;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use oce_config::MonitoringSettings;
use oce_core::metrics::{
    ApiCallRecord, MetricsSink, ResourceSampleRecord, RetrievalMetricRecord, TokenUsageRecord,
};
use oce_core::reports::MetricsWriter;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

#[derive(Default)]
struct Buffers {
    api_calls: Vec<ApiCallRecord>,
    token_usage: Vec<TokenUsageRecord>,
    resource_samples: Vec<ResourceSampleRecord>,
    retrieval: Vec<RetrievalMetricRecord>,
}

pub struct MetricsSinkService {
    writer: Arc<dyn MetricsWriter>,
    interval: Duration,
    max_buffer: usize,
    buffers: Mutex<Buffers>,
    flush_signal: Notify,
    shutdown_signal: Notify,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl MetricsSinkService {
    pub fn new(writer: Arc<dyn MetricsWriter>, settings: &MonitoringSettings) -> Arc<Self> {
        Arc::new(Self {
            writer,
            interval: Duration::from_secs_f64(settings.flush_interval_seconds.max(0.01)),
            max_buffer: settings.flush_max_buffer.max(1),
            buffers: Mutex::new(Buffers::default()),
            flush_signal: Notify::new(),
            shutdown_signal: Notify::new(),
            task: Mutex::new(None),
        })
    }

    /// 启动后台 flush 任务；重复调用无效。
    pub fn start(self: &Arc<Self>) {
        let Ok(mut task) = self.task.lock() else {
            return;
        };
        if task.is_some() {
            return;
        }
        let this = Arc::clone(self);
        *task = Some(tokio::spawn(async move { this.run().await }));
    }

    /// 停止后台任务并最后 flush 一次。
    pub async fn shutdown(&self) {
        let handle = self.task.lock().ok().and_then(|mut t| t.take());
        if let Some(handle) = handle {
            // notify_one 会保存许可，即使任务当前不在等待也不会丢。
            self.shutdown_signal.notify_one();
            let _ = handle.await;
        }
        self.flush().await;
    }

    async fn run(&self) {
        loop {
            tokio::select! {
                () = tokio::time::sleep(self.interval) => {}
                () = self.flush_signal.notified() => {}
                () = self.shutdown_signal.notified() => return,
            }
            self.flush().await;
        }
    }

    /// 取走全部缓冲并落库；写失败只记日志并丢弃该批。
    pub async fn flush(&self) {
        let batch = match self.buffers.lock() {
            Ok(mut guard) => mem::take(&mut *guard),
            Err(_) => return,
        };
        if !batch.api_calls.is_empty() {
            if let Err(err) = self.writer.write_api_calls(&batch.api_calls).await {
                tracing::warn!(
                    "api_call_metrics 落库失败，丢弃 {} 条: {err}",
                    batch.api_calls.len()
                );
            }
        }
        if !batch.token_usage.is_empty() {
            if let Err(err) = self.writer.write_token_usage(&batch.token_usage).await {
                tracing::warn!(
                    "token_usage_metrics 落库失败，丢弃 {} 条: {err}",
                    batch.token_usage.len()
                );
            }
        }
        if !batch.resource_samples.is_empty() {
            if let Err(err) = self
                .writer
                .write_resource_samples(&batch.resource_samples)
                .await
            {
                tracing::warn!(
                    "resource_samples 落库失败，丢弃 {} 条: {err}",
                    batch.resource_samples.len()
                );
            }
        }
        if !batch.retrieval.is_empty() {
            if let Err(err) = self.writer.write_retrieval(&batch.retrieval).await {
                tracing::warn!(
                    "retrieval_metrics 落库失败，丢弃 {} 条: {err}",
                    batch.retrieval.len()
                );
            }
        }
    }

    /// 入队一条记录。写库长期失败/卡住时缓冲只保留 2 倍上限，超出的新记录直接丢弃，防止内存无界增长。
    fn push<T>(&self, select: impl FnOnce(&mut Buffers) -> &mut Vec<T>, record: T) {
        let Ok(mut guard) = self.buffers.lock() else {
            return;
        };
        let buf = select(&mut guard);
        if buf.len() >= self.max_buffer * 2 {
            return;
        }
        buf.push(record);
        if buf.len() >= self.max_buffer {
            self.flush_signal.notify_one();
        }
    }
}

impl MetricsSink for MetricsSinkService {
    fn record_api_call(&self, record: ApiCallRecord) {
        self.push(|b| &mut b.api_calls, record);
    }

    fn record_token_usage(&self, record: TokenUsageRecord) {
        self.push(|b| &mut b.token_usage, record);
    }

    fn record_resource_sample(&self, record: ResourceSampleRecord) {
        self.push(|b| &mut b.resource_samples, record);
    }

    fn record_retrieval(&self, record: RetrievalMetricRecord) {
        self.push(|b| &mut b.retrieval, record);
    }
}
