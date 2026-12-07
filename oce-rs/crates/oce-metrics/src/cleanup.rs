//! 监控四表过期清理（对应 Python `cleanup.py`）。

use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{Duration as ChronoDuration, Utc};
use oce_config::MonitoringSettings;
use oce_core::reports::MetricsWriter;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

pub struct MonitoringCleaner {
    writer: Arc<dyn MetricsWriter>,
    retention_days: i64,
    interval: Duration,
    shutdown_signal: Notify,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl MonitoringCleaner {
    pub fn new(
        writer: Arc<dyn MetricsWriter>,
        retention_days: i64,
        interval_seconds: f64,
    ) -> Arc<Self> {
        Arc::new(Self {
            writer,
            retention_days,
            interval: Duration::from_secs_f64(interval_seconds.max(0.01)),
            shutdown_signal: Notify::new(),
            task: Mutex::new(None),
        })
    }

    pub fn from_settings(
        writer: Arc<dyn MetricsWriter>,
        settings: &MonitoringSettings,
    ) -> Arc<Self> {
        Self::new(
            writer,
            settings.retention_days,
            settings.cleanup_interval_seconds,
        )
    }

    pub fn start(self: &Arc<Self>) {
        let Ok(mut task) = self.task.lock() else {
            return;
        };
        if task.is_some() {
            return;
        }
        let this = Arc::clone(self);
        *task = Some(tokio::spawn(async move {
            loop {
                tokio::select! {
                    () = tokio::time::sleep(this.interval) => {}
                    () = this.shutdown_signal.notified() => return,
                }
                this.cleanup_once().await;
            }
        }));
    }

    pub async fn shutdown(&self) {
        let handle = self.task.lock().ok().and_then(|mut t| t.take());
        if let Some(handle) = handle {
            self.shutdown_signal.notify_one();
            let _ = handle.await;
        }
    }

    /// 删除早于保留期的监控行并返回删除数；失败只记日志、返回 0。
    pub async fn cleanup_once(&self) -> u64 {
        let cutoff = Utc::now() - ChronoDuration::days(self.retention_days);
        match self.writer.delete_before(cutoff).await {
            Ok(deleted) => {
                if deleted > 0 {
                    tracing::info!("监控清理删除 {deleted} 条过期记录");
                }
                deleted
            }
            Err(err) => {
                tracing::warn!("监控清理失败: {err}");
                0
            }
        }
    }
}
