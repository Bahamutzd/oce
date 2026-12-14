//! 模型连接预热（`OCE_MODEL_WARMUP`，默认关闭）。
//!
//! 服务启动后先探一次，之后距「最近一次查询路径的真实模型请求」与「上次预热」都超过
//! `OCE_MODEL_WARMUP_IDLE_SECS` 时再探：对查询嵌入与重排会先落到的渠道发 `GET …/models`
//! （不推理、不计费、绕过渠道池统计与冷却，见 `oce_providers::WarmTarget`），让连接池里保持一条
//! 已完成 DNS / TCP / TLS（及 HTTP/2 协商）的连接，空闲后的首问不必重新握手。
//! 首次预热同时完成嵌入、重排委托的凭据解析与构造（原本由第一题承担）。预热失败只记日志，
//! 不影响服务启动与检索。

use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tracing::{debug, info, warn};

use crate::runtime::RetrievalRuntime;

pub(crate) struct ModelWarmup {
    runtime: Arc<RetrievalRuntime>,
    idle: Duration,
    stop: Notify,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl ModelWarmup {
    pub(crate) fn new(runtime: Arc<RetrievalRuntime>, idle: Duration) -> Arc<Self> {
        Arc::new(Self {
            runtime,
            idle,
            stop: Notify::new(),
            task: Mutex::new(None),
        })
    }

    pub(crate) fn start(self: &Arc<Self>) {
        let Ok(mut task) = self.task.lock() else {
            return;
        };
        if task.is_some() {
            return;
        }
        let this = Arc::clone(self);
        *task = Some(tokio::spawn(async move { this.run().await }));
    }

    pub(crate) async fn shutdown(&self) {
        let handle = self.task.lock().ok().and_then(|mut t| t.take());
        if let Some(handle) = handle {
            self.stop.notify_one();
            let _ = handle.await;
        }
    }

    async fn run(&self) {
        // 检查间隔取阈值的四分之一（1–15 秒）：连接实际最长空闲约为阈值的 1.25 倍。
        let check = (self.idle / 4).clamp(Duration::from_secs(1), Duration::from_secs(15));
        let mut last_probe: Option<Instant> = None;
        loop {
            let since_probe = last_probe.map(|at| at.elapsed());
            if warm_due(since_probe, oce_providers::query_idle_for(), self.idle) {
                self.warm_once(last_probe.is_none()).await;
                last_probe = Some(Instant::now());
            }
            tokio::select! {
                () = self.stop.notified() => return,
                () = tokio::time::sleep(check) => {}
            }
        }
    }

    /// 探一轮。第一轮（启动时）的结果记 info / warn，之后的例行预热只记 debug，避免空闲时刷日志。
    async fn warm_once(&self, first: bool) {
        let targets = self.runtime.warm_targets().await;
        if targets.is_empty() {
            debug!("没有可预热的模型渠道（未配置或委托尚未就绪）");
            return;
        }
        for outcome in oce_providers::warm_up(targets).await {
            let elapsed_ms = u64::try_from(outcome.elapsed.as_millis()).unwrap_or(u64::MAX);
            match (outcome.status, first) {
                (Some(status), true) => info!(
                    url = %outcome.url,
                    status,
                    version = outcome.version.as_deref().unwrap_or(""),
                    elapsed_ms,
                    "模型连接预热完成"
                ),
                (Some(status), false) => debug!(
                    url = %outcome.url,
                    status,
                    version = outcome.version.as_deref().unwrap_or(""),
                    elapsed_ms,
                    "模型连接预热完成"
                ),
                (None, true) => warn!(
                    url = %outcome.url,
                    error = outcome.error.as_deref().unwrap_or(""),
                    elapsed_ms,
                    "模型连接预热失败"
                ),
                (None, false) => debug!(
                    url = %outcome.url,
                    error = outcome.error.as_deref().unwrap_or(""),
                    elapsed_ms,
                    "模型连接预热失败"
                ),
            }
        }
    }
}

/// 是否该探一次：从没探过（启动）就探；否则距上次预热与上次查询路径请求都满 `idle` 才探。
fn warm_due(since_probe: Option<Duration>, since_query: Option<Duration>, idle: Duration) -> bool {
    match since_probe {
        None => true,
        Some(probe) => probe >= idle && since_query.is_none_or(|query| query >= idle),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn warm_is_due_only_after_both_probe_and_query_went_idle() {
        let idle = Duration::from_secs(45);
        let s = Duration::from_secs;
        assert!(warm_due(None, None, idle), "启动时先探一次");
        assert!(
            warm_due(None, Some(s(1)), idle),
            "启动时即使刚有查询也探（顺带构造委托）"
        );
        assert!(!warm_due(Some(s(10)), None, idle), "刚探过");
        assert!(warm_due(Some(s(45)), None, idle), "一直没有查询");
        assert!(!warm_due(Some(s(60)), Some(s(5)), idle), "查询刚用过连接");
        assert!(warm_due(Some(s(60)), Some(s(50)), idle));
    }
}
