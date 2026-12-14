//! 模型连接预热（`OCE_MODEL_WARMUP`，默认关闭）。
//!
//! 服务启动后先探一次，之后距「最近一次查询路径的真实模型请求」与「上次预热」都超过
//! `OCE_MODEL_WARMUP_IDLE_SECS` 时再探：对查询嵌入与重排会先落到的渠道所在来源发一个只请求根路径的
//! `GET {scheme}://{host}:{port}/`（不带凭据、不推理、绕过渠道池统计与冷却，见 `oce_providers::WarmTarget`），
//! 让连接池里保持一条已完成 DNS / TCP / TLS 的连接，空闲后的首问不必重新握手；任何 HTTP 响应（含 401 / 404）
//! 都说明连接已建好。
//! 收到 429 时按 `Retry-After`（没有则指数退避）暂停对该来源的预热（`oce_providers::WarmProber`）。
//! 首次预热同时完成嵌入、重排委托的凭据解析与构造（原本由第一题承担）。预热失败只记日志，
//! 不影响服务启动与检索；日志只输出来源（`scheme://host[:port]`）与渠道 ID。
//!
//! 生命周期：后台任务只持有预热来源的弱引用（不把检索运行时留在内存里）；停止信号与整个预热循环
//! （含进行中的一轮探针）在同一个 `select!` 里，`shutdown` 立即生效；没有经 `shutdown` 就被释放时
//! `Drop` 中止后台任务。

use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use async_trait::async_trait;
use oce_providers::{WarmOutcome, WarmProber, WarmTarget};
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tracing::{debug, info, warn};

/// 预热目标的来源（生产实现是检索运行时：查询嵌入与当前重排器的首选渠道）。
#[async_trait]
pub(crate) trait WarmSource: Send + Sync {
    async fn warm_targets(&self) -> Vec<WarmTarget>;
}

pub(crate) struct ModelWarmup {
    source: Weak<dyn WarmSource>,
    idle: Duration,
    stop: Arc<Notify>,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl ModelWarmup {
    pub(crate) fn new(source: Weak<dyn WarmSource>, idle: Duration) -> Self {
        Self {
            source,
            idle,
            stop: Arc::new(Notify::new()),
            task: Mutex::new(None),
        }
    }

    pub(crate) fn start(&self) {
        let Ok(mut task) = self.task.lock() else {
            return;
        };
        if task.is_some() {
            return;
        }
        let source = self.source.clone();
        let stop = Arc::clone(&self.stop);
        let idle = self.idle;
        *task = Some(tokio::spawn(async move {
            // 停止信号与整个循环（含进行中的探针）放在同一个 select 里：关闭时立即退出，不等这一轮探完。
            tokio::select! {
                () = stop.notified() => {}
                () = run(source, idle) => {}
            }
        }));
    }

    pub(crate) async fn shutdown(&self) {
        let handle = self.task.lock().ok().and_then(|mut t| t.take());
        if let Some(handle) = handle {
            self.stop.notify_one();
            let _ = handle.await;
        }
    }
}

impl Drop for ModelWarmup {
    fn drop(&mut self) {
        // 没有经 `shutdown` 就被释放（如嵌入式调用方直接丢掉容器）：中止后台任务，不让它留在运行时里继续探测。
        let task = match self.task.get_mut() {
            Ok(task) => task.take(),
            Err(poisoned) => poisoned.into_inner().take(),
        };
        if let Some(handle) = task {
            handle.abort();
        }
    }
}

async fn run(source: Weak<dyn WarmSource>, idle: Duration) {
    // 检查间隔取阈值的四分之一（1–15 秒）：连接实际最长空闲约为阈值的 1.25 倍。
    let check = (idle / 4).clamp(Duration::from_secs(1), Duration::from_secs(15));
    let mut prober = WarmProber::new();
    let mut last_probe: Option<Instant> = None;
    loop {
        let since_probe = last_probe.map(|at| at.elapsed());
        if warm_due(since_probe, oce_providers::query_idle_for(), idle) {
            // 每轮临时取强引用、拿到目标后立即放掉：来源（容器）已释放就结束。
            let Some(strong) = source.upgrade() else {
                return;
            };
            let targets = strong.warm_targets().await;
            drop(strong);
            let first = last_probe.is_none();
            if targets.is_empty() {
                debug!("没有可预热的模型渠道（未配置或委托尚未就绪）");
            } else {
                report(&prober.warm(targets).await, first);
            }
            last_probe = Some(Instant::now());
        }
        tokio::time::sleep(check).await;
    }
}

/// 记一轮结果：只输出来源与渠道 ID（`WarmOutcome` 里没有 URL）。第一轮（启动时）的结果记 info / warn，
/// 之后的例行预热只记 debug，避免空闲时刷日志；收到 429 而暂停总是记 info。
fn report(outcomes: &[WarmOutcome], first: bool) {
    for outcome in outcomes {
        let origin = outcome.origin.as_str();
        let channel = outcome.channel;
        let elapsed_ms = u64::try_from(outcome.elapsed.as_millis()).unwrap_or(u64::MAX);
        let paused_secs = outcome.paused_for.map(|d| d.as_secs());
        match (outcome.status, outcome.error.as_deref(), first) {
            (Some(status), _, _) if paused_secs.is_some() => info!(
                origin,
                channel, status, paused_secs, "模型连接预热被限流，暂停对该来源预热"
            ),
            // 收到了响应头、但读响应体失败（超长、中途断开、超时）：连接多半已被丢弃，不能记成完成。
            (Some(status), Some(error), true) => warn!(
                origin,
                channel, status, error, elapsed_ms, "模型连接预热未完成（读响应体失败）"
            ),
            (Some(status), Some(error), false) => debug!(
                origin,
                channel, status, error, elapsed_ms, "模型连接预热未完成（读响应体失败）"
            ),
            (Some(status), None, true) => {
                info!(origin, channel, status, elapsed_ms, "模型连接预热完成")
            }
            (Some(status), None, false) => {
                debug!(origin, channel, status, elapsed_ms, "模型连接预热完成")
            }
            (None, Some(error), true) => {
                warn!(origin, channel, error, elapsed_ms, "模型连接预热失败")
            }
            (None, Some(error), false) => {
                debug!(origin, channel, error, elapsed_ms, "模型连接预热失败")
            }
            (None, None, _) => debug!(
                origin,
                channel, paused_secs, "该来源仍在限流暂停期，跳过预热"
            ),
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
    use std::sync::atomic::{AtomicUsize, Ordering};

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

    /// 固定返回一个目标（`endpoint` 为空时不返回目标），并数被取了几次。
    struct FixedSource {
        endpoint: String,
        calls: AtomicUsize,
    }

    #[async_trait]
    impl WarmSource for FixedSource {
        async fn warm_targets(&self) -> Vec<WarmTarget> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.endpoint.is_empty() {
                return Vec::new();
            }
            let client = oce_providers::shared_client().expect("client");
            WarmTarget::new(client, &self.endpoint, 1, false)
                .into_iter()
                .collect()
        }
    }

    fn source(endpoint: String) -> Arc<FixedSource> {
        Arc::new(FixedSource {
            endpoint,
            calls: AtomicUsize::new(0),
        })
    }

    #[tokio::test]
    async fn shutdown_interrupts_a_probe_in_flight() {
        // 只建连、不回应：探针会挂到 10 秒的单次上限。
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accepted = Arc::new(Notify::new());
        let signal = Arc::clone(&accepted);
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((socket, _)) = listener.accept().await {
                held.push(socket);
                signal.notify_one();
            }
        });
        let fixed = source(format!("http://{addr}/v1/embeddings"));
        let as_source: Arc<dyn WarmSource> = fixed.clone();
        let warmup = ModelWarmup::new(Arc::downgrade(&as_source), Duration::from_secs(45));
        drop(as_source);
        warmup.start();
        tokio::time::timeout(Duration::from_secs(5), accepted.notified())
            .await
            .expect("探针没有发出");
        // 探针在途时后台任务不持有来源的强引用。
        assert_eq!(Arc::strong_count(&fixed), 1);
        let started = std::time::Instant::now();
        tokio::time::timeout(Duration::from_secs(2), warmup.shutdown())
            .await
            .expect("shutdown 被进行中的探针拖住");
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "{:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn dropping_without_shutdown_stops_the_task() {
        // 阈值极小：每个检查间隔（1 秒）都会再探一次；没有目标，不发网络请求。
        let fixed = source(String::new());
        let as_source: Arc<dyn WarmSource> = fixed.clone();
        let warmup = ModelWarmup::new(Arc::downgrade(&as_source), Duration::from_millis(1));
        warmup.start();
        let started = std::time::Instant::now();
        while fixed.calls.load(Ordering::SeqCst) == 0 {
            assert!(started.elapsed() < Duration::from_secs(5), "第一轮没有执行");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        drop(warmup);
        tokio::time::sleep(Duration::from_millis(1500)).await;
        assert_eq!(
            fixed.calls.load(Ordering::SeqCst),
            1,
            "释放后后台任务仍在运行"
        );
        drop(as_source);
    }

    #[tokio::test]
    async fn released_source_ends_the_loop() {
        let fixed = source(String::new());
        let as_source: Arc<dyn WarmSource> = fixed.clone();
        let warmup = ModelWarmup::new(Arc::downgrade(&as_source), Duration::from_millis(1));
        // 来源在启动前就已释放：第一轮取不到强引用，循环结束，shutdown 立即返回。
        drop(as_source);
        drop(fixed);
        warmup.start();
        tokio::time::sleep(Duration::from_millis(50)).await;
        let handle = warmup.task.lock().unwrap().take().expect("已启动");
        assert!(handle.is_finished(), "来源已释放，循环应已结束");
    }
}
