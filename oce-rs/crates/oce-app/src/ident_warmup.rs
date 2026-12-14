//! 标识符通道数据的启动预热与签名跟随（`OCE_IDENT_WARMUP`、`OCE_IDENT_FOLLOW_SECS`）。
//!
//! 重启后第一个带代码线索的问题比稳态多出的约 2 s 花在标识符通道的数据库读上：一次召回要读签名段与查询位对应的
//! 签名列、上万个候选 chunk 的出现位置（`blob_chunks` 索引与行、`blobs` 路径）、最多 2500 个候选的正文（多在溢出页），
//! 全是随机读。SQLite 自己的页缓存每连接只有约 2 MB（静默 30 秒后还会释放），稳态靠的是操作系统页缓存；
//! 进程重启时向量库加载要顺序读几百 MB 文件，2 GB 内存的机器上元数据库的页多半被挤出，于是第一问付全部冷读，
//! 之后同一批页已在缓存里。启动前的签名同步只确认水位（`ensure_fresh` 在水位未变时不等待），不读这些页。
//! 另一种首问变慢是重启后客户端先补传了文件：指纹变了，第一问要在 `ensure_fresh` 里等增量补齐（最多 2 秒）。
//!
//! 因此在开始监听之后（不阻塞监听）：
//! 1. 按水位追平签名（补上启动期间的新写入；水位未变时只是几条廉价查询）；
//! 2. 顺序预读召回路径上的表与索引页（`SqlIdentSearchStore::warm_pages`，只读，每条语句之后让出）；
//! 3. 跟随：每隔 `OCE_IDENT_FOLLOW_SECS`（默认 5 秒）比一次 `MAX(blob_chunks.id)` 与水位，新写入静默一个周期
//!    （或最长等 60 秒）后增量补齐，查询到来时不必再等。
//!
//! 预热与跟随期间查询照常走 `ensure_fresh` 与召回（同一个单飞同步），结果与行为不变。

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use oce_store::SqlIdentSearchStore;
use serde::Serialize;
use tokio::sync::{Notify, watch};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

/// 页预热每条语句之后让出的时间：给并发的查询留出连接与磁盘。
const WARM_PAUSE: Duration = Duration::from_millis(5);
/// 跟随：新写入一直不静默时，最长等这么久也要补一次。
const FOLLOW_MAX_DELAY: Duration = Duration::from_secs(60);
/// 关闭时等后台任务收尾的上限。
const SHUTDOWN_WAIT: Duration = Duration::from_secs(5);

/// 预热与跟随的状态（`/admin/reports/storage` 的 `ident_warmup` 字段）。时间为 Unix 毫秒。
#[derive(Debug, Clone, Default, Serialize)]
pub struct IdentWarmupStatus {
    /// 启动预热是否开启（`OCE_IDENT_WARMUP`）。
    pub enabled: bool,
    /// `disabled` | `pending`（尚未开始）| `running` | `done` | `failed`。
    pub state: String,
    pub started_at_unix_ms: Option<i64>,
    pub finished_at_unix_ms: Option<i64>,
    /// 预热总耗时（追平 + 页预读）。
    pub elapsed_ms: Option<i64>,
    /// 追平签名水位的耗时与新写入的签名数。
    pub sync_ms: Option<i64>,
    pub signatures_added: i64,
    /// 页预读的耗时、表数、语句数、行数、正文字节数；`pages_skipped` 为未执行的原因（非 SQLite 等）。
    pub pages_ms: Option<i64>,
    pub pages_tables: i64,
    pub pages_statements: i64,
    pub pages_rows: i64,
    pub pages_content_bytes: i64,
    pub pages_skipped: Option<String>,
    /// 跟随周期（秒，0 = 关闭）、跟随触发的同步次数与补进的签名数、最近一次跟随同步的时间。
    pub follow_secs: u64,
    pub follow_syncs: i64,
    pub follow_signatures_added: i64,
    pub last_follow_sync_unix_ms: Option<i64>,
    pub last_error: Option<String>,
}

fn unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

fn ms(d: Duration) -> i64 {
    i64::try_from(d.as_millis()).unwrap_or(i64::MAX)
}

pub struct IdentWarmup {
    store: Arc<SqlIdentSearchStore>,
    warm: bool,
    follow: Option<Duration>,
    status: std::sync::Mutex<IdentWarmupStatus>,
    /// 预热结束（无论成败；未开启预热时启动即结束）后置 true，回填等后续任务据此排在预热之后。
    finished: watch::Sender<bool>,
    /// 停止标记与通知：后台任务在两次跟随之间只持有这两个（不持有 `Self`），见 [`Self::start`]。
    stop: Arc<AtomicBool>,
    stop_notify: Arc<Notify>,
    task: std::sync::Mutex<Option<JoinHandle<()>>>,
}

impl IdentWarmup {
    /// `warm`：启动时预热；`follow_secs`：跟随周期（0 关闭）。
    pub fn new(store: Arc<SqlIdentSearchStore>, warm: bool, follow_secs: u64) -> Arc<Self> {
        let (finished, _) = watch::channel(false);
        Arc::new(Self {
            store,
            warm,
            follow: (follow_secs > 0).then(|| Duration::from_secs(follow_secs)),
            status: std::sync::Mutex::new(IdentWarmupStatus {
                enabled: warm,
                state: if warm { "pending" } else { "disabled" }.to_owned(),
                follow_secs,
                ..IdentWarmupStatus::default()
            }),
            finished,
            stop: Arc::new(AtomicBool::new(false)),
            stop_notify: Arc::new(Notify::new()),
            task: std::sync::Mutex::new(None),
        })
    }

    pub fn status(&self) -> IdentWarmupStatus {
        self.status
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    fn update(&self, f: impl FnOnce(&mut IdentWarmupStatus)) {
        f(&mut self.status.lock().unwrap_or_else(|p| p.into_inner()));
    }

    /// 拉起后台任务（立即返回，不阻塞监听）。重复调用无效。
    ///
    /// 任务只持有弱引用：预热（一次性、有界的只读语句）与每次跟随探测期间临时升级为强引用，两次跟随之间的
    /// 等待不持有 `Self`。没有经 [`Self::shutdown`] 就释放全部句柄时（嵌入使用、测试），`Drop` 中止任务，
    /// 不会留下一个每隔几秒访问数据库、拖住连接池的孤儿任务。
    pub fn start(self: &Arc<Self>) {
        let mut task = self.task.lock().unwrap_or_else(|p| p.into_inner());
        if task.is_some() {
            return;
        }
        let weak = Arc::downgrade(self);
        let (stop, stop_notify) = (self.stop.clone(), self.stop_notify.clone());
        *task = Some(tokio::spawn(async move {
            let follow = {
                let Some(this) = weak.upgrade() else {
                    return;
                };
                if this.warm {
                    this.warm_once().await;
                }
                this.finished.send_replace(true);
                this.follow
            };
            if let Some(period) = follow {
                Self::follow_loop(&weak, &stop, &stop_notify, period).await;
            }
        }));
    }

    /// 等预热结束，最多 `limit`；返回是否已结束。未调用 [`Self::start`] 时等满 `limit`。
    pub async fn wait_finished(&self, limit: Duration) -> bool {
        let mut rx = self.finished.subscribe();
        matches!(
            tokio::time::timeout(limit, rx.wait_for(|done| *done)).await,
            Ok(Ok(_))
        )
    }

    async fn warm_once(&self) {
        let started = Instant::now();
        self.update(|s| {
            s.state = "running".to_owned();
            s.started_at_unix_ms = Some(unix_ms());
        });
        let t = Instant::now();
        let synced = self.store.sync_now().await;
        let sync_ms = ms(t.elapsed());
        let t = Instant::now();
        let pages = self.store.warm_pages(WARM_PAUSE).await;
        let pages_ms = ms(t.elapsed());
        let elapsed = ms(started.elapsed());
        let mut error: Option<String> = None;
        self.update(|s| {
            s.sync_ms = Some(sync_ms);
            match &synced {
                Ok(added) => s.signatures_added = i64::try_from(*added).unwrap_or(i64::MAX),
                Err(e) => error = Some(format!("追平签名失败: {e}")),
            }
            s.pages_ms = Some(pages_ms);
            match &pages {
                Ok(report) => {
                    s.pages_tables = i64::try_from(report.tables).unwrap_or(i64::MAX);
                    s.pages_statements = i64::try_from(report.statements).unwrap_or(i64::MAX);
                    s.pages_rows = report.rows;
                    s.pages_content_bytes = report.content_bytes;
                    s.pages_skipped = report.skipped.clone();
                }
                Err(e) => {
                    error.get_or_insert_with(|| format!("页预读失败: {e}"));
                }
            }
            s.elapsed_ms = Some(elapsed);
            s.finished_at_unix_ms = Some(unix_ms());
            s.state = if error.is_some() { "failed" } else { "done" }.to_owned();
            s.last_error = error.clone();
        });
        let status = self.status();
        match error {
            None => info!(
                elapsed_ms = elapsed,
                sync_ms,
                signatures_added = status.signatures_added,
                pages_ms,
                tables = status.pages_tables,
                statements = status.pages_statements,
                rows = status.pages_rows,
                content_mb = status.pages_content_bytes / (1024 * 1024),
                skipped = ?status.pages_skipped,
                "标识符数据启动预热完成"
            ),
            Some(error) => warn!(
                elapsed_ms = elapsed,
                "标识符数据启动预热未完成（不影响查询）: {error}"
            ),
        }
    }

    /// 定期探测签名是否落后；新写入静默一个周期（指纹两次相同）或等满 [`FOLLOW_MAX_DELAY`] 后补齐。
    /// 等待期间不持有 `Self`；每次探测前升级弱引用，失败（已全部释放）即退出。
    async fn follow_loop(
        weak: &Weak<Self>,
        stop: &AtomicBool,
        stop_notify: &Notify,
        period: Duration,
    ) {
        let mut seen: Option<i64> = None;
        let mut since: Option<Instant> = None;
        while pause_for(stop, stop_notify, period).await {
            let Some(this) = weak.upgrade() else {
                return;
            };
            this.follow_once(&mut seen, &mut since).await;
        }
    }

    /// 跟随的一次探测与（必要时的）补齐。
    async fn follow_once(&self, seen: &mut Option<i64>, since: &mut Option<Instant>) {
        match self.store.pending_fingerprint().await {
            Ok(None) => {
                *seen = None;
                *since = None;
            }
            Ok(Some(fp)) => {
                let first_seen = *since.get_or_insert_with(Instant::now);
                let quiet = *seen == Some(fp);
                *seen = Some(fp);
                if !quiet && first_seen.elapsed() < FOLLOW_MAX_DELAY {
                    return;
                }
                let t = Instant::now();
                match self.store.sync_now().await {
                    Ok(added) => {
                        debug!(
                            added,
                            elapsed_ms = ms(t.elapsed()),
                            "签名跟随：已补齐新写入"
                        );
                        self.update(|s| {
                            s.follow_syncs += 1;
                            s.follow_signatures_added +=
                                i64::try_from(added).unwrap_or(i64::MAX);
                            s.last_follow_sync_unix_ms = Some(unix_ms());
                        });
                        *seen = None;
                        *since = None;
                    }
                    Err(error) => {
                        debug!("签名跟随同步失败（查询时会再补）: {error}");
                        self.update(|s| s.last_error = Some(format!("跟随同步失败: {error}")));
                    }
                }
            }
            Err(error) => debug!("签名跟随探测失败: {error}"),
        }
    }

    /// 通知停下（不等待）：跟随循环在下一次等待时退出。
    pub fn request_stop(&self) {
        self.stop.store(true, Ordering::Release);
        self.stop_notify.notify_waiters();
    }

    /// 停机：跟随循环立即退出；预热中的语句最多等 [`SHUTDOWN_WAIT`]，超时中止（只读，无副作用）。
    pub async fn shutdown(&self) {
        self.request_stop();
        let handle = self.task.lock().unwrap_or_else(|p| p.into_inner()).take();
        if let Some(mut handle) = handle {
            if tokio::time::timeout(SHUTDOWN_WAIT, &mut handle)
                .await
                .is_err()
            {
                handle.abort();
            }
        }
    }
}

impl Drop for IdentWarmup {
    fn drop(&mut self) {
        // 没有经 `shutdown` 就被释放：停掉后台任务（等待中的任务不持有 `Self`，这里一定能走到）。
        self.stop.store(true, Ordering::Release);
        self.stop_notify.notify_waiters();
        let task = match self.task.get_mut() {
            Ok(task) => task.take(),
            Err(poisoned) => poisoned.into_inner().take(),
        };
        if let Some(handle) = task {
            handle.abort();
        }
    }
}

/// 停顿 `d`；收到停止信号返回 `false`。
async fn pause_for(stop: &AtomicBool, stop_notify: &Notify, d: Duration) -> bool {
    let notified = stop_notify.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();
    if stop.load(Ordering::Acquire) {
        return false;
    }
    let _ = tokio::time::timeout(d, notified).await;
    !stop.load(Ordering::Acquire)
}
