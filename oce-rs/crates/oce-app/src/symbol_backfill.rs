//! 符号存量回填后台任务：提取规则版本（`oce_chunk::SYMBOL_RULES_VERSION`）与库里记录的已完成版本不同时，
//! 按新规则从已存的 chunk 正文重写全部 blob 的 `symbol_occurrences`（存储操作见 `oce_store::SymbolBackfillStore`），
//! 不重新切块、不重新嵌入。
//!
//! - 触发：服务启动后自动（`OCE_SYMBOL_BACKFILL`，默认开）——升级二进制即生效，不依赖运维记得去点；
//!   另有管理接口 `POST /admin/symbols/backfill`（`force=true` 从头重跑，例如恢复了旧备份、或想确认结果），
//!   关掉自动触发后也能手动跑。进程内单飞 + 库里的租约锁：同一时刻最多一轮。
//! - 限速：每批（默认 200 个 blob）读快照 → 阻塞线程里提取 → 一个短写事务重写；批与批之间至少停 `pause`，
//!   且不短于该批耗时（占空比 ≤ 50%），给在线检索留出连接与磁盘。
//! - 可中断：游标与该批的重写同一事务提交；停机后下次启动从游标续跑。单批出错退避重试 3 次，
//!   仍失败本轮记为 `failed`（下次启动或手动触发续跑）。
//! - 完成后按水位追平一次标识符签名：回填只改 symbol_occurrences，不动 chunks / blob_chunks，水位通常不变，
//!   这一步是廉价的幂等检查（期间有新上传时顺带补齐）。

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use oce_chunk::{SYMBOL_RULES_VERSION, extract_symbols_for_path};
use oce_core::symbols::SymbolOccurrence;
use oce_core::{OceError, OceResult};
use oce_db::DbPool;
use oce_store::{
    BackfillBlob, BackfillProgress, SqlIdentSearchStore, SymbolBackfillStore, is_lease_lost,
};
use serde::Serialize;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tracing::{info, warn};

use crate::ident_warmup::IdentWarmup;

/// 库里回填锁的租约：每批续一次；每批的重写与完成在同一事务里校验令牌。
const LEASE: Duration = Duration::from_secs(60);
/// 抢锁失败（别的进程持有，或上次异常退出的进程留下的租约还没到期）后的重试：等到租约到期再加一点余量，
/// 退避上限 [`LOCK_RETRY_MAX`]，最多 [`LOCK_RETRIES`] 次（约一小时），每次重试前重新检查是否已有人做完。
const LOCK_RETRY_SLACK: Duration = Duration::from_secs(2);
const LOCK_RETRY_MAX: Duration = Duration::from_secs(600);
const LOCK_RETRIES: u32 = 12;
/// 单批（读快照或重写）出错的重试次数与退避基数。
const BATCH_RETRIES: u32 = 3;
const RETRY_BACKOFF: Duration = Duration::from_secs(2);
/// 启动时先等标识符预热做完（最多这么久）再开始回填，免得两者同时冷读磁盘拖慢重启后的首问。
const BOOT_GATE_WAIT: Duration = Duration::from_secs(300);
/// 关闭时等当前批收尾的上限，超时直接中止（未提交的事务回滚，游标停在上一批）。
const SHUTDOWN_WAIT: Duration = Duration::from_secs(10);

/// 回填状态（`GET /admin/symbols/backfill`，以及 `/admin/reports/storage` 的 `symbol_backfill` 字段）。
#[derive(Debug, Clone, Default, Serialize)]
pub struct SymbolBackfillStatus {
    /// 当前二进制的提取规则版本。
    pub rules_version: i64,
    /// 库里已按哪个规则版本全部重写完（`None`：从未完成）。
    pub done_version: Option<i64>,
    /// `idle`（尚未检查）| `up_to_date` | `running` | `done` | `failed` | `stopped`（停机中断，下次续跑）
    /// | `busy`（别的进程持有回填锁）。
    pub state: String,
    /// 本轮触发方式：`startup` | `admin`。
    pub trigger: Option<String>,
    /// 库里 blob 总数（本轮开始时）。
    pub total_blobs: i64,
    /// 本轮累计（含此前中断的进程已提交的部分）。
    pub processed_blobs: i64,
    pub rewritten_blobs: i64,
    pub unchanged_blobs: i64,
    pub skipped_blobs: i64,
    pub deleted_rows: i64,
    pub inserted_rows: i64,
    /// 本进程本轮处理的批数与墙钟耗时（含限速停顿）。
    pub batches: i64,
    pub elapsed_ms: i64,
    /// 本轮开始 / 最近一次完成的时间（RFC 3339，持久化在库里）。
    pub started_at: Option<String>,
    pub finished_at: Option<String>,
    pub last_error: Option<String>,
}

impl SymbolBackfillStatus {
    fn absorb(&mut self, p: &BackfillProgress) {
        self.done_version = p.done_version;
        self.processed_blobs = p.processed_blobs;
        self.rewritten_blobs = p.rewritten_blobs;
        self.unchanged_blobs = p.unchanged_blobs;
        self.skipped_blobs = p.skipped_blobs;
        self.deleted_rows = p.deleted_rows;
        self.inserted_rows = p.inserted_rows;
        self.started_at = p.started_at.clone();
        self.finished_at = p.finished_at.clone();
    }
}

/// 状态与本轮开始时刻（算耗时用）。
struct State {
    status: SymbolBackfillStatus,
    started: Option<Instant>,
    /// 本轮结束时的耗时（结束后不再随时间增长）。
    frozen_ms: Option<i64>,
}

pub struct SymbolBackfill {
    store: SymbolBackfillStore,
    ident: Option<Arc<SqlIdentSearchStore>>,
    batch_blobs: usize,
    pause: Duration,
    state: std::sync::Mutex<State>,
    running: AtomicBool,
    stop: AtomicBool,
    stop_notify: Notify,
    task: std::sync::Mutex<Option<JoinHandle<()>>>,
}

/// 单批操作带退避重试（短暂的 SQLITE_BUSY 等）；失去回填锁（租约被接管）不重试。
macro_rules! with_retry {
    ($what:expr, $call:expr) => {{
        let mut attempt = 0u32;
        loop {
            match $call.await {
                Ok(value) => break Ok(value),
                Err(error) if attempt < BATCH_RETRIES && !is_lease_lost(&error) => {
                    attempt += 1;
                    warn!(attempt, "符号回填{}失败，稍后重试: {error}", $what);
                    tokio::time::sleep(RETRY_BACKOFF * attempt).await;
                }
                Err(error) => break Err(error),
            }
        }
    }};
}

/// 按文件路径的语言规则提取一批 blob 的符号（阻塞线程里调用）。正文用完即释放：重写只需要 chunk 列表。
fn extract_batch(blobs: Vec<BackfillBlob>) -> Vec<(BackfillBlob, Vec<(String, SymbolOccurrence)>)> {
    blobs
        .into_iter()
        .map(|mut blob| {
            let mut symbols = Vec::new();
            for chunk in &mut blob.chunks {
                symbols.extend(
                    extract_symbols_for_path(
                        &blob.path,
                        &chunk.content,
                        chunk.start_line,
                        chunk.end_line,
                    )
                    .into_iter()
                    .map(|s| (chunk.content_hash.clone(), s)),
                );
                chunk.content = String::new();
            }
            (blob, symbols)
        })
        .collect()
}

impl SymbolBackfill {
    /// `ident`：完成后要追平的标识符签名（通道关闭时 `None`）。`batch_blobs` 每批 blob 数，`pause` 批间最短停顿。
    pub fn new(
        pool: DbPool,
        ident: Option<Arc<SqlIdentSearchStore>>,
        batch_blobs: usize,
        pause: Duration,
    ) -> Arc<Self> {
        Arc::new(Self {
            store: SymbolBackfillStore::new(pool),
            ident,
            batch_blobs: batch_blobs.max(1),
            pause,
            state: std::sync::Mutex::new(State {
                status: SymbolBackfillStatus {
                    rules_version: SYMBOL_RULES_VERSION,
                    state: "idle".to_owned(),
                    ..SymbolBackfillStatus::default()
                },
                started: None,
                frozen_ms: None,
            }),
            running: AtomicBool::new(false),
            stop: AtomicBool::new(false),
            stop_notify: Notify::new(),
            task: std::sync::Mutex::new(None),
        })
    }

    fn update(&self, f: impl FnOnce(&mut State)) {
        f(&mut self.state.lock().unwrap_or_else(|p| p.into_inner()));
    }

    /// 是否有一轮回填在进行（含启动时等标识符预热的阶段）。其它重 IO 的后台维护（如向量库 VACUUM）据此错开。
    pub fn is_running(&self) -> bool {
        self.running.load(Ordering::Acquire)
    }

    /// 内存里的当前状态（不读库）。
    pub fn status(&self) -> SymbolBackfillStatus {
        let state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        let mut status = state.status.clone();
        status.elapsed_ms = state.frozen_ms.unwrap_or_else(|| {
            state.started.map_or(0, |t| {
                i64::try_from(t.elapsed().as_millis()).unwrap_or(i64::MAX)
            })
        });
        status
    }

    /// 当前状态；没有在跑时先从库里刷新已完成版本与最近一轮的计数（管理接口用）。
    pub async fn refresh_status(&self) -> SymbolBackfillStatus {
        if !self.running.load(Ordering::Acquire) {
            match self.store.progress().await {
                Ok(progress) => self.update(|s| {
                    s.status.absorb(&progress);
                    if s.status.state == "idle"
                        && progress.done_version == Some(SYMBOL_RULES_VERSION)
                    {
                        s.status.state = "up_to_date".to_owned();
                    }
                }),
                Err(error) => self.update(|s| s.status.last_error = Some(error.to_string())),
            }
        }
        self.status()
    }

    /// 服务启动时调用（立即返回）：先等 `gate`（标识符预热）完成，再检查版本，不同则开始或续跑一轮。
    pub fn start_on_boot(self: &Arc<Self>, gate: Option<Arc<IdentWarmup>>) {
        self.spawn("startup", false, gate);
    }

    /// 管理接口触发：已在跑时返回当前状态；版本已是最新且不 `force` 时不做事；否则后台开始一轮。
    pub async fn trigger(self: &Arc<Self>, force: bool) -> OceResult<SymbolBackfillStatus> {
        if self.running.load(Ordering::Acquire) {
            return Ok(self.status());
        }
        let progress = self.store.progress().await?;
        if !force && progress.done_version == Some(SYMBOL_RULES_VERSION) {
            self.update(|s| {
                s.status.absorb(&progress);
                s.status.state = "up_to_date".to_owned();
            });
            return Ok(self.status());
        }
        self.spawn("admin", force, None);
        Ok(self.status())
    }

    fn spawn(self: &Arc<Self>, trigger: &'static str, force: bool, gate: Option<Arc<IdentWarmup>>) {
        if self.running.swap(true, Ordering::AcqRel) {
            return;
        }
        self.stop.store(false, Ordering::Release);
        let this = self.clone();
        let handle = tokio::spawn(async move {
            if let Some(gate) = gate {
                gate.wait_finished(BOOT_GATE_WAIT).await;
            }
            if let Err(error) = this.run(trigger, force).await {
                warn!("符号回填未完成（下次启动或手动触发时从游标续跑）: {error}");
                this.update(|s| {
                    s.status.state = "failed".to_owned();
                    s.status.last_error = Some(error.to_string());
                    s.frozen_ms = s
                        .started
                        .map(|t| i64::try_from(t.elapsed().as_millis()).unwrap_or(i64::MAX));
                });
            }
            this.running.store(false, Ordering::Release);
        });
        let mut task = self.task.lock().unwrap_or_else(|p| p.into_inner());
        *task = Some(handle);
    }

    async fn run(&self, trigger: &str, force: bool) -> OceResult<()> {
        let progress = self.store.progress().await?;
        if !force && progress.done_version == Some(SYMBOL_RULES_VERSION) {
            self.update(|s| {
                s.status.absorb(&progress);
                s.status.state = "up_to_date".to_owned();
            });
            return Ok(());
        }
        if !self.acquire_lock(force).await? {
            return Ok(());
        }
        let result = match self.run_locked(trigger, force).await {
            Err(error) if is_lease_lost(&error) => {
                warn!("符号回填锁已被其它进程接管，本进程停止本轮: {error}");
                self.lease_lost();
                Ok(())
            }
            other => other,
        };
        self.store.unlock().await;
        result
    }

    fn lease_lost(&self) {
        self.update(|s| {
            s.status.state = "busy".to_owned();
            s.status.last_error = Some("回填锁已被其它进程接管".to_owned());
        });
    }

    /// 取回填锁。别的进程持有（或异常退出的进程留下的租约还没到期）时，等到租约到期后带退避重试；
    /// 每次重试前重新读进度，别人已经做完（且不是强制重跑）就不再抢。返回是否拿到锁（停机或放弃时为 `false`）。
    async fn acquire_lock(&self, force: bool) -> OceResult<bool> {
        let mut backoff = LOCK_RETRY_SLACK;
        for attempt in 0..=LOCK_RETRIES {
            if self.stop.load(Ordering::Acquire) {
                self.update(|s| s.status.state = "stopped".to_owned());
                return Ok(false);
            }
            if attempt > 0 && !force {
                let progress = self.store.progress().await?;
                if progress.done_version == Some(SYMBOL_RULES_VERSION) {
                    self.update(|s| {
                        s.status.absorb(&progress);
                        s.status.state = "up_to_date".to_owned();
                    });
                    return Ok(false);
                }
            }
            if self.store.try_lock(LEASE).await? {
                return Ok(true);
            }
            if attempt == LOCK_RETRIES {
                break;
            }
            let expires = self.store.lock_expires_in().await?.unwrap_or_default();
            let wait = (expires + backoff).min(LOCK_RETRY_MAX);
            info!(
                attempt = attempt + 1,
                wait_ms = u64::try_from(wait.as_millis()).unwrap_or(u64::MAX),
                "符号回填锁被占用（别的进程在回填，或上次异常退出留下的租约未到期），到期后重试"
            );
            self.update(|s| s.status.state = "busy".to_owned());
            self.pause_for(wait).await;
            backoff = (backoff * 2).min(LOCK_RETRY_MAX);
        }
        info!("符号回填锁一直被占用，本进程放弃本轮（下次启动或手动触发时再试）");
        self.update(|s| s.status.state = "busy".to_owned());
        Ok(false)
    }

    async fn run_locked(&self, trigger: &str, force: bool) -> OceResult<()> {
        let progress = self.store.begin(SYMBOL_RULES_VERSION, force).await?;
        let total = self.store.count_blobs().await?;
        let resumed = progress.cursor.is_some();
        self.update(|s| {
            s.status.absorb(&progress);
            s.status.state = "running".to_owned();
            s.status.trigger = Some(trigger.to_owned());
            s.status.total_blobs = total;
            s.status.batches = 0;
            s.status.last_error = None;
            s.started = Some(Instant::now());
            s.frozen_ms = None;
        });
        info!(
            rules_version = SYMBOL_RULES_VERSION,
            done_version = ?progress.done_version,
            total_blobs = total,
            resumed,
            trigger,
            "开始回填符号（按新规则从已存 chunk 正文重写）"
        );
        let mut cursor = progress.cursor;
        loop {
            if self.stop.load(Ordering::Acquire) {
                self.update(|s| s.status.state = "stopped".to_owned());
                return Ok(());
            }
            let batch_started = Instant::now();
            if !self.store.refresh_lock(LEASE).await? {
                self.lease_lost();
                return Ok(());
            }
            let blobs: Vec<BackfillBlob> = with_retry!(
                "读取",
                self.store.next_batch(cursor.as_deref(), self.batch_blobs)
            )?;
            let Some(last) = blobs.last().map(|b| b.blob_name.clone()) else {
                break;
            };
            let work = tokio::task::spawn_blocking(move || extract_batch(blobs))
                .await
                .map_err(|e| OceError::infra(format!("符号提取任务失败: {e}")))?;
            let outcome = with_retry!("写入", self.store.rewrite_batch(&work, &last))?;
            drop(work);
            cursor = Some(last);
            self.update(|s| {
                let st = &mut s.status;
                let n = |v: usize| i64::try_from(v).unwrap_or(i64::MAX);
                st.processed_blobs += n(outcome.rewritten + outcome.unchanged + outcome.skipped);
                st.rewritten_blobs += n(outcome.rewritten);
                st.unchanged_blobs += n(outcome.unchanged);
                st.skipped_blobs += n(outcome.skipped);
                st.deleted_rows += i64::try_from(outcome.deleted_rows).unwrap_or(i64::MAX);
                st.inserted_rows += i64::try_from(outcome.inserted_rows).unwrap_or(i64::MAX);
                st.batches += 1;
            });
            // 占空比 ≤ 50%：停顿不短于这批的耗时，也不短于配置的最短停顿。
            self.pause_for(self.pause.max(batch_started.elapsed()))
                .await;
        }
        self.store.finish(SYMBOL_RULES_VERSION).await?;
        let done = self.store.progress().await?;
        self.update(|s| {
            s.status.absorb(&done);
            s.status.state = "done".to_owned();
            s.frozen_ms = s
                .started
                .map(|t| i64::try_from(t.elapsed().as_millis()).unwrap_or(i64::MAX));
        });
        let status = self.status();
        info!(
            rules_version = SYMBOL_RULES_VERSION,
            processed = status.processed_blobs,
            rewritten = status.rewritten_blobs,
            unchanged = status.unchanged_blobs,
            skipped = status.skipped_blobs,
            deleted_rows = status.deleted_rows,
            inserted_rows = status.inserted_rows,
            batches = status.batches,
            elapsed_ms = status.elapsed_ms,
            "符号回填完成"
        );
        if let Some(ident) = &self.ident {
            match ident.sync_now().await {
                Ok(added) => info!(added, "符号回填后标识符签名已按水位追平"),
                Err(error) => warn!("符号回填后追平标识符签名失败（查询时会再补）: {error}"),
            }
        }
        Ok(())
    }

    /// 停顿 `d`；收到停止信号立即返回。
    async fn pause_for(&self, d: Duration) {
        let notified = self.stop_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if self.stop.load(Ordering::Acquire) {
            return;
        }
        let _ = tokio::time::timeout(d, notified).await;
    }

    /// 等当前一轮结束（测试用；没有在跑时立即返回）。
    pub async fn wait(&self) {
        let handle = self.task.lock().unwrap_or_else(|p| p.into_inner()).take();
        if let Some(handle) = handle {
            let _ = handle.await;
        }
    }

    /// 通知停下（不等待）：当前批收尾后退出，批间停顿与等锁立即返回。
    pub fn request_stop(&self) {
        self.stop.store(true, Ordering::Release);
        self.stop_notify.notify_waiters();
    }

    /// 停机：当前批收尾后退出（最多等 [`SHUTDOWN_WAIT`]，超时中止，未提交的事务回滚）。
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
