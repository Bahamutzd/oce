//! 索引清理（GC）：记录链的最后使用时间、安全 GC、按链删除与自动清理。
//!
//! 过期判定（同一轮用同一组截止时间）：
//! - 链：`max(updated_at, last_used_at) < now - ttl_days`——这段时间既没同步推进、也没被检索使用；
//! - blob：`last_seen < now - orphan_ttl_days`（这段时间没上传、也没随所在链同步刷新）**且**不被任何存活链引用。
//!   自动清理的 `orphan_ttl_days` 取 `GC_ORPHAN_TTL_DAYS`（默认 3，不超过 `ttl_days`）：增量同步替换下来的旧版本
//!   文件不必等满 30 天；手动 GC 两者都用请求里的 `ttl_days`。
//!   只被检索、长期不同步的链，成员的 `last_seen` 会很旧，但链本身存活，成员一个都不删。
//!
//! 删除分批进行，每批一个短写事务，删前在同一事务里复核（`BlobRepository::delete_unreferenced`：
//! 期间被并发 checkpoint 加进链或刚刷新过 `last_seen` 的 blob 不删），批间暂停让出写锁；
//! 队列在飞的 blob 跳过。
//!
//! **宽限**（`GC_RECENT_GRACE_HOURS`，默认 6 小时）：手动 GC、自动清理与按链删除都不删 `last_seen` 晚于
//! 「本轮开始 − 宽限」的 blob。客户端查缺发现某个 blob 已存在就不上传，等其它文件嵌入完才提交 checkpoint；
//! 查缺命中会刷新 `last_seen`（见 `RetrievalService::find_missing`），这段窗口里它因此不会被清掉。
//! 万一仍被清掉（宽限关闭、窗口超长、PostgreSQL 并发），checkpoint 响应的 `missing_blob_names` 让客户端补传。
//!
//! **向量的代次**：元数据提交删除之后再删向量。删之前按 blob 占用进程内的嵌入闸
//! （`IndexingService::delete_vectors_if_gone`，与写向量的嵌入互斥），复核元数据库里确实已没有这个 blob：
//! 期间被重新上传的 blob 不删，它的新一代向量不会被迟到的删除清掉。删除失败（或被停机打断）的名字留在
//! 内存里，下一轮开头重试（同样先复核）；进程重启后残留的孤儿向量检索看不到（范围按 blob 过滤）。
//!
//! 会删数据的操作（手动 GC、按链删除、自动清理）同一时刻只有一个；dry_run 不占用。

use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use oce_config::GcSettings;
use oce_core::chain::Chain;
use oce_core::ports::{DeletedBlobs, Queue, UnitOfWorkFactory};
use oce_core::{OceError, OceResult};
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tracing::{info, warn};

use crate::api::{
    ChainListItem, ChainListResult, DeleteChainsResult, GcResult, GcRunRecord, GcStatus,
};
use crate::indexing::IndexingService;

/// 同一条链两次记录使用时间的最短间隔：频繁检索时每条链约 10 分钟最多一次写事务；过期以天计，这点粒度无关紧要。
const CHAIN_USAGE_WRITE_INTERVAL: Duration = Duration::from_secs(600);
/// 节流表最多记多少条链（链很少；超出时先清掉已过间隔的条目）。
const CHAIN_USAGE_MAX_ENTRIES: usize = 4096;
/// 两批删除之间的暂停：让同步 / 建索引的写事务有机会拿到写锁（SQLite 的写锁不排队）。
const GC_BATCH_PAUSE: Duration = Duration::from_millis(50);
/// 一次按链删除最多多少条链（`find_unreferenced` 的排除列表与成员批共用一条语句的绑定参数预算）。
pub(crate) const MAX_DELETE_CHAINS: usize = 100;
/// TTL 取值范围（天）：手动接口接受任意整数，换算时间前先夹住，避免溢出。
const MAX_TTL_DAYS: i64 = 36_500;
/// 关闭时等待进行中的自动清理收尾的上限：批间会检查停止标记，正常一批之内就退出。
const AUTO_GC_SHUTDOWN_WAIT: Duration = Duration::from_secs(10);
/// 链使用记录写库失败后的重试次数与间隔基数（第 n 次等 n 倍）。仍失败则放开节流位（下一次检索再写），
/// 这条链在本进程里继续被当作在用（GC 不删）。
const CHAIN_USAGE_RETRIES: u32 = 3;
const CHAIN_USAGE_RETRY_PAUSE: Duration = Duration::from_secs(2);
/// 宽限小时数的上限（与配置校验一致）。
const MAX_GRACE_HOURS: u64 = 720;
/// 没写进库的使用记录最多保留多久（只在写库一直失败时才会积压）。
const CHAIN_USAGE_UNSAVED_KEEP: Duration = Duration::from_secs(86_400);

fn count(n: usize) -> i64 {
    i64::try_from(n).unwrap_or(i64::MAX)
}

fn millis(d: Duration) -> i64 {
    i64::try_from(d.as_millis()).unwrap_or(i64::MAX)
}

fn cutoff_for(ttl_days: i64) -> DateTime<Utc> {
    Utc::now() - chrono::Duration::days(ttl_days)
}

// ---------------------------------------------------------------- 链使用时间

/// 检索按 checkpoint 使用某条链时记录 `chains.last_used_at`：按链节流、后台写库，不阻塞检索。
///
/// 写库失败按 [`CHAIN_USAGE_RETRIES`] 重试，仍失败就放开这条链的节流位（下一次检索再写）。
/// 已记下、还没写进库的使用（排队中、重试中、失败待下次）放在 `unsaved` 里，GC 把这些链当作在用、不删
/// （[`Self::in_use`]）：过期很久的链刚被检索用上、写库还排在建索引后面时，不会被同时运行的清理删掉。
/// 停机时 [`Self::drain`] 等在途写入收尾。
pub(crate) struct ChainUsageRecorder {
    uow_factory: Arc<dyn UnitOfWorkFactory>,
    interval: Duration,
    retry_pause: Duration,
    state: Mutex<UsageState>,
    /// 在途写入归零时通知（停机排空）。
    idle: Notify,
}

#[derive(Default)]
struct UsageState {
    /// chain_id -> 上次发起写入的时刻（节流）。
    recent: HashMap<String, Instant>,
    /// chain_id -> 最近一次已记下、还没成功写进库的使用时刻。
    unsaved: HashMap<String, Instant>,
    /// 在途（含重试等待中）的写入任务数。
    inflight: usize,
}

impl ChainUsageRecorder {
    pub(crate) fn new(uow_factory: Arc<dyn UnitOfWorkFactory>) -> Self {
        Self {
            uow_factory,
            interval: CHAIN_USAGE_WRITE_INTERVAL,
            retry_pause: CHAIN_USAGE_RETRY_PAUSE,
            state: Mutex::new(UsageState::default()),
            idle: Notify::new(),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, UsageState> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// 记一次检索使用。写库在后台任务里做（SQLite 写事务可能要排在建索引后面），检索不等它。
    pub(crate) fn note(self: &Arc<Self>, chain_id: &str) {
        let now = Instant::now();
        if !self.claim(chain_id, now) {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            // 没有运行时（只在测试里）：不写库，放开节流位。
            self.finish(chain_id, now, false);
            return;
        };
        let this = self.clone();
        let chain_id = chain_id.to_owned();
        runtime.spawn(async move {
            let mut attempt = 0u32;
            let saved = loop {
                match this.write(&chain_id).await {
                    Ok(()) => break true,
                    Err(error) if attempt < CHAIN_USAGE_RETRIES => {
                        attempt += 1;
                        warn!(chain_id = chain_id.as_str(), attempt, %error, "记录链最后使用时间失败，稍后重试");
                        tokio::time::sleep(this.retry_pause * attempt).await;
                    }
                    Err(error) => {
                        warn!(
                            chain_id = chain_id.as_str(),
                            %error,
                            "记录链最后使用时间失败（下一次检索再写；本进程内清理仍把这条链当作在用）"
                        );
                        break false;
                    }
                }
            };
            this.finish(&chain_id, now, saved);
        });
    }

    async fn write(&self, chain_id: &str) -> OceResult<()> {
        let uow = self.uow_factory.begin().await?;
        uow.chains().touch_last_used(chain_id).await?;
        uow.commit().await
    }

    /// 一次写入结束：写成了就去掉对应的待写记录；没写成就放开节流位（下一次检索重新发起），待写记录保留。
    fn finish(&self, chain_id: &str, noted_at: Instant, saved: bool) {
        let mut state = self.lock();
        state.inflight = state.inflight.saturating_sub(1);
        if saved {
            if state
                .unsaved
                .get(chain_id)
                .is_some_and(|at| *at <= noted_at)
            {
                state.unsaved.remove(chain_id);
            }
        } else if state.recent.get(chain_id) == Some(&noted_at) {
            state.recent.remove(chain_id);
        }
        if state.inflight == 0 {
            self.idle.notify_waiters();
        }
    }

    /// 这条链在本进程里有没有已记下、还没写进库的检索使用（GC 不删这样的链）。
    pub(crate) fn in_use(&self, chain_id: &str) -> bool {
        self.lock().unsaved.contains_key(chain_id)
    }

    /// 等在途的使用记录写完（停机时在连接池关闭之前调用），最多 `limit`。
    pub(crate) async fn drain(&self, limit: Duration) {
        let deadline = tokio::time::Instant::now() + limit;
        loop {
            let notified = self.idle.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.lock().inflight == 0 {
                return;
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                warn!("链使用记录未在时限内写完，放弃等待");
                return;
            }
        }
    }

    /// 这条链是否轮到写库（是则占下这一轮，并记为待写、在途）。
    fn claim(&self, chain_id: &str, now: Instant) -> bool {
        let mut state = self.lock();
        let UsageState {
            recent,
            unsaved,
            inflight,
        } = &mut *state;
        if let Some(at) = recent.get(chain_id)
            && now.saturating_duration_since(*at) < self.interval
        {
            return false;
        }
        if recent.len() >= CHAIN_USAGE_MAX_ENTRIES && !recent.contains_key(chain_id) {
            let interval = self.interval;
            recent.retain(|_, at| now.saturating_duration_since(*at) < interval);
            if recent.len() >= CHAIN_USAGE_MAX_ENTRIES {
                recent.clear();
            }
        }
        recent.insert(chain_id.to_owned(), now);
        if unsaved.len() >= CHAIN_USAGE_MAX_ENTRIES && !unsaved.contains_key(chain_id) {
            unsaved.retain(|_, at| now.saturating_duration_since(*at) < CHAIN_USAGE_UNSAVED_KEEP);
        }
        if unsaved.len() < CHAIN_USAGE_MAX_ENTRIES || unsaved.contains_key(chain_id) {
            unsaved.insert(chain_id.to_owned(), now);
        }
        *inflight += 1;
        true
    }

    #[cfg(test)]
    fn with_retry_pause(mut self, pause: Duration) -> Self {
        self.retry_pause = pause;
        self
    }
}

// ---------------------------------------------------------------- 清理

/// 自动清理的配置（状态报表用）与最近一次结果。
#[derive(Default)]
struct AutoState {
    next_auto_at: Option<DateTime<Utc>>,
    last_auto: Option<GcRunRecord>,
}

pub(crate) struct IndexGc {
    indexing: Arc<IndexingService>,
    queue: Option<Arc<dyn Queue>>,
    batch_size: usize,
    pause: Duration,
    auto_enabled: bool,
    auto_interval_hours: i64,
    auto_ttl_days: i64,
    /// 自动清理里不被存活链引用的 blob 的过期天数（`GC_ORPHAN_TTL_DAYS` 与 `auto_ttl_days` 中较小者）。
    auto_orphan_ttl_days: i64,
    /// `GC_RECENT_GRACE_HOURS`：`last_seen` 晚于「本轮开始 − 宽限」的 blob 一律不删（见模块说明）。
    recent_grace: chrono::Duration,
    /// 检索的链使用记录：还没写进库的使用，清理把这些链当作在用（不按过期删除）。
    chain_usage: Option<Arc<ChainUsageRecorder>>,
    /// 元数据已删、向量还没删成的 blob（删除失败或被停机打断）：下一轮开头重试。只在内存里。
    vector_retry: Mutex<BTreeSet<String>>,
    /// 会删数据的清理同一时刻只有一个。
    running: tokio::sync::Mutex<()>,
    /// 进程关闭中：进行中的清理在下一批之前停下。
    stopping: AtomicBool,
    state: Mutex<AutoState>,
}

impl IndexGc {
    pub(crate) fn new(
        indexing: Arc<IndexingService>,
        queue: Option<Arc<dyn Queue>>,
        settings: &GcSettings,
        chain_usage: Option<Arc<ChainUsageRecorder>>,
    ) -> Self {
        Self {
            indexing,
            queue,
            batch_size: settings.batch_size.max(1),
            pause: GC_BATCH_PAUSE,
            auto_enabled: settings.auto_enabled(),
            auto_interval_hours: i64::try_from(settings.auto_interval_hours).unwrap_or(i64::MAX),
            auto_ttl_days: settings.ttl_days,
            auto_orphan_ttl_days: settings.orphan_ttl_days.min(settings.ttl_days),
            // 配置上限 720 小时；这里再夹一次，换算不会溢出。
            recent_grace: chrono::Duration::hours(
                i64::try_from(settings.recent_grace_hours.min(MAX_GRACE_HOURS)).unwrap_or(0),
            ),
            chain_usage,
            vector_retry: Mutex::new(BTreeSet::new()),
            running: tokio::sync::Mutex::new(()),
            stopping: AtomicBool::new(false),
            state: Mutex::new(AutoState::default()),
        }
    }

    fn uow_factory(&self) -> &Arc<dyn UnitOfWorkFactory> {
        self.indexing.uow_factory()
    }

    fn stopping(&self) -> bool {
        self.stopping.load(Ordering::Relaxed)
    }

    fn lock(&self) -> OceResult<tokio::sync::MutexGuard<'_, ()>> {
        self.running
            .try_lock()
            .map_err(|_| OceError::Conflict("index gc is already running; retry later".to_owned()))
    }

    async fn inflight(&self) -> OceResult<BTreeSet<String>> {
        match &self.queue {
            Some(queue) => queue.inflight_set().await,
            None => Ok(BTreeSet::new()),
        }
    }

    /// 本轮的 blob 宽限下界：`last_seen` 不早于它的 blob 不删。
    fn seen_before(&self, started_at: DateTime<Utc>, cutoff: DateTime<Utc>) -> DateTime<Utc> {
        let grace_bound = started_at
            .checked_sub_signed(self.recent_grace)
            .unwrap_or(DateTime::<Utc>::MIN_UTC);
        cutoff.min(grace_bound)
    }

    /// 本进程里还有没写进库的检索使用记录的链（清理不删）。
    fn chain_in_use(&self, chain_id: &str) -> bool {
        self.chain_usage
            .as_ref()
            .is_some_and(|usage| usage.in_use(chain_id))
    }

    /// 一个写事务里复核并删除一批 blob，提交后删向量。
    async fn delete_blob_batch(
        &self,
        names: &[String],
        last_seen_before: DateTime<Utc>,
    ) -> OceResult<DeletedBlobs> {
        let deleted = {
            let uow = self.uow_factory().begin().await?;
            let deleted = uow
                .blobs()
                .delete_unreferenced(names, Some(last_seen_before))
                .await?;
            uow.commit().await?;
            deleted
        };
        self.delete_vectors_of(&deleted.blob_names).await?;
        Ok(deleted)
    }

    /// 删掉元数据已提交删除的 blob 的向量：先登记进重试表（本函数被取消时名字仍在），按 blob 占用嵌入闸、
    /// 复核元数据库里已没有它们再删（被重新上传的不删），成功后从重试表去掉。
    async fn delete_vectors_of(&self, names: &[String]) -> OceResult<()> {
        if names.is_empty() {
            return Ok(());
        }
        self.vector_retry
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .extend(names.iter().cloned());
        self.indexing.delete_vectors_if_gone(names).await?;
        let mut retry = self.vector_retry.lock().unwrap_or_else(|p| p.into_inner());
        for name in names {
            retry.remove(name);
        }
        Ok(())
    }

    /// 重试上一轮没删成的向量（同样先复核）；失败只记日志，不挡本轮的元数据清理。
    async fn retry_vector_deletes(&self) {
        let pending: Vec<String> = self
            .vector_retry
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .cloned()
            .collect();
        for batch in pending.chunks(self.batch_size) {
            if let Err(error) = self.delete_vectors_of(batch).await {
                warn!(%error, pending = pending.len(), "重试删除已清理 blob 的向量失败（下一轮再试）");
                return;
            }
        }
    }

    /// 手动 GC（`/admin/gc`）：`limit` 是本次最多检查的过期 blob 数。链与 blob 都按 `ttl_days` 判定过期。
    pub(crate) async fn run(
        &self,
        ttl_days: i64,
        dry_run: bool,
        limit: i64,
    ) -> OceResult<GcResult> {
        let _guard = if dry_run { None } else { Some(self.lock()?) };
        self.run_locked(ttl_days, ttl_days, dry_run, limit).await
    }

    /// `orphan_ttl_days`：不被任何存活链引用的 blob 的过期天数（不晚于链的 `ttl_days`）。
    async fn run_locked(
        &self,
        ttl_days: i64,
        orphan_ttl_days: i64,
        dry_run: bool,
        limit: i64,
    ) -> OceResult<GcResult> {
        let started = Instant::now();
        let started_at = Utc::now();
        let ttl = ttl_days.clamp(-MAX_TTL_DAYS, MAX_TTL_DAYS);
        let orphan_ttl = orphan_ttl_days.clamp(-MAX_TTL_DAYS, MAX_TTL_DAYS).min(ttl);
        // 链按 `cutoff` 判定存活；blob 的 `last_seen` 按自己的截止时间（再叠加宽限）判定。
        let cutoff = cutoff_for(ttl);
        let seen_before = self.seen_before(started_at, cutoff_for(orphan_ttl));
        if !dry_run {
            self.retry_vector_deletes().await;
        }
        let expired_chains = {
            let uow = self.uow_factory().begin_read().await?;
            uow.chains().find_expired(ttl).await?
        };
        let inflight = self.inflight().await?;
        let mut result = GcResult {
            dry_run,
            ttl_days,
            orphan_ttl_days: orphan_ttl,
            expired_chains: count(expired_chains.len()),
            ..Default::default()
        };
        // 先删过期链：之后它们的成员才可能变成「不被存活链引用」。dry_run 不删，候选查询本来就只认存活链。
        if !dry_run {
            for chain_id in &expired_chains {
                if self.stopping() {
                    break;
                }
                if self.chain_in_use(chain_id) {
                    info!(
                        chain_id = chain_id.as_str(),
                        "过期链刚被检索使用（记录尚未写进库），本轮不删"
                    );
                    continue;
                }
                let uow = self.uow_factory().begin().await?;
                let deleted = uow.chains().delete_if_expired(chain_id, cutoff).await?;
                uow.commit().await?;
                if deleted {
                    result.deleted_chains += 1;
                }
            }
        }
        let limit = limit.max(0);
        let batch = count(self.batch_size);
        let mut cursor: Option<String> = None;
        let mut examined = 0i64;
        while examined < limit && !self.stopping() {
            let page_size = (limit - examined).min(batch);
            let (page_len, deletable, vectors) = {
                let uow = self.uow_factory().begin_read().await?;
                let page = uow
                    .blobs()
                    .find_unreferenced_expired(cutoff, seen_before, cursor.as_deref(), page_size)
                    .await?;
                cursor = page.last().cloned();
                let page_len = count(page.len());
                let deletable: Vec<String> =
                    page.into_iter().filter(|n| !inflight.contains(n)).collect();
                let vectors = uow.blobs().count_chunk_links(&deletable).await?;
                (page_len, deletable, vectors)
            };
            if page_len == 0 {
                break;
            }
            examined += page_len;
            result.expired_blobs += page_len;
            result.deletable_blobs += count(deletable.len());
            result.skipped_inflight += page_len - count(deletable.len());
            result.deletable_vectors += vectors;
            if !dry_run && !deletable.is_empty() {
                let deleted = self.delete_blob_batch(&deletable, seen_before).await?;
                result.deleted_blobs += count(deleted.blob_names.len());
                result.deleted_vectors += deleted.chunk_links;
                result.batches += 1;
                tokio::time::sleep(self.pause).await;
            }
            if page_len < page_size {
                break;
            }
        }
        result.elapsed_ms = millis(started.elapsed());
        Ok(result)
    }

    /// 删除指定链，再删只属于这些链的 blob。逐条链处理：先删链（一个短写事务里锁链、读成员、删链，读到的就是
    /// 被删掉的那个版本的成员），再按批删它的成员里已不被任何链引用、且不在宽限内的 blob；
    /// 多条要删的链共享的 blob 在处理到最后一条时才变成无引用而被删。dry_run 按同样的顺序模拟
    /// （把已处理过的链当作已删除），结果与实删一致。
    pub(crate) async fn delete_chains(
        &self,
        chain_ids: &[String],
        dry_run: bool,
    ) -> OceResult<DeleteChainsResult> {
        let started = Instant::now();
        let ids = normalize_chain_ids(chain_ids)?;
        let _guard = if dry_run { None } else { Some(self.lock()?) };
        let started_at = Utc::now();
        let seen_before = self.seen_before(started_at, started_at);
        if !dry_run {
            self.retry_vector_deletes().await;
        }
        let inflight = self.inflight().await?;
        let mut result = DeleteChainsResult {
            dry_run,
            requested_chains: count(ids.len()),
            ..Default::default()
        };
        let mut handled: Vec<String> = Vec::new();
        for chain_id in &ids {
            let members: Option<Vec<String>> = if dry_run {
                let uow = self.uow_factory().begin_read().await?;
                if uow.chains().exists(chain_id).await? {
                    Some(
                        uow.chains()
                            .get_members(chain_id)
                            .await?
                            .into_iter()
                            .collect(),
                    )
                } else {
                    None
                }
            } else {
                let uow = self.uow_factory().begin().await?;
                let members = uow.chains().delete_returning_members(chain_id).await?;
                uow.commit().await?;
                members
            };
            let Some(members) = members else {
                result.missing_chain_ids.push(chain_id.clone());
                continue;
            };
            result.found_chains += 1;
            result.member_blobs += count(members.len());
            handled.push(chain_id.clone());
            if !dry_run {
                result.deleted_chains += 1;
            }
            // 实删时链已删除，判定引用不必排除任何链；dry_run 时把已处理的链当作已删除。
            let exclude: &[String] = if dry_run { &handled } else { &[] };
            for batch in members.chunks(self.batch_size) {
                let (deletable, vectors, skipped, recent) = {
                    let uow = self.uow_factory().begin_read().await?;
                    let unreferenced = uow.blobs().find_unreferenced(batch, exclude).await?;
                    let total = unreferenced.len();
                    let (old, fresh): (Vec<_>, Vec<_>) = unreferenced
                        .into_iter()
                        .partition(|(_, seen)| *seen < seen_before);
                    let deletable: Vec<String> = old
                        .into_iter()
                        .map(|(name, _)| name)
                        .filter(|n| !inflight.contains(n))
                        .collect();
                    let vectors = uow.blobs().count_chunk_links(&deletable).await?;
                    let recent = count(fresh.len());
                    let skipped = count(total - fresh.len() - deletable.len());
                    (deletable, vectors, skipped, recent)
                };
                result.deletable_blobs += count(deletable.len());
                result.deletable_vectors += vectors;
                result.skipped_inflight += skipped;
                result.skipped_recent += recent;
                if dry_run || deletable.is_empty() {
                    continue;
                }
                let deleted = self.delete_blob_batch(&deletable, seen_before).await?;
                result.deleted_blobs += count(deleted.blob_names.len());
                result.deleted_vectors += deleted.chunk_links;
                tokio::time::sleep(self.pause).await;
            }
        }
        result.elapsed_ms = millis(started.elapsed());
        Ok(result)
    }

    pub(crate) async fn list_chains(&self) -> OceResult<ChainListResult> {
        let summaries = {
            let uow = self.uow_factory().begin_read().await?;
            uow.chains().list_summaries().await?
        };
        let ttl = self.auto_enabled.then_some(self.auto_ttl_days);
        let chains: Vec<ChainListItem> = summaries
            .into_iter()
            .map(|summary| {
                let last_active_at = summary.last_active_at();
                ChainListItem {
                    expires_at: ttl.and_then(|days| {
                        last_active_at.checked_add_signed(chrono::Duration::days(days))
                    }),
                    last_active_at,
                    summary,
                }
            })
            .collect();
        Ok(ChainListResult {
            total: count(chains.len()),
            auto_gc_ttl_days: ttl,
            chains,
        })
    }

    pub(crate) fn status(&self) -> GcStatus {
        let state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        GcStatus {
            auto_enabled: self.auto_enabled,
            auto_interval_hours: self.auto_interval_hours,
            ttl_days: self.auto_ttl_days,
            orphan_ttl_days: self.auto_orphan_ttl_days,
            running: self.running.try_lock().is_err(),
            next_auto_at: state.next_auto_at,
            last_auto: state.last_auto.clone(),
        }
    }

    fn set_next_auto(&self, at: Option<DateTime<Utc>>) {
        self.state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .next_auto_at = at;
    }

    /// 自动清理一轮：不限条数，跑到没有候选为止；已有清理在运行就跳过本轮。结果记日志并留作状态报表。
    pub(crate) async fn run_auto(&self) {
        let started_at = Utc::now();
        let (ttl_days, orphan_ttl_days) = (self.auto_ttl_days, self.auto_orphan_ttl_days);
        let record = match self.running.try_lock() {
            Err(_) => {
                info!(ttl_days, "索引自动清理跳过：已有清理在运行");
                GcRunRecord {
                    started_at,
                    finished_at: Utc::now(),
                    skipped: true,
                    result: None,
                    error: None,
                }
            }
            Ok(_guard) => {
                let outcome = self
                    .run_locked(ttl_days, orphan_ttl_days, false, i64::MAX)
                    .await;
                match &outcome {
                    Ok(r) => {
                        info!(
                            ttl_days,
                            orphan_ttl_days,
                            expired_chains = r.expired_chains,
                            deleted_chains = r.deleted_chains,
                            expired_blobs = r.expired_blobs,
                            deleted_blobs = r.deleted_blobs,
                            deleted_vectors = r.deleted_vectors,
                            skipped_inflight = r.skipped_inflight,
                            batches = r.batches,
                            elapsed_ms = r.elapsed_ms,
                            "索引自动清理完成"
                        );
                        if r.deleted_blobs > 0 {
                            // 删向量释放了大量堆内存：请后台整理任务择机还给系统（有防抖）。
                            oce_alloc::request_trim();
                        }
                    }
                    Err(error) => warn!(ttl_days, %error, "索引自动清理失败"),
                }
                GcRunRecord {
                    started_at,
                    finished_at: Utc::now(),
                    skipped: false,
                    error: outcome.as_ref().err().map(ToString::to_string),
                    result: outcome.ok(),
                }
            }
        };
        self.state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .last_auto = Some(record);
    }
}

/// 去空白、去重（保序）；允许直接贴 checkpoint 令牌 `{chain_id}:{version}`。
fn normalize_chain_ids(raw: &[String]) -> OceResult<Vec<String>> {
    let mut seen = BTreeSet::new();
    let mut ids = Vec::new();
    for item in raw {
        let item = item.trim();
        if item.is_empty() {
            continue;
        }
        let id = Chain::parse_checkpoint_token(item)
            .map(|(chain_id, _)| chain_id)
            .unwrap_or_else(|| item.to_owned());
        if seen.insert(id.clone()) {
            ids.push(id);
        }
    }
    if ids.is_empty() || ids.len() > MAX_DELETE_CHAINS {
        return Err(OceError::Validation {
            message: format!("chain_ids must contain 1 to {MAX_DELETE_CHAINS} chain ids"),
            code: "INVALID_CHAIN_IDS".to_owned(),
            details: Default::default(),
        });
    }
    Ok(ids)
}

// ---------------------------------------------------------------- 自动清理

/// 后台自动清理（`GC_AUTO_INTERVAL_HOURS` / `GC_TTL_DAYS`）：启动后等 `GC_AUTO_INITIAL_DELAY_SECONDS` 跑第一轮，
/// 之后每隔一个间隔跑一轮。关闭时设停止标记，进行中的一轮在下一批之前停下。
pub(crate) struct AutoGc {
    gc: Arc<IndexGc>,
    initial_delay: Duration,
    interval: Duration,
    stop: Arc<Notify>,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl AutoGc {
    /// 自动清理关闭时返回 `None`。
    pub(crate) fn new(gc: Arc<IndexGc>, settings: &GcSettings) -> Option<Self> {
        if !settings.auto_enabled() {
            return None;
        }
        Some(Self::with_timing(
            gc,
            Duration::from_secs(settings.auto_initial_delay_seconds),
            Duration::from_secs(settings.auto_interval_hours.saturating_mul(3600)),
        ))
    }

    fn with_timing(gc: Arc<IndexGc>, initial_delay: Duration, interval: Duration) -> Self {
        Self {
            gc,
            initial_delay,
            interval: interval.max(Duration::from_millis(1)),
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
        let gc = self.gc.clone();
        let stop = self.stop.clone();
        let (initial_delay, interval) = (self.initial_delay, self.interval);
        *task = Some(tokio::spawn(async move {
            let mut delay = initial_delay;
            loop {
                gc.set_next_auto(
                    chrono::Duration::from_std(delay)
                        .ok()
                        .and_then(|d| Utc::now().checked_add_signed(d)),
                );
                tokio::select! {
                    () = tokio::time::sleep(delay) => {}
                    () = stop.notified() => return,
                }
                gc.run_auto().await;
                if gc.stopping() {
                    return;
                }
                delay = interval;
            }
        }));
    }

    /// 通知停下（不等待）：进行中的一轮在下一批之前退出，等待中的任务立即返回。
    pub(crate) fn request_stop(&self) {
        self.gc.stopping.store(true, Ordering::Relaxed);
        self.stop.notify_one();
    }

    pub(crate) async fn shutdown(&self) {
        let handle = self.task.lock().ok().and_then(|mut t| t.take());
        let Some(mut handle) = handle else {
            return;
        };
        self.request_stop();
        if tokio::time::timeout(AUTO_GC_SHUTDOWN_WAIT, &mut handle)
            .await
            .is_err()
        {
            warn!("索引自动清理未在时限内停下，已中止");
            handle.abort();
        }
        self.gc.set_next_auto(None);
    }
}

impl Drop for AutoGc {
    fn drop(&mut self) {
        // 没有经 `shutdown` 就被释放：中止后台任务，不让它在连接池关闭后继续跑。
        let task = match self.task.get_mut() {
            Ok(task) => task.take(),
            Err(poisoned) => poisoned.into_inner().take(),
        };
        if let Some(handle) = task {
            handle.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use async_trait::async_trait;
    use oce_core::ports::UnitOfWork;

    use super::*;

    struct NoDb;

    #[async_trait]
    impl UnitOfWorkFactory for NoDb {
        async fn begin(&self) -> OceResult<Box<dyn UnitOfWork>> {
            Err(OceError::infra("no db"))
        }
    }

    #[test]
    fn chain_usage_is_throttled_per_chain() {
        let recorder = ChainUsageRecorder::new(Arc::new(NoDb));
        let t0 = Instant::now();
        assert!(recorder.claim("a", t0));
        assert!(
            !recorder.claim("a", t0 + Duration::from_secs(599)),
            "间隔内不再写"
        );
        assert!(recorder.claim("b", t0), "各链独立节流");
        assert!(recorder.claim("a", t0 + CHAIN_USAGE_WRITE_INTERVAL));
        // 表满时先清掉过了间隔的条目，仍然有界。
        let later = t0 + CHAIN_USAGE_WRITE_INTERVAL * 3;
        for i in 0..CHAIN_USAGE_MAX_ENTRIES + 10 {
            assert!(recorder.claim(&format!("c{i}"), later));
        }
        assert!(recorder.lock().recent.len() <= CHAIN_USAGE_MAX_ENTRIES);
        assert!(recorder.lock().unsaved.len() <= CHAIN_USAGE_MAX_ENTRIES);
        // 没有 tokio 运行时时 note 不写库也不 panic，并放开节流位。
        let recorder = Arc::new(recorder);
        recorder.note("z");
        assert!(recorder.claim("z", Instant::now()));
    }

    /// 写库一直失败：重试用尽后放开节流位（下一次检索重新写），这条链仍记为在用（GC 不删）；排空不挂住。
    #[tokio::test]
    async fn failed_chain_usage_write_releases_slot_and_keeps_chain_in_use() {
        let recorder = Arc::new(
            ChainUsageRecorder::new(Arc::new(NoDb)).with_retry_pause(Duration::from_millis(1)),
        );
        assert!(!recorder.in_use("a"));
        recorder.note("a");
        assert!(recorder.in_use("a"), "记下即在用，写库排队期间 GC 也不删");
        recorder.drain(Duration::from_secs(5)).await;
        assert_eq!(recorder.lock().inflight, 0);
        assert!(recorder.in_use("a"), "没写进库：仍当作在用");
        assert!(
            recorder.claim("a", Instant::now()),
            "失败后放开节流位，下一次检索重新写"
        );
    }

    #[test]
    fn normalize_chain_ids_dedups_tokens_and_bounds() {
        let id = "0123456789abcdef0123456789abcdef".to_owned();
        let ids = normalize_chain_ids(&[
            format!(" {id}:7 "),
            id.clone(),
            String::new(),
            "other".into(),
        ])
        .unwrap();
        assert_eq!(ids, vec![id, "other".to_owned()]);
        assert!(normalize_chain_ids(&[]).is_err());
        assert!(normalize_chain_ids(&["  ".into()]).is_err());
        let many: Vec<String> = (0..=MAX_DELETE_CHAINS).map(|i| format!("c{i}")).collect();
        assert!(matches!(
            normalize_chain_ids(&many),
            Err(OceError::Validation { .. })
        ));
        assert_eq!(
            normalize_chain_ids(&many[..MAX_DELETE_CHAINS])
                .unwrap()
                .len(),
            100
        );
    }
}
