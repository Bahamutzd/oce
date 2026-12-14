//! 索引清理（GC）：记录链的最后使用时间、安全 GC、按链删除与自动清理。
//!
//! 过期判定（同一轮用同一个 `cutoff = now - ttl_days`）：
//! - 链：`max(updated_at, last_used_at) < cutoff`——这段时间既没同步推进、也没被检索使用；
//! - blob：`last_seen < cutoff`（这段时间没上传、也没随所在链同步刷新）**且**不被任何存活链引用。
//!   只被检索、长期不同步的链，成员的 `last_seen` 会很旧，但链本身存活，成员一个都不删。
//!
//! 删除分批进行，每批一个短写事务，删前在同一事务里复核（`BlobRepository::delete_unreferenced`：
//! 期间被并发 checkpoint 加进链或刚刷新过 `last_seen` 的 blob 不删），批间暂停让出写锁；
//! 队列在飞的 blob 跳过；向量在元数据提交后按实际删除的名字删除。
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

/// 检索按 checkpoint 使用某条链时记录 `chains.last_used_at`：按链节流、后台写库，不阻塞检索，失败只记日志。
pub(crate) struct ChainUsageRecorder {
    uow_factory: Arc<dyn UnitOfWorkFactory>,
    interval: Duration,
    /// chain_id -> 上次发起写入的时刻。
    recent: Mutex<HashMap<String, Instant>>,
}

impl ChainUsageRecorder {
    pub(crate) fn new(uow_factory: Arc<dyn UnitOfWorkFactory>) -> Self {
        Self {
            uow_factory,
            interval: CHAIN_USAGE_WRITE_INTERVAL,
            recent: Mutex::new(HashMap::new()),
        }
    }

    /// 记一次检索使用。写库在后台任务里做（SQLite 写事务可能要排在建索引后面），检索不等它。
    pub(crate) fn note(&self, chain_id: &str) {
        if !self.claim(chain_id, Instant::now()) {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let factory = self.uow_factory.clone();
        let chain_id = chain_id.to_owned();
        runtime.spawn(async move {
            let result = async {
                let uow = factory.begin().await?;
                uow.chains().touch_last_used(&chain_id).await?;
                uow.commit().await
            }
            .await;
            if let Err(error) = result {
                // 不重试：下一个间隔后的检索会再写；过期以天计，漏记几次无妨。
                warn!(chain_id = chain_id.as_str(), %error, "记录链最后使用时间失败");
            }
        });
    }

    /// 这条链是否轮到写库（是则占下这一轮）。
    fn claim(&self, chain_id: &str, now: Instant) -> bool {
        let mut recent = self.recent.lock().unwrap_or_else(|p| p.into_inner());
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
        true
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
    ) -> Self {
        Self {
            indexing,
            queue,
            batch_size: settings.batch_size.max(1),
            pause: GC_BATCH_PAUSE,
            auto_enabled: settings.auto_enabled(),
            auto_interval_hours: i64::try_from(settings.auto_interval_hours).unwrap_or(i64::MAX),
            auto_ttl_days: settings.ttl_days,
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

    /// 一个写事务里复核并删除一批 blob，提交后删向量。
    async fn delete_blob_batch(
        &self,
        names: &[String],
        last_seen_before: Option<DateTime<Utc>>,
    ) -> OceResult<DeletedBlobs> {
        let deleted = {
            let uow = self.uow_factory().begin().await?;
            let deleted = uow
                .blobs()
                .delete_unreferenced(names, last_seen_before)
                .await?;
            uow.commit().await?;
            deleted
        };
        // 元数据已提交：向量删除失败时这些向量成为孤儿（检索按 blob 范围过滤，看不到它们），与原 GC 相同。
        self.indexing.delete_vectors(&deleted.blob_names).await?;
        Ok(deleted)
    }

    /// 手动 GC（`/admin/gc`）：`limit` 是本次最多检查的过期 blob 数。
    pub(crate) async fn run(
        &self,
        ttl_days: i64,
        dry_run: bool,
        limit: i64,
    ) -> OceResult<GcResult> {
        let _guard = if dry_run { None } else { Some(self.lock()?) };
        self.run_locked(ttl_days, dry_run, limit).await
    }

    async fn run_locked(&self, ttl_days: i64, dry_run: bool, limit: i64) -> OceResult<GcResult> {
        let started = Instant::now();
        let ttl = ttl_days.clamp(-MAX_TTL_DAYS, MAX_TTL_DAYS);
        let cutoff = cutoff_for(ttl);
        let expired_chains = {
            let uow = self.uow_factory().begin_read().await?;
            uow.chains().find_expired(ttl).await?
        };
        let inflight = self.inflight().await?;
        let mut result = GcResult {
            dry_run,
            ttl_days,
            expired_chains: count(expired_chains.len()),
            ..Default::default()
        };
        // 先删过期链：之后它们的成员才可能变成「不被存活链引用」。dry_run 不删，候选查询本来就只认存活链。
        if !dry_run {
            for chain_id in &expired_chains {
                if self.stopping() {
                    break;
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
                    .find_unreferenced_expired(cutoff, cursor.as_deref(), page_size)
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
                let deleted = self.delete_blob_batch(&deletable, Some(cutoff)).await?;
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

    /// 删除指定链，再删只属于这些链的 blob。逐条链处理：先删链（一个短事务），再按批删它的成员里已不被任何链引用的 blob；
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
        let inflight = self.inflight().await?;
        let mut result = DeleteChainsResult {
            dry_run,
            requested_chains: count(ids.len()),
            ..Default::default()
        };
        let mut handled: Vec<String> = Vec::new();
        for chain_id in &ids {
            let members: Option<Vec<String>> = {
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
            };
            let Some(members) = members else {
                result.missing_chain_ids.push(chain_id.clone());
                continue;
            };
            result.found_chains += 1;
            result.member_blobs += count(members.len());
            handled.push(chain_id.clone());
            if !dry_run {
                let uow = self.uow_factory().begin().await?;
                uow.chains().delete(chain_id).await?;
                uow.commit().await?;
                result.deleted_chains += 1;
            }
            // 实删时链已删除，判定引用不必排除任何链；dry_run 时把已处理的链当作已删除。
            let exclude: &[String] = if dry_run { &handled } else { &[] };
            for batch in members.chunks(self.batch_size) {
                let (deletable, vectors, skipped) = {
                    let uow = self.uow_factory().begin_read().await?;
                    let unreferenced = uow.blobs().find_unreferenced(batch, exclude).await?;
                    let total = unreferenced.len();
                    let deletable: Vec<String> = unreferenced
                        .into_iter()
                        .filter(|n| !inflight.contains(n))
                        .collect();
                    let vectors = uow.blobs().count_chunk_links(&deletable).await?;
                    let skipped = count(total - deletable.len());
                    (deletable, vectors, skipped)
                };
                result.deletable_blobs += count(deletable.len());
                result.deletable_vectors += vectors;
                result.skipped_inflight += skipped;
                if dry_run || deletable.is_empty() {
                    continue;
                }
                let deleted = self.delete_blob_batch(&deletable, None).await?;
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
        let ttl_days = self.auto_ttl_days;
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
                let outcome = self.run_locked(ttl_days, false, i64::MAX).await;
                match &outcome {
                    Ok(r) => {
                        info!(
                            ttl_days,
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

    pub(crate) async fn shutdown(&self) {
        let handle = self.task.lock().ok().and_then(|mut t| t.take());
        let Some(mut handle) = handle else {
            return;
        };
        self.gc.stopping.store(true, Ordering::Relaxed);
        self.stop.notify_one();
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
        assert!(recorder.recent.lock().unwrap().len() <= CHAIN_USAGE_MAX_ENTRIES);
        // 没有 tokio 运行时时 note 只占位、不写库也不 panic。
        recorder.note("z");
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
