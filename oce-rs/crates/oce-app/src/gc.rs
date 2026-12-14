//! 索引清理（GC）：记录链的最后使用时间与安全 GC。
//!
//! 过期判定（同一轮用同一个 `cutoff = now - ttl_days`）：
//! - 链：`max(updated_at, last_used_at) < cutoff`——这段时间既没同步推进、也没被检索使用；
//! - blob：`last_seen < cutoff`（这段时间没上传、也没随所在链同步刷新）**且**不被任何存活链引用。
//!   只被检索、长期不同步的链，成员的 `last_seen` 会很旧，但链本身存活，成员一个都不删。
//!
//! 删除分批进行，每批一个短写事务，删前在同一事务里复核（`BlobRepository::delete_unreferenced`：
//! 期间被并发 checkpoint 加进链或刚刷新过 `last_seen` 的 blob 不删），批间暂停让出写锁；
//! 队列在飞的 blob 跳过；向量在元数据提交后按实际删除的名字删除。
//! 会删数据的清理同一时刻只有一个（并发的手动 GC 返回冲突）；dry_run 不占用。

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use oce_core::ports::{DeletedBlobs, Queue, UnitOfWorkFactory};
use oce_core::{OceError, OceResult};
use tracing::warn;

use crate::api::GcResult;
use crate::indexing::IndexingService;

/// 同一条链两次记录使用时间的最短间隔：频繁检索时每条链约 10 分钟最多一次写事务；过期以天计，这点粒度无关紧要。
const CHAIN_USAGE_WRITE_INTERVAL: Duration = Duration::from_secs(600);
/// 节流表最多记多少条链（链很少；超出时先清掉已过间隔的条目）。
const CHAIN_USAGE_MAX_ENTRIES: usize = 4096;
/// 两批删除之间的暂停：让同步 / 建索引的写事务有机会拿到写锁（SQLite 的写锁不排队）。
const GC_BATCH_PAUSE: Duration = Duration::from_millis(50);
/// 每批（一个写事务）最多删除的 blob 数；批间暂停让出写锁。
const GC_BATCH_SIZE: usize = 500;
/// TTL 取值范围（天）：手动接口接受任意整数，换算时间前先夹住，避免溢出。
const MAX_TTL_DAYS: i64 = 36_500;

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

pub(crate) struct IndexGc {
    indexing: Arc<IndexingService>,
    queue: Option<Arc<dyn Queue>>,
    batch_size: usize,
    pause: Duration,
    /// 会删数据的清理同一时刻只有一个。
    running: tokio::sync::Mutex<()>,
}

impl IndexGc {
    pub(crate) fn new(indexing: Arc<IndexingService>, queue: Option<Arc<dyn Queue>>) -> Self {
        Self {
            indexing,
            queue,
            batch_size: GC_BATCH_SIZE,
            pause: GC_BATCH_PAUSE,
            running: tokio::sync::Mutex::new(()),
        }
    }

    fn uow_factory(&self) -> &Arc<dyn UnitOfWorkFactory> {
        self.indexing.uow_factory()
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
        while examined < limit {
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
}
