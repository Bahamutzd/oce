//! 索引清理（GC）相关：记录链的最后使用时间。
//!
//! 检索按 checkpoint 使用某条链时刷新 `chains.last_used_at`；GC 判定链过期用 `max(updated_at, last_used_at)`，
//! 只检索、长期不同步的链不会被误判过期。

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use oce_core::ports::UnitOfWorkFactory;
use tracing::warn;

/// 同一条链两次记录使用时间的最短间隔：频繁检索时每条链约 10 分钟最多一次写事务；过期以天计，这点粒度无关紧要。
const CHAIN_USAGE_WRITE_INTERVAL: Duration = Duration::from_secs(600);
/// 节流表最多记多少条链（链很少；超出时先清掉已过间隔的条目）。
const CHAIN_USAGE_MAX_ENTRIES: usize = 4096;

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

#[cfg(test)]
mod tests {
    use async_trait::async_trait;
    use oce_core::ports::UnitOfWork;
    use oce_core::{OceError, OceResult};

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
