//! rerank 结果的进程内缓存（LRU + TTL）。
//!
//! 远端 rerank 模型对同一输入每次返回的分数有细微波动，取整只能消除小于精度的噪声，
//! 跨过取整边界或 `min_score` 阈值的候选仍会时有时无。缓存让「候选不变的同一查询」直接复用上次的
//! 幸存者与分数，结果逐位一致。键为（查询文本、rerank 模型、指令、输入裁剪标识、按顺序的候选内容哈希）的 SHA-256：
//! 裁剪方式或参数（`RERANK_INPUT_*`）不同时送给模型的文本不同，分数不能混用。

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use oce_core::SearchHit;
use sha2::{Digest, Sha256};

pub type CacheKey = [u8; 32];

/// 缓存值：幸存者在【输入候选列表】里的下标与（已取整的）分数，按最终顺序排列。
pub type CachedSurvivors = Vec<(usize, f64)>;

struct Entry {
    survivors: CachedSurvivors,
    stored_at: Instant,
    /// 最近使用序号，LRU 淘汰最小者。
    used: u64,
}

struct Inner {
    entries: HashMap<CacheKey, Entry>,
    tick: u64,
}

pub struct RerankCache {
    capacity: usize,
    ttl: Duration,
    inner: Mutex<Inner>,
}

impl RerankCache {
    /// `capacity == 0` 或 `ttl_seconds <= 0` 返回 `None`（关闭）。
    pub fn new(capacity: usize, ttl_seconds: f64) -> Option<Self> {
        if capacity == 0 || ttl_seconds.is_nan() || ttl_seconds <= 0.0 || ttl_seconds.is_infinite()
        {
            return None;
        }
        Some(Self {
            capacity,
            ttl: Duration::from_secs_f64(ttl_seconds),
            inner: Mutex::new(Inner {
                entries: HashMap::new(),
                tick: 0,
            }),
        })
    }

    pub fn get(&self, key: &CacheKey) -> Option<CachedSurvivors> {
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        inner.tick += 1;
        let tick = inner.tick;
        let expired = match inner.entries.get_mut(key) {
            Some(entry) if entry.stored_at.elapsed() <= self.ttl => {
                entry.used = tick;
                return Some(entry.survivors.clone());
            }
            Some(_) => true,
            None => false,
        };
        if expired {
            inner.entries.remove(key);
        }
        None
    }

    pub fn put(&self, key: CacheKey, survivors: CachedSurvivors) {
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        inner.tick += 1;
        let tick = inner.tick;
        if !inner.entries.contains_key(&key) && inner.entries.len() >= self.capacity {
            // 先清过期项；仍然满则淘汰最久未使用的一项（容量几百条，线性扫描足够）。
            let ttl = self.ttl;
            inner.entries.retain(|_, e| e.stored_at.elapsed() <= ttl);
            if inner.entries.len() >= self.capacity {
                if let Some(oldest) = inner
                    .entries
                    .iter()
                    .min_by_key(|(_, e)| e.used)
                    .map(|(k, _)| *k)
                {
                    inner.entries.remove(&oldest);
                }
            }
        }
        inner.entries.insert(
            key,
            Entry {
                survivors,
                stored_at: Instant::now(),
                used: tick,
            },
        );
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .entries
            .len()
    }

    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// 候选文档的内容哈希：与发给 rerank 的文档文本（路径、行号、正文）一一对应，
/// 有 `content_hash` 时用它代替正文以省去哈希整段内容。
fn hit_digest(hit: &SearchHit) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(hit.path.as_bytes());
    h.update([0]);
    h.update(hit.start_line.to_le_bytes());
    h.update(hit.end_line.to_le_bytes());
    if hit.content_hash.is_empty() {
        h.update(hit.content.as_bytes());
    } else {
        h.update(hit.content_hash.as_bytes());
    }
    h.finalize().into()
}

/// `input` 是输入裁剪标识（`RerankInputConfig::cache_tag`：模式、预算、算法版本等）。
pub fn cache_key(
    query: &str,
    model: &str,
    instruct: Option<&str>,
    input: &str,
    hits: &[SearchHit],
) -> CacheKey {
    let mut h = Sha256::new();
    // 各字段带长度前缀，避免字段边界歧义。
    for part in [query, model, instruct.unwrap_or(""), input] {
        h.update((part.len() as u64).to_le_bytes());
        h.update(part.as_bytes());
    }
    h.update((hits.len() as u64).to_le_bytes());
    for hit in hits {
        h.update(hit_digest(hit));
    }
    h.finalize().into()
}

/// 把分数取整到 `precision` 位小数。幂等：已取整的值再取整不变。
pub fn round_score(score: f64, precision: usize) -> f64 {
    if !score.is_finite() {
        return score;
    }
    let scale = 10f64.powi(precision.min(12) as i32);
    (score * scale).round() / scale
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hit(path: &str, hash: &str) -> SearchHit {
        SearchHit {
            blob_name: "b".into(),
            path: path.into(),
            content: "c".into(),
            score: 0.0,
            content_hash: hash.into(),
            start_line: 1,
            end_line: 2,
        }
    }

    #[test]
    fn key_depends_on_query_model_input_and_ordered_candidates() {
        let a = [hit("a", "1"), hit("b", "2")];
        let b = [hit("b", "2"), hit("a", "1")];
        let chars = "chars:32000";
        let k = cache_key("q", "m", None, chars, &a);
        assert_eq!(k, cache_key("q", "m", None, chars, &a));
        assert_ne!(k, cache_key("q2", "m", None, chars, &a));
        assert_ne!(k, cache_key("q", "m2", None, chars, &a));
        assert_ne!(k, cache_key("q", "m", Some("i"), chars, &a));
        assert_ne!(k, cache_key("q", "m", None, chars, &b));
        // 裁剪方式或参数不同：新旧模式不会串用缓存。
        assert_ne!(k, cache_key("q", "m", None, "chars:24000", &a));
        assert_ne!(
            k,
            cache_key("q", "m", None, "evidence-v1:8000:64:512:4:head", &a)
        );
        assert_ne!(
            cache_key("q", "m", None, "evidence-v1:8000:64:512:4:head", &a),
            cache_key("q", "m", None, "evidence-v1:6000:64:512:4:head", &a)
        );
        // 长度前缀：字段边界移动不会撞键。
        assert_ne!(
            cache_key("q", "m", Some("ab"), "c", &a),
            cache_key("q", "m", Some("a"), "bc", &a)
        );
    }

    #[test]
    fn disabled_when_capacity_or_ttl_is_zero() {
        assert!(RerankCache::new(0, 600.0).is_none());
        assert!(RerankCache::new(8, 0.0).is_none());
        assert!(RerankCache::new(8, 1.0).is_some());
    }

    #[test]
    fn evicts_least_recently_used_and_expires() {
        let cache = RerankCache::new(2, 600.0).unwrap();
        let (k1, k2, k3) = ([1u8; 32], [2u8; 32], [3u8; 32]);
        cache.put(k1, vec![(0, 0.5)]);
        cache.put(k2, vec![(1, 0.4)]);
        assert!(cache.get(&k1).is_some()); // k1 变成最近使用
        cache.put(k3, vec![]);
        assert!(cache.get(&k2).is_none(), "k2 最久未用，应被淘汰");
        assert!(cache.get(&k1).is_some() && cache.get(&k3).is_some());
        assert_eq!(cache.len(), 2);

        let short = RerankCache::new(2, 0.05).unwrap();
        short.put(k1, vec![(0, 0.5)]);
        assert!(short.get(&k1).is_some());
        std::thread::sleep(Duration::from_millis(80));
        assert!(short.get(&k1).is_none(), "超过 TTL 后失效");
        assert!(short.is_empty());
    }

    #[test]
    fn round_score_is_idempotent() {
        for x in [0.0, 0.1234567, 0.9995, 0.0005, 1.0, 0.7355] {
            let r = round_score(x, 3);
            assert_eq!(r, round_score(r, 3));
        }
        assert_eq!(round_score(0.1236, 3), 0.124);
        assert_eq!(round_score(0.1236, 0), 0.0);
    }
}
