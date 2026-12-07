//! Redis 队列实现。
//!
//! 键布局：
//! - `{name}`            主队列（LIST，LPUSH 入 / BLMOVE 从尾部出）
//! - `{name}:processing` 处理中队列（worker 取走暂存，ack 后删；崩溃残留可恢复）
//! - `{name}:pending`    在飞哨兵 SET（主队列 ∪ 处理中 的去重索引）

use std::collections::BTreeSet;

use async_trait::async_trait;
use oce_core::ports::Queue;
use oce_core::{OceError, OceResult};
use redis::aio::ConnectionManager;
use redis::{AsyncCommands, Client, Script};

/// SADD pending 新加成功才 LPUSH 主队列；返回 1=新加，0=已在飞。
const ENQUEUE_DEDUP_LUA: &str = r#"
local added = redis.call('SADD', KEYS[1], ARGV[1])
if added == 1 then
    redis.call('LPUSH', KEYS[2], ARGV[1])
end
return added
"#;

fn infra(err: redis::RedisError) -> OceError {
    OceError::infra(format!("redis queue: {err}"))
}

pub struct RedisQueue {
    client: Client,
    conn: ConnectionManager,
    name: String,
    processing: String,
    pending: String,
    enqueue_script: Script,
}

impl RedisQueue {
    pub async fn connect(url: &str, queue_name: &str) -> OceResult<Self> {
        let client = Client::open(url).map_err(infra)?;
        let conn = ConnectionManager::new(client.clone())
            .await
            .map_err(infra)?;
        Ok(Self {
            client,
            conn,
            name: queue_name.to_string(),
            processing: format!("{queue_name}:processing"),
            pending: format!("{queue_name}:pending"),
            enqueue_script: Script::new(ENQUEUE_DEDUP_LUA),
        })
    }

    async fn snapshot_lists(&self) -> OceResult<(Vec<String>, Vec<String>)> {
        let mut conn = self.conn.clone();
        redis::pipe()
            .atomic()
            .lrange(&self.name, 0, -1)
            .lrange(&self.processing, 0, -1)
            .query_async(&mut conn)
            .await
            .map_err(infra)
    }
}

#[async_trait]
impl Queue for RedisQueue {
    async fn enqueue(&self, blob_name: &str) -> OceResult<()> {
        let mut conn = self.conn.clone();
        let _: i64 = self
            .enqueue_script
            .key(&self.pending)
            .key(&self.name)
            .arg(blob_name)
            .invoke_async(&mut conn)
            .await
            .map_err(infra)?;
        Ok(())
    }

    /// 不动 pending：blob 从主队列移到处理中仍属「在飞」，ack/fail 才摘除。
    /// BLMOVE 会阻塞整条连接，所以每次出队用独占连接，避免卡住共享的 ConnectionManager；
    /// 同时多个 worker 并发出队互不排队。
    async fn dequeue(&self, timeout_secs: u64) -> OceResult<Option<String>> {
        let mut conn = self
            .client
            .get_multiplexed_async_connection()
            .await
            .map_err(infra)?;
        redis::cmd("BLMOVE")
            .arg(&self.name)
            .arg(&self.processing)
            .arg("RIGHT")
            .arg("LEFT")
            .arg(timeout_secs)
            .query_async(&mut conn)
            .await
            .map_err(infra)
    }

    async fn ack(&self, blob_name: &str) -> OceResult<()> {
        let mut conn = self.conn.clone();
        // MULTI 原子执行：避免 LREM 成功而 SREM 前崩溃，留下永远无法重新入队的哨兵。
        let _: () = redis::pipe()
            .atomic()
            .lrem(&self.processing, 1, blob_name)
            .ignore()
            .srem(&self.pending, blob_name)
            .ignore()
            .query_async(&mut conn)
            .await
            .map_err(infra)?;
        Ok(())
    }

    async fn fail(&self, blob_name: &str) -> OceResult<()> {
        // 重试计数在 DB 层；Redis 只清理本次在飞状态。
        self.ack(blob_name).await
    }

    async fn size(&self) -> OceResult<usize> {
        let mut conn = self.conn.clone();
        conn.llen(&self.name).await.map_err(infra)
    }

    async fn recover_processing(&self) -> OceResult<usize> {
        let mut conn = self.conn.clone();
        let mut n = 0;
        loop {
            // RPOPLPUSH 语义：处理中队尾 -> 主队列队头。
            let moved: Option<String> = redis::cmd("LMOVE")
                .arg(&self.processing)
                .arg(&self.name)
                .arg("RIGHT")
                .arg("LEFT")
                .query_async(&mut conn)
                .await
                .map_err(infra)?;
            if moved.is_none() {
                break;
            }
            n += 1;
        }
        // 以（主队列 ∪ 处理中）为权威重建 pending，修正旧数据与异常残留。
        let (main, processing) = self.snapshot_lists().await?;
        let inflight: BTreeSet<String> = main.into_iter().chain(processing).collect();
        let mut pipe = redis::pipe();
        pipe.atomic().del(&self.pending).ignore();
        if !inflight.is_empty() {
            pipe.sadd(&self.pending, inflight.iter().collect::<Vec<_>>())
                .ignore();
        }
        let _: () = pipe.query_async(&mut conn).await.map_err(infra)?;
        Ok(n)
    }

    async fn inflight_set(&self) -> OceResult<BTreeSet<String>> {
        let mut conn = self.conn.clone();
        conn.smembers(&self.pending).await.map_err(infra)
    }

    async fn purge(&self) -> OceResult<usize> {
        let mut conn = self.conn.clone();
        // 先数后删放同一个 MULTI；pending 一并删，留着会让这些 blob 永远无法重新入队。
        let (main_len, processing_len): (usize, usize) = redis::pipe()
            .atomic()
            .llen(&self.name)
            .llen(&self.processing)
            .del(&self.name)
            .ignore()
            .del(&self.processing)
            .ignore()
            .del(&self.pending)
            .ignore()
            .query_async(&mut conn)
            .await
            .map_err(infra)?;
        Ok(main_len + processing_len)
    }

    /// 整表读出后内存过滤再重写（逐条 LREM 在数万条队列上是 O(n·m)）。
    /// DELETE + RPUSH 之间队列短暂为空，调用方需保证 worker 已停。
    async fn retain(&self, blob_names: &BTreeSet<String>) -> OceResult<usize> {
        let (main_items, processing_items) = self.snapshot_lists().await?;
        // 顺序保持：LRANGE 的头部是最后被消费的一端，RPUSH 回填保持原顺序。
        let kept_main: Vec<&String> = main_items
            .iter()
            .filter(|b| blob_names.contains(*b))
            .collect();
        let kept_processing: Vec<&String> = processing_items
            .iter()
            .filter(|b| blob_names.contains(*b))
            .collect();
        let removed =
            (main_items.len() - kept_main.len()) + (processing_items.len() - kept_processing.len());
        if removed == 0 {
            return Ok(0);
        }
        let mut pipe = redis::pipe();
        pipe.atomic().del(&self.name).ignore();
        if !kept_main.is_empty() {
            pipe.rpush(&self.name, &kept_main).ignore();
        }
        pipe.del(&self.processing).ignore();
        if !kept_processing.is_empty() {
            pipe.rpush(&self.processing, &kept_processing).ignore();
        }
        pipe.del(&self.pending).ignore();
        let surviving: BTreeSet<&String> = kept_main
            .iter()
            .chain(kept_processing.iter())
            .copied()
            .collect();
        if !surviving.is_empty() {
            pipe.sadd(&self.pending, surviving.into_iter().collect::<Vec<_>>())
                .ignore();
        }
        let mut conn = self.conn.clone();
        let _: () = pipe.query_async(&mut conn).await.map_err(infra)?;
        Ok(removed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 仅在设置 `OCE_TEST_REDIS_URL` 时运行；队列名随机，避免互相干扰。
    async fn connect() -> Option<RedisQueue> {
        let url = std::env::var("OCE_TEST_REDIS_URL").ok()?;
        let name = format!("oce:test:{}", uuid_like());
        Some(
            RedisQueue::connect(&url, &name)
                .await
                .expect("connect redis"),
        )
    }

    fn uuid_like() -> String {
        use std::time::{SystemTime, UNIX_EPOCH};
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        format!("{nanos}-{}", std::process::id())
    }

    fn set(items: &[&str]) -> BTreeSet<String> {
        items.iter().map(|s| s.to_string()).collect()
    }

    #[tokio::test]
    async fn redis_roundtrip() {
        let Some(q) = connect().await else { return };
        q.enqueue("a").await.unwrap();
        q.enqueue("b").await.unwrap();
        q.enqueue("a").await.unwrap();
        assert_eq!(q.size().await.unwrap(), 2);
        assert_eq!(q.dequeue(1).await.unwrap().as_deref(), Some("a"));
        assert_eq!(q.inflight_set().await.unwrap(), set(&["a", "b"]));
        q.ack("a").await.unwrap();
        assert_eq!(q.inflight_set().await.unwrap(), set(&["b"]));
        assert_eq!(q.dequeue(1).await.unwrap().as_deref(), Some("b"));
        q.fail("b").await.unwrap();
        assert_eq!(q.dequeue(1).await.unwrap(), None);
        q.purge().await.unwrap();
    }

    #[tokio::test]
    async fn redis_recover_retain_purge() {
        let Some(q) = connect().await else { return };
        for n in ["a", "b", "c"] {
            q.enqueue(n).await.unwrap();
        }
        q.dequeue(1).await.unwrap();
        q.dequeue(1).await.unwrap();
        assert_eq!(q.recover_processing().await.unwrap(), 2);
        assert_eq!(q.size().await.unwrap(), 3);
        assert_eq!(q.inflight_set().await.unwrap(), set(&["a", "b", "c"]));
        assert_eq!(q.retain(&set(&["a", "c"])).await.unwrap(), 1);
        assert_eq!(q.inflight_set().await.unwrap(), set(&["a", "c"]));
        assert_eq!(q.purge().await.unwrap(), 2);
        assert_eq!(q.size().await.unwrap(), 0);
        assert!(q.inflight_set().await.unwrap().is_empty());
    }
}
