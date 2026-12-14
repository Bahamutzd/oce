//! 事务外只读查询：`ChunkLookup`。对应 Python `retrieval._fetch_content_for_paths` 的取数部分
//! 与检索期的 chain 成员读取。

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use oce_core::chunk::LocatedChunk;
use oce_core::ports::ChunkLookup;
use oce_core::{BlobStatus, OceResult};
use oce_db::DbPool;
use sqlx::{QueryBuilder, Row};

use crate::chain::load_members;
use crate::chunk::{LocatedRow, located};
use crate::conn::{IN_BATCH, batches, dedup_names, on, push_in_list, qb, with_pool_conn};

/// 最多缓存多少条链的成员（每条 2 万成员约 2MB）。
const MEMBER_CACHE_CHAINS: usize = 32;

/// chain_id -> (版本, 已排序去重的成员)。成员只通过 `apply_checkpoint` 变化，且每次都会递增 version，
/// 所以 `(chain_id, version)` 一致即缓存有效；多进程共享同一数据库时版本号取自库，同样安全。
type MemberCache = Mutex<HashMap<String, (i64, Arc<[String]>)>>;

#[derive(Clone)]
pub struct SqlChunkLookup {
    pool: DbPool,
    members: Arc<MemberCache>,
}

impl SqlChunkLookup {
    pub fn new(pool: DbPool) -> Self {
        Self {
            pool,
            members: Arc::new(Mutex::new(HashMap::new())),
        }
    }
}

#[async_trait]
impl ChunkLookup for SqlChunkLookup {
    /// 每个 blob 取 start_line 最小的 chunk；用窗口函数一条语句完成，避免逐 blob 往返。
    async fn first_chunks(&self, blob_names: &[String]) -> OceResult<Vec<LocatedChunk>> {
        if blob_names.is_empty() {
            return Ok(Vec::new());
        }
        let names = dedup_names(blob_names);
        let mut out = Vec::new();
        with_pool_conn!(&self.pool, conn, {
            for group in batches(&names, IN_BATCH) {
                let rows: Vec<LocatedRow> = on!(&mut conn, |c, Db| {
                    let mut qb = QueryBuilder::<Db>::new(
                        "SELECT blob_name, content_hash, path, content, start_line, end_line, scope FROM ( \
                         SELECT bc.blob_name AS blob_name, ch.content_hash AS content_hash, b.path AS path, \
                         ch.content AS content, bc.start_line AS start_line, bc.end_line AS end_line, bc.scope AS scope, \
                         ROW_NUMBER() OVER (PARTITION BY bc.blob_name \
                                            ORDER BY bc.start_line, bc.chunk_index) AS rn \
                         FROM blob_chunks bc \
                         JOIN chunks ch ON ch.content_hash = bc.content_hash \
                         JOIN blobs b ON b.blob_name = bc.blob_name \
                         WHERE bc.blob_name IN ",
                    );
                    push_in_list(&mut qb, group);
                    qb.push(") ranked WHERE rn = 1 ORDER BY blob_name");
                    let rows = qb.build().fetch_all(&mut *c).await?;
                    let mut parsed = Vec::with_capacity(rows.len());
                    for r in rows {
                        parsed.push((
                            r.try_get("blob_name")?,
                            r.try_get("content_hash")?,
                            r.try_get("path")?,
                            r.try_get("content")?,
                            r.try_get("start_line")?,
                            r.try_get("end_line")?,
                            r.try_get("scope")?,
                        ));
                    }
                    Ok::<_, sqlx::Error>(parsed)
                })?;
                out.extend(rows.into_iter().map(located));
            }
        });
        Ok(out)
    }

    async fn chain_members(&self, chain_id: &str) -> OceResult<Option<BTreeSet<String>>> {
        with_pool_conn!(&self.pool, conn, {
            let exists = on!(&mut conn, |c, Db| {
                let row = qb!(Db; "SELECT 1 FROM chains WHERE chain_id = {}"; chain_id)
                    .build()
                    .fetch_optional(&mut *c)
                    .await?;
                Ok::<_, sqlx::Error>(row.is_some())
            })?;
            if !exists {
                return Ok(None);
            }
            Ok(Some(load_members(&mut conn, chain_id).await?))
        })
    }

    async fn chain_members_shared(&self, chain_id: &str) -> OceResult<Option<Arc<[String]>>> {
        let version: Option<i64> = with_pool_conn!(&self.pool, conn, {
            on!(&mut conn, |c, Db| {
                let row = qb!(Db; "SELECT version FROM chains WHERE chain_id = {}"; chain_id)
                    .build()
                    .fetch_optional(&mut *c)
                    .await?;
                row.map(|r| r.try_get::<i64, _>(0)).transpose()
            })?
        });
        let Some(version) = version else {
            return Ok(None);
        };
        {
            let cache = self.members.lock().unwrap_or_else(|p| p.into_inner());
            if let Some((cached, members)) = cache.get(chain_id) {
                if *cached == version {
                    return Ok(Some(members.clone()));
                }
            }
        }
        let loaded: Vec<String> = with_pool_conn!(&self.pool, conn, {
            let set = load_members(&mut conn, chain_id).await?;
            set.into_iter().collect::<Vec<_>>()
        });
        let members: Arc<[String]> = loaded.into();
        let mut cache = self.members.lock().unwrap_or_else(|p| p.into_inner());
        if cache.len() >= MEMBER_CACHE_CHAINS && !cache.contains_key(chain_id) {
            // 链很少且大多长期不变，随便丢一条即可，不值得维护 LRU 顺序。
            if let Some(victim) = cache.keys().next().cloned() {
                cache.remove(&victim);
            }
        }
        cache.insert(chain_id.to_owned(), (version, members.clone()));
        Ok(Some(members))
    }

    async fn pending_among(&self, blob_names: &[String]) -> OceResult<Vec<String>> {
        if blob_names.is_empty() {
            return Ok(Vec::new());
        }
        // 只扫 `status` 索引里非 ready/error 的行（未知状态按 pending 处理，与 `blob_statuses` 一致）；
        // 个人模式同步嵌入下它通常是空集，比对 2 万个名字做分批 IN 查询便宜得多。
        let pending: Vec<String> = with_pool_conn!(&self.pool, conn, {
            on!(&mut conn, |c, Db| {
                let rows = sqlx::query(
                    "SELECT blob_name FROM blobs WHERE status NOT IN ('ready', 'error')",
                )
                .fetch_all(&mut *c)
                .await?;
                let mut out = Vec::with_capacity(rows.len());
                for r in rows {
                    out.push(r.try_get::<String, _>(0)?);
                }
                Ok::<_, sqlx::Error>(out)
            })?
        });
        if pending.is_empty() {
            return Ok(Vec::new());
        }
        let wanted: HashSet<&str> = blob_names.iter().map(String::as_str).collect();
        Ok(pending
            .into_iter()
            .filter(|name| wanted.contains(name.as_str()))
            .collect())
    }

    async fn blob_statuses(
        &self,
        blob_names: &[String],
    ) -> OceResult<BTreeMap<String, BlobStatus>> {
        let mut out = BTreeMap::new();
        if blob_names.is_empty() {
            return Ok(out);
        }
        let names = dedup_names(blob_names);
        with_pool_conn!(&self.pool, conn, {
            for group in batches(&names, IN_BATCH) {
                let rows: Vec<(String, String)> = on!(&mut conn, |c, Db| {
                    let mut qb = QueryBuilder::<Db>::new(
                        "SELECT blob_name, status FROM blobs WHERE blob_name IN ",
                    );
                    push_in_list(&mut qb, group);
                    let rows = qb.build().fetch_all(&mut *c).await?;
                    let mut parsed = Vec::with_capacity(rows.len());
                    for r in rows {
                        parsed.push((r.try_get("blob_name")?, r.try_get("status")?));
                    }
                    Ok::<_, sqlx::Error>(parsed)
                })?;
                for (name, status) in rows {
                    // 未知状态字符串按 pending 处理：宁可多做一次嵌入检查，也不把它当成已就绪。
                    out.insert(
                        name,
                        BlobStatus::parse(&status).unwrap_or(BlobStatus::Pending),
                    );
                }
            }
        });
        Ok(out)
    }

    async fn ready_seen_before(
        &self,
        blob_names: &[String],
        before: DateTime<Utc>,
    ) -> OceResult<Vec<String>> {
        let mut out = Vec::new();
        if blob_names.is_empty() {
            return Ok(out);
        }
        let names = dedup_names(blob_names);
        with_pool_conn!(&self.pool, conn, {
            for group in batches(&names, IN_BATCH) {
                let rows: Vec<String> = on!(&mut conn, |c, Db| {
                    let mut qb = QueryBuilder::<Db>::new(
                        "SELECT blob_name FROM blobs WHERE status = 'ready' AND last_seen < ",
                    );
                    qb.push_bind(before).push(" AND blob_name IN ");
                    push_in_list(&mut qb, group);
                    let rows = qb.build().fetch_all(&mut *c).await?;
                    let mut parsed = Vec::with_capacity(rows.len());
                    for r in rows {
                        parsed.push(r.try_get::<String, _>(0)?);
                    }
                    Ok::<_, sqlx::Error>(parsed)
                })?;
                out.extend(rows);
            }
        });
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use oce_core::blob::Blob;
    use oce_core::chunk::sha256_hex;
    use oce_core::ports::UnitOfWorkFactory;

    use super::*;
    use crate::SqlUnitOfWorkFactory;

    async fn pool(tag: &str) -> DbPool {
        let path = std::env::temp_dir().join(format!("oce-lookup-{tag}-{}.db", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let url = format!("sqlite+aiosqlite:///{}", path.display());
        oce_db::connect_and_migrate(&url, 4, 0).await.unwrap()
    }

    fn bname(i: usize) -> String {
        sha256_hex(format!("lk-{i}").as_bytes())
    }

    #[tokio::test]
    async fn chain_members_shared_cache_follows_version() {
        let pool = pool("members").await;
        let factory = SqlUnitOfWorkFactory::new(pool.clone());
        let lookup = SqlChunkLookup::new(pool);
        let uow = factory.begin().await.unwrap();
        let chain = uow
            .chains()
            .create(&[bname(2), bname(1), bname(1)])
            .await
            .unwrap();
        uow.commit().await.unwrap();

        let first = lookup
            .chain_members_shared(&chain.chain_id)
            .await
            .unwrap()
            .unwrap();
        let initial: BTreeSet<String> = [bname(1), bname(2)].into_iter().collect();
        assert_eq!(first.len(), 2);
        assert_eq!(first.iter().cloned().collect::<BTreeSet<_>>(), initial);
        assert!(first.windows(2).all(|w| w[0] < w[1]), "必须已排序去重");
        // 版本未变：命中缓存，返回同一份 Arc。
        let again = lookup
            .chain_members_shared(&chain.chain_id)
            .await
            .unwrap()
            .unwrap();
        assert!(Arc::ptr_eq(&first, &again));

        // checkpoint 推进 -> 版本递增 -> 缓存失效并看到新成员。
        let uow = factory.begin().await.unwrap();
        uow.chains()
            .apply_checkpoint(&chain.chain_id, &[bname(3)], &[bname(1)])
            .await
            .unwrap();
        uow.commit().await.unwrap();
        let next = lookup
            .chain_members_shared(&chain.chain_id)
            .await
            .unwrap()
            .unwrap();
        assert!(!Arc::ptr_eq(&first, &next));
        let expected: BTreeSet<String> = [bname(2), bname(3)].into_iter().collect();
        assert_eq!(next.iter().cloned().collect::<BTreeSet<_>>(), expected);
        assert!(lookup.chain_members_shared("nope").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn pending_among_matches_blob_statuses() {
        let pool = pool("pending").await;
        let factory = SqlUnitOfWorkFactory::new(pool.clone());
        let lookup = SqlChunkLookup::new(pool);
        let uow = factory.begin().await.unwrap();
        let blobs: Vec<Blob> = (0..4)
            .map(|i| Blob::new(bname(i), format!("f{i}.rs")).unwrap())
            .collect();
        uow.blobs().save_many(&blobs).await.unwrap();
        uow.blobs()
            .mark_status_if(&[bname(1)], BlobStatus::Pending, BlobStatus::Ready, None)
            .await
            .unwrap();
        uow.blobs()
            .mark_status_if(
                &[bname(2)],
                BlobStatus::Pending,
                BlobStatus::Error,
                Some("x"),
            )
            .await
            .unwrap();
        uow.commit().await.unwrap();

        let all: Vec<String> = (0..5).map(bname).collect(); // 4 是未登记的名字
        let pending = lookup.pending_among(&all).await.unwrap();
        let expected: BTreeSet<String> = [bname(0), bname(3)].into_iter().collect();
        assert_eq!(pending.into_iter().collect::<BTreeSet<_>>(), expected);
        assert!(lookup.pending_among(&[]).await.unwrap().is_empty());
        assert!(lookup.pending_among(&[bname(1)]).await.unwrap().is_empty());
    }

    /// 只读事务不与写事务排队（写事务持有写锁时仍可读），且事务内多次读取看到同一快照。
    #[tokio::test]
    async fn begin_read_does_not_wait_for_writer_and_keeps_snapshot() {
        let pool = pool("beginread").await;
        let factory = SqlUnitOfWorkFactory::new(pool);
        let uow = factory.begin().await.unwrap();
        uow.blobs()
            .save_many(&[Blob::new(bname(0), "a.rs").unwrap()])
            .await
            .unwrap();
        uow.commit().await.unwrap();

        let reader = factory.begin_read().await.unwrap();
        let first = reader
            .blobs()
            .get_many(&[bname(0), bname(1)])
            .await
            .unwrap();
        assert_eq!(first.len(), 1);

        // 写事务在读事务存活期间可以开始并提交（BEGIN IMMEDIATE 不会被读者挡住）。
        let writer = factory.begin().await.unwrap();
        writer
            .blobs()
            .save_many(&[Blob::new(bname(1), "b.rs").unwrap()])
            .await
            .unwrap();
        // 另一个只读事务在写事务持锁期间也不应被阻塞。
        let other = tokio::time::timeout(std::time::Duration::from_secs(2), factory.begin_read())
            .await
            .expect("只读事务不应等待写锁")
            .unwrap();
        other.rollback().await.unwrap();
        writer.commit().await.unwrap();

        let second = reader
            .blobs()
            .get_many(&[bname(0), bname(1)])
            .await
            .unwrap();
        assert_eq!(second.len(), 1, "读事务内应保持开始时的快照");
        reader.rollback().await.unwrap();
        let fresh = factory.begin_read().await.unwrap();
        assert_eq!(
            fresh
                .blobs()
                .get_many(&[bname(0), bname(1)])
                .await
                .unwrap()
                .len(),
            2
        );
    }

    /// 仅设置 `OCE_TEST_PG_URL` 时运行：PG 只读事务可读、拒绝写入；`pending_among` 在 PG 上可执行（含 0004 部分索引迁移）。
    #[tokio::test]
    async fn postgres_begin_read_and_pending_when_configured() {
        let Ok(url) = std::env::var("OCE_TEST_PG_URL") else {
            return;
        };
        let pool = oce_db::connect_and_migrate(&url, 4, 0).await.unwrap();
        let factory = SqlUnitOfWorkFactory::new(pool.clone());
        let reader = factory.begin_read().await.unwrap();
        reader.blobs().get_many(&[bname(900)]).await.unwrap();
        assert!(
            reader
                .blobs()
                .save_many(&[Blob::new(bname(900), "x.rs").unwrap()])
                .await
                .is_err(),
            "只读事务应拒绝写入"
        );
        reader.rollback().await.unwrap();
        SqlChunkLookup::new(pool)
            .pending_among(&[bname(900)])
            .await
            .unwrap();
    }
}
