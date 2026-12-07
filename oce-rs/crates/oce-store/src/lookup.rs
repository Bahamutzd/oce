//! 事务外只读查询：`ChunkLookup`。对应 Python `retrieval._fetch_content_for_paths` 的取数部分
//! 与检索期的 chain 成员读取。

use std::collections::{BTreeMap, BTreeSet};

use async_trait::async_trait;
use oce_core::chunk::LocatedChunk;
use oce_core::ports::ChunkLookup;
use oce_core::{BlobStatus, OceResult};
use oce_db::DbPool;
use sqlx::{QueryBuilder, Row};

use crate::chain::load_members;
use crate::chunk::{LocatedRow, located};
use crate::conn::{IN_BATCH, batches, dedup_names, on, push_in_list, qb, with_pool_conn};

#[derive(Clone)]
pub struct SqlChunkLookup {
    pool: DbPool,
}

impl SqlChunkLookup {
    pub fn new(pool: DbPool) -> Self {
        Self { pool }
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
                        "SELECT blob_name, content_hash, path, content, start_line, end_line FROM ( \
                         SELECT bc.blob_name AS blob_name, ch.content_hash AS content_hash, b.path AS path, \
                         ch.content AS content, bc.start_line AS start_line, bc.end_line AS end_line, \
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
}
