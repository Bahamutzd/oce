//! `ChunkRepository` 的 SQL 实现。对应 Python `sql_chunk_repo.py`。

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::Utc;
use oce_core::OceResult;
use oce_core::chunk::{Chunk, LocatedChunk};
use oce_core::ports::ChunkRepository;
use sqlx::{QueryBuilder, Row};

use crate::conn::{
    Conn, IN_BATCH, Shared, acquire, batches, dedup_names, on, push_in_list, rows_per_batch, to_u32,
};

pub struct SqlChunkRepository {
    pub(crate) shared: Arc<Shared>,
}

/// chunks 表不存 path / 行号：与 Python 一致，path 置空、行区间按内容行数还原为 1..=n。
fn row_to_domain(content_hash: String, content: String, chunk_type: Option<String>) -> Chunk {
    let line_count = u32::try_from(content.lines().count().max(1)).unwrap_or(u32::MAX);
    Chunk {
        content_hash,
        path: String::new(),
        content,
        start_line: 1,
        end_line: line_count,
        chunk_type,
        scope: None,
    }
}

pub(crate) async fn get_many_on(
    conn: &mut Conn<'_>,
    content_hashes: &[String],
) -> OceResult<BTreeMap<String, Chunk>> {
    let mut out = BTreeMap::new();
    let unique = dedup_names(content_hashes);
    for group in batches(&unique, IN_BATCH) {
        let rows: Vec<(String, String, Option<String>)> = on!(conn, |c, Db| {
            let mut qb = QueryBuilder::<Db>::new(
                "SELECT content_hash, content, chunk_type FROM chunks WHERE content_hash IN ",
            );
            push_in_list(&mut qb, group);
            let rows = qb.build().fetch_all(&mut *c).await?;
            let mut parsed = Vec::with_capacity(rows.len());
            for r in rows {
                parsed.push((
                    r.try_get("content_hash")?,
                    r.try_get("content")?,
                    r.try_get("chunk_type")?,
                ));
            }
            Ok::<_, sqlx::Error>(parsed)
        })?;
        for (hash, content, chunk_type) in rows {
            out.insert(hash.clone(), row_to_domain(hash, content, chunk_type));
        }
    }
    Ok(out)
}

/// 定位 chunk 的行映射：(blob_name, content_hash, path, content, start_line, end_line, scope)。
pub(crate) type LocatedRow = (String, String, String, String, i64, i64, Option<String>);

pub(crate) fn located(row: LocatedRow) -> LocatedChunk {
    LocatedChunk {
        blob_name: row.0,
        content_hash: row.1,
        path: row.2,
        content: row.3,
        start_line: to_u32(row.4),
        end_line: to_u32(row.5),
        scope: row.6,
    }
}

#[async_trait]
impl ChunkRepository for SqlChunkRepository {
    async fn get(&self, content_hash: &str) -> OceResult<Option<Chunk>> {
        let mut found = self.get_many(&[content_hash.to_owned()]).await?;
        Ok(found.remove(content_hash))
    }

    async fn get_many(&self, content_hashes: &[String]) -> OceResult<BTreeMap<String, Chunk>> {
        if content_hashes.is_empty() {
            return Ok(BTreeMap::new());
        }
        acquire!(self.shared, conn);
        get_many_on(&mut conn, content_hashes).await
    }

    async fn save(&self, chunk: &Chunk) -> OceResult<()> {
        self.save_many(std::slice::from_ref(chunk)).await
    }

    /// 内容寻址：已存在的 hash 直接跳过（不重置 embedded）。
    async fn save_many(&self, chunks: &[Chunk]) -> OceResult<()> {
        if chunks.is_empty() {
            return Ok(());
        }
        acquire!(self.shared, conn);
        let mut seen = std::collections::HashSet::new();
        let unique: Vec<&Chunk> = chunks
            .iter()
            .filter(|c| seen.insert(c.content_hash.as_str()))
            .collect();
        let now = Utc::now();
        for group in batches(&unique, rows_per_batch(6)) {
            on!(&mut conn, |c, Db| {
                let mut qb = QueryBuilder::<Db>::new(
                    "INSERT INTO chunks (content_hash, content, content_size, chunk_type, embedded, created_at) ",
                );
                qb.push_values(group.iter(), |mut b, chunk| {
                    b.push_bind(chunk.content_hash.as_str())
                        .push_bind(chunk.content.as_str())
                        .push_bind(i64::try_from(chunk.content.len()).unwrap_or(i64::MAX))
                        .push_bind(chunk.chunk_type.as_deref())
                        .push_bind(false)
                        .push_bind(now);
                });
                qb.push(" ON CONFLICT (content_hash) DO NOTHING");
                qb.build().persistent(false).execute(&mut *c).await?;
                Ok::<_, sqlx::Error>(())
            })?;
        }
        Ok(())
    }

    async fn mark_embedded(&self, content_hashes: &[String]) -> OceResult<()> {
        if content_hashes.is_empty() {
            return Ok(());
        }
        acquire!(self.shared, conn);
        let unique = dedup_names(content_hashes);
        for group in batches(&unique, IN_BATCH) {
            on!(&mut conn, |c, Db| {
                let mut qb = QueryBuilder::<Db>::new("UPDATE chunks SET embedded = ");
                qb.push_bind(true).push(" WHERE content_hash IN ");
                push_in_list(&mut qb, group);
                qb.build().execute(&mut *c).await?;
                Ok::<_, sqlx::Error>(())
            })?;
        }
        Ok(())
    }

    /// 只看 status = pending 的 blob，不看 chunk.embedded：向量按 (blob, chunk) 建，
    /// 同内容的 chunk 在新 blob 里仍需要自己的向量条目（与 Python 一致）；按 blob_name、chunk_index 排序，
    /// 分批时先把名字排序，保证批与批之间的全局顺序仍然成立。
    async fn find_pending_for_blobs(
        &self,
        blob_names: &[String],
        limit: Option<i64>,
    ) -> OceResult<Vec<LocatedChunk>> {
        if blob_names.is_empty() {
            return Ok(Vec::new());
        }
        acquire!(self.shared, conn);
        let mut names = dedup_names(blob_names);
        names.sort();
        let mut out: Vec<LocatedChunk> = Vec::new();
        for group in batches(&names, IN_BATCH) {
            let remaining = match limit {
                Some(limit) => {
                    let done = i64::try_from(out.len()).unwrap_or(i64::MAX);
                    if done >= limit {
                        break;
                    }
                    Some(limit - done)
                }
                None => None,
            };
            let rows: Vec<LocatedRow> = on!(&mut conn, |c, Db| {
                let mut qb = QueryBuilder::<Db>::new(
                    "SELECT bc.blob_name, ch.content_hash, b.path, ch.content, bc.start_line, bc.end_line, bc.scope \
                     FROM blob_chunks bc \
                     JOIN chunks ch ON ch.content_hash = bc.content_hash \
                     JOIN blobs b ON b.blob_name = bc.blob_name \
                     WHERE b.status = 'pending' AND bc.blob_name IN ",
                );
                push_in_list(&mut qb, group);
                qb.push(" ORDER BY bc.blob_name, bc.chunk_index");
                if let Some(remaining) = remaining {
                    qb.push(" LIMIT ").push_bind(remaining);
                }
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
        Ok(out)
    }
}
