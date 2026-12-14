//! `BlobRepository` 的 SQL 实现。对应 Python `sql_blob_repo.py`。

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Duration, Utc};
use oce_core::blob::{Blob, BlobStatus};
use oce_core::chunk::ChunkRef;
use oce_core::ports::{BlobRepository, ChunkedBlobWrite, DeletedBlobs};
use oce_core::symbols::SymbolOccurrence;
use oce_core::{OceError, OceResult};
use sqlx::{QueryBuilder, Row};

use crate::conn::{
    Conn, IN_BATCH, Shared, acquire, batches, dedup_names, on, pg_lock_rows, push_in_list, qb,
    rows_per_batch, to_u32,
};

pub struct SqlBlobRepository {
    pub(crate) shared: Arc<Shared>,
}

struct BlobRow {
    blob_name: String,
    path: String,
    content_size: i64,
    language: Option<String>,
    file_type: String,
    status: String,
    retry_count: i64,
    last_seen: DateTime<Utc>,
    created_at: DateTime<Utc>,
    error_message: Option<String>,
}

/// 读取 blobs 行；`names=None` 表示不按名字过滤。分批保证 IN 参数不超限。
async fn select_blob_rows(
    conn: &mut Conn<'_>,
    names: Option<&[String]>,
    pending_only: bool,
) -> OceResult<Vec<BlobRow>> {
    let mut out = Vec::new();
    let owned;
    let groups: Vec<&[String]> = match names {
        Some(names) => {
            owned = dedup_names(names);
            batches(&owned, IN_BATCH).collect()
        }
        None => vec![&[][..]],
    };
    for group in groups {
        let rows = on!(conn, |c, Db| {
            let mut qb = QueryBuilder::<Db>::new(
                "SELECT blob_name, path, content_size, language, file_type, status, retry_count, \
                 last_seen, created_at, error_message FROM blobs WHERE 1=1",
            );
            if pending_only {
                qb.push(" AND status = ").push_bind("pending");
            }
            if names.is_some() {
                qb.push(" AND blob_name IN ");
                push_in_list(&mut qb, group);
            }
            let rows = qb.build().fetch_all(&mut *c).await?;
            let mut parsed = Vec::with_capacity(rows.len());
            for r in rows {
                parsed.push(BlobRow {
                    blob_name: r.try_get("blob_name")?,
                    path: r.try_get("path")?,
                    content_size: r.try_get("content_size")?,
                    language: r.try_get("language")?,
                    file_type: r.try_get("file_type")?,
                    status: r.try_get("status")?,
                    retry_count: r.try_get("retry_count")?,
                    last_seen: r.try_get("last_seen")?,
                    created_at: r.try_get("created_at")?,
                    error_message: r.try_get("error_message")?,
                });
            }
            Ok::<_, sqlx::Error>(parsed)
        })?;
        out.extend(rows);
    }
    Ok(out)
}

/// 读取 blob_chunks，按 (blob_name, chunk_index) 排序组装。
async fn load_chunks_many(
    conn: &mut Conn<'_>,
    names: &[String],
) -> OceResult<BTreeMap<String, Vec<ChunkRef>>> {
    let mut result: BTreeMap<String, Vec<ChunkRef>> = BTreeMap::new();
    for group in batches(names, IN_BATCH) {
        let rows = on!(conn, |c, Db| {
            let mut qb = QueryBuilder::<Db>::new(
                "SELECT blob_name, content_hash, start_line, end_line, scope FROM blob_chunks WHERE blob_name IN ",
            );
            push_in_list(&mut qb, group);
            qb.push(" ORDER BY blob_name, chunk_index");
            let rows = qb.build().fetch_all(&mut *c).await?;
            let mut parsed = Vec::with_capacity(rows.len());
            for r in rows {
                let name: String = r.try_get("blob_name")?;
                let hash: String = r.try_get("content_hash")?;
                let start: i64 = r.try_get("start_line")?;
                let end: i64 = r.try_get("end_line")?;
                let scope: Option<String> = r.try_get("scope")?;
                parsed.push((name, hash, start, end, scope));
            }
            Ok::<_, sqlx::Error>(parsed)
        })?;
        for (name, hash, start, end, scope) in rows {
            result.entry(name).or_default().push(ChunkRef {
                content_hash: hash,
                start_line: to_u32(start),
                end_line: to_u32(end),
                scope,
            });
        }
    }
    Ok(result)
}

fn row_to_domain(row: BlobRow, chunks: Vec<ChunkRef>) -> OceResult<Blob> {
    let status = BlobStatus::parse(&row.status)
        .ok_or_else(|| OceError::infra(format!("unknown blob status: {}", row.status)))?;
    Ok(Blob {
        blob_name: row.blob_name,
        path: row.path,
        status,
        chunks,
        content_size: row.content_size,
        language: row.language,
        file_type: row.file_type,
        retry_count: i32::try_from(row.retry_count).unwrap_or(i32::MAX),
        last_seen: row.last_seen,
        created_at: row.created_at,
        error_message: row.error_message,
    })
}

async fn fetch_blobs(
    conn: &mut Conn<'_>,
    names: Option<&[String]>,
    pending_only: bool,
) -> OceResult<Vec<Blob>> {
    let rows = select_blob_rows(conn, names, pending_only).await?;
    let row_names: Vec<String> = rows.iter().map(|r| r.blob_name.clone()).collect();
    let mut chunks = load_chunks_many(conn, &row_names).await?;
    rows.into_iter()
        .map(|row| {
            let refs = chunks.remove(&row.blob_name).unwrap_or_default();
            row_to_domain(row, refs)
        })
        .collect()
}

#[async_trait]
impl BlobRepository for SqlBlobRepository {
    async fn get(&self, blob_name: &str) -> OceResult<Option<Blob>> {
        let mut found = self.get_many(&[blob_name.to_owned()]).await?;
        Ok(found.remove(blob_name))
    }

    async fn get_many(&self, blob_names: &[String]) -> OceResult<BTreeMap<String, Blob>> {
        if blob_names.is_empty() {
            return Ok(BTreeMap::new());
        }
        acquire!(self.shared, conn);
        let blobs = fetch_blobs(&mut conn, Some(blob_names), false).await?;
        Ok(blobs
            .into_iter()
            .map(|b| (b.blob_name.clone(), b))
            .collect())
    }

    async fn content_sizes(&self, blob_names: &[String]) -> OceResult<BTreeMap<String, i64>> {
        if blob_names.is_empty() {
            return Ok(BTreeMap::new());
        }
        acquire!(self.shared, conn);
        let mut sizes = BTreeMap::new();
        for group in batches(&dedup_names(blob_names), IN_BATCH) {
            let rows: Vec<(String, i64)> = on!(&mut conn, |c, Db| {
                let mut qb = QueryBuilder::<Db>::new(
                    "SELECT blob_name, content_size FROM blobs WHERE blob_name IN ",
                );
                push_in_list(&mut qb, group);
                let rows = qb.build().fetch_all(&mut *c).await?;
                let mut out = Vec::with_capacity(rows.len());
                for r in rows {
                    out.push((r.try_get::<String, _>(0)?, r.try_get::<i64, _>(1)?));
                }
                Ok::<_, sqlx::Error>(out)
            })?;
            sizes.extend(rows);
        }
        Ok(sizes)
    }

    async fn exists(&self, blob_name: &str) -> OceResult<bool> {
        let found = self.exists_many(&[blob_name.to_owned()]).await?;
        Ok(found.get(blob_name).copied().unwrap_or(false))
    }

    async fn exists_many(&self, blob_names: &[String]) -> OceResult<BTreeMap<String, bool>> {
        if blob_names.is_empty() {
            return Ok(BTreeMap::new());
        }
        acquire!(self.shared, conn);
        let unique = dedup_names(blob_names);
        let mut existing: HashSet<String> = HashSet::new();
        for group in batches(&unique, IN_BATCH) {
            let found: Vec<String> = on!(&mut conn, |c, Db| {
                let mut qb =
                    QueryBuilder::<Db>::new("SELECT blob_name FROM blobs WHERE blob_name IN ");
                push_in_list(&mut qb, group);
                let rows = qb.build().fetch_all(&mut *c).await?;
                let mut names = Vec::with_capacity(rows.len());
                for r in rows {
                    names.push(r.try_get::<String, _>(0)?);
                }
                Ok::<_, sqlx::Error>(names)
            })?;
            existing.extend(found);
        }
        Ok(blob_names
            .iter()
            .map(|n| (n.clone(), existing.contains(n)))
            .collect())
    }

    async fn save(&self, blob: &Blob) -> OceResult<()> {
        self.save_many(std::slice::from_ref(blob)).await
    }

    /// upsert blobs；对带 chunks 的 blob 覆盖写 blob_chunks。
    /// 空 chunks 不清空已有关联（避免对一个未切块的同名 blob 重复保存时丢掉已有切块）。
    /// 引用的 chunks 必须已由 `ChunkRepository::save_many` 写入（外键约束）。
    async fn save_many(&self, blobs: &[Blob]) -> OceResult<()> {
        if blobs.is_empty() {
            return Ok(());
        }
        acquire!(self.shared, conn);
        // 同名多次出现时以最后一个为准，避免同一语句内 ON CONFLICT 重复命中同一行（PG 会报错）。
        let mut latest: BTreeMap<&str, &Blob> = BTreeMap::new();
        for blob in blobs {
            latest.insert(blob.blob_name.as_str(), blob);
        }
        let unique: Vec<&Blob> = latest.into_values().collect();
        for group in batches(&unique, rows_per_batch(10)) {
            on!(&mut conn, |c, Db| {
                let mut qb = QueryBuilder::<Db>::new(
                    "INSERT INTO blobs (blob_name, path, content_size, language, file_type, status, \
                     retry_count, last_seen, created_at, error_message) ",
                );
                qb.push_values(group.iter(), |mut b, blob| {
                    b.push_bind(blob.blob_name.as_str())
                        .push_bind(blob.path.as_str())
                        .push_bind(blob.content_size)
                        .push_bind(blob.language.as_deref())
                        .push_bind(blob.file_type.as_str())
                        .push_bind(blob.status.as_str())
                        .push_bind(i64::from(blob.retry_count))
                        .push_bind(blob.last_seen)
                        .push_bind(blob.created_at)
                        .push_bind(blob.error_message.as_deref());
                });
                qb.push(
                    " ON CONFLICT (blob_name) DO UPDATE SET path = excluded.path, \
                     content_size = excluded.content_size, language = excluded.language, \
                     file_type = excluded.file_type, status = excluded.status, \
                     retry_count = excluded.retry_count, last_seen = excluded.last_seen, \
                     error_message = excluded.error_message",
                );
                qb.build().persistent(false).execute(&mut *c).await?;
                Ok::<_, sqlx::Error>(())
            })?;
        }

        let with_chunks: Vec<&Blob> = unique
            .iter()
            .copied()
            .filter(|b| !b.chunks.is_empty())
            .collect();
        if with_chunks.is_empty() {
            return Ok(());
        }
        let names: Vec<String> = with_chunks.iter().map(|b| b.blob_name.clone()).collect();
        for group in batches(&names, IN_BATCH) {
            on!(&mut conn, |c, Db| {
                let mut qb = QueryBuilder::<Db>::new("DELETE FROM blob_chunks WHERE blob_name IN ");
                push_in_list(&mut qb, group);
                qb.build().execute(&mut *c).await?;
                Ok::<_, sqlx::Error>(())
            })?;
        }
        let rows: Vec<(&str, usize, &ChunkRef)> = with_chunks
            .iter()
            .flat_map(|b| {
                b.chunks
                    .iter()
                    .enumerate()
                    .map(move |(i, r)| (b.blob_name.as_str(), i, r))
            })
            .collect();
        for group in batches(&rows, rows_per_batch(6)) {
            on!(&mut conn, |c, Db| {
                let mut qb = QueryBuilder::<Db>::new(
                    "INSERT INTO blob_chunks (blob_name, content_hash, start_line, end_line, chunk_index, scope) ",
                );
                qb.push_values(group.iter(), |mut b, (name, index, r)| {
                    b.push_bind(*name)
                        .push_bind(r.content_hash.as_str())
                        .push_bind(i64::from(r.start_line))
                        .push_bind(i64::from(r.end_line))
                        .push_bind(i64::try_from(*index).unwrap_or(i64::MAX))
                        .push_bind(r.scope.as_deref());
                });
                qb.push(" ON CONFLICT (blob_name, content_hash, start_line, end_line) DO NOTHING");
                qb.build().persistent(false).execute(&mut *c).await?;
                Ok::<_, sqlx::Error>(())
            })?;
        }
        Ok(())
    }

    async fn delete(&self, blob_name: &str) -> OceResult<()> {
        self.delete_many(&[blob_name.to_owned()]).await
    }

    async fn delete_many(&self, blob_names: &[String]) -> OceResult<()> {
        if blob_names.is_empty() {
            return Ok(());
        }
        acquire!(self.shared, conn);
        let names = dedup_names(blob_names);
        let mut hashes: BTreeSet<String> = BTreeSet::new();
        for group in batches(&names, IN_BATCH) {
            let found: Vec<String> = on!(&mut conn, |c, Db| {
                let mut qb = QueryBuilder::<Db>::new(
                    "SELECT DISTINCT content_hash FROM blob_chunks WHERE blob_name IN ",
                );
                push_in_list(&mut qb, group);
                let rows = qb.build().fetch_all(&mut *c).await?;
                let mut out = Vec::with_capacity(rows.len());
                for r in rows {
                    out.push(r.try_get::<String, _>(0)?);
                }
                Ok::<_, sqlx::Error>(out)
            })?;
            hashes.extend(found);
        }
        for group in batches(&names, IN_BATCH) {
            // 外键 CASCADE 本就会清理依赖表；显式删除让没开外键的环境也一致。
            for table in ["blob_chunks", "symbol_occurrences", "blob_staging", "blobs"] {
                on!(&mut conn, |c, Db| {
                    let mut qb =
                        QueryBuilder::<Db>::new(format!("DELETE FROM {table} WHERE blob_name IN "));
                    push_in_list(&mut qb, group);
                    qb.build().execute(&mut *c).await?;
                    Ok::<_, sqlx::Error>(())
                })?;
            }
        }
        // 只清理不再被任何 blob 引用的孤儿 chunk（chunk 内容寻址，跨文件共享）。
        // PostgreSQL：先按顺序锁住候选 chunk 行（与并发索引插入 blob_chunks 时外键检查取的 KEY SHARE 锁冲突，
        // 等它提交），再用新语句复核引用。否则 `DELETE ... NOT EXISTS` 按旧快照判为无引用、等到锁后照删，
        // `ON DELETE CASCADE` 会连带删掉别的 blob 刚提交的关联与符号。锁住之后才来的插入会因外键失败而重试。
        let hashes: Vec<String> = hashes.into_iter().collect();
        for group in batches(&hashes, IN_BATCH) {
            pg_lock_rows(&mut conn, "chunks", "content_hash", group).await?;
        }
        for group in batches(&hashes, IN_BATCH) {
            on!(&mut conn, |c, Db| {
                let mut qb = QueryBuilder::<Db>::new("DELETE FROM chunks WHERE content_hash IN ");
                push_in_list(&mut qb, group);
                qb.push(
                    " AND NOT EXISTS (SELECT 1 FROM blob_chunks bc WHERE bc.content_hash = chunks.content_hash)",
                );
                qb.build().execute(&mut *c).await?;
                Ok::<_, sqlx::Error>(())
            })?;
        }
        Ok(())
    }

    async fn find_pending(&self, blob_names: Option<&[String]>) -> OceResult<Vec<Blob>> {
        if matches!(blob_names, Some(names) if names.is_empty()) {
            return Ok(Vec::new());
        }
        acquire!(self.shared, conn);
        fetch_blobs(&mut conn, blob_names, true).await
    }

    async fn list_pending_names(&self) -> OceResult<Vec<String>> {
        acquire!(self.shared, conn);
        on!(&mut conn, |c, Db| {
            let rows = qb!(Db; "SELECT blob_name FROM blobs WHERE status = 'pending' ORDER BY blob_name"; ).build()
                .fetch_all(&mut *c)
                .await?;
            let mut out = Vec::with_capacity(rows.len());
            for r in rows {
                out.push(r.try_get::<String, _>(0)?);
            }
            Ok::<_, sqlx::Error>(out)
        })
    }

    async fn find_expired(&self, ttl_days: i64, batch_size: i64) -> OceResult<Vec<String>> {
        acquire!(self.shared, conn);
        let threshold = Utc::now() - Duration::days(ttl_days);
        on!(&mut conn, |c, Db| {
            let rows = qb!(Db; "SELECT blob_name FROM blobs WHERE last_seen < {} ORDER BY last_seen LIMIT {}"; threshold, batch_size).build()
            .fetch_all(&mut *c)
            .await?;
            let mut out = Vec::with_capacity(rows.len());
            for r in rows {
                out.push(r.try_get::<String, _>(0)?);
            }
            Ok::<_, sqlx::Error>(out)
        })
    }

    async fn touch_last_seen(&self, blob_names: &[String]) -> OceResult<()> {
        if blob_names.is_empty() {
            return Ok(());
        }
        acquire!(self.shared, conn);
        let now = Utc::now();
        let names = dedup_names(blob_names);
        for group in batches(&names, IN_BATCH) {
            on!(&mut conn, |c, Db| {
                let mut qb = QueryBuilder::<Db>::new("UPDATE blobs SET last_seen = ");
                qb.push_bind(now).push(" WHERE blob_name IN ");
                push_in_list(&mut qb, group);
                qb.build().execute(&mut *c).await?;
                Ok::<_, sqlx::Error>(())
            })?;
        }
        Ok(())
    }

    async fn mark_status_if(
        &self,
        blob_names: &[String],
        from: BlobStatus,
        to: BlobStatus,
        error_message: Option<&str>,
    ) -> OceResult<u64> {
        if blob_names.is_empty() {
            return Ok(0);
        }
        acquire!(self.shared, conn);
        let names = dedup_names(blob_names);
        let mut affected = 0u64;
        for group in batches(&names, IN_BATCH) {
            affected += on!(&mut conn, |c, Db| {
                let mut qb = QueryBuilder::<Db>::new("UPDATE blobs SET status = ");
                qb.push_bind(to.as_str())
                    .push(", error_message = ")
                    .push_bind(error_message)
                    .push(" WHERE status = ")
                    .push_bind(from.as_str())
                    .push(" AND blob_name IN ");
                push_in_list(&mut qb, group);
                let done = qb.build().execute(&mut *c).await?;
                Ok::<_, sqlx::Error>(done.rows_affected())
            })?;
        }
        Ok(affected)
    }

    async fn increment_retry_if_pending(&self, blob_name: &str) -> OceResult<bool> {
        acquire!(self.shared, conn);
        on!(&mut conn, |c, Db| {
            let done = qb!(Db; "UPDATE blobs SET retry_count = retry_count + 1 WHERE blob_name = {} AND status = {}"; blob_name, "pending")
                .build()
                .execute(&mut *c)
                .await?;
            Ok::<_, sqlx::Error>(done.rows_affected() > 0)
        })
    }

    async fn get_staging(&self, blob_name: &str) -> OceResult<Option<String>> {
        acquire!(self.shared, conn);
        on!(&mut conn, |c, Db| {
            let row = qb!(Db; "SELECT content FROM blob_staging WHERE blob_name = {}"; blob_name)
                .build()
                .fetch_optional(&mut *c)
                .await?;
            // 空文件存的是空串，必须与「不存在」区分。
            row.map(|r| r.try_get::<String, _>(0)).transpose()
        })
    }

    async fn save_staging(&self, blob_name: &str, content: &str) -> OceResult<()> {
        acquire!(self.shared, conn);
        let now = Utc::now();
        on!(&mut conn, |c, Db| {
            qb!(Db; "INSERT INTO blob_staging (blob_name, content, created_at) VALUES ({}, {}, {}) \
                 ON CONFLICT (blob_name) DO NOTHING"; blob_name, content, now).build()
            .execute(&mut *c)
            .await?;
            Ok::<_, sqlx::Error>(())
        })
    }

    async fn delete_staging(&self, blob_name: &str) -> OceResult<()> {
        acquire!(self.shared, conn);
        on!(&mut conn, |c, Db| {
            qb!(Db; "DELETE FROM blob_staging WHERE blob_name = {}"; blob_name)
                .build()
                .execute(&mut *c)
                .await?;
            Ok::<_, sqlx::Error>(())
        })
    }

    async fn find_stale_with_staging(
        &self,
        stale_hours: i64,
        limit: i64,
    ) -> OceResult<Vec<String>> {
        acquire!(self.shared, conn);
        let cutoff = Utc::now() - Duration::hours(stale_hours);
        on!(&mut conn, |c, Db| {
            let rows = qb!(Db; "SELECT b.blob_name FROM blobs b JOIN blob_staging s ON s.blob_name = b.blob_name \
                 WHERE b.status = 'pending' AND s.created_at < {} ORDER BY s.created_at LIMIT {}"; cutoff, limit).build()
            .fetch_all(&mut *c)
            .await?;
            let mut out = Vec::with_capacity(rows.len());
            for r in rows {
                out.push(r.try_get::<String, _>(0)?);
            }
            Ok::<_, sqlx::Error>(out)
        })
    }

    async fn save_symbols(
        &self,
        blob_name: &str,
        symbols: &[(String, SymbolOccurrence)],
    ) -> OceResult<()> {
        acquire!(self.shared, conn);
        on!(&mut conn, |c, Db| {
            qb!(Db; "DELETE FROM symbol_occurrences WHERE blob_name = {}"; blob_name)
                .build()
                .execute(&mut *c)
                .await?;
            Ok::<_, sqlx::Error>(())
        })?;
        let now = Utc::now();
        for group in batches(symbols, rows_per_batch(7)) {
            on!(&mut conn, |c, Db| {
                let mut qb = QueryBuilder::<Db>::new(
                    "INSERT INTO symbol_occurrences (identifier, blob_name, content_hash, kind, \
                     start_line, end_line, created_at) ",
                );
                qb.push_values(group.iter(), |mut b, (hash, sym)| {
                    b.push_bind(sym.identifier.as_str())
                        .push_bind(blob_name)
                        .push_bind(hash.as_str())
                        .push_bind(sym.kind.as_str())
                        .push_bind(i64::from(sym.start_line))
                        .push_bind(i64::from(sym.end_line))
                        .push_bind(now);
                });
                qb.push(" ON CONFLICT (identifier, blob_name, content_hash, kind) DO NOTHING");
                qb.build().persistent(false).execute(&mut *c).await?;
                Ok::<_, sqlx::Error>(())
            })?;
        }
        Ok(())
    }
    async fn get_staging_many(&self, blob_names: &[String]) -> OceResult<BTreeMap<String, String>> {
        let mut out = BTreeMap::new();
        if blob_names.is_empty() {
            return Ok(out);
        }
        acquire!(self.shared, conn);
        let names = dedup_names(blob_names);
        for group in batches(&names, IN_BATCH) {
            let rows: Vec<(String, String)> = on!(&mut conn, |c, Db| {
                let mut qb = QueryBuilder::<Db>::new(
                    "SELECT blob_name, content FROM blob_staging WHERE blob_name IN ",
                );
                push_in_list(&mut qb, group);
                let rows = qb.build().fetch_all(&mut *c).await?;
                let mut parsed = Vec::with_capacity(rows.len());
                for r in rows {
                    parsed.push((r.try_get::<String, _>(0)?, r.try_get::<String, _>(1)?));
                }
                Ok::<_, sqlx::Error>(parsed)
            })?;
            out.extend(rows);
        }
        Ok(out)
    }

    async fn save_staging_many(&self, items: &[(String, String)]) -> OceResult<()> {
        if items.is_empty() {
            return Ok(());
        }
        acquire!(self.shared, conn);
        let now = Utc::now();
        for group in batches(items, rows_per_batch(3)) {
            on!(&mut conn, |c, Db| {
                let mut qb = QueryBuilder::<Db>::new(
                    "INSERT INTO blob_staging (blob_name, content, created_at) ",
                );
                qb.push_values(group.iter(), |mut b, (name, content)| {
                    b.push_bind(name.as_str())
                        .push_bind(content.as_str())
                        .push_bind(now);
                });
                qb.push(" ON CONFLICT (blob_name) DO NOTHING");
                qb.build().persistent(false).execute(&mut *c).await?;
                Ok::<_, sqlx::Error>(())
            })?;
        }
        Ok(())
    }

    async fn delete_staging_many(&self, blob_names: &[String]) -> OceResult<()> {
        if blob_names.is_empty() {
            return Ok(());
        }
        acquire!(self.shared, conn);
        let names = dedup_names(blob_names);
        for group in batches(&names, IN_BATCH) {
            on!(&mut conn, |c, Db| {
                let mut qb =
                    QueryBuilder::<Db>::new("DELETE FROM blob_staging WHERE blob_name IN ");
                push_in_list(&mut qb, group);
                qb.build().execute(&mut *c).await?;
                Ok::<_, sqlx::Error>(())
            })?;
        }
        Ok(())
    }

    async fn save_chunk_links(&self, writes: &[ChunkedBlobWrite]) -> OceResult<()> {
        if writes.is_empty() {
            return Ok(());
        }
        acquire!(self.shared, conn);
        // 同名多次出现以最后一个为准。
        let mut latest: BTreeMap<&str, &ChunkedBlobWrite> = BTreeMap::new();
        for write in writes {
            latest.insert(write.blob_name.as_str(), write);
        }
        let unique: Vec<&ChunkedBlobWrite> = latest.into_values().collect();
        let names: Vec<String> = unique.iter().map(|w| w.blob_name.clone()).collect();
        // PostgreSQL：先按名字顺序锁住 blob 父行，与符号回填（同样先锁父行、再核对 chunk 列表）串行，
        // 回填不会在核对之后、重写之前被这里的重新索引插队而写回旧快照。SQLite 无操作。
        for group in batches(&names, IN_BATCH) {
            pg_lock_rows(&mut conn, "blobs", "blob_name", group).await?;
        }
        for table in ["blob_chunks", "symbol_occurrences"] {
            for group in batches(&names, IN_BATCH) {
                on!(&mut conn, |c, Db| {
                    let mut qb =
                        QueryBuilder::<Db>::new(format!("DELETE FROM {table} WHERE blob_name IN "));
                    push_in_list(&mut qb, group);
                    qb.build().execute(&mut *c).await?;
                    Ok::<_, sqlx::Error>(())
                })?;
            }
        }
        let links: Vec<(&str, usize, &ChunkRef)> = unique
            .iter()
            .flat_map(|w| {
                w.chunks
                    .iter()
                    .enumerate()
                    .map(move |(i, r)| (w.blob_name.as_str(), i, r))
            })
            .collect();
        for group in batches(&links, rows_per_batch(6)) {
            on!(&mut conn, |c, Db| {
                let mut qb = QueryBuilder::<Db>::new(
                    "INSERT INTO blob_chunks (blob_name, content_hash, start_line, end_line, chunk_index, scope) ",
                );
                qb.push_values(group.iter(), |mut b, (name, index, r)| {
                    b.push_bind(*name)
                        .push_bind(r.content_hash.as_str())
                        .push_bind(i64::from(r.start_line))
                        .push_bind(i64::from(r.end_line))
                        .push_bind(i64::try_from(*index).unwrap_or(i64::MAX))
                        .push_bind(r.scope.as_deref());
                });
                qb.push(" ON CONFLICT (blob_name, content_hash, start_line, end_line) DO NOTHING");
                qb.build().persistent(false).execute(&mut *c).await?;
                Ok::<_, sqlx::Error>(())
            })?;
        }
        let now = Utc::now();
        let symbols: Vec<(&str, &(String, SymbolOccurrence))> = unique
            .iter()
            .flat_map(|w| w.symbols.iter().map(move |s| (w.blob_name.as_str(), s)))
            .collect();
        for group in batches(&symbols, rows_per_batch(7)) {
            on!(&mut conn, |c, Db| {
                let mut qb = QueryBuilder::<Db>::new(
                    "INSERT INTO symbol_occurrences (identifier, blob_name, content_hash, kind, \
                     start_line, end_line, created_at) ",
                );
                qb.push_values(group.iter(), |mut b, (name, (hash, sym))| {
                    b.push_bind(sym.identifier.as_str())
                        .push_bind(*name)
                        .push_bind(hash.as_str())
                        .push_bind(sym.kind.as_str())
                        .push_bind(i64::from(sym.start_line))
                        .push_bind(i64::from(sym.end_line))
                        .push_bind(now);
                });
                qb.push(" ON CONFLICT (identifier, blob_name, content_hash, kind) DO NOTHING");
                qb.build().persistent(false).execute(&mut *c).await?;
                Ok::<_, sqlx::Error>(())
            })?;
        }
        Ok(())
    }

    /// 按名字主键顺序分页扫描（游标 `after`），整轮 GC 每行只看一次；跳过的行（在飞、复核未过）不会在下一页重现。
    /// 存活链引用用 `NOT EXISTS` 经 `ix_chain_members_blob_name` 逐行探测，每个 blob 通常只在一两条链里。
    async fn find_unreferenced_expired(
        &self,
        cutoff: DateTime<Utc>,
        seen_before: DateTime<Utc>,
        after: Option<&str>,
        limit: i64,
    ) -> OceResult<Vec<String>> {
        acquire!(self.shared, conn);
        on!(&mut conn, |c, Db| {
            let mut qb =
                QueryBuilder::<Db>::new("SELECT b.blob_name FROM blobs b WHERE b.last_seen < ");
            qb.push_bind(seen_before);
            if let Some(after) = after {
                qb.push(" AND b.blob_name > ").push_bind(after);
            }
            qb.push(
                " AND NOT EXISTS (SELECT 1 FROM chain_members cm JOIN chains c ON c.chain_id = cm.chain_id \
                 WHERE cm.blob_name = b.blob_name AND (c.updated_at >= ",
            );
            qb.push_bind(cutoff)
                .push(" OR COALESCE(c.last_used_at, c.updated_at) >= ")
                .push_bind(cutoff)
                .push(")) ORDER BY b.blob_name LIMIT ")
                .push_bind(limit);
            let rows = qb.build().fetch_all(&mut *c).await?;
            let mut out = Vec::with_capacity(rows.len());
            for r in rows {
                out.push(r.try_get::<String, _>(0)?);
            }
            Ok::<_, sqlx::Error>(out)
        })
    }

    async fn find_unreferenced(
        &self,
        blob_names: &[String],
        exclude_chains: &[String],
    ) -> OceResult<Vec<(String, DateTime<Utc>)>> {
        if blob_names.is_empty() {
            return Ok(Vec::new());
        }
        acquire!(self.shared, conn);
        let names = dedup_names(blob_names);
        let mut out = Vec::new();
        for group in batches(&names, IN_BATCH.saturating_sub(exclude_chains.len()).max(1)) {
            let found: Vec<(String, DateTime<Utc>)> = on!(&mut conn, |c, Db| {
                let mut qb = QueryBuilder::<Db>::new(
                    "SELECT b.blob_name, b.last_seen FROM blobs b WHERE b.blob_name IN ",
                );
                push_in_list(&mut qb, group);
                qb.push(" AND NOT EXISTS (SELECT 1 FROM chain_members cm WHERE cm.blob_name = b.blob_name");
                if !exclude_chains.is_empty() {
                    qb.push(" AND cm.chain_id NOT IN ");
                    push_in_list(&mut qb, exclude_chains);
                }
                qb.push(") ORDER BY b.blob_name");
                let rows = qb.build().fetch_all(&mut *c).await?;
                let mut names = Vec::with_capacity(rows.len());
                for r in rows {
                    names.push((
                        r.try_get::<String, _>(0)?,
                        r.try_get::<DateTime<Utc>, _>(1)?,
                    ));
                }
                Ok::<_, sqlx::Error>(names)
            })?;
            out.extend(found);
        }
        Ok(out)
    }

    async fn count_chunk_links(&self, blob_names: &[String]) -> OceResult<i64> {
        if blob_names.is_empty() {
            return Ok(0);
        }
        acquire!(self.shared, conn);
        let names = dedup_names(blob_names);
        let mut total = 0i64;
        for group in batches(&names, IN_BATCH) {
            total += on!(&mut conn, |c, Db| {
                let mut qb =
                    QueryBuilder::<Db>::new("SELECT COUNT(*) FROM blob_chunks WHERE blob_name IN ");
                push_in_list(&mut qb, group);
                let row = qb.build().fetch_one(&mut *c).await?;
                row.try_get::<i64, _>(0)
            })?;
        }
        Ok(total)
    }

    /// 复核用的 SELECT 与删除在同一写事务里：SQLite 的写事务以 `BEGIN IMMEDIATE` 开启，期间没有其它写者。
    /// PostgreSQL（读已提交）：先按名字顺序 `FOR UPDATE` 锁住候选行（等并发 checkpoint 的 `touch_members` 等持锁者提交），
    /// 再用**新语句**复核——新语句的快照看得到锁释放前提交的 `chain_members` 与 `last_seen`；单条
    /// `NOT EXISTS ... FOR UPDATE` 等到行锁后只会按新行版本重算本表条件，关联表仍是旧快照。
    /// 锁住之后才开始的 checkpoint 会在 `touch_members` 处等本事务提交，提交后它看到 blob 已删，
    /// 由 checkpoint 的 `missing_blob_names` 让客户端补传。
    async fn delete_unreferenced(
        &self,
        blob_names: &[String],
        last_seen_before: Option<DateTime<Utc>>,
    ) -> OceResult<DeletedBlobs> {
        if blob_names.is_empty() {
            return Ok(DeletedBlobs::default());
        }
        let names = dedup_names(blob_names);
        let mut keep: Vec<String> = Vec::new();
        {
            acquire!(self.shared, conn);
            for group in batches(&names, IN_BATCH) {
                pg_lock_rows(&mut conn, "blobs", "blob_name", group).await?;
            }
            for group in batches(&names, IN_BATCH) {
                let found: Vec<String> = on!(&mut conn, |c, Db| {
                    let mut qb = QueryBuilder::<Db>::new(
                        "SELECT b.blob_name FROM blobs b WHERE b.blob_name IN ",
                    );
                    push_in_list(&mut qb, group);
                    if let Some(before) = last_seen_before {
                        qb.push(" AND b.last_seen < ").push_bind(before);
                    }
                    qb.push(
                        " AND NOT EXISTS (SELECT 1 FROM chain_members cm WHERE cm.blob_name = b.blob_name)",
                    );
                    let rows = qb.build().fetch_all(&mut *c).await?;
                    let mut out = Vec::with_capacity(rows.len());
                    for r in rows {
                        out.push(r.try_get::<String, _>(0)?);
                    }
                    Ok::<_, sqlx::Error>(out)
                })?;
                keep.extend(found);
            }
        }
        let chunk_links = self.count_chunk_links(&keep).await?;
        self.delete_many(&keep).await?;
        Ok(DeletedBlobs {
            blob_names: keep,
            chunk_links,
        })
    }
}
