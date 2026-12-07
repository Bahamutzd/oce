//! `LexicalSearchStore`：从 `blob_chunks`/`chunks` 惰性重建的内存 BM25 索引。
//!
//! 不新增任何持久化表：索引完全由已落库的 chunk 派生，SQLite 与 PostgreSQL 服务模式都可用，
//! 也不依赖「谁在写」——每次检索先取一次 `(COUNT, MAX(id))` 指纹，与索引快照不一致才重建
//! （内容按 `content_hash` 缓存分词结果，重建只读取新增 chunk 的正文）。

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use oce_core::search::SearchHit;
use oce_core::{OceError, OceResult};
use oce_db::DbPool;
use sqlx::{QueryBuilder, Row};
use tokio::sync::Mutex;
use tracing::debug;

use crate::index::{ChunkTerms, LexicalDocInput, LexicalIndex};

/// 词面召回端口（与 `ExactSearchStore` 并列，由检索管线作为一路召回使用）。
#[async_trait]
pub trait LexicalSearchStore: Send + Sync {
    async fn search_lexical(
        &self,
        query: &str,
        allowed_blob_names: &[String],
        top_k: usize,
    ) -> OceResult<Vec<SearchHit>>;
}

/// 一次 `IN (...)` 最多绑定的参数个数（SQLite 默认上限 32766，留出余量）。
const IN_BATCH: usize = 20_000;

struct Snapshot {
    fingerprint: (i64, i64),
    index: Arc<LexicalIndex>,
}

struct State {
    snapshot: Option<Snapshot>,
    /// content_hash -> 分词结果；跨重建复用，避免重复读正文与分词。
    cache: HashMap<String, Arc<ChunkTerms>>,
}

pub struct SqlLexicalSearchStore {
    pool: DbPool,
    state: Mutex<State>,
}

type MetaRow = (String, String, String, i64, i64);

fn infra(err: sqlx::Error) -> OceError {
    OceError::infra(err)
}

impl SqlLexicalSearchStore {
    pub fn new(pool: DbPool) -> Self {
        Self {
            pool,
            state: Mutex::new(State {
                snapshot: None,
                cache: HashMap::new(),
            }),
        }
    }

    async fn fingerprint(&self) -> OceResult<(i64, i64)> {
        const SQL: &str =
            "SELECT COUNT(*) AS n, CAST(COALESCE(MAX(id), 0) AS BIGINT) AS m FROM blob_chunks";
        match &self.pool {
            DbPool::Sqlite(pool) => {
                let row = sqlx::query(SQL).fetch_one(pool).await.map_err(infra)?;
                Ok((
                    row.try_get("n").map_err(infra)?,
                    row.try_get("m").map_err(infra)?,
                ))
            }
            DbPool::Postgres(pool) => {
                let row = sqlx::query(SQL).fetch_one(pool).await.map_err(infra)?;
                Ok((
                    row.try_get("n").map_err(infra)?,
                    row.try_get("m").map_err(infra)?,
                ))
            }
        }
    }

    async fn load_meta(&self) -> OceResult<Vec<MetaRow>> {
        const SQL: &str = "SELECT bc.blob_name AS blob_name, b.path AS path, bc.content_hash AS content_hash, \
             bc.start_line AS start_line, bc.end_line AS end_line \
             FROM blob_chunks bc JOIN blobs b ON b.blob_name = bc.blob_name \
             ORDER BY bc.id";
        macro_rules! decode {
            ($rows:expr) => {{
                let mut out = Vec::with_capacity($rows.len());
                for r in $rows {
                    out.push((
                        r.try_get("blob_name").map_err(infra)?,
                        r.try_get("path").map_err(infra)?,
                        r.try_get("content_hash").map_err(infra)?,
                        r.try_get("start_line").map_err(infra)?,
                        r.try_get("end_line").map_err(infra)?,
                    ));
                }
                out
            }};
        }
        Ok(match &self.pool {
            DbPool::Sqlite(pool) => {
                let rows = sqlx::query(SQL).fetch_all(pool).await.map_err(infra)?;
                decode!(rows)
            }
            DbPool::Postgres(pool) => {
                let rows = sqlx::query(SQL).fetch_all(pool).await.map_err(infra)?;
                decode!(rows)
            }
        })
    }

    async fn load_contents(&self, hashes: &[String]) -> OceResult<Vec<(String, String)>> {
        let mut out = Vec::new();
        for group in hashes.chunks(IN_BATCH) {
            macro_rules! fetch {
                ($db:ty, $pool:expr) => {{
                    let mut qb = QueryBuilder::<$db>::new(
                        "SELECT content_hash, content FROM chunks WHERE content_hash IN (",
                    );
                    let mut sep = qb.separated(", ");
                    for hash in group {
                        sep.push_bind(hash.as_str());
                    }
                    sep.push_unseparated(")");
                    let rows = qb.build().fetch_all($pool).await.map_err(infra)?;
                    for r in rows {
                        out.push((
                            r.try_get::<String, _>("content_hash").map_err(infra)?,
                            r.try_get::<String, _>("content").map_err(infra)?,
                        ));
                    }
                }};
            }
            match &self.pool {
                DbPool::Sqlite(pool) => fetch!(sqlx::Sqlite, pool),
                DbPool::Postgres(pool) => fetch!(sqlx::Postgres, pool),
            }
        }
        Ok(out)
    }

    /// 指纹与快照一致时直接复用，否则重建并替换快照。
    async fn current_index(&self) -> OceResult<Arc<LexicalIndex>> {
        let fingerprint = self.fingerprint().await?;
        let mut state = self.state.lock().await;
        if let Some(snapshot) = &state.snapshot {
            if snapshot.fingerprint == fingerprint {
                return Ok(snapshot.index.clone());
            }
        }

        let started = std::time::Instant::now();
        let meta = self.load_meta().await?;
        let mut missing: Vec<String> = meta
            .iter()
            .filter(|(_, _, hash, _, _)| !state.cache.contains_key(hash))
            .map(|(_, _, hash, _, _)| hash.clone())
            .collect();
        missing.sort_unstable();
        missing.dedup();
        let contents = self.load_contents(&missing).await?;
        // 分词是 CPU 密集活，放到阻塞线程，避免卡住异步运行时。
        let tokenized = tokio::task::spawn_blocking(move || {
            contents
                .into_iter()
                .map(|(hash, content)| (hash, Arc::new(ChunkTerms::from_text(&content))))
                .collect::<Vec<_>>()
        })
        .await
        .map_err(OceError::infra)?;
        state.cache.extend(tokenized);

        let mut inputs = Vec::with_capacity(meta.len());
        for (blob_name, path, content_hash, start, end) in meta {
            let Some(terms) = state.cache.get(&content_hash) else {
                continue;
            };
            inputs.push(LexicalDocInput {
                blob_name,
                path,
                start_line: u32::try_from(start.max(0)).unwrap_or(u32::MAX),
                end_line: u32::try_from(end.max(0)).unwrap_or(u32::MAX),
                content_hash,
                terms: terms.clone(),
            });
        }
        // 已不被任何 blob_chunk 引用的缓存项顺带清掉，防止缓存只增不减。
        let live: std::collections::HashSet<&str> =
            inputs.iter().map(|d| d.content_hash.as_str()).collect();
        let stale: Vec<String> = state
            .cache
            .keys()
            .filter(|k| !live.contains(k.as_str()))
            .cloned()
            .collect();
        for key in stale {
            state.cache.remove(&key);
        }
        let index = Arc::new(
            tokio::task::spawn_blocking(move || LexicalIndex::build(inputs))
                .await
                .map_err(OceError::infra)?,
        );
        debug!(
            docs = index.len(),
            elapsed_ms = started.elapsed().as_millis() as u64,
            "词面索引已重建"
        );
        state.snapshot = Some(Snapshot {
            fingerprint,
            index: index.clone(),
        });
        Ok(index)
    }
}

#[async_trait]
impl LexicalSearchStore for SqlLexicalSearchStore {
    async fn search_lexical(
        &self,
        query: &str,
        allowed_blob_names: &[String],
        top_k: usize,
    ) -> OceResult<Vec<SearchHit>> {
        let index = self.current_index().await?;
        Ok(index.search(query, allowed_blob_names, top_k))
    }
}
