//! 基于 symbol_occurrences 倒排表的精确标识符召回。对应 Python `symbol_search_store.py`。

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::time::Duration;

use async_trait::async_trait;
use oce_core::OceResult;
use oce_core::ports::ExactSearchStore;
use oce_core::search::SearchHit;
use oce_core::symbols::SymbolKind;
use oce_db::DbPool;
use sqlx::{QueryBuilder, Row};

use crate::conn::{IN_BATCH, batches, on, push_in_list, to_u32, with_pool_conn};

/// 单次查询最多参与匹配的标识符数（防止异常长的查询耗尽绑定参数）。
const MAX_IDENTIFIERS: usize = 500;
/// scope 超过这个数量时先按标识符取候选 blob、在内存里按 scope 过滤，
/// 而不是把整个 scope 作为 `IN (...)` 绑定参数交给 SQLite（2 万个参数的 IN 在 50 万行符号表上要几十毫秒到秒级）。
const LARGE_SCOPE: usize = 512;
/// 大小写不精确匹配（命中的是小写变体而非用户给的写法）的扣分。
const CASE_MISMATCH_PENALTY: f64 = 0.05;

/// (identifier, kind, blob_name, path, content, content_hash, start_line, end_line)
type SymbolRow = (String, String, String, String, String, String, i64, i64);

#[derive(Clone)]
pub struct SymbolSearchStore {
    pool: DbPool,
    max_scope_blobs: usize,
    timeout: Duration,
}

impl SymbolSearchStore {
    /// `max_scope_blobs = 0` 表示不限制 scope 大小。
    pub fn new(pool: DbPool, max_scope_blobs: usize, timeout: Duration) -> Self {
        Self {
            pool,
            max_scope_blobs,
            timeout,
        }
    }

    /// endpoint > definition；其它未知 kind 兜底最低。
    pub fn score_by_kind(kind: &str) -> f64 {
        match SymbolKind::parse(kind) {
            Some(SymbolKind::Endpoint) => 1.0,
            Some(SymbolKind::Definition) => 0.95,
            None => 0.85,
        }
    }

    /// 见 `query` 中的说明：按标识符查出候选 (kind, blob)，在内存里按 scope 过滤并截取前 `row_limit` 个 blob。
    async fn narrow_scope(
        &self,
        candidates: &[String],
        scope: &[String],
        row_limit: usize,
    ) -> OceResult<Vec<String>> {
        let wanted: HashSet<&str> = scope.iter().map(String::as_str).collect();
        let mut keys: BTreeSet<(u8, String)> = BTreeSet::new();
        with_pool_conn!(&self.pool, conn, {
            for group in batches(candidates, IN_BATCH) {
                let rows: Vec<(String, String)> = on!(&mut conn, |c, Db| {
                    // 与主查询保持相同的 JOIN 条件（必须有 blob_chunks 行），否则会选中根本产不出行的 blob。
                    let mut qb = QueryBuilder::<Db>::new(
                        "SELECT DISTINCT so.kind, so.blob_name FROM symbol_occurrences so \
                         JOIN blob_chunks bc ON bc.content_hash = so.content_hash AND bc.blob_name = so.blob_name \
                         WHERE so.identifier IN ",
                    );
                    push_in_list(&mut qb, group);
                    let rows = qb.build().fetch_all(&mut *c).await?;
                    let mut parsed = Vec::with_capacity(rows.len());
                    for r in rows {
                        parsed.push((r.try_get("kind")?, r.try_get("blob_name")?));
                    }
                    Ok::<_, sqlx::Error>(parsed)
                })?;
                for (kind, blob_name) in rows {
                    if wanted.contains(blob_name.as_str()) {
                        let rank = match kind.as_str() {
                            "endpoint" => 0,
                            "definition" => 1,
                            _ => 2,
                        };
                        keys.insert((rank, blob_name));
                    }
                }
            }
        });
        let mut seen = HashSet::new();
        Ok(keys
            .into_iter()
            .take(row_limit)
            .filter_map(|(_, blob)| seen.insert(blob.clone()).then_some(blob))
            .collect())
    }

    async fn query(
        &self,
        identifiers: &[String],
        allowed: Option<&[String]>,
        top_k: usize,
    ) -> OceResult<Vec<SearchHit>> {
        // 候选标识符 = 用户写法 + 小写变体；命中非原写法的扣分，实现「大小写精确匹配加分」。
        let exact: BTreeSet<&str> = identifiers.iter().map(String::as_str).collect();
        let mut candidates: Vec<String> = identifiers.to_vec();
        for item in identifiers {
            let lower = item.to_lowercase();
            if !exact.contains(lower.as_str()) && !candidates.contains(&lower) {
                candidates.push(lower);
            }
        }
        let row_limit = i64::try_from(top_k.saturating_mul(20).max(top_k)).unwrap_or(i64::MAX);
        let scope_batch = IN_BATCH.saturating_sub(candidates.len()).max(1);
        // 大 scope：先筛出「按排序键最靠前的 row_limit 个 (kind, blob)」，再只用这些 blob 跑原查询。
        // 与原查询等价：被筛掉的 blob 的行在 `ORDER BY kind_rank, blob_name` 下全部排在这些 blob 之后，
        // 而每个 (kind, blob) 至少贡献一行，所以前 row_limit 行必然落在被保留的 blob 里。
        let narrowed: Option<Vec<String>> = match allowed {
            Some(names) if names.len() > LARGE_SCOPE => Some(
                self.narrow_scope(
                    &candidates,
                    names,
                    usize::try_from(row_limit).unwrap_or(usize::MAX),
                )
                .await?,
            ),
            _ => None,
        };
        let allowed = match &narrowed {
            Some(blobs) if blobs.is_empty() => return Ok(Vec::new()),
            Some(blobs) => Some(blobs.as_slice()),
            None => allowed,
        };
        let scopes: Vec<Option<&[String]>> = match allowed {
            Some(names) => batches(names, scope_batch).map(Some).collect(),
            None => vec![None],
        };

        // (blob, content_hash, start, end) -> hit；同一位置多个符号取最高分。
        let mut best: BTreeMap<(String, String, u32, u32), SearchHit> = BTreeMap::new();
        with_pool_conn!(&self.pool, conn, {
            for scope in scopes {
                let rows: Vec<SymbolRow> = on!(&mut conn, |c, Db| {
                    let mut qb = QueryBuilder::<Db>::new(
                        "SELECT so.identifier, so.kind, so.blob_name, b.path, '' AS content, so.content_hash, \
                             bc.start_line, bc.end_line \
                             FROM symbol_occurrences so \
                             JOIN blobs b ON b.blob_name = so.blob_name \
                             JOIN blob_chunks bc ON bc.content_hash = so.content_hash AND bc.blob_name = so.blob_name \
                             WHERE so.identifier IN ",
                    );
                    push_in_list(&mut qb, &candidates);
                    if let Some(scope) = scope {
                        qb.push(" AND so.blob_name IN ");
                        push_in_list(&mut qb, scope);
                    }
                    qb.push(
                            " ORDER BY CASE so.kind WHEN 'endpoint' THEN 0 WHEN 'definition' THEN 1 ELSE 2 END, \
                             so.blob_name, bc.start_line LIMIT ",
                        );
                    qb.push_bind(row_limit);
                    let rows = qb.build().fetch_all(&mut *c).await?;
                    let mut parsed = Vec::with_capacity(rows.len());
                    for r in rows {
                        parsed.push((
                            r.try_get("identifier")?,
                            r.try_get("kind")?,
                            r.try_get("blob_name")?,
                            r.try_get("path")?,
                            r.try_get("content")?,
                            r.try_get("content_hash")?,
                            r.try_get("start_line")?,
                            r.try_get("end_line")?,
                        ));
                    }
                    Ok::<_, sqlx::Error>(parsed)
                })?;
                for (identifier, kind, blob_name, path, content, content_hash, start, end) in rows {
                    let mut score = Self::score_by_kind(&kind);
                    if !exact.contains(identifier.as_str()) {
                        score -= CASE_MISMATCH_PENALTY;
                    }
                    let (start_line, end_line) = (to_u32(start), to_u32(end));
                    let key = (
                        blob_name.clone(),
                        content_hash.clone(),
                        start_line,
                        end_line,
                    );
                    let hit = SearchHit {
                        blob_name,
                        path,
                        content,
                        score,
                        content_hash,
                        start_line,
                        end_line,
                    };
                    match best.get_mut(&key) {
                        Some(old) if old.score >= hit.score => {}
                        Some(old) => *old = hit,
                        None => {
                            best.insert(key, hit);
                        }
                    }
                }
            }
        });
        let mut hits: Vec<SearchHit> = best.into_values().collect();
        // BTreeMap 的键序是稳定的次序，sort_by 稳定，所以同分按 (blob, hash, 行号) 排。
        hits.sort_by(|a, b| b.score.total_cmp(&a.score));
        hits.truncate(top_k);
        // 正文只给最终留下的 top_k 条取：高频标识符会命中成百上千行，逐行带出整段 chunk 正文代价很大。
        let wanted: Vec<String> = hits
            .iter()
            .map(|h| h.content_hash.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let mut contents: BTreeMap<String, String> = BTreeMap::new();
        with_pool_conn!(&self.pool, conn, {
            for group in batches(&wanted, IN_BATCH) {
                let rows: Vec<(String, String)> = on!(&mut conn, |c, Db| {
                    let mut qb = QueryBuilder::<Db>::new(
                        "SELECT content_hash, content FROM chunks WHERE content_hash IN ",
                    );
                    push_in_list(&mut qb, group);
                    let rows = qb.build().fetch_all(&mut *c).await?;
                    let mut parsed = Vec::with_capacity(rows.len());
                    for r in rows {
                        parsed.push((r.try_get("content_hash")?, r.try_get("content")?));
                    }
                    Ok::<_, sqlx::Error>(parsed)
                })?;
                contents.extend(rows);
            }
        });
        for hit in &mut hits {
            if let Some(content) = contents.get(&hit.content_hash) {
                hit.content = content.clone();
            }
        }
        Ok(hits)
    }
}

#[async_trait]
impl ExactSearchStore for SymbolSearchStore {
    /// scope 超过 `max_scope_blobs`、查询超时都返回空（精确召回只是增强，不应拖垮检索）。
    /// `allowed_blob_names = Some(&[])` 表示没有可搜索内容，同样返回空。
    async fn search_exact(
        &self,
        identifiers: &[String],
        allowed_blob_names: Option<&[String]>,
        top_k: usize,
    ) -> OceResult<Vec<SearchHit>> {
        let mut seen = BTreeSet::new();
        let identifiers: Vec<String> = identifiers
            .iter()
            .filter(|s| !s.is_empty() && seen.insert(s.as_str()))
            .take(MAX_IDENTIFIERS)
            .cloned()
            .collect();
        if identifiers.is_empty() || top_k == 0 {
            return Ok(Vec::new());
        }
        if let Some(allowed) = allowed_blob_names {
            if allowed.is_empty()
                || (self.max_scope_blobs > 0 && allowed.len() > self.max_scope_blobs)
            {
                return Ok(Vec::new());
            }
        }
        match tokio::time::timeout(
            self.timeout,
            self.query(&identifiers, allowed_blob_names, top_k),
        )
        .await
        {
            Ok(result) => result,
            Err(_) => {
                tracing::warn!(timeout = ?self.timeout, "symbol exact search timed out");
                Ok(Vec::new())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use oce_core::blob::Blob;
    use oce_core::chunk::{Chunk, ChunkRef, sha256_hex};
    use oce_core::ports::UnitOfWorkFactory;
    use oce_core::symbols::SymbolOccurrence;

    use super::*;
    use crate::SqlUnitOfWorkFactory;

    fn bname(i: usize) -> String {
        sha256_hex(format!("sym-blob-{i}").as_bytes())
    }

    /// 大 scope（走「先筛 blob 再查」路径）与小 scope 逐批查询的并集必须得到同样的结果。
    #[tokio::test]
    async fn large_scope_matches_direct_scope_query() {
        let path = std::env::temp_dir().join(format!("oce-symbol-large-{}.db", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let url = format!("sqlite+aiosqlite:///{}", path.display());
        let pool = oce_db::connect_and_migrate(&url, 4, 0).await.unwrap();
        let factory = SqlUnitOfWorkFactory::new(pool.clone());

        let total = LARGE_SCOPE + 200;
        let uow = factory.begin().await.unwrap();
        for i in 0..total {
            let chunk = Chunk::new("", format!("fn target_{i}() {{}}"), 1, 1, None).unwrap();
            uow.chunks()
                .save_many(std::slice::from_ref(&chunk))
                .await
                .unwrap();
            let mut blob = Blob::new(bname(i), format!("src/f{i}.rs")).unwrap();
            blob.add_chunk(ChunkRef::new(chunk.content_hash.clone(), 1, 1).unwrap());
            uow.blobs().save_many(&[blob]).await.unwrap();
            // 偶数 blob 是定义，奇数是 endpoint：覆盖 kind 排序。
            let kind = if i % 2 == 0 {
                SymbolKind::Definition
            } else {
                SymbolKind::Endpoint
            };
            let occ = SymbolOccurrence {
                identifier: "target".into(),
                kind,
                start_line: 1,
                end_line: 1,
            };
            uow.blobs()
                .save_symbols(&bname(i), &[(chunk.content_hash.clone(), occ)])
                .await
                .unwrap();
        }
        uow.commit().await.unwrap();

        let store = SymbolSearchStore::new(pool, 0, Duration::from_secs(30));
        let ids = vec!["target".to_owned()];
        // scope = 除每 7 个中的 1 个外的所有 blob，外加一批不存在的名字。
        let mut scope: Vec<String> = (0..total).filter(|i| i % 7 != 0).map(bname).collect();
        scope.extend((0..50).map(|i| sha256_hex(format!("ghost-{i}").as_bytes())));
        assert!(scope.len() > LARGE_SCOPE);
        let large = store.query(&ids, Some(&scope), 5).await.unwrap();

        // 基准：不用大 scope 路径，直接逐小批查询后按同一规则合并。
        let mut expected = Vec::new();
        for group in scope.chunks(100) {
            expected.extend(store.query(&ids, Some(group), 5).await.unwrap());
        }
        expected.sort_by(|a, b| {
            b.score
                .total_cmp(&a.score)
                .then_with(|| a.blob_name.cmp(&b.blob_name))
        });
        expected.truncate(5);
        assert_eq!(large.len(), 5);
        assert_eq!(
            large.iter().map(|h| &h.blob_name).collect::<Vec<_>>(),
            expected.iter().map(|h| &h.blob_name).collect::<Vec<_>>()
        );
        // endpoint（得分 1.0）优先，且都在 scope 内。
        assert!(large.iter().all(|h| h.score == 1.0));
        assert!(large.iter().all(|h| h.content.starts_with("fn target_")));
        assert!(large.iter().all(|h| scope.contains(&h.blob_name)));
        // scope 内无命中时返回空。
        let ghosts: Vec<String> = (0..LARGE_SCOPE + 1)
            .map(|i| sha256_hex(format!("none-{i}").as_bytes()))
            .collect();
        assert!(
            store
                .query(&ids, Some(&ghosts), 5)
                .await
                .unwrap()
                .is_empty()
        );
    }
}
