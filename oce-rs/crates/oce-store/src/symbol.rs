//! 基于 symbol_occurrences 倒排表的精确标识符召回。对应 Python `symbol_search_store.py`。

use std::collections::{BTreeMap, BTreeSet};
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
                        "SELECT so.identifier, so.kind, so.blob_name, b.path, ch.content, so.content_hash, \
                             bc.start_line, bc.end_line \
                             FROM symbol_occurrences so \
                             JOIN chunks ch ON ch.content_hash = so.content_hash \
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
