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
    /// 存储层超时；`None` = 不在存储层计时，由调用方负责（见 [`Self::with_timeout`]）。
    timeout: Option<Duration>,
}

impl SymbolSearchStore {
    /// `max_scope_blobs = 0` 表示不限制 scope 大小。查询超过 `timeout` 返回空结果（直接调用存储时的降级）。
    pub fn new(pool: DbPool, max_scope_blobs: usize, timeout: Duration) -> Self {
        Self {
            pool,
            max_scope_blobs,
            timeout: Some(timeout),
        }
    }

    /// 改设存储层超时；`None` 表示存储层不计时、超时交给调用方。
    ///
    /// 生产检索链路用 `None`，只让管线一层负责超时：两层用同一个期限时，任务恢复轮询时两个期限可能都已到，
    /// 内层先处理就把超时转成空的成功结果，管线把它记成「正常完成」（`exact.ran` 偏多、`timed_out` 偏少，
    /// 还污染成功耗时的分位数）。
    #[must_use]
    pub fn with_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.timeout = timeout;
        self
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
    /// scope 超过 `max_scope_blobs`、查询超过存储层超时都返回空（精确召回只是增强，不应拖垮检索）；
    /// 存储层不计时（[`SymbolSearchStore::with_timeout`] 设为 `None`）时一直等到查询完成，由调用方计时。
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
        let query = self.query(&identifiers, allowed_blob_names, top_k);
        let Some(timeout) = self.timeout else {
            return query.await;
        };
        match tokio::time::timeout(timeout, query).await {
            Ok(result) => result,
            Err(_) => {
                tracing::warn!(?timeout, "symbol exact search timed out");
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

    /// 规模参考（只断言正确性，不断言耗时）：3 万个 blob、每个 8 个定义符号（24 万行）的内存库上，
    /// 测不同 scope 大小 × 不同选择性的标识符的 exact 查询耗时，用来定 `exact_max_scope_blobs` 的默认值。
    /// 结果直接写进程 stderr（绕过 libtest 的输出捕获），CI 日志里能看到；测试构建的 SQLite 与 Rust 都没开优化，
    /// 数字只是 release 的上界量级。
    #[tokio::test]
    async fn large_scope_query_cost_reference() {
        use std::io::Write as _;
        use std::time::Instant;

        const BLOBS: i64 = 30_000;
        let pool = oce_db::connect_and_migrate("sqlite+aiosqlite:///:memory:", 1, 0)
            .await
            .unwrap();
        let DbPool::Sqlite(sqlite) = &pool else {
            panic!("内存库应是 SQLite");
        };
        let seed = Instant::now();
        let n = "WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i < 29999) ";
        let ts = "'2024-01-01T00:00:00Z'";
        for sql in [
            format!(
                "{n}INSERT INTO chunks (content_hash, content, content_size, created_at) \
                 SELECT printf('c%063d', i), 'public class Svc' || i || ' {{ }}', 24, {ts} FROM n"
            ),
            format!(
                "{n}INSERT INTO blobs (blob_name, path, status, last_seen, created_at) \
                 SELECT printf('%064d', i), 'src/f' || i || '.java', 'ready', {ts}, {ts} FROM n"
            ),
            format!(
                "{n}INSERT INTO blob_chunks (blob_name, content_hash, start_line, end_line, chunk_index) \
                 SELECT printf('%064d', i), printf('c%063d', i), 1, 20, 0 FROM n"
            ),
            // 每个 blob 8 个符号：唯一类名、30 个文件共有、3000 个文件共有、全部文件共有（toString 式）、4 个唯一填充。
            format!(
                "{n}, k(j) AS (SELECT 0 UNION ALL SELECT j + 1 FROM k WHERE j < 7) \
                 INSERT INTO symbol_occurrences (identifier, blob_name, content_hash, kind, start_line, end_line, created_at) \
                 SELECT CASE j WHEN 0 THEN 'Svc' || i WHEN 1 THEN 'mid' || (i % 1000) \
                   WHEN 2 THEN 'common' || (i % 10) WHEN 3 THEN 'hot' ELSE 'f' || i || '_' || j END, \
                 printf('%064d', i), printf('c%063d', i), \
                 CASE WHEN j = 1 AND i % 2 = 0 THEN 'endpoint' ELSE 'definition' END, 1, 20, {ts} \
                 FROM n, k"
            ),
        ] {
            sqlx::query(&sql).execute(sqlite).await.unwrap();
        }
        let mut report = format!(
            "[exact 规模参考] {BLOBS} blobs / {} 符号行，建库 {:?}\n",
            BLOBS * 8,
            seed.elapsed()
        );

        let store = SymbolSearchStore::new(pool.clone(), 0, Duration::from_secs(60));
        let name = |i: i64| format!("{i:064}");
        for scope_size in [400_i64, 2_000, 5_000, 20_000, 30_000] {
            let step = BLOBS / scope_size;
            let scope: Vec<String> = (0..BLOBS)
                .step_by(step as usize)
                .take(scope_size as usize)
                .map(name)
                .collect();
            let t = Instant::now();
            let set: HashSet<&str> = scope.iter().map(String::as_str).collect();
            let hash_ms = t.elapsed();
            drop(set);
            let probe = (scope_size / 2) * step;
            for ids in [
                vec![format!("Svc{probe}")],
                vec!["mid7".to_owned()],
                vec!["common3".to_owned()],
                vec!["hot".to_owned()],
                vec![
                    format!("Svc{probe}"),
                    "mid7".to_owned(),
                    "common3".to_owned(),
                ],
            ] {
                let mut best = Duration::MAX;
                let mut hits = Vec::new();
                for _ in 0..3 {
                    let t = Instant::now();
                    hits = store.search_exact(&ids, Some(&scope), 30).await.unwrap();
                    best = best.min(t.elapsed());
                }
                assert!(hits.len() <= 30);
                assert!(
                    hits.iter()
                        .all(|h| scope.binary_search(&h.blob_name).is_ok())
                );
                if ids.len() == 1 && ids[0].starts_with("Svc") {
                    assert_eq!(hits.len(), 1);
                    assert_eq!(hits[0].blob_name, name(probe));
                }
                report.push_str(&format!(
                    "  scope={scope_size:>6} ids={:<28} hits={:>2} best={best:?} (scope 建 HashSet {hash_ms:?})\n",
                    ids.join(","),
                    hits.len(),
                ));
            }
        }
        // 大 scope 路径的开销拆分（20000 的 scope）：SQLite 端只计数 / 取回全部行 / 整个 narrow_scope / 整个查询。
        let scope: Vec<String> = (0..20_000).map(name).collect();
        let narrow_sql = "SELECT DISTINCT so.kind, so.blob_name FROM symbol_occurrences so \
             JOIN blob_chunks bc ON bc.content_hash = so.content_hash AND bc.blob_name = so.blob_name \
             WHERE so.identifier IN (?)";
        for id in ["mid7", "common3", "hot"] {
            let t = Instant::now();
            let (count,): (i64,) = sqlx::query_as(&format!("SELECT COUNT(*) FROM ({narrow_sql})"))
                .bind(id)
                .fetch_one(sqlite)
                .await
                .unwrap();
            let count_only = t.elapsed();
            let t = Instant::now();
            let rows = sqlx::query(narrow_sql)
                .bind(id)
                .fetch_all(sqlite)
                .await
                .unwrap();
            let fetch_all = t.elapsed();
            assert_eq!(rows.len() as i64, count);
            let t = Instant::now();
            let narrowed = store
                .narrow_scope(&[id.to_owned()], &scope, 600)
                .await
                .unwrap();
            let narrow = t.elapsed();
            let t = Instant::now();
            store
                .search_exact(&[id.to_owned()], Some(&scope), 30)
                .await
                .unwrap();
            report.push_str(&format!(
                "  拆分 scope=20000 id={id:<8} 全库行={count:>5} 只计数={count_only:?} 取回全部={fetch_all:?} \
                 narrow_scope={narrow:?}（留 {} 个 blob） 整个查询={:?}\n",
                narrowed.len(),
                t.elapsed()
            ));
        }
        let _ = std::io::stderr().write_all(report.as_bytes());
    }
}
