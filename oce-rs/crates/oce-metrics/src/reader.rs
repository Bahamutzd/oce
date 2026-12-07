//! 报表只读聚合（对应 Python `report_store.py` / `stats_store.py`）。
//!
//! 跨方言可移植：SQL 只做窗口过滤与基础聚合，分桶与分位数在 Rust 侧算，
//! 不依赖方言专有的日期截断 / percentile 函数。

use std::collections::{BTreeMap, HashMap};

use async_trait::async_trait;
use chrono::{DateTime, Duration, Timelike, Utc};
use oce_core::reports::*;
use oce_core::{OceError, OceResult};
use oce_db::DbPool;
use sqlx::FromRow;
use sqlx::postgres::PgRow;
use sqlx::sqlite::SqliteRow;

/// 检索管线阶段名（对应 retrieval_metrics 的 `<stage>_ms` 列）。
const STAGE_NAMES: [&str; 8] = [
    "intent",
    "rewrite",
    "dense",
    "exact",
    "fuse",
    "rerank",
    "llm_rerank",
    "select",
];

/// 工作集规模分桶标签（顺序即输出顺序）。
const SCOPE_LABELS: [&str; 5] = ["1-100", "101-1000", "1001-10000", ">10000", "unknown"];

/// storage() 关心的全部业务表。
const SPACE_TABLES: [&str; 12] = [
    "model_credentials",
    "blobs",
    "blob_staging",
    "chunks",
    "blob_chunks",
    "chains",
    "chain_members",
    "symbol_occurrences",
    "api_call_metrics",
    "token_usage_metrics",
    "resource_samples",
    "retrieval_metrics",
];

/// SQLite 无 dbstat 时按行数估算的平均行体积（字节）。
const APPROX_ROW_BYTES: i64 = 256;

// ------------------------------------------------------------------ 查询辅助

trait DbRow: for<'r> FromRow<'r, SqliteRow> + for<'r> FromRow<'r, PgRow> + Send + Unpin {}
impl<T> DbRow for T where
    T: for<'r> FromRow<'r, SqliteRow> + for<'r> FromRow<'r, PgRow> + Send + Unpin
{
}

enum Arg {
    Time(DateTime<Utc>),
    Int(i64),
}

/// SQL 统一用 `?` 占位，PG 下改写成 `$n`。
fn pg_sql(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len() + 8);
    let mut n = 0;
    for ch in sql.chars() {
        if ch == '?' {
            n += 1;
            out.push_str(&format!("${n}"));
        } else {
            out.push(ch);
        }
    }
    out
}

async fn fetch<T: DbRow>(pool: &DbPool, sql: &str, args: &[Arg]) -> OceResult<Vec<T>> {
    match pool {
        DbPool::Sqlite(p) => {
            let mut q = sqlx::query_as::<_, T>(sql);
            for arg in args {
                q = match arg {
                    Arg::Time(t) => q.bind(*t),
                    Arg::Int(i) => q.bind(*i),
                };
            }
            q.fetch_all(p).await.map_err(OceError::infra)
        }
        DbPool::Postgres(p) => {
            let sql = pg_sql(sql);
            let mut q = sqlx::query_as::<_, T>(&sql);
            for arg in args {
                q = match arg {
                    Arg::Time(t) => q.bind(*t),
                    Arg::Int(i) => q.bind(*i),
                };
            }
            q.fetch_all(p).await.map_err(OceError::infra)
        }
    }
}

async fn scalar(pool: &DbPool, sql: &str, args: &[Arg]) -> OceResult<i64> {
    let rows = fetch::<(i64,)>(pool, sql, args).await?;
    Ok(rows.first().map_or(0, |r| r.0))
}

// ------------------------------------------------------------------ 统计辅助

/// 与 Python 一致：`round(p/100*(n-1))`（银行家舍入）后取下标。
fn percentile(sorted: &[i64], p: u32) -> i64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = (f64::from(p) / 100.0 * (sorted.len() - 1) as f64).round_ties_even() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

fn round_to(value: f64, digits: i32) -> f64 {
    let factor = 10f64.powi(digits);
    (value * factor).round_ties_even() / factor
}

fn avg(values: &[i64]) -> f64 {
    if values.is_empty() {
        0.0
    } else {
        round_to(values.iter().sum::<i64>() as f64 / values.len() as f64, 2)
    }
}

fn rate(part: i64, total: i64) -> f64 {
    if total == 0 {
        0.0
    } else {
        round_to(part as f64 / total as f64, 4)
    }
}

fn bucket_ts(ts: DateTime<Utc>, bucket: &str) -> DateTime<Utc> {
    let ts = ts
        .with_minute(0)
        .and_then(|t| t.with_second(0))
        .and_then(|t| t.with_nanosecond(0))
        .unwrap_or(ts);
    if bucket == "day" {
        ts.with_hour(0).unwrap_or(ts)
    } else {
        ts
    }
}

fn check_bucket(bucket: &str) -> OceResult<()> {
    if bucket == "hour" || bucket == "day" {
        Ok(())
    } else {
        Err(OceError::infra(format!(
            "bucket 必须是 'hour' 或 'day'，收到: {bucket:?}"
        )))
    }
}

fn cutoff(window_hours: i64) -> DateTime<Utc> {
    Utc::now() - Duration::hours(window_hours)
}

fn scope_label(scope_size: Option<i64>) -> &'static str {
    match scope_size {
        None => "unknown",
        Some(n) if n <= 100 => "1-100",
        Some(n) if n <= 1000 => "101-1000",
        Some(n) if n <= 10000 => "1001-10000",
        Some(_) => ">10000",
    }
}

fn count_stats(rows: Vec<(Option<String>, i64)>) -> Vec<CountStat> {
    rows.into_iter()
        .map(|(key, count)| CountStat {
            key: key.unwrap_or_else(|| "unknown".into()),
            count,
        })
        .collect()
}

fn api_stats(rows: &[(i64, i64)]) -> ApiCallStats {
    if rows.is_empty() {
        return ApiCallStats::default();
    }
    let mut latencies: Vec<i64> = rows.iter().map(|r| r.0).collect();
    latencies.sort_unstable();
    ApiCallStats {
        count: latencies.len() as i64,
        error_count: rows.iter().filter(|r| r.1 >= 500).count() as i64,
        avg_latency_ms: avg(&latencies),
        p50_latency_ms: percentile(&latencies, 50),
        p95_latency_ms: percentile(&latencies, 95),
        max_latency_ms: latencies[latencies.len() - 1],
    }
}

// ------------------------------------------------------------------ 行类型

#[derive(sqlx::FromRow)]
struct ApiRow {
    ts: DateTime<Utc>,
    endpoint: String,
    method: String,
    status_code: i64,
    latency_ms: i64,
    error_type: Option<String>,
}

#[derive(sqlx::FromRow)]
struct RetrievalRow {
    ts: DateTime<Utc>,
    scope_size: Option<i64>,
    hit_count: i64,
    total_ms: i64,
    intent: Option<String>,
    path_boosted: bool,
    intent_ms: Option<i64>,
    rewrite_ms: Option<i64>,
    dense_ms: Option<i64>,
    exact_ms: Option<i64>,
    fuse_ms: Option<i64>,
    rerank_ms: Option<i64>,
    llm_rerank_ms: Option<i64>,
    select_ms: Option<i64>,
}

impl RetrievalRow {
    fn stages(&self) -> [Option<i64>; 8] {
        [
            self.intent_ms,
            self.rewrite_ms,
            self.dense_ms,
            self.exact_ms,
            self.fuse_ms,
            self.rerank_ms,
            self.llm_rerank_ms,
            self.select_ms,
        ]
    }
}

#[derive(sqlx::FromRow)]
struct QueryRow {
    ts: DateTime<Utc>,
    source: String,
    query_text: Option<String>,
    total_ms: i64,
    hit_count: i64,
    scope_size: Option<i64>,
    intent: Option<String>,
    path_boosted: bool,
}

impl From<QueryRow> for RetrievalQueryDetail {
    fn from(r: QueryRow) -> Self {
        Self {
            ts: r.ts,
            source: r.source,
            query_text: r.query_text,
            total_ms: r.total_ms,
            hit_count: r.hit_count,
            scope_size: r.scope_size,
            intent: r.intent,
            path_boosted: r.path_boosted,
        }
    }
}

#[derive(sqlx::FromRow)]
struct TokenRow {
    ts: DateTime<Utc>,
    kind: String,
    model: String,
    credential_id: Option<i64>,
    prompt_tokens: i64,
    completion_tokens: i64,
    total_tokens: i64,
}

#[derive(sqlx::FromRow)]
struct ResourceRow {
    ts: DateTime<Utc>,
    cpu_percent: f64,
    mem_percent: f64,
    mem_rss_bytes: i64,
    disk_data_bytes: i64,
    disk_free_bytes: i64,
    disk_total_bytes: i64,
}

const RESOURCE_COLUMNS: &str = "ts, cpu_percent, mem_percent, mem_rss_bytes, disk_data_bytes, disk_free_bytes, disk_total_bytes";

// ------------------------------------------------------------------ Reader

#[derive(Clone)]
pub struct SqlReportsReader {
    pool: DbPool,
}

impl SqlReportsReader {
    pub fn new(pool: DbPool) -> Self {
        Self { pool }
    }

    fn false_literal(&self) -> &'static str {
        match self.pool {
            DbPool::Sqlite(_) => "0",
            DbPool::Postgres(_) => "FALSE",
        }
    }

    async fn latest_resource(&self) -> OceResult<Option<ResourceRow>> {
        let sql =
            format!("SELECT {RESOURCE_COLUMNS} FROM resource_samples ORDER BY ts DESC LIMIT 1");
        Ok(fetch::<ResourceRow>(&self.pool, &sql, &[])
            .await?
            .into_iter()
            .next())
    }

    async fn query_details(
        &self,
        sql: &str,
        window_hours: i64,
        limit: i64,
    ) -> OceResult<Vec<RetrievalQueryDetail>> {
        let rows = fetch::<QueryRow>(
            &self.pool,
            sql,
            &[Arg::Time(cutoff(window_hours)), Arg::Int(limit.max(0))],
        )
        .await?;
        Ok(rows.into_iter().map(Into::into).collect())
    }
}

const QUERY_COLUMNS: &str =
    "ts, source, query_text, total_ms, hit_count, scope_size, intent, path_boosted";

#[async_trait]
impl ReportsReader for SqlReportsReader {
    async fn stats(&self, window_hours: i64) -> OceResult<MonitoringStats> {
        let since = Arg::Time(cutoff(window_hours));
        let api_rows = fetch::<(i64, i64)>(
            &self.pool,
            "SELECT latency_ms, status_code FROM api_call_metrics WHERE ts >= ?",
            &[since],
        )
        .await?;

        let token_rows = fetch::<(String, i64, i64, i64, i64)>(
            &self.pool,
            "SELECT kind, COUNT(*), CAST(COALESCE(SUM(prompt_tokens), 0) AS BIGINT), \
             CAST(COALESCE(SUM(completion_tokens), 0) AS BIGINT), CAST(COALESCE(SUM(total_tokens), 0) AS BIGINT) \
             FROM token_usage_metrics WHERE ts >= ? GROUP BY kind",
            &[Arg::Time(cutoff(window_hours))],
        )
        .await?;
        let tokens: Vec<TokenKindStats> = token_rows
            .into_iter()
            .map(
                |(kind, calls, prompt_tokens, completion_tokens, total_tokens)| TokenKindStats {
                    kind,
                    calls,
                    prompt_tokens,
                    completion_tokens,
                    total_tokens,
                },
            )
            .collect();

        let r = fetch::<(i64, i64)>(
            &self.pool,
            "SELECT COUNT(*), CAST(COALESCE(SUM(CASE WHEN hit_count = 0 THEN 1 ELSE 0 END), 0) AS BIGINT) \
             FROM retrieval_metrics WHERE ts >= ?",
            &[Arg::Time(cutoff(window_hours))],
        )
        .await?;
        let (count, empty_count) = r.first().copied().unwrap_or((0, 0));

        let resource = self.latest_resource().await?.map(|r| ResourceSnapshot {
            ts: Some(r.ts),
            mem_rss_bytes: r.mem_rss_bytes,
            mem_percent: r.mem_percent,
            cpu_percent: r.cpu_percent,
            disk_free_bytes: r.disk_free_bytes,
            disk_total_bytes: r.disk_total_bytes,
            disk_data_bytes: r.disk_data_bytes,
        });

        Ok(MonitoringStats {
            window_hours,
            api_calls: api_stats(&api_rows),
            tokens_total: tokens.iter().map(|t| t.total_tokens).sum(),
            tokens,
            retrieval: RetrievalStats {
                count,
                empty_count,
                empty_rate: rate(empty_count, count),
            },
            resource,
        })
    }

    async fn api_calls(&self, window_hours: i64, bucket: &str) -> OceResult<ApiCallsReport> {
        check_bucket(bucket)?;
        let rows = fetch::<ApiRow>(
            &self.pool,
            "SELECT ts, endpoint, method, status_code, latency_ms, error_type FROM api_call_metrics WHERE ts >= ?",
            &[Arg::Time(cutoff(window_hours))],
        )
        .await?;

        let mut by_bucket: BTreeMap<DateTime<Utc>, Vec<(i64, i64)>> = BTreeMap::new();
        let mut by_endpoint: HashMap<(String, String), Vec<(i64, i64)>> = HashMap::new();
        let mut by_error: HashMap<(i64, Option<String>), (i64, DateTime<Utc>)> = HashMap::new();
        for row in rows {
            let sample = (row.latency_ms, row.status_code);
            by_bucket
                .entry(bucket_ts(row.ts, bucket))
                .or_default()
                .push(sample);
            by_endpoint
                .entry((row.endpoint, row.method))
                .or_default()
                .push(sample);
            if row.status_code >= 400 {
                let entry = by_error
                    .entry((row.status_code, row.error_type))
                    .or_insert((0, row.ts));
                entry.0 += 1;
                entry.1 = entry.1.max(row.ts);
            }
        }

        let buckets = by_bucket
            .into_iter()
            .map(|(ts, samples)| {
                let s = api_stats(&samples);
                ApiCallBucket {
                    ts,
                    count: s.count,
                    error_count: s.error_count,
                    avg_latency_ms: s.avg_latency_ms,
                    p50_latency_ms: s.p50_latency_ms,
                    p95_latency_ms: s.p95_latency_ms,
                    max_latency_ms: s.max_latency_ms,
                }
            })
            .collect();

        let mut endpoints: Vec<EndpointStat> = by_endpoint
            .into_iter()
            .map(|((endpoint, method), samples)| {
                let s = api_stats(&samples);
                EndpointStat {
                    endpoint,
                    method,
                    count: s.count,
                    error_count: s.error_count,
                    error_rate: rate(s.error_count, s.count),
                    avg_latency_ms: s.avg_latency_ms,
                    p95_latency_ms: s.p95_latency_ms,
                }
            })
            .collect();
        endpoints.sort_by(|a, b| {
            b.count
                .cmp(&a.count)
                .then_with(|| a.endpoint.cmp(&b.endpoint))
        });
        endpoints.truncate(50);

        let mut errors: Vec<ErrorStat> = by_error
            .into_iter()
            .map(|((status_code, error_type), (count, last))| ErrorStat {
                status_code,
                error_type,
                count,
                last_ts: Some(last),
            })
            .collect();
        errors.sort_by(|a, b| {
            b.count
                .cmp(&a.count)
                .then_with(|| a.status_code.cmp(&b.status_code))
        });
        errors.truncate(50);

        Ok(ApiCallsReport {
            window_hours,
            bucket: bucket.into(),
            buckets,
            endpoints,
            errors,
        })
    }

    async fn retrieval(&self, window_hours: i64, bucket: &str) -> OceResult<RetrievalReport> {
        check_bucket(bucket)?;
        let sql = "SELECT ts, scope_size, hit_count, total_ms, intent, path_boosted, intent_ms, rewrite_ms, dense_ms, \
                   exact_ms, fuse_ms, rerank_ms, llm_rerank_ms, select_ms FROM retrieval_metrics WHERE ts >= ?";
        let rows =
            fetch::<RetrievalRow>(&self.pool, sql, &[Arg::Time(cutoff(window_hours))]).await?;

        // (hit_count, total_ms)
        let mut by_bucket: BTreeMap<DateTime<Utc>, Vec<(i64, i64)>> = BTreeMap::new();
        let mut stage_samples: [Vec<i64>; 8] = Default::default();
        let mut by_intent: HashMap<Option<String>, Vec<(i64, i64, bool)>> = HashMap::new();
        let mut by_scope: HashMap<&'static str, Vec<(i64, i64)>> = HashMap::new();
        for row in &rows {
            let sample = (row.hit_count, row.total_ms);
            by_bucket
                .entry(bucket_ts(row.ts, bucket))
                .or_default()
                .push(sample);
            by_intent.entry(row.intent.clone()).or_default().push((
                row.hit_count,
                row.total_ms,
                row.path_boosted,
            ));
            by_scope
                .entry(scope_label(row.scope_size))
                .or_default()
                .push(sample);
            for (i, value) in row.stages().into_iter().enumerate() {
                if let Some(v) = value {
                    stage_samples[i].push(v);
                }
            }
        }

        let sorted_totals = |samples: &[(i64, i64)]| {
            let mut totals: Vec<i64> = samples.iter().map(|s| s.1).collect();
            totals.sort_unstable();
            totals
        };

        let buckets = by_bucket
            .into_iter()
            .map(|(ts, samples)| {
                let count = samples.len() as i64;
                let empty_count = samples.iter().filter(|s| s.0 == 0).count() as i64;
                let totals = sorted_totals(&samples);
                let hits: Vec<i64> = samples.iter().map(|s| s.0).collect();
                RetrievalBucket {
                    ts,
                    count,
                    empty_count,
                    empty_rate: rate(empty_count, count),
                    avg_hit_count: avg(&hits),
                    avg_total_ms: avg(&totals),
                    p95_total_ms: percentile(&totals, 95),
                }
            })
            .collect();

        let stages = STAGE_NAMES
            .iter()
            .zip(stage_samples)
            .filter(|(_, samples)| !samples.is_empty())
            .map(|(stage, mut samples)| {
                samples.sort_unstable();
                StageStat {
                    stage: (*stage).into(),
                    count: samples.len() as i64,
                    avg_ms: avg(&samples),
                    p95_ms: percentile(&samples, 95),
                    max_ms: samples[samples.len() - 1],
                }
            })
            .collect();

        let mut intents: Vec<IntentStat> = by_intent
            .into_iter()
            .map(|(intent, samples)| {
                let count = samples.len() as i64;
                let empty_count = samples.iter().filter(|s| s.0 == 0).count() as i64;
                let totals: Vec<i64> = samples.iter().map(|s| s.1).collect();
                IntentStat {
                    intent,
                    count,
                    empty_count,
                    empty_rate: rate(empty_count, count),
                    avg_total_ms: avg(&totals),
                    path_boosted_count: samples.iter().filter(|s| s.2).count() as i64,
                }
            })
            .collect();
        intents.sort_by(|a, b| b.count.cmp(&a.count).then_with(|| a.intent.cmp(&b.intent)));

        let scopes = SCOPE_LABELS
            .iter()
            .filter_map(|label| {
                let samples = by_scope.get(label)?;
                let count = samples.len() as i64;
                let empty = samples.iter().filter(|s| s.0 == 0).count() as i64;
                Some(ScopeBucketStat {
                    label: (*label).into(),
                    count,
                    empty_rate: rate(empty, count),
                    p95_total_ms: percentile(&sorted_totals(samples), 95),
                })
            })
            .collect();

        Ok(RetrievalReport {
            window_hours,
            bucket: bucket.into(),
            buckets,
            stages,
            intents,
            scopes,
        })
    }

    async fn slow_queries(
        &self,
        window_hours: i64,
        limit: i64,
    ) -> OceResult<Vec<RetrievalQueryDetail>> {
        let sql = format!(
            "SELECT {QUERY_COLUMNS} FROM retrieval_metrics WHERE ts >= ? ORDER BY total_ms DESC LIMIT ?"
        );
        self.query_details(&sql, window_hours, limit).await
    }

    async fn empty_queries(
        &self,
        window_hours: i64,
        limit: i64,
    ) -> OceResult<Vec<RetrievalQueryDetail>> {
        let sql = format!(
            "SELECT {QUERY_COLUMNS} FROM retrieval_metrics WHERE ts >= ? AND hit_count = 0 ORDER BY ts DESC LIMIT ?"
        );
        self.query_details(&sql, window_hours, limit).await
    }

    async fn tokens(&self, window_hours: i64, bucket: &str) -> OceResult<TokensReport> {
        check_bucket(bucket)?;
        let rows = fetch::<TokenRow>(
            &self.pool,
            "SELECT ts, kind, model, credential_id, prompt_tokens, completion_tokens, total_tokens \
             FROM token_usage_metrics WHERE ts >= ?",
            &[Arg::Time(cutoff(window_hours))],
        )
        .await?;

        // 值：(calls, prompt, completion, total)
        type Sums = (i64, i64, i64, i64);
        fn add(sums: &mut Sums, r: &TokenRow) {
            sums.0 += 1;
            sums.1 += r.prompt_tokens;
            sums.2 += r.completion_tokens;
            sums.3 += r.total_tokens;
        }
        let mut by_bucket: BTreeMap<(DateTime<Utc>, String), Sums> = BTreeMap::new();
        let mut by_model: HashMap<(String, String), Sums> = HashMap::new();
        let mut by_credential: HashMap<Option<i64>, (i64, i64)> = HashMap::new();
        for r in &rows {
            add(
                by_bucket
                    .entry((bucket_ts(r.ts, bucket), r.kind.clone()))
                    .or_default(),
                r,
            );
            add(
                by_model
                    .entry((r.model.clone(), r.kind.clone()))
                    .or_default(),
                r,
            );
            let c = by_credential.entry(r.credential_id).or_default();
            c.0 += 1;
            c.1 += r.total_tokens;
        }

        let buckets: Vec<TokenBucket> = by_bucket
            .into_iter()
            .map(|((ts, kind), s)| TokenBucket {
                ts,
                kind,
                calls: s.0,
                prompt_tokens: s.1,
                completion_tokens: s.2,
                total_tokens: s.3,
            })
            .collect();

        let mut models: Vec<ModelTokenStat> = by_model
            .into_iter()
            .map(|((model, kind), s)| ModelTokenStat {
                model,
                kind,
                calls: s.0,
                prompt_tokens: s.1,
                completion_tokens: s.2,
                total_tokens: s.3,
                avg_tokens_per_call: round_to(s.3 as f64 / s.0 as f64, 2),
            })
            .collect();
        models.sort_by(|a, b| {
            b.total_tokens
                .cmp(&a.total_tokens)
                .then_with(|| a.model.cmp(&b.model))
        });

        let mut credentials: Vec<CredentialTokenStat> = by_credential
            .into_iter()
            .map(
                |(credential_id, (calls, total_tokens))| CredentialTokenStat {
                    credential_id,
                    calls,
                    total_tokens,
                },
            )
            .collect();
        credentials.sort_by(|a, b| {
            b.total_tokens
                .cmp(&a.total_tokens)
                .then_with(|| a.credential_id.cmp(&b.credential_id))
        });

        Ok(TokensReport {
            window_hours,
            bucket: bucket.into(),
            tokens_total: buckets.iter().map(|b| b.total_tokens).sum(),
            buckets,
            models,
            credentials,
        })
    }

    async fn index_inventory(&self) -> OceResult<IndexInventoryReport> {
        let pool = &self.pool;
        let now = Utc::now();
        let f = self.false_literal();

        let (blob_total, blob_bytes) = fetch::<(i64, i64)>(
            pool,
            "SELECT COUNT(*), CAST(COALESCE(SUM(content_size), 0) AS BIGINT) FROM blobs",
            &[],
        )
        .await?
        .first()
        .copied()
        .unwrap_or((0, 0));
        let blob_by_status = fetch::<(Option<String>, i64)>(
            pool,
            "SELECT status, COUNT(*) FROM blobs GROUP BY status",
            &[],
        )
        .await?;
        let blob_by_language = fetch::<(Option<String>, i64)>(
            pool,
            "SELECT language, COUNT(*) FROM blobs GROUP BY language",
            &[],
        )
        .await?;
        let blob_retrying = scalar(
            pool,
            "SELECT COUNT(*) FROM blobs WHERE retry_count > 0",
            &[],
        )
        .await?;
        let (chunk_total, chunk_bytes) = fetch::<(i64, i64)>(
            pool,
            "SELECT COUNT(*), CAST(COALESCE(SUM(content_size), 0) AS BIGINT) FROM chunks",
            &[],
        )
        .await?
        .first()
        .copied()
        .unwrap_or((0, 0));
        let chunk_pending = scalar(
            pool,
            &format!("SELECT COUNT(*) FROM chunks WHERE embedded = {f}"),
            &[],
        )
        .await?;
        let chunk_by_type = fetch::<(Option<String>, i64)>(
            pool,
            "SELECT chunk_type, COUNT(*) FROM chunks GROUP BY chunk_type",
            &[],
        )
        .await?;
        let links = scalar(pool, "SELECT COUNT(*) FROM blob_chunks", &[]).await?;
        let symbol_total = scalar(pool, "SELECT COUNT(*) FROM symbol_occurrences", &[]).await?;
        let symbol_by_kind = fetch::<(Option<String>, i64)>(
            pool,
            "SELECT kind, COUNT(*) FROM symbol_occurrences GROUP BY kind",
            &[],
        )
        .await?;
        let chain_total = scalar(pool, "SELECT COUNT(*) FROM chains", &[]).await?;
        let stale_sql = "SELECT COUNT(*) FROM chains WHERE updated_at < ?";
        let chain_stale_7d = scalar(pool, stale_sql, &[Arg::Time(now - Duration::days(7))]).await?;
        let chain_stale_30d =
            scalar(pool, stale_sql, &[Arg::Time(now - Duration::days(30))]).await?;
        let staging_rows = scalar(pool, "SELECT COUNT(*) FROM blob_staging", &[]).await?;

        let mut languages = count_stats(blob_by_language);
        languages.sort_by(|a, b| b.count.cmp(&a.count).then_with(|| a.key.cmp(&b.key)));
        languages.truncate(30);

        Ok(IndexInventoryReport {
            blob_total,
            blob_by_status: count_stats(blob_by_status),
            blob_by_language: languages,
            blob_retrying,
            blob_content_bytes: blob_bytes,
            chunk_total,
            chunk_pending_embed: chunk_pending,
            chunk_by_type: count_stats(chunk_by_type),
            chunk_content_bytes: chunk_bytes,
            blob_chunk_links: links,
            symbol_total,
            symbol_by_kind: count_stats(symbol_by_kind),
            chain_total,
            chain_stale_7d,
            chain_stale_30d,
            staging_rows,
        })
    }

    async fn resources(&self, window_hours: i64, bucket: &str) -> OceResult<ResourcesReport> {
        check_bucket(bucket)?;
        let sql = format!(
            "SELECT {RESOURCE_COLUMNS} FROM resource_samples WHERE ts >= ? ORDER BY ts ASC"
        );
        let rows =
            fetch::<ResourceRow>(&self.pool, &sql, &[Arg::Time(cutoff(window_hours))]).await?;
        let latest = self.latest_resource().await?;

        // rows 按 ts 升序，桶内最后一行即该桶最新磁盘快照。
        let mut by_bucket: BTreeMap<DateTime<Utc>, Vec<&ResourceRow>> = BTreeMap::new();
        for row in &rows {
            by_bucket
                .entry(bucket_ts(row.ts, bucket))
                .or_default()
                .push(row);
        }
        let buckets = by_bucket
            .into_iter()
            .map(|(ts, samples)| {
                let n = samples.len() as f64;
                let last = samples[samples.len() - 1];
                ResourceBucket {
                    ts,
                    avg_cpu_percent: round_to(
                        samples.iter().map(|r| r.cpu_percent).sum::<f64>() / n,
                        2,
                    ),
                    max_cpu_percent: samples.iter().map(|r| r.cpu_percent).fold(0.0, f64::max),
                    avg_mem_percent: round_to(
                        samples.iter().map(|r| r.mem_percent).sum::<f64>() / n,
                        2,
                    ),
                    max_mem_rss_bytes: samples.iter().map(|r| r.mem_rss_bytes).max().unwrap_or(0),
                    disk_data_bytes: last.disk_data_bytes,
                    disk_free_bytes: last.disk_free_bytes,
                }
            })
            .collect();

        // 窗口跨度不足 1 小时时增长速率没有意义，按 0 处理。
        let mut growth_per_day = 0.0;
        if let (Some(first), Some(last)) = (rows.first(), rows.last()) {
            let elapsed = (last.ts - first.ts).num_milliseconds() as f64 / 1000.0;
            if rows.len() >= 2 && elapsed >= 3600.0 {
                growth_per_day = round_to(
                    (last.disk_data_bytes - first.disk_data_bytes) as f64 / (elapsed / 86400.0),
                    2,
                );
            }
        }
        let days_until_full = match &latest {
            Some(l) if growth_per_day > 0.0 => {
                Some(round_to(l.disk_free_bytes as f64 / growth_per_day, 1))
            }
            _ => None,
        };

        Ok(ResourcesReport {
            window_hours,
            bucket: bucket.into(),
            buckets,
            disk_total_bytes: latest.map_or(0, |l| l.disk_total_bytes),
            disk_growth_bytes_per_day: growth_per_day,
            disk_days_until_full: days_until_full,
        })
    }

    async fn storage(&self) -> OceResult<StorageReport> {
        let mut tables = Vec::with_capacity(SPACE_TABLES.len());
        for table in SPACE_TABLES {
            let rows = scalar(&self.pool, &format!("SELECT COUNT(*) FROM {table}"), &[]).await?;
            let (bytes, approximate) = match &self.pool {
                DbPool::Postgres(_) => {
                    let sql = format!("SELECT CAST(pg_total_relation_size('{table}') AS BIGINT)");
                    (scalar(&self.pool, &sql, &[]).await?, false)
                }
                DbPool::Sqlite(_) => {
                    // dbstat 虚表可能未编译进 SQLite：失败则按行数估算。
                    let sql = format!(
                        "SELECT CAST(COALESCE(SUM(pgsize), 0) AS INTEGER) FROM dbstat WHERE name = '{table}'"
                    );
                    match scalar(&self.pool, &sql, &[]).await {
                        Ok(bytes) => (bytes, false),
                        Err(_) => (rows * APPROX_ROW_BYTES, true),
                    }
                }
            };
            tables.push(TableSpaceStat {
                table: table.into(),
                bytes,
                rows,
                approximate,
            });
        }
        Ok(StorageReport {
            dialect: self.pool.dialect().into(),
            total_table_bytes: tables.iter().map(|t| t.bytes).sum(),
            tables,
            ..Default::default()
        })
    }
}
