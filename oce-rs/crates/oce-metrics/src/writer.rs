//! 监控四表批量写入（对应 Python `sql_metrics_sink.py` 的落库部分）。

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use oce_core::metrics::{
    ApiCallRecord, ResourceSampleRecord, RetrievalMetricRecord, TokenUsageRecord,
};
use oce_core::reports::MetricsWriter;
use oce_core::{OceError, OceResult};
use oce_db::DbPool;
use sqlx::{Postgres, QueryBuilder, Sqlite};

/// 单批行数：retrieval 表 16 列，1000 行 = 16000 个绑定参数，低于 `MAX_BIND_PARAMS`。
const BATCH_ROWS: usize = 1000;

/// 阶段名 -> retrieval_metrics 列名；不在表内的阶段忽略。
const STAGE_COLUMNS: [&str; 8] = [
    "intent",
    "rewrite",
    "dense",
    "exact",
    "fuse",
    "rerank",
    "llm_rerank",
    "select",
];

#[derive(Clone)]
pub struct SqlMetricsWriter {
    pool: DbPool,
}

impl SqlMetricsWriter {
    pub fn new(pool: DbPool) -> Self {
        Self { pool }
    }
}

/// 两种方言的 QueryBuilder 类型不同，用宏复用同一份绑定逻辑。
macro_rules! insert_rows {
    ($pool:expr, $head:expr, $records:expr, |$b:ident, $r:ident| $binds:block) => {{
        match $pool {
            DbPool::Sqlite(pool) => {
                for batch in $records.chunks(BATCH_ROWS) {
                    let mut qb = QueryBuilder::<Sqlite>::new($head);
                    qb.push_values(batch, |mut $b, $r| $binds);
                    qb.build().execute(pool).await.map_err(OceError::infra)?;
                }
            }
            DbPool::Postgres(pool) => {
                for batch in $records.chunks(BATCH_ROWS) {
                    let mut qb = QueryBuilder::<Postgres>::new($head);
                    qb.push_values(batch, |mut $b, $r| $binds);
                    qb.build().execute(pool).await.map_err(OceError::infra)?;
                }
            }
        }
        Ok(())
    }};
}

fn stage_ms(record: &RetrievalMetricRecord, column: &str) -> Option<i64> {
    record
        .stages
        .iter()
        .find(|(name, _)| name == column)
        .map(|(_, ms)| *ms)
}

#[async_trait]
impl MetricsWriter for SqlMetricsWriter {
    async fn write_api_calls(&self, records: &[ApiCallRecord]) -> OceResult<()> {
        insert_rows!(
            &self.pool,
            "INSERT INTO api_call_metrics (ts, endpoint, method, status_code, latency_ms, error_type) ",
            records,
            |b, r| {
                b.push_bind(r.ts)
                    .push_bind(r.endpoint.clone())
                    .push_bind(r.method.clone())
                    .push_bind(i64::from(r.status_code))
                    .push_bind(r.latency_ms)
                    .push_bind(r.error_type.clone());
            }
        )
    }

    async fn write_token_usage(&self, records: &[TokenUsageRecord]) -> OceResult<()> {
        insert_rows!(
            &self.pool,
            "INSERT INTO token_usage_metrics (ts, kind, model, credential_id, prompt_tokens, completion_tokens, total_tokens) ",
            records,
            |b, r| {
                b.push_bind(r.ts)
                    .push_bind(r.kind.clone())
                    .push_bind(r.model.clone())
                    .push_bind(r.credential_id.map(i64::from))
                    .push_bind(r.prompt_tokens)
                    .push_bind(r.completion_tokens)
                    .push_bind(r.total_tokens);
            }
        )
    }

    async fn write_resource_samples(&self, records: &[ResourceSampleRecord]) -> OceResult<()> {
        insert_rows!(
            &self.pool,
            "INSERT INTO resource_samples (ts, disk_data_bytes, disk_free_bytes, disk_total_bytes, mem_rss_bytes, mem_percent, cpu_percent) ",
            records,
            |b, r| {
                b.push_bind(r.ts)
                    .push_bind(r.disk_data_bytes)
                    .push_bind(r.disk_free_bytes)
                    .push_bind(r.disk_total_bytes)
                    .push_bind(r.mem_rss_bytes)
                    .push_bind(r.mem_percent)
                    .push_bind(r.cpu_percent);
            }
        )
    }

    async fn write_retrieval(&self, records: &[RetrievalMetricRecord]) -> OceResult<()> {
        insert_rows!(
            &self.pool,
            "INSERT INTO retrieval_metrics (ts, source, scope_size, hit_count, total_ms, intent, path_boosted, query_text, \
             intent_ms, rewrite_ms, dense_ms, exact_ms, fuse_ms, rerank_ms, llm_rerank_ms, select_ms) ",
            records,
            |b, r| {
                b.push_bind(r.ts)
                    .push_bind(r.source.clone())
                    .push_bind(r.scope_size.map(i64::from))
                    .push_bind(i64::from(r.hit_count))
                    .push_bind(r.total_ms)
                    .push_bind(r.intent.clone())
                    .push_bind(r.path_boosted)
                    .push_bind(r.query_text.clone());
                for column in STAGE_COLUMNS {
                    b.push_bind(stage_ms(r, column));
                }
            }
        )
    }

    async fn delete_before(&self, cutoff: DateTime<Utc>) -> OceResult<u64> {
        let mut deleted = 0;
        for table in [
            "api_call_metrics",
            "token_usage_metrics",
            "resource_samples",
            "retrieval_metrics",
        ] {
            deleted += match &self.pool {
                DbPool::Sqlite(pool) => sqlx::query(&format!("DELETE FROM {table} WHERE ts < ?"))
                    .bind(cutoff)
                    .execute(pool)
                    .await
                    .map_err(OceError::infra)?
                    .rows_affected(),
                DbPool::Postgres(pool) => {
                    sqlx::query(&format!("DELETE FROM {table} WHERE ts < $1"))
                        .bind(cutoff)
                        .execute(pool)
                        .await
                        .map_err(OceError::infra)?
                        .rows_affected()
                }
            };
        }
        Ok(deleted)
    }
}
