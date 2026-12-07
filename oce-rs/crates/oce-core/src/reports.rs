//! 监控读模型（对应 Python `shared/{metrics_read,reports_read}.py`）。
//!
//! 字段名与 `/admin/stats`、`/admin/reports/*` 的 JSON 响应一致，server 直接序列化返回。
//! 时间统一 UTC，序列化为以 `Z` 结尾的 RFC3339。

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::Serialize;

use crate::errors::OceResult;

// ---------------------------------------------------------------- /admin/stats

#[derive(Debug, Clone, Default, Serialize)]
pub struct ApiCallStats {
    pub count: i64,
    pub error_count: i64,
    pub avg_latency_ms: f64,
    pub p50_latency_ms: i64,
    pub p95_latency_ms: i64,
    pub max_latency_ms: i64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct TokenKindStats {
    pub kind: String,
    pub calls: i64,
    pub prompt_tokens: i64,
    pub completion_tokens: i64,
    pub total_tokens: i64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct RetrievalStats {
    pub count: i64,
    pub empty_count: i64,
    pub empty_rate: f64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct ResourceSnapshot {
    pub ts: Option<DateTime<Utc>>,
    pub mem_rss_bytes: i64,
    pub mem_percent: f64,
    pub cpu_percent: f64,
    pub disk_free_bytes: i64,
    pub disk_total_bytes: i64,
    pub disk_data_bytes: i64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct MonitoringStats {
    pub window_hours: i64,
    pub api_calls: ApiCallStats,
    pub tokens: Vec<TokenKindStats>,
    pub tokens_total: i64,
    pub retrieval: RetrievalStats,
    pub resource: Option<ResourceSnapshot>,
}

// ---------------------------------------------------------------- API 调用报表

#[derive(Debug, Clone, Default, Serialize)]
pub struct ApiCallBucket {
    pub ts: DateTime<Utc>,
    pub count: i64,
    pub error_count: i64,
    pub avg_latency_ms: f64,
    pub p50_latency_ms: i64,
    pub p95_latency_ms: i64,
    pub max_latency_ms: i64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct EndpointStat {
    pub endpoint: String,
    pub method: String,
    pub count: i64,
    pub error_count: i64,
    pub error_rate: f64,
    pub avg_latency_ms: f64,
    pub p95_latency_ms: i64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct ErrorStat {
    pub status_code: i64,
    pub error_type: Option<String>,
    pub count: i64,
    pub last_ts: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct ApiCallsReport {
    pub window_hours: i64,
    pub bucket: String,
    pub buckets: Vec<ApiCallBucket>,
    pub endpoints: Vec<EndpointStat>,
    pub errors: Vec<ErrorStat>,
}

// ---------------------------------------------------------------- 检索质量报表

#[derive(Debug, Clone, Default, Serialize)]
pub struct RetrievalBucket {
    pub ts: DateTime<Utc>,
    pub count: i64,
    pub empty_count: i64,
    pub empty_rate: f64,
    pub avg_hit_count: f64,
    pub avg_total_ms: f64,
    pub p95_total_ms: i64,
}

/// 单阶段耗时统计；stage 取 retrieval_metrics 的 *_ms 列名前缀（intent/rewrite/dense/…）。
#[derive(Debug, Clone, Default, Serialize)]
pub struct StageStat {
    pub stage: String,
    pub count: i64,
    pub avg_ms: f64,
    pub p95_ms: i64,
    pub max_ms: i64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct IntentStat {
    pub intent: Option<String>,
    pub count: i64,
    pub empty_count: i64,
    pub empty_rate: f64,
    pub avg_total_ms: f64,
    pub path_boosted_count: i64,
}

/// 按工作集规模分桶：label 如 "1-100"、"101-1000"、">10000"。
#[derive(Debug, Clone, Default, Serialize)]
pub struct ScopeBucketStat {
    pub label: String,
    pub count: i64,
    pub empty_rate: f64,
    pub p95_total_ms: i64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct RetrievalReport {
    pub window_hours: i64,
    pub bucket: String,
    pub buckets: Vec<RetrievalBucket>,
    pub stages: Vec<StageStat>,
    pub intents: Vec<IntentStat>,
    pub scopes: Vec<ScopeBucketStat>,
}

/// 慢查询 / 空回查询明细行；query_text 可能因配置关闭而为 None。
#[derive(Debug, Clone, Default, Serialize)]
pub struct RetrievalQueryDetail {
    pub ts: DateTime<Utc>,
    pub source: String,
    pub query_text: Option<String>,
    pub total_ms: i64,
    pub hit_count: i64,
    pub scope_size: Option<i64>,
    pub intent: Option<String>,
    pub path_boosted: bool,
}

// ---------------------------------------------------------------- Token 用量报表

#[derive(Debug, Clone, Default, Serialize)]
pub struct TokenBucket {
    pub ts: DateTime<Utc>,
    pub kind: String,
    pub calls: i64,
    pub prompt_tokens: i64,
    pub completion_tokens: i64,
    pub total_tokens: i64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct ModelTokenStat {
    pub model: String,
    pub kind: String,
    pub calls: i64,
    pub prompt_tokens: i64,
    pub completion_tokens: i64,
    pub total_tokens: i64,
    pub avg_tokens_per_call: f64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct CredentialTokenStat {
    pub credential_id: Option<i64>,
    pub calls: i64,
    pub total_tokens: i64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct TokensReport {
    pub window_hours: i64,
    pub bucket: String,
    pub buckets: Vec<TokenBucket>,
    pub models: Vec<ModelTokenStat>,
    pub credentials: Vec<CredentialTokenStat>,
    pub tokens_total: i64,
}

// ---------------------------------------------------------------- 索引资产报表

#[derive(Debug, Clone, Default, Serialize)]
pub struct CountStat {
    pub key: String,
    pub count: i64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct IndexInventoryReport {
    pub blob_total: i64,
    pub blob_by_status: Vec<CountStat>,
    pub blob_by_language: Vec<CountStat>,
    pub blob_retrying: i64,
    pub blob_content_bytes: i64,
    pub chunk_total: i64,
    pub chunk_pending_embed: i64,
    pub chunk_by_type: Vec<CountStat>,
    pub chunk_content_bytes: i64,
    pub blob_chunk_links: i64,
    pub symbol_total: i64,
    pub symbol_by_kind: Vec<CountStat>,
    pub chain_total: i64,
    pub chain_stale_7d: i64,
    pub chain_stale_30d: i64,
    pub staging_rows: i64,
}

// ---------------------------------------------------------------- 资源容量报表

#[derive(Debug, Clone, Default, Serialize)]
pub struct ResourceBucket {
    pub ts: DateTime<Utc>,
    pub avg_cpu_percent: f64,
    pub max_cpu_percent: f64,
    pub avg_mem_percent: f64,
    pub max_mem_rss_bytes: i64,
    pub disk_data_bytes: i64,
    pub disk_free_bytes: i64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct ResourcesReport {
    pub window_hours: i64,
    pub bucket: String,
    pub buckets: Vec<ResourceBucket>,
    pub disk_total_bytes: i64,
    pub disk_growth_bytes_per_day: f64,
    pub disk_days_until_full: Option<f64>,
}

// ---------------------------------------------------------------- 数据空间占用报表

/// approximate=true 表示按行数估算（拿不到真实表体积时）。
#[derive(Debug, Clone, Default, Serialize)]
pub struct TableSpaceStat {
    pub table: String,
    pub bytes: i64,
    pub rows: i64,
    pub approximate: bool,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct DataFileStat {
    pub name: String,
    pub bytes: i64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct VectorCollectionStat {
    pub name: String,
    pub rows: i64,
    pub est_bytes: i64,
}

/// mode: "embedded"（本地文件）| "remote"（Milvus）| "unavailable"。
#[derive(Debug, Clone, Default, Serialize)]
pub struct VectorStoreStat {
    pub mode: String,
    pub collections: Vec<VectorCollectionStat>,
    pub file_bytes: i64,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct StorageReport {
    pub dialect: String,
    pub total_table_bytes: i64,
    pub tables: Vec<TableSpaceStat>,
    pub data_dir: Option<String>,
    pub data_files: Vec<DataFileStat>,
    pub data_dir_total_bytes: i64,
    pub vector: Option<VectorStoreStat>,
}

// ---------------------------------------------------------------- reader 端口

/// `bucket` 取 "hour" | "day"（API 层已校验）；`window_hours` 已 clamp 到 1..=720。
#[async_trait]
pub trait ReportsReader: Send + Sync {
    async fn stats(&self, window_hours: i64) -> OceResult<MonitoringStats>;
    async fn api_calls(&self, window_hours: i64, bucket: &str) -> OceResult<ApiCallsReport>;
    async fn retrieval(&self, window_hours: i64, bucket: &str) -> OceResult<RetrievalReport>;
    async fn slow_queries(
        &self,
        window_hours: i64,
        limit: i64,
    ) -> OceResult<Vec<RetrievalQueryDetail>>;
    async fn empty_queries(
        &self,
        window_hours: i64,
        limit: i64,
    ) -> OceResult<Vec<RetrievalQueryDetail>>;
    async fn tokens(&self, window_hours: i64, bucket: &str) -> OceResult<TokensReport>;
    async fn index_inventory(&self) -> OceResult<IndexInventoryReport>;
    async fn resources(&self, window_hours: i64, bucket: &str) -> OceResult<ResourcesReport>;
    /// 表空间；数据目录与向量库统计由应用层补齐 `data_dir`/`data_files`/`vector`。
    async fn storage(&self) -> OceResult<StorageReport>;
}

/// 监控落库端口：sink 后台批量写入时调用。
#[async_trait]
pub trait MetricsWriter: Send + Sync {
    async fn write_api_calls(&self, records: &[crate::metrics::ApiCallRecord]) -> OceResult<()>;
    async fn write_token_usage(
        &self,
        records: &[crate::metrics::TokenUsageRecord],
    ) -> OceResult<()>;
    async fn write_resource_samples(
        &self,
        records: &[crate::metrics::ResourceSampleRecord],
    ) -> OceResult<()>;
    async fn write_retrieval(
        &self,
        records: &[crate::metrics::RetrievalMetricRecord],
    ) -> OceResult<()>;
    /// 删除 `cutoff` 之前的监控数据，返回删除行数。
    async fn delete_before(&self, cutoff: DateTime<Utc>) -> OceResult<u64>;
}
