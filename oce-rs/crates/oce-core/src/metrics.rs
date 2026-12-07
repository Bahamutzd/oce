//! 监控指标端口（对应 Python `shared/metrics.py`）。
//!
//! 采集侧只依赖本模块；`record_*` 必须同步、非阻塞、绝不把错误抛回调用方——
//! 监控是旁路，任何情况下都不能拖慢或中断主链路。

use chrono::{DateTime, Utc};

#[derive(Debug, Clone)]
pub struct ApiCallRecord {
    pub endpoint: String,
    pub method: String,
    pub status_code: u16,
    pub latency_ms: i64,
    pub error_type: Option<String>,
    pub ts: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct TokenUsageRecord {
    pub kind: String,
    pub model: String,
    pub prompt_tokens: i64,
    pub completion_tokens: i64,
    pub total_tokens: i64,
    pub credential_id: Option<i32>,
    pub ts: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct ResourceSampleRecord {
    pub disk_data_bytes: i64,
    pub disk_free_bytes: i64,
    pub disk_total_bytes: i64,
    pub mem_rss_bytes: i64,
    pub mem_percent: f64,
    pub cpu_percent: f64,
    pub ts: DateTime<Utc>,
}

/// 一次检索的审计上报：`hit_count == 0` 即空回；`stages` 存各阶段耗时（毫秒）。
#[derive(Debug, Clone)]
pub struct RetrievalMetricRecord {
    pub source: String,
    pub hit_count: i32,
    pub scope_size: Option<i32>,
    pub total_ms: i64,
    pub intent: Option<String>,
    pub path_boosted: bool,
    pub query_text: Option<String>,
    pub stages: Vec<(String, i64)>,
    pub ts: DateTime<Utc>,
}

pub trait MetricsSink: Send + Sync {
    fn record_api_call(&self, record: ApiCallRecord);
    fn record_token_usage(&self, record: TokenUsageRecord);
    fn record_resource_sample(&self, record: ResourceSampleRecord);
    fn record_retrieval(&self, record: RetrievalMetricRecord);
}

/// 关闭监控时使用：所有记录直接丢弃。
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopMetricsSink;

impl MetricsSink for NoopMetricsSink {
    fn record_api_call(&self, _: ApiCallRecord) {}
    fn record_token_usage(&self, _: TokenUsageRecord) {}
    fn record_resource_sample(&self, _: ResourceSampleRecord) {}
    fn record_retrieval(&self, _: RetrievalMetricRecord) {}
}
