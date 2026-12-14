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

/// `est_bytes` 是历史口径：精排副本（f16/f32）+ 常驻字符串长度，不含 int8 粗排副本与各种结构开销。
/// 真实常驻内存看 `memory`（只有嵌入式后端给出，Milvus 为 null）。
#[derive(Debug, Clone, Default, Serialize)]
pub struct VectorCollectionStat {
    pub name: String,
    pub rows: i64,
    pub est_bytes: i64,
    pub memory: Option<VectorMemoryStat>,
}

/// 嵌入式向量表常驻内存的分项估算（字节）。按各容器的已分配容量计；小块字符串按 glibc 64 位块模型
/// （8 字节块头、16 字节对齐、最小 32 字节）折算，哈希表按 hashbrown 的桶数折算；不含分配器碎片。
#[derive(Debug, Clone, Default, Serialize)]
pub struct VectorMemoryStat {
    /// 是否维护 int8 粗排副本。
    pub quant: bool,
    /// 精排副本每个元素的字节数（f16 = 2，f32 = 4）。
    pub vector_elem_bytes: i64,
    /// 精排副本有效字节（行数 × 维度 × 元素字节）。
    pub vector_bytes: i64,
    /// 精排副本已分配容量（按每段 8192 行整段预留，含末段未用部分）。
    pub vector_alloc_bytes: i64,
    /// int8 粗排副本有效字节（行数 × 维度）+ 每行缩放系数；未启用为 0。
    pub quant_bytes: i64,
    /// int8 粗排副本与缩放系数的已分配容量。
    pub quant_alloc_bytes: i64,
    /// 每行定长结构（元数据结构体、id 句柄、行 → blob 映射）的 Vec 容量。
    pub row_struct_bytes: i64,
    /// 堆上字符串：行 id 与 blob 名（含 Arc 计数头）、元数据字符串（路径、content_hash、常驻正文）。
    pub string_bytes: i64,
    /// 行 id → 行号、blob 名 → blob id 两张哈希表。
    pub hash_bytes: i64,
    /// blob → 行号倒排（外层与各 blob 的行号 Vec 容量）。
    pub blob_rows_bytes: i64,
    /// blob 名单解析缓存。
    pub resolve_cache_bytes: i64,
    /// 以上各项（用已分配容量）之和。
    pub total_bytes: i64,
    /// 已分配的 blob id 数（id 不回收，含删除后留下的空槽）与仍有行的 blob 数。
    pub interned_blobs: i64,
    pub live_blobs: i64,
    /// 精排副本的段数。
    pub segments: i64,
}

/// mode: "embedded"（本地文件）| "remote"（Milvus）| "unavailable"。
#[derive(Debug, Clone, Default, Serialize)]
pub struct VectorStoreStat {
    pub mode: String,
    pub collections: Vec<VectorCollectionStat>,
    pub file_bytes: i64,
    pub error: Option<String>,
    /// 增量建索引复用向量的累计计数（进程内，重启清零）；后端不记时省略。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub embed_reuse: Option<EmbedReuseStat>,
    /// 嵌入式向量库的正文存放与迁移进度；其它后端省略。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content: Option<VectorContentStat>,
}

/// 增量建索引复用向量的计数（出现位置 / 路径条数）。
/// 「复用」= 按嵌入输入指纹从向量库取已有的原始向量直接写成新行；「同轮去重」= 同一轮里嵌入输入逐字相同的
/// 多个位置只嵌入一次、共用结果。两者都省掉一次模型输入。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct EmbedReuseStat {
    /// 按指纹查过已有向量的 chunk 出现位置数（复用开启且嵌入器给出指纹时）。
    pub chunk_lookups: i64,
    /// 直接复用已有向量写入的 chunk 出现位置数。
    pub chunk_reused: i64,
    /// 同轮去重：与同轮另一位置嵌入输入相同、共用其结果的 chunk 数。
    pub chunk_deduped: i64,
    /// 跨前缀复用（`EMBED_REUSE_ACROSS_PREFIX`）：精确指纹没命中，但下层项目里同一文件（新路径去掉若干
    /// 前导目录）的嵌入输入除 `File:` 行外完全相同，复用其向量的 chunk 数（不计入 `chunk_reused`）。
    pub chunk_prefix_reused: i64,
    /// 实际送去模型的 chunk 文本数。
    pub chunk_embedded: i64,
    pub path_lookups: i64,
    pub path_reused: i64,
    pub path_deduped: i64,
    pub path_embedded: i64,
    /// 节省的模型输入条数 = 各类复用 / 去重之和。
    pub saved_embeddings: i64,
}

impl EmbedReuseStat {
    /// 逐项累加（`saved_embeddings` 由各项重新求和）。
    pub fn add(&mut self, other: &Self) {
        self.chunk_lookups += other.chunk_lookups;
        self.chunk_reused += other.chunk_reused;
        self.chunk_deduped += other.chunk_deduped;
        self.chunk_prefix_reused += other.chunk_prefix_reused;
        self.chunk_embedded += other.chunk_embedded;
        self.path_lookups += other.path_lookups;
        self.path_reused += other.path_reused;
        self.path_deduped += other.path_deduped;
        self.path_embedded += other.path_embedded;
        self.saved_embeddings = self.chunk_reused
            + self.chunk_deduped
            + self.chunk_prefix_reused
            + self.path_reused
            + self.path_deduped;
    }
}

/// 嵌入式向量库 chunk 正文的存放方式与一次性迁移的进度。
#[derive(Debug, Clone, Default, Serialize)]
pub struct VectorContentStat {
    /// 期望的存放方式：`"meta_db"`（不在向量库重复保存，检索命中后按 content_hash 从元数据库回读）|
    /// `"vector_db"`（向量库每行各存一份，旧方式）。
    pub target: String,
    /// 当前状态：`local`（各行都有正文）| `stripping`（正在去掉）| `meta`（已去掉）| `refilling`（正在补回）。
    pub state: String,
    /// 检索命中后从哪里回读正文：`"meta_db"` | `"vector_db"`。
    pub read_from: String,
    /// 本进程迁移处理过的行数（去掉或补回正文的行）。
    pub migrated_rows: i64,
    /// 迁移游标（已处理到的 rowid）与本轮迁移的终点；没有进行中的迁移时为 null。
    pub cursor: Option<i64>,
    pub cursor_end: Option<i64>,
    /// 去掉正文之后的 VACUUM：`pending` | `running` | `done` | `disabled` | `failed` | `none`（无需）。
    pub vacuum: String,
    /// 最近一次迁移 / VACUUM 的耗时（毫秒）与回收的字节数。
    pub last_migration_ms: Option<i64>,
    pub last_vacuum_ms: Option<i64>,
    pub vacuum_reclaimed_bytes: Option<i64>,
    pub last_error: Option<String>,
    /// 本进程补回正文时，元数据库里找不到正文、而对应 blob 仍登记在元数据库里的行数。大于 0 时补回不会宣布完成
    /// （保持 `refilling`，下次启动重新补一遍），`last_error` 给出原因。
    pub missing_rows: i64,
    /// 本进程补回正文时删掉的孤儿行（blob 已不在元数据库里，例如清理时元数据删了、向量没删成）。
    pub orphan_rows_deleted: i64,
    /// 首次绑定元数据库没有通过（向量库与当前元数据库关联核验不过、元数据库身份写不进去等）时的原因；
    /// 此时保持 `local`、不去正文、不清孤儿，服务照常启动。
    pub bind_blocked: Option<String>,
    /// 启动时没有做孤儿清理的原因（身份未确认、孤儿比例超过安全阈值、出错等）；做了清理或无需清理时为 null。
    pub sweep_skipped: Option<String>,
}

/// 进程内存分项（Linux `/proc/self/status`，字节）。
#[derive(Debug, Clone, Default, Serialize)]
pub struct ProcessMemoryStat {
    pub rss_bytes: i64,
    pub rss_anon_bytes: i64,
    pub rss_file_bytes: i64,
    pub rss_shmem_bytes: i64,
    pub swap_bytes: i64,
    pub threads: i64,
}

/// glibc 分配器统计（`mallinfo2`，全部 arena 汇总，字节）。
#[derive(Debug, Clone, Default, Serialize)]
pub struct AllocatorStat {
    /// 各 arena 向系统申请、仍未归还的堆总量（不含单独 mmap 的大块）。
    pub arena_bytes: i64,
    /// 其中被活对象持有的部分。
    pub in_use_bytes: i64,
    /// 其中已释放、滞留在分配器里的空闲块（trim 只能归还其中的整页）。
    pub free_bytes: i64,
    /// 单独 mmap 的大块总量与个数（释放即归还，不会滞留）。
    pub mmap_bytes: i64,
    pub mmap_count: i64,
    /// 主堆顶可直接截掉的空闲量。
    pub top_releasable_bytes: i64,
    /// 空闲块个数（碎片程度的粗略指标）。
    pub free_chunks: i64,
    /// 进程启动以来执行过的 `malloc_trim` 次数。
    pub trim_count: i64,
    /// 收到的「尽快整理」请求数（大批量上传、GC、启动加载结束时发出；被防抖合并的也计入）。
    pub trim_request_count: i64,
}

/// SQLite 进程级内存（sqlx 与 rusqlite 共用同一份库，覆盖全部连接，字节）。
#[derive(Debug, Clone, Default, Serialize)]
pub struct SqliteMemoryStat {
    pub used_bytes: i64,
    pub highwater_bytes: i64,
    /// 其中页缓存走堆分配的部分。
    pub page_cache_bytes: i64,
    /// 未释放的分配个数。
    pub allocations: i64,
}

/// `process_memory` / `allocator` / `sqlite_memory` 由服务层在返回前填入（拿不到的平台为 null）。
#[derive(Debug, Clone, Default, Serialize)]
pub struct StorageReport {
    pub dialect: String,
    pub total_table_bytes: i64,
    pub tables: Vec<TableSpaceStat>,
    pub data_dir: Option<String>,
    pub data_files: Vec<DataFileStat>,
    pub data_dir_total_bytes: i64,
    pub vector: Option<VectorStoreStat>,
    pub process_memory: Option<ProcessMemoryStat>,
    pub allocator: Option<AllocatorStat>,
    pub sqlite_memory: Option<SqliteMemoryStat>,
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
