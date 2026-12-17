//! 应用层门面：HTTP 层（oce-server）只依赖这里的 trait 与结果类型（对应 Python `application/service.py`
//! 的 `RetrievalApplication` 与 admin 用例）。
//!
//! 错误约定（server 据此映射 HTTP 状态码）：
//! - `OceError::ServiceNotReady` → 503 + `Retry-After: 0`
//! - `OceError::InvalidCheckpointToken` / `ScopeRequired` → 400
//! - `OceError::NeedsReset` / `NotFound` → 404
//! - `OceError::CredentialConflict` / `Conflict` → 409
//! - `OceError::Validation { code, details, .. }` → 422
//! - 其它 → 500

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use oce_core::OceResult;
use oce_core::chain::ChainSummary;
use oce_core::credentials::{
    CredentialCreate, CredentialPatch, CredentialRecord, ModelGroupCreate, ModelGroupPatch,
    ModelGroupRecord,
};
use oce_core::reports::{
    ApiCallsReport, IndexInventoryReport, MonitoringStats, ResourcesReport, RetrievalQueryDetail,
    RetrievalReport, StorageReport, TokensReport,
};
use serde::Serialize;
use serde_json::{Map, Value};

pub use crate::ident_warmup::IdentWarmupStatus;
pub use crate::symbol_backfill::SymbolBackfillStatus;

/// `GET /admin/model-groups/runtime` 的每渠道一项（原有 `ChannelRuntimeStats` 字段 + 新增观测字段）。
pub use oce_providers::ChannelRuntimeReport;

// ---------------------------------------------------------------- 数据面

#[derive(Debug, Clone)]
pub struct BlobUpload {
    pub path: String,
    pub content: String,
}

#[derive(Debug, Clone, Default)]
pub struct FindMissingResult {
    /// 服务端没有记录的 blob。
    pub unknown: Vec<String>,
    /// 已登记但尚未完成索引的 blob。
    pub nonindexed: Vec<String>,
}

#[derive(Debug, Clone, Default)]
pub struct BatchUploadResult {
    /// 与请求顺序一致：`sha256(path + content)` 小写 hex。
    pub blob_names: Vec<String>,
}

#[derive(Debug, Clone, Default)]
pub struct RetrieveResult {
    pub formatted_retrieval: String,
    pub elapsed_ms: i64,
    pub total_tokens: i64,
}

#[derive(Debug, Clone, Default)]
pub struct CheckpointResult {
    pub new_checkpoint_id: String,
    /// 链里登记了、服务端却没有的 blob（例如查缺之后、checkpoint 之前被清理掉），按名字升序、有上限。
    /// 客户端应补传这些文件（名字已在链里，上传后即可检索）；通常为空，HTTP 响应里为空时不出现。
    pub missing_blob_names: Vec<String>,
    /// 需要处理的成员超过一次响应的上限（`missing_blob_names` 只是前一部分）：客户端补传并等就绪后应再发一次
    /// checkpoint 取下一批，直到为空且无更多。
    pub missing_has_more: bool,
}

#[derive(Debug, Clone, Default)]
pub struct BlobStatusResult {
    pub unknown: Vec<String>,
    pub nonindexed: Vec<String>,
    pub checkpoint_not_found: bool,
}

/// ACE 兼容数据面。`checkpoint_id` 为 `None` 表示未提供（空串已在 HTTP 层归一为 `None`）。
#[async_trait]
pub trait RetrievalApi: Send + Sync {
    async fn find_missing(&self, mem_object_names: Vec<String>) -> OceResult<FindMissingResult>;

    /// 个人模式（无后台 worker）同步完成嵌入后返回；带 checkpoint 时同时推进链。
    async fn batch_upload(
        &self,
        blobs: Vec<BlobUpload>,
        checkpoint_id: Option<String>,
    ) -> OceResult<BatchUploadResult>;

    /// 工作集 = (checkpoint 成员 ∪ added) − deleted；两者都没有 → `ScopeRequired`。
    async fn retrieve(
        &self,
        information_request: &str,
        checkpoint_id: Option<String>,
        added_blobs: Vec<String>,
        deleted_blobs: Vec<String>,
    ) -> OceResult<RetrieveResult>;

    /// 无 checkpoint 时用 `added − deleted` 新建链。
    async fn checkpoint(
        &self,
        checkpoint_id: Option<String>,
        added_blobs: Vec<String>,
        deleted_blobs: Vec<String>,
    ) -> OceResult<CheckpointResult>;

    /// 非法/不存在的 checkpoint 不报错，置 `checkpoint_not_found=true`。
    async fn blob_status(
        &self,
        blob_names: Vec<String>,
        checkpoint_id: Option<String>,
    ) -> OceResult<BlobStatusResult>;
}

// ---------------------------------------------------------------- 运维面

#[derive(Debug, Clone, Default, Serialize)]
pub struct ReloadResult {
    pub reloaded: bool,
    pub pool_size: i64,
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct QueueStatus {
    pub enabled: bool,
    pub main_size: i64,
    pub inflight: i64,
    pub db_pending: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResetMode {
    /// 让队列与 DB pending 状态对齐。
    Sync,
    /// 清空队列。
    Purge,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct ResetQueueResult {
    pub removed: i64,
    pub requeued: i64,
    pub queue_size: i64,
    pub db_pending: i64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct RequeueStaleResult {
    pub requeued_count: i64,
}

/// `/admin/gc` 与自动清理的结果。原有字段的含义不变，只是 blob 的「过期」收紧为「过期且不被任何存活链引用」。
#[derive(Debug, Clone, Default, Serialize)]
pub struct GcResult {
    pub dry_run: bool,
    pub ttl_days: i64,
    /// 不被任何存活链引用的 blob 的过期天数：自动清理取 `GC_ORPHAN_TTL_DAYS`（不超过 `ttl_days`），手动 GC 与 `ttl_days` 相同。
    pub orphan_ttl_days: i64,
    /// `max(updated_at, last_used_at)` 早于 TTL 的链（既没同步也没被检索使用）。
    pub expired_chains: i64,
    /// `last_seen` 早于 `orphan_ttl_days` 且不被任何存活链引用的 blob（最多 `limit` 个）。
    pub expired_blobs: i64,
    /// 其中可删的（去掉队列在飞项）。
    pub deletable_blobs: i64,
    pub skipped_inflight: i64,
    pub deleted_chains: i64,
    pub deleted_blobs: i64,
    /// 可删 blob 的片段向量条数（按 blob_chunks 关联行计；dry_run 时即将删除的量）。
    pub deletable_vectors: i64,
    /// 实际删除的片段向量条数（同上口径；路径向量每个 blob 另有至多一条，不计入）。
    pub deleted_vectors: i64,
    /// 实际执行的删除批数（每批一个短写事务）。
    pub batches: i64,
    pub elapsed_ms: i64,
}

/// `POST /admin/chains/delete` 的结果：删除指定链，再删只属于这些链的 blob（仍被其它链引用的不删）。
#[derive(Debug, Clone, Default, Serialize)]
pub struct DeleteChainsResult {
    pub dry_run: bool,
    /// 去重后的请求链数（checkpoint 令牌 `{chain_id}:{version}` 按链 ID 计）。
    pub requested_chains: i64,
    /// 其中存在的链。
    pub found_chains: i64,
    /// 不存在的链 ID（已被删除或写错）。
    pub missing_chain_ids: Vec<String>,
    /// 这些链的成员数之和（同一 blob 在多条链里按链各计一次）。
    pub member_blobs: i64,
    /// 只被这些链引用、将被（dry_run）或已被选中删除的 blob（去掉队列在飞项）。
    pub deletable_blobs: i64,
    /// 这些 blob 的片段向量条数（按 blob_chunks 关联行计）。
    pub deletable_vectors: i64,
    pub skipped_inflight: i64,
    /// 只属于这些链、但最近（`GC_RECENT_GRACE_HOURS` 内）被上传、同步或查缺命中刷新过而保留的 blob：
    /// 可能正被别的工作区引用到一半（查缺之后、checkpoint 之前），留给之后的自动清理。
    pub skipped_recent: i64,
    pub deleted_chains: i64,
    pub deleted_blobs: i64,
    pub deleted_vectors: i64,
    pub elapsed_ms: i64,
}

/// `GET /admin/chains` 的一项：链摘要 + 由它算出的过期时间。
#[derive(Debug, Clone, Serialize)]
pub struct ChainListItem {
    #[serde(flatten)]
    pub summary: ChainSummary,
    /// `max(updated_at, last_used_at)`：GC 判定过期用的时间。
    pub last_active_at: DateTime<Utc>,
    /// 自动清理开启时，这条链在不再使用的情况下将被清理的时间；关闭时为 null。
    pub expires_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct ChainListResult {
    pub total: i64,
    /// 自动清理的 TTL 天数；自动清理关闭时为 null。
    pub auto_gc_ttl_days: Option<i64>,
    /// 按创建时间升序。
    pub chains: Vec<ChainListItem>,
}

/// 一次自动清理的记录。
#[derive(Debug, Clone, Serialize)]
pub struct GcRunRecord {
    pub started_at: DateTime<Utc>,
    pub finished_at: DateTime<Utc>,
    /// 已有清理（手动 GC / 按链删除）在运行，本轮跳过。
    pub skipped: bool,
    pub result: Option<GcResult>,
    pub error: Option<String>,
}

/// 清理状态：自动清理的配置、下次运行时间与最近一次自动清理的结果（只在内存里，重启清零）。
#[derive(Debug, Clone, Default, Serialize)]
pub struct GcStatus {
    pub auto_enabled: bool,
    pub auto_interval_hours: i64,
    pub ttl_days: i64,
    /// 自动清理里不被存活链引用的 blob 的过期天数（`GC_ORPHAN_TTL_DAYS` 与 `ttl_days` 中较小者）。
    pub orphan_ttl_days: i64,
    /// 是否有会删数据的清理正在运行。
    pub running: bool,
    pub next_auto_at: Option<DateTime<Utc>>,
    pub last_auto: Option<GcRunRecord>,
}

/// `/admin/bench/retrieval-config` 的响应体。
#[derive(Debug, Clone, Serialize)]
pub struct RetrievalConfigResult {
    pub generation: i64,
    /// `{"retrieval":{..},"flags":{..},"milvus":{..},"rerank":{..}}`
    pub effective: Value,
    /// 仅 POST 有意义；GET 恒为 `None`（序列化为 null）。
    pub reranker_reloaded: Option<bool>,
}

/// 运维面用例。热改两个方法在未开启 `OCE_BENCH_HOT_CONFIG=allow` 时返回
/// `OceError::Conflict("hot retrieval config disabled; start with OCE_BENCH_HOT_CONFIG=allow")`；
/// `reset_queue` 在 worker 运行时返回 `OceError::Conflict("worker is running; stop it before resetting the queue")`。
#[async_trait]
pub trait AdminApi: Send + Sync {
    async fn list_credentials(&self) -> OceResult<Vec<CredentialRecord>>;
    async fn create_credential(&self, data: CredentialCreate) -> OceResult<CredentialRecord>;
    /// 不存在 → `OceError::NotFound("credential not found")`。
    async fn update_credential(
        &self,
        credential_id: i64,
        changes: CredentialPatch,
    ) -> OceResult<CredentialRecord>;
    async fn delete_credential(&self, credential_id: i64) -> OceResult<()>;
    async fn duplicate_credential(
        &self,
        credential_id: i64,
        changes: CredentialPatch,
    ) -> OceResult<CredentialRecord>;
    /// 重新解析全部 kind 的生效凭据并原子替换。
    async fn reload_credentials(&self) -> OceResult<ReloadResult>;

    // ---- 模型分组（/admin/model-groups）。分组不存在 → `OceError::NotFound("model group not found")`。
    async fn list_model_groups(&self) -> OceResult<Vec<ModelGroupRecord>>;
    async fn create_model_group(&self, data: ModelGroupCreate) -> OceResult<ModelGroupRecord>;
    async fn update_model_group(
        &self,
        group_id: i64,
        changes: ModelGroupPatch,
    ) -> OceResult<ModelGroupRecord>;
    /// 组内还有渠道 → `OceError::CredentialConflict`。
    async fn delete_model_group(&self, group_id: i64) -> OceResult<()>;
    /// 校验失败 → `OceError::Validation`；不自动热加载。
    async fn activate_model_group(&self, group_id: i64) -> OceResult<ModelGroupRecord>;
    /// 各渠道的运行时统计（来自模型调用层）。
    async fn model_group_runtime(&self) -> OceResult<Vec<ChannelRuntimeReport>>;

    async fn queue_status(&self) -> OceResult<QueueStatus>;
    async fn reset_queue(&self, mode: ResetMode, requeue: bool) -> OceResult<ResetQueueResult>;
    async fn requeue_stale(&self, stale_hours: i64, limit: i64) -> OceResult<RequeueStaleResult>;
    /// 有会删数据的清理正在运行时（非 dry_run）返回 `OceError::Conflict`。
    async fn run_gc(&self, ttl_days: i64, dry_run: bool, limit: i64) -> OceResult<GcResult>;
    /// 删除指定链及只属于它们的 blob；`chain_ids` 为空或超过 100 个 → `OceError::Validation`。
    async fn delete_chains(
        &self,
        chain_ids: Vec<String>,
        dry_run: bool,
    ) -> OceResult<DeleteChainsResult>;
    async fn list_chains(&self) -> OceResult<ChainListResult>;
    async fn gc_status(&self) -> OceResult<GcStatus>;

    async fn monitoring_stats(&self, window_hours: i64) -> OceResult<MonitoringStats>;
    async fn api_calls_report(&self, window_hours: i64, bucket: &str) -> OceResult<ApiCallsReport>;
    async fn retrieval_report(&self, window_hours: i64, bucket: &str)
    -> OceResult<RetrievalReport>;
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
    async fn tokens_report(&self, window_hours: i64, bucket: &str) -> OceResult<TokensReport>;
    async fn index_inventory(&self) -> OceResult<IndexInventoryReport>;
    async fn resources_report(&self, window_hours: i64, bucket: &str)
    -> OceResult<ResourcesReport>;
    /// 表空间 + 数据目录文件 + 向量库统计。
    async fn storage_report(&self) -> OceResult<StorageReport>;

    /// 符号存量回填状态（`GET /admin/symbols/backfill`）：没有在跑时先从库里刷新已完成版本与最近一轮的计数。
    async fn symbol_backfill_status(&self) -> OceResult<SymbolBackfillStatus> {
        Err(oce_core::OceError::NotFound(
            "symbol backfill not available".to_owned(),
        ))
    }

    /// 触发符号存量回填（`POST /admin/symbols/backfill`）：已在跑时返回当前状态；版本已是最新且不 `force` 时不做事；
    /// `force` 从头重跑（例如恢复了旧备份）。立即返回，回填在后台进行。
    async fn trigger_symbol_backfill(&self, _force: bool) -> OceResult<SymbolBackfillStatus> {
        Err(oce_core::OceError::NotFound(
            "symbol backfill not available".to_owned(),
        ))
    }

    /// 标识符数据启动预热与签名跟随的状态（标识符通道关闭时 `None`）。
    fn ident_warmup_status(&self) -> Option<IdentWarmupStatus> {
        None
    }

    async fn retrieval_config(&self) -> OceResult<RetrievalConfigResult>;
    /// `patch` 结构 `{"retrieval":{..},"flags":{..},"milvus":{..},"rerank":{..}}`，值可为字符串（服务端强转）。
    async fn reconfigure_retrieval(
        &self,
        patch: Map<String, Value>,
    ) -> OceResult<RetrievalConfigResult>;
}
