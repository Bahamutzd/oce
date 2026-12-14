//! ACE 兼容 HTTP DTO（对应 Python `api/schemas.py`）。
//!
//! 请求：serde 默认值 + null 归一；多余字段忽略（serde 默认行为）。
//! 响应：报表类直接序列化 `oce-core::reports` 读模型（字段名一致），时间为 UTC `Z`，None 输出 null。

use oce_app::api::ChannelRuntimeReport;
use oce_core::credentials::{
    CredentialCreate, CredentialPatch, CredentialRecord, ModelGroupCreate, ModelGroupPatch,
    ModelGroupRecord,
};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value};

use crate::errors::{FieldError, Validate, too_short};

/// pydantic `field_validator(mode="before")`：null 视为缺省值。
fn null_to_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de> + Default,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

/// 空串 checkpoint 等同未提供（Python `checkpoint_id or None`）。
pub fn non_empty(value: String) -> Option<String> {
    if value.is_empty() { None } else { Some(value) }
}

// ---------------------------------------------------------------- 数据面

#[derive(Debug, Default, Deserialize)]
pub struct FindMissingRequest {
    #[serde(default)]
    pub mem_object_names: Vec<String>,
}
impl Validate for FindMissingRequest {
    fn validate(&self, _: &mut Vec<FieldError>) {}
}

#[derive(Debug, Serialize)]
pub struct FindMissingResponse {
    pub unknown_memory_names: Vec<String>,
    pub nonindexed_blob_names: Vec<String>,
}

#[derive(Debug, Deserialize)]
pub struct BlobInput {
    pub content: String,
    pub path: String,
}

#[derive(Debug, Default, Deserialize)]
pub struct BatchUploadRequest {
    #[serde(default)]
    pub blobs: Vec<BlobInput>,
    #[serde(default, deserialize_with = "null_to_default")]
    pub checkpoint_id: String,
}
impl Validate for BatchUploadRequest {
    fn validate(&self, errors: &mut Vec<FieldError>) {
        for (index, blob) in self.blobs.iter().enumerate() {
            if blob.path.is_empty() {
                errors.push(too_short(
                    vec!["body".into(), "blobs".into(), index.into(), "path".into()],
                    &blob.path,
                ));
            }
        }
    }
}

#[derive(Debug, Serialize)]
pub struct BatchUploadResponse {
    pub blob_names: Vec<String>,
}

#[derive(Debug, Default, Deserialize)]
pub struct BlobsPayload {
    #[serde(default, deserialize_with = "null_to_default")]
    pub checkpoint_id: String,
    #[serde(default, deserialize_with = "null_to_default")]
    pub added_blobs: Vec<String>,
    #[serde(default, deserialize_with = "null_to_default")]
    pub deleted_blobs: Vec<String>,
}

#[derive(Debug, Deserialize)]
pub struct CodebaseRetrievalRequest {
    pub information_request: String,
    #[serde(default)]
    pub blobs: BlobsPayload,
}
impl Validate for CodebaseRetrievalRequest {
    fn validate(&self, errors: &mut Vec<FieldError>) {
        if self.information_request.is_empty() {
            errors.push(too_short(
                vec!["body".into(), "information_request".into()],
                &self.information_request,
            ));
        }
    }
}

#[derive(Debug, Serialize)]
pub struct CodebaseRetrievalResponse {
    pub formatted_retrieval: String,
    pub codebase_retrieval_elapsed_ms: i64,
    pub codebase_retrieval_total_tokens: i64,
}

/// `/checkpoint-blobs` 与 `/agents/blob-status` 共用的请求形状：`{"blobs": {...}}`。
#[derive(Debug, Default, Deserialize)]
pub struct BlobsRequest {
    #[serde(default)]
    pub blobs: BlobsPayload,
}
impl Validate for BlobsRequest {
    fn validate(&self, _: &mut Vec<FieldError>) {}
}

#[derive(Debug, Serialize)]
pub struct CheckpointBlobsResponse {
    pub new_checkpoint_id: String,
    /// 链里登记了、服务端却没有的 blob（查缺之后、checkpoint 之前被清理掉）：客户端补传即可。
    /// 为空时不输出，响应与原来逐字相同（旧客户端忽略这个字段）。
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub missing_blob_names: Vec<String>,
    /// 需要处理的成员还有更多（超出一次响应的上限）：为假时不输出。
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub missing_has_more: bool,
}

#[derive(Debug, Serialize)]
pub struct BlobStatusResponse {
    pub unknown_blob_names: Vec<String>,
    pub nonindexed_blob_names: Vec<String>,
    pub checkpoint_not_found: bool,
}

// ---------------------------------------------------------------- 运维面：凭据

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CredentialKind {
    Embed,
    Rerank,
    LlmRerank,
    QueryRewrite,
    Intent,
}

impl CredentialKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Embed => "embed",
            Self::Rerank => "rerank",
            Self::LlmRerank => "llm_rerank",
            Self::QueryRewrite => "query_rewrite",
            Self::Intent => "intent",
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CredentialStatus {
    Active,
    Disabled,
}

impl CredentialStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Disabled => "disabled",
        }
    }
}

/// 嵌入渠道的用途：都用 / 只检索 / 只建索引（与 `CHANNEL_PURPOSES` 一致）。
#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CredentialPurpose {
    All,
    Query,
    Index,
}

impl CredentialPurpose {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::Query => "query",
            Self::Index => "index",
        }
    }
}

fn default_status() -> CredentialStatus {
    CredentialStatus::Active
}
fn default_priority() -> i64 {
    100
}
fn default_timeout() -> i64 {
    30
}

#[derive(Debug, Deserialize)]
pub struct CredentialCreateRequest {
    pub kind: CredentialKind,
    pub name: String,
    pub api_key: String,
    pub provider: Option<String>,
    #[serde(default = "default_status")]
    pub status: CredentialStatus,
    #[serde(default = "default_priority", deserialize_with = "crate::lenient::int")]
    pub priority: i64,
    /// 嵌入渠道的检索优先级；省略 / 0 = 与 priority 相同。
    #[serde(default, deserialize_with = "crate::lenient::opt_int")]
    pub query_priority: Option<i64>,
    /// 嵌入渠道的用途；省略 = all。
    pub purpose: Option<CredentialPurpose>,
    pub endpoint: Option<String>,
    pub model: Option<String>,
    #[serde(default = "default_timeout", deserialize_with = "crate::lenient::int")]
    pub timeout_seconds: i64,
    #[serde(default, deserialize_with = "crate::lenient::opt_int")]
    pub rate_limit: Option<i64>,
    pub note: Option<String>,
    #[serde(default, deserialize_with = "crate::lenient::opt_int")]
    pub dimensions: Option<i64>,
    #[serde(default, deserialize_with = "crate::lenient::opt_int")]
    pub max_batch_size: Option<i64>,
    #[serde(default, deserialize_with = "crate::lenient::opt_int")]
    pub max_batch_chars: Option<i64>,
    #[serde(default, deserialize_with = "crate::lenient::opt_int")]
    pub max_input_chars: Option<i64>,
    #[serde(default, deserialize_with = "crate::lenient::opt_int")]
    pub input_overlap_chars: Option<i64>,
    #[serde(default, deserialize_with = "crate::lenient::opt_int")]
    pub top_n: Option<i64>,
    #[serde(default, deserialize_with = "crate::lenient::opt_float")]
    pub min_score: Option<f64>,
    #[serde(default, deserialize_with = "crate::lenient::opt_int")]
    pub tpm_limit: Option<i64>,
    #[serde(default, deserialize_with = "crate::lenient::opt_int")]
    pub max_candidates: Option<i64>,
    #[serde(default, deserialize_with = "crate::lenient::opt_int")]
    pub output_top_k: Option<i64>,
    #[serde(default, deserialize_with = "crate::lenient::opt_int")]
    pub snippet_chars: Option<i64>,
    #[serde(default, deserialize_with = "crate::lenient::opt_int")]
    pub num_rewrites: Option<i64>,
    /// 所属模型分组；更新时 0 = 移出分组。
    #[serde(default, deserialize_with = "crate::lenient::opt_int")]
    pub group_id: Option<i64>,
    #[serde(default, deserialize_with = "crate::lenient::opt_int")]
    pub max_concurrency: Option<i64>,
}

impl Validate for CredentialCreateRequest {
    fn validate(&self, errors: &mut Vec<FieldError>) {
        for (field, value) in [("name", &self.name), ("api_key", &self.api_key)] {
            if value.is_empty() {
                errors.push(too_short(vec!["body".into(), field.into()], value));
            }
        }
    }
}

impl From<CredentialCreateRequest> for CredentialCreate {
    fn from(r: CredentialCreateRequest) -> Self {
        Self {
            kind: r.kind.as_str().into(),
            name: r.name,
            api_key: r.api_key,
            provider: r.provider,
            status: Some(r.status.as_str().into()),
            priority: Some(r.priority),
            query_priority: r.query_priority,
            purpose: r.purpose.map(|p| p.as_str().into()),
            endpoint: r.endpoint,
            model: r.model,
            timeout_seconds: Some(r.timeout_seconds),
            rate_limit: r.rate_limit,
            note: r.note,
            dimensions: r.dimensions,
            max_batch_size: r.max_batch_size,
            max_batch_chars: r.max_batch_chars,
            max_input_chars: r.max_input_chars,
            input_overlap_chars: r.input_overlap_chars,
            top_n: r.top_n,
            min_score: r.min_score,
            tpm_limit: r.tpm_limit,
            max_candidates: r.max_candidates,
            output_top_k: r.output_top_k,
            snippet_chars: r.snippet_chars,
            num_rewrites: r.num_rewrites,
            group_id: r.group_id,
            max_concurrency: r.max_concurrency,
        }
    }
}

/// 更新与复制共用：省略/null 的字段不改（复制时继承源行）。
/// 复制要求 `name`/`api_key` 非空（`min_length=1`），更新不做该限制，由 `strict_non_empty` 区分。
#[derive(Debug, Default, Deserialize)]
pub struct CredentialPatchRequest {
    pub kind: Option<CredentialKind>,
    pub name: Option<String>,
    pub api_key: Option<String>,
    pub provider: Option<String>,
    pub status: Option<CredentialStatus>,
    #[serde(default, deserialize_with = "crate::lenient::opt_int")]
    pub priority: Option<i64>,
    /// 嵌入渠道的检索优先级；更新时 0 = 清空（回到与 priority 相同）。
    #[serde(default, deserialize_with = "crate::lenient::opt_int")]
    pub query_priority: Option<i64>,
    /// 嵌入渠道的用途；省略 = 不改。
    pub purpose: Option<CredentialPurpose>,
    pub endpoint: Option<String>,
    pub model: Option<String>,
    #[serde(default, deserialize_with = "crate::lenient::opt_int")]
    pub timeout_seconds: Option<i64>,
    #[serde(default, deserialize_with = "crate::lenient::opt_int")]
    pub rate_limit: Option<i64>,
    pub note: Option<String>,
    #[serde(default, deserialize_with = "crate::lenient::opt_int")]
    pub dimensions: Option<i64>,
    #[serde(default, deserialize_with = "crate::lenient::opt_int")]
    pub max_batch_size: Option<i64>,
    #[serde(default, deserialize_with = "crate::lenient::opt_int")]
    pub max_batch_chars: Option<i64>,
    #[serde(default, deserialize_with = "crate::lenient::opt_int")]
    pub max_input_chars: Option<i64>,
    #[serde(default, deserialize_with = "crate::lenient::opt_int")]
    pub input_overlap_chars: Option<i64>,
    #[serde(default, deserialize_with = "crate::lenient::opt_int")]
    pub top_n: Option<i64>,
    #[serde(default, deserialize_with = "crate::lenient::opt_float")]
    pub min_score: Option<f64>,
    #[serde(default, deserialize_with = "crate::lenient::opt_int")]
    pub tpm_limit: Option<i64>,
    #[serde(default, deserialize_with = "crate::lenient::opt_int")]
    pub max_candidates: Option<i64>,
    #[serde(default, deserialize_with = "crate::lenient::opt_int")]
    pub output_top_k: Option<i64>,
    #[serde(default, deserialize_with = "crate::lenient::opt_int")]
    pub snippet_chars: Option<i64>,
    #[serde(default, deserialize_with = "crate::lenient::opt_int")]
    pub num_rewrites: Option<i64>,
    /// 所属模型分组；更新时 0 = 移出分组。
    #[serde(default, deserialize_with = "crate::lenient::opt_int")]
    pub group_id: Option<i64>,
    #[serde(default, deserialize_with = "crate::lenient::opt_int")]
    pub max_concurrency: Option<i64>,
}

impl Validate for CredentialPatchRequest {
    fn validate(&self, _: &mut Vec<FieldError>) {}
}

/// `POST /admin/credentials/{id}/duplicate` 的请求体：与更新同形，但 name/api_key 提供时不得为空。
#[derive(Debug, Default, Deserialize)]
#[serde(transparent)]
pub struct CredentialDuplicateRequest(pub CredentialPatchRequest);

impl Validate for CredentialDuplicateRequest {
    fn validate(&self, errors: &mut Vec<FieldError>) {
        for (field, value) in [("name", &self.0.name), ("api_key", &self.0.api_key)] {
            if let Some(text) = value {
                if text.is_empty() {
                    errors.push(too_short(vec!["body".into(), field.into()], text));
                }
            }
        }
    }
}

impl From<CredentialPatchRequest> for CredentialPatch {
    fn from(r: CredentialPatchRequest) -> Self {
        Self {
            kind: r.kind.map(|k| k.as_str().into()),
            name: r.name,
            api_key: r.api_key,
            provider: r.provider,
            status: r.status.map(|s| s.as_str().into()),
            priority: r.priority,
            query_priority: r.query_priority,
            purpose: r.purpose.map(|p| p.as_str().into()),
            endpoint: r.endpoint,
            model: r.model,
            timeout_seconds: r.timeout_seconds,
            rate_limit: r.rate_limit,
            note: r.note,
            dimensions: r.dimensions,
            max_batch_size: r.max_batch_size,
            max_batch_chars: r.max_batch_chars,
            max_input_chars: r.max_input_chars,
            input_overlap_chars: r.input_overlap_chars,
            top_n: r.top_n,
            min_score: r.min_score,
            tpm_limit: r.tpm_limit,
            max_candidates: r.max_candidates,
            output_top_k: r.output_top_k,
            snippet_chars: r.snippet_chars,
            num_rewrites: r.num_rewrites,
            group_id: r.group_id,
            max_concurrency: r.max_concurrency,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct CredentialListResponse {
    pub credentials: Vec<CredentialRecord>,
}

// ---------------------------------------------------------------- 运维面：模型分组

/// 分组只支持嵌入与重排；其它取值（含 chat 三类）一律 422。
#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ModelGroupKind {
    Embed,
    Rerank,
}

impl ModelGroupKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Embed => "embed",
            Self::Rerank => "rerank",
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct ModelGroupCreateRequest {
    pub kind: ModelGroupKind,
    pub name: String,
    pub model: String,
    pub status: Option<CredentialStatus>,
    #[serde(default, deserialize_with = "crate::lenient::opt_int")]
    pub dimensions: Option<i64>,
    #[serde(default, deserialize_with = "crate::lenient::opt_int")]
    pub max_input_chars: Option<i64>,
    #[serde(default, deserialize_with = "crate::lenient::opt_int")]
    pub input_overlap_chars: Option<i64>,
    pub query_instruction: Option<String>,
    #[serde(default, deserialize_with = "crate::lenient::opt_int")]
    pub top_n: Option<i64>,
    #[serde(default, deserialize_with = "crate::lenient::opt_float")]
    pub min_score: Option<f64>,
    pub note: Option<String>,
}

impl Validate for ModelGroupCreateRequest {
    fn validate(&self, errors: &mut Vec<FieldError>) {
        for (field, value) in [("name", &self.name), ("model", &self.model)] {
            if value.trim().is_empty() {
                errors.push(too_short(vec!["body".into(), field.into()], value));
            }
        }
    }
}

impl From<ModelGroupCreateRequest> for ModelGroupCreate {
    fn from(r: ModelGroupCreateRequest) -> Self {
        Self {
            kind: r.kind.as_str().into(),
            name: r.name,
            model: r.model,
            status: r.status.map(|s| s.as_str().into()),
            dimensions: r.dimensions,
            max_input_chars: r.max_input_chars,
            input_overlap_chars: r.input_overlap_chars,
            query_instruction: r.query_instruction,
            top_n: r.top_n,
            min_score: r.min_score,
            note: r.note,
        }
    }
}

/// 部分更新：省略/null 的字段不改；`kind` 创建后不可改（不在请求里，多余字段被忽略）。
#[derive(Debug, Default, Deserialize)]
pub struct ModelGroupPatchRequest {
    pub name: Option<String>,
    pub model: Option<String>,
    pub status: Option<CredentialStatus>,
    #[serde(default, deserialize_with = "crate::lenient::opt_int")]
    pub dimensions: Option<i64>,
    #[serde(default, deserialize_with = "crate::lenient::opt_int")]
    pub max_input_chars: Option<i64>,
    #[serde(default, deserialize_with = "crate::lenient::opt_int")]
    pub input_overlap_chars: Option<i64>,
    pub query_instruction: Option<String>,
    #[serde(default, deserialize_with = "crate::lenient::opt_int")]
    pub top_n: Option<i64>,
    #[serde(default, deserialize_with = "crate::lenient::opt_float")]
    pub min_score: Option<f64>,
    pub note: Option<String>,
}

impl Validate for ModelGroupPatchRequest {
    fn validate(&self, _: &mut Vec<FieldError>) {}
}

impl From<ModelGroupPatchRequest> for ModelGroupPatch {
    fn from(r: ModelGroupPatchRequest) -> Self {
        Self {
            name: r.name,
            model: r.model,
            status: r.status.map(|s| s.as_str().into()),
            dimensions: r.dimensions,
            max_input_chars: r.max_input_chars,
            input_overlap_chars: r.input_overlap_chars,
            query_instruction: r.query_instruction,
            top_n: r.top_n,
            min_score: r.min_score,
            note: r.note,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct ModelGroupListResponse {
    pub groups: Vec<ModelGroupRecord>,
}

#[derive(Debug, Serialize)]
pub struct ModelGroupRuntimeResponse {
    /// 每渠道一项：原有统计字段 + 新增观测字段，平铺在同一层。
    pub channels: Vec<ChannelRuntimeReport>,
}

// ---------------------------------------------------------------- 运维面：队列 / GC / 热改

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum QueueResetMode {
    Sync,
    Purge,
}

#[derive(Debug, Deserialize)]
pub struct QueueResetRequest {
    #[serde(default = "default_reset_mode")]
    pub mode: QueueResetMode,
    #[serde(default = "default_true", deserialize_with = "crate::lenient::boolean")]
    pub requeue: bool,
}
fn default_reset_mode() -> QueueResetMode {
    QueueResetMode::Sync
}
fn default_true() -> bool {
    true
}
impl Validate for QueueResetRequest {
    fn validate(&self, _: &mut Vec<FieldError>) {}
}

#[derive(Debug, Deserialize)]
pub struct RequeueStaleRequest {
    #[serde(
        default = "default_stale_hours",
        deserialize_with = "crate::lenient::int"
    )]
    pub stale_hours: i64,
    #[serde(
        default = "default_requeue_limit",
        deserialize_with = "crate::lenient::int"
    )]
    pub limit: i64,
}
fn default_stale_hours() -> i64 {
    24
}
fn default_requeue_limit() -> i64 {
    100
}
impl Validate for RequeueStaleRequest {
    fn validate(&self, _: &mut Vec<FieldError>) {}
}

#[derive(Debug, Deserialize)]
pub struct GcRequest {
    #[serde(default = "default_ttl_days", deserialize_with = "crate::lenient::int")]
    pub ttl_days: i64,
    #[serde(default = "default_true", deserialize_with = "crate::lenient::boolean")]
    pub dry_run: bool,
    #[serde(default = "default_gc_limit", deserialize_with = "crate::lenient::int")]
    pub limit: i64,
}
fn default_ttl_days() -> i64 {
    30
}
fn default_gc_limit() -> i64 {
    1000
}
impl Validate for GcRequest {
    fn validate(&self, _: &mut Vec<FieldError>) {}
}

/// `POST /admin/chains/delete`。`dry_run` 默认 true（与 `/admin/gc` 一致，先看再删）。
#[derive(Debug, Deserialize)]
pub struct ChainDeleteRequest {
    #[serde(default, deserialize_with = "null_to_default")]
    pub chain_ids: Vec<String>,
    #[serde(default = "default_true", deserialize_with = "crate::lenient::boolean")]
    pub dry_run: bool,
}

/// 一次最多删多少条链（与应用层 `MAX_DELETE_CHAINS` 一致）。
pub const MAX_DELETE_CHAINS: usize = 100;

impl Validate for ChainDeleteRequest {
    fn validate(&self, errors: &mut Vec<FieldError>) {
        let loc = || vec![Value::from("body"), Value::from("chain_ids")];
        if self.chain_ids.is_empty() {
            errors.push(FieldError::new(
                "too_short",
                loc(),
                "List should have at least 1 item after validation, not 0",
                Value::Array(Vec::new()),
            ));
        } else if self.chain_ids.len() > MAX_DELETE_CHAINS {
            errors.push(FieldError::new(
                "too_long",
                loc(),
                format!(
                    "List should have at most {MAX_DELETE_CHAINS} items after validation, not {}",
                    self.chain_ids.len()
                ),
                Value::from(self.chain_ids.len()),
            ));
        }
        for (index, id) in self.chain_ids.iter().enumerate() {
            if id.trim().is_empty() {
                let mut at = loc();
                at.push(index.into());
                errors.push(too_short(at, id));
            }
        }
    }
}

/// `/admin/reports/index-inventory`：原有报表字段原样平铺，另加 `gc`（自动清理配置、下次运行时间与最近一次结果）。
#[derive(Debug, Serialize)]
pub struct IndexInventoryResponse {
    #[serde(flatten)]
    pub report: oce_core::reports::IndexInventoryReport,
    pub gc: oce_app::api::GcStatus,
}

/// 热改请求：值类型不在此层约束（CLI 会传 `"30"`/`"false"` 字符串），白名单与范围由应用层校验。
#[derive(Debug, Default, Deserialize)]
pub struct RetrievalConfigPatchRequest {
    #[serde(default)]
    pub retrieval: Map<String, Value>,
    #[serde(default)]
    pub flags: Map<String, Value>,
    #[serde(default)]
    pub milvus: Map<String, Value>,
    #[serde(default)]
    pub rerank: Map<String, Value>,
}
impl Validate for RetrievalConfigPatchRequest {
    fn validate(&self, _: &mut Vec<FieldError>) {}
}

impl RetrievalConfigPatchRequest {
    /// 还原成应用层约定的 `{"retrieval":{..},"flags":{..},"milvus":{..},"rerank":{..}}`。
    pub fn into_patch(self) -> Map<String, Value> {
        let mut patch = Map::new();
        patch.insert("retrieval".into(), Value::Object(self.retrieval));
        patch.insert("flags".into(), Value::Object(self.flags));
        patch.insert("milvus".into(), Value::Object(self.milvus));
        patch.insert("rerank".into(), Value::Object(self.rerank));
        patch
    }
}

#[derive(Debug, Serialize)]
pub struct RetrievalConfigResponse {
    pub generation: i64,
    pub effective: Value,
    pub reranker_reloaded: Option<bool>,
}

/// 与 Python `RetrievalConfigEffective(**effective)` 一致：固定四组、缺失补 `{}`、多余 key 丢弃。
pub fn normalize_effective(effective: &Value) -> Value {
    let mut out = Map::new();
    for group in ["retrieval", "flags", "milvus", "rerank"] {
        let value = effective
            .get(group)
            .filter(|v| v.is_object())
            .cloned()
            .unwrap_or_else(|| Value::Object(Map::new()));
        out.insert(group.into(), value);
    }
    Value::Object(out)
}

#[derive(Debug, Serialize)]
pub struct RetrievalQueryListResponse {
    pub window_hours: i64,
    pub items: Vec<oce_core::reports::RetrievalQueryDetail>,
}

/// `/admin/reports/retrieval`：原有报表字段原样平铺，另加 `recent_segments`。
#[derive(Debug, Serialize)]
pub struct RetrievalReportResponse {
    #[serde(flatten)]
    pub report: oce_core::reports::RetrievalReport,
    /// 本进程最近若干次检索的分段观测（送重排的候选数/字符数/token 估算、拆分路数与最慢一路、查询嵌入、exact），
    /// 各项 p50/p95；只在内存里、不含查询原文，服务重启清零，与 `window_hours` 无关。
    pub recent_segments: Value,
}
