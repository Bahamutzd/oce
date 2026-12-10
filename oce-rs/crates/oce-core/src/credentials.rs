//! 模型凭据（对应 Python `application/credential_admin.py` 与 `model_credentials` 表）。
//!
//! 一行 = 一个 (kind, 账号) 通道；kind ∈ embed | rerank | llm_rerank | query_rewrite | intent。
//! 唯一约束 (kind, model, api_key_hash)。embed/rerank 的 endpoint 存完整 URL，
//! chat 三类（llm_rerank/query_rewrite/intent）存 base_url（/v1）。
//!
//! **模型分组**（`model_groups` 表，embed / rerank 两类）：一个分组 = 一个模型类（如「Qwen3-Embedding-0.6B，
//! 1024 维」），组内的凭据就是这个模型在不同平台、不同密钥上的「渠道」，每个渠道有自己的接口地址、
//! 模型名（各平台写法不同）、密钥与限制（RPM、TPM、并发、单请求条数）。每种 kind 同一时间最多启用一个分组；
//! 有启用分组时运行时只在组内渠道间按限制负载均衡与故障切换，绝不跨组（嵌入换模型会让已有索引失效）。
//! 没有启用分组时保持原行为：在**未归组**的凭据里取优先级最高的一条，再没有就回落环境变量。

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::errors::OceResult;

pub const CREDENTIAL_KINDS: [&str; 5] =
    ["embed", "rerank", "llm_rerank", "query_rewrite", "intent"];

/// 支持模型分组的 kind。chat 三类仍按单条凭据工作。
pub const GROUP_KINDS: [&str; 2] = ["embed", "rerank"];

/// 嵌入渠道的用途：`all` = 检索与建索引都用，`query` = 只用于检索（算查询向量），`index` = 只用于建索引。
/// 只有嵌入渠道池读取；重排只在检索时调用，不看用途。
pub const CHANNEL_PURPOSES: [&str; 3] = ["all", "query", "index"];

/// 该用途是否参与检索路径（空串视为 `all`）。
pub fn purpose_allows_query(purpose: &str) -> bool {
    purpose != "index"
}

/// 该用途是否参与建索引路径（空串视为 `all`）。
pub fn purpose_allows_index(purpose: &str) -> bool {
    purpose != "query"
}

/// 管理面视图：不含明文 key，只暴露末 4 位。
#[derive(Debug, Clone, Serialize)]
pub struct CredentialRecord {
    pub id: i64,
    pub kind: String,
    pub provider: Option<String>,
    pub name: String,
    pub status: String,
    pub priority: i64,
    /// 嵌入渠道在检索路径（算查询向量）上的优先级；`None` = 与 `priority` 相同。
    /// 建索引路径仍按 `priority` 分层，两条路径因此可以各有主备（如检索走低延迟的收费渠道、建索引走免费渠道）。
    pub query_priority: Option<i64>,
    /// 嵌入渠道的用途（`CHANNEL_PURPOSES` 之一），默认 `all`。
    pub purpose: String,
    pub endpoint: Option<String>,
    pub model: Option<String>,
    pub timeout_seconds: i64,
    /// 每分钟请求数上限（RPM）；分组内的渠道真正按它限速，未归组的凭据仍只记录。
    pub rate_limit: Option<i64>,
    pub note: Option<String>,
    /// 所属模型分组；`None` = 未归组。
    pub group_id: Option<i64>,
    /// 该渠道同时在途请求数上限；`None` = 沿用环境变量（嵌入 `EMBED_MAX_CONCURRENCY`）或不限。
    pub max_concurrency: Option<i64>,
    // embed 专属
    pub dimensions: Option<i64>,
    pub max_batch_size: Option<i64>,
    pub max_batch_chars: Option<i64>,
    pub max_input_chars: Option<i64>,
    pub input_overlap_chars: Option<i64>,
    // rerank(API) 专属
    pub top_n: Option<i64>,
    pub min_score: Option<f64>,
    // chat 三类专属
    pub tpm_limit: Option<i64>,
    pub max_candidates: Option<i64>,
    pub output_top_k: Option<i64>,
    pub snippet_chars: Option<i64>,
    pub num_rewrites: Option<i64>,
    pub api_key_last4: String,
    pub last_used_at: Option<DateTime<Utc>>,
    pub created_at: Option<DateTime<Utc>>,
    pub updated_at: Option<DateTime<Utc>>,
}

/// 新增凭据；默认值与 Python 一致（status=active、priority=100、timeout_seconds=30）。
#[derive(Debug, Clone, Default, Deserialize)]
pub struct CredentialCreate {
    pub kind: String,
    pub name: String,
    pub api_key: String,
    pub provider: Option<String>,
    pub status: Option<String>,
    pub priority: Option<i64>,
    /// 检索优先级；`None` 或 `Some(0)` = 与 `priority` 相同（不单独设置）。
    pub query_priority: Option<i64>,
    /// 用途（`CHANNEL_PURPOSES` 之一）；`None` = `all`。
    pub purpose: Option<String>,
    pub endpoint: Option<String>,
    pub model: Option<String>,
    pub timeout_seconds: Option<i64>,
    pub rate_limit: Option<i64>,
    pub note: Option<String>,
    /// 所属分组。更新时 `Some(0)` 表示移出分组（置空），`None` 表示不改。
    pub group_id: Option<i64>,
    pub max_concurrency: Option<i64>,
    pub dimensions: Option<i64>,
    pub max_batch_size: Option<i64>,
    pub max_batch_chars: Option<i64>,
    pub max_input_chars: Option<i64>,
    pub input_overlap_chars: Option<i64>,
    pub top_n: Option<i64>,
    pub min_score: Option<f64>,
    pub tpm_limit: Option<i64>,
    pub max_candidates: Option<i64>,
    pub output_top_k: Option<i64>,
    pub snippet_chars: Option<i64>,
    pub num_rewrites: Option<i64>,
}

/// 部分更新 / 复制覆盖：字段为 `None` 表示不改（复制时表示继承源行）。
/// `api_key` 非空时同步刷新 `api_key_hash`。
#[derive(Debug, Clone, Default, Deserialize)]
pub struct CredentialPatch {
    pub kind: Option<String>,
    pub name: Option<String>,
    pub api_key: Option<String>,
    pub provider: Option<String>,
    pub status: Option<String>,
    pub priority: Option<i64>,
    /// 检索优先级：`Some(0)` = 清空（回到与 `priority` 相同），`None` = 不改。
    pub query_priority: Option<i64>,
    /// 用途（`CHANNEL_PURPOSES` 之一）；`None` = 不改。
    pub purpose: Option<String>,
    pub endpoint: Option<String>,
    pub model: Option<String>,
    pub timeout_seconds: Option<i64>,
    pub rate_limit: Option<i64>,
    pub note: Option<String>,
    /// 所属分组。更新时 `Some(0)` 表示移出分组（置空），`None` 表示不改。
    pub group_id: Option<i64>,
    pub max_concurrency: Option<i64>,
    pub dimensions: Option<i64>,
    pub max_batch_size: Option<i64>,
    pub max_batch_chars: Option<i64>,
    pub max_input_chars: Option<i64>,
    pub input_overlap_chars: Option<i64>,
    pub top_n: Option<i64>,
    pub min_score: Option<f64>,
    pub tpm_limit: Option<i64>,
    pub max_candidates: Option<i64>,
    pub output_top_k: Option<i64>,
    pub snippet_chars: Option<i64>,
    pub num_rewrites: Option<i64>,
}

/// 运行时解析出的一条生效凭据（含明文 key，只在进程内流转，禁止写日志）。
#[derive(Debug, Clone, Default)]
pub struct ActiveCredential {
    pub id: i64,
    pub kind: String,
    pub provider: Option<String>,
    pub name: String,
    pub api_key: String,
    pub endpoint: Option<String>,
    pub model: Option<String>,
    pub priority: i64,
    /// 检索优先级；`None` = 与 `priority` 相同。只有嵌入渠道池使用。
    pub query_priority: Option<i64>,
    /// 用途（`CHANNEL_PURPOSES` 之一；空串 = `all`）。只有嵌入渠道池使用。
    pub purpose: String,
    pub timeout_seconds: i64,
    pub rate_limit: Option<i64>,
    pub max_concurrency: Option<i64>,
    pub group_id: Option<i64>,
    pub dimensions: Option<i64>,
    pub max_batch_size: Option<i64>,
    pub max_batch_chars: Option<i64>,
    pub max_input_chars: Option<i64>,
    pub input_overlap_chars: Option<i64>,
    pub top_n: Option<i64>,
    pub min_score: Option<f64>,
    pub tpm_limit: Option<i64>,
    pub max_candidates: Option<i64>,
    pub output_top_k: Option<i64>,
    pub snippet_chars: Option<i64>,
    pub num_rewrites: Option<i64>,
}

/// 模型分组（管理面视图）。
///
/// 组级字段决定「结果」，必须整组一致：嵌入的维度、长文本切段参数、查询指令；重排的 `top_n`、`min_score`。
/// 渠道级字段（凭据行上）决定「怎么调用」：接口地址、模型名、密钥、超时与各项限制。
#[derive(Debug, Clone, Serialize)]
pub struct ModelGroupRecord {
    pub id: i64,
    /// `GROUP_KINDS` 之一；创建后不可改。
    pub kind: String,
    pub name: String,
    /// 模型类标识（逻辑模型名，如 `Qwen3-Embedding-0.6B`）：决定默认查询指令 / 重排指令与结果缓存键。
    /// 组内各渠道实际调用时用各自凭据上的 `model`（如 `Qwen/Qwen3-Embedding-0.6B`）。
    pub model: String,
    /// `active` | `disabled`；同一 kind 最多一个 `active`（数据库部分唯一索引兜底）。
    pub status: String,
    // embed 专属（组内一致）
    pub dimensions: Option<i64>,
    pub max_input_chars: Option<i64>,
    pub input_overlap_chars: Option<i64>,
    /// 查询侧指令；空 = 按 `model` 推导默认值（Qwen3-Embedding 系列有默认指令）。
    pub query_instruction: Option<String>,
    // rerank 专属（组内一致）
    pub top_n: Option<i64>,
    pub min_score: Option<f64>,
    pub note: Option<String>,
    /// 归属本组的渠道数 / 其中 status='active' 的渠道数。
    pub channel_count: i64,
    pub active_channel_count: i64,
    pub created_at: Option<DateTime<Utc>>,
    pub updated_at: Option<DateTime<Utc>>,
}

/// 新建分组；`status` 默认 `disabled`（建好、加完渠道再启用）。
#[derive(Debug, Clone, Default, Deserialize)]
pub struct ModelGroupCreate {
    pub kind: String,
    pub name: String,
    pub model: String,
    pub status: Option<String>,
    pub dimensions: Option<i64>,
    pub max_input_chars: Option<i64>,
    pub input_overlap_chars: Option<i64>,
    pub query_instruction: Option<String>,
    pub top_n: Option<i64>,
    pub min_score: Option<f64>,
    pub note: Option<String>,
}

/// 分组部分更新：`None` 表示不改；`kind` 不可改。`status` 改为 `active` 时与启用同义
/// （同一事务内停用同 kind 的其它分组）。
#[derive(Debug, Clone, Default, Deserialize)]
pub struct ModelGroupPatch {
    pub name: Option<String>,
    pub model: Option<String>,
    pub status: Option<String>,
    pub dimensions: Option<i64>,
    pub max_input_chars: Option<i64>,
    pub input_overlap_chars: Option<i64>,
    pub query_instruction: Option<String>,
    pub top_n: Option<i64>,
    pub min_score: Option<f64>,
    pub note: Option<String>,
}

/// 运行时解析出的生效分组：组级参数 + 组内可用渠道（含明文 key，禁止写日志）。
#[derive(Debug, Clone, Default)]
pub struct ActiveGroup {
    pub id: i64,
    pub kind: String,
    pub name: String,
    pub model: String,
    pub dimensions: Option<i64>,
    pub max_input_chars: Option<i64>,
    pub input_overlap_chars: Option<i64>,
    pub query_instruction: Option<String>,
    pub top_n: Option<i64>,
    pub min_score: Option<f64>,
    /// status='active' 且 endpoint、model 都非空的渠道，按 priority、id 升序。可能为空（由调用方报错）。
    pub channels: Vec<ActiveCredential>,
}

/// 分组渠道的运行时统计（进程内、自上次热加载起），供 `GET /admin/model-groups/runtime` 与面板展示。
#[derive(Debug, Clone, Default, Serialize)]
pub struct ChannelRuntimeStats {
    pub credential_id: i64,
    pub kind: String,
    pub group_id: i64,
    pub name: String,
    /// HTTP 尝试次数（含失败与重试）。
    pub requests: u64,
    pub successes: u64,
    /// 429 次数。
    pub rate_limited: u64,
    /// 429 以外的失败次数（5xx、超时、连接失败、鉴权失败、响应格式错误）。
    pub failures: u64,
    /// 当前在途请求数。
    pub in_flight: u64,
    /// 冷却剩余秒数；0 = 可用。
    pub cooldown_seconds: f64,
    /// 成功响应里累计的 token 数。
    pub tokens: u64,
}

/// 管理面 CRUD（/admin/credentials）。冲突返回 `OceError::CredentialConflict`。
#[async_trait]
pub trait CredentialAdminStore: Send + Sync {
    /// 按 kind、priority、id 排序。
    async fn list(&self) -> OceResult<Vec<CredentialRecord>>;
    async fn create(&self, data: CredentialCreate) -> OceResult<CredentialRecord>;
    /// 不存在返回 `None`。
    async fn update(
        &self,
        credential_id: i64,
        changes: CredentialPatch,
    ) -> OceResult<Option<CredentialRecord>>;
    /// 返回是否删除了一行。
    async fn delete(&self, credential_id: i64) -> OceResult<bool>;
    /// 复制源行并覆盖 `changes` 中的非空字段；源不存在返回 `None`。
    async fn duplicate(
        &self,
        credential_id: i64,
        changes: CredentialPatch,
    ) -> OceResult<Option<CredentialRecord>>;
}

/// 管理面分组 CRUD（/admin/model-groups）。
///
/// - 同名（kind, name）冲突、或启用时违反「每种 kind 最多一个启用分组」返回 `OceError::CredentialConflict`；
/// - kind 不在 `GROUP_KINDS`、status 非法返回 `OceError::Validation`；
/// - 删除时组内还有渠道返回 `OceError::CredentialConflict`（不级联删除渠道，也不静默解绑）。
#[async_trait]
pub trait ModelGroupAdminStore: Send + Sync {
    /// 按 kind、id 排序，含渠道计数。
    async fn list_groups(&self) -> OceResult<Vec<ModelGroupRecord>>;
    async fn create_group(&self, data: ModelGroupCreate) -> OceResult<ModelGroupRecord>;
    /// 不存在返回 `None`。
    async fn update_group(
        &self,
        group_id: i64,
        changes: ModelGroupPatch,
    ) -> OceResult<Option<ModelGroupRecord>>;
    /// 返回是否删除了一行。
    async fn delete_group(&self, group_id: i64) -> OceResult<bool>;
    /// 启用分组：同一事务内把同 kind 的其它分组置为 `disabled`；不存在返回 `None`。
    async fn activate_group(&self, group_id: i64) -> OceResult<Option<ModelGroupRecord>>;
}

/// 运行时解析。
#[async_trait]
pub trait CredentialResolver: Send + Sync {
    /// 单条凭据模式：取 `kind` 下 status='active'、**未归组**（group_id 为空）且 priority 最小
    /// （同 priority 取 id 最小）的一条。`require_endpoint_and_model`=true 时只考虑 endpoint 与 model 都非空的行。
    async fn resolve_active(
        &self,
        kind: &str,
        require_endpoint_and_model: bool,
    ) -> OceResult<Option<ActiveCredential>>;

    /// 分组模式：`kind` 下 status='active' 的分组及其可用渠道；没有启用分组返回 `None`。
    /// 调用方优先用它，返回 `None` 时再走 [`Self::resolve_active`]。
    async fn resolve_active_group(&self, kind: &str) -> OceResult<Option<ActiveGroup>> {
        let _ = kind;
        Ok(None)
    }
}

/// 日志与响应只暴露末 4 位。
pub fn api_key_last4(api_key: &str) -> String {
    let chars: Vec<char> = api_key.chars().collect();
    chars[chars.len().saturating_sub(4)..].iter().collect()
}
