//! 模型凭据（对应 Python `application/credential_admin.py` 与 `model_credentials` 表）。
//!
//! 一行 = 一个 (kind, 账号) 通道；kind ∈ embed | rerank | llm_rerank | query_rewrite | intent。
//! 唯一约束 (kind, model, api_key_hash)。embed/rerank 的 endpoint 存完整 URL，
//! chat 三类（llm_rerank/query_rewrite/intent）存 base_url（/v1）。

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::errors::OceResult;

pub const CREDENTIAL_KINDS: [&str; 5] =
    ["embed", "rerank", "llm_rerank", "query_rewrite", "intent"];

/// 管理面视图：不含明文 key，只暴露末 4 位。
#[derive(Debug, Clone, Serialize)]
pub struct CredentialRecord {
    pub id: i64,
    pub kind: String,
    pub provider: Option<String>,
    pub name: String,
    pub status: String,
    pub priority: i64,
    pub endpoint: Option<String>,
    pub model: Option<String>,
    pub timeout_seconds: i64,
    pub rate_limit: Option<i64>,
    pub note: Option<String>,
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
    pub endpoint: Option<String>,
    pub model: Option<String>,
    pub timeout_seconds: Option<i64>,
    pub rate_limit: Option<i64>,
    pub note: Option<String>,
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
    pub endpoint: Option<String>,
    pub model: Option<String>,
    pub timeout_seconds: Option<i64>,
    pub rate_limit: Option<i64>,
    pub note: Option<String>,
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
#[derive(Debug, Clone)]
pub struct ActiveCredential {
    pub id: i64,
    pub kind: String,
    pub provider: Option<String>,
    pub api_key: String,
    pub endpoint: Option<String>,
    pub model: Option<String>,
    pub timeout_seconds: i64,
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

/// 运行时解析：取 `kind` 下 status='active' 且 priority 最小（同 priority 取 id 最小）的一条。
/// `require_endpoint_and_model`=true 时只考虑 endpoint 与 model 都非空的行。
#[async_trait]
pub trait CredentialResolver: Send + Sync {
    async fn resolve_active(
        &self,
        kind: &str,
        require_endpoint_and_model: bool,
    ) -> OceResult<Option<ActiveCredential>>;
}

/// 日志与响应只暴露末 4 位。
pub fn api_key_last4(api_key: &str) -> String {
    let chars: Vec<char> = api_key.chars().collect();
    chars[chars.len().saturating_sub(4)..].iter().collect()
}
