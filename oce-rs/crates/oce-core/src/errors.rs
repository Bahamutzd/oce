//! 跨层共享的错误（对应 Python `shared/errors`）。
//!
//! `code` 与 `Display` 格式 `[CODE] message` 是对外契约：API 的 `detail` 直接用它。

use std::collections::BTreeMap;

use serde_json::Value;
use thiserror::Error;

pub type OceResult<T> = Result<T, OceError>;

#[derive(Debug, Error)]
pub enum OceError {
    /// 领域不变量被破坏（例如非法 blob_name、非法行区间）。
    #[error("[DOMAIN_ERROR] {0}")]
    Domain(String),

    #[error("[INVALID_CHECKPOINT_TOKEN] Invalid checkpoint token format: {0}")]
    InvalidCheckpointToken(String),

    /// 无可用嵌入凭据或维度不匹配；API 映射为 503 + `Retry-After: 0`。
    #[error("[SERVICE_NOT_READY] {0}")]
    ServiceNotReady(String),

    /// 检索/批量上传引用的 checkpoint 链不存在；API 映射为 404。
    #[error("[NEEDS_RESET] {0}")]
    NeedsReset(String),

    /// 新增/复制凭据命中唯一约束 (kind, model, api_key_hash)；API 映射为 409。
    #[error("[CREDENTIAL_CONFLICT] {0}")]
    CredentialConflict(String),

    /// 检索必须声明工作集：提供 checkpoint_id 或 added_blobs；API 映射为 400。
    #[error("[SCOPE_REQUIRED] {0}")]
    ScopeRequired(String),

    /// 参数或状态不允许该操作（API 映射为 409）。
    #[error("[CONFLICT] {0}")]
    Conflict(String),

    /// 资源不存在（API 映射为 404）。
    #[error("[NOT_FOUND] {0}")]
    NotFound(String),

    /// 参数越界或未知字段（API 映射为 422）；`details` 原样进响应。
    #[error("[VALIDATION_ERROR] {message}")]
    Validation {
        message: String,
        code: String,
        details: BTreeMap<String, Value>,
    },

    /// 基础设施故障：数据库、向量库、队列、外部模型服务等。
    #[error("[INFRASTRUCTURE_ERROR] {0}")]
    Infrastructure(String),
}

impl OceError {
    pub fn domain(message: impl Into<String>) -> Self {
        Self::Domain(message.into())
    }

    pub fn infra(message: impl std::fmt::Display) -> Self {
        Self::Infrastructure(message.to_string())
    }

    /// 稳定的错误码，等同 Python `OCEError.code`。
    pub fn code(&self) -> &str {
        match self {
            Self::Domain(_) => "DOMAIN_ERROR",
            Self::InvalidCheckpointToken(_) => "INVALID_CHECKPOINT_TOKEN",
            Self::ServiceNotReady(_) => "SERVICE_NOT_READY",
            Self::NeedsReset(_) => "NEEDS_RESET",
            Self::CredentialConflict(_) => "CREDENTIAL_CONFLICT",
            Self::ScopeRequired(_) => "SCOPE_REQUIRED",
            Self::Conflict(_) => "CONFLICT",
            Self::NotFound(_) => "NOT_FOUND",
            Self::Validation { code, .. } => code,
            Self::Infrastructure(_) => "INFRASTRUCTURE_ERROR",
        }
    }
}
