//! Bearer 鉴权（对应 Python `oce.auth`）。数据面校验 `api_key`，运维面校验 `effective_admin_key()`。

use axum::extract::{Request, State};
use axum::http::{HeaderMap, header};
use axum::middleware::Next;
use axum::response::Response;
use subtle::ConstantTimeEq;

use crate::AppState;
use crate::errors::ApiError;

/// 从 `Authorization: Bearer <key>` 取出 key；前缀大小写敏感。
pub fn extract_bearer(headers: &HeaderMap) -> Result<&str, ApiError> {
    let Some(value) = headers.get(header::AUTHORIZATION) else {
        return Err(ApiError::Unauthorized("You didn't provide an API key."));
    };
    value
        .to_str()
        .ok()
        .and_then(|text| text.strip_prefix("Bearer "))
        .ok_or(ApiError::Unauthorized(
            "Invalid API key format. Expected 'Bearer <key>'",
        ))
}

/// 常量时间比较，避免通过响应时间逐字节猜 key。
pub fn keys_match(provided: &str, expected: &str) -> bool {
    provided.as_bytes().ct_eq(expected.as_bytes()).into()
}

pub async fn require_api_key(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Result<Response, ApiError> {
    let key = extract_bearer(request.headers())?;
    if !keys_match(key, &state.settings.api_key) {
        return Err(ApiError::Unauthorized("Invalid API key provided"));
    }
    Ok(next.run(request).await)
}

pub async fn require_admin_key(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Result<Response, ApiError> {
    let key = extract_bearer(request.headers())?;
    if !keys_match(key, state.settings.effective_admin_key()) {
        return Err(ApiError::Unauthorized("Invalid admin key provided"));
    }
    Ok(next.run(request).await)
}
