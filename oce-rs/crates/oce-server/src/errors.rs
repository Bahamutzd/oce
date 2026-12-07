//! 错误到 HTTP 响应的映射（对应 Python `router.py` 的 `HTTPException` 转换与 FastAPI 校验错误格式）。

use axum::Json;
use axum::body::Bytes;
use axum::extract::{FromRequest, Request};
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use oce_core::OceError;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value, json};

/// 请求校验的一条错误，序列化为 FastAPI 的 `{"type","loc","msg","input"}`。
#[derive(Debug, Clone)]
pub struct FieldError {
    pub kind: &'static str,
    pub loc: Vec<Value>,
    pub msg: String,
    pub input: Value,
}

impl FieldError {
    pub fn new(kind: &'static str, loc: Vec<Value>, msg: impl Into<String>, input: Value) -> Self {
        Self {
            kind,
            loc,
            msg: msg.into(),
            input,
        }
    }

    fn to_json(&self) -> Value {
        json!({"type": self.kind, "loc": self.loc, "msg": self.msg, "input": self.input})
    }
}

#[derive(Debug)]
pub enum ApiError {
    Oce(OceError),
    Unauthorized(&'static str),
    /// 请求体/查询参数校验失败，422 + 列表形式的 detail。
    Validation(Vec<FieldError>),
    /// 任意状态码 + 任意 detail（如 bucket 非法的字符串 detail）。
    Detail(StatusCode, Value),
}

impl From<OceError> for ApiError {
    fn from(err: OceError) -> Self {
        Self::Oce(err)
    }
}

pub type ApiResult<T> = Result<T, ApiError>;

impl ApiError {
    pub fn validation(err: FieldError) -> Self {
        Self::Validation(vec![err])
    }
}

fn detail_response(status: StatusCode, detail: Value) -> Response {
    (status, Json(json!({ "detail": detail }))).into_response()
}

fn oce_response(err: OceError) -> Response {
    let display = err.to_string();
    match err {
        OceError::ServiceNotReady(_) => {
            let mut response = detail_response(StatusCode::SERVICE_UNAVAILABLE, json!(display));
            response
                .headers_mut()
                .insert(header::RETRY_AFTER, HeaderValue::from_static("0"));
            response
        }
        OceError::InvalidCheckpointToken(_) | OceError::ScopeRequired(_) => {
            detail_response(StatusCode::BAD_REQUEST, json!(display))
        }
        OceError::NeedsReset(_) => detail_response(StatusCode::NOT_FOUND, json!(display)),
        OceError::CredentialConflict(_) => detail_response(StatusCode::CONFLICT, json!(display)),
        // 路由层自己抛出的 Conflict/NotFound 在 Python 里是不带错误码前缀的纯文案。
        OceError::Conflict(msg) => detail_response(StatusCode::CONFLICT, json!(msg)),
        OceError::NotFound(msg) => detail_response(StatusCode::NOT_FOUND, json!(msg)),
        OceError::Validation {
            message,
            code,
            details,
        } => {
            let mut body = Map::new();
            body.insert("message".into(), Value::String(message));
            body.insert("code".into(), Value::String(code));
            body.extend(details);
            detail_response(StatusCode::UNPROCESSABLE_ENTITY, Value::Object(body))
        }
        other => {
            // 细节只进日志，不回显给客户端。
            tracing::error!(error = %other, "unhandled error");
            internal_error()
        }
    }
}

fn internal_error() -> Response {
    detail_response(
        StatusCode::INTERNAL_SERVER_ERROR,
        json!("Internal Server Error"),
    )
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        match self {
            Self::Oce(err) => oce_response(err),
            Self::Unauthorized(message) => detail_response(
                StatusCode::UNAUTHORIZED,
                json!({"error": {
                    "message": message,
                    "type": "invalid_request_error",
                    "param": null,
                    "code": "invalid_api_key",
                }}),
            ),
            Self::Validation(errors) => detail_response(
                StatusCode::UNPROCESSABLE_ENTITY,
                Value::Array(errors.iter().map(FieldError::to_json).collect()),
            ),
            Self::Detail(status, detail) => detail_response(status, detail),
        }
    }
}

pub async fn not_found() -> Response {
    detail_response(StatusCode::NOT_FOUND, json!("Not Found"))
}

pub async fn method_not_allowed() -> Response {
    detail_response(StatusCode::METHOD_NOT_ALLOWED, json!("Method Not Allowed"))
}

/// 请求体在 serde 反序列化之外的额外校验（`min_length` 等），对应 pydantic `Field(min_length=1)`。
pub trait Validate {
    fn validate(&self, errors: &mut Vec<FieldError>);
}

pub fn too_short(loc: Vec<Value>, input: &str) -> FieldError {
    FieldError::new(
        "string_too_short",
        loc,
        "String should have at least 1 character",
        Value::String(input.to_string()),
    )
}

/// 自定义 JSON extractor：解析/校验失败时返回 FastAPI 风格 422，而不是 axum 默认的纯文本。
pub struct ApiJson<T>(pub T);

impl<S, T> FromRequest<S> for ApiJson<T>
where
    S: Send + Sync,
    T: DeserializeOwned + Validate,
{
    type Rejection = ApiError;

    async fn from_request(req: Request, state: &S) -> Result<Self, Self::Rejection> {
        let body = Bytes::from_request(req, state).await.map_err(|err| {
            ApiError::validation(FieldError::new(
                "value_error",
                vec!["body".into()],
                err.to_string(),
                Value::Null,
            ))
        })?;
        if body.iter().all(u8::is_ascii_whitespace) {
            return Err(ApiError::validation(FieldError::new(
                "missing",
                vec!["body".into()],
                "Field required",
                Value::Null,
            )));
        }
        let value: Value = serde_json::from_slice(&body).map_err(|err| {
            ApiError::validation(FieldError::new(
                "json_invalid",
                vec!["body".into(), err.column().into()],
                "JSON decode error",
                Value::Null,
            ))
        })?;
        let parsed: T = serde_json::from_value(value.clone())
            .map_err(|err| ApiError::validation(serde_error_to_field(&err, &value)))?;
        let mut errors = Vec::new();
        parsed.validate(&mut errors);
        if errors.is_empty() {
            Ok(Self(parsed))
        } else {
            Err(ApiError::Validation(errors))
        }
    }
}

/// serde 错误没有结构化位置，只能从文案里识别缺失字段；其余归为 `body` 级类型错误。
fn serde_error_to_field(err: &serde_json::Error, input: &Value) -> FieldError {
    let text = err.to_string();
    if let Some(rest) = text.strip_prefix("missing field `") {
        if let Some(name) = rest.split('`').next() {
            return FieldError::new(
                "missing",
                vec!["body".into(), name.into()],
                "Field required",
                input.clone(),
            );
        }
    }
    FieldError::new("value_error", vec!["body".into()], text, input.clone())
}
