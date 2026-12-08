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
        parse_body(&body).map(Self)
    }
}

/// 解析并校验请求体（与 axum 无关，便于测试）。
///
/// 先构造 `Value`（保证 JSON 语法错误与 lax 输入语义不变），成功路径**按值消费**它，
/// 让 `String` 所有权直接移进 DTO，避免 `&Value` 反序列化把 content/路径/blob 名整份复制。
/// 失败时 `Value` 已被消耗，错误映射需要出错字段的原值，所以从原始 body 重新解析一份 DOM（冷路径）。
pub(crate) fn parse_body<T>(body: &[u8]) -> Result<T, ApiError>
where
    T: DeserializeOwned + Validate,
{
    let value: Value = serde_json::from_slice(body).map_err(|err| {
        ApiError::validation(FieldError::new(
            "json_invalid",
            vec!["body".into(), err.column().into()],
            "JSON decode error",
            Value::Null,
        ))
    })?;
    let parsed: T = match serde_path_to_error::deserialize(value) {
        Ok(parsed) => parsed,
        Err(err) => {
            // 同一份字节刚解析成功过，这里不会失败；兜底用 Null 也不会泄露任何内容。
            let root: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
            return Err(ApiError::validation(serde_error_to_field(&err, &root)));
        }
    };
    let mut errors = Vec::new();
    parsed.validate(&mut errors);
    if errors.is_empty() {
        Ok(parsed)
    } else {
        Err(ApiError::Validation(errors))
    }
}

/// 按字段路径把 serde 错误转成 FastAPI 风格的单条错误。
///
/// `input` 只回显出错字段自己的值（与 pydantic 一致），并对敏感字段脱敏，
/// 绝不能把整个请求体（可能含 `api_key`）放进响应。
fn serde_error_to_field(
    err: &serde_path_to_error::Error<serde_json::Error>,
    root: &Value,
) -> FieldError {
    use serde_path_to_error::Segment;
    let mut loc: Vec<Value> = vec!["body".into()];
    let mut target = Some(root);
    let mut sensitive = false;
    for segment in err.path().iter() {
        match segment {
            Segment::Map { key } => {
                sensitive |= is_sensitive_key(key);
                loc.push(key.as_str().into());
                target = target.and_then(|v| v.get(key.as_str()));
            }
            Segment::Seq { index } => {
                loc.push((*index).into());
                target = target.and_then(|v| v.get(*index));
            }
            Segment::Enum { .. } | Segment::Unknown => {}
        }
    }
    let text = err.inner().to_string();
    let input_of = |value: Option<&Value>| -> Value {
        match value {
            _ if sensitive => Value::String(REDACTED.into()),
            Some(v) => redact(v),
            None => Value::Null,
        }
    };
    // serde 的缺失字段错误指向父对象：loc 补上字段名，input 为（脱敏后的）父对象。
    if let Some(rest) = text.strip_prefix("missing field `") {
        if let Some(name) = rest.split('`').next() {
            loc.push(name.into());
            return FieldError::new("missing", loc, "Field required", input_of(target));
        }
    }
    let input = input_of(target);
    let is_string = matches!(target, Some(Value::String(_)));
    let (kind, msg) = if text.starts_with("Input should be a valid integer") {
        (if is_string { "int_parsing" } else { "int_type" }, text)
    } else if text.starts_with("Input should be a valid number") {
        (
            if is_string {
                "float_parsing"
            } else {
                "float_type"
            },
            text,
        )
    } else if text.starts_with("Input should be a valid boolean") {
        (
            if is_string {
                "bool_parsing"
            } else {
                "bool_type"
            },
            text,
        )
    } else if text.starts_with("invalid type: ") && text.contains("expected a string") {
        ("string_type", "Input should be a valid string".to_string())
    } else if text.starts_with("unknown variant") {
        ("enum", "Input should be a valid enum value".to_string())
    } else if text.starts_with("invalid type: ") && text.contains("expected a sequence") {
        ("list_type", "Input should be a valid list".to_string())
    } else if text.starts_with("invalid type: ") && text.contains("expected struct") {
        (
            "model_attributes_type",
            "Input should be a valid dictionary or object".to_string(),
        )
    } else {
        // 其余文案可能夹带输入原值（如 invalid type: string "..."），只给通用描述。
        ("value_error", "Input is invalid".to_string())
    };
    FieldError::new(kind, loc, msg, input)
}

const REDACTED: &str = "***";

fn is_sensitive_key(key: &str) -> bool {
    let key = key.to_ascii_lowercase();
    ["api_key", "token", "secret", "password", "authorization"]
        .iter()
        .any(|needle| key.contains(needle))
}

/// 递归脱敏：敏感键的值整体替换为 `***`。
fn redact(value: &Value) -> Value {
    match value {
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(k, v)| {
                    let v = if is_sensitive_key(k) {
                        Value::String(REDACTED.into())
                    } else {
                        redact(v)
                    };
                    (k.clone(), v)
                })
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.iter().map(redact).collect()),
        other => other.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dto::{
        BatchUploadRequest, CodebaseRetrievalRequest, CredentialCreateRequest, FindMissingRequest,
    };

    /// 改动前的实现（`&Value` 反序列化），作为 422 响应逐字节比对的参照。
    fn parse_body_old<T: DeserializeOwned + Validate>(body: &[u8]) -> Result<T, ApiError> {
        let value: Value = serde_json::from_slice(body).map_err(|err| {
            ApiError::validation(FieldError::new(
                "json_invalid",
                vec!["body".into(), err.column().into()],
                "JSON decode error",
                Value::Null,
            ))
        })?;
        let parsed: T = serde_path_to_error::deserialize(&value)
            .map_err(|err| ApiError::validation(serde_error_to_field(&err, &value)))?;
        let mut errors = Vec::new();
        parsed.validate(&mut errors);
        if errors.is_empty() {
            Ok(parsed)
        } else {
            Err(ApiError::Validation(errors))
        }
    }

    fn err_json(result: Result<impl std::fmt::Debug, ApiError>) -> Value {
        match result {
            Err(ApiError::Validation(errors)) => {
                Value::Array(errors.iter().map(FieldError::to_json).collect())
            }
            other => panic!("期望校验错误，得到 {other:?}"),
        }
    }

    fn assert_same<T: DeserializeOwned + Validate + std::fmt::Debug>(body: &str) -> Value {
        let old = err_json(parse_body_old::<T>(body.as_bytes()));
        let new = err_json(parse_body::<T>(body.as_bytes()));
        assert_eq!(old, new, "body={body}");
        new
    }

    #[test]
    fn error_responses_unchanged() {
        let long = "x".repeat(5000);
        let cases_find = [
            r#"{"mem_object_names": "abc"}"#,
            r#"{"mem_object_names": ["a", 3, "c"]}"#,
            r#"{"mem_object_names": null}"#,
            r#"[1,2]"#,
            r#"{"mem_object_names": [["a"]]}"#,
        ];
        for body in cases_find {
            assert_same::<FindMissingRequest>(body);
        }
        for body in [
            r#"{"blobs": [{"path": "a"}]}"#,
            r#"{"blobs": [{"path": "a", "content": 1}]}"#,
            r#"{"blobs": [{"path": "", "content": "c"}]}"#,
            r#"{"blobs": {"x": 1}}"#,
            r#"{"blobs": [{"path": "a", "content": "c"}, null]}"#,
            r#"{"checkpoint_id": 5}"#,
        ] {
            assert_same::<BatchUploadRequest>(body);
        }
        for body in [
            r#"{}"#,
            r#"{"information_request": null}"#,
            r#"{"information_request": "q", "blobs": {"added_blobs": ["a", 1]}}"#,
            r#"{"information_request": "q", "blobs": {"deleted_blobs": "zz"}}"#,
            r#"{"information_request": "", "blobs": null}"#,
            &format!(
                r#"{{"information_request": "q", "blobs": {{"added_blobs": ["{long}", 7]}}}}"#
            ),
        ] {
            assert_same::<CodebaseRetrievalRequest>(body);
        }
        // 含敏感字段：缺 name 时 input 为脱敏父对象；api_key 类型错误时整体 ***。
        let v =
            assert_same::<CredentialCreateRequest>(r#"{"kind": "embed", "api_key": "sk-secret"}"#);
        assert!(!v.to_string().contains("sk-secret"));
        let v = assert_same::<CredentialCreateRequest>(
            r#"{"kind": "embed", "name": "n", "api_key": 12345}"#,
        );
        assert!(!v.to_string().contains("12345"));
        assert_same::<CredentialCreateRequest>(
            r#"{"kind": "nope", "name": "n", "api_key": "k", "priority": "abc"}"#,
        );
    }

    #[test]
    fn large_bodies_parse_correctly() {
        let names: Vec<String> = (0..9000).map(|i| format!("blob-{i:064}")).collect();
        let body = serde_json::json!({
            "information_request": "找出登录逻辑",
            "blobs": {"checkpoint_id": "cp", "added_blobs": names, "deleted_blobs": null},
        })
        .to_string();
        let req: CodebaseRetrievalRequest = parse_body(body.as_bytes()).expect("应解析成功");
        assert_eq!(req.blobs.added_blobs, names);
        assert!(req.blobs.deleted_blobs.is_empty());
        assert_eq!(req.blobs.checkpoint_id, "cp");

        let blobs: Vec<Value> = (0..40)
            .map(|i| serde_json::json!({"path": format!("src/f{i}.rs"), "content": format!("{i}").repeat(100_000)}))
            .collect();
        let body = serde_json::json!({"blobs": blobs}).to_string();
        assert!(body.len() > 3_000_000);
        let req: BatchUploadRequest = parse_body(body.as_bytes()).expect("应解析成功");
        assert_eq!(req.blobs.len(), 40);
        assert_eq!(req.blobs[7].content, "7".repeat(100_000));
        assert_eq!(req.blobs[7].path, "src/f7.rs");
    }
}
