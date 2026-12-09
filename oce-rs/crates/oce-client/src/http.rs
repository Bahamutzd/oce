//! 对应 Python `http.py`：ACE 兼容的 OCE 公共端点（find-missing / batch-upload / agents/blob-status /
//! checkpoint-blobs / agents/codebase-retrieval）的同步 HTTP 适配器。请求体与响应解析、`OceApiError` 文本都与 Python 一致。
//!
//! 与 Python 的差别：超时可配置（默认 300 秒，Python 固定 60 秒）；连接失败等传输层错误返回
//! [`ClientError::Transport`]（Python 会直接抛 httpx 异常栈）。

use std::time::{Duration, Instant};

use serde::Serialize;
use serde_json::{Value, json};

use crate::defaults::{DEFAULT_API_KEY, DEFAULT_API_URL};
use crate::error::{ClientError, ClientResult};
use crate::models::{
    BlobStatusResult, BlobUpload, CheckpointResult, MissingResult, RetrievalResult, UploadResult,
};
use crate::ports::BlobApi;
use crate::util::py_value_str;

/// Python `OceHttpClient` 的默认单请求超时是 60 秒；Rust 版默认 300 秒（见 `OCE_HTTP_TIMEOUT`）。
pub const DEFAULT_HTTP_TIMEOUT: Duration = Duration::from_secs(300);

/// 响应体读取上限：检索结果与名单都远小于此，只是防止异常服务把内存撑爆。
const MAX_RESPONSE_BYTES: u64 = 256 * 1024 * 1024;

#[derive(Serialize)]
struct BlobBody<'a> {
    path: &'a str,
    content: &'a str,
}

#[derive(Serialize)]
struct BatchUploadBody<'a> {
    blobs: Vec<BlobBody<'a>>,
}

/// Python `OceHttpClient`：ACE 兼容端点的同步适配器。
pub struct OceHttpClient {
    pub api_url: String,
    agent: ureq::Agent,
    authorization: String,
    user_agent: String,
}

impl OceHttpClient {
    pub fn new(api_url: &str, api_key: &str, timeout: Duration) -> Self {
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .timeout_global(Some(timeout))
            // 4xx/5xx 由 `_post` 自己按 Python 的格式解析，不当作传输错误。
            .http_status_as_error(false)
            .build()
            .into();
        Self {
            api_url: api_url.trim_end_matches('/').to_string(),
            agent,
            authorization: format!("Bearer {api_key}"),
            user_agent: format!("oce-client/{}", crate::VERSION),
        }
    }

    /// 使用默认服务地址、默认密钥与默认超时（对应 Python 的无参构造）。
    pub fn with_defaults() -> Self {
        Self::new(DEFAULT_API_URL, DEFAULT_API_KEY, DEFAULT_HTTP_TIMEOUT)
    }

    fn post_text(&self, endpoint: &str, body: String) -> ClientResult<Value> {
        let url = format!("{}/{}", self.api_url, endpoint);
        let mut response = self
            .agent
            .post(&url)
            .header("Authorization", &self.authorization)
            .header("Content-Type", "application/json")
            .header("User-Agent", &self.user_agent)
            .send(body.as_bytes())
            .map_err(|error| ClientError::Transport(format!("request to {url} failed: {error}")))?;
        let status = response.status().as_u16();
        let text = response
            .body_mut()
            .with_config()
            .limit(MAX_RESPONSE_BYTES)
            .read_to_string()
            .map_err(|error| {
                ClientError::Transport(format!("reading response from {url} failed: {error}"))
            })?;
        if status >= 400 {
            // Python: `str(response.json().get("detail", response.text))`，解析失败则用原文。
            let detail = match serde_json::from_str::<Value>(&text) {
                Ok(Value::Object(map)) => match map.get("detail") {
                    Some(value) => py_value_str(value),
                    None => text,
                },
                _ => text,
            };
            return Err(ClientError::Api {
                status_code: status,
                detail,
            });
        }
        match serde_json::from_str::<Value>(&text) {
            Ok(value @ Value::Object(_)) => Ok(value),
            Ok(_) => Err(ClientError::Api {
                status_code: status,
                detail: "response must be a JSON object".to_string(),
            }),
            Err(error) => Err(ClientError::Value(format!(
                "invalid JSON in response from {url}: {error}"
            ))),
        }
    }

    fn post(&self, endpoint: &str, payload: &Value) -> ClientResult<Value> {
        let body = serde_json::to_string(payload)
            .map_err(|error| ClientError::Value(format!("cannot encode request: {error}")))?;
        self.post_text(endpoint, body)
    }

    /// Python `_blobs_payload`。
    fn blobs_payload(checkpoint_id: Option<&str>, added: &[String], deleted: &[String]) -> Value {
        json!({
            "checkpoint_id": checkpoint_id.unwrap_or(""),
            "added_blobs": added,
            "deleted_blobs": deleted,
        })
    }
}

fn string_list(data: &Value, key: &str) -> Vec<String> {
    match data.get(key) {
        Some(Value::Array(items)) => items
            .iter()
            .map(|item| match item {
                Value::String(text) => text.clone(),
                other => py_value_str(other),
            })
            .collect(),
        _ => Vec::new(),
    }
}

impl BlobApi for OceHttpClient {
    fn find_missing(&self, blob_names: &[String]) -> ClientResult<MissingResult> {
        let data = self.post("find-missing", &json!({"mem_object_names": blob_names}))?;
        Ok(MissingResult {
            unknown_blob_names: string_list(&data, "unknown_memory_names"),
            nonindexed_blob_names: string_list(&data, "nonindexed_blob_names"),
        })
    }

    fn batch_upload(&self, blobs: &[BlobUpload]) -> ClientResult<UploadResult> {
        let body = BatchUploadBody {
            blobs: blobs
                .iter()
                .map(|blob| BlobBody {
                    path: &blob.path,
                    content: &blob.content,
                })
                .collect(),
        };
        let text = serde_json::to_string(&body)
            .map_err(|error| ClientError::Value(format!("cannot encode request: {error}")))?;
        let data = self.post_text("batch-upload", text)?;
        Ok(UploadResult {
            blob_names: string_list(&data, "blob_names"),
        })
    }

    fn blob_status(
        &self,
        blob_names: &[String],
        checkpoint_id: Option<&str>,
    ) -> ClientResult<BlobStatusResult> {
        let data = self.post(
            "agents/blob-status",
            &json!({"blobs": Self::blobs_payload(checkpoint_id, blob_names, &[])}),
        )?;
        Ok(BlobStatusResult {
            unknown_blob_names: string_list(&data, "unknown_blob_names"),
            nonindexed_blob_names: string_list(&data, "nonindexed_blob_names"),
            checkpoint_not_found: data.get("checkpoint_not_found").is_some_and(python_truthy),
        })
    }

    fn checkpoint(
        &self,
        checkpoint_id: Option<&str>,
        added_blobs: &[String],
        deleted_blobs: &[String],
    ) -> ClientResult<CheckpointResult> {
        let data = self.post(
            "checkpoint-blobs",
            &json!({"blobs": Self::blobs_payload(checkpoint_id, added_blobs, deleted_blobs)}),
        )?;
        match data.get("new_checkpoint_id") {
            Some(value) => Ok(CheckpointResult {
                new_checkpoint_id: py_value_str(value),
            }),
            None => Err(ClientError::Value(
                "'new_checkpoint_id' missing from checkpoint-blobs response".to_string(),
            )),
        }
    }

    fn retrieve(
        &self,
        query: &str,
        checkpoint_id: Option<&str>,
        added_blobs: &[String],
        deleted_blobs: &[String],
    ) -> ClientResult<RetrievalResult> {
        let started = Instant::now();
        let data = self.post(
            "agents/codebase-retrieval",
            &json!({
                "information_request": query,
                "blobs": Self::blobs_payload(checkpoint_id, added_blobs, deleted_blobs),
                "chat_history": [],
            }),
        )?;
        let elapsed_ms = started.elapsed().as_millis() as i64;
        let formatted = match data.get("formatted_retrieval") {
            Some(value) => py_value_str(value),
            None => String::new(),
        };
        Ok(RetrievalResult {
            formatted_retrieval: formatted,
            elapsed_ms,
        })
    }
}

/// Python `bool(value)`。
fn python_truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(flag) => *flag,
        Value::Number(number) => number.as_f64().is_some_and(|n| n != 0.0),
        Value::String(text) => !text.is_empty(),
        Value::Array(items) => !items.is_empty(),
        Value::Object(map) => !map.is_empty(),
    }
}
