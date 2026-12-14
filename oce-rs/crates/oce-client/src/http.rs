//! 对应 Python `http.py`：ACE 兼容的 OCE 公共端点（find-missing / batch-upload / agents/blob-status /
//! checkpoint-blobs / agents/codebase-retrieval）的同步 HTTP 适配器。请求体与响应解析、`OceApiError` 文本都与 Python 一致。
//!
//! 与 Python 的差别：超时可配置（默认 300 秒，Python 固定 60 秒）；连接失败等传输层错误返回
//! [`ClientError::Transport`]（Python 会直接抛 httpx 异常栈）。

use std::time::{Duration, Instant};

use serde::Serialize;
use serde_json::Value;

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

/// find-missing 请求体（字段按字典序排列，与 `json!` 在默认特性下输出的键顺序一致）。
#[derive(Serialize)]
struct FindMissingBody<'a> {
    mem_object_names: &'a [String],
}

/// `blobs` 子对象：`checkpoint_id` 缺省为空串。
#[derive(Serialize)]
struct BlobsPayload<'a> {
    added_blobs: &'a [String],
    checkpoint_id: &'a str,
    deleted_blobs: &'a [String],
}

#[derive(Serialize)]
struct BlobStatusBody<'a> {
    blobs: BlobsPayload<'a>,
}

#[derive(Serialize)]
struct CheckpointBody<'a> {
    blobs: BlobsPayload<'a>,
}

#[derive(Serialize)]
struct RetrieveBody<'a> {
    blobs: BlobsPayload<'a>,
    chat_history: [(); 0],
    information_request: &'a str,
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

    /// 借用式请求体直接序列化（不经 `Value`，不复制名单里的字符串）。
    fn post<T: Serialize>(&self, endpoint: &str, payload: &T) -> ClientResult<Value> {
        let body = serde_json::to_string(payload)
            .map_err(|error| ClientError::Value(format!("cannot encode request: {error}")))?;
        self.post_text(endpoint, body)
    }

    /// Python `_blobs_payload`。
    fn blobs_payload<'a>(
        checkpoint_id: Option<&'a str>,
        added: &'a [String],
        deleted: &'a [String],
    ) -> BlobsPayload<'a> {
        BlobsPayload {
            added_blobs: added,
            checkpoint_id: checkpoint_id.unwrap_or(""),
            deleted_blobs: deleted,
        }
    }

    /// 序列化 batch-upload 请求体：缓冲按「路径 + 内容字节数」加每个 blob 的固定开销预留容量，减少扩容。
    fn encode_batch(blobs: &[BlobUpload]) -> ClientResult<String> {
        let payload: usize = blobs
            .iter()
            .map(|blob| blob.path.len() + blob.content.len())
            .sum();
        // 每个 blob 的 `{"path":"","content":""},` 约 28 字节；转义（引号、反斜杠、控制字符）
        // 通常只增加一小部分，这里再留 1/16 余量。
        let capacity = payload + payload / 16 + blobs.len() * 32 + 16;
        let body = BatchUploadBody {
            blobs: blobs
                .iter()
                .map(|blob| BlobBody {
                    path: &blob.path,
                    content: &blob.content,
                })
                .collect(),
        };
        let mut buffer = Vec::with_capacity(capacity);
        serde_json::to_writer(&mut buffer, &body)
            .map_err(|error| ClientError::Value(format!("cannot encode request: {error}")))?;
        // serde_json 只写出合法 UTF-8。
        String::from_utf8(buffer)
            .map_err(|error| ClientError::Value(format!("cannot encode request: {error}")))
    }

    fn finish_upload(&self, body: String) -> ClientResult<UploadResult> {
        let mut data = self.post_text("batch-upload", body)?;
        Ok(UploadResult {
            blob_names: string_list(&mut data, "blob_names"),
        })
    }
}

/// 把响应里的字符串列表移出 `Value`（字符串不再复制；非字符串元素按 Python `str()` 转文本）。
fn string_list(data: &mut Value, key: &str) -> Vec<String> {
    match data.get_mut(key) {
        Some(Value::Array(items)) => std::mem::take(items)
            .into_iter()
            .map(|item| match item {
                Value::String(text) => text,
                other => py_value_str(&other),
            })
            .collect(),
        _ => Vec::new(),
    }
}

/// 把响应里的某个字段移出并按 Python `str()` 转文本（字符串直接移动，不复制）。
fn take_text(data: &mut Value, key: &str) -> Option<String> {
    data.get_mut(key).map(|value| match value {
        Value::String(text) => std::mem::take(text),
        other => py_value_str(other),
    })
}

impl BlobApi for OceHttpClient {
    fn find_missing(&self, blob_names: &[String]) -> ClientResult<MissingResult> {
        let mut data = self.post(
            "find-missing",
            &FindMissingBody {
                mem_object_names: blob_names,
            },
        )?;
        Ok(MissingResult {
            unknown_blob_names: string_list(&mut data, "unknown_memory_names"),
            nonindexed_blob_names: string_list(&mut data, "nonindexed_blob_names"),
        })
    }

    fn batch_upload(&self, blobs: &[BlobUpload]) -> ClientResult<UploadResult> {
        let text = Self::encode_batch(blobs)?;
        self.finish_upload(text)
    }

    fn batch_upload_owned(&self, blobs: Vec<BlobUpload>) -> ClientResult<UploadResult> {
        let text = Self::encode_batch(&blobs)?;
        // 请求体已经编码完成：先释放文件原文，再等待 HTTP（服务端同步嵌入时可能很久）。
        drop(blobs);
        self.finish_upload(text)
    }

    fn blob_status(
        &self,
        blob_names: &[String],
        checkpoint_id: Option<&str>,
    ) -> ClientResult<BlobStatusResult> {
        let mut data = self.post(
            "agents/blob-status",
            &BlobStatusBody {
                blobs: Self::blobs_payload(checkpoint_id, blob_names, &[]),
            },
        )?;
        Ok(BlobStatusResult {
            unknown_blob_names: string_list(&mut data, "unknown_blob_names"),
            nonindexed_blob_names: string_list(&mut data, "nonindexed_blob_names"),
            checkpoint_not_found: data.get("checkpoint_not_found").is_some_and(python_truthy),
        })
    }

    fn checkpoint(
        &self,
        checkpoint_id: Option<&str>,
        added_blobs: &[String],
        deleted_blobs: &[String],
    ) -> ClientResult<CheckpointResult> {
        let mut data = self.post(
            "checkpoint-blobs",
            &CheckpointBody {
                blobs: Self::blobs_payload(checkpoint_id, added_blobs, deleted_blobs),
            },
        )?;
        match take_text(&mut data, "new_checkpoint_id") {
            Some(new_checkpoint_id) => Ok(CheckpointResult {
                new_checkpoint_id,
                missing_blob_names: string_list(&mut data, "missing_blob_names"),
                missing_has_more: data.get("missing_has_more").is_some_and(python_truthy),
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
        let mut data = self.post(
            "agents/codebase-retrieval",
            &RetrieveBody {
                blobs: Self::blobs_payload(checkpoint_id, added_blobs, deleted_blobs),
                chat_history: [],
                information_request: query,
            },
        )?;
        let elapsed_ms = started.elapsed().as_millis() as i64;
        let formatted = take_text(&mut data, "formatted_retrieval").unwrap_or_default();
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
