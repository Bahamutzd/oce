//! OpenAI 兼容 LLM 聊天客户端（对应 Python `llm/openai_compatible_client.py`），
//! rerank / rewrite / intent 三个消费者共用。

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use oce_core::metrics::MetricsSink;
use oce_core::ports::{ChatMessage, LLMClient};
use oce_core::{OceError, OceResult};
use reqwest::Client;
use serde_json::{Map, Value, json};

use crate::http::{client_for_proxy, truncate};
use crate::rate_limiter::{TokenRateLimiter, estimate_tokens};
use crate::usage::UsageReporter;

/// 输出 token 也计入 TPM。rerank 只回编号（约 34 token），按此量级留余量，
/// 不按 max_tokens 记账，否则预算瞬间被占满。
const OUTPUT_TOKEN_ALLOWANCE: u64 = 256;
/// 限流器按估算值排队，估算偏松时仍可能 429，退避重试兜底。
const MAX_ATTEMPTS: u32 = 3;
const DEFAULT_MODEL: &str = "deepseek-v4-flash";

#[derive(Debug, Clone)]
pub struct LLMClientConfig {
    pub api_key: String,
    /// 含版本前缀，例如 `https://api.siliconflow.cn/v1`。
    pub base_url: String,
    pub timeout_seconds: f64,
    pub proxy: Option<String>,
    /// 0 或 `None` 不限流。
    pub tpm_limit: Option<u64>,
    pub credential_id: i64,
    /// 429 后的退避时长（Python 固定 20 秒；暴露出来便于测试）。
    pub retry_backoff: Duration,
}

impl LLMClientConfig {
    pub fn new(api_key: impl Into<String>, base_url: impl Into<String>) -> Self {
        Self {
            api_key: api_key.into(),
            base_url: base_url.into(),
            timeout_seconds: 120.0,
            proxy: None,
            tpm_limit: None,
            credential_id: 0,
            retry_backoff: Duration::from_secs(20),
        }
    }
}

pub struct OpenAICompatibleLLMClient {
    client: Client,
    config: LLMClientConfig,
    limiter: Option<TokenRateLimiter>,
    usage: UsageReporter,
}

impl OpenAICompatibleLLMClient {
    pub fn new(config: LLMClientConfig, metrics: Option<Arc<dyn MetricsSink>>) -> OceResult<Self> {
        let client = client_for_proxy(config.proxy.as_deref())?;
        let limiter = config
            .tpm_limit
            .filter(|t| *t > 0)
            .map(TokenRateLimiter::new);
        let usage = UsageReporter::new(metrics, config.credential_id);
        Ok(Self {
            client,
            config,
            limiter,
            usage,
        })
    }

    fn build_payload(&self, messages: &[ChatMessage], options: &Value) -> Value {
        let mut payload = Map::new();
        payload.insert("model".into(), json!(DEFAULT_MODEL));
        payload.insert(
            "messages".into(),
            Value::Array(
                messages
                    .iter()
                    .map(|m| json!({"role": m.role, "content": m.content}))
                    .collect(),
            ),
        );
        payload.insert("temperature".into(), json!(0.1));
        payload.insert("max_tokens".into(), json!(8000));
        payload.insert("stream".into(), json!(false));
        if let Some(options) = options.as_object() {
            for (key, value) in options {
                payload.insert(key.clone(), value.clone());
            }
        }
        // 统一关闭思维链；调用方显式传入时不覆盖。
        if self.config.base_url.contains("openrouter.ai") {
            payload
                .entry("reasoning")
                .or_insert_with(|| json!({"enabled": false}));
        } else {
            payload
                .entry("thinking")
                .or_insert_with(|| json!({"type": "disabled"}));
        }
        Value::Object(payload)
    }
}

#[async_trait]
impl LLMClient for OpenAICompatibleLLMClient {
    async fn chat(&self, messages: &[ChatMessage], options: &Value) -> OceResult<String> {
        let url = format!(
            "{}/chat/completions",
            self.config.base_url.trim_end_matches('/')
        );
        let payload = self.build_payload(messages, options);
        let model = payload["model"]
            .as_str()
            .unwrap_or(DEFAULT_MODEL)
            .to_owned();
        let estimated: u64 = messages
            .iter()
            .map(|m| estimate_tokens(&m.content))
            .sum::<u64>()
            + OUTPUT_TOKEN_ALLOWANCE;
        let timeout = Duration::from_secs_f64(self.config.timeout_seconds.max(0.001));

        for attempt in 1..=MAX_ATTEMPTS {
            if let Some(limiter) = &self.limiter {
                let waited = limiter.acquire(estimated).await;
                if !waited.is_zero() {
                    tracing::debug!(?waited, estimated, "TPM 限流器延迟了请求");
                }
            }
            let response = self
                .client
                .post(&url)
                .bearer_auth(&self.config.api_key)
                .timeout(timeout)
                .json(&payload)
                .send()
                .await
                .map_err(|e| OceError::infra(format!("LLM request failed: {}", e.without_url())))?;
            let status = response.status();
            if status.as_u16() == 429 && attempt < MAX_ATTEMPTS {
                // 估算偏松或配额被其他调用方共用；直接抛出会让 reranker 静默退回原顺序。
                tracing::warn!(attempt, "LLM 429，退避后重试");
                tokio::time::sleep(self.config.retry_backoff).await;
                continue;
            }
            if !status.is_success() {
                let body = response.text().await.unwrap_or_default();
                return Err(OceError::infra(format!(
                    "LLM API error: HTTP {} {}",
                    status.as_u16(),
                    truncate(&body, 300)
                )));
            }
            let data: Value = response
                .json()
                .await
                .map_err(|e| OceError::infra(format!("LLM response is not valid JSON: {e}")))?;
            let message = data
                .pointer("/choices/0/message")
                .ok_or_else(|| OceError::infra("LLM response missing choices[0].message"))?;
            let non_empty = |key: &str| {
                message
                    .get(key)
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
            };
            // content 为空时取推理模型的 reasoning 字段。
            let content = non_empty("content")
                .or_else(|| non_empty("reasoning"))
                .unwrap_or_default();
            let usage = data.get("usage");
            let count = |key: &str| {
                usage
                    .and_then(|u| u.get(key))
                    .and_then(Value::as_u64)
                    .unwrap_or(0)
            };
            let (prompt, completion) = (count("prompt_tokens"), count("completion_tokens"));
            if prompt > 0 || completion > 0 {
                self.usage.report("llm", &model, prompt, completion);
            }
            return Ok(content);
        }
        Err(OceError::infra(
            "LLM chat exhausted retries without a response",
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::extract::State;
    use axum::http::StatusCode;
    use axum::response::IntoResponse;
    use axum::routing::post;
    use axum::{Json, Router};

    use super::*;
    use crate::test_util::spawn;

    struct Mock {
        bodies: Mutex<Vec<Value>>,
        calls: AtomicUsize,
        fail_429: usize,
        message: Value,
    }

    async fn handler(
        State(m): State<Arc<Mock>>,
        Json(body): Json<Value>,
    ) -> axum::response::Response {
        m.bodies.lock().unwrap().push(body);
        if m.calls.fetch_add(1, Ordering::SeqCst) < m.fail_429 {
            return (StatusCode::TOO_MANY_REQUESTS, "slow down").into_response();
        }
        Json(json!({"choices": [{"message": m.message}], "usage": {"prompt_tokens": 10, "completion_tokens": 2}}))
            .into_response()
    }

    async fn start(fail_429: usize, message: Value) -> (Arc<Mock>, String) {
        let mock = Arc::new(Mock {
            bodies: Mutex::new(vec![]),
            calls: AtomicUsize::new(0),
            fail_429,
            message,
        });
        let addr = spawn(
            Router::new()
                .route("/v1/chat/completions", post(handler))
                .with_state(mock.clone()),
        )
        .await;
        (mock, format!("http://{addr}/v1"))
    }

    fn client(base: String) -> OpenAICompatibleLLMClient {
        let mut cfg = LLMClientConfig::new("k", base);
        cfg.retry_backoff = Duration::from_millis(5);
        OpenAICompatibleLLMClient::new(cfg, None).unwrap()
    }

    #[tokio::test]
    async fn injects_thinking_disabled_and_passes_options() {
        let (mock, base) = start(0, json!({"content": "hello"})).await;
        let out = client(base)
            .chat(
                &[ChatMessage::user("hi")],
                &json!({"model": "m1", "temperature": 0, "max_tokens": 256, "response_format": {"type": "json_object"}}),
            )
            .await
            .unwrap();
        assert_eq!(out, "hello");
        let body = mock.bodies.lock().unwrap()[0].clone();
        assert_eq!(body["model"], "m1");
        assert_eq!(body["temperature"], 0);
        assert_eq!(body["max_tokens"], 256);
        assert_eq!(body["response_format"]["type"], "json_object");
        assert_eq!(body["thinking"], json!({"type": "disabled"}));
        assert!(body.get("reasoning").is_none());
        assert_eq!(body["messages"][0]["role"], "user");
    }

    #[tokio::test]
    async fn explicit_thinking_is_not_overridden() {
        let (mock, base) = start(0, json!({"content": "x"})).await;
        client(base)
            .chat(
                &[ChatMessage::user("hi")],
                &json!({"thinking": {"type": "enabled"}}),
            )
            .await
            .unwrap();
        assert_eq!(
            mock.bodies.lock().unwrap()[0]["thinking"]["type"],
            "enabled"
        );
    }

    #[test]
    fn openrouter_gets_reasoning_field() {
        let cfg = LLMClientConfig::new("k", "https://openrouter.ai/api/v1");
        let c = OpenAICompatibleLLMClient::new(cfg, None).unwrap();
        let payload = c.build_payload(&[ChatMessage::user("hi")], &json!({}));
        assert_eq!(payload["reasoning"], json!({"enabled": false}));
        assert!(payload.get("thinking").is_none());
    }

    #[tokio::test]
    async fn empty_content_falls_back_to_reasoning() {
        let (_m, base) = start(0, json!({"content": null, "reasoning": "thought"})).await;
        let out = client(base)
            .chat(&[ChatMessage::user("hi")], &json!({}))
            .await
            .unwrap();
        assert_eq!(out, "thought");
    }

    #[tokio::test]
    async fn retries_429_then_succeeds_and_gives_up() {
        let (mock, base) = start(2, json!({"content": "ok"})).await;
        let out = client(base)
            .chat(&[ChatMessage::user("hi")], &json!({}))
            .await
            .unwrap();
        assert_eq!(out, "ok");
        assert_eq!(mock.calls.load(Ordering::SeqCst), 3);

        let (mock, base) = start(99, json!({"content": "ok"})).await;
        let err = client(base)
            .chat(&[ChatMessage::user("hi")], &json!({}))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("429"));
        assert_eq!(mock.calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn records_llm_usage_weighted() {
        let (_m, base) = start(0, json!({"content": "ok"})).await;
        let c = client(base);
        let (res, total) =
            oce_core::usage::collect_usage(c.chat(&[ChatMessage::user("hi")], &json!({}))).await;
        res.unwrap();
        assert_eq!(total, 10 + 4 * 2);
    }

    #[tokio::test]
    async fn tpm_limiter_applies() {
        let (_m, base) = start(0, json!({"content": "ok"})).await;
        let mut cfg = LLMClientConfig::new("k", base);
        cfg.tpm_limit = Some(10_000);
        let c = OpenAICompatibleLLMClient::new(cfg, None).unwrap();
        assert!(c.limiter.is_some());
        c.chat(&[ChatMessage::user("hi")], &json!({}))
            .await
            .unwrap();
    }
}
