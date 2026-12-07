//! 共享 HTTP client 与重试退避。

use std::sync::OnceLock;
use std::time::Duration;

use oce_core::{OceError, OceResult};
use reqwest::{Client, RequestBuilder, Response, StatusCode};

static SHARED: OnceLock<Client> = OnceLock::new();

/// 进程内共享的 client（连接复用）。超时由各请求自行设置，client 本身不设总超时。
pub fn shared_client() -> OceResult<Client> {
    if let Some(client) = SHARED.get() {
        return Ok(client.clone());
    }
    let client = Client::builder()
        .build()
        .map_err(|e| OceError::infra(format!("failed to build HTTP client: {e}")))?;
    Ok(SHARED.get_or_init(|| client).clone())
}

/// 配了代理时单独建 client，否则复用共享 client。TLS 证书始终校验。
pub fn client_for_proxy(proxy: Option<&str>) -> OceResult<Client> {
    match proxy.map(str::trim).filter(|p| !p.is_empty()) {
        None => shared_client(),
        Some(proxy) => {
            let proxy = reqwest::Proxy::all(proxy)
                .map_err(|e| OceError::infra(format!("invalid proxy: {e}")))?;
            Client::builder()
                .proxy(proxy)
                .build()
                .map_err(|e| OceError::infra(format!("failed to build proxy HTTP client: {e}")))
        }
    }
}

/// 指数退避：第 n 次重试等待 `base_delay * 2^n`，上限 `max_delay`；`Retry-After` 优先。
#[derive(Debug, Clone, Copy)]
pub struct RetryPolicy {
    pub max_retries: u32,
    pub base_delay: Duration,
    pub max_delay: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_retries: 2,
            base_delay: Duration::from_millis(500),
            max_delay: Duration::from_secs(30),
        }
    }
}

impl RetryPolicy {
    fn delay(&self, attempt: u32, retry_after: Option<Duration>) -> Duration {
        let backoff = self.base_delay.saturating_mul(1u32 << attempt.min(16));
        retry_after.unwrap_or(backoff).min(self.max_delay)
    }
}

pub(crate) fn is_retryable_status(status: StatusCode) -> bool {
    matches!(status.as_u16(), 408 | 409 | 429) || status.is_server_error()
}

fn retry_after(response: &Response) -> Option<Duration> {
    let secs: f64 = response
        .headers()
        .get(reqwest::header::RETRY_AFTER)?
        .to_str()
        .ok()?
        .trim()
        .parse()
        .ok()?;
    (secs.is_finite() && secs >= 0.0).then(|| Duration::from_secs_f64(secs))
}

pub(crate) fn truncate(text: &str, max_chars: usize) -> String {
    text.chars().take(max_chars).collect()
}

/// 发送请求；408/409/429/5xx 与连接/超时错误按策略重试，最终失败返回 `Infrastructure`。
/// 成功（2xx）返回响应；其它状态码不会返回 `Ok`。
pub(crate) async fn send_with_retry(
    what: &str,
    policy: RetryPolicy,
    build: impl Fn() -> RequestBuilder,
) -> OceResult<Response> {
    let mut attempt = 0;
    loop {
        match build().send().await {
            Ok(response) if response.status().is_success() => return Ok(response),
            Ok(response) => {
                let status = response.status();
                if is_retryable_status(status) && attempt < policy.max_retries {
                    let delay = policy.delay(attempt, retry_after(&response));
                    tracing::warn!(%status, attempt, "{what} 请求失败，退避重试");
                    tokio::time::sleep(delay).await;
                    attempt += 1;
                    continue;
                }
                let body = response.text().await.unwrap_or_default();
                return Err(OceError::infra(format!(
                    "{what} failed: HTTP {} {}",
                    status.as_u16(),
                    truncate(&body, 300)
                )));
            }
            Err(error) => {
                if (error.is_connect() || error.is_timeout()) && attempt < policy.max_retries {
                    tracing::warn!(attempt, "{what} 连接/超时错误，退避重试");
                    tokio::time::sleep(policy.delay(attempt, None)).await;
                    attempt += 1;
                    continue;
                }
                return Err(OceError::infra(format!(
                    "{what} failed: {}",
                    error.without_url()
                )));
            }
        }
    }
}
