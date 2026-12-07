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
    fn delay(&self, attempt: u32, retry_after_secs: Option<f64>) -> Duration {
        let backoff = self.base_delay.saturating_mul(1u32 << attempt.min(16));
        match retry_after_secs {
            // 必须先在浮点层面 clamp 再转 Duration：`Duration::from_secs_f64` 对超出
            // u64 秒范围的值（如 `Retry-After: 1e30`）会 panic。
            Some(secs) if secs.is_finite() && secs >= 0.0 => {
                Duration::from_secs_f64(secs.min(self.max_delay.as_secs_f64()))
            }
            _ => backoff.min(self.max_delay),
        }
    }
}

pub(crate) fn is_retryable_status(status: StatusCode) -> bool {
    matches!(status.as_u16(), 408 | 409 | 429) || status.is_server_error()
}

/// `Retry-After` 的秒数（只认数字形式；非法/负值/非有限值由 `RetryPolicy::delay` 忽略）。
fn retry_after(response: &Response) -> Option<f64> {
    response
        .headers()
        .get(reqwest::header::RETRY_AFTER)?
        .to_str()
        .ok()?
        .trim()
        .parse()
        .ok()
}

pub(crate) fn truncate(text: &str, max_chars: usize) -> String {
    text.chars().take(max_chars).collect()
}

/// 发送请求并读完响应体；408/409/429/5xx、连接/超时错误以及 2xx 之后读取 body 的失败
/// （服务端发完头就断开等）都按同一退避策略重试，最终失败返回 `Infrastructure`。
/// 成功（2xx）返回完整响应体；其它状态码不会返回 `Ok`。
pub(crate) async fn send_with_retry(
    what: &str,
    policy: RetryPolicy,
    build: impl Fn() -> RequestBuilder,
) -> OceResult<Vec<u8>> {
    let mut attempt = 0;
    loop {
        match build().send().await {
            Ok(response) if response.status().is_success() => match response.bytes().await {
                Ok(body) => return Ok(body.to_vec()),
                Err(error) => {
                    if attempt < policy.max_retries {
                        tracing::warn!(attempt, "{what} 读取响应体失败，退避重试");
                        tokio::time::sleep(policy.delay(attempt, None)).await;
                        attempt += 1;
                        continue;
                    }
                    return Err(OceError::infra(format!(
                        "{what} failed while reading response body: {}",
                        error.without_url()
                    )));
                }
            },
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    fn fast_policy() -> RetryPolicy {
        RetryPolicy {
            max_retries: 2,
            base_delay: Duration::from_millis(5),
            max_delay: Duration::from_millis(50),
        }
    }

    /// 原始 TCP 服务：每个连接按 `responses[n]`（超出取最后一条）整段写回后关闭。
    /// 用裸字节才能构造「发完 200 头与部分 body 就断开」。
    async fn raw_server(responses: Vec<Vec<u8>>) -> (String, Arc<AtomicUsize>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let url = format!("http://{}", listener.local_addr().expect("addr"));
        let count = Arc::new(AtomicUsize::new(0));
        let counter = count.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                let n = counter.fetch_add(1, Ordering::SeqCst);
                let reply = responses[n.min(responses.len() - 1)].clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let _ = socket.read(&mut buf).await;
                    let _ = socket.write_all(&reply).await;
                    let _ = socket.shutdown().await;
                });
            }
        });
        (url, count)
    }

    fn ok(body: &str) -> Vec<u8> {
        format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
        .into_bytes()
    }

    /// 头声明 100 字节，实际只发 7 字节就断开。
    fn truncated() -> Vec<u8> {
        b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\nConnection: close\r\n\r\npartial".to_vec()
    }

    #[tokio::test]
    async fn body_read_failure_is_retried() {
        let (url, count) = raw_server(vec![truncated(), ok("{\"a\":1}")]).await;
        let client = Client::new();
        let body = send_with_retry("t", fast_policy(), || client.get(&url))
            .await
            .expect("第二次应成功");
        assert_eq!(body, b"{\"a\":1}");
        assert_eq!(count.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn body_read_failure_gives_up_after_max_retries() {
        let (url, count) = raw_server(vec![truncated()]).await;
        let client = Client::new();
        let err = send_with_retry("t", fast_policy(), || client.get(&url))
            .await
            .expect_err("始终断开应失败");
        assert!(err.to_string().contains("reading response body"), "{err}");
        assert_eq!(count.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn huge_retry_after_does_not_panic_and_is_clamped() {
        let busy = b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 1e30\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_vec();
        let (url, count) = raw_server(vec![busy, ok("{}")]).await;
        let client = Client::new();
        let started = std::time::Instant::now();
        let body = send_with_retry("t", fast_policy(), || client.get(&url))
            .await
            .expect("重试后成功");
        assert_eq!(body, b"{}");
        assert_eq!(count.load(Ordering::SeqCst), 2);
        assert!(started.elapsed() < Duration::from_secs(5));
    }

    #[test]
    fn delay_clamps_and_ignores_invalid_retry_after() {
        let p = fast_policy();
        assert_eq!(p.delay(0, Some(1e300)), p.max_delay);
        assert_eq!(p.delay(0, Some(f64::INFINITY)), Duration::from_millis(5));
        assert_eq!(p.delay(0, Some(f64::NAN)), Duration::from_millis(5));
        assert_eq!(p.delay(0, Some(-3.0)), Duration::from_millis(5));
        assert_eq!(p.delay(0, Some(0.01)), Duration::from_millis(10));
        assert_eq!(p.delay(10, None), p.max_delay);
    }
}
