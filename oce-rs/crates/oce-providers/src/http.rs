//! 共享 HTTP client 与重试退避。

use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use oce_config::settings::NetworkSettings;
use oce_core::{OceError, OceResult};
use reqwest::{Client, ClientBuilder, RequestBuilder, Response, StatusCode};

/// 模型 client 的连接参数（`oce_config::NetworkSettings` 的有效值）。进程级：装配层在构造任何模型 client 之前
/// 用 [`configure_http`] 设定；之后新建的 client 按它构造，已建好的 client（在途委托持有）不受影响。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HttpOptions {
    /// 在 TLS ALPN 里提供 h2（服务端选择）；关闭时只提供 http/1.1，与开启 reqwest http2 特性之前逐位一致。
    pub http2: bool,
}

impl HttpOptions {
    /// 默认值 = 此前的行为（只协商 HTTP/1.1）。
    pub const DEFAULT: Self = Self { http2: false };

    pub fn from_settings(settings: &NetworkSettings) -> Self {
        Self {
            http2: settings.http2,
        }
    }

    /// 按选项配置一个 builder（代理由调用方另加）。
    fn builder(&self) -> ClientBuilder {
        let builder = Client::builder();
        if self.http2 {
            builder
        } else {
            // 编译进 http2 特性后 reqwest 默认在 ALPN 里同时提供 h2：关闭时显式只用 HTTP/1.1。
            builder.http1_only()
        }
    }
}

impl Default for HttpOptions {
    fn default() -> Self {
        Self::DEFAULT
    }
}

static OPTIONS: Mutex<HttpOptions> = Mutex::new(HttpOptions::DEFAULT);
/// 共享 client 与构造它时的选项：选项变了（同一进程里重新装配）就按新选项重建。
static SHARED: Mutex<Option<(HttpOptions, Client)>> = Mutex::new(None);

/// 设定之后新建的模型 client 的连接参数（进程级）。必须在构造模型 client 之前调用。
pub fn configure_http(options: HttpOptions) {
    *OPTIONS.lock().unwrap_or_else(|p| p.into_inner()) = options;
}

fn current_options() -> HttpOptions {
    *OPTIONS.lock().unwrap_or_else(|p| p.into_inner())
}

/// 进程内共享的 client（连接复用）。超时由各请求自行设置，client 本身不设总超时。
pub fn shared_client() -> OceResult<Client> {
    let options = current_options();
    let mut shared = SHARED.lock().unwrap_or_else(|p| p.into_inner());
    if let Some((built, client)) = shared.as_ref() {
        if *built == options {
            return Ok(client.clone());
        }
    }
    let client = options
        .builder()
        .build()
        .map_err(|e| OceError::infra(format!("failed to build HTTP client: {e}")))?;
    *shared = Some((options, client.clone()));
    Ok(client)
}

/// 配了代理时单独建 client，否则复用共享 client。TLS 证书始终校验。
pub fn client_for_proxy(proxy: Option<&str>) -> OceResult<Client> {
    match proxy.map(str::trim).filter(|p| !p.is_empty()) {
        None => shared_client(),
        Some(proxy) => {
            let proxy = reqwest::Proxy::all(proxy)
                .map_err(|e| OceError::infra(format!("invalid proxy: {e}")))?;
            current_options()
                .builder()
                .proxy(proxy)
                .build()
                .map_err(|e| OceError::infra(format!("failed to build proxy HTTP client: {e}")))
        }
    }
}

/// 指数退避：第 n 次重试等待 `base_delay * 2^n`，上限 `max_delay`；`Retry-After` 优先。
///
/// 429（限流）可以另给一份更耐心的重试预算：按滚动窗口统计 TPM/RPM 的服务（如硅基流动按
/// 60 秒统计 TPM）要等窗口滑过才会恢复，两次亚秒级退避不够，大仓库建索引会直接失败。
#[derive(Debug, Clone, Copy)]
pub struct RetryPolicy {
    pub max_retries: u32,
    pub base_delay: Duration,
    pub max_delay: Duration,
    /// 429 单独计数的重试次数；0 表示 429 与其它可重试错误共用 `max_retries`。
    pub rate_limit_retries: u32,
    /// 429 且没有 `Retry-After` 时的退避基数：第 n 次等待 `rate_limit_base_delay * 2^n`，上限 `max_delay`。
    pub rate_limit_base_delay: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_retries: 2,
            base_delay: Duration::from_millis(500),
            max_delay: Duration::from_secs(30),
            rate_limit_retries: 0,
            rate_limit_base_delay: Duration::from_secs(2),
        }
    }
}

impl RetryPolicy {
    /// 批量嵌入（建索引）用：429 时最多再等 8 次，无 `Retry-After` 时按 2、4、8、16、30、30… 秒退避
    /// （默认参数下累计约 2.5 分钟），足以跨过 60 秒的 TPM 窗口。检索路径保持默认策略、快速失败。
    pub fn patient_on_rate_limit(self) -> Self {
        Self {
            rate_limit_retries: 8,
            ..self
        }
    }

    fn delay(&self, attempt: u32, retry_after_secs: Option<f64>) -> Duration {
        self.backoff(self.base_delay, attempt, retry_after_secs)
    }

    fn rate_limit_delay(&self, attempt: u32, retry_after_secs: Option<f64>) -> Duration {
        self.backoff(self.rate_limit_base_delay, attempt, retry_after_secs)
    }

    fn backoff(&self, base: Duration, attempt: u32, retry_after_secs: Option<f64>) -> Duration {
        let backoff = base.saturating_mul(1u32 << attempt.min(16));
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
pub(crate) fn retry_after(response: &Response) -> Option<f64> {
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

/// 一次 HTTP 尝试的准入凭据：由 [`AttemptGate::admit`] 签发，随尝试的结果回传给 gate。
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Ticket {
    /// 准入时的拥塞事件序号，用来判断多个 429 是否属于同一轮。
    pub epoch: u64,
    /// 本次尝试预留的 token 数。
    pub reserved: u64,
}

/// 重试执行器的可选钩子（opt4）：每次**真实 HTTP 尝试之前**异步准入，429 时回传结果。
/// 没有 gate 的调用保持原行为（不抖动、不读取丢弃错误体）。
#[async_trait]
pub(crate) trait AttemptGate: Send + Sync {
    async fn admit(&self) -> Ticket;
    fn rate_limited(&self, ticket: Ticket);
    /// 是否启用「重试前回收错误体 + 退避抖动」。快速失败的路径（查询）返回 false，
    /// 重试节奏与未挂 gate 时完全一致；只有耐心重试的批量路径需要它们。
    fn polite_retries(&self) -> bool {
        true
    }
}

/// 重试前最多读取并丢弃的错误体字节数：小错误体读完才能让连接回到池里复用。
const DRAIN_LIMIT_BYTES: usize = 8 * 1024;
/// 回收错误体的独立时间上限：错误体本该瞬间到齐，1 秒足够；上游慢速滴灌或不结束时直接丢弃响应和连接，
/// 不能让退避（以及占着的并发许可）被拖到整次请求超时（默认 60 秒）。
const DRAIN_TIMEOUT: Duration = Duration::from_secs(1);

async fn drain_small_body(mut response: Response) {
    let drain = async {
        let mut seen = 0usize;
        while let Ok(Some(chunk)) = response.chunk().await {
            seen += chunk.len();
            if seen > DRAIN_LIMIT_BYTES {
                break;
            }
        }
    };
    // 超时后 `response` 随 future 一起丢弃，连接被关闭而不是回池。
    let _ = tokio::time::timeout(DRAIN_TIMEOUT, drain).await;
}

/// 读取错误响应体用于错误信息：独立的字节与时间上限（同 `drain_small_body`），超时或超限就截止；
/// 慢速 / 不结束的错误体不会长时间占着调用方的并发名额，也不会无限占内存。
pub(crate) async fn read_error_body(mut response: Response) -> String {
    let mut body: Vec<u8> = Vec::new();
    let read = async {
        while let Ok(Some(chunk)) = response.chunk().await {
            body.extend_from_slice(&chunk);
            if body.len() >= DRAIN_LIMIT_BYTES {
                break;
            }
        }
    };
    let _ = tokio::time::timeout(DRAIN_TIMEOUT, read).await;
    body.truncate(DRAIN_LIMIT_BYTES);
    String::from_utf8_lossy(&body).into_owned()
}

/// 退避附加小幅抖动（+0%..+10%，上限 1 秒；不是 full jitter），避免同一轮 429 的请求同时醒来再次碰撞。
fn jittered(delay: Duration) -> Duration {
    static COUNTER: AtomicU64 = AtomicU64::new(0x9E37_79B9_7F4A_7C15);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.subsec_nanos());
    let mut x = COUNTER
        .fetch_add(0x9E37_79B9_7F4A_7C15, Ordering::Relaxed)
        .wrapping_add(u64::from(nanos));
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^= x >> 31;
    let fraction = (x >> 11) as f64 / (1u64 << 53) as f64;
    delay + delay.mul_f64(0.1 * fraction).min(Duration::from_secs(1))
}

/// 发送请求并读完响应体；408/409/429/5xx、连接/超时错误以及 2xx 之后读取 body 的失败
/// （服务端发完头就断开等）都按同一退避策略重试，最终失败返回 `Infrastructure`。
/// `policy.rate_limit_retries > 0` 时 429 先消耗自己的预算（单独计数、单独退避），用完后再走通用预算。
/// 成功（2xx）返回完整响应体；其它状态码不会返回 `Ok`。
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) async fn send_with_retry(
    what: &str,
    policy: RetryPolicy,
    build: impl Fn() -> RequestBuilder,
) -> OceResult<Vec<u8>> {
    send_with_retry_gated(what, policy, None, build)
        .await
        .map(|(body, _)| body)
}

/// 同 [`send_with_retry`]，但可选挂 [`AttemptGate`]：每次尝试前准入，429 回传；
/// 有 gate 时重试前有界读取并丢弃错误体，退避附加小幅抖动。成功时一并返回该次尝试的 [`Ticket`]。
pub(crate) async fn send_with_retry_gated(
    what: &str,
    policy: RetryPolicy,
    gate: Option<&dyn AttemptGate>,
    build: impl Fn() -> RequestBuilder,
) -> OceResult<(Vec<u8>, Ticket)> {
    let mut attempt = 0;
    let mut limited = 0;
    let polite = gate.is_some_and(|g| g.polite_retries());
    let pause = |delay: Duration| {
        let delay = if polite { jittered(delay) } else { delay };
        tokio::time::sleep(delay)
    };
    loop {
        let ticket = match gate {
            Some(gate) => gate.admit().await,
            None => Ticket::default(),
        };
        match build().send().await {
            Ok(response) if response.status().is_success() => match response.bytes().await {
                Ok(body) => return Ok((body.to_vec(), ticket)),
                Err(error) => {
                    if attempt < policy.max_retries {
                        tracing::warn!(attempt, "{what} 读取响应体失败，退避重试");
                        pause(policy.delay(attempt, None)).await;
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
                if status == StatusCode::TOO_MANY_REQUESTS {
                    if let Some(gate) = gate {
                        gate.rate_limited(ticket);
                    }
                }
                if status == StatusCode::TOO_MANY_REQUESTS && limited < policy.rate_limit_retries {
                    let delay = policy.rate_limit_delay(limited, retry_after(&response));
                    tracing::warn!(%status, attempt = limited, ?delay, "{what} 被限流，等待后重试");
                    if polite {
                        drain_small_body(response).await;
                    }
                    pause(delay).await;
                    limited += 1;
                    continue;
                }
                if is_retryable_status(status) && attempt < policy.max_retries {
                    let delay = policy.delay(attempt, retry_after(&response));
                    tracing::warn!(%status, attempt, "{what} 请求失败，退避重试");
                    if polite {
                        drain_small_body(response).await;
                    }
                    pause(delay).await;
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
                    pause(policy.delay(attempt, None)).await;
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
            rate_limit_retries: 0,
            rate_limit_base_delay: Duration::from_millis(5),
        }
    }

    fn too_many() -> Vec<u8> {
        b"HTTP/1.1 429 Too Many Requests\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_vec()
    }

    #[tokio::test]
    async fn rate_limit_uses_its_own_patient_budget() {
        // 连续 6 次 429：通用预算（2 次）不够，限流预算（6 次）够。
        let mut replies = vec![too_many(); 6];
        replies.push(ok("{}"));
        let (url, count) = raw_server(replies).await;
        let client = Client::new();
        let policy = RetryPolicy {
            rate_limit_retries: 6,
            ..fast_policy()
        };
        let body = send_with_retry("t", policy, || client.get(&url))
            .await
            .expect("限流预算内应成功");
        assert_eq!(body, b"{}");
        assert_eq!(count.load(Ordering::SeqCst), 7);
    }

    #[tokio::test]
    async fn rate_limit_without_budget_falls_back_to_max_retries() {
        let (url, count) = raw_server(vec![too_many()]).await;
        let client = Client::new();
        let err = send_with_retry("t", fast_policy(), || client.get(&url))
            .await
            .expect_err("没有限流预算时 3 次后放弃");
        assert!(err.to_string().contains("429"), "{err}");
        assert_eq!(count.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn exhausted_rate_limit_budget_still_gets_general_retries() {
        // 限流预算 1 次 + 通用预算 2 次：第 4 次请求成功。
        let (url, count) = raw_server(vec![too_many(), too_many(), too_many(), ok("{}")]).await;
        let client = Client::new();
        let policy = RetryPolicy {
            rate_limit_retries: 1,
            ..fast_policy()
        };
        send_with_retry("t", policy, || client.get(&url))
            .await
            .expect("两份预算合计够用");
        assert_eq!(count.load(Ordering::SeqCst), 4);
    }

    struct TestGate {
        polite: bool,
    }

    #[async_trait]
    impl AttemptGate for TestGate {
        async fn admit(&self) -> Ticket {
            Ticket::default()
        }
        fn rate_limited(&self, _ticket: Ticket) {}
        fn polite_retries(&self) -> bool {
            self.polite
        }
    }

    /// 第一个连接：发完 429 头和一小段错误体后一直不结束；之后的连接正常返回。
    async fn stalling_error_body_server() -> (String, Arc<AtomicUsize>) {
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
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let _ = socket.read(&mut buf).await;
                    if n == 0 {
                        let _ = socket
                            .write_all(b"HTTP/1.1 429 Too Many Requests\r\nContent-Length: 100\r\n\r\nslow")
                            .await;
                        tokio::time::sleep(Duration::from_secs(30)).await;
                    } else {
                        let _ = socket.write_all(&ok("{}")).await;
                        let _ = socket.shutdown().await;
                    }
                });
            }
        });
        (url, count)
    }

    #[tokio::test]
    async fn slow_error_body_does_not_stall_retry() {
        let (url, count) = stalling_error_body_server().await;
        let client = Client::new();
        let policy = RetryPolicy {
            rate_limit_retries: 2,
            ..fast_policy()
        };
        let gate = TestGate { polite: true };
        let started = std::time::Instant::now();
        let (body, _) = send_with_retry_gated("t", policy, Some(&gate), || {
            client.get(&url).timeout(Duration::from_secs(20))
        })
        .await
        .expect("回收超时后应重试成功");
        assert_eq!(body, b"{}");
        assert_eq!(count.load(Ordering::SeqCst), 2);
        // 被 1 秒回收上限截断，而不是等到 20 秒请求超时。
        assert!(
            started.elapsed() < Duration::from_secs(4),
            "{:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn fast_fail_gate_skips_drain_and_jitter() {
        // polite=false（查询路径）：不回收错误体、不抖动，重试节奏与无 gate 完全一致。
        let (url, count) = stalling_error_body_server().await;
        let client = Client::new();
        let policy = RetryPolicy {
            rate_limit_retries: 2,
            ..fast_policy()
        };
        let gate = TestGate { polite: false };
        let started = std::time::Instant::now();
        send_with_retry_gated("t", policy, Some(&gate), || {
            client.get(&url).timeout(Duration::from_secs(20))
        })
        .await
        .expect("重试成功");
        assert_eq!(count.load(Ordering::SeqCst), 2);
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "{:?}",
            started.elapsed()
        );
    }

    #[test]
    fn patient_policy_waits_out_a_minute_window() {
        let p = RetryPolicy::default().patient_on_rate_limit();
        let total: Duration = (0..p.rate_limit_retries)
            .map(|n| p.rate_limit_delay(n, None))
            .sum();
        assert!(total >= Duration::from_secs(90), "{total:?}");
        assert_eq!(p.rate_limit_delay(0, Some(7.0)), Duration::from_secs(7));
        assert_eq!(RetryPolicy::default().rate_limit_retries, 0);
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
    fn http2_switch_controls_alpn_preference() {
        // 关闭（默认）：显式只用 HTTP/1.1，ALPN 与开启 http2 特性之前一致。
        let off = format!("{:?}", HttpOptions::DEFAULT.builder());
        assert!(off.contains("http1_only: true"), "{off}");
        // 打开：不限制版本，由 TLS ALPN 协商（h2 优先、http/1.1 回落），不是 prior knowledge。
        let on = format!("{:?}", HttpOptions { http2: true }.builder());
        assert!(!on.contains("http1_only"), "{on}");
        assert!(!on.contains("http2_prior_knowledge"), "{on}");
        let settings = NetworkSettings { http2: true };
        assert!(HttpOptions::from_settings(&settings).http2);
        assert_eq!(HttpOptions::default(), HttpOptions::DEFAULT);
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
