//! 共享 HTTP client 与重试退避。

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use oce_config::settings::NetworkSettings;
use oce_core::{OceError, OceResult};
use reqwest::{Client, ClientBuilder, RequestBuilder, Response, StatusCode, Url};

/// 模型 client 的连接参数（`oce_config::NetworkSettings` 的有效值）。进程级：装配层在构造任何模型 client 之前
/// 用 [`configure_http`] 设定；之后新建的 client 按它构造，已建好的 client（在途委托持有）不受影响。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HttpOptions {
    /// 连接池里空闲连接的保留时长（reqwest 默认 90 秒）。只管本地回收，挡不住服务端先关连接。
    pub pool_idle_timeout: Duration,
    /// TCP keepalive 的空闲探测起点（reqwest 默认 15 秒，间隔 15 秒、3 次）；`None` = 不开 SO_KEEPALIVE。
    pub tcp_keepalive: Option<Duration>,
    /// 建连（DNS + TCP + TLS，含代理隧道）的独立上限；`None` = 只受单次请求超时约束（reqwest 默认）。
    pub connect_timeout: Option<Duration>,
}

impl HttpOptions {
    /// 默认值：连接池空闲时间与 TCP keepalive 都与此前（reqwest 0.12 默认）一致，协议仍只有 HTTP/1.1
    /// （工作区不开 reqwest 的 http2 特性）；唯一的新增是 10 秒独立建连上限——正常建连在百毫秒级，
    /// 只有黑洞 / 卡住的建连会被它提前判为连接失败。
    pub const DEFAULT: Self = Self {
        pool_idle_timeout: Duration::from_secs(90),
        tcp_keepalive: Some(Duration::from_secs(15)),
        connect_timeout: Some(Duration::from_secs(10)),
    };

    pub fn from_settings(settings: &NetworkSettings) -> Self {
        let connect = settings.http_connect_timeout_seconds;
        Self {
            pool_idle_timeout: Duration::from_secs(settings.http_pool_idle_secs.max(1)),
            tcp_keepalive: (settings.http_tcp_keepalive_secs > 0)
                .then(|| Duration::from_secs(settings.http_tcp_keepalive_secs)),
            connect_timeout: (connect.is_finite() && connect > 0.0)
                .then(|| Duration::from_secs_f64(connect.min(3600.0))),
        }
    }

    /// 按选项配置一个 builder（代理由调用方另加）。
    fn builder(&self) -> ClientBuilder {
        let mut builder = Client::builder().pool_idle_timeout(self.pool_idle_timeout);
        builder = match self.tcp_keepalive {
            // 只改探测起点，间隔与次数保持 reqwest 默认（15 秒、3 次）。
            Some(idle) => builder.tcp_keepalive(idle),
            // 三项都清空才是真正不开 SO_KEEPALIVE（只清起点时，间隔 / 次数仍会让 keepalive 生效）。
            None => builder
                .tcp_keepalive(None)
                .tcp_keepalive_interval(None)
                .tcp_keepalive_retries(None),
        };
        if let Some(limit) = self.connect_timeout {
            builder = builder.connect_timeout(limit);
        }
        builder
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

// ---------------------------------------------------------------------------
// 连接预热（`OCE_MODEL_WARMUP`）
// ---------------------------------------------------------------------------

/// 进程内最近一次查询路径模型调用（查询嵌入 / 重排）的时刻：相对 [`activity_epoch`] 的毫秒数 + 1（0 = 从未）。
static LAST_QUERY_ACTIVITY: AtomicU64 = AtomicU64::new(0);

fn activity_epoch() -> Instant {
    static EPOCH: OnceLock<Instant> = OnceLock::new();
    *EPOCH.get_or_init(Instant::now)
}

/// 记一次查询路径的模型调用（预热循环据此判断连接是否空闲）。只是一次原子写，不影响调用本身。
pub(crate) fn note_query_activity() {
    let ms = u64::try_from(activity_epoch().elapsed().as_millis()).unwrap_or(u64::MAX - 1);
    LAST_QUERY_ACTIVITY.store(ms.saturating_add(1), Ordering::Relaxed);
}

/// 距最近一次查询路径模型调用过了多久；进程内还没有过返回 `None`。
pub fn query_idle_for() -> Option<Duration> {
    match LAST_QUERY_ACTIVITY.load(Ordering::Relaxed) {
        0 => None,
        stamp => {
            let at = Duration::from_millis(stamp - 1);
            Some(activity_epoch().elapsed().saturating_sub(at))
        }
    }
}

/// 预热探针的单次上限（建连、等响应头与读完响应体一起算）。
const WARM_TIMEOUT: Duration = Duration::from_secs(10);
/// 预热探针最多读的响应体字节数：读完才能让 HTTP/1.1 连接回到池里；超过就丢弃（连接随之关闭）。
const WARM_BODY_LIMIT: usize = 256 * 1024;
/// 收到 429 且没有可用 `Retry-After` 时暂停对该来源预热的起点，之后每次再收到 429 翻倍。
const WARM_BACKOFF_BASE: Duration = Duration::from_secs(60);
/// 429 暂停的上限（`Retry-After` 也截到这里）。
const WARM_BACKOFF_MAX: Duration = Duration::from_secs(30 * 60);

/// 一个预热目标：用渠道实际使用的 client，向渠道端点所在来源的根路径发 `GET {scheme}://{host}:{port}/`。
///
/// 探针不带任何凭据、不推理：没有 API key，也不带端点的路径（有的网关把租户令牌放在路径里）、查询与 userinfo
/// （reqwest 会把 URL 里的 userinfo 转成 Basic 认证头）。任何 HTTP 响应（含 401 / 404）都说明 TCP / TLS 已建好。
/// 探针绕过渠道池（不占并发名额、不记请求数与失败、不触发冷却），也不经用量记账。
/// 日志与 `Debug` 只给出来源（`scheme://host[:port]`）与渠道 ID。
#[derive(Clone)]
pub struct WarmTarget {
    client: Client,
    /// 探针地址：来源的根路径。
    url: Url,
    /// `scheme://host[:port]`：日志、去重与 429 退避都按它。
    origin: String,
    /// 渠道 ID（凭据 ID；环境变量回退的单条模式为 0）。
    channel: i64,
    /// 走代理的 client（独立连接池）：同一来源另有共享 client 的目标时，本轮让位给它。
    proxied: bool,
}

impl std::fmt::Debug for WarmTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WarmTarget")
            .field("origin", &self.origin)
            .field("channel", &self.channel)
            .field("proxied", &self.proxied)
            .finish()
    }
}

impl WarmTarget {
    /// `endpoint` 是渠道的完整调用地址（如 `https://api.example.com/v1/embeddings`），探针只打它的来源根路径
    /// （`https://api.example.com/`）；不是 http / https 地址时返回 `None`。
    /// `channel` 是渠道 ID（只进日志），`proxied` = 该 client 走代理（独立连接池）。
    pub fn new(client: Client, endpoint: &str, channel: i64, proxied: bool) -> Option<Self> {
        let url = origin_root(endpoint)?;
        let origin = url.origin().ascii_serialization();
        Some(Self {
            client,
            url,
            origin,
            channel,
            proxied,
        })
    }

    /// `scheme://host[:port]`。
    pub fn origin(&self) -> &str {
        &self.origin
    }

    /// 渠道 ID（凭据 ID；环境变量回退为 0）。
    pub fn channel(&self) -> i64 {
        self.channel
    }

    /// 探针地址（测试用）。
    #[cfg(test)]
    pub(crate) fn probe_url(&self) -> &str {
        self.url.as_str()
    }
}

/// 渠道端点所在来源的根路径 `{scheme}://{host}:{port}/`：只接受 http / https，不带路径、查询、fragment 与 userinfo。
fn origin_root(endpoint: &str) -> Option<Url> {
    let url = Url::parse(endpoint.trim()).ok()?;
    if !matches!(url.scheme(), "http" | "https") || url.host_str().is_none() {
        return None;
    }
    Url::parse(&format!("{}/", url.origin().ascii_serialization())).ok()
}

/// 一次探针的结果（只用于日志：只有来源与渠道 ID，不含 URL）。
#[derive(Debug, Clone)]
pub struct WarmOutcome {
    pub origin: String,
    pub channel: i64,
    /// 服务端返回的状态码（收到响应头即有，之后读体失败也保留）；没收到响应头或因 429 暂停跳过时为 `None`。
    pub status: Option<u16>,
    pub elapsed: Duration,
    /// 传输层错误（不含 URL）：建连 / 发送失败，或收到响应头后读体失败。
    pub error: Option<String>,
    /// 该来源暂停预热的时长：本次收到 429 时为新定的暂停，仍在暂停期内（本轮没有发探针）时为剩余时长。
    pub paused_for: Option<Duration>,
}

/// 某个来源的 429 暂停状态。
#[derive(Debug, Clone, Copy)]
struct Pause {
    until: Instant,
    /// 连续收到 429 的次数（没有 `Retry-After` 时按它指数退避）。
    strikes: u32,
}

/// 预热探针执行器：每个来源一轮只探一次；按来源记住 429 暂停，暂停期内不再探该来源。由预热循环长期持有。
#[derive(Debug, Default)]
pub struct WarmProber {
    paused: HashMap<String, Pause>,
}

impl WarmProber {
    pub fn new() -> Self {
        Self::default()
    }

    /// 每个来源一轮只探一次（多个目标指向同一来源时优先用共享 client 的那个：重排与大多数渠道都用它），
    /// 不同来源并发探；仍在 429 暂停期内的来源本轮跳过。不改变任何渠道状态，失败只体现在返回值里。
    pub async fn warm(&mut self, targets: Vec<WarmTarget>) -> Vec<WarmOutcome> {
        let mut chosen: Vec<WarmTarget> = Vec::new();
        for target in targets {
            match chosen.iter_mut().find(|t| t.origin == target.origin) {
                Some(existing) => {
                    if existing.proxied && !target.proxied {
                        *existing = target;
                    }
                }
                None => chosen.push(target),
            }
        }
        let now = Instant::now();
        let mut outcomes = Vec::new();
        let mut due: Vec<WarmTarget> = Vec::new();
        for target in chosen {
            match self.remaining(&target.origin, now) {
                Some(left) => outcomes.push(WarmOutcome {
                    origin: target.origin,
                    channel: target.channel,
                    status: None,
                    elapsed: Duration::ZERO,
                    error: None,
                    paused_for: Some(left),
                }),
                None => due.push(target),
            }
        }
        let probed = futures::future::join_all(due.iter().map(probe)).await;
        let now = Instant::now();
        // 每个来源本轮只有一个探针：连续次数每轮至多加一次，`Retry-After` 就是这次响应给的值。
        for (mut outcome, retry_after) in probed {
            match outcome.status {
                Some(429) => {
                    outcome.paused_for = Some(self.pause(&outcome.origin, retry_after, now));
                }
                // 收到别的状态：该来源恢复正常。传输层失败（没收到响应头）不改变暂停状态。
                Some(_) => {
                    self.paused.remove(&outcome.origin);
                }
                None => {}
            }
            outcomes.push(outcome);
        }
        outcomes
    }

    /// 收到 429：按 `Retry-After`（截到 1 秒与上限之间），没有时按连续次数指数退避；连续次数加一。
    /// 返回本次定的暂停时长。
    fn pause(&mut self, origin: &str, retry_after: Option<Duration>, now: Instant) -> Duration {
        let strikes = self.paused.get(origin).map_or(0, |p| p.strikes);
        let wait = match retry_after {
            Some(after) => after.clamp(Duration::from_secs(1), WARM_BACKOFF_MAX),
            None => WARM_BACKOFF_BASE
                .saturating_mul(1u32 << strikes.min(16))
                .min(WARM_BACKOFF_MAX),
        };
        self.paused.insert(
            origin.to_owned(),
            Pause {
                until: now + wait,
                strikes: strikes.saturating_add(1),
            },
        );
        wait
    }

    /// 该来源还要暂停多久；不在暂停期返回 `None`。
    fn remaining(&self, origin: &str, now: Instant) -> Option<Duration> {
        self.paused
            .get(origin)
            .map(|p| p.until.saturating_duration_since(now))
            .filter(|left| !left.is_zero())
    }
}

/// 发一个探针（不带任何凭据）；返回结果与响应的 `Retry-After`。
async fn probe(target: &WarmTarget) -> (WarmOutcome, Option<Duration>) {
    let started = Instant::now();
    let sent = target
        .client
        .get(target.url.clone())
        .timeout(WARM_TIMEOUT)
        .send()
        .await;
    let (status, retry, error) = match sent {
        Err(error) => (None, None, Some(error_chain(error))),
        Ok(mut response) => {
            // 收到响应头就记下状态码与 Retry-After：之后读体失败（断连、超时）也不丢 429 的退避要求。
            let status = response.status().as_u16();
            let retry = retry_after(&response)
                .filter(|seconds| seconds.is_finite() && *seconds >= 0.0)
                .map(|seconds| {
                    Duration::from_secs_f64(seconds.min(WARM_BACKOFF_MAX.as_secs_f64()))
                });
            (Some(status), retry, read_to_end(&mut response).await.err())
        }
    };
    let outcome = WarmOutcome {
        origin: target.origin.clone(),
        channel: target.channel,
        status,
        elapsed: started.elapsed(),
        error,
        paused_for: None,
    };
    (outcome, retry)
}

/// 预热失败的说明：去掉 URL 后连同错误链一起给出（如 `error sending request: client error (Connect):
/// dns error: …` 或 `…: operation timed out`），分得清是 DNS、建连、TLS 还是等响应超时；
/// 探针地址只有来源根路径，错误链里也不会出现路径、查询或凭据。
fn error_chain(error: reqwest::Error) -> String {
    let error = error.without_url();
    let mut text = error.to_string();
    let mut source = std::error::Error::source(&error);
    while let Some(cause) = source {
        text.push_str(": ");
        text.push_str(&cause.to_string());
        source = cause.source();
    }
    text
}

/// 把探针的响应体读到结束：只有读完的 HTTP/1.1 响应，hyper 才会把连接放回连接池；没读完就丢弃的响应会让
/// 连接直接关闭，预热就白做了。超过字节上限（[`WARM_BODY_LIMIT`]）或时间上限（请求的 [`WARM_TIMEOUT`]）
/// 才放弃这条连接，并在结果里说明。
async fn read_to_end(response: &mut Response) -> Result<(), String> {
    let mut seen = 0usize;
    loop {
        match response.chunk().await {
            Ok(Some(chunk)) => {
                seen += chunk.len();
                if seen > WARM_BODY_LIMIT {
                    return Err(format!(
                        "响应体超过 {} KiB，放弃这条连接",
                        WARM_BODY_LIMIT / 1024
                    ));
                }
            }
            Ok(None) => return Ok(()),
            Err(error) => return Err(error_chain(error)),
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

/// 检索路径读取错误体的时间上限：错误分类只看状态码与 `Retry-After`，错误体只进错误信息；
/// 低延迟查询不能为了一段错误文本多等 1 秒才换渠道（建索引路径仍用 `DRAIN_TIMEOUT`）。
pub(crate) const QUERY_ERROR_BODY_TIMEOUT: Duration = Duration::from_millis(100);

/// 读取错误响应体用于错误信息：独立的字节与时间上限（同 `drain_small_body`），超时或超限就截止；
/// 慢速 / 不结束的错误体不会长时间占着调用方的并发名额，也不会无限占内存。
pub(crate) async fn read_error_body(response: Response) -> String {
    read_error_body_within(response, DRAIN_TIMEOUT).await
}

/// 同 [`read_error_body`]，时间上限由调用方给（检索路径用 [`QUERY_ERROR_BODY_TIMEOUT`]）。
pub(crate) async fn read_error_body_within(mut response: Response, limit: Duration) -> String {
    let mut body: Vec<u8> = Vec::new();
    let read = async {
        while let Ok(Some(chunk)) = response.chunk().await {
            if append_capped(&mut body, &chunk, DRAIN_LIMIT_BYTES) {
                break;
            }
        }
    };
    let _ = tokio::time::timeout(limit, read).await;
    String::from_utf8_lossy(&body).into_owned()
}

/// 把 `chunk` 追加到 `body`，但只复制到 `cap` 字节为止（大块不会先整块复制再截断）；返回是否已达上限。
fn append_capped(body: &mut Vec<u8>, chunk: &[u8], cap: usize) -> bool {
    let room = cap.saturating_sub(body.len());
    body.extend_from_slice(&chunk[..chunk.len().min(room)]);
    body.len() >= cap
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
    send_with_retry_gated(what, policy, None, None, build)
        .await
        .map(|(body, _)| body)
}

/// 同 [`send_with_retry`]，但可选挂 [`AttemptGate`]：每次尝试前准入，429 回传；
/// 有 gate 时重试前有界读取并丢弃错误体，退避附加小幅抖动。成功时一并返回该次尝试的 [`Ticket`]。
///
/// `error_body_within`：最终失败时读错误体（只进错误信息）的时间上限，同时限制读取字节数（检索路径用
/// [`QUERY_ERROR_BODY_TIMEOUT`]）；`None` = 读完整个错误体（建索引路径，原行为）。
pub(crate) async fn send_with_retry_gated(
    what: &str,
    policy: RetryPolicy,
    gate: Option<&dyn AttemptGate>,
    error_body_within: Option<Duration>,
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
                let body = match error_body_within {
                    Some(limit) => read_error_body_within(response, limit).await,
                    None => response.text().await.unwrap_or_default(),
                };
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
        let (body, _) = send_with_retry_gated("t", policy, Some(&gate), None, || {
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
        send_with_retry_gated("t", policy, Some(&gate), None, || {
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
    fn network_settings_defaults_match_previous_client() {
        // 默认配置 = 默认选项：池空闲 90 秒、TCP keepalive 15 秒与 reqwest 0.12 默认一致，另加 10 秒建连上限。
        let options = HttpOptions::from_settings(&NetworkSettings::default());
        assert_eq!(options, HttpOptions::DEFAULT);
        assert_eq!(HttpOptions::default(), HttpOptions::DEFAULT);
        assert_eq!(options.pool_idle_timeout, Duration::from_secs(90));
        assert_eq!(options.tcp_keepalive, Some(Duration::from_secs(15)));
        assert_eq!(options.connect_timeout, Some(Duration::from_secs(10)));
        let debug = format!("{:?}", options.builder());
        assert!(debug.contains("connect_timeout: 10s"), "{debug}");
        // 工作区不开 reqwest 的 http2 特性：协议只有 HTTP/1.1，不需要（也不再设）http1_only。
        assert!(!debug.contains("http1_only"), "{debug}");
        // 0 = 关闭对应项。
        let off = HttpOptions::from_settings(&NetworkSettings {
            http_tcp_keepalive_secs: 0,
            http_connect_timeout_seconds: 0.0,
            ..NetworkSettings::default()
        });
        assert_eq!((off.tcp_keepalive, off.connect_timeout), (None, None));
        assert!(!format!("{:?}", off.builder()).contains("connect_timeout"));
    }

    #[test]
    fn probe_targets_the_origin_root_only() {
        let url = |e: &str| origin_root(e).map(|u| u.to_string());
        assert_eq!(
            url("https://api.siliconflow.cn/v1/embeddings").as_deref(),
            Some("https://api.siliconflow.cn/")
        );
        assert_eq!(
            url("https://api.siliconflow.cn/v1/rerank/?x=1").as_deref(),
            Some("https://api.siliconflow.cn/")
        );
        assert_eq!(
            url("http://127.0.0.1:8994/v1/embeddings").as_deref(),
            Some("http://127.0.0.1:8994/")
        );
        assert_eq!(
            url("https://h.example").as_deref(),
            Some("https://h.example/")
        );
        // 不带任何路径（路径里可能是租户令牌）、查询、fragment 与 userinfo。
        assert_eq!(
            url("https://user:s3cret@gw.example:8443/t0ken-123/v1/embeddings?api_key=q#f")
                .as_deref(),
            Some("https://gw.example:8443/")
        );
        assert_eq!(url("ftp://h.example/v1/x"), None);
        assert_eq!(url("not a url"), None);
    }

    /// 第 n 个连接回 `replies[n]`（之后都回最后一份），并记下收到的请求头（检查探针带了什么）。
    async fn recording_server(
        replies: Vec<&'static [u8]>,
    ) -> (std::net::SocketAddr, Arc<Mutex<Vec<String>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let heads: Arc<Mutex<Vec<String>>> = Arc::default();
        let seen = heads.clone();
        tokio::spawn(async move {
            let mut accepted = 0usize;
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                let reply = replies[accepted.min(replies.len() - 1)];
                accepted += 1;
                let seen = seen.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = socket.read(&mut buf).await.unwrap_or(0);
                    seen.lock()
                        .unwrap()
                        .push(String::from_utf8_lossy(&buf[..n]).into_owned());
                    let _ = socket.write_all(reply).await;
                    let _ = socket.shutdown().await;
                });
            }
        });
        (addr, heads)
    }

    const UNAUTHORIZED: &[u8] =
        b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}";
    const TOO_MANY: &[u8] =
        b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 120\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    const TOO_MANY_BARE: &[u8] =
        b"HTTP/1.1 429 Too Many Requests\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    const TOO_MANY_300: &[u8] =
        b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 300\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    const TOO_MANY_30: &[u8] =
        b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 30\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";

    /// 头里声明 100 字节的错误体，只发 7 字节就断开：收到响应头之后读体失败。
    const TOO_MANY_THEN_CLOSED: &[u8] =
        b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 120\r\nContent-Length: 100\r\n\r\npartial";

    #[tokio::test]
    async fn warm_probe_sends_one_probe_per_origin_and_reports_transport_errors() {
        let (addr, heads) = recording_server(vec![UNAUTHORIZED]).await;
        let base = format!("http://{addr}");
        let client = Client::new();
        // 同一来源的多个目标（含走代理的）一轮只探一次，优先共享 client 的目标（渠道 2）。
        let a = WarmTarget::new(client.clone(), &format!("{base}/v1/embeddings"), 1, true);
        let b = WarmTarget::new(client.clone(), &format!("{base}/v1/rerank"), 2, false);
        let c = WarmTarget::new(client.clone(), &format!("{base}/v1/rerank"), 3, false);
        // 没有服务在监听的端口：传输层错误，只体现在结果里。
        let dead = WarmTarget::new(client, "http://127.0.0.1:9/v1/embeddings", 4, false);
        let targets: Vec<WarmTarget> = [a, b, c, dead].into_iter().flatten().collect();
        assert_eq!(targets.len(), 4);
        let mut prober = WarmProber::new();
        let outcomes = prober.warm(targets).await;
        assert_eq!(outcomes.len(), 2, "{outcomes:?}");
        assert_eq!(heads.lock().unwrap().len(), 1);
        // 401 也说明连接已建好：算成功，不暂停。
        assert_eq!(
            (
                outcomes[0].origin.as_str(),
                outcomes[0].channel,
                outcomes[0].status
            ),
            (base.as_str(), 2, Some(401))
        );
        assert_eq!(
            (outcomes[0].paused_for, outcomes[0].error.as_deref()),
            (None, None)
        );
        let failed = &outcomes[1];
        assert_eq!((failed.channel, failed.status), (4, None));
        // 错误链分得清是哪一步失败（这里是建连被拒），而不只是「error sending request」。
        let error = failed.error.as_deref().unwrap_or_default();
        assert!(error.starts_with("error sending request: "), "{error}");
        assert!(error.to_ascii_lowercase().contains("connect"), "{error}");
    }

    /// HTTP/1.1 keep-alive 服务端：每个请求回 404 和一小段 JSON 错误体，统计 accept 次数与请求数。
    async fn keep_alive_server() -> (std::net::SocketAddr, Arc<AtomicUsize>, Arc<AtomicUsize>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let accepts = Arc::new(AtomicUsize::new(0));
        let requests = Arc::new(AtomicUsize::new(0));
        let (accepted, served) = (accepts.clone(), requests.clone());
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                accepted.fetch_add(1, Ordering::SeqCst);
                let served = served.clone();
                tokio::spawn(async move {
                    let mut pending: Vec<u8> = Vec::new();
                    let mut buf = [0u8; 4096];
                    loop {
                        // 请求都是不带请求体的 GET：读到空行就是一个完整请求。
                        let end = loop {
                            if let Some(i) = pending.windows(4).position(|w| w == b"\r\n\r\n") {
                                break i + 4;
                            }
                            match socket.read(&mut buf).await {
                                Ok(0) | Err(_) => return,
                                Ok(n) => pending.extend_from_slice(&buf[..n]),
                            }
                        };
                        pending.drain(..end);
                        served.fetch_add(1, Ordering::SeqCst);
                        let body = br#"{"error":"not found"}"#;
                        let head = format!(
                            "HTTP/1.1 404 Not Found\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
                            body.len()
                        );
                        if socket.write_all(head.as_bytes()).await.is_err()
                            || socket.write_all(body).await.is_err()
                        {
                            return;
                        }
                    }
                });
            }
        });
        (addr, accepts, requests)
    }

    #[tokio::test]
    async fn warm_probe_leaves_the_connection_in_the_pool_for_the_next_request() {
        let (addr, accepts, requests) = keep_alive_server().await;
        let base = format!("http://{addr}");
        let client = Client::new();
        let target =
            WarmTarget::new(client.clone(), &format!("{base}/v1/embeddings"), 1, false).unwrap();
        let outcomes = WarmProber::new().warm(vec![target]).await;
        assert_eq!(outcomes[0].status, Some(404), "{outcomes:?}");
        assert!(outcomes[0].error.is_none(), "{outcomes:?}");
        // 探针把响应体读完，连接回到池里：紧接着的业务请求复用它，服务端只 accept 过一次。
        for _ in 0..2 {
            let response = client
                .get(format!("{base}/v1/embeddings"))
                .send()
                .await
                .unwrap();
            assert_eq!(response.status().as_u16(), 404);
            response.bytes().await.unwrap();
        }
        assert_eq!(requests.load(Ordering::SeqCst), 3);
        assert_eq!(
            accepts.load(Ordering::SeqCst),
            1,
            "探针之后的请求重新建了连接"
        );
    }

    #[tokio::test]
    async fn warm_probe_sends_no_credentials_and_logs_only_origin_and_channel() {
        let (addr, heads) = recording_server(vec![UNAUTHORIZED]).await;
        let secret_endpoint =
            format!("http://alice:s3cret@{addr}/t0ken-123/v1/embeddings?api_key=q-secret");
        let target = WarmTarget::new(Client::new(), &secret_endpoint, 7, false).unwrap();
        let origin = format!("http://{addr}");
        assert_eq!(target.origin(), origin);
        assert_eq!(target.channel(), 7);
        let dead = WarmTarget::new(
            Client::new(),
            "https://alice:s3cret@127.0.0.1:9/t0ken-123/v1/rerank?api_key=q-secret",
            8,
            false,
        )
        .unwrap();
        let shown = format!("{target:?} {dead:?}");
        let outcomes = WarmProber::new().warm(vec![target, dead]).await;
        assert_eq!(outcomes.len(), 2);
        assert_eq!(outcomes[0].status, Some(401), "{outcomes:?}");
        assert!(outcomes[1].error.is_some(), "{outcomes:?}");
        // 日志只用 WarmOutcome 的字段，Debug 只有来源与渠道 ID：不含 userinfo、路径与查询。
        let shown = format!("{shown} {outcomes:?}");
        for secret in ["alice", "s3cret", "t0ken", "api_key", "q-secret", "/v1"] {
            assert!(!shown.contains(secret), "{secret} 出现在 {shown}");
        }
        assert!(
            shown.contains(&origin) && shown.contains("https://127.0.0.1:9"),
            "{shown}"
        );
        // 探针本身也不带任何凭据：只请求根路径（不带路径令牌与查询），没有 Authorization
        // （URL 里的 userinfo 不会被转成 Basic 认证）。
        let heads = heads.lock().unwrap();
        assert_eq!(heads.len(), 1);
        let head = heads[0].to_ascii_lowercase();
        assert!(head.starts_with("get / http/1.1\r\n"), "{head}");
        for secret in ["authorization", "t0ken", "q-secret", "alice", "s3cret"] {
            assert!(!head.contains(secret), "{secret} 出现在探针里：{head}");
        }
    }

    #[tokio::test]
    async fn warm_probe_pauses_origin_after_429() {
        // Retry-After：按它暂停，暂停期内不再发探针。
        let (addr, heads) = recording_server(vec![TOO_MANY]).await;
        let target =
            WarmTarget::new(Client::new(), &format!("http://{addr}/v1/rerank"), 1, false).unwrap();
        let mut prober = WarmProber::new();
        let first = prober.warm(vec![target.clone()]).await;
        assert_eq!(first[0].status, Some(429));
        assert_eq!(first[0].paused_for, Some(Duration::from_secs(120)));
        let second = prober.warm(vec![target.clone()]).await;
        assert_eq!(heads.lock().unwrap().len(), 1, "暂停期内又发了探针");
        assert_eq!((second[0].status, second[0].error.as_deref()), (None, None));
        let left = second[0].paused_for.expect("仍在暂停");
        assert!(
            left > Duration::from_secs(110) && left <= Duration::from_secs(120),
            "{left:?}"
        );
        // 没有 Retry-After：指数退避（60 s 起）。别的来源不受影响。
        let (bare, bare_heads) = recording_server(vec![TOO_MANY_BARE]).await;
        let other =
            WarmTarget::new(Client::new(), &format!("http://{bare}/v1/rerank"), 2, false).unwrap();
        let outcomes = prober.warm(vec![target, other]).await;
        assert_eq!(bare_heads.lock().unwrap().len(), 1);
        let other = outcomes.iter().find(|o| o.channel == 2).unwrap();
        assert_eq!(other.paused_for, Some(WARM_BACKOFF_BASE));
    }

    #[tokio::test]
    async fn warm_probe_keeps_the_429_pause_when_the_body_read_fails() {
        // 收到 429 + Retry-After 的响应头后连接被断开（错误体没读完）：状态码与 Retry-After 已在响应头里拿到，
        // 照样暂停 120 s，暂停期内不再发探针。
        let (addr, heads) = recording_server(vec![TOO_MANY_THEN_CLOSED]).await;
        let target =
            WarmTarget::new(Client::new(), &format!("http://{addr}/v1/rerank"), 1, false).unwrap();
        let mut prober = WarmProber::new();
        let first = prober.warm(vec![target.clone()]).await;
        assert_eq!(first[0].status, Some(429), "{first:?}");
        assert!(first[0].error.is_some(), "读体失败应记在结果里：{first:?}");
        assert_eq!(first[0].paused_for, Some(Duration::from_secs(120)));
        let second = prober.warm(vec![target]).await;
        assert_eq!(heads.lock().unwrap().len(), 1, "暂停期内又发了探针");
        assert!(second[0].paused_for.is_some());
    }

    #[tokio::test]
    async fn warm_probe_counts_one_strike_per_origin_per_round() {
        // 同一来源的多个目标（共享 client 与走代理的）一轮只发一个探针：后面排着的 401 / 429 都不会被发出，
        // 这一轮的暂停只由这一个响应决定（Retry-After 300 s），连续次数只加一。
        let (addr, heads) = recording_server(vec![TOO_MANY_300, UNAUTHORIZED, TOO_MANY_30]).await;
        let endpoint = format!("http://{addr}/v1/rerank");
        let targets: Vec<WarmTarget> = [(1, true), (2, false), (3, true)]
            .into_iter()
            .filter_map(|(channel, proxied)| {
                WarmTarget::new(Client::new(), &endpoint, channel, proxied)
            })
            .collect();
        let mut prober = WarmProber::new();
        let outcomes = prober.warm(targets.clone()).await;
        assert_eq!(heads.lock().unwrap().len(), 1);
        assert_eq!(outcomes.len(), 1);
        assert_eq!(
            (
                outcomes[0].channel,
                outcomes[0].status,
                outcomes[0].paused_for
            ),
            (2, Some(429), Some(Duration::from_secs(300)))
        );
        assert_eq!(prober.paused[&format!("http://{addr}")].strikes, 1);
        let next = prober.warm(targets).await;
        assert_eq!(heads.lock().unwrap().len(), 1, "暂停期内又发了探针");
        assert_eq!(next.len(), 1);
        assert!(next[0].paused_for.unwrap() > Duration::from_secs(290));
    }

    #[test]
    fn warm_pause_doubles_without_retry_after_and_clamps() {
        let now = Instant::now();
        let mut prober = WarmProber::new();
        let o = "https://api.example";
        assert_eq!(prober.pause(o, None, now), Duration::from_secs(60));
        assert_eq!(prober.pause(o, None, now), Duration::from_secs(120));
        assert_eq!(prober.pause(o, None, now), Duration::from_secs(240));
        for _ in 0..10 {
            prober.pause(o, None, now);
        }
        assert_eq!(prober.pause(o, None, now), WARM_BACKOFF_MAX);
        assert_eq!(
            prober.pause(o, Some(Duration::from_secs(7200)), now),
            WARM_BACKOFF_MAX
        );
        assert_eq!(
            prober.pause(o, Some(Duration::ZERO), now),
            Duration::from_secs(1)
        );
        assert_eq!(prober.remaining(o, now), Some(Duration::from_secs(1)));
        assert_eq!(prober.remaining(o, now + Duration::from_secs(1)), None);
        assert_eq!(prober.remaining("https://other.example", now), None);
    }

    #[tokio::test]
    async fn warm_pause_expires_and_success_resets_it() {
        let (addr, heads) = recording_server(vec![UNAUTHORIZED]).await;
        let target =
            WarmTarget::new(Client::new(), &format!("http://{addr}/v1/x"), 1, false).unwrap();
        let mut prober = WarmProber::new();
        // 一次已经过期的暂停：照常探，收到非 429 后清掉暂停记录（连续次数归零）。
        let past = Instant::now() - Duration::from_secs(5);
        prober.pause(target.origin(), Some(Duration::from_secs(1)), past);
        let outcomes = prober.warm(vec![target]).await;
        assert_eq!(outcomes[0].status, Some(401));
        assert_eq!(heads.lock().unwrap().len(), 1);
        assert!(prober.paused.is_empty());
    }

    #[test]
    fn error_body_copies_at_most_the_cap() {
        // 已有 6 KiB，下一块又是 6 KiB：只复制 2 KiB，缓冲区从不超过 8 KiB。
        let mut body = Vec::with_capacity(DRAIN_LIMIT_BYTES);
        let reserved = body.capacity();
        assert!(!append_capped(
            &mut body,
            &[b'a'; 6 * 1024],
            DRAIN_LIMIT_BYTES
        ));
        assert!(append_capped(
            &mut body,
            &[b'b'; 6 * 1024],
            DRAIN_LIMIT_BYTES
        ));
        assert_eq!(body.len(), DRAIN_LIMIT_BYTES);
        assert_eq!(body.capacity(), reserved, "不应为整块扩容");
        assert_eq!(body.iter().filter(|&&b| b == b'b').count(), 2 * 1024);
        // 已满之后的块一个字节也不复制。
        assert!(append_capped(&mut body, b"more", DRAIN_LIMIT_BYTES));
        assert_eq!(body.len(), DRAIN_LIMIT_BYTES);
    }

    #[tokio::test]
    async fn large_error_body_is_read_up_to_the_cap() {
        // 一次写出 64 KiB 的错误体（跨越 8 KiB 上限的大块）：读到的错误文本恰好 8 KiB。
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            let mut buf = [0u8; 4096];
            let _ = socket.read(&mut buf).await;
            let body = vec![b'x'; 64 * 1024];
            let head = format!(
                "HTTP/1.1 500 Internal Server Error\r\nContent-Length: {}\r\n\r\n",
                body.len()
            );
            let mut reply = head.into_bytes();
            reply.extend_from_slice(&body);
            let _ = socket.write_all(&reply).await;
            let _ = socket.shutdown().await;
        });
        let response = Client::new()
            .get(format!("http://{addr}/"))
            .send()
            .await
            .unwrap();
        let text = read_error_body_within(response, Duration::from_secs(2)).await;
        assert_eq!(text.len(), DRAIN_LIMIT_BYTES);
        assert!(text.bytes().all(|b| b == b'x'));
    }

    #[test]
    fn query_activity_clock_moves_forward() {
        note_query_activity();
        let idle = query_idle_for().expect("刚记过");
        assert!(idle < Duration::from_secs(5), "{idle:?}");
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
