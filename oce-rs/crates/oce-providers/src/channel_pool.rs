//! 模型分组的渠道运行时：限流（并发 / RPM / TPM）、冷却、选渠道与批次调度（设计 §5.2–§5.5）。
//!
//! 嵌入池与重排池共用这里的 [`ChannelSet`] 与 [`run_batches`]：
//! - 每个渠道一份 [`Channel`] 运行时状态（并发计数、RPM 令牌桶、可选 TPM、冷却、统计计数）；
//! - [`ChannelSet::select`] 按 priority 分层主备、同层按剩余额度比例选、并列轮询，并在选中时原子占用额度；
//! - [`run_batches`] 把一组条目放进共享队列，选渠道、按渠道的批大小取批、并发发送；
//!   失败的批整批放回队首，按失败类型让渠道冷却并换渠道重试。
//!
//! 时间一律用 `tokio::time::Instant`；冷却与等待时长集中在 [`PoolPolicy`]，测试里换成毫秒级即可。

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::future::BoxFuture;
use futures::stream::{FuturesUnordered, StreamExt};
use oce_core::credentials::ChannelRuntimeStats;
use oce_core::{OceError, OceResult};
use tokio::sync::Notify;
use tokio::time::Instant;

use crate::embed_throttle::EmbedThrottle;
use crate::http::{Ticket, truncate};

/// 冷却、等待与放弃条件（设计 §5.4）；默认值即设计值，测试里注入毫秒级的值。
#[derive(Debug, Clone, Copy)]
pub struct PoolPolicy {
    /// 429 无 `Retry-After` 时的冷却基数：2、4、8… 秒。
    pub rate_limit_cooldown_base: Duration,
    pub rate_limit_cooldown_max: Duration,
    /// 5xx / 408 / 超时 / 连接失败 / 响应格式错误的冷却基数：1、2、4… 秒。
    pub failure_cooldown_base: Duration,
    pub failure_cooldown_max: Duration,
    /// 401 / 403 / 404 的冷却。
    pub auth_cooldown: Duration,
    /// 检索路径里「所有渠道都不可放行」时最多等待的时长。
    pub retrieval_max_wait: Duration,
    /// 建索引路径：单个条目从首次 429 起等待超过它就放弃；整轮空转（没有在途请求也没有可放行渠道）同样以它为上限。
    pub index_rate_limit_patience: Duration,
    /// 建索引路径：同一条目非 429 失败累计 `max(index_min_failures, 2 × 渠道数)` 次放弃。
    pub index_min_failures: usize,
}

impl Default for PoolPolicy {
    fn default() -> Self {
        Self {
            rate_limit_cooldown_base: Duration::from_secs(2),
            rate_limit_cooldown_max: Duration::from_secs(60),
            failure_cooldown_base: Duration::from_secs(1),
            failure_cooldown_max: Duration::from_secs(30),
            auth_cooldown: Duration::from_secs(300),
            retrieval_max_wait: Duration::from_secs(2),
            index_rate_limit_patience: Duration::from_secs(180),
            index_min_failures: 3,
        }
    }
}

/// 一次 HTTP 尝试的失败分类（设计 §5.4 表）。
#[derive(Debug)]
pub(crate) enum AttemptFailure {
    /// 429：渠道冷却，立即换渠道。
    RateLimited {
        retry_after: Option<Duration>,
        message: String,
    },
    /// 5xx、408、409、超时、连接失败、响应格式 / 条数 / 维度错误：渠道冷却，换渠道。
    Transient(String),
    /// 401、403、404：长冷却并记 WARN，换渠道。
    Auth(String),
    /// 其它 4xx：请求本身的问题，不换渠道，直接返回。
    Fatal(OceError),
}

impl AttemptFailure {
    pub(crate) fn message(&self) -> String {
        match self {
            Self::RateLimited { message, .. } | Self::Auth(message) => message.clone(),
            Self::Transient(message) => message.clone(),
            Self::Fatal(error) => error.to_string(),
        }
    }

    /// 按 HTTP 状态码分类；`body` 只用于错误信息（截断）。
    pub(crate) fn from_status(status: u16, retry_after_secs: Option<f64>, body: &str) -> Self {
        let message = if body.is_empty() {
            format!("HTTP {status}")
        } else {
            format!("HTTP {status} {}", truncate(body, 300))
        };
        match status {
            429 => Self::RateLimited {
                retry_after: retry_after_secs
                    .filter(|s| s.is_finite() && *s >= 0.0)
                    .map(|s| Duration::from_secs_f64(s.min(3600.0))),
                message,
            },
            401 | 403 | 404 => Self::Auth(message),
            408 | 409 | 500..=599 => Self::Transient(message),
            _ => Self::Fatal(OceError::infra(message)),
        }
    }

    pub(crate) fn from_reqwest(error: reqwest::Error) -> Self {
        Self::Transient(error.without_url().to_string())
    }
}

/// 令牌桶：稳态每秒补 `rate_per_sec`，容量 `capacity`。
#[derive(Debug)]
pub(crate) struct TokenBucket {
    rate_per_sec: f64,
    capacity: f64,
    tokens: f64,
    last: Instant,
}

/// 桶容量 = 10 秒的稳态额度（设计 §5.2），至少 1。
const BUCKET_BURST_SECONDS: f64 = 10.0;

impl TokenBucket {
    pub(crate) fn per_minute(per_minute: u64) -> Self {
        let rate_per_sec = per_minute as f64 / 60.0;
        let capacity = (rate_per_sec * BUCKET_BURST_SECONDS).max(1.0);
        Self {
            rate_per_sec,
            capacity,
            tokens: capacity,
            last: Instant::now(),
        }
    }

    fn refill(&mut self, now: Instant) {
        let elapsed = now.saturating_duration_since(self.last).as_secs_f64();
        self.last = now;
        self.tokens = (self.tokens + elapsed * self.rate_per_sec).min(self.capacity);
    }

    /// 单次需求超过容量时按容量记，否则永远等不到。
    fn clamp(&self, need: f64) -> f64 {
        need.max(1.0).min(self.capacity)
    }

    /// 放行 `need` 还要等多久（先 refill）。
    fn wait_for(&mut self, need: f64, now: Instant) -> Duration {
        self.refill(now);
        let need = self.clamp(need);
        if self.tokens >= need {
            Duration::ZERO
        } else {
            Duration::from_secs_f64((need - self.tokens) / self.rate_per_sec)
        }
    }

    fn ratio(&self) -> f64 {
        (self.tokens / self.capacity).clamp(0.0, 1.0)
    }

    fn take(&mut self, need: f64) {
        self.tokens -= self.clamp(need);
    }

    /// 用实际用量结算：多用的记欠账，少用的退回（不超过容量）。
    fn settle(&mut self, reserved: f64, actual: f64) {
        let reserved = self.clamp(reserved);
        self.tokens = (self.tokens + reserved - actual).min(self.capacity);
    }
}

/// 构造渠道所需的静态参数与限制。
pub(crate) struct ChannelSpec {
    pub(crate) id: i64,
    pub(crate) name: String,
    pub(crate) kind: String,
    pub(crate) group_id: i64,
    pub(crate) priority: i64,
    /// 同时在途请求数上限；`None` = 不限。
    pub(crate) max_concurrency: Option<usize>,
    /// RPM；`None` = 不限。
    pub(crate) rpm: Option<u64>,
    /// 重排用的字符估算 TPM 桶；`None` = 不限（嵌入走 `embed_throttle`）。
    pub(crate) tpm_bucket: Option<u64>,
    pub(crate) embed_throttle: Option<EmbedThrottle>,
    pub(crate) timeout: Duration,
}

struct ChannelState {
    in_flight: usize,
    rpm: Option<TokenBucket>,
    tpm: Option<TokenBucket>,
    cooldown_until: Option<Instant>,
    consecutive_rate_limits: u32,
    consecutive_failures: u32,
}

/// 渠道运行时。限制与冷却都在进程内计数，热加载时随池整体重建。
pub(crate) struct Channel {
    pub(crate) id: i64,
    pub(crate) name: String,
    kind: String,
    group_id: i64,
    /// 在 [`ChannelSet`] 里的位置：嵌入池 / 重排池用它查渠道自己的请求参数。
    pub(crate) index: usize,
    pub(crate) priority: i64,
    max_concurrency: Option<usize>,
    pub(crate) timeout: Duration,
    pub(crate) embed_throttle: Option<EmbedThrottle>,
    state: Mutex<ChannelState>,
    requests: AtomicU64,
    successes: AtomicU64,
    rate_limited: AtomicU64,
    failures: AtomicU64,
    tokens: AtomicU64,
}

/// 渠道此刻能否放行一个请求。
enum Probe {
    /// 可以放行；`score` 为剩余额度比例（越大越空闲）。
    Ready { score: f64 },
    /// 要等这么久（冷却 / 令牌补足）。
    After(Duration),
    /// 并发名额已满，只能等别的请求结束（由通知唤醒）。
    Busy,
}

/// 探测选项。
#[derive(Clone, Copy)]
pub(crate) struct ProbeOptions {
    /// 嵌入 TPM 节流器的等待是否算入放行条件。文档路径 true；查询路径 false
    /// （检索不排在建索引的 token 额度后面，只记账，与单条凭据模式一致）。
    pub(crate) wait_embed_tpm: bool,
}

impl Channel {
    fn new(spec: ChannelSpec, index: usize) -> Self {
        Self {
            id: spec.id,
            name: spec.name,
            kind: spec.kind,
            group_id: spec.group_id,
            index,
            priority: spec.priority,
            max_concurrency: spec.max_concurrency.filter(|v| *v > 0),
            timeout: spec.timeout,
            embed_throttle: spec.embed_throttle,
            state: Mutex::new(ChannelState {
                in_flight: 0,
                rpm: spec.rpm.filter(|v| *v > 0).map(TokenBucket::per_minute),
                tpm: spec
                    .tpm_bucket
                    .filter(|v| *v > 0)
                    .map(TokenBucket::per_minute),
                cooldown_until: None,
                consecutive_rate_limits: 0,
                consecutive_failures: 0,
            }),
            requests: AtomicU64::new(0),
            successes: AtomicU64::new(0),
            rate_limited: AtomicU64::new(0),
            failures: AtomicU64::new(0),
            tokens: AtomicU64::new(0),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, ChannelState> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// 在已持锁的状态上评估放行条件（不修改额度，refill 除外）。
    fn evaluate(
        &self,
        state: &mut ChannelState,
        now: Instant,
        estimate: u64,
        options: ProbeOptions,
    ) -> Probe {
        if let Some(until) = state.cooldown_until {
            if until > now {
                return Probe::After(until - now);
            }
        }
        let mut wait = Duration::ZERO;
        let mut score = 1.0f64;
        if let Some(rpm) = state.rpm.as_mut() {
            wait = wait.max(rpm.wait_for(1.0, now));
            score = score.min(rpm.ratio());
        }
        if let Some(tpm) = state.tpm.as_mut() {
            wait = wait.max(tpm.wait_for(estimate as f64, now));
            score = score.min(tpm.ratio());
        }
        if let Some(throttle) = &self.embed_throttle {
            let (delay, ratio) = throttle.probe(estimate);
            if options.wait_embed_tpm {
                wait = wait.max(delay);
            }
            score = score.min(ratio);
        }
        if !wait.is_zero() {
            return Probe::After(wait);
        }
        if let Some(max) = self.max_concurrency {
            if state.in_flight >= max {
                return Probe::Busy;
            }
            score = score.min((max - state.in_flight) as f64 / max as f64);
        }
        Probe::Ready { score }
    }

    fn probe(&self, now: Instant, estimate: u64, options: ProbeOptions) -> Probe {
        let mut state = self.lock();
        self.evaluate(&mut state, now, estimate, options)
    }

    /// 再次评估并原子占用：并发名额 + 一个 RPM 令牌 + 重排 TPM 额度。
    fn try_acquire(
        self: &Arc<Self>,
        notify: &Arc<Notify>,
        now: Instant,
        estimate: u64,
        options: ProbeOptions,
    ) -> Option<Lease> {
        let mut state = self.lock();
        if !matches!(
            self.evaluate(&mut state, now, estimate, options),
            Probe::Ready { .. }
        ) {
            return None;
        }
        // 嵌入 TPM：在选中的同一刻预留 token（探测与预留之间被别人抢走额度则放弃本次，调用方重选）。
        let ticket = match &self.embed_throttle {
            Some(throttle) => Some(throttle.try_reserve(estimate, options.wait_embed_tpm)?),
            None => None,
        };
        state.in_flight += 1;
        if let Some(rpm) = state.rpm.as_mut() {
            rpm.take(1.0);
        }
        if let Some(tpm) = state.tpm.as_mut() {
            tpm.take(estimate as f64);
        }
        drop(state);
        self.requests.fetch_add(1, Ordering::Relaxed);
        Some(Lease {
            channel: self.clone(),
            notify: notify.clone(),
            ticket,
        })
    }

    /// 重排 TPM 桶按响应里的实际 token 数结算（`actual == 0` 表示没有用量，保持估算）。
    pub(crate) fn settle_tpm_bucket(&self, estimate: u64, actual: u64) {
        if actual == 0 {
            return;
        }
        if let Some(tpm) = self.lock().tpm.as_mut() {
            tpm.settle(estimate as f64, actual as f64);
        }
    }

    pub(crate) fn record_success(&self, tokens: u64) {
        self.successes.fetch_add(1, Ordering::Relaxed);
        self.tokens.fetch_add(tokens, Ordering::Relaxed);
        let mut state = self.lock();
        state.consecutive_rate_limits = 0;
        state.consecutive_failures = 0;
    }

    pub(crate) fn record_failure(&self, failure: &AttemptFailure, policy: &PoolPolicy) {
        if matches!(failure, AttemptFailure::Fatal(_)) {
            // 请求本身的问题：算失败，但不冷却渠道。
            self.failures.fetch_add(1, Ordering::Relaxed);
            return;
        }
        let now = Instant::now();
        let mut state = self.lock();
        let cooldown = match failure {
            AttemptFailure::RateLimited { retry_after, .. } => {
                self.rate_limited.fetch_add(1, Ordering::Relaxed);
                let step = state.consecutive_rate_limits;
                state.consecutive_rate_limits = step.saturating_add(1);
                retry_after
                    .map(|d| d.min(policy.rate_limit_cooldown_max))
                    .unwrap_or_else(|| {
                        policy
                            .rate_limit_cooldown_base
                            .saturating_mul(1u32 << step.min(16))
                            .min(policy.rate_limit_cooldown_max)
                    })
            }
            AttemptFailure::Transient(_) => {
                self.failures.fetch_add(1, Ordering::Relaxed);
                let step = state.consecutive_failures;
                state.consecutive_failures = step.saturating_add(1);
                policy
                    .failure_cooldown_base
                    .saturating_mul(1u32 << step.min(16))
                    .min(policy.failure_cooldown_max)
            }
            AttemptFailure::Auth(_) => {
                self.failures.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(
                    channel = %self.name,
                    credential_id = self.id,
                    cooldown_seconds = policy.auth_cooldown.as_secs_f64(),
                    "模型渠道鉴权或地址失败（401/403/404），进入长冷却"
                );
                policy.auth_cooldown
            }
            AttemptFailure::Fatal(_) => return,
        };
        let until = now + cooldown;
        state.cooldown_until = Some(state.cooldown_until.map_or(until, |old| old.max(until)));
    }

    fn stats(&self) -> ChannelRuntimeStats {
        let now = Instant::now();
        let (in_flight, cooldown) = {
            let state = self.lock();
            (
                state.in_flight,
                state
                    .cooldown_until
                    .map_or(0.0, |u| u.saturating_duration_since(now).as_secs_f64()),
            )
        };
        ChannelRuntimeStats {
            credential_id: self.id,
            kind: self.kind.clone(),
            group_id: self.group_id,
            name: self.name.clone(),
            requests: self.requests.load(Ordering::Relaxed),
            successes: self.successes.load(Ordering::Relaxed),
            rate_limited: self.rate_limited.load(Ordering::Relaxed),
            failures: self.failures.load(Ordering::Relaxed),
            in_flight: in_flight as u64,
            cooldown_seconds: cooldown,
            tokens: self.tokens.load(Ordering::Relaxed),
        }
    }
}

/// 占用中的并发名额；释放（含 future 被取消）时唤醒等待选渠道的调度循环。
pub(crate) struct Lease {
    channel: Arc<Channel>,
    notify: Arc<Notify>,
    /// 嵌入 TPM 节流器签发的预留凭据（响应后用于结算 / 回传 429）。
    ticket: Option<Ticket>,
}

impl Drop for Lease {
    fn drop(&mut self) {
        {
            let mut state = self.channel.lock();
            state.in_flight = state.in_flight.saturating_sub(1);
        }
        self.notify.notify_waiters();
    }
}

/// 选渠道的结果。
pub(crate) enum Selection {
    Acquired {
        lease: Lease,
        index: usize,
    },
    /// 现在没有可放行的渠道；`Some(d)` = 最早 `d` 之后可能放行，`None` = 只能等并发名额释放。
    Wait(Option<Duration>),
    /// 所有渠道都被排除（检索路径里每个渠道最多试一次）。
    Exhausted,
}

/// 一个分组的全部渠道，按 (priority, id) 升序。
pub(crate) struct ChannelSet {
    channels: Vec<Arc<Channel>>,
    /// 每一层（同 priority）在 `channels` 里的区间。
    tiers: Vec<std::ops::Range<usize>>,
    notify: Arc<Notify>,
    rr: AtomicUsize,
    pub(crate) policy: PoolPolicy,
}

impl ChannelSet {
    /// `specs` 必须已按 (priority, id) 升序排好；渠道的 `index` 即其在 `specs` 里的位置。
    pub(crate) fn new(specs: Vec<ChannelSpec>, policy: PoolPolicy) -> Self {
        let channels: Vec<Arc<Channel>> = specs
            .into_iter()
            .enumerate()
            .map(|(index, spec)| Arc::new(Channel::new(spec, index)))
            .collect();
        let mut tiers = Vec::new();
        let mut start = 0;
        for i in 1..=channels.len() {
            if i == channels.len() || channels[i].priority != channels[start].priority {
                tiers.push(start..i);
                start = i;
            }
        }
        Self {
            channels,
            tiers,
            notify: Arc::new(Notify::new()),
            rr: AtomicUsize::new(0),
            policy,
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.channels.len()
    }

    pub(crate) fn max_timeout(&self) -> Duration {
        self.channels
            .iter()
            .map(|c| c.timeout)
            .max()
            .unwrap_or(Duration::from_secs(60))
    }

    pub(crate) fn stats(&self) -> Vec<ChannelRuntimeStats> {
        self.channels.iter().map(|c| c.stats()).collect()
    }

    /// 按设计 §5.3 选渠道并占用额度。`estimate(channel)` 给出该渠道这一批的 token 预估；
    /// `excluded(index)` 为 true 的渠道不参与（检索路径里本次请求已失败过的渠道）。
    pub(crate) fn select(
        &self,
        estimate: &dyn Fn(&Channel) -> u64,
        excluded: &dyn Fn(usize) -> bool,
        options: ProbeOptions,
    ) -> Selection {
        // 并发竞争时 try_acquire 可能失败，重来；每一轮至少有一个渠道状态变化，次数很小。
        for _ in 0..8 {
            let now = Instant::now();
            let mut earliest: Option<Duration> = None;
            let mut any_candidate = false;
            let mut picked = None;
            'tiers: for tier in &self.tiers {
                let mut ready: Vec<(usize, f64)> = Vec::new();
                for index in tier.clone() {
                    if excluded(index) {
                        continue;
                    }
                    any_candidate = true;
                    let channel = &self.channels[index];
                    match channel.probe(now, estimate(channel), options) {
                        Probe::Ready { score } => ready.push((index, score)),
                        Probe::After(d) => {
                            earliest = Some(earliest.map_or(d, |e| e.min(d)));
                        }
                        Probe::Busy => {}
                    }
                }
                if ready.is_empty() {
                    continue;
                }
                // 剩余额度比例最大者胜出；并列（容差内）轮询，让无限制的渠道均分请求。
                let best = ready.iter().map(|(_, s)| *s).fold(f64::MIN, f64::max);
                let tied: Vec<usize> = ready
                    .iter()
                    .filter(|(_, s)| *s >= best - 1e-9)
                    .map(|(i, _)| *i)
                    .collect();
                let pick = tied[self.rr.fetch_add(1, Ordering::Relaxed) % tied.len()];
                picked = Some(pick);
                break 'tiers;
            }
            match picked {
                Some(index) => {
                    let channel = &self.channels[index];
                    if let Some(lease) =
                        channel.try_acquire(&self.notify, now, estimate(channel), options)
                    {
                        return Selection::Acquired { lease, index };
                    }
                }
                None if !any_candidate => return Selection::Exhausted,
                None => return Selection::Wait(earliest),
            }
        }
        Selection::Wait(Some(Duration::from_millis(1)))
    }
}

/// 调度模式（设计 §5.3、§5.4）。
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum DispatchMode {
    /// 建索引路径：不可放行时一直等（受耐心上限约束）。
    Index,
    /// 检索路径：最多等 `retrieval_max_wait`，每个渠道最多试一次，总耗时不超过渠道超时。
    Retrieval,
}

/// 一类批量工作（嵌入分段 / 重排文档）。条目用 `0..total` 的序号表示，结果由实现者自己按序号写回。
pub(crate) trait BatchWork: Sync {
    /// 该渠道此刻从队首最多取多少条（按它自己的 `max_batch_size` / `max_batch_chars`）。
    fn take_count(&self, channel: &Channel, queue: &VecDeque<usize>) -> usize;
    /// 单个条目的 token 估算。
    fn item_tokens(&self, item: usize) -> u64;
    /// 每个请求固定附带的 token 估算（如重排的查询文本）。
    fn base_tokens(&self) -> u64 {
        0
    }
    /// 发一次请求；成功时把结果写回并返回响应里的 token 数。校验（条数、维度、格式）失败应返回
    /// `Transient`，由调度器让渠道冷却并换渠道。
    fn send<'a>(
        &'a self,
        channel: &'a Channel,
        batch: &'a [usize],
        ticket: Option<Ticket>,
    ) -> BoxFuture<'a, Result<u64, AttemptFailure>>;
    /// 本次调度是否让嵌入 TPM 节流器的等待算入放行条件。
    fn wait_embed_tpm(&self) -> bool {
        true
    }
}

type Completed = (usize, Vec<usize>, Result<u64, AttemptFailure>);

struct Dispatch {
    mode: DispatchMode,
    policy: PoolPolicy,
    channel_count: usize,
    queue: VecDeque<usize>,
    failures: Vec<u32>,
    first_limited: Vec<Option<Instant>>,
    /// 检索路径：各条目已失败过的渠道位图。
    tried: Vec<u64>,
    last_error: Option<String>,
    max_failures: u32,
}

fn channel_bit(index: usize) -> u64 {
    1u64 << (index % 64)
}

impl Dispatch {
    fn give_up(&self, what: &str, reason: &str) -> OceError {
        let last = self.last_error.as_deref().unwrap_or("无");
        OceError::infra(format!("{what} 失败：{reason}（最后一次错误：{last}）"))
    }

    /// 处理一批失败：整批放回队首（保持原序），并检查放弃条件。
    fn on_failure(
        &mut self,
        what: &str,
        channel_index: usize,
        batch: Vec<usize>,
        failure: AttemptFailure,
    ) -> OceResult<()> {
        let now = Instant::now();
        self.last_error = Some(failure.message());
        if let AttemptFailure::Fatal(error) = failure {
            return Err(error);
        }
        let rate_limited = matches!(failure, AttemptFailure::RateLimited { .. });
        let mut abort: Option<String> = None;
        for &item in &batch {
            self.tried[item] |= channel_bit(channel_index);
            if rate_limited && self.mode == DispatchMode::Index {
                // 429 不计入失败次数，但从首次 429 起等待太久就放弃（对应原来的耐心重试）。
                let first = *self.first_limited[item].get_or_insert(now);
                if now.saturating_duration_since(first) > self.policy.index_rate_limit_patience {
                    abort = Some("持续被限流超过耐心上限".to_owned());
                }
            } else {
                self.failures[item] += 1;
                if self.failures[item] >= self.max_failures {
                    abort = Some(format!("同一批已失败 {} 次", self.failures[item]));
                }
            }
        }
        if let Some(reason) = abort {
            return Err(self.give_up(what, &reason));
        }
        for item in batch.into_iter().rev() {
            self.queue.push_front(item);
        }
        Ok(())
    }
}

/// 发送一个批并在释放名额之前记录渠道的成败（先记冷却再放名额，避免马上又选回故障渠道）。
async fn execute<W: BatchWork>(
    work: &W,
    policy: PoolPolicy,
    lease: Lease,
    index: usize,
    batch: Vec<usize>,
) -> Completed {
    let channel = lease.channel.clone();
    let result = work.send(&channel, &batch, lease.ticket).await;
    match &result {
        Ok(tokens) => channel.record_success(*tokens),
        Err(failure) => channel.record_failure(failure, &policy),
    }
    drop(lease);
    (index, batch, result)
}

/// 把 `0..total` 的条目分批发给渠道池，全部成功才返回 `Ok`。
pub(crate) async fn run_batches<W: BatchWork>(
    set: &ChannelSet,
    work: &W,
    total: usize,
    mode: DispatchMode,
    what: &str,
) -> OceResult<()> {
    if total == 0 {
        return Ok(());
    }
    let inner = run_inner(set, work, total, mode, what);
    match mode {
        DispatchMode::Index => inner.await,
        DispatchMode::Retrieval => tokio::time::timeout(set.max_timeout(), inner)
            .await
            .unwrap_or_else(|_| {
                Err(OceError::infra(format!(
                    "{what} 超时（渠道均未在限期内返回）"
                )))
            }),
    }
}

async fn run_inner<W: BatchWork>(
    set: &ChannelSet,
    work: &W,
    total: usize,
    mode: DispatchMode,
    what: &str,
) -> OceResult<()> {
    let n = set.len();
    let policy = set.policy;
    let mut state = Dispatch {
        mode,
        policy,
        channel_count: n,
        queue: (0..total).collect(),
        failures: vec![0; total],
        first_limited: vec![None; total],
        tried: vec![0; total],
        last_error: None,
        max_failures: match mode {
            DispatchMode::Index => {
                u32::try_from(policy.index_min_failures.max(2 * n)).unwrap_or(u32::MAX)
            }
            // 检索路径每个渠道最多试一次；只有一个渠道时允许再试一次。
            DispatchMode::Retrieval => {
                if n == 1 {
                    2
                } else {
                    u32::try_from(n).unwrap_or(u32::MAX)
                }
            }
        },
    };
    let options = ProbeOptions {
        wait_embed_tpm: work.wait_embed_tpm(),
    };
    let base = work.base_tokens();
    let mut inflight: FuturesUnordered<BoxFuture<'_, Completed>> = FuturesUnordered::new();
    let mut idle_waited = Duration::ZERO;

    loop {
        // 先登记通知再探测：探测之后、等待之前发生的释放不会丢。
        let notified = set.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        let mut wait_hint: Option<Duration> = None;
        while !state.queue.is_empty() {
            let head_tried = state.tried[state.queue[0]];
            let retrieval_exclusive = mode == DispatchMode::Retrieval && state.channel_count > 1;
            let queue = &state.queue;
            let estimate = |channel: &Channel| -> u64 {
                let count = work.take_count(channel, queue).clamp(1, queue.len());
                base + queue
                    .iter()
                    .take(count)
                    .map(|&item| work.item_tokens(item))
                    .sum::<u64>()
            };
            let excluded =
                |index: usize| retrieval_exclusive && head_tried & channel_bit(index) != 0;
            match set.select(&estimate, &excluded, options) {
                Selection::Acquired { lease, index } => {
                    let channel = lease.channel.clone();
                    let count = work
                        .take_count(&channel, &state.queue)
                        .clamp(1, state.queue.len());
                    let batch: Vec<usize> = state.queue.drain(..count).collect();
                    inflight.push(Box::pin(execute(work, policy, lease, index, batch)));
                }
                Selection::Wait(hint) => {
                    wait_hint = hint;
                    break;
                }
                Selection::Exhausted => {
                    return Err(state.give_up(what, "没有可再尝试的渠道"));
                }
            }
        }
        if state.queue.is_empty() && inflight.is_empty() {
            return Ok(());
        }

        if inflight.is_empty() {
            // 没有在途请求且没有可放行的渠道：空转等待。
            let remaining = match mode {
                DispatchMode::Retrieval => policy.retrieval_max_wait.saturating_sub(idle_waited),
                DispatchMode::Index => policy.index_rate_limit_patience.saturating_sub(idle_waited),
            };
            let hopeless = wait_hint.is_some_and(|hint| hint > remaining);
            if remaining.is_zero() || (mode == DispatchMode::Retrieval && hopeless) {
                return Err(state.give_up(what, "所有渠道均被限流或处于冷却，无法放行"));
            }
            let nap = wait_hint
                .map_or(Duration::from_secs(1), |h| h + Duration::from_millis(1))
                .min(Duration::from_secs(1))
                .min(remaining.max(Duration::from_millis(1)));
            let started = Instant::now();
            tokio::select! {
                () = &mut notified => {}
                () = tokio::time::sleep(nap) => {}
            }
            idle_waited += started.elapsed();
            continue;
        }

        idle_waited = Duration::ZERO;
        let completed = if state.queue.is_empty() {
            inflight.next().await
        } else {
            let nap = wait_hint
                .map_or(Duration::from_secs(1), |h| h + Duration::from_millis(1))
                .min(Duration::from_secs(1));
            tokio::select! {
                done = inflight.next() => done,
                () = &mut notified => None,
                () = tokio::time::sleep(nap) => None,
            }
        };
        if let Some((index, batch, Err(failure))) = completed {
            state.on_failure(what, index, batch, failure)?;
        }
    }
}
