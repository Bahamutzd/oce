//! 模型分组的渠道运行时：限流（并发 / RPM / TPM）、冷却、选渠道与批次调度（设计 §5.2–§5.5）。
//!
//! 嵌入池与重排池共用这里的 [`ChannelSet`] 与 [`run_batches`]：
//! - 每个渠道一份 [`Channel`] 运行时状态（并发计数、RPM 令牌桶、可选 TPM、冷却、统计计数）；
//! - [`ChannelSet::select`] 按 priority 分层主备、同层按剩余额度比例选、并列轮询，并在选中时原子占用额度；
//!   检索路径按渠道的检索优先级（`query_priority`，未设置时同 priority）分层，建索引路径按 priority；
//!   渠道用途（`purpose`）不含某条路径时，该渠道不进入这条路径的分层，也不计入它的渠道数与时间份额；
//! - [`run_batches`] 把一组条目放进共享队列，选渠道、按渠道的批大小取批、并发发送；
//!   失败的批整批放回队首，按失败类型让渠道冷却并换渠道重试。
//!
//! 时间一律用 `tokio::time::Instant`；冷却与等待时长集中在 [`PoolPolicy`]，测试里换成毫秒级即可。

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::FutureExt;
use futures::future::{AbortHandle, BoxFuture, abortable};
use futures::stream::{FuturesUnordered, StreamExt};
use oce_core::credentials::ChannelRuntimeStats;
use oce_core::{OceError, OceResult};
use tokio::sync::Notify;
use tokio::time::Instant;

use crate::channel_observe::{
    BatchEnd, BatchMeta, ChannelLimits, ChannelObserver, ChannelRuntimeReport, EmbedTraffic,
    HedgeEvent, InFlightClock,
};
use crate::embed_throttle::EmbedThrottle;
use crate::http::{Ticket, note_query_activity, truncate};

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
    /// RPM / TPM 的滑动窗口长度（服务商按「每分钟」计数，默认 60 秒；测试里缩短）。
    pub rate_window: Duration,
    /// 滑动窗口的安全余量：本地记录的是「发出」时间，上游看到的是「到达」时间，抖动会让上游窗口里多出几个请求。
    /// 窗口按 `rate_window + rate_window_slack` 计，保证上游任意 `rate_window` 内也不超限（默认 1 秒，约 1.7% 吞吐）。
    pub rate_window_slack: Duration,
    /// 建索引路径给检索预留的额度比例（预留 = max(1, 上限 × 比例)）：建索引最多用上限的 90%，
    /// 检索路径可以用满，满负荷建索引时检索仍有额度。
    pub index_reserve_ratio: f64,
    /// 检索路径整轮截止的上限（`EMBED_QUERY_DEADLINE_MS` / `RERANK_DEADLINE_MS`）；`None` = 不另设上限，
    /// 整轮截止 = 参与检索路径的渠道里最长的超时（原行为）。设了就取两者较小值：单次尝试按剩余预算分份
    /// （且不超过渠道自己的超时），故障切换、排队等待（`retrieval_max_wait` 也不会越过整轮截止）与对冲
    /// 都消耗同一份剩余预算。
    pub retrieval_deadline: Option<Duration>,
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
            rate_window: Duration::from_secs(60),
            rate_window_slack: Duration::from_secs(1),
            index_reserve_ratio: 0.1,
            retrieval_deadline: None,
        }
    }
}

/// 滑动窗口的默认长度；`ChannelSet::set_policy` 可按策略改。
const DEFAULT_RATE_WINDOW: Duration = Duration::from_secs(61);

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

/// 精确的滑动窗口计数：记录窗口内每次尝试的时间与用量，保证任意一个窗口长度（默认 60 秒）内的合计 ≤ 上限。
/// 服务商按「每分钟」严格计数时，令牌桶的突发容量会让任意 60 秒的放行量超过上限，所以不用令牌桶。
#[derive(Debug)]
pub(crate) struct SlidingWindow {
    window: Duration,
    limit: f64,
    /// (编号, 时间, 用量)，按时间升序。
    events: VecDeque<(u64, Instant, f64)>,
    sum: f64,
    next_id: u64,
    /// 见过的最大时间戳。调用方在拿锁之前取的 `now` 可能比别的调度更旧，内部时间必须单调不减：
    /// 否则乱序的旧时间戳会让窗口「回拨」，滑出的记录又变回窗口内、或同一段时间被重复计入。
    latest: Instant,
}

impl SlidingWindow {
    pub(crate) fn new(limit: u64, window: Duration) -> Self {
        Self {
            window,
            limit: limit as f64,
            events: VecDeque::new(),
            sum: 0.0,
            next_id: 0,
            latest: Instant::now(),
        }
    }

    /// 取单调不减的当前时间。
    fn tick(&mut self, now: Instant) -> Instant {
        if now > self.latest {
            self.latest = now;
        }
        self.latest
    }

    fn prune(&mut self, now: Instant) {
        let now = self.tick(now);
        while let Some(&(_, at, amount)) = self.events.front() {
            if now.saturating_duration_since(at) < self.window {
                break;
            }
            self.events.pop_front();
            self.sum -= amount;
        }
        if self.events.is_empty() {
            self.sum = 0.0;
        }
    }

    /// 本次可用的上限：建索引路径给检索留 `reserve_ratio`（至少 1 个单位）；上限太小留不出余量时不预留。
    fn cap(&self, reserve_ratio: f64) -> f64 {
        if reserve_ratio <= 0.0 {
            return self.limit;
        }
        let capped = self.limit - (self.limit * reserve_ratio).max(1.0);
        if capped < 1.0 { self.limit } else { capped }
    }

    /// 放行 `need` 还要等多久：等最早的若干条滑出窗口，直到 `合计 + need ≤ cap`。
    /// 单个请求超过整个上限时，只要窗口为空就放行（否则永远等不到）。
    fn wait_for(&mut self, need: f64, cap: f64, now: Instant) -> Duration {
        let now = self.tick(now);
        self.prune(now);
        let need = need.max(1.0);
        if self.events.is_empty() || self.sum + need <= cap {
            return Duration::ZERO;
        }
        let mut remaining = self.sum;
        for &(_, at, amount) in &self.events {
            remaining -= amount;
            if remaining <= 1e-9 || remaining + need <= cap {
                return (at + self.window).saturating_duration_since(now);
            }
        }
        Duration::ZERO
    }

    fn ratio(&self, cap: f64) -> f64 {
        ((cap - self.sum) / cap).clamp(0.0, 1.0)
    }

    /// 记一次尝试，返回编号（用于结算 / 退款）。
    fn take(&mut self, now: Instant, need: f64) -> u64 {
        let now = self.tick(now);
        self.prune(now);
        let amount = need.max(1.0);
        let id = self.next_id;
        self.next_id += 1;
        self.events.push_back((id, now, amount));
        self.sum += amount;
        id
    }

    /// 按实际用量修正编号为 `id` 的那一条；已滑出窗口（找不到）就什么都不改，绝不碰别的记录。
    fn settle(&mut self, id: u64, actual: f64) {
        if let Some(event) = self.events.iter_mut().find(|e| e.0 == id) {
            self.sum += actual - event.2;
            event.2 = actual;
        }
    }

    /// 撤销一次从未发出的尝试。
    fn remove(&mut self, id: u64) {
        if let Some(pos) = self.events.iter().position(|e| e.0 == id) {
            if let Some((_, _, amount)) = self.events.remove(pos) {
                self.sum -= amount;
            }
        }
    }
}

/// 构造渠道所需的静态参数与限制。
pub(crate) struct ChannelSpec {
    pub(crate) id: i64,
    pub(crate) name: String,
    pub(crate) kind: String,
    pub(crate) group_id: i64,
    pub(crate) priority: i64,
    /// 检索路径的优先级；`None` = 与 `priority` 相同。
    pub(crate) query_priority: Option<i64>,
    /// 是否参与检索路径 / 建索引路径（由渠道用途决定；重排渠道两者都为 true）。
    pub(crate) in_query_path: bool,
    pub(crate) in_index_path: bool,
    /// 同时在途请求数上限；`None` = 不限。
    pub(crate) max_concurrency: Option<usize>,
    /// RPM；`None` = 不限。
    pub(crate) rpm: Option<u64>,
    /// 重排用的字符估算 TPM 桶；`None` = 不限（嵌入走 `embed_throttle`）。
    pub(crate) tpm_bucket: Option<u64>,
    pub(crate) embed_throttle: Option<EmbedThrottle>,
    pub(crate) timeout: Duration,
    /// 生效的单请求条数 / 字符上限：只用于观测输出（真正的装批由嵌入池 / 重排池按渠道参数做）。
    pub(crate) max_batch_size: Option<usize>,
    pub(crate) max_batch_chars: Option<usize>,
}

struct ChannelState {
    in_flight: usize,
    /// 在途数对时间的积分：与 `in_flight` 在同一把锁里同步推进。
    clock: InFlightClock,
    rpm: Option<SlidingWindow>,
    tpm: Option<SlidingWindow>,
    cooldown_until: Option<Instant>,
    consecutive_rate_limits: u32,
    consecutive_failures: u32,
}

impl ChannelState {
    /// 在途数改为 `next`：先按旧值把上一段时间记进在途积分。用锁内现取的时间
    /// （调用方选渠道时取的 `now` 可能比别的线程已经记过的更旧）。
    fn set_in_flight(&mut self, next: usize, limit: Option<usize>) {
        self.clock.advance(Instant::now(), self.in_flight, limit);
        self.in_flight = next;
        self.clock.note(next);
    }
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
    /// 检索路径的生效优先级（未单独设置时等于 `priority`）。
    pub(crate) query_priority: i64,
    in_query_path: bool,
    in_index_path: bool,
    max_concurrency: Option<usize>,
    pub(crate) timeout: Duration,
    pub(crate) embed_throttle: Option<EmbedThrottle>,
    state: Mutex<ChannelState>,
    rate_limited: AtomicU64,
    failures: AtomicU64,
    max_batch_size: Option<usize>,
    max_batch_chars: Option<usize>,
    /// 请求数、成功数、token 与观测计数（耗时、条数分布、装批结束原因、分流量统计）。同一次派发 / 成功的
    /// 关联计数在这把锁里一起更新、快照一次读出（见 [`ChannelObserver`]）；与选渠道用的状态锁分开，不加重它的竞争。
    observer: Mutex<ChannelObserver>,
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
    /// 严格主备（建索引路径）：某层里有健康但并发占满的渠道时，不溢出到下一层，等名额释放再选；
    /// 只有该层全部在冷却或额度用尽才用下一层。检索路径为 false（延迟优先，主层占满可临时借用下一层）。
    pub(crate) strict_tiers: bool,
    /// 给检索预留的额度比例（建索引路径 = `PoolPolicy::index_reserve_ratio`，检索路径 = 0）。
    pub(crate) reserve_ratio: f64,
    /// 按检索优先级分层（检索路径 = true，建索引路径 = false 按 priority 分层）。
    pub(crate) query_tiers: bool,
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
            query_priority: spec.query_priority.unwrap_or(spec.priority),
            in_query_path: spec.in_query_path,
            in_index_path: spec.in_index_path,
            max_concurrency: spec.max_concurrency.filter(|v| *v > 0),
            timeout: spec.timeout,
            embed_throttle: spec.embed_throttle,
            state: Mutex::new(ChannelState {
                in_flight: 0,
                clock: InFlightClock::new(Instant::now()),
                rpm: spec
                    .rpm
                    .filter(|v| *v > 0)
                    .map(|v| SlidingWindow::new(v, DEFAULT_RATE_WINDOW)),
                tpm: spec
                    .tpm_bucket
                    .filter(|v| *v > 0)
                    .map(|v| SlidingWindow::new(v, DEFAULT_RATE_WINDOW)),
                cooldown_until: None,
                consecutive_rate_limits: 0,
                consecutive_failures: 0,
            }),
            rate_limited: AtomicU64::new(0),
            failures: AtomicU64::new(0),
            max_batch_size: spec.max_batch_size,
            max_batch_chars: spec.max_batch_chars,
            observer: Mutex::new(ChannelObserver::default()),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, ChannelState> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn observe(&self) -> std::sync::MutexGuard<'_, ChannelObserver> {
        self.observer.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// 一个真实 HTTP 请求即将发出：请求数与装批观测在同一个临界区里记。
    pub(crate) fn record_dispatch(&self, meta: &BatchMeta) {
        self.observe().record_dispatch(meta);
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
        let reserve = options.reserve_ratio;
        if let Some(rpm) = state.rpm.as_mut() {
            let cap = rpm.cap(reserve);
            wait = wait.max(rpm.wait_for(1.0, cap, now));
            score = score.min(rpm.ratio(cap));
        }
        if let Some(tpm) = state.tpm.as_mut() {
            let cap = tpm.cap(reserve);
            wait = wait.max(tpm.wait_for(estimate as f64, cap, now));
            score = score.min(tpm.ratio(cap));
        }
        if let Some(throttle) = &self.embed_throttle {
            let (delay, ratio) = throttle.probe(estimate, reserve);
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
            Some(throttle) => Some(throttle.try_reserve(
                estimate,
                options.wait_embed_tpm,
                options.reserve_ratio,
            )?),
            None => None,
        };
        let next = state.in_flight + 1;
        state.set_in_flight(next, self.max_concurrency);
        let rpm_taken = state.rpm.as_mut().map(|rpm| rpm.take(now, 1.0));
        let tpm_taken = state.tpm.as_mut().map(|tpm| tpm.take(now, estimate as f64));
        drop(state);
        Some(Lease {
            channel: self.clone(),
            notify: notify.clone(),
            ticket,
            started: false,
            rpm_taken,
            tpm_taken,
        })
    }

    /// 请求成功：成功数、耗时、token 在同一个临界区里记，再清零连续失败计数。
    pub(crate) fn record_success(&self, traffic: EmbedTraffic, elapsed: Duration, tokens: u64) {
        self.observe().record_success(traffic, elapsed, tokens);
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

    /// 状态与计数的一致快照：先取状态锁、再在持有它的同时取计数锁（全局只有这一处同时持有两把锁，
    /// 派发、成功、释放名额的路径都是各取各的、从不嵌套，所以不会死锁），读完立即释放，再由调用方构造报表。
    ///
    /// 同时持有两把锁才能保证跨锁字段的关联：真实请求必须先在状态锁里拿到名额（在途数、峰值随之更新），
    /// 才能在计数锁里记请求数；快照持有状态锁期间不会有新的名额发出，所以不会出现
    /// 「requests > 0 而 peak_in_flight = 0」这类不可能的组合。
    fn snapshot(&self) -> ChannelSnapshot {
        let state = self.lock();
        // 锁内取时间：别的线程可能刚用更新的时间戳推进过在途积分，锁外取的时间会比它旧。
        let now = Instant::now();
        let observer = self.observe().clone();
        // 失败数与限流数也在两把锁内读：请求必须先在计数锁里 `begin()` 才可能失败或被限流，
        // 持锁期间读到的失败计数不会超前于请求数。
        let rate_limited = self.rate_limited.load(Ordering::Relaxed);
        let failures = self.failures.load(Ordering::Relaxed);
        ChannelSnapshot {
            in_flight: state.in_flight,
            rate_limited,
            failures,
            cooldown: state
                .cooldown_until
                .map_or(0.0, |u| u.saturating_duration_since(now).as_secs_f64()),
            reading: state
                .clock
                .reading(now, state.in_flight, self.max_concurrency),
            observer,
        }
    }

    /// 原有统计 + 新增观测字段（一次一致快照）：同一份报告里请求数与各装批结束原因之和、成功数与耗时样本数、
    /// token 与各流量 token 之和互相一致，请求数与在途峰值也不会矛盾。
    fn runtime_report(&self) -> ChannelRuntimeReport {
        let snap = self.snapshot();
        let limits = ChannelLimits {
            max_concurrency: self.max_concurrency,
            max_batch_size: self.max_batch_size,
            max_batch_chars: self.max_batch_chars,
        };
        ChannelRuntimeReport {
            stats: self.runtime_stats(&snap),
            observation: snap.observer.snapshot(limits, snap.reading),
        }
    }

    fn stats(&self) -> ChannelRuntimeStats {
        let snap = self.snapshot();
        self.runtime_stats(&snap)
    }

    fn runtime_stats(&self, snap: &ChannelSnapshot) -> ChannelRuntimeStats {
        let observer = &snap.observer;
        ChannelRuntimeStats {
            credential_id: self.id,
            kind: self.kind.clone(),
            group_id: self.group_id,
            name: self.name.clone(),
            requests: observer.requests(),
            successes: observer.successes(),
            rate_limited: snap.rate_limited,
            failures: snap.failures,
            in_flight: snap.in_flight as u64,
            cooldown_seconds: snap.cooldown,
            tokens: observer.tokens(),
        }
    }
}

/// [`Channel::snapshot`] 的结果：锁已释放，报表在锁外构造。
struct ChannelSnapshot {
    in_flight: usize,
    rate_limited: u64,
    failures: u64,
    cooldown: f64,
    reading: crate::channel_observe::InFlightReading,
    observer: ChannelObserver,
}

/// 占用中的并发名额；释放（含 future 被取消）时唤醒等待选渠道的调度循环。
pub(crate) struct Lease {
    channel: Arc<Channel>,
    notify: Arc<Notify>,
    /// 嵌入 TPM 节流器签发的预留凭据（响应后用于结算 / 回传 429）。
    ticket: Option<Ticket>,
    /// 是否已开始 HTTP 尝试。没开始（整轮被取消、其它批次致命错误提前退出）就释放的 Lease
    /// 要退回预留的 RPM / TPM 额度。
    started: bool,
    rpm_taken: Option<u64>,
    tpm_taken: Option<u64>,
}

impl Lease {
    /// 重排 TPM 按响应里的实际 token 数结算**本次预留的那条事件**（`actual == 0` 表示没有用量，保持估算）。
    fn settle_tpm(&self, actual: u64) {
        if actual == 0 {
            return;
        }
        if let Some(id) = self.tpm_taken {
            if let Some(tpm) = self.channel.lock().tpm.as_mut() {
                tpm.settle(id, actual as f64);
            }
        }
    }

    /// 即将发出 HTTP 请求：此后额度视为已消耗，并计一次请求（与它的装批观测一起记）。
    fn begin(&mut self, meta: &BatchMeta) {
        self.started = true;
        self.channel.record_dispatch(meta);
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        {
            let mut state = self.channel.lock();
            let next = state.in_flight.saturating_sub(1);
            state.set_in_flight(next, self.channel.max_concurrency);
            if !self.started {
                if let (Some(id), Some(rpm)) = (self.rpm_taken, state.rpm.as_mut()) {
                    rpm.remove(id);
                }
                if let (Some(id), Some(tpm)) = (self.tpm_taken, state.tpm.as_mut()) {
                    tpm.remove(id);
                }
            }
        }
        if !self.started {
            if let (Some(ticket), Some(throttle)) = (self.ticket, &self.channel.embed_throttle) {
                throttle.release(ticket);
            }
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
    /// 现在没有可放行的渠道。`hint`：`Some(d)` = 定时因素（冷却 / 令牌补充）最早 `d` 之后可能放行；
    /// `busy`：存在健康但并发占满的渠道，名额释放（通知）就可能放行，不能仅凭 `hint` 判定无望。
    Wait {
        hint: Option<Duration>,
        busy: bool,
    },
    /// 所有渠道都被排除（检索路径里每个渠道最多试一次）。
    Exhausted,
}

/// 一个分组的全部渠道，按 (priority, id) 升序。
pub(crate) struct ChannelSet {
    channels: Vec<Arc<Channel>>,
    /// 建索引路径的分层：每层是同 priority 的渠道下标，层按 priority 升序、层内按 id 升序。
    /// 只含参与建索引路径的渠道。
    tiers: Vec<Vec<usize>>,
    /// 检索路径的分层：同上，但按检索优先级（`query_priority`，未设置时同 priority），只含参与检索路径的渠道。
    query_tiers: Vec<Vec<usize>>,
    /// 两条路径各自的渠道下标（按 `channels` 顺序）。
    index_members: Vec<usize>,
    query_members: Vec<usize>,
    notify: Arc<Notify>,
    /// 同层并列时的轮询游标，两条路径各一个：共用时交替的建索引与检索调用会互相错开相位，
    /// 让某一路径总落在同一个渠道上。
    rr: AtomicUsize,
    query_rr: AtomicUsize,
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
        let tiers = build_tiers(&channels, |c| c.in_index_path, |c| c.priority);
        let query_tiers = build_tiers(&channels, |c| c.in_query_path, |c| c.query_priority);
        let members = |keep: fn(&Channel) -> bool| -> Vec<usize> {
            (0..channels.len())
                .filter(|&i| keep(&channels[i]))
                .collect()
        };
        let index_members = members(|c| c.in_index_path);
        let query_members = members(|c| c.in_query_path);
        Self {
            channels,
            tiers,
            query_tiers,
            index_members,
            query_members,
            notify: Arc::new(Notify::new()),
            rr: AtomicUsize::new(0),
            query_rr: AtomicUsize::new(0),
            policy,
        }
    }

    /// 换策略（测试用）：同时把滑动窗口长度同步到各渠道。必须在首次使用前调用。
    pub(crate) fn set_policy(&mut self, policy: PoolPolicy) {
        self.policy = policy;
        for channel in &self.channels {
            let mut state = channel.lock();
            if let Some(window) = state.rpm.as_mut() {
                window.window = policy.rate_window + policy.rate_window_slack;
            }
            if let Some(window) = state.tpm.as_mut() {
                window.window = policy.rate_window + policy.rate_window_slack;
            }
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.channels.len()
    }

    /// 参与某条路径的渠道下标（`query` = 检索路径）。
    pub(crate) fn members(&self, query: bool) -> &[usize] {
        if query {
            &self.query_members
        } else {
            &self.index_members
        }
    }

    /// 检索路径前 `depth` 层（按检索优先级）的渠道下标（预热用：查询会先落在这些渠道上）。
    pub(crate) fn leading_query_channels(&self, depth: usize) -> Vec<usize> {
        self.query_tiers
            .iter()
            .take(depth)
            .flatten()
            .copied()
            .collect()
    }

    /// 参与某条路径的渠道里最长的超时（检索路径据此定整轮截止）。
    pub(crate) fn max_timeout(&self, query: bool) -> Duration {
        self.members(query)
            .iter()
            .map(|&i| self.channels[i].timeout)
            .max()
            .unwrap_or(Duration::from_secs(60))
    }

    pub(crate) fn stats(&self) -> Vec<ChannelRuntimeStats> {
        self.channels.iter().map(|c| c.stats()).collect()
    }

    /// 原有统计 + 新增观测字段（`GET /admin/model-groups/runtime`），每个渠道一份一致快照。
    pub(crate) fn runtime(&self) -> Vec<ChannelRuntimeReport> {
        self.channels.iter().map(|c| c.runtime_report()).collect()
    }

    /// 除 `chosen` 外，本轮截止前（`horizon` 内）还可能放行的渠道数：可用、并发占满（名额会释放）、
    /// 或冷却 / 额度等待在 `horizon` 内结束。401 长冷却这类在截止前不可能恢复的渠道不算，
    /// 否则它们会白白瓜分单次尝试的时间份额。
    pub(crate) fn count_recoverable(
        &self,
        chosen: usize,
        estimate: &dyn Fn(&Channel) -> u64,
        excluded: &dyn Fn(usize) -> bool,
        options: ProbeOptions,
        horizon: Duration,
    ) -> usize {
        let now = Instant::now();
        self.members(options.query_tiers)
            .iter()
            .copied()
            .filter(|&i| i != chosen && !excluded(i))
            .filter(|&i| {
                let channel = &self.channels[i];
                match channel.probe(now, estimate(channel), options) {
                    Probe::Ready { .. } | Probe::Busy => true,
                    Probe::After(d) => d < horizon,
                }
            })
            .count()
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
            let mut busy_any = false;
            let mut picked = None;
            let (tiers, rr) = if options.query_tiers {
                (&self.query_tiers, &self.query_rr)
            } else {
                (&self.tiers, &self.rr)
            };
            'tiers: for tier in tiers {
                let mut tier_busy = false;
                let mut ready: Vec<(usize, f64)> = Vec::new();
                for &index in tier {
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
                        Probe::Busy => {
                            tier_busy = true;
                            busy_any = true;
                        }
                    }
                }
                if ready.is_empty() {
                    if options.strict_tiers && tier_busy {
                        break 'tiers;
                    }
                    continue;
                }
                // 剩余额度比例最大者胜出；并列（容差内）轮询，让无限制的渠道均分请求。
                let best = ready.iter().map(|(_, s)| *s).fold(f64::MIN, f64::max);
                let tied: Vec<usize> = ready
                    .iter()
                    .filter(|(_, s)| *s >= best - 1e-9)
                    .map(|(i, _)| *i)
                    .collect();
                // 只有并列时才推进游标：单个候选的选择不应改变其它渠道轮到的次序。
                let pick = match tied.len() {
                    1 => tied[0],
                    n => tied[rr.fetch_add(1, Ordering::Relaxed) % n],
                };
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
                None => {
                    return Selection::Wait {
                        hint: earliest,
                        busy: busy_any,
                    };
                }
            }
        }
        Selection::Wait {
            hint: Some(Duration::from_millis(1)),
            busy: false,
        }
    }
}

/// 把参与该路径（`keep`）的渠道按 `key`（优先级）分层：层按 key 升序，层内按 (priority, id) 即 `channels` 的原有顺序。
fn build_tiers(
    channels: &[Arc<Channel>],
    keep: impl Fn(&Channel) -> bool,
    key: impl Fn(&Channel) -> i64,
) -> Vec<Vec<usize>> {
    let mut order: Vec<usize> = (0..channels.len())
        .filter(|&i| keep(&channels[i]))
        .collect();
    // 稳定排序：同 key 的渠道保持 `channels` 里的 (priority, id) 顺序。
    order.sort_by_key(|&i| key(&channels[i]));
    let mut tiers: Vec<Vec<usize>> = Vec::new();
    for i in order {
        match tiers.last_mut() {
            Some(tier) if key(&channels[tier[0]]) == key(&channels[i]) => tier.push(i),
            _ => tiers.push(vec![i]),
        }
    }
    tiers
}

/// 单次尝试的截止时间比整轮截止至少早这么多，保证单次尝试的超时先于整轮截止触发并走故障记账。
const ATTEMPT_MARGIN: Duration = Duration::from_millis(20);
/// 外层兜底超时相对整轮截止的宽限。
const OUTER_GRACE: Duration = Duration::from_millis(200);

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
    /// 观测用：这类工作的流量类型。
    fn traffic(&self) -> EmbedTraffic {
        EmbedTraffic::Query
    }
    /// 观测用：一批的字符数（不统计时为 0）。
    fn batch_chars(&self, _batch: &[usize]) -> u64 {
        0
    }
    /// 观测用：队列没取完、也不是失败重拆时，`take_count` 在 `count` 条处停下的原因。
    fn limit_end(&self, _channel: &Channel, _queue: &VecDeque<usize>, _count: usize) -> BatchEnd {
        BatchEnd::FullItems
    }
    /// 检索路径的延迟对冲阈值（只有查询嵌入给出）：某批的请求超过它仍未返回、且另一个渠道此刻可放行时，
    /// 向那个渠道并发发送同一批，先成功的一方胜出、另一方取消。`None` = 不对冲（默认）。
    fn hedge_after(&self) -> Option<Duration> {
        None
    }
}

type Completed = (usize, Vec<usize>, Result<u64, AttemptFailure>);
/// 一次尝试结束：(尝试编号, 结果)；`None` = 同批的另一方先成功，这次尝试被取消。
type Finished = (u64, Option<Completed>);

/// 开启对冲时的一个在途批次：主请求，以及至多一个对冲请求（同一批条目、不同渠道）。
struct Flight {
    batch: Vec<usize>,
    meta: BatchMeta,
    /// 主请求发出的时刻（对冲阈值从这里算）。
    started: Instant,
    /// 在途的尝试：(尝试编号, 渠道下标, 取消句柄)。
    attempts: Vec<(u64, usize, AbortHandle)>,
    primary: usize,
    /// 已发出的对冲请求：(尝试编号, 渠道下标)。
    hedge: Option<(u64, usize)>,
    /// 到点已检查过（发没发出都只检查一次）。
    checked: bool,
}

impl Flight {
    /// 还在等对冲时刻：只有主请求在途、还没检查过。
    fn hedgeable(&self) -> bool {
        !self.checked && self.hedge.is_none() && self.attempts.len() == 1
    }
}

/// 检索路径单次尝试的绝对截止 = min(份额截止, 整轮截止 − 余量)。份额 = 剩余预算 ÷（本次 + `others(剩余预算)`
/// 个本轮截止前还可能恢复的其它渠道），且不超过该渠道自己的 timeout；唯一可用的渠道拿满剩余预算。
fn share_deadline(
    deadline: Instant,
    timeout: Duration,
    others: impl FnOnce(Duration) -> usize,
) -> Instant {
    let now = Instant::now();
    let remaining = deadline.saturating_duration_since(now);
    let others = others(remaining);
    let limit = remaining.div_f64((others + 1) as f64).min(timeout);
    let latest = deadline.checked_sub(ATTEMPT_MARGIN).unwrap_or(deadline);
    (now + limit)
        .min(latest)
        .max(now + Duration::from_millis(1))
}

struct Dispatch {
    mode: DispatchMode,
    policy: PoolPolicy,
    channel_count: usize,
    queue: VecDeque<usize>,
    failures: Vec<u32>,
    first_limited: Vec<Option<Instant>>,
    /// 检索路径：各条目已失败过的渠道集合（按实际渠道数增长的位集合，不折叠）。
    tried: Vec<Vec<u64>>,
    last_error: Option<String>,
    max_failures: u32,
}

fn bit_is_set(words: &[u64], index: usize) -> bool {
    words
        .get(index / 64)
        .is_some_and(|word| (word >> (index % 64)) & 1 == 1)
}

/// 该渠道此刻会从队首取多少条：先按渠道自己的批大小 / 字符上限，再在遇到「已在该渠道失败过」的条目处截断
/// （检索路径：不能把已试过该渠道的条目又塞给它）。token 估算与实际取出的批共用这一个函数。
fn batch_len<W: BatchWork>(
    work: &W,
    channel: &Channel,
    queue: &VecDeque<usize>,
    tried: &[Vec<u64>],
    exclusive: bool,
) -> usize {
    let mut count = work.take_count(channel, queue).clamp(1, queue.len());
    if exclusive {
        if let Some(pos) = queue
            .iter()
            .take(count)
            .position(|&item| bit_is_set(&tried[item], channel.index))
        {
            count = pos.max(1);
        }
    }
    count
}

impl Dispatch {
    /// 观测用：从队首取 `count` 条的这一批为什么在这里结束。含此前失败放回队首的条目，
    /// 或检索路径在「已在该渠道失败过」的条目前截断（比渠道本来能取的少），都算失败重拆。
    fn batch_end<W: BatchWork>(&self, work: &W, channel: &Channel, count: usize) -> BatchEnd {
        let retried = self
            .queue
            .iter()
            .take(count)
            .any(|&item| self.failures[item] > 0 || self.first_limited[item].is_some());
        if retried {
            return BatchEnd::RetrySplit;
        }
        if count >= self.queue.len() {
            return BatchEnd::QueueDrained;
        }
        if count < work.take_count(channel, &self.queue) {
            return BatchEnd::RetrySplit;
        }
        work.limit_end(channel, &self.queue, count)
    }

    fn give_up(&self, what: &str, reason: &str) -> OceError {
        let last = self.last_error.as_deref().unwrap_or("无");
        OceError::infra(format!("{what} 失败：{reason}（最后一次错误：{last}）"))
    }

    /// 检索路径：记下该条目已在这个渠道失败过。
    fn mark_tried(&mut self, item: usize, channel_index: usize) {
        let words = &mut self.tried[item];
        if words.len() <= channel_index / 64 {
            words.resize(channel_index / 64 + 1, 0);
        }
        words[channel_index / 64] |= 1u64 << (channel_index % 64);
    }

    /// 对冲中的一方失败、同批另一方仍在途：记下错误、标记该渠道已试过并计一次失败，但不放回队列，
    /// 等另一方的结果（另一方也失败时再走 [`Self::on_failure`]）。请求本身的问题（Fatal）仍立即返回。
    fn on_sibling_failure(
        &mut self,
        channel_index: usize,
        batch: &[usize],
        failure: AttemptFailure,
    ) -> OceResult<()> {
        self.last_error = Some(failure.message());
        if let AttemptFailure::Fatal(error) = failure {
            return Err(error);
        }
        for &item in batch {
            self.mark_tried(item, channel_index);
            self.failures[item] += 1;
        }
        Ok(())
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
            if self.mode == DispatchMode::Retrieval {
                self.mark_tried(item, channel_index);
            }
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
    mut lease: Lease,
    index: usize,
    batch: Vec<usize>,
    attempt_deadline: Option<Instant>,
    meta: BatchMeta,
) -> Completed {
    // 第一次被 poll 才真正开始 HTTP 尝试：之前被丢弃的 Lease 会退回预留的额度。
    lease.begin(&meta);
    if attempt_deadline.is_some() {
        // 检索路径（查询嵌入 / 重排）的真实 HTTP 尝试：连接预热据此判断查询连接是否空闲（缓存命中不算）。
        note_query_activity();
    }
    let channel = lease.channel.clone();
    let started = Instant::now();
    let result = match attempt_deadline {
        // 检索路径：单次尝试有绝对截止时间（总预算的一份，且早于整轮截止）。超时按超时故障走失败记账与冷却，
        // 再切下一个渠道，而不是等外层整体超时把整轮取消（那样挂起的渠道既没有失败计数也没有冷却）。
        Some(deadline) => {
            match tokio::time::timeout_at(deadline, work.send(&channel, &batch, lease.ticket)).await
            {
                Ok(result) => result,
                Err(_) => Err(AttemptFailure::Transient(
                    "request timed out (retrieval budget)".to_owned(),
                )),
            }
        }
        None => work.send(&channel, &batch, lease.ticket).await,
    };
    match &result {
        Ok(tokens) => {
            lease.settle_tpm(*tokens);
            channel.record_success(meta.traffic, started.elapsed(), *tokens);
        }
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
    match mode {
        DispatchMode::Index => run_inner(set, work, total, mode, what, None).await,
        DispatchMode::Retrieval => {
            // 整轮截止时间在入口确定一次，向下传递；单次尝试与 `run_inner` 内部的兜底都用它。
            // 外层再留一小段宽限作最后的保险（正常情况下内部先到期并做完失败记账）。
            let budget = set.max_timeout(true);
            let budget = set
                .policy
                .retrieval_deadline
                .map_or(budget, |cap| cap.min(budget));
            let deadline = Instant::now() + budget;
            let inner = run_inner(set, work, total, mode, what, Some(deadline));
            tokio::time::timeout_at(deadline + OUTER_GRACE, inner)
                .await
                .unwrap_or_else(|_| {
                    Err(OceError::infra(format!(
                        "{what} 超时（渠道均未在限期内返回）"
                    )))
                })
        }
    }
}

async fn run_inner<W: BatchWork>(
    set: &ChannelSet,
    work: &W,
    total: usize,
    mode: DispatchMode,
    what: &str,
    deadline: Option<Instant>,
) -> OceResult<()> {
    // 只数参与本路径的渠道：放弃次数、检索路径「每个渠道试一次」都以它为准。
    let n = set.members(mode == DispatchMode::Retrieval).len();
    let policy = set.policy;
    let mut state = Dispatch {
        mode,
        policy,
        channel_count: n,
        queue: (0..total).collect(),
        failures: vec![0; total],
        first_limited: vec![None; total],
        tried: vec![Vec::new(); total],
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
        strict_tiers: mode == DispatchMode::Index,
        reserve_ratio: if mode == DispatchMode::Index {
            policy.index_reserve_ratio
        } else {
            0.0
        },
        query_tiers: mode == DispatchMode::Retrieval,
    };
    let base = work.base_tokens();
    let traffic = work.traffic();
    // 建索引路径没有整轮截止：用一个到不了的时间点占位。
    let expire_at = deadline.unwrap_or_else(|| Instant::now() + Duration::from_secs(86_400 * 365));
    // 在途尝试所在的渠道（整轮截止时对未完成的尝试按超时故障记账）。
    let mut in_flight_channels: Vec<usize> = Vec::new();
    let mut inflight: FuturesUnordered<BoxFuture<'_, Finished>> = FuturesUnordered::new();
    let mut idle_waited = Duration::ZERO;
    // 延迟对冲：只在检索路径、本路径不止一个渠道、且工作类型给出阈值（查询嵌入）时启用。
    // 每次调用最多额外发一次；对冲请求与普通请求一样经 `select` 准入（并发、RPM / TPM、冷却）。
    let hedge_after = match mode {
        DispatchMode::Retrieval if n > 1 => work.hedge_after().filter(|after| !after.is_zero()),
        _ => None,
    };
    let mut hedge_budget = u32::from(hedge_after.is_some());
    let mut flights: Vec<Flight> = Vec::new();
    let mut next_attempt: u64 = 0;

    loop {
        // 先登记通知再探测：探测之后、等待之前发生的释放不会丢。
        let notified = set.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        let mut wait_hint: Option<Duration> = None;
        let mut wait_busy = false;
        while !state.queue.is_empty() {
            let retrieval_exclusive = mode == DispatchMode::Retrieval && state.channel_count > 1;
            let tried = &state.tried;
            let head_tried: &[u64] = &tried[state.queue[0]];
            let queue = &state.queue;
            let estimate = |channel: &Channel| -> u64 {
                let count = batch_len(work, channel, queue, tried, retrieval_exclusive);
                base + queue
                    .iter()
                    .take(count)
                    .map(|&item| work.item_tokens(item))
                    .sum::<u64>()
            };
            let excluded = |index: usize| retrieval_exclusive && bit_is_set(head_tried, index);
            match set.select(&estimate, &excluded, options) {
                Selection::Acquired { lease, index } => {
                    let channel = lease.channel.clone();
                    let count = batch_len(
                        work,
                        &channel,
                        &state.queue,
                        &state.tried,
                        retrieval_exclusive,
                    );
                    // 检索路径：单次尝试的绝对截止见 `share_deadline`（剩余预算按本轮截止前还可能恢复的
                    // 渠道数分份）。建索引路径不受影响（仍按渠道 timeout）。
                    let attempt_deadline = deadline.map(|deadline| {
                        share_deadline(deadline, channel.timeout, |remaining| {
                            set.count_recoverable(index, &estimate, &excluded, options, remaining)
                        })
                    });
                    in_flight_channels.push(index);
                    let end = state.batch_end(work, &channel, count);
                    let batch: Vec<usize> = state.queue.drain(..count).collect();
                    let meta = BatchMeta {
                        items: batch.len(),
                        chars: work.batch_chars(&batch),
                        end,
                        traffic,
                    };
                    let attempt = next_attempt;
                    next_attempt += 1;
                    if hedge_after.is_none() {
                        let run =
                            execute(work, policy, lease, index, batch, attempt_deadline, meta);
                        inflight.push(Box::pin(run.map(move |done| (attempt, Some(done)))));
                    } else {
                        // 可能被对冲：留一份批次，尝试可取消（另一方先成功时取消它）。
                        let run = execute(
                            work,
                            policy,
                            lease,
                            index,
                            batch.clone(),
                            attempt_deadline,
                            meta,
                        );
                        let (run, abort) = abortable(run);
                        flights.push(Flight {
                            batch,
                            meta,
                            started: Instant::now(),
                            attempts: vec![(attempt, index, abort)],
                            primary: index,
                            hedge: None,
                            checked: false,
                        });
                        inflight.push(Box::pin(run.map(move |done| (attempt, done.ok()))));
                    }
                }
                Selection::Wait { hint, busy } => {
                    wait_hint = hint;
                    wait_busy = busy;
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
            // 有健康但并发占满的渠道时，名额释放（通知）可能随时放行，不能只凭定时提示判定无望。
            let hopeless = !wait_busy && wait_hint.is_some_and(|hint| hint > remaining);
            let past_deadline = deadline.is_some_and(|d| Instant::now() >= d);
            if remaining.is_zero() || past_deadline || (mode == DispatchMode::Retrieval && hopeless)
            {
                return Err(state.give_up(what, "所有渠道均被限流或处于冷却，无法放行"));
            }
            // 检索路径的空转等待也不越过整轮截止（截止很短时，例如设了 `retrieval_deadline`，
            // 到点即放弃，而不是睡满一个冷却提示再由外层兜底超时截断）。
            let to_deadline = deadline.map_or(Duration::MAX, |d| {
                d.saturating_duration_since(Instant::now())
            });
            let nap = wait_hint
                .map_or(Duration::from_secs(1), |h| h + Duration::from_millis(1))
                .min(Duration::from_secs(1))
                .min(remaining.max(Duration::from_millis(1)))
                .min(to_deadline.max(Duration::from_millis(1)));
            let started = Instant::now();
            tokio::select! {
                () = &mut notified => {}
                () = tokio::time::sleep(nap) => {}
            }
            idle_waited += started.elapsed();
            continue;
        }

        idle_waited = Duration::ZERO;
        let nap = wait_hint
            .map_or(Duration::from_secs(1), |h| h + Duration::from_millis(1))
            .min(Duration::from_secs(1));
        let queue_empty = state.queue.is_empty();
        // 最早到点的对冲时刻（未开启对冲、预算已用完或没有等待对冲的批次时为 `None`）。
        let hedge_at = match hedge_after {
            Some(after) if hedge_budget > 0 => flights
                .iter()
                .filter(|f| f.hedgeable())
                .map(|f| f.started + after)
                .min(),
            _ => None,
        };
        let mut hedge_due = false;
        let completed = tokio::select! {
            done = inflight.next() => done,
            () = &mut notified, if !queue_empty => None,
            () = tokio::time::sleep(nap), if !queue_empty => None,
            () = tokio::time::sleep_until(hedge_at.unwrap_or(expire_at)), if hedge_at.is_some() => {
                hedge_due = true;
                None
            }
            () = tokio::time::sleep_until(expire_at) => {
                // 整轮截止仍有未完成的尝试（正常情况下单次尝试的截止更早、已经记过账）：
                // 按超时故障记账并冷却，避免挂起的渠道没有任何记录、后续检索反复耗满预算。
                // 只在这个超时路径里记；调用方主动取消（future 被丢弃）不会走到这里。
                for &channel_index in &in_flight_channels {
                    set.channels[channel_index].record_failure(
                        &AttemptFailure::Transient("request timed out (retrieval budget)".into()),
                        &policy,
                    );
                }
                return Err(state.give_up(what, "整轮检索预算已用完"));
            }
        };
        if hedge_due {
            let now = Instant::now();
            let due = hedge_after.and_then(|after| {
                flights
                    .iter()
                    .position(|f| f.hedgeable() && f.started + after <= now)
            });
            if let Some(pos) = due {
                let flight = &mut flights[pos];
                flight.checked = true;
                let primary = flight.primary;
                let batch = &flight.batch;
                let tried = &state.tried;
                // 对冲发往主请求以外、这批条目还没失败过的渠道；准入与普通请求完全相同。
                let excluded = |index: usize| {
                    index == primary || batch.iter().any(|&item| bit_is_set(&tried[item], index))
                };
                let tokens = base
                    + batch
                        .iter()
                        .map(|&item| work.item_tokens(item))
                        .sum::<u64>();
                let estimate = |_: &Channel| tokens;
                let acquired = match set.select(&estimate, &excluded, options) {
                    Selection::Acquired { lease, index } => {
                        // 对冲必须一次发出整批（同一批条目才能互相替代）：装不下就放弃，
                        // 未开始的 Lease 随之丢弃并退回预留的额度。
                        let whole: VecDeque<usize> = batch.iter().copied().collect();
                        (work.take_count(&lease.channel, &whole) >= batch.len())
                            .then_some((lease, index))
                    }
                    Selection::Wait { .. } | Selection::Exhausted => None,
                };
                match acquired {
                    Some((lease, index)) => {
                        let attempt_deadline = deadline.map(|deadline| {
                            share_deadline(deadline, lease.channel.timeout, |remaining| {
                                set.count_recoverable(
                                    index, &estimate, &excluded, options, remaining,
                                )
                            })
                        });
                        set.channels[primary]
                            .observe()
                            .record_hedge(HedgeEvent::Triggered);
                        set.channels[index].observe().record_hedge(HedgeEvent::Sent);
                        let attempt = next_attempt;
                        next_attempt += 1;
                        let run = execute(
                            work,
                            policy,
                            lease,
                            index,
                            flight.batch.clone(),
                            attempt_deadline,
                            flight.meta,
                        );
                        let (run, abort) = abortable(run);
                        flight.attempts.push((attempt, index, abort));
                        flight.hedge = Some((attempt, index));
                        in_flight_channels.push(index);
                        inflight.push(Box::pin(run.map(move |done| (attempt, done.ok()))));
                        hedge_budget -= 1;
                    }
                    None => set.channels[primary]
                        .observe()
                        .record_hedge(HedgeEvent::Skipped),
                }
            }
            continue;
        }
        let Some((attempt, outcome)) = completed else {
            continue;
        };
        // 被取消的一方（同批另一方先成功）：取消时已从在途渠道里移除，没有结果要处理。
        let Some((index, batch, result)) = outcome else {
            continue;
        };
        if let Some(pos) = in_flight_channels.iter().position(|&i| i == index) {
            in_flight_channels.swap_remove(pos);
        }
        let flight = flights
            .iter()
            .position(|f| f.attempts.iter().any(|a| a.0 == attempt));
        match (flight, result) {
            (None, Ok(_)) => {}
            (None, Err(failure)) => state.on_failure(what, index, batch, failure)?,
            (Some(pos), Ok(_)) => {
                // 先成功的一方胜出（结果已由它写回）：取消同批的另一方，它不记成功也不记失败。
                let flight = flights.swap_remove(pos);
                for (other, other_index, abort) in &flight.attempts {
                    if *other == attempt {
                        continue;
                    }
                    abort.abort();
                    if let Some(p) = in_flight_channels.iter().position(|i| i == other_index) {
                        in_flight_channels.swap_remove(p);
                    }
                }
                match flight.hedge {
                    Some((hedge, hedge_index)) if hedge == attempt => {
                        set.channels[hedge_index]
                            .observe()
                            .record_hedge(HedgeEvent::Won);
                    }
                    Some(_) => set.channels[flight.primary]
                        .observe()
                        .record_hedge(HedgeEvent::PrimaryWon),
                    None => {}
                }
            }
            (Some(pos), Err(failure)) => {
                flights[pos].attempts.retain(|a| a.0 != attempt);
                if flights[pos].attempts.is_empty() {
                    flights.swap_remove(pos);
                    state.on_failure(what, index, batch, failure)?;
                } else {
                    // 同批另一方仍在途：只记这次失败（渠道已在 `execute` 里冷却），不放回队列，等另一方。
                    state.on_sibling_failure(index, &batch, failure)?;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(rpm: Option<u64>, tpm_bucket: Option<u64>, tpm_embed: Option<u64>) -> ChannelSpec {
        ChannelSpec {
            id: 1,
            name: "c".into(),
            kind: "embed".into(),
            group_id: 1,
            priority: 1,
            query_priority: None,
            in_query_path: true,
            in_index_path: true,
            max_concurrency: Some(50),
            rpm,
            tpm_bucket,
            embed_throttle: tpm_embed.and_then(|tpm| {
                EmbedThrottle::new(crate::embed_throttle::ThrottleConfig {
                    tokens_per_minute: tpm,
                    burst_tokens: 0,
                    optimistic_start: false,
                })
            }),
            timeout: Duration::from_secs(5),
            max_batch_size: None,
            max_batch_chars: None,
        }
    }

    const OPTIONS: ProbeOptions = ProbeOptions {
        wait_embed_tpm: true,
        strict_tiers: false,
        reserve_ratio: 0.0,
        query_tiers: false,
    };

    fn pick(set: &ChannelSet, estimate: u64) -> Selection {
        set.select(&|_| estimate, &|_| false, OPTIONS)
    }

    fn test_meta() -> BatchMeta {
        BatchMeta {
            items: 1,
            chars: 0,
            end: BatchEnd::QueueDrained,
            traffic: EmbedTraffic::Query,
        }
    }

    /// 并发派发 / 成功的同时反复取运行时快照：同一份报告里请求数 = 各装批结束原因之和 = 条数分布样本数
    /// = 各流量请求数之和，成功数 = 耗时样本数，token = 各流量 token 之和。原先这些是分开更新、分开读取的
    /// 原子计数，采样时会读到「请求数还没加、结束原因已经加了」的矛盾快照。
    #[test]
    fn runtime_snapshot_keeps_related_counters_consistent() {
        let set = Arc::new(ChannelSet::new(
            vec![spec(None, None, None)],
            PoolPolicy::default(),
        ));
        let ends = [
            BatchEnd::FullItems,
            BatchEnd::FullChars,
            BatchEnd::QueueDrained,
            BatchEnd::RetrySplit,
        ];
        let traffics = [
            EmbedTraffic::IndexContent,
            EmbedTraffic::IndexPath,
            EmbedTraffic::Query,
        ];
        const ROUNDS: usize = 20_000;
        let writers: Vec<_> = (0..4)
            .map(|w| {
                let set = set.clone();
                std::thread::spawn(move || {
                    let channel = &set.channels[0];
                    for i in 0..ROUNDS {
                        let meta = BatchMeta {
                            items: 1 + (i + w) % 30,
                            chars: 7,
                            end: ends[(i + w) % ends.len()],
                            traffic: traffics[(i + w) % traffics.len()],
                        };
                        channel.record_dispatch(&meta);
                        if i % 3 != 0 {
                            channel.record_success(meta.traffic, Duration::from_millis(3), 11);
                        }
                    }
                })
            })
            .collect();
        let check = |report: &ChannelRuntimeReport| {
            let (s, o) = (&report.stats, &report.observation);
            let e = &o.batch_end;
            let t = &o.traffic;
            let ends = e.full_items + e.full_chars + e.queue_drained + e.retry_split;
            let items: u64 = o.batch_items_buckets.iter().map(|b| b.count).sum();
            let traffic_requests =
                t.index_content.requests + t.index_path.requests + t.query.requests;
            let latencies: u64 = o.latency_ms_buckets.iter().map(|b| b.count).sum();
            let traffic_tokens = t.index_content.tokens + t.index_path.tokens + t.query.tokens;
            assert_eq!(ends, s.requests, "{report:?}");
            assert_eq!(items, s.requests, "{report:?}");
            assert_eq!(traffic_requests, s.requests, "{report:?}");
            assert_eq!(o.batch_chars_sum, 7 * s.requests, "{report:?}");
            assert_eq!(latencies, s.successes, "{report:?}");
            assert_eq!(o.latency_ms_sum, 3 * s.successes, "{report:?}");
            assert_eq!(traffic_tokens, s.tokens, "{report:?}");
            assert_eq!(s.tokens, 11 * s.successes, "{report:?}");
        };
        while !writers.iter().all(|w| w.is_finished()) {
            check(&set.runtime()[0]);
        }
        for w in writers {
            w.join().unwrap();
        }
        let report = &set.runtime()[0];
        check(report);
        assert_eq!(report.stats.requests, (4 * ROUNDS) as u64);
        assert_eq!(set.stats()[0].requests, (4 * ROUNDS) as u64);
    }

    /// 经过真实的名额获取 / 释放（`select` 拿租约、`begin` 记请求、drop 归还）时并发取快照：
    /// 请求数大于 0 时在途峰值至少为 1，当前在途数不超过峰值。原先先读状态、释放后再读计数，
    /// 中间有请求拿到名额并记数时会读到「requests=1、peak_in_flight=0」。每轮新建渠道，
    /// 让快照反复落在「第一次拿名额」前后。
    #[test]
    fn runtime_snapshot_orders_requests_after_lease_acquisition() {
        for round in 0..500 {
            let set = Arc::new(ChannelSet::new(
                vec![spec(None, None, None)],
                PoolPolicy::default(),
            ));
            let worker = {
                let set = set.clone();
                std::thread::spawn(move || {
                    for _ in 0..3 {
                        match pick(&set, 1) {
                            Selection::Acquired { mut lease, .. } => {
                                lease.begin(&test_meta());
                                drop(lease);
                            }
                            _ => panic!("应放行"),
                        }
                    }
                })
            };
            loop {
                let finished = worker.is_finished();
                let report = &set.runtime()[0];
                let (s, o) = (&report.stats, &report.observation);
                if s.requests > 0 {
                    assert!(o.peak_in_flight >= 1, "第 {round} 轮：{report:?}");
                }
                assert!(s.in_flight <= o.peak_in_flight, "第 {round} 轮：{report:?}");
                if finished {
                    break;
                }
            }
            worker.join().unwrap();
            let report = &set.runtime()[0];
            assert_eq!(
                (report.stats.requests, report.stats.in_flight),
                (3, 0),
                "第 {round} 轮"
            );
            assert_eq!(report.observation.peak_in_flight, 1, "第 {round} 轮");
        }
    }

    #[test]
    fn purpose_filters_tiers_members_and_timeouts() {
        let mk = |id: i64, priority: i64, query: bool, index: bool, secs: u64| ChannelSpec {
            id,
            priority,
            in_query_path: query,
            in_index_path: index,
            timeout: Duration::from_secs(secs),
            ..spec(None, None, None)
        };
        let set = ChannelSet::new(
            vec![
                mk(1, 1, false, true, 50),
                mk(2, 1, true, true, 5),
                mk(3, 2, true, false, 9),
            ],
            PoolPolicy::default(),
        );
        assert_eq!(set.tiers, vec![vec![0, 1]]);
        assert_eq!(set.query_tiers, vec![vec![1], vec![2]]);
        assert_eq!(
            (set.members(false), set.members(true)),
            (&[0, 1][..], &[1, 2][..])
        );
        assert_eq!(
            set.max_timeout(true),
            Duration::from_secs(9),
            "只看检索路径的渠道"
        );
        let query = ProbeOptions {
            query_tiers: true,
            ..OPTIONS
        };
        // 检索选中渠道 2（下标 1）后，还可能恢复的只有渠道 3，只建索引的渠道 1 不分时间份额。
        assert_eq!(
            set.count_recoverable(1, &|_| 0, &|_| false, query, Duration::from_secs(5)),
            1
        );
        match set.select(&|_| 0, &|_| false, OPTIONS) {
            Selection::Acquired { index, .. } => assert!(index <= 1),
            _ => panic!("应能放行"),
        }
    }

    #[test]
    fn query_tiers_follow_query_priority_and_fall_back_to_priority() {
        let mk = |id: i64, priority: i64, query_priority: Option<i64>| ChannelSpec {
            id,
            priority,
            query_priority,
            ..spec(None, None, None)
        };
        // specs 按 (priority, id) 升序传入
        let set = ChannelSet::new(
            vec![
                mk(1, 1, Some(3)),
                mk(2, 1, None),
                mk(3, 2, None),
                mk(4, 2, Some(1)),
            ],
            PoolPolicy::default(),
        );
        assert_eq!(set.tiers, vec![vec![0, 1], vec![2, 3]]);
        // 检索：渠道 4（1）、渠道 2（未设置 = 1）同层，按原顺序；渠道 3（2）；渠道 1（3）
        assert_eq!(set.query_tiers, vec![vec![1, 3], vec![2], vec![0]]);
        let query = ProbeOptions {
            query_tiers: true,
            ..OPTIONS
        };
        let mut seen = Vec::new();
        for _ in 0..4 {
            match set.select(&|_| 0, &|_| false, query) {
                Selection::Acquired { index, .. } => seen.push(index),
                _ => panic!("应能放行"),
            }
        }
        seen.sort_unstable();
        assert_eq!(seen, [1, 1, 3, 3], "检索只在检索优先级最小的一层里轮询");
        match set.select(&|_| 0, &|_| false, OPTIONS) {
            Selection::Acquired { index, .. } => assert!(index <= 1, "建索引按 priority"),
            _ => panic!("应能放行"),
        }
    }

    #[tokio::test]
    async fn window_never_admits_more_than_limit_in_any_window() {
        let window = Duration::from_millis(200);
        let mut w = SlidingWindow::new(10, window);
        let start = Instant::now();
        let mut admitted: Vec<Instant> = Vec::new();
        while start.elapsed() < Duration::from_millis(700) {
            let now = Instant::now();
            let wait = w.wait_for(1.0, w.cap(0.0), now);
            if wait.is_zero() {
                w.take(now, 1.0);
                admitted.push(now);
            } else {
                tokio::time::sleep(wait.min(Duration::from_millis(5))).await;
            }
        }
        for (i, &t) in admitted.iter().enumerate() {
            let in_window = admitted[i..].iter().filter(|&&u| u < t + window).count();
            assert!(in_window <= 10, "窗口内放行 {in_window} 次");
        }
        assert!(admitted.len() >= 30, "应持续放行: {}", admitted.len());
    }

    #[test]
    fn window_ignores_out_of_order_timestamps() {
        // 限额 1 / 窗口 1 秒：较晚拿到锁的调度带着更旧的时间戳进来，不能让窗口回拨而多放行。
        let base = Instant::now();
        let at = |ms: u64| base + Duration::from_millis(ms);
        let mut w = SlidingWindow::new(1, Duration::from_secs(1));
        w.take(at(500), 1.0);
        assert!(
            w.wait_for(1.0, 1.0, at(0)) >= Duration::from_millis(999),
            "旧时间戳不能回拨窗口"
        );
        assert!(
            w.wait_for(1.0, 1.0, at(1400)) > Duration::ZERO,
            "第一条还没滑出"
        );
        // 先看到较晚的时间，再用旧时间戳取：记录按较晚时间计入，不会比窗口里已有记录更早。
        let mut w = SlidingWindow::new(2, Duration::from_secs(1));
        w.take(at(900), 1.0);
        w.take(at(100), 1.0);
        assert_eq!(w.events.len(), 2);
        assert!(w.events.iter().all(|e| e.1 >= at(900)));
        assert!(
            w.wait_for(1.0, 2.0, at(1000)) > Duration::ZERO,
            "两条都按 900ms 之后计入窗口"
        );
        assert!(w.wait_for(1.0, 2.0, at(1950)) == Duration::ZERO);
    }

    #[test]
    fn settle_by_id_does_not_touch_other_events_even_with_equal_estimates() {
        // 同估算值的并发请求乱序完成、跨窗口边界：A(0ms) B(400ms) 都预留 100，A 实际 20、B 实际 200。
        let base = Instant::now();
        let at = |ms: u64| base + Duration::from_millis(ms);
        let mut w = SlidingWindow::new(1000, Duration::from_millis(1000));
        let a = w.take(at(0), 100.0);
        let b = w.take(at(400), 100.0);
        w.settle(b, 200.0); // 先完成的是 B
        w.settle(a, 20.0);
        assert_eq!(w.sum, 220.0);
        // 1100ms：A 已滑出窗口，窗口里只剩 B 的 200（不是 20）。
        w.prune(at(1100));
        assert_eq!(w.sum, 200.0);
        assert_eq!(w.events.len(), 1);
        // 迟到的 A 结算：事件已滑出，不能改动别的记录。
        w.settle(a, 999.0);
        assert_eq!(w.sum, 200.0);
        assert!(
            w.wait_for(850.0, 1000.0, at(1100)) > Duration::ZERO,
            "B 的真实用量必须仍计入"
        );
    }

    #[tokio::test]
    async fn lease_settles_its_own_tpm_event() {
        let set = ChannelSet::new(vec![spec(None, Some(1000), None)], PoolPolicy::default());
        let (mut first, mut second) = match (pick(&set, 100), pick(&set, 100)) {
            (Selection::Acquired { lease: a, .. }, Selection::Acquired { lease: b, .. }) => (a, b),
            _ => panic!("应放行"),
        };
        first.begin(&test_meta());
        second.begin(&test_meta());
        second.settle_tpm(300); // 后拿到的先完成
        first.settle_tpm(50);
        let sum = set.channels[0].lock().tpm.as_ref().unwrap().sum;
        assert_eq!(sum, 350.0);
    }

    #[test]
    fn window_reserves_share_for_retrieval_and_settles_by_actual() {
        let now = Instant::now();
        let mut w = SlidingWindow::new(100, Duration::from_secs(60));
        assert_eq!(w.cap(0.1), 90.0, "建索引最多用 90%");
        assert_eq!(w.cap(0.0), 100.0);
        assert_eq!(SlidingWindow::new(5, Duration::from_secs(60)).cap(0.1), 4.0);
        assert_eq!(SlidingWindow::new(1, Duration::from_secs(60)).cap(0.1), 1.0);
        // 单个请求超过整个上限：窗口为空时放行，之后要等它滑出窗口。
        let id = w.take(now, 1000.0);
        assert_eq!(w.wait_for(1000.0, 100.0, now), Duration::from_secs(60));
        assert_eq!(w.wait_for(1.0, 100.0, now), Duration::from_secs(60));
        // 实际只用了 30：修正后窗口里合计 30，小请求可立即放行。
        w.settle(id, 30.0);
        assert_eq!(w.wait_for(60.0, 100.0, now), Duration::ZERO);
        w.remove(id);
        assert_eq!(w.sum, 0.0);
    }

    #[tokio::test]
    async fn unstarted_lease_refunds_rpm_tpm_and_embed_ticket() {
        let set = ChannelSet::new(
            vec![spec(Some(10), Some(600), Some(600))],
            PoolPolicy::default(),
        );
        let mut leases = Vec::new();
        for _ in 0..5 {
            match pick(&set, 10) {
                Selection::Acquired { lease, .. } => leases.push(lease),
                _ => panic!("应放行"),
            }
        }
        assert_eq!(set.stats()[0].in_flight, 5);
        drop(leases); // 都没开始 HTTP：额度全部退回，也不算请求
        let stats = set.stats();
        assert_eq!((stats[0].in_flight, stats[0].requests), (0, 0));
        let throttle = set.channels[0].embed_throttle.as_ref().unwrap();
        assert!(throttle.probe(1, 0.0).1 > 0.99, "嵌入 TPM 预留应退回");
        // RPM 桶容量 10：退款后还能连续放行 10 个，且已开始的不退款。
        let mut started = Vec::new();
        for _ in 0..10 {
            match pick(&set, 1) {
                Selection::Acquired { mut lease, .. } => {
                    lease.begin(&test_meta());
                    started.push(lease);
                }
                _ => panic!("退款后应放行"),
            }
        }
        drop(started);
        assert_eq!(set.stats()[0].requests, 10);
        assert!(
            matches!(pick(&set, 1), Selection::Wait { .. }),
            "已开始的请求不退 RPM"
        );
    }

    struct FixedWork;

    impl BatchWork for FixedWork {
        fn take_count(&self, _: &Channel, _: &VecDeque<usize>) -> usize {
            10
        }
        fn item_tokens(&self, _: usize) -> u64 {
            1
        }
        fn send<'a>(
            &'a self,
            _: &'a Channel,
            _: &'a [usize],
            _: Option<Ticket>,
        ) -> BoxFuture<'a, Result<u64, AttemptFailure>> {
            Box::pin(async { Ok(0) })
        }
    }

    #[test]
    fn batch_is_truncated_at_first_item_already_tried_on_that_channel() {
        let set = ChannelSet::new(
            vec![spec(None, None, None), spec(None, None, None)],
            PoolPolicy::default(),
        );
        let queue: VecDeque<usize> = VecDeque::from([7, 8, 9]);
        // 条目 8 已在渠道 1 失败过：渠道 1 只能取 [7]；渠道 0 不受影响。
        let mut tried = vec![Vec::new(); 10];
        tried[8] = vec![0b10u64];
        assert_eq!(
            batch_len(&FixedWork, &set.channels[1], &queue, &tried, true),
            1
        );
        assert_eq!(
            batch_len(&FixedWork, &set.channels[0], &queue, &tried, true),
            3
        );
        assert_eq!(
            batch_len(&FixedWork, &set.channels[1], &queue, &tried, false),
            3
        );
    }

    #[test]
    fn tried_set_does_not_fold_beyond_64_channels() {
        let mut state = Dispatch {
            mode: DispatchMode::Retrieval,
            policy: PoolPolicy::default(),
            channel_count: 100,
            queue: VecDeque::new(),
            failures: vec![0],
            first_limited: vec![None],
            tried: vec![Vec::new()],
            last_error: None,
            max_failures: 100,
        };
        state
            .on_failure("t", 70, vec![0], AttemptFailure::Transient("x".into()))
            .unwrap();
        assert!(bit_is_set(&state.tried[0], 70));
        assert!(!bit_is_set(&state.tried[0], 6), "70 与 6 不能冲突");
        assert!(!bit_is_set(&state.tried[0], 134));
    }
}
