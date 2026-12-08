//! 文档嵌入的 token 速率准入（opt4 R1/R2/R3/R6）。
//!
//! 背景：硅基流动按 TPM 令牌桶限流，响应头没有限流信息、429 也没有 `Retry-After`；
//! `document_permits` 只限在途请求数，不限 token 速率，429 状态也不在请求之间共享。
//! 这里给 provider 实例一个共享的「连续补充 + 有界突发」令牌桶（带欠账），并且：
//! - 准入发生在**每次真实 HTTP 尝试之前**（通过 `http::AttemptGate` 挂进重试执行器）；
//! - 成功后用响应 `usage.total_tokens` 结算差额并更新有界校准系数；
//! - 任一请求收到 429，清掉乐观突发信用并设置共享冷却，同一轮并发的多个 429 只算一次拥塞事件。
//!
//! 不套用 `rate_limiter.rs` 的固定 0.9 安全系数：`tpm_limit` 就是令牌桶的稳态补充速率。
//! 完整 AIMD 不做（审阅结论：会主动让出 5–11% 吞吐）。

use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use tokio::time::Instant;

use crate::http::{AttemptGate, Ticket};
use crate::rate_limiter::estimate_tokens;

/// 默认突发容量 = 10 秒的稳态额度：足够吃下一个并发窗口的批，又不会一口气超出服务端桶太多。
const DEFAULT_BURST_SECONDS: f64 = 10.0;
/// 一轮拥塞事件之后所有准入共同等待的最短冷却。
const CONGESTION_COOLDOWN: Duration = Duration::from_millis(500);
/// 校准系数的有界范围：防止异常 usage 把估算拉到离谱的位置。
const CALIBRATION_MIN: f64 = 0.25;
const CALIBRATION_MAX: f64 = 4.0;
/// usage 超过估算的这个倍数 + 常数就视为异常，不参与结算与校准。
const ANOMALY_FACTOR: u64 = 20;
const ANOMALY_SLACK: u64 = 1_000;

#[derive(Debug, Clone, Copy)]
pub struct ThrottleConfig {
    /// 稳态补充速率（tokens/分钟），必须 > 0。
    pub tokens_per_minute: u64,
    /// 突发容量（tokens）；0 = 取默认（10 秒的稳态额度）。
    pub burst_tokens: u64,
    /// 乐观启动：首次 429 之前不做速率等待（只记账），首次 429 后切到稳态速率。
    pub optimistic_start: bool,
}

struct State {
    /// 当前可用额度；负数 = 欠账（已预留但尚未补充出来的 token）。
    tokens: f64,
    last: Instant,
    cooldown_until: Instant,
    /// 拥塞事件序号：准入时记录，429 时对比以判断是否是同一轮并发。
    epoch: u64,
    optimistic: bool,
    calibration: f64,
}

/// 观测用统计（目前供测试与排障使用）。
#[cfg_attr(not(test), allow(dead_code))]
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct ThrottleStats {
    pub admissions: u64,
    pub congestion_events: u64,
    pub rate_limited_responses: u64,
    pub waited_ms: u64,
    pub calibration: f64,
}

pub struct EmbedThrottle {
    rate_per_sec: f64,
    capacity: f64,
    state: Mutex<State>,
    admissions: AtomicU64,
    congestion_events: AtomicU64,
    rate_limited_responses: AtomicU64,
    waited_ms: AtomicU64,
}

/// 准入等待被取消（future 被丢弃）时归还预留，避免取消的请求白占额度。
struct Reservation<'a> {
    throttle: &'a EmbedThrottle,
    need: f64,
    armed: bool,
}

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.throttle.refund(self.need);
        }
    }
}

impl EmbedThrottle {
    /// `tokens_per_minute == 0` 返回 `None`（关闭，行为与未引入前完全一致）。
    pub fn new(config: ThrottleConfig) -> Option<Self> {
        if config.tokens_per_minute == 0 {
            return None;
        }
        let rate_per_sec = config.tokens_per_minute as f64 / 60.0;
        let capacity = if config.burst_tokens > 0 {
            config.burst_tokens as f64
        } else {
            (rate_per_sec * DEFAULT_BURST_SECONDS).max(1.0)
        };
        let now = Instant::now();
        Some(Self {
            rate_per_sec,
            capacity,
            state: Mutex::new(State {
                tokens: capacity,
                last: now,
                cooldown_until: now,
                epoch: 0,
                optimistic: config.optimistic_start,
                calibration: 1.0,
            }),
            admissions: AtomicU64::new(0),
            congestion_events: AtomicU64::new(0),
            rate_limited_responses: AtomicU64::new(0),
            waited_ms: AtomicU64::new(0),
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn refill(&self, state: &mut State, now: Instant) {
        let elapsed = now.saturating_duration_since(state.last).as_secs_f64();
        state.last = now;
        state.tokens = (state.tokens + elapsed * self.rate_per_sec).min(self.capacity);
    }

    fn refund(&self, need: f64) {
        let mut state = self.lock();
        state.tokens = (state.tokens + need).min(self.capacity);
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub fn stats(&self) -> ThrottleStats {
        ThrottleStats {
            admissions: self.admissions.load(Ordering::Relaxed),
            congestion_events: self.congestion_events.load(Ordering::Relaxed),
            rate_limited_responses: self.rate_limited_responses.load(Ordering::Relaxed),
            waited_ms: self.waited_ms.load(Ordering::Relaxed),
            calibration: self.lock().calibration,
        }
    }

    /// 一批文本的原始估算（未乘校准系数）。
    pub fn raw_estimate<S: AsRef<str>>(texts: &[S]) -> u64 {
        texts.iter().map(|t| estimate_tokens(t.as_ref())).sum()
    }

    /// 在一次真实 HTTP 尝试之前申请额度。
    ///
    /// `wait == false`（查询路径）只记账不等待：检索不能排在建索引的额度后面，但它的 token 要进共享账本。
    /// 单批大于突发容量时按「桶满即放行、余量记欠账」处理，不截断文本也不会永久等待。
    pub(crate) async fn admit(&self, raw_estimate: u64, wait: bool) -> Ticket {
        let started = Instant::now();
        self.admissions.fetch_add(1, Ordering::Relaxed);
        loop {
            let (need, epoch, delay) = {
                let mut state = self.lock();
                let now = Instant::now();
                self.refill(&mut state, now);
                let need = ((raw_estimate.max(1) as f64) * state.calibration)
                    .ceil()
                    .max(1.0);
                let delay = if !wait || state.optimistic {
                    Duration::ZERO
                } else {
                    let threshold = need.min(self.capacity);
                    let rate_wait = if state.tokens >= threshold {
                        0.0
                    } else {
                        (threshold - state.tokens) / self.rate_per_sec
                    };
                    Duration::from_secs_f64(rate_wait)
                        .max(state.cooldown_until.saturating_duration_since(now))
                };
                state.tokens -= need;
                (need, state.epoch, delay)
            };
            let mut reservation = Reservation {
                throttle: self,
                need,
                armed: true,
            };
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
                // 睡眠期间发生了拥塞事件：桶已被清空，原先算出的等待时间作废，归还后重新排队。
                if self.lock().epoch != epoch {
                    continue; // reservation 在此被丢弃并归还
                }
            }
            reservation.armed = false;
            self.waited_ms
                .fetch_add(started.elapsed().as_millis() as u64, Ordering::Relaxed);
            return Ticket {
                epoch,
                reserved: need as u64,
            };
        }
    }

    /// 收到 429：归还这次被拒的预留（被拒请求没有消耗服务端额度），清掉乐观突发信用，
    /// 新一轮拥塞才设置共享冷却并计一次事件；同一轮（admission 之后没有新事件）的其余 429 只清信用。
    pub(crate) fn rate_limited(&self, ticket: Ticket) {
        self.rate_limited_responses.fetch_add(1, Ordering::Relaxed);
        let mut state = self.lock();
        let now = Instant::now();
        self.refill(&mut state, now);
        state.tokens = (state.tokens + ticket.reserved as f64)
            .min(self.capacity)
            .min(0.0);
        if ticket.epoch == state.epoch {
            state.epoch += 1;
            state.cooldown_until = now + CONGESTION_COOLDOWN;
            if state.optimistic {
                // 乐观阶段没有真实的欠账：服务端桶此刻是空的，从 0 开始按稳态速率补充。
                state.optimistic = false;
                state.tokens = 0.0;
            }
            self.congestion_events.fetch_add(1, Ordering::Relaxed);
            tracing::info!(
                epoch = state.epoch,
                "嵌入请求被 TPM 限流：清空突发信用并进入共享冷却"
            );
        }
    }

    /// 成功后用实际 `usage.total_tokens` 结算差额并更新校准系数；usage 缺失/为 0/异常时保持保守估算。
    pub(crate) fn settle(&self, ticket: Ticket, raw_estimate: u64, actual_tokens: u64) {
        let raw = raw_estimate.max(1);
        if actual_tokens == 0 || actual_tokens > raw.saturating_mul(ANOMALY_FACTOR) + ANOMALY_SLACK
        {
            return;
        }
        let mut state = self.lock();
        let now = Instant::now();
        self.refill(&mut state, now);
        let delta = actual_tokens as f64 - ticket.reserved as f64;
        // 高估的差额退回（不超过突发容量，不会瞬间变成无限突发）；低估形成欠账，后续准入自然多等。
        state.tokens = (state.tokens - delta).min(self.capacity);
        // 按 token 加权的 EWMA：大批的实测权重更大。
        let alpha = (raw as f64 / 100_000.0).clamp(0.02, 0.25);
        let ratio = actual_tokens as f64 / raw as f64;
        state.calibration = (state.calibration * (1.0 - alpha) + ratio * alpha)
            .clamp(CALIBRATION_MIN, CALIBRATION_MAX);
    }
}

/// 把一批的估算与路径类型绑到共享 controller 上，挂进 `send_with_retry_gated`。
pub(crate) struct BatchGate<'a> {
    pub throttle: &'a EmbedThrottle,
    pub raw_estimate: u64,
    pub wait: bool,
}

#[async_trait]
impl AttemptGate for BatchGate<'_> {
    async fn admit(&self) -> Ticket {
        self.throttle.admit(self.raw_estimate, self.wait).await
    }

    fn rate_limited(&self, ticket: Ticket) {
        self.throttle.rate_limited(ticket);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(tpm: u64, burst: u64, optimistic: bool) -> ThrottleConfig {
        ThrottleConfig {
            tokens_per_minute: tpm,
            burst_tokens: burst,
            optimistic_start: optimistic,
        }
    }

    fn ticket(reserved: u64) -> Ticket {
        Ticket { epoch: 0, reserved }
    }

    #[test]
    fn zero_limit_disables() {
        assert!(EmbedThrottle::new(cfg(0, 0, false)).is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn burst_then_steady_rate() {
        // 6000 tpm = 100 token/s，突发 200。
        let t = EmbedThrottle::new(cfg(6000, 200, false)).unwrap();
        let start = Instant::now();
        t.admit(100, true).await;
        t.admit(100, true).await;
        assert!(start.elapsed() < Duration::from_millis(10));
        t.admit(100, true).await; // 桶空，需等 1 秒补 100
        let e = start.elapsed();
        assert!(
            e >= Duration::from_millis(990) && e < Duration::from_millis(1100),
            "{e:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn oversized_batch_borrows_instead_of_waiting_forever() {
        let t = EmbedThrottle::new(cfg(6000, 200, false)).unwrap();
        let start = Instant::now();
        t.admit(1000, true).await; // 桶满即放行，欠账 800
        assert!(start.elapsed() < Duration::from_millis(10));
        t.admit(50, true).await; // 欠账 800 + 需要 50 → 约 8 秒
        let e = start.elapsed();
        assert!(
            e >= Duration::from_secs(8) && e < Duration::from_secs(9),
            "{e:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn optimistic_start_skips_waiting_until_first_429() {
        let t = EmbedThrottle::new(cfg(6000, 200, true)).unwrap();
        let start = Instant::now();
        let mut last = ticket(0);
        for _ in 0..10 {
            last = t.admit(100, true).await;
        }
        assert!(start.elapsed() < Duration::from_millis(10));
        t.rate_limited(last);
        // 切到稳态：桶已清空，且有 500ms 冷却。
        let before = Instant::now();
        t.admit(100, true).await;
        assert!(
            before.elapsed() >= Duration::from_millis(990),
            "{:?}",
            before.elapsed()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn concurrent_429s_count_as_one_congestion_event() {
        let t = EmbedThrottle::new(cfg(6000, 1000, false)).unwrap();
        let tickets = [
            t.admit(100, true).await,
            t.admit(100, true).await,
            t.admit(100, true).await,
            t.admit(100, true).await,
        ];
        for ticket in tickets {
            t.rate_limited(ticket);
        }
        let stats = t.stats();
        assert_eq!(stats.rate_limited_responses, 4);
        assert_eq!(stats.congestion_events, 1);
        // 之后新一轮拥塞才算新事件。
        let again = t.admit(100, true).await;
        t.rate_limited(again);
        assert_eq!(t.stats().congestion_events, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_admission_returns_its_reservation() {
        let t = EmbedThrottle::new(cfg(6000, 100, false)).unwrap();
        t.admit(100, true).await; // 桶空
        let waiting = tokio::time::timeout(Duration::from_millis(100), t.admit(100, true)).await;
        assert!(waiting.is_err());
        // 被取消的预留已归还：下一次只需等一份（约 1 秒），不是两份。
        let before = Instant::now();
        t.admit(100, true).await;
        assert!(
            before.elapsed() < Duration::from_millis(1100),
            "{:?}",
            before.elapsed()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn queries_are_charged_but_never_wait() {
        let t = EmbedThrottle::new(cfg(6000, 100, false)).unwrap();
        let start = Instant::now();
        for _ in 0..5 {
            t.admit(100, false).await;
        }
        assert!(start.elapsed() < Duration::from_millis(10));
        // 查询形成的欠账让后续文档批多等。
        t.admit(100, true).await;
        assert!(start.elapsed() >= Duration::from_secs(4));
    }

    #[tokio::test]
    async fn settle_refunds_overestimate_and_calibrates() {
        let t = EmbedThrottle::new(cfg(6000, 1000, false)).unwrap();
        t.lock().tokens = 0.0;
        t.settle(ticket(400), 400, 200);
        assert!((t.lock().tokens - 200.0).abs() < 1.0);
        assert!(t.stats().calibration < 1.0);
    }

    #[tokio::test]
    async fn missing_or_absurd_usage_keeps_conservative_estimate() {
        let t = EmbedThrottle::new(cfg(6000, 1000, false)).unwrap();
        t.lock().tokens = 0.0;
        t.settle(ticket(400), 400, 0);
        t.settle(ticket(400), 400, u64::MAX);
        assert!(t.lock().tokens < 1.0);
        assert_eq!(t.stats().calibration, 1.0);
    }

    #[tokio::test]
    async fn calibration_is_bounded() {
        let t = EmbedThrottle::new(cfg(6000, 1000, false)).unwrap();
        for _ in 0..200 {
            t.settle(ticket(100_000), 100_000, 1);
        }
        assert!(t.stats().calibration >= CALIBRATION_MIN);
        for _ in 0..200 {
            t.settle(ticket(100_000), 100_000, 1_900_000);
        }
        assert!(t.stats().calibration <= CALIBRATION_MAX);
    }
}
