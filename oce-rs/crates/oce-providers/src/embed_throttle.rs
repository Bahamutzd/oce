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
use tokio::sync::watch;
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
    /// 拥塞换代广播：正在等待准入的请求立刻醒来重排，不必等各自的旧定时器。
    epoch_tx: watch::Sender<u64>,
    admissions: AtomicU64,
    congestion_events: AtomicU64,
    rate_limited_responses: AtomicU64,
    waited_ms: AtomicU64,
}

/// 准入等待被取消（future 被丢弃）时归还预留，避免取消的请求白占额度。
/// 只在预留所属的 epoch 仍是当前 epoch 时才退款：换代时桶已被整体重置，旧预留早已作废。
struct Reservation<'a> {
    throttle: &'a EmbedThrottle,
    need: f64,
    epoch: u64,
    armed: bool,
}

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.throttle.refund(self.need, self.epoch);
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
            epoch_tx: watch::channel(0).0,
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

    fn refund(&self, need: f64, epoch: u64) {
        let mut state = self.lock();
        if state.epoch != epoch {
            return;
        }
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

    /// 渠道池选渠道用的只读探测：不预留、不等待，返回（现在放行这一批还需等待多久，剩余额度比例 0..=1）。
    /// 与 [`Self::admit`] 的等待公式一致；探测之后真正发请求仍要走 `admit`（并发竞争时可能还要等一小会儿）。
    pub(crate) fn probe(&self, raw_estimate: u64, reserve_ratio: f64) -> (Duration, f64) {
        let mut state = self.lock();
        let now = Instant::now();
        self.refill(&mut state, now);
        let ratio = (state.tokens / self.capacity).clamp(0.0, 1.0);
        if state.optimistic {
            return (Duration::ZERO, ratio);
        }
        let need = ((raw_estimate.max(1) as f64) * state.calibration)
            .ceil()
            .max(1.0);
        let required = self.required(need, reserve_ratio);
        let rate_wait = if state.tokens >= required {
            0.0
        } else {
            (required - state.tokens) / self.rate_per_sec
        };
        let delay = Duration::from_secs_f64(rate_wait)
            .max(state.cooldown_until.saturating_duration_since(now));
        (delay, ratio)
    }

    /// 放行一批需要桶里至少有多少额度：建索引路径给检索留 `reserve_ratio` 的容量（桶里永远剩这么多不被建索引用掉），
    /// 本批需求超过可用部分时按「可用容量满即放行、余量记欠账」处理。
    fn required(&self, need: f64, reserve_ratio: f64) -> f64 {
        let reserve = if reserve_ratio > 0.0 {
            self.capacity * reserve_ratio
        } else {
            0.0
        };
        need.min(self.capacity - reserve) + reserve
    }

    /// 归还 [`Self::try_reserve`] 签发、但请求从未发出的预留。
    pub(crate) fn release(&self, ticket: Ticket) {
        self.refund(ticket.reserved as f64, ticket.epoch);
    }

    /// 不等待的 [`Self::admit`]：现在就能放行才预留额度并返回凭据，否则返回 `None`（什么都不改）。
    /// 渠道池选渠道时用它在选中的同一刻预留 token，避免一批请求同时被派给同一个渠道、
    /// 各自到发送时才发现额度不够。`wait == false`（查询路径）只记账、永远放行。
    pub(crate) fn try_reserve(
        &self,
        raw_estimate: u64,
        wait: bool,
        reserve_ratio: f64,
    ) -> Option<Ticket> {
        let mut state = self.lock();
        let now = Instant::now();
        self.refill(&mut state, now);
        let need = ((raw_estimate.max(1) as f64) * state.calibration)
            .ceil()
            .max(1.0);
        if wait && !state.optimistic {
            let required = self.required(need, reserve_ratio);
            let rate_wait = if state.tokens >= required {
                0.0
            } else {
                (required - state.tokens) / self.rate_per_sec
            };
            if rate_wait > 0.0 || state.cooldown_until > now {
                return None;
            }
        }
        state.tokens -= need;
        self.admissions.fetch_add(1, Ordering::Relaxed);
        Some(Ticket {
            epoch: state.epoch,
            reserved: need as u64,
        })
    }

    /// 在一次真实 HTTP 尝试之前申请额度。
    ///
    /// `wait == false`（查询路径）只记账不等待：检索不能排在建索引的额度后面，但它的 token 要进共享账本。
    /// 单批大于突发容量时按「桶满即放行、余量记欠账」处理，不截断文本也不会永久等待。
    pub(crate) async fn admit(&self, raw_estimate: u64, wait: bool) -> Ticket {
        let started = Instant::now();
        self.admissions.fetch_add(1, Ordering::Relaxed);
        loop {
            let (need, epoch, delay, mut epoch_rx) = {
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
                // 在锁内订阅：换代发生在锁内并同步发布，不会漏掉订阅之后的事件。
                (need, state.epoch, delay, self.epoch_tx.subscribe())
            };
            let mut reservation = Reservation {
                throttle: self,
                need,
                epoch,
                armed: true,
            };
            if !delay.is_zero() {
                // 拥塞换代时桶被整体重置，所有旧预留作废；等待者立刻醒来按新状态统一重排，
                // 否则旧欠账会参与新请求的排期，把原本错开的批次聚到同一时刻。
                tokio::select! {
                    () = tokio::time::sleep(delay) => {}
                    _ = epoch_rx.changed() => {}
                }
                if self.lock().epoch != epoch {
                    continue; // 旧预留作废（Reservation 的 Drop 因 epoch 不同不会退款）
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
        // 旧 epoch 的 429：桶已在换代时重置，它的预留早已作废，不再退款也不再动桶。
        if ticket.epoch == state.epoch {
            state.epoch += 1;
            state.cooldown_until = now + CONGESTION_COOLDOWN;
            // 服务端桶此刻是空的：本地清零（含乐观阶段没有真实欠账的情形），按稳态速率重新补充，
            // 并让所有等待中的预留作废、统一重排。
            state.optimistic = false;
            state.tokens = 0.0;
            self.epoch_tx.send_replace(state.epoch);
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
        // 旧 epoch 的预留已随换代作废，不再结算差额（仍参与校准）。
        if ticket.epoch == state.epoch {
            let delta = actual_tokens as f64 - ticket.reserved as f64;
            // 高估的差额退回（不超过突发容量，不会瞬间变成无限突发）；低估形成欠账，后续准入自然多等。
            state.tokens = (state.tokens - delta).min(self.capacity);
        }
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

    /// 查询路径（`wait == false`）保持快速失败：重试节奏与改动前完全一致，不回收错误体、不加抖动。
    fn polite_retries(&self) -> bool {
        self.wait
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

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

    /// 6000 TPM（100 token/s）、突发 1000、每批 1000 token、3 个并发批次。
    /// 首批立即发出并收到 429；另两批原定 10s、20s。换代后三批必须统一按桶空重排：
    /// 发送时间两两至少相隔 10s（即满足速率与突发容量），不会聚到同一时刻。
    #[tokio::test(start_paused = true)]
    async fn epoch_change_requeues_waiters_without_clustering() {
        let t = Arc::new(EmbedThrottle::new(cfg(6000, 1000, false)).unwrap());
        let start = Instant::now();
        let first = t.admit(1000, true).await;
        let mut handles = Vec::new();
        for _ in 0..2 {
            let t = t.clone();
            handles.push(tokio::spawn(async move {
                t.admit(1000, true).await;
                start.elapsed()
            }));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        t.rate_limited(first);
        // 首批的重试也走同一个桶。
        let retry = {
            let t = t.clone();
            tokio::spawn(async move {
                t.admit(1000, true).await;
                start.elapsed()
            })
        };
        let mut times = vec![retry.await.unwrap()];
        for h in handles {
            times.push(h.await.unwrap());
        }
        times.sort();
        eprintln!("重排后的发送时间: {times:?}");
        // 桶在 0.1s 时为空：第一批最早 ~10.1s，之后每批间隔 >= 10s。
        assert!(times[0] >= Duration::from_millis(10_000), "{times:?}");
        for pair in times.windows(2) {
            assert!(
                pair[1] - pair[0] >= Duration::from_millis(9_900),
                "{times:?}"
            );
        }
        assert!(times[2] < Duration::from_secs(31), "{times:?}");
        assert_eq!(t.stats().congestion_events, 1);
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
