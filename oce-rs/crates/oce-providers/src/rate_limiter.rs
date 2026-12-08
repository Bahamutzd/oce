//! LLM 调用的 TPM（tokens per minute）限流（对应 Python `llm/rate_limiter.py`）。
//!
//! 网关按 60 秒滚动窗口统计 token，超限返回 429；rerank 单次请求可达 16k token，
//! 必须在客户端排队而不是事后重试，否则重试失败会让 reranker 静默退回原顺序。

use std::collections::VecDeque;
use std::time::Duration;

use tokio::sync::Mutex;
use tokio::time::Instant;

/// 粗估 token 数，宁可高估以免触发 429：中日韩字符约 1 token/字，其余约 3 字符/token。
pub fn estimate_tokens(text: &str) -> u64 {
    let mut cjk = 0u64;
    let mut total = 0u64;
    for ch in text.chars() {
        total += 1;
        if ('\u{4e00}'..='\u{9fff}').contains(&ch) || ('\u{3040}'..='\u{30ff}').contains(&ch) {
            cjk += 1;
        }
    }
    cjk + (total - cjk) / 3 + 1
}

struct State {
    events: VecDeque<(Instant, u64)>,
    used: u64,
}

/// 滑动窗口 TPM 限流器，跨任务共享。
pub struct TokenRateLimiter {
    budget: u64,
    window: Duration,
    state: Mutex<State>,
}

impl TokenRateLimiter {
    pub fn new(tokens_per_minute: u64) -> Self {
        Self::with_window(tokens_per_minute, Duration::from_secs(60), 0.9)
    }

    pub fn with_window(tokens_per_minute: u64, window: Duration, safety_ratio: f64) -> Self {
        let budget = ((tokens_per_minute as f64 * safety_ratio) as u64).max(1);
        Self {
            budget,
            window,
            state: Mutex::new(State {
                events: VecDeque::new(),
                used: 0,
            }),
        }
    }

    pub fn budget(&self) -> u64 {
        self.budget
    }

    /// 申请额度，不足则等待窗口滑动；返回累计等待时长。
    pub async fn acquire(&self, tokens: u64) -> Duration {
        // 单请求超过整窗预算时按预算记账，否则永远等不到额度。
        let need = tokens.max(1).min(self.budget);
        let mut waited = Duration::ZERO;
        loop {
            let sleep_for = {
                let mut state = self.state.lock().await;
                let now = Instant::now();
                while let Some(&(at, used)) = state.events.front() {
                    if now.duration_since(at) < self.window {
                        break;
                    }
                    state.events.pop_front();
                    state.used -= used;
                }
                if state.used + need <= self.budget {
                    state.events.push_back((now, need));
                    state.used += need;
                    return waited;
                }
                // 最早一笔滑出窗口后才可能腾出额度；锁在 sleep 前释放。
                let oldest = state.events.front().map_or(now, |(at, _)| *at);
                self.window.saturating_sub(now.duration_since(oldest))
            };
            let sleep_for = sleep_for.max(Duration::from_millis(5));
            waited += sleep_for;
            tokio::time::sleep(sleep_for).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn estimate_counts_cjk_per_char() {
        assert_eq!(estimate_tokens("你好"), 3);
        assert_eq!(estimate_tokens("abcdef"), 3);
    }

    #[test]
    fn budget_applies_safety_ratio() {
        assert_eq!(TokenRateLimiter::new(1000).budget(), 900);
    }

    #[tokio::test]
    async fn waits_when_window_full_then_proceeds() {
        let limiter = TokenRateLimiter::with_window(100, Duration::from_millis(200), 1.0);
        assert_eq!(limiter.acquire(60).await, Duration::ZERO);
        let waited = limiter.acquire(60).await;
        assert!(waited >= Duration::from_millis(100), "waited {waited:?}");
    }

    #[tokio::test]
    async fn oversized_request_is_clamped_to_budget() {
        let limiter = TokenRateLimiter::with_window(100, Duration::from_millis(100), 1.0);
        assert_eq!(limiter.acquire(10_000).await, Duration::ZERO);
    }
}
