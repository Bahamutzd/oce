//! 请求级 token 计费账本（对应 Python `shared/usage.py`）。
//!
//! Python 用 ContextVar 透传；这里用 `tokio::task_local!`：`collect_usage` 在请求入口建账本，
//! 模型调用处 `record_usage` 记账，不必在每层函数签名里透传。
//! 注意：`tokio::spawn` 出去的任务不继承账本——检索管线内用 `join`/`join_all` 并发，不要 spawn。

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// embed / rerank 是纯输入型用量；其余（LLM 类）按 `input + 4 * output` 折算。
const OUTPUT_WEIGHT: u64 = 4;

#[derive(Debug, Default)]
pub struct UsageLedger {
    total_tokens: AtomicU64,
}

impl UsageLedger {
    pub fn add(&self, kind: &str, prompt_tokens: u64, completion_tokens: u64) {
        let weight = if matches!(kind, "embed" | "rerank") {
            1
        } else {
            OUTPUT_WEIGHT
        };
        self.total_tokens.fetch_add(
            prompt_tokens + weight * completion_tokens,
            Ordering::Relaxed,
        );
    }

    pub fn total_tokens(&self) -> u64 {
        self.total_tokens.load(Ordering::Relaxed)
    }
}

tokio::task_local! {
    static LEDGER: Arc<UsageLedger>;
}

/// 在新账本作用域内执行 `fut`，返回其结果与本次累计 token 数。
pub async fn collect_usage<F: Future>(fut: F) -> (F::Output, u64) {
    let ledger = Arc::new(UsageLedger::default());
    let output = LEDGER.scope(ledger.clone(), fut).await;
    (output, ledger.total_tokens())
}

/// 记一笔用量；不在 `collect_usage` 作用域内时静默忽略（后台索引等场景）。
pub fn record_usage(kind: &str, prompt_tokens: u64, completion_tokens: u64) {
    let _ = LEDGER.try_with(|ledger| ledger.add(kind, prompt_tokens, completion_tokens));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn llm_kinds_weight_output_four_times() {
        let ledger = UsageLedger::default();
        ledger.add("embed", 100, 0);
        ledger.add("rerank", 10, 5);
        ledger.add("llm_rerank", 10, 5);
        assert_eq!(ledger.total_tokens(), 100 + 15 + 30);
    }

    #[tokio::test]
    async fn collect_usage_scopes_records() {
        record_usage("embed", 999, 0);
        let ((), total) = collect_usage(async {
            record_usage("embed", 10, 0);
            let inner = async { record_usage("intent", 1, 1) };
            inner.await;
        })
        .await;
        assert_eq!(total, 10 + 5);
    }
}
