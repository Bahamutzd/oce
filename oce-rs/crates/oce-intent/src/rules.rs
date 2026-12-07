//! 有序判定表（对应 Python `intent/rules.py`）。
//!
//! TODO(intent agent)：按 Python `RULES` 逐条移植；当前占位一律返回 FEATURE。

use crate::signals::Signals;
use oce_core::intent::QueryIntent;

/// 判定结果：结论 + 稳定的 reason 标识 + 是否结构性硬事实（硬事实不接受概率源覆盖）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Rule {
    pub reason: &'static str,
    pub intent: QueryIntent,
    pub hard: bool,
}

/// 按序求值，返回首个命中的规则。
pub fn match_rule(signals: &Signals) -> Rule {
    if signals.is_empty {
        return Rule { reason: "empty_query", intent: QueryIntent::Feature, hard: true };
    }
    Rule { reason: "default_feature", intent: QueryIntent::Feature, hard: false }
}
