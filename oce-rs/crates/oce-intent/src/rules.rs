//! 有序判定表（对应 Python `intent/rules.py`）：优先级即数据，按序求值，首个命中者胜出。
//!
//! 顺序依据：空查询 > 独立子句 > 具体符号分支（flow > usage > reference > definition > 裸符号）
//! > 无符号 usage/flow > 显式路径（无功能/架构语义竞争时）> 架构 > 功能 > 兜底。

use crate::signals::Signals;
use oce_core::intent::QueryIntent;

/// 判定结果：结论 + 稳定的 reason 标识 + 是否结构性硬事实（硬事实不接受概率源覆盖）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Rule {
    pub reason: &'static str,
    pub intent: QueryIntent,
    pub hard: bool,
}

type Condition = fn(&Signals) -> bool;

const fn rule(reason: &'static str, intent: QueryIntent, hard: bool) -> Rule {
    Rule {
        reason,
        intent,
        hard,
    }
}

/// 有序判定表；末条恒真。
const RULES: &[(Rule, Condition)] = &[
    (rule("empty_query", QueryIntent::Feature, true), |s| {
        s.is_empty
    }),
    (
        rule("independent_clauses", QueryIntent::Compound, true),
        |s| s.has_independent_clauses,
    ),
    (
        rule("symbol_call_chain", QueryIntent::CallChain, true),
        |s| s.has_symbol && s.has_flow,
    ),
    (rule("symbol_usage_sites", QueryIntent::Usage, true), |s| {
        s.has_symbol && s.has_usage
    }),
    (
        rule("symbol_api_contract", QueryIntent::Reference, true),
        |s| s.has_symbol && s.has_reference,
    ),
    (rule("symbol_definition", QueryIntent::Symbol, true), |s| {
        s.has_symbol && s.has_definition
    }),
    (
        rule("bare_symbol_default", QueryIntent::Symbol, false),
        |s| s.has_symbol,
    ),
    (
        rule("usage_sites_without_symbol", QueryIntent::Usage, false),
        |s| s.has_usage && !s.has_overview && !s.has_feature,
    ),
    (
        rule("flow_without_symbol", QueryIntent::CallChain, false),
        |s| s.has_flow && !s.has_overview,
    ),
    (rule("explicit_path_lookup", QueryIntent::Path, true), |s| {
        s.has_path && !s.has_feature && !s.has_overview
    }),
    (rule("system_overview", QueryIntent::Overview, false), |s| {
        s.has_overview
    }),
    (
        rule("feature_implementation", QueryIntent::Feature, false),
        |s| s.has_feature,
    ),
    (
        rule("conservative_default", QueryIntent::Feature, false),
        |_| true,
    ),
];

/// 按序求值，返回首个命中的规则。
pub fn match_rule(signals: &Signals) -> Rule {
    RULES
        .iter()
        .find(|(_, cond)| cond(signals))
        .map(|(r, _)| *r)
        .unwrap_or_else(|| rule("conservative_default", QueryIntent::Feature, false))
}
