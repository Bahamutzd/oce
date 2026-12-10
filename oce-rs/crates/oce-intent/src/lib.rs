//! 意图识别（对应 Python `domain/services/intent/*`、`query_classifier.py`、`query_planner.py`、
//! `retrieval_strategy.py`）。
//!
//! - `signals`：从查询确定性提取结构事实（符号、路径、调用链措辞 …）。
//! - `rules`：有序判定表，`Signals -> Rule`。
//! - `resolver`：规则 + 可选概率源（TypeSafe / LLM）的仲裁。
//! - `strategy`：意图 -> 检索策略。
//! - `planner`：多句查询拆成子查询。
//! - `target_split`：多目标问题拆成重排子问题。
//! - `classifier`：同步便捷入口。

pub mod classifier;
pub mod ident_terms;
pub mod patterns;
pub mod planner;
pub mod resolver;
pub mod rules;
pub mod signals;
pub mod strategy;
pub mod target_split;

pub use classifier::{
    classify_query_intent, extract_code_identifiers, is_filename_query, should_use_path_index,
};
pub use ident_terms::{MAX_IDENT_TERMS, extract_ident_terms};
pub use oce_core::intent::{IntentPrediction, IntentProvider, IntentProviderError, QueryIntent};
pub use planner::HeuristicQueryPlanner;
pub use resolver::{IntentDecision, IntentResolver, resolve_rules};
pub use rules::{Rule, match_rule};
pub use signals::{Signals, extract_signals, extract_symbols, split_independent_clauses};
pub use strategy::{RetrievalStrategy, get_strategy};
pub use target_split::{MAX_SPLIT_TARGETS, split_target_queries, split_target_queries_with};
