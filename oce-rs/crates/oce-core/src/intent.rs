//! 意图分类法与概率判定源端口（对应 Python `domain/services/intent/{taxonomy,port}.py`）。
//!
//! 放在 core 是为了让 `oce-intent`（规则判定）与 `oce-providers`（TypeSafe/OpenAI 判定源）
//! 互不依赖、可并行开发。

use std::collections::BTreeMap;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

/// 代码检索查询意图；值为单字母代码，与回归数据集 gold 标签一致。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum QueryIntent {
    #[serde(rename = "S")]
    Symbol,
    #[serde(rename = "C")]
    CallChain,
    #[serde(rename = "R")]
    Reference,
    #[serde(rename = "U")]
    Usage,
    #[serde(rename = "P")]
    Path,
    #[serde(rename = "F")]
    Feature,
    #[serde(rename = "O")]
    Overview,
    #[serde(rename = "M")]
    Compound,
}

/// 规范顺序：报告列顺序与 Choice criteria 的下发顺序。
pub const LABELS: [QueryIntent; 8] = [
    QueryIntent::Symbol,
    QueryIntent::CallChain,
    QueryIntent::Reference,
    QueryIntent::Usage,
    QueryIntent::Path,
    QueryIntent::Feature,
    QueryIntent::Overview,
    QueryIntent::Compound,
];

/// Choice 问题的 instructions。
pub const INSTRUCTIONS: &str = "Classify the retrieval intent of this code-search query.";

impl QueryIntent {
    pub fn code(self) -> &'static str {
        match self {
            Self::Symbol => "S",
            Self::CallChain => "C",
            Self::Reference => "R",
            Self::Usage => "U",
            Self::Path => "P",
            Self::Feature => "F",
            Self::Overview => "O",
            Self::Compound => "M",
        }
    }

    /// 解析单字母标签（忽略大小写与首尾空白）；无法识别返回 `None`。
    pub fn from_label(label: &str) -> Option<Self> {
        let label = label.trim().to_ascii_uppercase();
        LABELS.into_iter().find(|intent| intent.code() == label)
    }

    /// 判定说明：作为 TypeSafe Choice 的 criteria 下发，也是人类可读规格。
    pub fn criteria(self) -> &'static str {
        match self {
            Self::Symbol => {
                "Where a concrete code symbol is defined or declared: its definition site, \
                 declaration, source text, or registration point."
            }
            Self::CallChain => {
                "A multi-step execution or call path across boundaries: what calls what, in \
                 what order, end to end."
            }
            Self::Reference => {
                "How to call or use a concrete symbol: its signature, parameters, return value, \
                 or a usage example. The API contract itself."
            }
            Self::Usage => {
                "Where a concrete symbol is referenced or called from: which files, call sites, \
                 or places in the codebase use it. Not its definition and not its signature."
            }
            Self::Path => {
                "Locating a file, directory, configuration file, or filesystem path by name or \
                 extension."
            }
            Self::Feature => {
                "Where or how a feature, behavior, or business rule is implemented, described \
                 without naming a concrete code symbol."
            }
            Self::Overview => {
                "System-level design: architecture, mechanism, scheduling, state management, \
                 cross-layer interaction, or overall data flow."
            }
            Self::Compound => {
                "One query carrying several independent retrieval goals that each need their \
                 own lookup."
            }
        }
    }
}

/// 按规范顺序构造 Choice 的 criteria 映射（标签代码 -> 说明）。
pub fn choice_criteria() -> Vec<(&'static str, &'static str)> {
    LABELS
        .into_iter()
        .map(|intent| (intent.code(), intent.criteria()))
        .collect()
}

/// 概率判定源返回的一次预测；`confidence` 直接取自供应商。
#[derive(Debug, Clone)]
pub struct IntentPrediction {
    pub intent: QueryIntent,
    pub confidence: f64,
    pub probabilities: BTreeMap<String, f64>,
    pub model: Option<String>,
    pub latency_ms: Option<f64>,
}

/// 判定源不可用；调用方必须据此降级而不是把错误抛给用户。
/// `reason` 是稳定短标识（`timeout`、`http_429` …），进审计记录。
#[derive(Debug, Clone, thiserror::Error)]
#[error("intent provider unavailable: {reason}")]
pub struct IntentProviderError {
    pub reason: String,
}

impl IntentProviderError {
    pub fn new(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
        }
    }
}

#[async_trait]
pub trait IntentProvider: Send + Sync {
    /// 任何失败都必须返回 `IntentProviderError`。
    async fn predict(&self, query: &str) -> Result<IntentPrediction, IntentProviderError>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn label_round_trip() {
        for intent in LABELS {
            assert_eq!(QueryIntent::from_label(intent.code()), Some(intent));
        }
        assert_eq!(QueryIntent::from_label(" p "), Some(QueryIntent::Path));
        assert_eq!(QueryIntent::from_label("X"), None);
    }

    #[test]
    fn serde_uses_single_letter_codes() {
        assert_eq!(
            serde_json::to_string(&QueryIntent::CallChain).unwrap(),
            "\"C\""
        );
    }
}
