//! 意图仲裁（对应 Python `intent/resolver.py`）：规则判定 + 可选概率源。
//!
//! 硬规则直接采纳；软规则才咨询概率源，失败或低置信时回落规则结论，绝不把错误抛给调用方。

use std::collections::BTreeMap;
use std::sync::Arc;

use serde::Serialize;

use crate::rules::match_rule;
use crate::signals::{Signals, extract_signals};
use oce_core::intent::{IntentProvider, QueryIntent};

pub const SOURCE_RULE_HARD: &str = "rule_hard";
pub const SOURCE_RULE_ONLY: &str = "rule_only";
pub const SOURCE_PROVIDER: &str = "provider";
pub const SOURCE_FALLBACK: &str = "fallback";

/// 一次完整、可审计的意图判定。
#[derive(Debug, Clone, Serialize)]
pub struct IntentDecision {
    pub intent: QueryIntent,
    pub reason: String,
    pub source: &'static str,
    pub signals: Signals,
    /// 判定表结论，始终存在。
    pub rule_intent: QueryIntent,
    /// 概率源结论，仅真正调用且成功时存在。
    pub provider_intent: Option<QueryIntent>,
    pub provider_confidence: Option<f64>,
    pub provider_model: Option<String>,
    pub provider_latency_ms: Option<f64>,
    /// 降级原因短标识；未降级时为 None。
    pub fallback_reason: Option<String>,
    pub probabilities: BTreeMap<String, f64>,
}

impl IntentDecision {
    pub fn used_provider(&self) -> bool {
        self.provider_intent.is_some()
    }

    fn from_rules(query_signals: Signals) -> Self {
        let rule = match_rule(&query_signals);
        Self {
            intent: rule.intent,
            reason: rule.reason.to_owned(),
            source: if rule.hard {
                SOURCE_RULE_HARD
            } else {
                SOURCE_RULE_ONLY
            },
            signals: query_signals,
            rule_intent: rule.intent,
            provider_intent: None,
            provider_confidence: None,
            provider_model: None,
            provider_latency_ms: None,
            fallback_reason: None,
            probabilities: BTreeMap::new(),
        }
    }
}

/// 纯规则判定，不发起任何外部调用。
pub fn resolve_rules(query: &str) -> IntentDecision {
    IntentDecision::from_rules(extract_signals(query))
}

/// 意图判定入口；注入 `provider` 才会咨询概率源。
#[derive(Clone)]
pub struct IntentResolver {
    pub provider: Option<Arc<dyn IntentProvider>>,
    pub min_confidence: f64,
}

impl IntentResolver {
    pub fn new(provider: Option<Arc<dyn IntentProvider>>, min_confidence: f64) -> Self {
        Self {
            provider,
            min_confidence,
        }
    }

    pub fn rules_only() -> Self {
        Self {
            provider: None,
            min_confidence: 0.6,
        }
    }

    pub async fn resolve(&self, query: &str) -> IntentDecision {
        let base = IntentDecision::from_rules(extract_signals(query));
        let rule = match_rule(&base.signals);
        let Some(provider) = self.provider.as_ref().filter(|_| !rule.hard) else {
            return base;
        };
        match provider.predict(query).await {
            Err(error) => IntentDecision {
                source: SOURCE_FALLBACK,
                fallback_reason: Some(error.reason),
                ..base
            },
            Ok(prediction) if prediction.confidence < self.min_confidence => IntentDecision {
                source: SOURCE_FALLBACK,
                provider_intent: Some(prediction.intent),
                provider_confidence: Some(prediction.confidence),
                provider_model: prediction.model,
                provider_latency_ms: prediction.latency_ms,
                fallback_reason: Some("low_confidence".to_owned()),
                probabilities: prediction.probabilities,
                ..base
            },
            Ok(prediction) => {
                let agrees = prediction.intent == rule.intent;
                IntentDecision {
                    intent: prediction.intent,
                    reason: format!(
                        "{};provider_{}",
                        rule.reason,
                        if agrees { "agree" } else { "override" }
                    ),
                    source: SOURCE_PROVIDER,
                    provider_intent: Some(prediction.intent),
                    provider_confidence: Some(prediction.confidence),
                    provider_model: prediction.model,
                    provider_latency_ms: prediction.latency_ms,
                    probabilities: prediction.probabilities,
                    ..base
                }
            }
        }
    }

    pub async fn classify(&self, query: &str) -> QueryIntent {
        self.resolve(query).await.intent
    }
}
