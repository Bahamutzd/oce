//! 用量上报：请求级账本 + 可选的监控 sink。

use std::sync::Arc;

use chrono::Utc;
use oce_core::metrics::{MetricsSink, TokenUsageRecord};
use oce_core::usage::record_usage;

/// 一个通道（凭据）的用量上报器；`credential_id == 0` 表示纯环境变量回落，sink 侧归一为 `None`。
#[derive(Clone, Default)]
pub struct UsageReporter {
    sink: Option<Arc<dyn MetricsSink>>,
    credential_id: i64,
}

impl UsageReporter {
    pub fn new(sink: Option<Arc<dyn MetricsSink>>, credential_id: i64) -> Self {
        Self {
            sink,
            credential_id,
        }
    }

    /// 先同步落账（请求结束前必须可见），再上报 sink；sink 是旁路，不影响主链路。
    pub fn report(&self, kind: &str, model: &str, prompt_tokens: u64, completion_tokens: u64) {
        record_usage(kind, prompt_tokens, completion_tokens);
        let Some(sink) = &self.sink else { return };
        let prompt = i64::try_from(prompt_tokens).unwrap_or(i64::MAX);
        let completion = i64::try_from(completion_tokens).unwrap_or(i64::MAX);
        sink.record_token_usage(TokenUsageRecord {
            kind: kind.to_owned(),
            model: model.to_owned(),
            prompt_tokens: prompt,
            completion_tokens: completion,
            total_tokens: prompt.saturating_add(completion),
            credential_id: i32::try_from(self.credential_id).ok().filter(|id| *id != 0),
            ts: Utc::now(),
        });
    }
}
