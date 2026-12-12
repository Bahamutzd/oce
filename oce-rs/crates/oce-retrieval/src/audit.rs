//! 检索审计（对应 Python `shared/metrics.py::RetrievalAudit`）：各阶段耗时与意图信息。

use chrono::Utc;
use oce_core::metrics::RetrievalMetricRecord;

use crate::segments::RetrievalSegments;

#[derive(Debug, Clone, Default)]
pub struct RetrievalAudit {
    /// 意图代码（S/C/R/U/P/F/O/M）；未判定时为 `None`。
    pub intent: Option<String>,
    pub intent_source: Option<String>,
    pub intent_decision_reason: Option<String>,
    pub path_boosted: bool,
    pub compound_parts: Option<Vec<String>>,
    pub scope_size: Option<usize>,
    pub hit_count: usize,
    pub total_ms: i64,
    /// 标识符出现位置通道被触发却没能召回（索引未就绪/超时/失败）的原因；`None` 为正常。
    /// 有值时 `formatted_retrieval` 最前面会带一行固定提示。
    pub ident_pending: Option<String>,
    /// 各阶段耗时（毫秒），键名 intent/rewrite/dense/exact/fuse/rerank/llm_rerank/select；
    /// 同名阶段累加，保持首次出现的顺序。
    pub stages: Vec<(String, i64)>,
    /// 分段观测（重排输入量、拆分、查询嵌入、exact）：只进内存里的最近 N 次统计，不进 `to_metric` 的落库记录。
    pub segments: RetrievalSegments,
}

impl RetrievalAudit {
    pub fn add_stage(&mut self, name: &str, elapsed_ms: i64) {
        match self.stages.iter_mut().find(|(n, _)| n == name) {
            Some((_, total)) => *total += elapsed_ms,
            None => self.stages.push((name.to_owned(), elapsed_ms)),
        }
    }

    pub fn stage_ms(&self, name: &str) -> Option<i64> {
        self.stages
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, ms)| *ms)
    }

    /// 转成监控上报记录；`query_text` 仅在配置允许存原文时传入。
    pub fn to_metric(
        &self,
        source: &str,
        scope_size: Option<usize>,
        query_text: Option<&str>,
    ) -> RetrievalMetricRecord {
        RetrievalMetricRecord {
            source: source.to_owned(),
            hit_count: i32::try_from(self.hit_count).unwrap_or(i32::MAX),
            scope_size: scope_size
                .or(self.scope_size)
                .map(|n| i32::try_from(n).unwrap_or(i32::MAX)),
            total_ms: self.total_ms,
            intent: self.intent.clone(),
            path_boosted: self.path_boosted,
            query_text: query_text.map(str::to_owned),
            stages: self.stages.clone(),
            ts: Utc::now(),
        }
    }
}
