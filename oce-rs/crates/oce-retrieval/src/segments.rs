//! 检索分段观测（S1 的服务端部分）：管线内测量每次检索送重排的输入量、多目标拆分、查询嵌入与 exact，
//! 在进程内存里保留最近 [`DEFAULT_CAPACITY`] 次，管理接口读取时再算 p50/p95。
//!
//! 只在内存里：不落库、不记查询原文与正文，服务重启清零；每次检索只多一次短暂加锁的入队。
//! 测量点都在管线这一侧：`rerank_chars` 是交给 `Reranker` 端口的量，渠道侧再按 `RERANK_INPUT_MODE` 裁剪
//! （默认每次 32000 字符）；裁剪之后实际送出的量由 reranker 报告（`Reranker::input_cost`），记在 `rerank_sent_*`。
//! 查询嵌入耗时包含渠道池里的排队、切换与进程级缓存命中。

use std::collections::VecDeque;
use std::sync::{Arc, LazyLock, Mutex};

use oce_core::search::SearchHit;
use serde_json::{Value, json};

/// 默认保留最近多少次检索。
pub const DEFAULT_CAPACITY: usize = 512;

/// exact 通道在一次检索里的执行情况。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ExactRun {
    /// 没有查询存储：没有精确召回存储、上限为 0（关闭）、查询里没有标识符，或走了路径分支（路径分支不做 exact）。
    #[default]
    NotRun,
    /// scope 超过 `exact_max_scope_blobs` 被跳过。
    SkippedScope,
    /// 查询了存储（含返回空），耗时毫秒。
    Ran { ms: i64 },
    /// 超过 `exact_timeout_seconds` 被放弃。
    TimedOut,
    /// 存储报错，降级为空。
    Failed,
}

/// 一次检索的分段指标（只有计数与耗时）。
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RetrievalSegments {
    /// 交给 API 重排的候选数（一次逻辑重排的文档数，拆分时每路相同）；没有走到重排为 `None`。
    pub rerank_candidates: Option<usize>,
    /// API 重排调用次数：拆分的各路、拆分不可用时对原问题的重调、LLM 重排前的续评分轮次各算一次。
    pub rerank_calls: usize,
    /// 其中返回「未评分」（`NoopReranker`、请求失败降级为原顺序）的次数。
    pub rerank_unscored_calls: usize,
    /// 各次重排调用的输入总字符数：查询 + 每个文档（按渠道侧的拼法 `File: 路径\nLines: a-b\n\n正文` 计），
    /// 渠道侧字符预算裁剪之前。
    pub rerank_chars: usize,
    /// 同上的 token 粗估：中日韩字符 1 字 1 token，其余 3 字符 1 token，每段另加 1（与渠道侧限流估算同一口径）。
    pub rerank_tokens_est: usize,
    /// 同 `rerank_chars`，但文档按 reranker 自己的输入裁剪规则（`RERANK_INPUT_MODE`）裁剪之后，即实际送给重排模型的量
    /// （查询 + 文档，各次调用合计；命中重排缓存时同样计入）；reranker 不报告（Noop、测试替身）时为 `None`。
    pub rerank_sent_chars: Option<usize>,
    /// 同上的 token 粗估（口径同 `rerank_tokens_est`）。
    pub rerank_sent_tokens_est: Option<usize>,
    /// 多目标拆分重排的路数（含原问题）；不拆分为 0。
    pub split_queries: usize,
    /// 拆分时各路里最慢一路的重排耗时（失败短路时只算已完成的）；不拆分为 `None`。
    pub split_slowest_ms: Option<i64>,
    /// 实际发起的查询嵌入次数（请求内缓存未命中的文本数）。
    pub embed_calls: usize,
    /// 请求内缓存命中次数（同一文本已嵌入或正在嵌入，例如路径分支与内容分支共用原问题）。
    pub embed_cache_hits: usize,
    /// 实际发起的查询嵌入里最慢一次的耗时（各次并发发起，近似本次检索等待嵌入的时间）；没有发起为 `None`。
    pub embed_ms: Option<i64>,
    pub exact: ExactRun,
    /// exact 走的是大检索范围的受限模式（`exact_large_scope_blobs`），执行情况仍看 `exact`；完整模式与没有运行为 `false`。
    pub exact_limited: bool,
    /// exact 返回的候选数（完整模式是存储返回的条数，受限模式是截到上限后的条数）；没有查询存储时为 0。
    pub exact_hits: usize,
    /// 受限模式里因 scope 内定义数超过阈值（低选择性）被跳过的标识符数。
    pub exact_dropped_identifiers: usize,
    /// 受限模式里追加在语义融合结果之外的 exact 候选数（送重排的名单因此多出的条数）。
    pub exact_appended: usize,
}

/// 一段重排输入的字符数与 token 粗估。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct TextCost {
    pub chars: usize,
    pub tokens: usize,
}

impl TextCost {
    fn of_parts(parts: &[&str], extra_ascii: usize) -> Self {
        let mut chars = extra_ascii;
        let mut cjk = 0usize;
        for part in parts {
            for ch in part.chars() {
                chars += 1;
                if ('\u{4e00}'..='\u{9fff}').contains(&ch)
                    || ('\u{3040}'..='\u{30ff}').contains(&ch)
                {
                    cjk += 1;
                }
            }
        }
        Self {
            chars,
            tokens: cjk + (chars - cjk) / 3 + 1,
        }
    }

    pub(crate) fn of_query(query: &str) -> Self {
        Self::of_parts(&[query], 0)
    }

    /// reranker 报告的文档输入量 `(字符数, token 粗估)`。
    pub(crate) fn reported(chars: usize, tokens: usize) -> Self {
        Self { chars, tokens }
    }

    /// 全部候选文档的输入量；文档文本与渠道侧 `document_text` 的拼法一致（路径为空时只有正文）。
    pub(crate) fn of_documents(hits: &[SearchHit]) -> Self {
        hits.iter().fold(Self::default(), |total, h| {
            let one = if h.path.is_empty() {
                Self::of_parts(&[&h.content], 0)
            } else {
                // "File: " + "\nLines: " + "-" + "\n\n" 共 17 个 ASCII 字符，外加两个行号的位数。
                let digits = h.start_line.to_string().len() + h.end_line.to_string().len();
                Self::of_parts(&[&h.path, &h.content], 17 + digits)
            };
            total.plus(one)
        })
    }

    pub(crate) fn plus(self, other: Self) -> Self {
        Self {
            chars: self.chars + other.chars,
            tokens: self.tokens + other.tokens,
        }
    }
}

/// 最近若干次检索的分段指标（环形缓冲）。
#[derive(Debug)]
pub struct SegmentStats {
    capacity: usize,
    recent: Mutex<VecDeque<RetrievalSegments>>,
}

static GLOBAL: LazyLock<Arc<SegmentStats>> =
    LazyLock::new(|| Arc::new(SegmentStats::new(DEFAULT_CAPACITY)));

impl SegmentStats {
    /// `capacity` 至少为 1。
    pub fn new(capacity: usize) -> Self {
        let capacity = capacity.max(1);
        Self {
            capacity,
            recent: Mutex::new(VecDeque::with_capacity(capacity)),
        }
    }

    /// 进程内共享的实例：管线默认写入它，管理接口从它读取。
    pub fn global() -> Arc<SegmentStats> {
        GLOBAL.clone()
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn record(&self, segments: RetrievalSegments) {
        let mut recent = self.recent.lock().unwrap_or_else(|p| p.into_inner());
        if recent.len() >= self.capacity {
            recent.pop_front();
        }
        recent.push_back(segments);
    }

    /// 当前保留的记录（旧的在前）。
    pub fn recent(&self) -> Vec<RetrievalSegments> {
        self.recent
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .cloned()
            .collect()
    }

    /// 管理接口用的 JSON：各项的样本数与 p50/p95（最近邻秩法；没有样本时为 null）。
    pub fn snapshot(&self) -> Value {
        let recent = self.recent();
        let reranked: Vec<&RetrievalSegments> = recent
            .iter()
            .filter(|s| s.rerank_candidates.is_some())
            .collect();
        let split: Vec<&RetrievalSegments> =
            recent.iter().filter(|s| s.split_queries > 0).collect();
        let embedded: Vec<&RetrievalSegments> =
            recent.iter().filter(|s| s.embed_calls > 0).collect();
        let exact_ms: Vec<i64> = recent
            .iter()
            .filter_map(|s| match s.exact {
                ExactRun::Ran { ms } => Some(ms),
                _ => None,
            })
            .collect();
        let count = |run: fn(&ExactRun) -> bool| recent.iter().filter(|s| run(&s.exact)).count();
        let ran = |s: &&RetrievalSegments| matches!(s.exact, ExactRun::Ran { .. });
        let full: Vec<&RetrievalSegments> = recent
            .iter()
            .filter(|s| !s.exact_limited)
            .filter(ran)
            .collect();
        let limited: Vec<&RetrievalSegments> = recent.iter().filter(|s| s.exact_limited).collect();
        let limited_ran: Vec<&RetrievalSegments> = limited.iter().copied().filter(ran).collect();
        let limited_count =
            |run: fn(&ExactRun) -> bool| limited.iter().filter(|s| run(&s.exact)).count();
        json!({
            "capacity": self.capacity,
            "samples": recent.len(),
            "rerank": {
                "samples": reranked.len(),
                "candidates": usize_of(&reranked, |s| s.rerank_candidates.unwrap_or(0)),
                "calls": usize_of(&reranked, |s| s.rerank_calls),
                "chars": usize_of(&reranked, |s| s.rerank_chars),
                "tokens_est": usize_of(&reranked, |s| s.rerank_tokens_est),
                "sent_chars": percentiles(reranked.iter().filter_map(|s| s.rerank_sent_chars).map(as_i64).collect()),
                "sent_tokens_est": percentiles(reranked.iter().filter_map(|s| s.rerank_sent_tokens_est).map(as_i64).collect()),
                "unscored_calls": reranked.iter().map(|s| s.rerank_unscored_calls).sum::<usize>(),
            },
            "split": {
                "samples": split.len(),
                "queries": usize_of(&split, |s| s.split_queries),
                "slowest_ms": percentiles(split.iter().filter_map(|s| s.split_slowest_ms).collect()),
            },
            "embed": {
                "samples": embedded.len(),
                "calls": usize_of(&embedded, |s| s.embed_calls),
                "cache_hits": usize_of(&embedded, |s| s.embed_cache_hits),
                "cache_hits_total": recent.iter().map(|s| s.embed_cache_hits).sum::<usize>(),
                "ms": percentiles(embedded.iter().filter_map(|s| s.embed_ms).collect()),
            },
            "exact": {
                "ran": exact_ms.len(),
                "skipped_scope": count(|e| *e == ExactRun::SkippedScope),
                "timed_out": count(|e| *e == ExactRun::TimedOut),
                "failed": count(|e| *e == ExactRun::Failed),
                "not_run": count(|e| *e == ExactRun::NotRun),
                "ms": percentiles(exact_ms),
                // 以下按模式拆分（上面的 ran/ms 两种模式都算在内）：完整模式 = scope 不超过 exact_max_scope_blobs，
                // 受限模式 = 大检索范围（exact_large_scope_blobs）。
                "full": {
                    "ran": full.len(),
                    "hits": usize_of(&full, |s| s.exact_hits),
                    "hits_total": full.iter().map(|s| s.exact_hits).sum::<usize>(),
                },
                "limited": {
                    "ran": limited_ran.len(),
                    "timed_out": limited_count(|e| *e == ExactRun::TimedOut),
                    "failed": limited_count(|e| *e == ExactRun::Failed),
                    "hits": usize_of(&limited_ran, |s| s.exact_hits),
                    "hits_total": limited_ran.iter().map(|s| s.exact_hits).sum::<usize>(),
                    "dropped_identifiers_total": limited.iter().map(|s| s.exact_dropped_identifiers).sum::<usize>(),
                    "appended": usize_of(&limited_ran, |s| s.exact_appended),
                    "appended_total": limited_ran.iter().map(|s| s.exact_appended).sum::<usize>(),
                },
            },
        })
    }
}

/// 一组记录上某个计数字段的 p50/p95。
fn usize_of(rows: &[&RetrievalSegments], f: fn(&RetrievalSegments) -> usize) -> Value {
    percentiles(rows.iter().map(|s| as_i64(f(s))).collect())
}

fn as_i64(value: usize) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

/// `{"p50": …, "p95": …}`，最近邻秩法（第 ⌈p·n⌉ 小的值）；没有样本时两项都是 null。
fn percentiles(mut values: Vec<i64>) -> Value {
    if values.is_empty() {
        return json!({ "p50": null, "p95": null });
    }
    values.sort_unstable();
    let rank = |p: usize| values[(values.len() * p).div_ceil(100).max(1) - 1];
    json!({ "p50": rank(50), "p95": rank(95) })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentiles_use_nearest_rank() {
        assert_eq!(percentiles(vec![]), json!({"p50": null, "p95": null}));
        assert_eq!(percentiles(vec![7]), json!({"p50": 7, "p95": 7}));
        let v: Vec<i64> = (1..=100).rev().collect();
        assert_eq!(percentiles(v), json!({"p50": 50, "p95": 95}));
        assert_eq!(
            percentiles(vec![10, 20, 30, 40]),
            json!({"p50": 20, "p95": 40})
        );
    }

    #[test]
    fn ring_keeps_only_the_latest_records() {
        let stats = SegmentStats::new(3);
        for i in 0..5 {
            stats.record(RetrievalSegments {
                embed_calls: i,
                ..Default::default()
            });
        }
        let kept: Vec<usize> = stats.recent().iter().map(|s| s.embed_calls).collect();
        assert_eq!(kept, [2, 3, 4]);
        assert_eq!(stats.snapshot()["samples"], 3);
        assert_eq!(stats.snapshot()["capacity"], 3);
    }

    #[test]
    fn snapshot_groups_by_what_actually_ran() {
        let stats = SegmentStats::new(16);
        stats.record(RetrievalSegments {
            rerank_candidates: Some(30),
            rerank_calls: 4,
            rerank_chars: 4000,
            rerank_tokens_est: 1400,
            split_queries: 4,
            split_slowest_ms: Some(700),
            embed_calls: 1,
            embed_cache_hits: 1,
            embed_ms: Some(250),
            exact: ExactRun::Ran { ms: 3 },
            ..Default::default()
        });
        stats.record(RetrievalSegments {
            rerank_candidates: Some(20),
            rerank_calls: 1,
            rerank_unscored_calls: 1,
            rerank_chars: 1000,
            rerank_tokens_est: 350,
            rerank_sent_chars: Some(600),
            rerank_sent_tokens_est: Some(210),
            exact: ExactRun::SkippedScope,
            ..Default::default()
        });
        stats.record(RetrievalSegments::default());
        let snap = stats.snapshot();
        assert_eq!(snap["samples"], 3);
        assert_eq!(snap["rerank"]["samples"], 2);
        assert_eq!(snap["rerank"]["candidates"], json!({"p50": 20, "p95": 30}));
        assert_eq!(snap["rerank"]["unscored_calls"], 1);
        // 实际送出量只统计报告了的记录。
        assert_eq!(
            snap["rerank"]["sent_chars"],
            json!({"p50": 600, "p95": 600})
        );
        assert_eq!(
            snap["rerank"]["sent_tokens_est"],
            json!({"p50": 210, "p95": 210})
        );
        assert_eq!(snap["split"]["samples"], 1);
        assert_eq!(snap["split"]["slowest_ms"], json!({"p50": 700, "p95": 700}));
        assert_eq!(snap["embed"]["samples"], 1);
        assert_eq!(snap["embed"]["ms"], json!({"p50": 250, "p95": 250}));
        assert_eq!(snap["embed"]["cache_hits_total"], 1);
        assert_eq!(snap["exact"]["ran"], 1);
        assert_eq!(snap["exact"]["skipped_scope"], 1);
        assert_eq!(snap["exact"]["not_run"], 1);
        assert_eq!(snap["exact"]["ms"], json!({"p50": 3, "p95": 3}));
    }

    #[test]
    fn snapshot_splits_exact_by_mode() {
        let stats = SegmentStats::new(16);
        stats.record(RetrievalSegments {
            exact: ExactRun::Ran { ms: 2 },
            exact_hits: 30,
            ..Default::default()
        });
        stats.record(RetrievalSegments {
            exact: ExactRun::Ran { ms: 5 },
            exact_limited: true,
            exact_hits: 2,
            exact_dropped_identifiers: 1,
            exact_appended: 1,
            ..Default::default()
        });
        stats.record(RetrievalSegments {
            exact: ExactRun::TimedOut,
            exact_limited: true,
            ..Default::default()
        });
        stats.record(RetrievalSegments {
            exact: ExactRun::SkippedScope,
            ..Default::default()
        });
        let exact = &stats.snapshot()["exact"];
        // 原有字段口径不变：两种模式的执行都计入 ran。
        assert_eq!(exact["ran"], 2);
        assert_eq!(exact["timed_out"], 1);
        assert_eq!(exact["skipped_scope"], 1);
        assert_eq!(exact["full"]["ran"], 1);
        assert_eq!(exact["full"]["hits"], json!({"p50": 30, "p95": 30}));
        assert_eq!(exact["full"]["hits_total"], 30);
        assert_eq!(exact["limited"]["ran"], 1);
        assert_eq!(exact["limited"]["timed_out"], 1);
        assert_eq!(exact["limited"]["failed"], 0);
        assert_eq!(exact["limited"]["hits"], json!({"p50": 2, "p95": 2}));
        assert_eq!(exact["limited"]["hits_total"], 2);
        assert_eq!(exact["limited"]["dropped_identifiers_total"], 1);
        assert_eq!(exact["limited"]["appended"], json!({"p50": 1, "p95": 1}));
        assert_eq!(exact["limited"]["appended_total"], 1);
    }

    #[test]
    fn document_cost_matches_the_channel_side_text() {
        let h = SearchHit {
            blob_name: "b".into(),
            path: "src/配置.rs".into(),
            content: "fn main() {}\n// 中文".into(),
            score: 0.5,
            content_hash: "h".into(),
            start_line: 7,
            end_line: 120,
        };
        let text = format!(
            "File: {}\nLines: {}-{}\n\n{}",
            h.path, h.start_line, h.end_line, h.content
        );
        let cost = TextCost::of_documents(std::slice::from_ref(&h));
        assert_eq!(cost.chars, text.chars().count());
        // 4 个中文字符（配置、中文）各 1 token，其余按 3 字符 1 token，再加 1。
        assert_eq!(cost.tokens, 4 + (text.chars().count() - 4) / 3 + 1);
        let no_path = SearchHit {
            path: String::new(),
            ..h
        };
        assert_eq!(
            TextCost::of_documents(&[no_path.clone(), no_path]).chars,
            2 * "fn main() {}\n// 中文".chars().count()
        );
        assert_eq!(TextCost::of_query("如何 load").chars, 7);
    }
}
