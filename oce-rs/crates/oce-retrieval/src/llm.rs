//! 基于 LLM 的重排序器与查询改写器（对应 Python `domain/services/llm/{reranker,rewriter}.py`）。

use std::collections::HashSet;
use std::sync::Arc;

use oce_core::errors::OceResult;
use oce_core::ports::{ChatMessage, LLMClient};
use oce_core::search::SearchHit;
use serde_json::json;
use tracing::{info, warn};

use crate::prompts::{
    RERANK_SYSTEM_PROMPT, RERANK_USER_TEMPLATE, REWRITE_PROMPT_TEMPLATE, TRANSLATE_PROMPT_TEMPLATE,
    render,
};

/// 基于 LLM 的语义重排序器。
#[derive(Clone)]
pub struct LLMReranker {
    pub client: Arc<dyn LLMClient>,
    pub model: String,
    /// 最多送去重排的候选数（控制成本）。
    pub max_candidates: usize,
    pub output_top_k: usize,
    /// 每个候选送入 LLM 的代码字符上限；只给路径会让重排退化成文件名匹配。
    pub snippet_chars: usize,
}

impl LLMReranker {
    pub fn new(
        client: Arc<dyn LLMClient>,
        model: impl Into<String>,
        max_candidates: usize,
        output_top_k: usize,
        snippet_chars: usize,
    ) -> Self {
        Self {
            client,
            model: model.into(),
            max_candidates,
            output_top_k,
            snippet_chars,
        }
    }

    /// 重排候选；`top_k` 缺省用 `output_top_k`。任何失败都回落到原顺序的前 `top_k` 条。
    ///
    /// 不补齐：被 LLM 判为不相关而丢弃的候选不会再按向量顺序塞回，否则会撤销重排的过滤决定。
    pub async fn rerank(
        &self,
        query: &str,
        hits: Vec<SearchHit>,
        top_k: Option<usize>,
    ) -> Vec<SearchHit> {
        if hits.is_empty() {
            return hits;
        }
        let top_k = top_k.filter(|k| *k > 0).unwrap_or(self.output_top_k);
        info!(
            "LLM rerank called: candidates={}, top_k={}",
            hits.len(),
            top_k
        );

        let subset_len = hits.len().min(self.max_candidates);
        match self.llm_rerank(query, &hits[..subset_len], top_k).await {
            Ok(order) => order
                .into_iter()
                .map(|i| hits[i].clone())
                .take(top_k)
                .collect(),
            Err(error) => {
                warn!("LLM rerank failed: {error}, falling back to original order");
                hits.into_iter().take(top_k).collect()
            }
        }
    }

    /// 渲染 `<candidate>` 元素：带路径、行号和正文。用闭合标签而非 markdown 围栏，
    /// 因为候选可能是 .md，自带 ``` 会让多个候选边界互相撕裂。
    pub fn format_candidate(&self, index: usize, hit: &SearchHit) -> String {
        let path = hit.path.replace('"', "&quot;");
        let lines_attr = if hit.start_line > 0 && hit.end_line > 0 {
            format!(" lines=\"{}-{}\"", hit.start_line, hit.end_line)
        } else {
            String::new()
        };
        let mut snippet = hit.content.trim().to_owned();
        if snippet.chars().count() > self.snippet_chars {
            snippet = snippet.chars().take(self.snippet_chars).collect::<String>() + "\n…";
        }
        // 正文里出现闭合标签会提前终止候选，必须中和。
        let snippet = snippet.replace("</candidate", "<\\/candidate");
        let open_tag = format!("<candidate id=\"{index}\" path=\"{path}\"{lines_attr}>");
        if snippet.is_empty() {
            format!("{open_tag}</candidate>")
        } else {
            format!("{open_tag}\n{snippet}\n</candidate>")
        }
    }

    /// 返回重排后的候选下标（0 起，已去重且落在范围内）。
    async fn llm_rerank(
        &self,
        query: &str,
        candidates: &[SearchHit],
        top_k: usize,
    ) -> OceResult<Vec<usize>> {
        let candidates_text = candidates
            .iter()
            .enumerate()
            .map(|(i, hit)| self.format_candidate(i + 1, hit))
            .collect::<Vec<_>>()
            .join("\n");
        let user = render(
            RERANK_USER_TEMPLATE,
            &[
                ("query", query),
                ("count", &candidates.len().to_string()),
                ("candidates", &candidates_text),
                ("top_k", &top_k.to_string()),
            ],
        );
        let messages = [
            ChatMessage::system(RERANK_SYSTEM_PROMPT),
            ChatMessage::user(user),
        ];
        let options = json!({"model": self.model, "temperature": 0.1});
        let response = self.client.chat(&messages, &options).await?;

        let order = parse_indices(&response, candidates.len(), top_k);
        if order.is_empty() {
            warn!("LLM returned no valid indices");
            return Ok((0..top_k.min(candidates.len())).collect());
        }
        Ok(order)
    }
}

/// 容忍 "1"、"1."、"- 1"、"[1] path" 等变体，每行只取首个整数。
fn parse_indices(response: &str, len: usize, top_k: usize) -> Vec<usize> {
    let mut order = Vec::new();
    let mut seen = HashSet::new();
    for line in response.trim().lines() {
        let digits: String = line
            .chars()
            .skip_while(|c| !c.is_ascii_digit())
            .take_while(char::is_ascii_digit)
            .collect();
        let Ok(number) = digits.parse::<usize>() else {
            continue;
        };
        let Some(index) = number.checked_sub(1) else {
            continue;
        };
        if index < len && seen.insert(index) {
            order.push(index);
        }
    }
    order.truncate(top_k);
    order
}

/// 小参数模型会把指令原样回显；这些脚手架片段被当成查询会污染召回，必须在解析阶段拦掉。
const PROMPT_ECHO_MARKERS: [&str; 12] = [
    "改写策略",
    "用户查询",
    "改写后的查询",
    "搜索关键词",
    "召回率",
    "每行一个",
    "不要编号",
    "文件名版本",
    "英文关键词版本",
    "功能描述版本",
    "查询改写助手",
    "要求:",
];

/// 改写结果是搜索关键词，超长说明模型在输出解释或指令。
const MAX_REWRITE_CHARS: usize = 80;
const MAX_TRANSLATE_CHARS: usize = 160;

/// 基于 LLM 的查询改写器，生成多角度查询提升召回（特别是中文查询 vs 英文文件名）。
#[derive(Clone)]
pub struct QueryRewriter {
    pub client: Arc<dyn LLMClient>,
    pub model: String,
    pub num_rewrites: usize,
    /// 翻译模式：只处理含非 ASCII 字符的问题，产出一句英文检索语句，纯 ASCII 问题不调 LLM。
    pub translate_only: bool,
}

impl QueryRewriter {
    pub fn new(client: Arc<dyn LLMClient>, model: impl Into<String>, num_rewrites: usize) -> Self {
        Self {
            client,
            model: model.into(),
            num_rewrites,
            translate_only: false,
        }
    }

    pub fn with_translate_only(mut self, translate_only: bool) -> Self {
        self.translate_only = translate_only;
        self
    }

    /// 返回改写后的查询列表（保证包含原查询）；失败时只返回原查询。
    pub async fn rewrite(&self, query: &str) -> Vec<String> {
        if query.trim().is_empty() || (self.translate_only && query.is_ascii()) {
            return vec![query.to_owned()];
        }
        match self.llm_rewrite(query).await {
            Ok(mut queries) => {
                if !queries.iter().any(|q| q == query) {
                    queries.insert(0, query.to_owned());
                }
                queries
            }
            Err(error) => {
                warn!("Query rewrite failed: {error}, using original query only");
                vec![query.to_owned()]
            }
        }
    }

    pub fn is_valid_rewrite(candidate: &str) -> bool {
        Self::is_valid_with_limit(candidate, MAX_REWRITE_CHARS)
    }

    fn is_valid_with_limit(candidate: &str, max_chars: usize) -> bool {
        let chars = candidate.chars().count();
        if !(3..=max_chars).contains(&chars) {
            return false;
        }
        !PROMPT_ECHO_MARKERS
            .iter()
            .any(|marker| candidate.contains(marker))
    }

    async fn llm_rewrite(&self, query: &str) -> OceResult<Vec<String>> {
        let prompt = if self.translate_only {
            render(TRANSLATE_PROMPT_TEMPLATE, &[("query", query)])
        } else {
            render(
                REWRITE_PROMPT_TEMPLATE,
                &[
                    ("num_rewrites", &self.num_rewrites.to_string()),
                    ("query", query),
                ],
            )
        };
        // 翻译要稳定可复现，不需要多样性。
        let temperature = if self.translate_only { 0.0 } else { 0.2 };
        let options = json!({"model": self.model, "temperature": temperature});
        let response = self
            .client
            .chat(&[ChatMessage::user(prompt)], &options)
            .await?;

        // 英文检索句比关键词变体长，翻译模式放宽上限。
        let max_chars = if self.translate_only {
            MAX_TRANSLATE_CHARS
        } else {
            MAX_REWRITE_CHARS
        };
        let mut queries = Vec::new();
        let mut rejected = 0usize;
        for line in response.trim().split('\n') {
            // 去掉编号 / 列表符号前缀
            let cleaned = line.trim().trim_start_matches(|c: char| {
                c.is_ascii_digit() || matches!(c, '.' | '-' | '*' | '•' | ' ' | '\t')
            });
            if cleaned.is_empty() {
                continue;
            }
            if Self::is_valid_with_limit(cleaned, max_chars) {
                queries.push(cleaned.to_owned());
            } else {
                rejected += 1;
            }
        }
        // 翻译模式只取第一行（英文检索句），与 num_rewrites 无关。
        let keep = if self.translate_only {
            1
        } else {
            self.num_rewrites
        };
        queries.truncate(keep);
        if rejected > 0 {
            warn!("Query rewrite dropped {rejected} invalid lines");
        }
        Ok(queries)
    }
}
