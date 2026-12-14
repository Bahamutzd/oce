//! SiliconFlow/Cohere 风格的 rerank 客户端（对应 Python `embed/openai_reranker.py`）。

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use oce_core::OceResult;
use oce_core::SearchHit;
use oce_core::metrics::MetricsSink;
use oce_core::ports::{RerankOutcome, Reranker};
use reqwest::Client;
use serde::Serialize;
use serde_json::Value;

use crate::channel_pool::AttemptFailure;
use crate::http::{client_for_proxy, retry_after, truncate};
use crate::rerank_cache::{RerankCache, cache_key, round_score};
use crate::rerank_input::{RerankInputConfig, documents_cost, rerank_documents};
use crate::usage::UsageReporter;

#[derive(Debug, Clone)]
pub struct RerankerConfig {
    /// 完整 URL，例如 `http://127.0.0.1:8994/v1/rerank`。
    pub endpoint: String,
    pub api_key: String,
    pub model: String,
    pub top_n: usize,
    pub min_score: f64,
    pub timeout_seconds: f64,
    pub instruct: Option<String>,
    /// 发送文档的总字符预算（远端 n_ctx=32768 tokens，CJK 最坏约 0.76 token/字）；`chars` 输入模式用。
    pub char_budget: usize,
    /// 送给重排模型的文档怎么裁剪（`RERANK_INPUT_*`）；默认 `chars`，按 `char_budget` 裁剪。
    pub input: RerankInputConfig,
    pub credential_id: i64,
    /// 分数保留的小数位数：先取整再比较 `min_score` 与排序，抹平远端模型的细微波动。
    pub score_precision: usize,
    /// 进程内结果缓存条数与存活秒数；任一为 0 = 关闭。
    pub cache_size: usize,
    pub cache_ttl_seconds: f64,
}

impl RerankerConfig {
    pub fn new(endpoint: String, api_key: String, model: String) -> Self {
        Self {
            endpoint,
            api_key,
            model,
            top_n: 10,
            min_score: 0.05,
            timeout_seconds: 60.0,
            instruct: None,
            char_budget: 32_000,
            input: RerankInputConfig::default(),
            credential_id: 0,
            score_precision: 3,
            cache_size: 512,
            cache_ttl_seconds: 600.0,
        }
    }
}

/// 指令感知重排模型（Qwen3-Reranker）的默认任务指令。模型自带的默认指令面向网页搜索；
/// 换成「代码仓库问答 -> 代码片段」后真实评测里重排得分显著提升。其它模型不发送 `instruction`。
pub fn default_rerank_instruction(model: &str) -> Option<&'static str> {
    model.to_lowercase().contains("qwen3-reranker").then_some(
        "Given a question about a software repository, find the source file or code snippet that defines or implements what is being asked about",
    )
}

/// 按总字符预算削减发送候选，返回 (文档文本, 对应的原始下标)（`chars` 输入模式，单条凭据重排器与渠道池共用）。
/// 预算超限时给每个候选按「水位线」均分：短文档原样保留，省下的额度让给长文档，
/// 每个候选截断时保留开头（含 `File:` 头），保证全部候选都能被评分，而不是只发前几个。
/// 远端 `results[].index` 相对【发送列表】，必须经下标映射回原 hit，否则会静默取错文档。
pub(crate) fn slim_hits(hits: &[SearchHit], char_budget: usize) -> (Vec<String>, Vec<usize>) {
    let texts: Vec<String> = hits.iter().map(document_text).collect();
    let lengths: Vec<usize> = texts.iter().map(|t| t.chars().count()).collect();
    let cap = per_document_cap(&lengths, char_budget);
    let mut documents = Vec::new();
    let mut keep = Vec::new();
    for (i, text) in texts.into_iter().enumerate() {
        if cap == 0 {
            break;
        }
        documents.push(if lengths[i] > cap {
            truncate(&text, cap)
        } else {
            text
        });
        keep.push(i);
    }
    if documents.len() < hits.len() {
        tracing::warn!(
            budget = char_budget,
            sent = documents.len(),
            total = hits.len(),
            "Rerank 字符预算过小，只发送部分候选"
        );
    }
    (documents, keep)
}

/// 发一次重排请求（不重试）：失败按渠道故障语义分类，供渠道池决定冷却与切换；
/// 单条凭据重排器的 `request` 也走它，行为保持不变（任何失败都降级为融合顺序）。
#[allow(clippy::too_many_arguments)]
pub(crate) async fn post_rerank(
    client: &Client,
    endpoint: &str,
    api_key: &str,
    model: &str,
    timeout: Duration,
    query: &str,
    documents: &[String],
    top_n: usize,
    instruction: Option<&str>,
) -> Result<Value, AttemptFailure> {
    // 借用型请求体：不把候选文档克隆进 `Value` DOM。
    let body = RerankRequest {
        model,
        query,
        documents,
        top_n: top_n.min(documents.len()),
        return_documents: false,
        instruction,
    };
    let response = client
        .post(endpoint)
        .bearer_auth(api_key)
        .timeout(timeout)
        .json(&body)
        .send()
        .await
        .map_err(AttemptFailure::from_reqwest)?;
    let status = response.status();
    if !status.is_success() {
        return Err(AttemptFailure::from_status(
            status.as_u16(),
            retry_after(&response),
            "",
        ));
    }
    response
        .json::<Value>()
        .await
        .map_err(|e| AttemptFailure::Transient(e.to_string()))
}

/// 从响应里取出 (发送列表下标, 已取整的分数)；不做 `min_score` 过滤与下标范围检查。
/// 先取整再比较：边界候选不因分数噪声时有时无。
pub(crate) fn parse_scores(payload: &Value, precision: usize) -> Vec<(usize, f64)> {
    payload
        .get("results")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|item| {
                    let index = usize::try_from(item.get("index")?.as_i64()?).ok()?;
                    let score = round_score(
                        item.get("relevance_score")
                            .or_else(|| item.get("score"))
                            .and_then(Value::as_f64)
                            .unwrap_or(0.0),
                        precision,
                    );
                    Some((index, score))
                })
                .collect()
        })
        .unwrap_or_default()
}

/// 渠道池专用的严格解析（返回未取整的原始分数，取整放在合并截断之后）：`results` 必须是数组、每项有整数下标（在 `0..doc_count` 内且不重复）
/// 和数值分数，条数不少于 `expected`。任何一条不满足都返回错误（由池按渠道故障冷却并换渠道），
/// 不静默丢弃坏项——否则会把不完整的结果当成功并缓存。单条凭据路径仍用宽松的 `parse_scores`。
pub(crate) fn parse_scores_strict(
    payload: &Value,
    doc_count: usize,
    expected: usize,
) -> Result<Vec<(usize, f64)>, String> {
    let items = payload
        .get("results")
        .and_then(Value::as_array)
        .ok_or_else(|| "Rerank response missing `results`".to_owned())?;
    let mut seen = vec![false; doc_count];
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let index = item
            .get("index")
            .and_then(Value::as_i64)
            .and_then(|i| usize::try_from(i).ok())
            .filter(|i| *i < doc_count)
            .ok_or_else(|| "Rerank response has an invalid `index`".to_owned())?;
        if std::mem::replace(&mut seen[index], true) {
            return Err(format!("Rerank response repeats index {index}"));
        }
        let score = item
            .get("relevance_score")
            .or_else(|| item.get("score"))
            .and_then(Value::as_f64)
            .filter(|s| s.is_finite())
            .ok_or_else(|| "Rerank response item has no numeric score".to_owned())?;
        out.push((index, score));
    }
    if out.len() < expected {
        return Err(format!(
            "Rerank response count mismatch: expected at least {expected}, got {}",
            out.len()
        ));
    }
    Ok(out)
}

/// 响应里的 token 用量（`meta.tokens` 三项之和）。
pub(crate) fn meta_tokens(payload: &Value) -> u64 {
    ["input_tokens", "output_tokens", "image_tokens"]
        .iter()
        .filter_map(|key| payload.pointer(&format!("/meta/tokens/{key}"))?.as_u64())
        .sum()
}

/// 全序：分数降序 -> 路径升序 -> 起始行升序 -> 内容哈希（与远端返回顺序无关），截 `top_n` 并去重。
/// 返回 (输出命中, 幸存者下标与分数)。
pub(crate) fn select_top(
    hits: Vec<SearchHit>,
    mut ranked: Vec<(usize, f64)>,
    top_n: usize,
) -> (Vec<SearchHit>, Vec<(usize, f64)>) {
    ranked.sort_by(|a, b| {
        b.1.total_cmp(&a.1)
            .then_with(|| tie_break(&hits[a.0], &hits[b.0]))
    });
    let mut slots: Vec<Option<SearchHit>> = hits.into_iter().map(Some).collect();
    let mut survivors: Vec<(usize, f64)> = Vec::new();
    let output: Vec<SearchHit> = ranked
        .into_iter()
        .take(top_n)
        .filter_map(|(index, score)| {
            let mut hit = slots.get_mut(index)?.take()?; // take 同时去重
            hit.score = score;
            survivors.push((index, score));
            Some(hit)
        })
        .collect();
    (output, survivors)
}

/// 命中缓存时按缓存的 (下标, 分数) 还原结果。
pub(crate) fn hits_from_cache(hits: Vec<SearchHit>, cached: Vec<(usize, f64)>) -> Vec<SearchHit> {
    let mut slots: Vec<Option<SearchHit>> = hits.into_iter().map(Some).collect();
    cached
        .into_iter()
        .filter_map(|(index, score)| {
            let mut hit = slots.get_mut(index)?.take()?;
            hit.score = score;
            Some(hit)
        })
        .collect()
}

pub struct OpenAIReranker {
    client: Client,
    config: RerankerConfig,
    usage: UsageReporter,
    cache: Option<RerankCache>,
    /// 缓存键里的输入裁剪标识（模式与参数），构造时算好。
    input_tag: String,
}

impl OpenAIReranker {
    pub fn new(config: RerankerConfig, metrics: Option<Arc<dyn MetricsSink>>) -> OceResult<Self> {
        let mut config = config;
        if config.instruct.is_none() {
            config.instruct = default_rerank_instruction(&config.model).map(str::to_owned);
        }
        let client = client_for_proxy(None)?;
        let usage = UsageReporter::new(metrics, config.credential_id);
        let cache = RerankCache::new(config.cache_size, config.cache_ttl_seconds);
        let input_tag = config.input.cache_tag(config.char_budget);
        Ok(Self {
            client,
            config,
            usage,
            cache,
            input_tag,
        })
    }

    /// 按输入裁剪配置生成发送文本，返回 (文档文本, 对应的原始下标)。
    fn slim_documents(&self, query: &str, hits: &[SearchHit]) -> (Vec<String>, Vec<usize>) {
        rerank_documents(query, hits, self.config.char_budget, &self.config.input)
    }

    async fn request(&self, query: &str, documents: &[String]) -> Result<Value, String> {
        post_rerank(
            &self.client,
            &self.config.endpoint,
            &self.config.api_key,
            &self.config.model,
            Duration::from_secs_f64(self.config.timeout_seconds.max(0.001)),
            query,
            documents,
            self.config.top_n,
            self.config.instruct.as_deref(),
        )
        .await
        .map_err(|failure| failure.message())
    }
}

#[derive(Serialize)]
struct RerankRequest<'a> {
    model: &'a str,
    query: &'a str,
    documents: &'a [String],
    top_n: usize,
    return_documents: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    instruction: Option<&'a str>,
}

/// 水位线：使 `sum(min(len, cap)) <= budget` 的最大 cap；总长不超预算时返回 `usize::MAX`。
pub(crate) fn per_document_cap(lengths: &[usize], budget: usize) -> usize {
    if lengths.iter().sum::<usize>() <= budget {
        return usize::MAX;
    }
    let mut sorted: Vec<usize> = lengths.to_vec();
    sorted.sort_unstable();
    let mut remaining = budget;
    for (i, len) in sorted.iter().enumerate() {
        let left = sorted.len() - i;
        if len * left > remaining {
            return remaining / left;
        }
        remaining -= len;
    }
    usize::MAX
}

/// 同分时的确定顺序：路径升序 -> 起始行升序 -> 内容哈希（无哈希时用正文）。
fn tie_break(a: &SearchHit, b: &SearchHit) -> std::cmp::Ordering {
    let ident = |h: &SearchHit| -> String {
        if h.content_hash.is_empty() {
            h.content.clone()
        } else {
            h.content_hash.clone()
        }
    };
    a.path
        .cmp(&b.path)
        .then(a.start_line.cmp(&b.start_line))
        .then_with(|| ident(a).cmp(&ident(b)))
}

pub(crate) fn document_text(hit: &SearchHit) -> String {
    if hit.path.is_empty() {
        return hit.content.clone();
    }
    format!(
        "File: {}\nLines: {}-{}\n\n{}",
        hit.path, hit.start_line, hit.end_line, hit.content
    )
}

#[async_trait]
impl Reranker for OpenAIReranker {
    /// 失败一律降级为检索原顺序的前 `top_n`，不向上抛错。
    async fn rerank(&self, query: &str, hits: Vec<SearchHit>) -> OceResult<Vec<SearchHit>> {
        self.run(query, hits).await.map(|outcome| outcome.hits)
    }

    /// 显式报告降级：降级结果与「重排分数恰好等于召回分数」无法从分数上区分。
    async fn rerank_checked(&self, query: &str, hits: Vec<SearchHit>) -> OceResult<RerankOutcome> {
        self.run(query, hits).await
    }

    /// 按本重排器的输入裁剪规则算一遍发送文本的量（与 `run` 发送的文档相同）。
    async fn input_cost(&self, query: &str, hits: &[SearchHit]) -> Option<(usize, usize)> {
        Some(documents_cost(&self.slim_documents(query, hits).0))
    }
}

impl OpenAIReranker {
    /// 重排一次；`scored = false` 表示没有拿到模型分数、原样返回了候选（降级）。
    async fn run(&self, query: &str, hits: Vec<SearchHit>) -> OceResult<RerankOutcome> {
        let passthrough = |hits: Vec<SearchHit>| RerankOutcome {
            hits,
            scored: false,
        };
        if hits.is_empty() {
            return Ok(passthrough(hits));
        }
        let top_n = self.config.top_n;
        // 缓存只存成功响应的结果：请求失败时降级为检索原顺序，不能被缓存下来。
        let key = self.cache.as_ref().map(|_| {
            cache_key(
                query,
                &self.config.model,
                self.config.instruct.as_deref(),
                &self.input_tag,
                &hits,
            )
        });
        if let (Some(cache), Some(key)) = (&self.cache, &key) {
            if let Some(cached) = cache.get(key) {
                return Ok(RerankOutcome {
                    hits: hits_from_cache(hits, cached),
                    scored: true,
                });
            }
        }
        let (documents, keep) = self.slim_documents(query, &hits);
        if documents.is_empty() {
            return Ok(passthrough(hits.into_iter().take(top_n).collect()));
        }
        let payload = match self.request(query, &documents).await {
            Ok(payload) => payload,
            Err(error) => {
                tracing::warn!("Rerank 请求失败，沿用检索顺序: {error}");
                return Ok(passthrough(hits.into_iter().take(top_n).collect()));
            }
        };

        let ranked: Vec<(usize, f64)> = parse_scores(&payload, self.config.score_precision)
            .into_iter()
            .filter(|&(index, score)| index < keep.len() && score >= self.config.min_score)
            .map(|(index, score)| (keep[index], score))
            .collect();
        let (output, survivors) = select_top(hits, ranked, top_n);
        if let (Some(cache), Some(key)) = (&self.cache, key) {
            cache.put(key, survivors);
        }

        let tokens = meta_tokens(&payload);
        // rerank 无 prompt/completion 之分：总量记入 prompt。
        self.usage.report("rerank", &self.config.model, tokens, 0);
        Ok(RerankOutcome {
            hits: output,
            scored: true,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use axum::extract::State;
    use axum::http::StatusCode;
    use axum::response::IntoResponse;
    use axum::routing::post;
    use axum::{Json, Router};
    use serde_json::json;

    use super::*;
    use crate::test_util::spawn;

    struct Mock {
        requests: Mutex<Vec<Value>>,
        reply: Mutex<(StatusCode, Value)>,
    }

    async fn handler(
        State(m): State<Arc<Mock>>,
        Json(body): Json<Value>,
    ) -> axum::response::Response {
        m.requests.lock().unwrap().push(body);
        let (status, value) = m.reply.lock().unwrap().clone();
        (status, Json(value)).into_response()
    }

    async fn start(status: StatusCode, reply: Value) -> (Arc<Mock>, String) {
        let mock = Arc::new(Mock {
            requests: Mutex::new(vec![]),
            reply: Mutex::new((status, reply)),
        });
        let addr = spawn(
            Router::new()
                .route("/rerank", post(handler))
                .with_state(mock.clone()),
        )
        .await;
        (mock, format!("http://{addr}/rerank"))
    }

    fn hit(name: &str, content: &str) -> SearchHit {
        SearchHit {
            blob_name: name.into(),
            path: format!("{name}.rs"),
            content: content.into(),
            score: 0.0,
            content_hash: String::new(),
            start_line: 1,
            end_line: 3,
        }
    }

    fn reranker(url: String, top_n: usize, min_score: f64) -> OpenAIReranker {
        let mut cfg = RerankerConfig::new(url, "k".into(), "rm".into());
        cfg.top_n = top_n;
        cfg.min_score = min_score;
        OpenAIReranker::new(cfg, None).unwrap()
    }

    #[tokio::test]
    async fn parses_results_filters_min_score_and_replaces_score() {
        let (mock, url) = start(
            StatusCode::OK,
            json!({"results": [
                {"index": 2, "relevance_score": 0.9},
                {"index": 0, "score": 0.5},
                {"index": 1, "relevance_score": 0.01},
                {"index": 9, "relevance_score": 0.99},
            ]}),
        )
        .await;
        let out = reranker(url, 5, 0.05)
            .rerank("q", vec![hit("a", "A"), hit("b", "B"), hit("c", "C")])
            .await
            .unwrap();
        let names: Vec<_> = out.iter().map(|h| h.blob_name.as_str()).collect();
        assert_eq!(names, ["c", "a"]);
        assert_eq!(out[0].score, 0.9);
        let req = mock.requests.lock().unwrap()[0].clone();
        assert_eq!(req["return_documents"], false);
        assert_eq!(req["top_n"], 3);
        assert_eq!(req["documents"][0], "File: a.rs\nLines: 1-3\n\nA");
    }

    #[test]
    fn default_instruction_only_for_instruction_aware_rerankers() {
        assert!(default_rerank_instruction("Qwen/Qwen3-Reranker-0.6B").is_some());
        assert!(default_rerank_instruction("jina-reranker-v3.5").is_none());
    }

    #[tokio::test]
    async fn char_budget_truncates_and_maps_indexes() {
        let (mock, url) = start(
            StatusCode::OK,
            json!({"results": [{"index": 1, "relevance_score": 0.8}]}),
        )
        .await;
        let mut cfg = RerankerConfig::new(url, "k".into(), "rm".into());
        cfg.char_budget = 60;
        let r = OpenAIReranker::new(cfg, None).unwrap();
        let hits = vec![
            hit("a", &"x".repeat(10)),
            hit("b", &"y".repeat(100)),
            hit("c", "z"),
        ];
        let out = r.rerank("q", hits).await.unwrap();
        assert_eq!(out[0].blob_name, "b");
        let req = mock.requests.lock().unwrap()[0].clone();
        let docs = req["documents"].as_array().unwrap();
        // 预算不够时每个候选均分截短（保留开头），三个候选都要发送，不再丢弃 c。
        assert_eq!(docs.len(), 3);
        let lens: Vec<usize> = docs
            .iter()
            .map(|d| d.as_str().unwrap().chars().count())
            .collect();
        assert!(lens.iter().all(|l| *l <= 20), "{lens:?}");
        assert!(docs[1].as_str().unwrap().starts_with("File: b.rs"));
    }

    #[tokio::test]
    async fn evidence_mode_sends_windows_and_returns_original_hits() {
        let (mock, url) = start(
            StatusCode::OK,
            json!({"results": [
                {"index": 0, "relevance_score": 0.9},
                {"index": 1, "relevance_score": 0.5},
            ]}),
        )
        .await;
        let mut cfg = RerankerConfig::new(url, "k".into(), "rm".into());
        cfg.min_score = 0.0;
        cfg.input = RerankInputConfig {
            mode: crate::rerank_input::RerankInputMode::Evidence,
            min_doc_tokens: 16,
            max_doc_tokens: 64,
            ..RerankInputConfig::default()
        };
        let r = OpenAIReranker::new(cfg, None).unwrap();
        let long = format!(
            "{}fn needle_target() {{\n    body();\n}}\n",
            "// filler line\n".repeat(200)
        );
        let hits = vec![
            SearchHit {
                content_hash: "h1".into(),
                ..hit("a", &long)
            },
            hit("b", "B"),
        ];
        let query = "needle_target 在哪里";
        let cost = r.input_cost(query, &hits).await.unwrap();
        let out = r.rerank(query, hits).await.unwrap();
        // 返回给调用方的是完整正文与原内容哈希，只有分数被替换。
        assert_eq!(out[0].blob_name, "a");
        assert_eq!(out[0].content, long);
        assert_eq!(out[0].content_hash, "h1");
        assert_eq!(out[0].score, 0.9);
        let req = mock.requests.lock().unwrap()[0].clone();
        let docs: Vec<String> = req["documents"]
            .as_array()
            .unwrap()
            .iter()
            .map(|d| d.as_str().unwrap().to_owned())
            .collect();
        assert_eq!(docs.len(), 2);
        assert!(docs[0].starts_with("File: a.rs\nLines: 1-3\n\n"));
        assert!(docs[0].contains("fn needle_target() {"), "{}", docs[0]);
        assert!(crate::estimate_tokens(&docs[0]) <= 64);
        assert_eq!(docs[1], "File: b.rs\nLines: 1-3\n\nB");
        assert_eq!(cost, documents_cost(&docs));
    }

    #[tokio::test]
    async fn degrades_to_original_order_on_failure() {
        let (_m, url) = start(StatusCode::INTERNAL_SERVER_ERROR, json!({})).await;
        let out = reranker(url, 2, 0.05)
            .rerank("q", vec![hit("a", "A"), hit("b", "B"), hit("c", "C")])
            .await
            .unwrap();
        let names: Vec<_> = out.iter().map(|h| h.blob_name.as_str()).collect();
        assert_eq!(names, ["a", "b"]);
    }

    #[tokio::test]
    async fn reports_degrade_explicitly_even_when_scores_match_the_input() {
        // 模型给的分数恰好等于召回分数（`hit` 的 0.0）：分数上与降级无法区分，仍要报告「已评分」。
        let (_m, url) = start(
            StatusCode::OK,
            json!({"results": [{"index": 1, "relevance_score": 0.0}]}),
        )
        .await;
        let out = reranker(url, 5, 0.0)
            .rerank_checked("q", vec![hit("a", "A"), hit("b", "B")])
            .await
            .unwrap();
        assert!(out.scored);
        assert_eq!(out.hits.len(), 1);
        assert_eq!(out.hits[0].blob_name, "b");
        assert_eq!(out.hits[0].score, 0.0);

        // 请求失败降级为检索原顺序：报告「未评分」。
        let (_m, url) = start(StatusCode::INTERNAL_SERVER_ERROR, json!({})).await;
        let out = reranker(url, 2, 0.05)
            .rerank_checked("q", vec![hit("a", "A"), hit("b", "B"), hit("c", "C")])
            .await
            .unwrap();
        assert!(!out.scored);
        let names: Vec<_> = out.hits.iter().map(|h| h.blob_name.as_str()).collect();
        assert_eq!(names, ["a", "b"]);
    }

    #[tokio::test]
    async fn degrades_on_connection_error() {
        let out = reranker("http://127.0.0.1:1/rerank".into(), 1, 0.0)
            .rerank("q", vec![hit("a", "A"), hit("b", "B")])
            .await
            .unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].blob_name, "a");
    }

    #[tokio::test]
    async fn records_rerank_tokens() {
        let (_m, url) = start(
            StatusCode::OK,
            json!({"results": [{"index": 0, "relevance_score": 0.9}], "meta": {"tokens": {"input_tokens": 12}}}),
        )
        .await;
        let r = reranker(url, 5, 0.0);
        let (res, total) = oce_core::usage::collect_usage(r.rerank("q", vec![hit("a", "A")])).await;
        res.unwrap();
        assert_eq!(total, 12);
    }

    // ---- 取整 / 全序 / 缓存 ----

    use std::sync::atomic::{AtomicU64, Ordering};

    /// 每次请求给分数加 ±0.004 的抖动（大于取整精度），模拟硅基流动的分数波动。
    struct Jitter {
        calls: AtomicU64,
    }

    async fn jitter_handler(State(m): State<Arc<Jitter>>, Json(body): Json<Value>) -> Json<Value> {
        let call = m.calls.fetch_add(1, Ordering::SeqCst) + 1;
        let n = body["documents"].as_array().map_or(0, Vec::len);
        let results: Vec<Value> = (0..n)
            .map(|i| {
                let r = (call.wrapping_mul(2654435761).wrapping_add(i as u64 * 40503)) % 8001;
                let jitter = (r as f64 - 4000.0) / 1_000_000.0;
                // 基础分在 0.3 附近且彼此靠得很近：不取整时顺序会随抖动变化。
                json!({"index": i, "relevance_score": 0.3 + 0.0005 * i as f64 + jitter})
            })
            .collect();
        Json(json!({ "results": results }))
    }

    async fn start_jitter() -> (Arc<Jitter>, String) {
        let m = Arc::new(Jitter {
            calls: AtomicU64::new(0),
        });
        let addr = spawn(
            Router::new()
                .route("/rerank", post(jitter_handler))
                .with_state(m.clone()),
        )
        .await;
        (m, format!("http://{addr}/rerank"))
    }

    fn cfg(url: String, cache_size: usize, ttl: f64) -> OpenAIReranker {
        let mut c = RerankerConfig::new(url, "k".into(), "rm".into());
        c.top_n = 10;
        c.min_score = 0.0;
        c.cache_size = cache_size;
        c.cache_ttl_seconds = ttl;
        OpenAIReranker::new(c, None).unwrap()
    }

    fn cands() -> Vec<SearchHit> {
        ["a", "b", "c", "d", "e"]
            .iter()
            .map(|n| hit(n, &format!("body {n}")))
            .collect()
    }

    #[tokio::test]
    async fn cache_makes_jittery_scores_identical_twenty_times() {
        let (mock, url) = start_jitter().await;
        let r = cfg(url, 512, 600.0);
        let first = r.rerank("q", cands()).await.unwrap();
        assert_eq!(first.len(), 5);
        for _ in 0..19 {
            assert_eq!(r.rerank("q", cands()).await.unwrap(), first);
        }
        assert_eq!(
            mock.calls.load(Ordering::SeqCst),
            1,
            "后 19 次命中缓存，不再请求"
        );
        // 查询或候选变化 = 新键，重新请求。
        r.rerank("q2", cands()).await.unwrap();
        r.rerank("q", cands().into_iter().take(4).collect())
            .await
            .unwrap();
        assert_eq!(mock.calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn cache_disabled_requests_every_time_and_scores_are_rounded() {
        let (mock, url) = start_jitter().await;
        for r in [cfg(url.clone(), 0, 600.0), cfg(url, 512, 0.0)] {
            let before = mock.calls.load(Ordering::SeqCst);
            for _ in 0..3 {
                let out = r.rerank("q", cands()).await.unwrap();
                // 分数已取整到 3 位。
                assert!(
                    out.iter()
                        .all(|h| (h.score * 1000.0).round() / 1000.0 == h.score)
                );
            }
            assert_eq!(mock.calls.load(Ordering::SeqCst) - before, 3);
        }
    }

    #[tokio::test]
    async fn cache_entry_expires_after_ttl() {
        let (mock, url) = start_jitter().await;
        let r = cfg(url, 8, 0.1);
        r.rerank("q", cands()).await.unwrap();
        r.rerank("q", cands()).await.unwrap();
        assert_eq!(mock.calls.load(Ordering::SeqCst), 1);
        tokio::time::sleep(Duration::from_millis(150)).await;
        r.rerank("q", cands()).await.unwrap();
        assert_eq!(mock.calls.load(Ordering::SeqCst), 2, "过期后重新请求");
    }

    #[tokio::test]
    async fn failures_are_not_cached_and_ties_sort_by_path() {
        // 失败降级的结果不进缓存：服务恢复后立即生效。
        let (mock, url) = start(StatusCode::INTERNAL_SERVER_ERROR, json!({})).await;
        let r = cfg(url, 8, 600.0);
        assert_eq!(r.rerank("q", cands()).await.unwrap().len(), 5);
        *mock.reply.lock().unwrap() = (
            StatusCode::OK,
            json!({"results": [
                {"index": 3, "relevance_score": 0.5004},
                {"index": 1, "relevance_score": 0.4996},
                {"index": 2, "relevance_score": 0.5},
            ]}),
        );
        let out = r.rerank("q", cands()).await.unwrap();
        // 取整后三者并列 0.5，按路径升序：b、c、d。
        let names: Vec<_> = out.iter().map(|h| h.blob_name.as_str()).collect();
        assert_eq!(names, ["b", "c", "d"]);
        assert!(out.iter().all(|h| h.score == 0.5));
    }

    #[tokio::test]
    async fn min_score_compares_rounded_score() {
        let (_m, url) = start(
            StatusCode::OK,
            json!({"results": [
                {"index": 0, "relevance_score": 0.0496},
                {"index": 1, "relevance_score": 0.0494},
            ]}),
        )
        .await;
        // 0.0496 取整为 0.050，达到阈值 0.05；0.0494 取整为 0.049，被淘汰。
        let out = reranker(url, 5, 0.05)
            .rerank("q", vec![hit("a", "A"), hit("b", "B")])
            .await
            .unwrap();
        let names: Vec<_> = out.iter().map(|h| h.blob_name.as_str()).collect();
        assert_eq!(names, ["a"]);
    }
}
