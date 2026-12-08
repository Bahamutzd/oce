//! SiliconFlow/Cohere 风格的 rerank 客户端（对应 Python `embed/openai_reranker.py`）。

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use oce_core::OceResult;
use oce_core::SearchHit;
use oce_core::metrics::MetricsSink;
use oce_core::ports::Reranker;
use reqwest::Client;
use serde::Serialize;
use serde_json::Value;

use crate::http::{client_for_proxy, truncate};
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
    /// 发送文档的总字符预算（远端 n_ctx=32768 tokens，CJK 最坏约 0.76 token/字）。
    pub char_budget: usize,
    pub credential_id: i64,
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
            credential_id: 0,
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

pub struct OpenAIReranker {
    client: Client,
    config: RerankerConfig,
    usage: UsageReporter,
}

impl OpenAIReranker {
    pub fn new(config: RerankerConfig, metrics: Option<Arc<dyn MetricsSink>>) -> OceResult<Self> {
        let mut config = config;
        if config.instruct.is_none() {
            config.instruct = default_rerank_instruction(&config.model).map(str::to_owned);
        }
        let client = client_for_proxy(None)?;
        let usage = UsageReporter::new(metrics, config.credential_id);
        Ok(Self {
            client,
            config,
            usage,
        })
    }

    /// 按总字符预算削减发送候选，返回 (文档文本, 对应的原始下标)。
    /// 预算超限时给每个候选按「水位线」均分：短文档原样保留，省下的额度让给长文档，
    /// 每个候选截断时保留开头（含 `File:` 头），保证全部候选都能被评分，而不是只发前几个。
    /// 远端 `results[].index` 相对【发送列表】，必须经下标映射回原 hit，否则会静默取错文档。
    fn slim_documents(&self, hits: &[SearchHit]) -> (Vec<String>, Vec<usize>) {
        let texts: Vec<String> = hits.iter().map(document_text).collect();
        let lengths: Vec<usize> = texts.iter().map(|t| t.chars().count()).collect();
        let cap = per_document_cap(&lengths, self.config.char_budget);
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
                budget = self.config.char_budget,
                sent = documents.len(),
                total = hits.len(),
                "Rerank 字符预算过小，只发送部分候选"
            );
        }
        (documents, keep)
    }

    async fn request(&self, query: &str, documents: &[String]) -> Result<Value, String> {
        // 借用型请求体：不把候选文档克隆进 `Value` DOM。
        let body = RerankRequest {
            model: &self.config.model,
            query,
            documents,
            top_n: self.config.top_n.min(documents.len()),
            return_documents: false,
            instruction: self.config.instruct.as_deref(),
        };
        let response = self
            .client
            .post(&self.config.endpoint)
            .bearer_auth(&self.config.api_key)
            .timeout(Duration::from_secs_f64(
                self.config.timeout_seconds.max(0.001),
            ))
            .json(&body)
            .send()
            .await
            .map_err(|e| e.without_url().to_string())?;
        if !response.status().is_success() {
            return Err(format!("HTTP {}", response.status().as_u16()));
        }
        response.json::<Value>().await.map_err(|e| e.to_string())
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
fn per_document_cap(lengths: &[usize], budget: usize) -> usize {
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

fn document_text(hit: &SearchHit) -> String {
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
        if hits.is_empty() {
            return Ok(hits);
        }
        let top_n = self.config.top_n;
        let (documents, keep) = self.slim_documents(&hits);
        if documents.is_empty() {
            return Ok(hits.into_iter().take(top_n).collect());
        }
        let payload = match self.request(query, &documents).await {
            Ok(payload) => payload,
            Err(error) => {
                tracing::warn!("Rerank 请求失败，沿用检索顺序: {error}");
                return Ok(hits.into_iter().take(top_n).collect());
            }
        };

        let mut ranked: Vec<(usize, f64)> = payload
            .get("results")
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(|item| {
                        let index = usize::try_from(item.get("index")?.as_i64()?).ok()?;
                        let score = item
                            .get("relevance_score")
                            .or_else(|| item.get("score"))
                            .and_then(Value::as_f64)
                            .unwrap_or(0.0);
                        (index < keep.len() && score >= self.config.min_score)
                            .then(|| (keep[index], score))
                    })
                    .collect()
            })
            .unwrap_or_default();
        ranked.sort_by(|a, b| b.1.total_cmp(&a.1));

        let mut slots: Vec<Option<SearchHit>> = hits.into_iter().map(Some).collect();
        let output: Vec<SearchHit> = ranked
            .into_iter()
            .take(top_n)
            .filter_map(|(index, score)| {
                let mut hit = slots.get_mut(index)?.take()?; // take 同时去重
                hit.score = score;
                Some(hit)
            })
            .collect();

        let tokens: u64 = ["input_tokens", "output_tokens", "image_tokens"]
            .iter()
            .filter_map(|key| payload.pointer(&format!("/meta/tokens/{key}"))?.as_u64())
            .sum();
        // rerank 无 prompt/completion 之分：总量记入 prompt。
        self.usage.report("rerank", &self.config.model, tokens, 0);
        Ok(output)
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
}
