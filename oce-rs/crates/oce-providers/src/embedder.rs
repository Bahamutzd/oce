//! OpenAI 兼容 embedding 客户端（对应 Python `embed/openai_embedder.py`）。
//!
//! 与 Python 版的差异：不经 openai SDK，直接 POST 完整 endpoint URL；字符预算按 Unicode 字符计数。

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures::{StreamExt, TryStreamExt, stream};
use oce_core::metrics::MetricsSink;
use oce_core::ports::Embedder;
use oce_core::{OceError, OceResult};
use reqwest::Client;
use serde_json::{Value, json};

use crate::http::{RetryPolicy, client_for_proxy, send_with_retry};
use crate::usage::UsageReporter;

#[derive(Debug, Clone)]
pub struct EmbedderConfig {
    /// 完整 URL，例如 `http://127.0.0.1:8994/v1/embeddings`。
    pub endpoint: String,
    pub api_key: String,
    pub model: String,
    pub dimensions: usize,
    pub max_batch_size: usize,
    pub max_batch_chars: usize,
    pub max_input_chars: usize,
    pub input_overlap_chars: usize,
    pub max_concurrency: usize,
    pub timeout_seconds: f64,
    pub proxy: Option<String>,
    pub query_instruction: String,
    /// 非对称模型的 `input_type`（查询侧 / 文档侧）；空串表示请求里不带该字段。
    pub query_input_type: String,
    pub document_input_type: String,
    pub credential_id: i64,
}

/// 查询向量缓存默认容量（1024 维约 4MB）。
const QUERY_CACHE_CAPACITY: usize = 1024;

/// 极简 LRU：用单调递增的「使用序号」代替链表，淘汰时线性找最旧项。
/// 容量只有上千，淘汰只发生在缓存已满的 miss 路径（此时已经付出了一次网络调用），线性扫描可忽略。
struct QueryCache {
    capacity: usize,
    tick: u64,
    entries: HashMap<String, (u64, Arc<Vec<f32>>)>,
}

impl QueryCache {
    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            tick: 0,
            entries: HashMap::new(),
        }
    }

    fn get(&mut self, key: &str) -> Option<Arc<Vec<f32>>> {
        self.tick += 1;
        let tick = self.tick;
        self.entries.get_mut(key).map(|(used, vector)| {
            *used = tick;
            vector.clone()
        })
    }

    fn put(&mut self, key: String, vector: Arc<Vec<f32>>) {
        if self.capacity == 0 {
            return;
        }
        self.tick += 1;
        if !self.entries.contains_key(&key) && self.entries.len() >= self.capacity {
            if let Some(oldest) = self
                .entries
                .iter()
                .min_by_key(|(_, (used, _))| *used)
                .map(|(k, _)| k.clone())
            {
                self.entries.remove(&oldest);
            }
        }
        self.entries.insert(key, (self.tick, vector));
    }
}

/// 非对称嵌入模型的默认 `input_type`（查询侧, 文档侧）。NVIDIA API Catalog / NIM 的检索嵌入模型
/// （`nvidia/nemotron-*-embed-*`、`nvidia/*embedqa*` 等）不带 `input_type` 会直接返回 400；其它模型不发送。
pub fn default_input_types(model: &str) -> Option<(&'static str, &'static str)> {
    let model = model.to_lowercase();
    (model.starts_with("nvidia/") && model.contains("embed")).then_some(("query", "passage"))
}

/// 指令感知嵌入模型（Qwen3-Embedding）的默认查询前缀：查询侧必须带任务指令，文档侧不带。
/// 缺省时模型把自然语言问题当普通句子编码，对代码仓库检索掉分明显；其它模型返回空串（不加前缀）。
pub fn default_query_instruction(model: &str) -> &'static str {
    if model.to_lowercase().contains("qwen3-embedding") {
        "Instruct: Given a natural language question about a source code repository, retrieve the code file or snippet that implements or answers it\nQuery: "
    } else {
        ""
    }
}

pub struct OpenAIEmbedder {
    client: Client,
    config: EmbedderConfig,
    usage: UsageReporter,
    /// 检索路径（`embed_query`）的重试策略：快速失败，不让一次检索被限流拖住。
    retry: RetryPolicy,
    /// 建索引路径（`embed_documents`）的重试策略：遇到 429 耐心等待限流窗口恢复。
    document_retry: RetryPolicy,
    /// 查询向量缓存。缓存随嵌入器实例存活：凭据 reload 会构造新的嵌入器，旧缓存随之丢弃，
    /// 因此不会把旧模型/旧维度的向量带到新配置下；key 里仍带模型与维度作为双保险。
    query_cache: Mutex<QueryCache>,
}

impl OpenAIEmbedder {
    pub fn new(config: EmbedderConfig, metrics: Option<Arc<dyn MetricsSink>>) -> OceResult<Self> {
        if config.max_batch_size < 1 || config.max_concurrency < 1 {
            return Err(OceError::infra(
                "Embedding batch size and concurrency must be positive",
            ));
        }
        if config.max_input_chars < 1 || config.max_batch_chars < config.max_input_chars {
            return Err(OceError::infra("Embedding character budgets are invalid"));
        }
        if config.input_overlap_chars >= config.max_input_chars {
            return Err(OceError::infra(
                "Embedding input overlap must be smaller than its window",
            ));
        }
        let mut config = config;
        if config.query_instruction.is_empty() {
            config.query_instruction = default_query_instruction(&config.model).to_owned();
        }
        if config.query_input_type.is_empty() && config.document_input_type.is_empty() {
            if let Some((query, document)) = default_input_types(&config.model) {
                config.query_input_type = query.to_owned();
                config.document_input_type = document.to_owned();
            }
        }
        let client = client_for_proxy(config.proxy.as_deref())?;
        let usage = UsageReporter::new(metrics, config.credential_id);
        Ok(Self {
            client,
            config,
            usage,
            retry: RetryPolicy::default(),
            document_retry: RetryPolicy::default().patient_on_rate_limit(),
            query_cache: Mutex::new(QueryCache::new(QUERY_CACHE_CAPACITY)),
        })
    }

    /// 调整查询向量缓存容量（0 = 关闭缓存）。
    pub fn with_query_cache_capacity(mut self, capacity: usize) -> Self {
        self.query_cache = Mutex::new(QueryCache::new(capacity));
        self
    }

    /// 同时设置检索与建索引两条路径的重试策略。
    pub fn with_retry_policy(mut self, retry: RetryPolicy) -> Self {
        self.retry = retry;
        self.document_retry = retry;
        self
    }

    /// 只设置建索引路径（`embed_documents`）的重试策略。
    pub fn with_document_retry_policy(mut self, retry: RetryPolicy) -> Self {
        self.document_retry = retry;
        self
    }

    /// 切分超长输入 → 分批并发请求 → 按原文本加权池化回一条向量。
    async fn embed_texts(
        &self,
        texts: &[String],
        input_type: &str,
        retry: RetryPolicy,
    ) -> OceResult<Vec<Vec<f32>>> {
        if texts.is_empty() {
            return Ok(Vec::new());
        }
        let groups: Vec<Vec<String>> = texts.iter().map(|t| self.split_input(t)).collect();
        let segments: Vec<String> = groups.iter().flatten().cloned().collect();
        let vectors = self.embed_segments(segments, input_type, retry).await?;

        let mut output = Vec::with_capacity(groups.len());
        let mut offset = 0;
        for group in &groups {
            let next = offset + group.len();
            output.push(self.pool_vectors(&vectors[offset..next], group)?);
            offset = next;
        }
        Ok(output)
    }

    async fn embed_segments(
        &self,
        texts: Vec<String>,
        input_type: &str,
        retry: RetryPolicy,
    ) -> OceResult<Vec<Vec<f32>>> {
        let batches = self.make_batches(texts);
        // buffered 保持输入顺序，同时限制并发度。
        let results: Vec<Vec<Vec<f32>>> = stream::iter(batches)
            .map(|batch| self.embed_batch(batch, input_type, retry))
            .buffered(self.config.max_concurrency)
            .try_collect()
            .await?;
        Ok(results.into_iter().flatten().collect())
    }

    fn make_batches(&self, texts: Vec<String>) -> Vec<Vec<String>> {
        let mut batches = Vec::new();
        let mut batch: Vec<String> = Vec::new();
        let mut batch_chars = 0usize;
        for text in texts {
            let text_chars = text.chars().count().max(1);
            if !batch.is_empty()
                && (batch.len() >= self.config.max_batch_size
                    || batch_chars + text_chars > self.config.max_batch_chars)
            {
                batches.push(std::mem::take(&mut batch));
                batch_chars = 0;
            }
            batch.push(text);
            batch_chars += text_chars;
        }
        if !batch.is_empty() {
            batches.push(batch);
        }
        batches
    }

    /// 超长输入按窗口分段，尽量在换行/空格处断开（只在窗口后半段找断点），相邻段重叠。
    fn split_input(&self, text: &str) -> Vec<String> {
        let max = self.config.max_input_chars;
        let chars: Vec<char> = text.chars().collect();
        if chars.len() <= max {
            return vec![text.to_owned()];
        }
        let mut segments = Vec::new();
        let mut start = 0;
        while start < chars.len() {
            let hard_end = (start + max).min(chars.len());
            let mut end = hard_end;
            if hard_end < chars.len() {
                let search_start = start + max / 2;
                let boundary = (search_start..hard_end)
                    .rev()
                    .find(|&i| chars[i] == '\n' || chars[i] == ' ');
                if let Some(boundary) = boundary {
                    end = boundary + 1;
                }
            }
            segments.push(chars[start..end].iter().collect());
            if end >= chars.len() {
                break;
            }
            start = (start + 1).max(end.saturating_sub(self.config.input_overlap_chars));
        }
        segments
    }

    /// 多段向量按段长加权平均后 L2 归一化。
    fn pool_vectors(&self, vectors: &[Vec<f32>], segments: &[String]) -> OceResult<Vec<f32>> {
        if vectors.len() != segments.len() || vectors.is_empty() {
            return Err(OceError::infra("Embedding segment count mismatch"));
        }
        if vectors.len() == 1 {
            return Ok(vectors[0].clone());
        }
        let weights: Vec<f64> = segments
            .iter()
            .map(|s| s.chars().count().max(1) as f64)
            .collect();
        let total: f64 = weights.iter().sum();
        let mut pooled = vec![0f64; self.config.dimensions];
        for (vector, weight) in vectors.iter().zip(&weights) {
            for (slot, value) in pooled.iter_mut().zip(vector) {
                *slot += f64::from(*value) * weight / total;
            }
        }
        let norm = pooled.iter().map(|v| v * v).sum::<f64>().sqrt();
        Ok(pooled
            .into_iter()
            .map(|v| {
                if norm > 0.0 {
                    (v / norm) as f32
                } else {
                    v as f32
                }
            })
            .collect())
    }

    async fn embed_batch(
        &self,
        texts: Vec<String>,
        input_type: &str,
        retry: RetryPolicy,
    ) -> OceResult<Vec<Vec<f32>>> {
        let mut body = json!({
            "model": self.config.model,
            "input": texts,
            "dimensions": self.config.dimensions,
            "encoding_format": "float",
        });
        if !input_type.is_empty() {
            body["input_type"] = json!(input_type);
        }
        let timeout = Duration::from_secs_f64(self.config.timeout_seconds.max(0.001));
        let raw = send_with_retry("embedding request", retry, || {
            self.client
                .post(&self.config.endpoint)
                .bearer_auth(&self.config.api_key)
                .timeout(timeout)
                .json(&body)
        })
        .await?;
        let payload: Value = serde_json::from_slice(&raw)
            .map_err(|e| OceError::infra(format!("Embedding response is not valid JSON: {e}")))?;

        let mut items: Vec<(i64, Vec<f32>)> = payload
            .get("data")
            .and_then(Value::as_array)
            .ok_or_else(|| OceError::infra("Embedding response missing `data`"))?
            .iter()
            .enumerate()
            .map(|(position, item)| {
                let index = item
                    .get("index")
                    .and_then(Value::as_i64)
                    .unwrap_or(position as i64);
                let embedding = item
                    .get("embedding")
                    .and_then(Value::as_array)
                    .ok_or_else(|| OceError::infra("Embedding response item missing `embedding`"))?
                    .iter()
                    .map(|v| v.as_f64().map(|f| f as f32))
                    .collect::<Option<Vec<f32>>>()
                    .ok_or_else(|| {
                        OceError::infra("Embedding response contains non-numeric values")
                    })?;
                Ok((index, embedding))
            })
            .collect::<OceResult<_>>()?;
        items.sort_by_key(|(index, _)| *index);
        let vectors: Vec<Vec<f32>> = items.into_iter().map(|(_, v)| v).collect();
        if vectors.len() != texts.len() {
            return Err(OceError::infra(format!(
                "Embedding response count mismatch: expected {}, got {}",
                texts.len(),
                vectors.len()
            )));
        }
        if vectors.iter().any(|v| v.len() != self.config.dimensions) {
            return Err(OceError::infra("Embedding response dimension mismatch"));
        }
        let tokens = payload
            .pointer("/usage/total_tokens")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        // embed 无 prompt/completion 之分：总量记入 prompt。
        self.usage.report("embed", &self.config.model, tokens, 0);
        Ok(vectors)
    }
}

#[async_trait]
impl Embedder for OpenAIEmbedder {
    async fn embed_documents(&self, texts: &[String]) -> OceResult<Vec<Vec<f32>>> {
        self.embed_texts(texts, &self.config.document_input_type, self.document_retry)
            .await
    }

    async fn embed_query(&self, text: &str) -> OceResult<Vec<f32>> {
        // 规范化只去首尾空白：中间空白可能影响嵌入结果，不做合并。
        let text = text.trim();
        let key = format!(
            "{}\0{}\0{}",
            self.config.model, self.config.dimensions, text
        );
        if let Some(hit) = self
            .query_cache
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&key)
        {
            return Ok(hit.as_ref().clone());
        }
        let prompt = format!("{}{}", self.config.query_instruction, text);
        let mut vectors = self
            .embed_texts(&[prompt], &self.config.query_input_type, self.retry)
            .await?;
        let vector = vectors
            .pop()
            .ok_or_else(|| OceError::infra("Embedding returned no vector"))?;
        // 失败不入缓存（上面已用 ? 返回）。
        self.query_cache
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .put(key, Arc::new(vector.clone()));
        Ok(vector)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::extract::State;
    use axum::http::{HeaderMap, StatusCode};
    use axum::response::IntoResponse;
    use axum::routing::post;
    use axum::{Json, Router};

    use super::*;
    use crate::test_util::spawn;

    #[derive(Default)]
    struct Mock {
        requests: Mutex<Vec<Value>>,
        auth: Mutex<Vec<String>>,
        calls: AtomicUsize,
        fail_first: usize,
        /// 失败时返回 429（默认 503）。
        rate_limited: bool,
        wrong_dim: bool,
        drop_last: bool,
        in_flight: AtomicUsize,
        max_in_flight: AtomicUsize,
    }

    /// 向量 = [输入字符数, 1, 0, 0]，便于验证加权平均。
    async fn handler(
        State(mock): State<Arc<Mock>>,
        headers: HeaderMap,
        Json(body): Json<Value>,
    ) -> axum::response::Response {
        let n = mock.calls.fetch_add(1, Ordering::SeqCst);
        if n < mock.fail_first {
            let status = if mock.rate_limited {
                StatusCode::TOO_MANY_REQUESTS
            } else {
                StatusCode::SERVICE_UNAVAILABLE
            };
            return (status, [("retry-after", "0")], "busy").into_response();
        }
        let cur = mock.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        mock.max_in_flight.fetch_max(cur, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(30)).await;
        mock.in_flight.fetch_sub(1, Ordering::SeqCst);
        mock.auth.lock().unwrap().push(
            headers
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_owned(),
        );
        mock.requests.lock().unwrap().push(body.clone());
        let inputs = body["input"].as_array().unwrap();
        let dims = if mock.wrong_dim { 3 } else { 4 };
        let mut data: Vec<Value> = inputs
            .iter()
            .enumerate()
            .map(|(i, t)| {
                let len = t.as_str().unwrap().chars().count() as f64;
                let mut v = vec![0.0; dims];
                v[0] = len;
                v[1] = 1.0;
                json!({"index": i, "embedding": v})
            })
            .collect();
        data.reverse(); // 乱序返回，验证按 index 排序
        if mock.drop_last {
            data.pop();
        }
        Json(json!({"data": data, "usage": {"total_tokens": 7}})).into_response()
    }

    async fn start(mock: Mock) -> (Arc<Mock>, String) {
        let mock = Arc::new(mock);
        let app = Router::new()
            .route("/v1/embeddings", post(handler))
            .with_state(mock.clone());
        let addr = spawn(app).await;
        (mock, format!("http://{addr}/v1/embeddings"))
    }

    fn config(endpoint: String) -> EmbedderConfig {
        EmbedderConfig {
            endpoint,
            api_key: "sk-test".into(),
            model: "m".into(),
            dimensions: 4,
            max_batch_size: 2,
            max_batch_chars: 100,
            max_input_chars: 20,
            input_overlap_chars: 4,
            max_concurrency: 2,
            timeout_seconds: 5.0,
            proxy: None,
            query_instruction: String::new(),
            query_input_type: String::new(),
            document_input_type: String::new(),
            credential_id: 0,
        }
    }

    fn fast_retry() -> RetryPolicy {
        RetryPolicy {
            max_retries: 2,
            base_delay: Duration::from_millis(5),
            max_delay: Duration::from_millis(50),
            rate_limit_retries: 0,
            rate_limit_base_delay: Duration::from_millis(5),
        }
    }

    #[tokio::test]
    async fn batches_by_size_and_preserves_order_with_concurrency() {
        let (mock, url) = start(Mock::default()).await;
        let embedder = OpenAIEmbedder::new(config(url), None).unwrap();
        let texts: Vec<String> = (1..=5).map(|n| "a".repeat(n)).collect();
        let vectors = embedder.embed_documents(&texts).await.unwrap();
        assert_eq!(vectors.len(), 5);
        for (n, v) in (1..=5).zip(&vectors) {
            assert_eq!(v[0] as usize, n);
        }
        // 5 条、每批 2 条 => 3 批
        assert_eq!(mock.calls.load(Ordering::SeqCst), 3);
        assert!(mock.max_in_flight.load(Ordering::SeqCst) <= 2);
        let req = mock.requests.lock().unwrap()[0].clone();
        assert_eq!(req["encoding_format"], "float");
        assert_eq!(req["dimensions"], 4);
        assert_eq!(mock.auth.lock().unwrap()[0], "Bearer sk-test");
    }

    #[tokio::test]
    async fn batches_by_char_budget() {
        let (mock, url) = start(Mock::default()).await;
        let mut cfg = config(url);
        cfg.max_batch_size = 10;
        cfg.max_batch_chars = 20;
        let embedder = OpenAIEmbedder::new(cfg, None).unwrap();
        let texts = vec!["x".repeat(12), "y".repeat(12), "z".repeat(5)];
        embedder.embed_documents(&texts).await.unwrap();
        // 12 | 12+5 ... 第二批 12+5=17 <= 20
        assert_eq!(mock.calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn splits_long_input_and_pools_with_weights() {
        let (mock, url) = start(Mock::default()).await;
        let mut cfg = config(url);
        cfg.max_batch_size = 10;
        let embedder = OpenAIEmbedder::new(cfg, None).unwrap();
        // 50 个字符、无空白：硬切 20 字符，重叠 4
        let text = "a".repeat(50);
        let segments = embedder.split_input(&text);
        assert_eq!(
            segments
                .iter()
                .map(|s| s.chars().count())
                .collect::<Vec<_>>(),
            vec![20, 20, 18]
        );
        let out = embedder.embed_documents(&[text]).await.unwrap();
        assert_eq!(out.len(), 1);
        let norm: f32 = out[0].iter().map(|v| v * v).sum::<f32>().sqrt();
        assert!((norm - 1.0).abs() < 1e-5);
        assert_eq!(
            mock.requests.lock().unwrap()[0]["input"]
                .as_array()
                .unwrap()
                .len(),
            3
        );
    }

    #[tokio::test]
    async fn split_prefers_whitespace_boundary() {
        let (_mock, url) = start(Mock::default()).await;
        let embedder = OpenAIEmbedder::new(config(url), None).unwrap();
        let text = format!("{} {}", "a".repeat(15), "b".repeat(20));
        let segments = embedder.split_input(&text);
        assert_eq!(segments[0], format!("{} ", "a".repeat(15)));
        assert!(segments.len() >= 2);
    }

    #[test]
    fn default_query_instruction_only_for_instruction_aware_models() {
        assert!(default_query_instruction("Qwen/Qwen3-Embedding-0.6B").starts_with("Instruct:"));
        assert!(default_query_instruction("text-embedding-3-small").is_empty());
    }

    #[tokio::test]
    async fn repeated_query_hits_cache_and_reload_drops_it() {
        let (mock, url) = start(Mock::default()).await;
        let embedder = OpenAIEmbedder::new(config(url.clone()), None).unwrap();
        let first = embedder.embed_query("hello").await.unwrap();
        // 首尾空白规范化后命中同一缓存项。
        let second = embedder.embed_query("  hello ").await.unwrap();
        assert_eq!(first, second);
        assert_eq!(mock.requests.lock().unwrap().len(), 1);
        embedder.embed_query("other").await.unwrap();
        assert_eq!(mock.requests.lock().unwrap().len(), 2);
        // 新实例（凭据 reload 的效果）不共享缓存。
        let fresh = OpenAIEmbedder::new(config(url), None).unwrap();
        fresh.embed_query("hello").await.unwrap();
        assert_eq!(mock.requests.lock().unwrap().len(), 3);
    }

    #[test]
    fn query_cache_evicts_least_recently_used() {
        let mut cache = QueryCache::new(2);
        cache.put("a".into(), Arc::new(vec![1.0]));
        cache.put("b".into(), Arc::new(vec![2.0]));
        assert!(cache.get("a").is_some());
        cache.put("c".into(), Arc::new(vec![3.0]));
        assert!(cache.get("b").is_none());
        assert!(cache.get("a").is_some() && cache.get("c").is_some());
    }

    #[tokio::test]
    async fn query_instruction_is_prefixed() {
        let (mock, url) = start(Mock::default()).await;
        let mut cfg = config(url);
        cfg.query_instruction = "Q: ".into();
        let embedder = OpenAIEmbedder::new(cfg, None).unwrap();
        embedder.embed_query("hi").await.unwrap();
        assert_eq!(mock.requests.lock().unwrap()[0]["input"][0], "Q: hi");
    }

    #[tokio::test]
    async fn retries_5xx_then_succeeds() {
        let (mock, url) = start(Mock {
            fail_first: 2,
            ..Mock::default()
        })
        .await;
        let embedder = OpenAIEmbedder::new(config(url), None)
            .unwrap()
            .with_retry_policy(fast_retry());
        embedder.embed_documents(&["abc".to_owned()]).await.unwrap();
        assert_eq!(mock.calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn gives_up_after_two_retries() {
        let (mock, url) = start(Mock {
            fail_first: 99,
            ..Mock::default()
        })
        .await;
        let embedder = OpenAIEmbedder::new(config(url), None)
            .unwrap()
            .with_retry_policy(fast_retry());
        assert!(embedder.embed_documents(&["abc".to_owned()]).await.is_err());
        assert_eq!(mock.calls.load(Ordering::SeqCst), 3);
    }

    #[test]
    fn default_input_types_only_for_nvidia_embed_models() {
        assert_eq!(
            default_input_types("nvidia/nemotron-3.5-embed-1b"),
            Some(("query", "passage"))
        );
        assert_eq!(
            default_input_types("NVIDIA/nv-embedqa-mistral-7b-v2"),
            Some(("query", "passage"))
        );
        assert_eq!(default_input_types("Qwen/Qwen3-Embedding-0.6B"), None);
        assert_eq!(
            default_input_types("nvidia/llama-3.1-nemotron-70b-instruct"),
            None
        );
    }

    #[tokio::test]
    async fn input_type_sent_per_path_for_asymmetric_models() {
        let (mock, url) = start(Mock::default()).await;
        let mut cfg = config(url);
        cfg.model = "nvidia/nemotron-3.5-embed-1b".into();
        let embedder = OpenAIEmbedder::new(cfg, None).unwrap();
        embedder.embed_documents(&["abc".to_owned()]).await.unwrap();
        embedder.embed_query("abc").await.unwrap();
        let requests = mock.requests.lock().unwrap();
        assert_eq!(requests[0]["input_type"], "passage");
        assert_eq!(requests[1]["input_type"], "query");
    }

    #[tokio::test]
    async fn input_type_absent_by_default_and_overridable() {
        let (mock, url) = start(Mock::default()).await;
        let embedder = OpenAIEmbedder::new(config(url.clone()), None).unwrap();
        embedder.embed_documents(&["abc".to_owned()]).await.unwrap();
        assert!(mock.requests.lock().unwrap()[0].get("input_type").is_none());

        // 显式配置优先于按模型名推断。
        let (mock, url) = start(Mock::default()).await;
        let mut cfg = config(url);
        cfg.query_input_type = "search_query".into();
        cfg.document_input_type = "search_document".into();
        let embedder = OpenAIEmbedder::new(cfg, None).unwrap();
        embedder.embed_documents(&["abc".to_owned()]).await.unwrap();
        embedder.embed_query("abc").await.unwrap();
        let requests = mock.requests.lock().unwrap();
        assert_eq!(requests[0]["input_type"], "search_document");
        assert_eq!(requests[1]["input_type"], "search_query");
    }

    #[tokio::test]
    async fn documents_wait_out_rate_limit_but_queries_fail_fast() {
        let patient = RetryPolicy {
            rate_limit_retries: 6,
            ..fast_retry()
        };
        // 建索引：连续 5 次 429 后恢复，限流预算内完成。
        let (mock, url) = start(Mock {
            fail_first: 5,
            rate_limited: true,
            ..Mock::default()
        })
        .await;
        let embedder = OpenAIEmbedder::new(config(url), None)
            .unwrap()
            .with_retry_policy(fast_retry())
            .with_document_retry_policy(patient);
        embedder.embed_documents(&["abc".to_owned()]).await.unwrap();
        assert_eq!(mock.calls.load(Ordering::SeqCst), 6);

        // 检索：同样的限流只按通用预算重试 2 次就失败。
        let (mock, url) = start(Mock {
            fail_first: 5,
            rate_limited: true,
            ..Mock::default()
        })
        .await;
        let embedder = OpenAIEmbedder::new(config(url), None)
            .unwrap()
            .with_retry_policy(fast_retry())
            .with_document_retry_policy(patient);
        assert!(embedder.embed_query("abc").await.is_err());
        assert_eq!(mock.calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn rejects_dimension_and_count_mismatch() {
        let (_m, url) = start(Mock {
            wrong_dim: true,
            ..Mock::default()
        })
        .await;
        let embedder = OpenAIEmbedder::new(config(url), None).unwrap();
        let err = embedder
            .embed_documents(&["abc".to_owned()])
            .await
            .unwrap_err();
        assert!(err.to_string().contains("dimension"));

        let (_m, url) = start(Mock {
            drop_last: true,
            ..Mock::default()
        })
        .await;
        let embedder = OpenAIEmbedder::new(config(url), None).unwrap();
        let err = embedder
            .embed_documents(&["abc".to_owned(), "d".to_owned()])
            .await
            .unwrap_err();
        assert!(err.to_string().contains("count mismatch"));
    }

    #[tokio::test]
    async fn records_usage_in_ledger() {
        let (_m, url) = start(Mock::default()).await;
        let embedder = OpenAIEmbedder::new(config(url), None).unwrap();
        let (res, total) =
            oce_core::usage::collect_usage(embedder.embed_documents(&["abc".to_owned()])).await;
        res.unwrap();
        assert_eq!(total, 7);
    }

    #[test]
    fn invalid_config_rejected() {
        let mut cfg = config("http://x".into());
        cfg.input_overlap_chars = 20;
        assert!(OpenAIEmbedder::new(cfg, None).is_err());
    }
}
