//! OpenAI 兼容 embedding 客户端（对应 Python `embed/openai_embedder.py`）。
//!
//! 与 Python 版的差异：不经 openai SDK，直接 POST 完整 endpoint URL；字符预算按 Unicode 字符计数。

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures::{StreamExt, TryStreamExt, stream};
use oce_core::metrics::MetricsSink;
use oce_core::ports::Embedder;
use oce_core::{OceError, OceResult};
use reqwest::Client;
use serde::de::{self, Deserializer, SeqAccess, Visitor};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::{Semaphore, watch};

use crate::embed_throttle::{BatchGate, EmbedThrottle, ThrottleConfig};
use crate::http::{
    AttemptGate, QUERY_ERROR_BODY_TIMEOUT, RetryPolicy, WarmTarget, client_for_proxy,
    note_query_activity, send_with_retry_gated,
};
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
    /// 文档嵌入的 TPM 稳态速率（tokens/分钟）；0 = 关闭 token 速率准入（行为与引入前完全一致）。
    pub tpm_limit: u64,
    /// token 桶突发容量；0 = 默认（10 秒的稳态额度）。仅 `tpm_limit > 0` 时有意义。
    pub tpm_burst_tokens: u64,
    /// 乐观启动：首次 429 前不限速（利用服务端空桶的初始突发），首次 429 后切到稳态速率。
    pub tpm_optimistic_start: bool,
}

/// 查询 single-flight 表的容量上限；满了就绕过合并直接请求（只失去合并，不影响正确性）。
pub(crate) const MAX_QUERY_FLIGHTS: usize = 256;

/// 一次进行中的查询请求的状态，等待者通过 watch 订阅。
#[derive(Clone)]
pub(crate) enum FlightState {
    Pending,
    Done(Result<Arc<Vec<f32>>, String>),
    /// leader 被取消（future 被丢弃）：等待者重新竞争，由其中一个接手重试。
    Abandoned,
}

pub(crate) struct Flight {
    pub(crate) tx: watch::Sender<FlightState>,
}

/// leader 的 RAII：无论正常结束还是被取消，都会摘掉表项并唤醒等待者。
pub(crate) struct LeaderGuard<'a> {
    pub(crate) flights: &'a Mutex<HashMap<String, Arc<Flight>>>,
    pub(crate) key: String,
    pub(crate) flight: Arc<Flight>,
    pub(crate) finished: bool,
}

impl LeaderGuard<'_> {
    pub(crate) fn finish(mut self, outcome: Result<Arc<Vec<f32>>, String>) {
        self.publish(FlightState::Done(outcome));
    }

    fn publish(&mut self, state: FlightState) {
        self.finished = true;
        // 先摘表项再通知：之后到达的请求不会挂到已结束的 flight 上（成功结果此时已在 LRU 中）。
        self.flights
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&self.key);
        self.flight.tx.send_replace(state);
    }
}

impl Drop for LeaderGuard<'_> {
    fn drop(&mut self) {
        if !self.finished {
            self.publish(FlightState::Abandoned);
        }
    }
}

pub(crate) enum FlightRole<'a> {
    Lead(LeaderGuard<'a>),
    Wait(watch::Receiver<FlightState>),
    /// 表已满：不合并，直接请求。
    Direct,
}

/// 查询向量缓存默认容量（1024 维约 4MB）。
pub(crate) const QUERY_CACHE_CAPACITY: usize = 1024;

/// 极简 LRU：用单调递增的「使用序号」代替链表，淘汰时线性找最旧项。
/// 容量只有上千，淘汰只发生在缓存已满的 miss 路径（此时已经付出了一次网络调用），线性扫描可忽略。
pub(crate) struct QueryCache {
    capacity: usize,
    tick: u64,
    entries: HashMap<String, (u64, Arc<Vec<f32>>)>,
}

impl QueryCache {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            capacity,
            tick: 0,
            entries: HashMap::new(),
        }
    }

    pub(crate) fn get(&mut self, key: &str) -> Option<Arc<Vec<f32>>> {
        self.tick += 1;
        let tick = self.tick;
        self.entries.get_mut(key).map(|(used, vector)| {
            *used = tick;
            vector.clone()
        })
    }

    pub(crate) fn put(&mut self, key: String, vector: Arc<Vec<f32>>) {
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

/// 加入或发起同一 key 的 in-flight 请求（渠道池嵌入器共用）。
pub(crate) fn join_flight<'a>(
    flights_map: &'a Mutex<HashMap<String, Arc<Flight>>>,
    key: &str,
) -> FlightRole<'a> {
    let mut flights = flights_map.lock().unwrap_or_else(|p| p.into_inner());
    if let Some(flight) = flights.get(key) {
        return FlightRole::Wait(flight.tx.subscribe());
    }
    if flights.len() >= MAX_QUERY_FLIGHTS {
        return FlightRole::Direct;
    }
    let (tx, _) = watch::channel(FlightState::Pending);
    let flight = Arc::new(Flight { tx });
    flights.insert(key.to_owned(), flight.clone());
    FlightRole::Lead(LeaderGuard {
        flights: flights_map,
        key: key.to_owned(),
        flight,
        finished: false,
    })
}

/// 文档嵌入的配置指纹（`Embedder::document_fingerprint`）：只含决定结果的参数——模型、维度、文档侧
/// `input_type`、切段窗口与重叠（超长输入按 [`split_text`] 切段、[`pool_weighted`] 加权合并）。
/// 端点、密钥、渠道、批大小、并发、超时只决定「怎么调用」，不参与；模型与查询缓存键一样以模型名为准
/// （分组模式取分组 model，渠道各自的模型名不参与）。切段或合并算法改变时必须改版本号 `v1`，
/// 让旧向量不再被当成新配置的结果复用。
pub(crate) fn document_fingerprint(
    model: &str,
    dimensions: usize,
    document_input_type: &str,
    max_input_chars: usize,
    input_overlap_chars: usize,
) -> String {
    format!(
        "oce-embed-doc/v1\nmodel={model}\ndimensions={dimensions}\ninput_type={document_input_type}\nwindow={max_input_chars}\noverlap={input_overlap_chars}"
    )
}

/// 超长输入按窗口分段（单条凭据嵌入器与渠道池共用，保证同一分组参数下切段结果完全一致）。
pub(crate) fn split_text(text: &str, max: usize, overlap: usize) -> Vec<Cow<'_, str>> {
    // 短输入（绝大多数）只数到 max+1 个字符，不构造 Vec<char>（4 字节/字符）。
    if text.chars().take(max + 1).count() <= max {
        return vec![Cow::Borrowed(text)];
    }
    let chars: Vec<char> = text.chars().collect();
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
        segments.push(Cow::Owned(chars[start..end].iter().collect()));
        if end >= chars.len() {
            break;
        }
        start = (start + 1).max(end.saturating_sub(overlap));
    }
    segments
}

/// 多段向量按段长加权平均后 L2 归一化（单条凭据嵌入器与渠道池共用）。
pub(crate) fn pool_weighted(
    vectors: &[Vec<f32>],
    weights: &[usize],
    dimensions: usize,
) -> OceResult<Vec<f32>> {
    if vectors.len() != weights.len() || vectors.len() < 2 {
        return Err(OceError::infra("Embedding segment count mismatch"));
    }
    let weights: Vec<f64> = weights.iter().map(|w| *w as f64).collect();
    let total: f64 = weights.iter().sum();
    let mut pooled = vec![0f64; dimensions];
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

/// 解析并校验一次嵌入响应：按 `index` 排序、条数与维度必须吻合；返回 (向量, `usage.total_tokens`)。
/// 单条凭据嵌入器与渠道池共用；错误文案保持不变。
pub(crate) fn parse_embedding_response(
    raw: &[u8],
    expected_count: usize,
    dimensions: usize,
) -> OceResult<(Vec<Vec<f32>>, u64)> {
    let payload: EmbeddingResponse = serde_json::from_slice(raw).map_err(|e| {
        if e.is_data() {
            OceError::infra(format!("Embedding response is malformed: {e}"))
        } else {
            OceError::infra(format!("Embedding response is not valid JSON: {e}"))
        }
    })?;
    let mut items: Vec<(i64, Vec<f32>)> = payload
        .data
        .ok_or_else(|| OceError::infra("Embedding response missing `data`"))?
        .into_iter()
        .enumerate()
        .map(|(position, item)| {
            let index = item
                .index
                .as_ref()
                .and_then(Value::as_i64)
                .unwrap_or(position as i64);
            let embedding = item
                .embedding
                .ok_or_else(|| OceError::infra("Embedding response item missing `embedding`"))?
                .0;
            Ok((index, embedding))
        })
        .collect::<OceResult<_>>()?;
    items.sort_by_key(|(index, _)| *index);
    let vectors: Vec<Vec<f32>> = items.into_iter().map(|(_, v)| v).collect();
    if vectors.len() != expected_count {
        return Err(OceError::infra(format!(
            "Embedding response count mismatch: expected {}, got {}",
            expected_count,
            vectors.len()
        )));
    }
    if vectors.iter().any(|v| v.len() != dimensions) {
        return Err(OceError::infra("Embedding response dimension mismatch"));
    }
    let tokens = payload
        .usage
        .as_ref()
        .and_then(|u| u.get("total_tokens"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    Ok((vectors, tokens))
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
    /// 文档嵌入路径在途 HTTP 请求的统一上限（许可数 = `max_concurrency`）。
    /// 之前每次 `embed_segments` 自己 `buffered(C)`，上游（indexing）又叠一层，多个管线/上传同时进行时
    /// 实际在途请求是 C 的数倍，容易触发服务端 429。信号量随实例，凭据 reload 重建实例即重置。
    /// 查询路径（`embed_query`）不占用它：检索永远不用排在几百个建索引请求后面。
    document_permits: Arc<Semaphore>,
    /// 文档嵌入的 token 速率准入（`tpm_limit > 0` 才有）；查询只记账不等待。
    throttle: Option<EmbedThrottle>,
    /// 查询 single-flight：同一完整缓存 key 的并发冷查询共享一次模型调用。随实例，reload 即重置。
    flights: Mutex<HashMap<String, Arc<Flight>>>,
}

/// 请求体：借用输入文本，避免先把整批文本包成 `serde_json::Value` 再序列化。
#[derive(Serialize)]
pub(crate) struct EmbeddingRequest<'a> {
    pub(crate) model: &'a str,
    pub(crate) input: &'a [Cow<'a, str>],
    pub(crate) dimensions: usize,
    pub(crate) encoding_format: &'static str,
    #[serde(skip_serializing_if = "str::is_empty")]
    pub(crate) input_type: &'a str,
}

/// 响应：只抽取需要的字段，不构造完整 `Value` DOM。
#[derive(Deserialize)]
struct EmbeddingResponse {
    data: Option<Vec<EmbeddingItem>>,
    /// 用量只是旁路统计：保持任意 JSON（有的兼容端点会返回 `[]`、`false`、空串），
    /// 只有对象里的整数 `total_tokens` 才计数，否则记 0——格式异常不能让有效向量被拒。
    usage: Option<Value>,
}

#[derive(Deserialize)]
struct EmbeddingItem {
    /// 保留为标量 `Value`：沿用旧语义（`as_i64` 取不到就按位置回退）。
    index: Option<Value>,
    embedding: Option<F32Vec>,
}

/// 逐元素 `f64 -> f32`：与旧实现 `Value::as_f64() as f32` 的位模式完全一致
/// （整数先转 f64 再转 f32，不走 serde 内置 f32 的直接转换，避免大整数双重舍入差异）。
struct F32Vec(Vec<f32>);

impl<'de> Deserialize<'de> for F32Vec {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = F32Vec;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("an array of numbers")
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<F32Vec, A::Error> {
                let mut out = Vec::with_capacity(seq.size_hint().unwrap_or(0).min(1 << 16));
                while let Some(value) = seq.next_element::<Option<f64>>()? {
                    let value = value.ok_or_else(|| {
                        de::Error::custom("Embedding response contains non-numeric values")
                    })?;
                    out.push(value as f32);
                }
                Ok(F32Vec(out))
            }
        }
        deserializer.deserialize_seq(V)
    }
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
        let document_permits = Arc::new(Semaphore::new(config.max_concurrency));
        let throttle = EmbedThrottle::new(ThrottleConfig {
            tokens_per_minute: config.tpm_limit,
            burst_tokens: config.tpm_burst_tokens,
            optimistic_start: config.tpm_optimistic_start,
        });
        Ok(Self {
            client,
            config,
            usage,
            retry: RetryPolicy::default(),
            document_retry: RetryPolicy::default().patient_on_rate_limit(),
            query_cache: Mutex::new(QueryCache::new(QUERY_CACHE_CAPACITY)),
            document_permits,
            throttle,
            flights: Mutex::new(HashMap::new()),
        })
    }

    /// 连接预热目标（`OCE_MODEL_WARMUP`）：查询与建索引共用的端点与 client。
    pub(crate) fn warm_target(&self) -> Option<WarmTarget> {
        let proxied = self
            .config
            .proxy
            .as_deref()
            .is_some_and(|p| !p.trim().is_empty());
        WarmTarget::new(
            self.client.clone(),
            &self.config.endpoint,
            self.config.credential_id,
            proxied,
        )
    }

    /// 测试用：token 速率 controller 的统计（未启用返回 `None`）。
    #[cfg(test)]
    pub(crate) fn throttle_stats(&self) -> Option<crate::embed_throttle::ThrottleStats> {
        self.throttle.as_ref().map(EmbedThrottle::stats)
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
        use_document_permits: bool,
    ) -> OceResult<Vec<Vec<f32>>> {
        if texts.is_empty() {
            return Ok(Vec::new());
        }
        // 只保留一份文本：扁平的 segments 交给批处理，每个输入只记段数；
        // 仅多段输入才额外记各段字符数（池化权重），单段输入（绝大多数）直接移动向量。
        // 短输入借用原文（`Cow::Borrowed`），只有超长输入分段时才产生拥有所有权的段。
        let mut segments: Vec<Cow<'_, str>> = Vec::with_capacity(texts.len());
        let mut counts: Vec<usize> = Vec::with_capacity(texts.len());
        let mut weights: Vec<usize> = Vec::new();
        for text in texts {
            let parts = self.split_input(text);
            counts.push(parts.len());
            if parts.len() > 1 {
                weights.extend(parts.iter().map(|s| s.chars().count().max(1)));
            }
            segments.extend(parts);
        }
        let total = segments.len();
        let vectors = self
            .embed_segments(segments, input_type, retry, use_document_permits)
            .await?;
        if vectors.len() != total {
            return Err(OceError::infra("Embedding segment count mismatch"));
        }

        let mut output = Vec::with_capacity(counts.len());
        let mut vectors = vectors.into_iter();
        let mut weights = weights.as_slice();
        for count in counts {
            if count == 1 {
                output.push(
                    vectors
                        .next()
                        .ok_or_else(|| OceError::infra("Embedding segment count mismatch"))?,
                );
                continue;
            }
            let group: Vec<Vec<f32>> = vectors.by_ref().take(count).collect();
            let (head, rest) = weights.split_at(count.min(weights.len()));
            weights = rest;
            output.push(self.pool_vectors(&group, head)?);
        }
        Ok(output)
    }

    async fn embed_segments<'t>(
        &self,
        texts: Vec<Cow<'t, str>>,
        input_type: &str,
        retry: RetryPolicy,
        use_document_permits: bool,
    ) -> OceResult<Vec<Vec<f32>>> {
        let batches = self.make_batches(texts);
        // buffered 保持输入顺序，同时限制并发度。
        // 先物化成 future 列表再 buffered：futures 本身惰性，不会提前发请求；
        // 避免 `map` 闭包对借用的 `Cow` 批做高阶生命周期推断（会让 async_trait 的 Send 检查失败）。
        let pending: Vec<_> = batches
            .into_iter()
            .map(|batch| self.embed_batch(batch, input_type, retry, use_document_permits))
            .collect();
        let results: Vec<Vec<Vec<f32>>> = stream::iter(pending)
            .buffered(self.config.max_concurrency)
            .try_collect()
            .await?;
        Ok(results.into_iter().flatten().collect())
    }

    fn make_batches<'t>(&self, texts: Vec<Cow<'t, str>>) -> Vec<Vec<Cow<'t, str>>> {
        let mut batches = Vec::new();
        let mut batch: Vec<Cow<'t, str>> = Vec::new();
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

    /// 文档嵌入的配置指纹（见 [`document_fingerprint`]）。
    pub fn document_config_fingerprint(&self) -> String {
        document_fingerprint(
            &self.config.model,
            self.config.dimensions,
            &self.config.document_input_type,
            self.config.max_input_chars,
            self.config.input_overlap_chars,
        )
    }

    /// 超长输入按窗口分段，尽量在换行/空格处断开（只在窗口后半段找断点），相邻段重叠。
    fn split_input<'t>(&self, text: &'t str) -> Vec<Cow<'t, str>> {
        split_text(
            text,
            self.config.max_input_chars,
            self.config.input_overlap_chars,
        )
    }

    /// 多段向量按段长（字符数）加权平均后 L2 归一化。`weights` 与 `vectors` 一一对应。
    fn pool_vectors(&self, vectors: &[Vec<f32>], weights: &[usize]) -> OceResult<Vec<f32>> {
        pool_weighted(vectors, weights, self.config.dimensions)
    }

    async fn embed_batch<'t>(
        &self,
        texts: Vec<Cow<'t, str>>,
        input_type: &str,
        retry: RetryPolicy,
        use_document_permits: bool,
    ) -> OceResult<Vec<Vec<f32>>> {
        let body = EmbeddingRequest {
            model: &self.config.model,
            input: &texts,
            dimensions: self.config.dimensions,
            encoding_format: "float",
            input_type,
        };
        let timeout = Duration::from_secs_f64(self.config.timeout_seconds.max(0.001));
        // 许可持有到响应读完（含 429/5xx 退避等待）：被限流的请求继续占着名额，
        // 其它批不会在服务端喊慢点的时候继续加压。
        let permit = if use_document_permits {
            Some(
                self.document_permits
                    .acquire()
                    .await
                    .map_err(|_| OceError::infra("Embedding concurrency limiter closed"))?,
            )
        } else {
            None
        };
        // 有 controller 时每次真实 HTTP 尝试（含重试）之前都要先准入；查询路径只记账不等待。
        let raw_estimate = if self.throttle.is_some() {
            EmbedThrottle::raw_estimate(&texts)
        } else {
            0
        };
        let gate = self.throttle.as_ref().map(|throttle| BatchGate {
            throttle,
            raw_estimate,
            wait: use_document_permits,
        });
        // 查询路径（不占建索引许可）的最终错误体最多读 100 毫秒与 8 KiB：错误分类只看状态码，
        // 慢速错误体不拖住检索；建索引路径保持读完整个错误体。
        let error_body_within = (!use_document_permits).then_some(QUERY_ERROR_BODY_TIMEOUT);
        let (raw, ticket) = send_with_retry_gated(
            "embedding request",
            retry,
            gate.as_ref().map(|g| g as &dyn AttemptGate),
            error_body_within,
            || {
                if !use_document_permits {
                    // 查询路径每次真实 HTTP 尝试（缓存命中与 single-flight 跟随者走不到这里）：
                    // 连接预热据此判断查询连接是否空闲，口径与渠道池一致。
                    note_query_activity();
                }
                self.client
                    .post(&self.config.endpoint)
                    .bearer_auth(&self.config.api_key)
                    .timeout(timeout)
                    .json(&body)
            },
        )
        .await?;
        drop(permit);
        let (vectors, tokens) =
            parse_embedding_response(&raw, texts.len(), self.config.dimensions)?;
        drop(raw);
        // embed 无 prompt/completion 之分：总量记入 prompt。
        self.usage.report("embed", &self.config.model, tokens, 0);
        if let Some(throttle) = &self.throttle {
            throttle.settle(ticket, raw_estimate, tokens);
        }
        Ok(vectors)
    }
}

#[async_trait]
impl Embedder for OpenAIEmbedder {
    async fn embed_documents(&self, texts: &[String]) -> OceResult<Vec<Vec<f32>>> {
        self.embed_texts(
            texts,
            &self.config.document_input_type,
            self.document_retry,
            true,
        )
        .await
    }

    async fn document_fingerprint(&self) -> OceResult<Option<String>> {
        Ok(Some(self.document_config_fingerprint()))
    }

    async fn embed_documents_fingerprinted(
        &self,
        texts: &[String],
    ) -> OceResult<(Vec<Vec<f32>>, Option<String>)> {
        let vectors = self.embed_documents(texts).await?;
        Ok((vectors, Some(self.document_config_fingerprint())))
    }

    async fn embed_query(&self, text: &str) -> OceResult<Vec<f32>> {
        // 规范化只去首尾空白：中间空白可能影响嵌入结果，不做合并。
        let text = text.trim();
        let key = format!(
            "{}\0{}\0{}",
            self.config.model, self.config.dimensions, text
        );
        loop {
            if let Some(hit) = self
                .query_cache
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .get(&key)
            {
                return Ok(hit.as_ref().clone());
            }
            match self.join_flight(&key) {
                FlightRole::Direct => {
                    return Ok(self.fetch_query(&key, text).await?.as_ref().clone());
                }
                FlightRole::Lead(guard) => {
                    let outcome = self.lead_query(guard, &key, text).await;
                    return outcome.map(|v| v.as_ref().clone());
                }
                FlightRole::Wait(mut rx) => {
                    // 等待者不发请求，因此也不记账：供应商用量只由 leader 的那一次调用记录一次
                    // （与缓存命中同语义：命中/合并的请求没有产生新的供应商用量）。
                    loop {
                        let state = rx.borrow_and_update().clone();
                        match state {
                            FlightState::Pending => {
                                if rx.changed().await.is_err() {
                                    break;
                                }
                            }
                            FlightState::Done(Ok(vector)) => return Ok(vector.as_ref().clone()),
                            // 失败只广播给当前等待者，不缓存；之后的新请求会重新发起。
                            FlightState::Done(Err(message)) => {
                                return Err(OceError::Infrastructure(message));
                            }
                            FlightState::Abandoned => break,
                        }
                    }
                }
            }
        }
    }
}

impl OpenAIEmbedder {
    /// 加入或发起同一 key 的 in-flight 请求。
    fn join_flight(&self, key: &str) -> FlightRole<'_> {
        join_flight(&self.flights, key)
    }

    /// leader 的执行体。取得 leader 身份后必须再查一次 LRU：多线程运行时里，请求可能在第一次未命中之后、
    /// 注册 flight 之前被抢占，期间原 leader 已写入 LRU 并摘掉了 flight；不复查会重复消耗 token，
    /// 还可能拿到与已缓存结果不同的向量。命中则把缓存结果发布给该 flight，不发请求。
    /// leader 在 await 处被取消时，guard 的 Drop 会通知等待者重新竞争。
    async fn lead_query(
        &self,
        guard: LeaderGuard<'_>,
        key: &str,
        text: &str,
    ) -> OceResult<Arc<Vec<f32>>> {
        let cached = self
            .query_cache
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(key);
        let outcome = match cached {
            Some(hit) => Ok(hit),
            None => self.fetch_query(key, text).await,
        };
        guard.finish(match &outcome {
            Ok(vector) => Ok(vector.clone()),
            Err(OceError::Infrastructure(message)) => Err(message.clone()),
            Err(other) => Err(other.to_string()),
        });
        outcome
    }

    /// 真正的一次查询嵌入；成功写入 LRU（先于 flight 结束，之后到达的请求直接命中缓存），失败不缓存。
    async fn fetch_query(&self, key: &str, text: &str) -> OceResult<Arc<Vec<f32>>> {
        let prompt = format!("{}{}", self.config.query_instruction, text);
        let mut vectors = self
            .embed_texts(&[prompt], &self.config.query_input_type, self.retry, false)
            .await?;
        let vector = Arc::new(
            vectors
                .pop()
                .ok_or_else(|| OceError::infra("Embedding returned no vector"))?,
        );
        self.query_cache
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .put(key.to_owned(), vector.clone());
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
    use serde_json::json;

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
            tpm_limit: 0,
            tpm_burst_tokens: 0,
            tpm_optimistic_start: false,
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

    /// 慢响应 mock 的在途请求峰值（含所有并发调用）。
    #[tokio::test]
    async fn in_flight_requests_capped_across_concurrent_calls() {
        let (mock, url) = start(Mock::default()).await;
        let mut cfg = config(url);
        cfg.max_batch_size = 1;
        cfg.max_concurrency = 3;
        let embedder = Arc::new(OpenAIEmbedder::new(cfg, None).unwrap());
        let mut tasks = Vec::new();
        for call in 0..4usize {
            let embedder = embedder.clone();
            tasks.push(tokio::spawn(async move {
                let texts: Vec<String> = (1..=6).map(|n| "a".repeat(n + call)).collect();
                let out = embedder.embed_documents(&texts).await.unwrap();
                // 顺序不变：向量首分量是该输入字符数。
                for (n, v) in (1..=6).zip(&out) {
                    assert_eq!(v[0] as usize, n + call);
                }
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }
        assert_eq!(mock.calls.load(Ordering::SeqCst), 24);
        // 4 个调用各自 buffered(3)，叠加后进程内在途请求仍不超过 3。
        assert!(mock.max_in_flight.load(Ordering::SeqCst) <= 3);
        assert!(mock.max_in_flight.load(Ordering::SeqCst) >= 2);
    }

    #[tokio::test]
    async fn query_not_starved_by_document_backlog() {
        let (mock, url) = start(Mock::default()).await;
        let mut cfg = config(url);
        cfg.max_batch_size = 1;
        cfg.max_concurrency = 1;
        let embedder = Arc::new(OpenAIEmbedder::new(cfg, None).unwrap());
        let docs = {
            let embedder = embedder.clone();
            tokio::spawn(async move {
                let texts: Vec<String> = (0..20).map(|_| "doc".to_owned()).collect();
                embedder.embed_documents(&texts).await.unwrap();
                std::time::Instant::now()
            })
        };
        // 让文档请求先排满队。
        tokio::time::sleep(Duration::from_millis(40)).await;
        embedder.embed_query("q").await.unwrap();
        let query_done = std::time::Instant::now();
        let docs_done = docs.await.unwrap();
        // 文档 20 批串行 >= 600ms；查询不排队，应远早于文档结束。
        assert!(query_done + Duration::from_millis(200) < docs_done);
        assert_eq!(mock.calls.load(Ordering::SeqCst), 21);
    }

    #[tokio::test]
    async fn rate_limited_requests_keep_permit_and_retry_budget() {
        let patient = RetryPolicy {
            rate_limit_retries: 6,
            ..fast_retry()
        };
        let (mock, url) = start(Mock {
            fail_first: 4,
            rate_limited: true,
            ..Mock::default()
        })
        .await;
        let mut cfg = config(url);
        cfg.max_batch_size = 1;
        cfg.max_concurrency = 2;
        let embedder = OpenAIEmbedder::new(cfg, None)
            .unwrap()
            .with_retry_policy(fast_retry())
            .with_document_retry_policy(patient);
        let texts: Vec<String> = (1..=4).map(|n| "a".repeat(n)).collect();
        let out = embedder.embed_documents(&texts).await.unwrap();
        assert_eq!(out.len(), 4);
        assert!(mock.max_in_flight.load(Ordering::SeqCst) <= 2);
    }

    /// `usage` 是旁路统计：任何非标准形状都只记 0 用量，向量照常返回（与旧实现一致）。
    #[tokio::test]
    async fn malformed_usage_does_not_reject_vectors() {
        for usage in [
            "[]",
            "false",
            "\"\"",
            "null",
            "{\"total_tokens\":\"7\"}",
            "{\"total_tokens\":-1}",
            "{}",
            "3",
        ] {
            let raw =
                format!(r#"{{"data":[{{"index":0,"embedding":[1,0,0,0]}}],"usage":{usage}}}"#);
            let app = Router::new().route(
                "/v1/embeddings",
                post(move || async move { ([("content-type", "application/json")], raw.clone()) }),
            );
            let addr = spawn(app).await;
            let embedder =
                OpenAIEmbedder::new(config(format!("http://{addr}/v1/embeddings")), None).unwrap();
            let (res, total) =
                oce_core::usage::collect_usage(embedder.embed_documents(&["a".to_owned()])).await;
            let vectors = res.unwrap_or_else(|e| panic!("usage={usage} 不应导致失败: {e}"));
            assert_eq!(vectors, vec![vec![1.0, 0.0, 0.0, 0.0]], "usage={usage}");
            assert_eq!(total, 0, "usage={usage}");
        }
        // 缺少 usage 字段同样接受。
        let app = Router::new().route(
            "/v1/embeddings",
            post(|| async {
                (
                    [("content-type", "application/json")],
                    r#"{"data":[{"embedding":[0,1,0,0]}]}"#,
                )
            }),
        );
        let addr = spawn(app).await;
        let embedder =
            OpenAIEmbedder::new(config(format!("http://{addr}/v1/embeddings")), None).unwrap();
        assert_eq!(
            embedder.embed_documents(&["a".to_owned()]).await.unwrap(),
            vec![vec![0.0, 1.0, 0.0, 0.0]]
        );
    }

    /// 固定响应：逐元素位模式必须与旧实现（`Value::as_f64() as f32`）一致，
    /// 缺 index 按位置回退、乱序按 index 排序。
    #[tokio::test]
    async fn response_parsing_matches_value_semantics_bitwise() {
        let raw = r#"{"data":[
            {"index":1,"embedding":[1, 16777217, 0.1, -3.4e38]},
            {"embedding":[1e-45, 123456789.123456789, 2.5e-10, 7]},
            {"index":2.0,"embedding":[0.30000000000000004, 1e39, 5e-324, -0.0]}
        ],"usage":{"total_tokens":11}}"#;
        let app = Router::new().route(
            "/v1/embeddings",
            post(move || async move { ([("content-type", "application/json")], raw.to_owned()) }),
        );
        let addr = spawn(app).await;
        let mut cfg = config(format!("http://{addr}/v1/embeddings"));
        cfg.max_batch_size = 10;
        let embedder = OpenAIEmbedder::new(cfg, None).unwrap();
        let (res, total) = oce_core::usage::collect_usage(embedder.embed_documents(&[
            "a".into(),
            "b".into(),
            "c".into(),
        ]))
        .await;
        assert_eq!(total, 11);
        let out = res.unwrap();

        // 旧实现参考：先解析为 Value，再 as_f64() as f32，按 (index|位置) 排序。
        let payload: Value = serde_json::from_str(raw).unwrap();
        let mut expected: Vec<(i64, Vec<f32>)> = payload["data"]
            .as_array()
            .unwrap()
            .iter()
            .enumerate()
            .map(|(pos, item)| {
                let index = item
                    .get("index")
                    .and_then(Value::as_i64)
                    .unwrap_or(pos as i64);
                let v = item["embedding"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|x| x.as_f64().unwrap() as f32)
                    .collect();
                (index, v)
            })
            .collect();
        expected.sort_by_key(|(i, _)| *i);
        assert_eq!(out.len(), 3);
        for (got, (_, want)) in out.iter().zip(&expected) {
            let got: Vec<u32> = got.iter().map(|x| x.to_bits()).collect();
            let want: Vec<u32> = want.iter().map(|x| x.to_bits()).collect();
            assert_eq!(got, want);
        }
    }

    #[tokio::test]
    async fn malformed_responses_are_infra_errors() {
        for raw in [
            r#"{"nodata":1}"#,
            r#"{"data":[{"index":0}]}"#,
            r#"{"data":[{"embedding":[1,"x",3,4]}]}"#,
            "not json",
        ] {
            let app = Router::new().route(
                "/v1/embeddings",
                post(
                    move || async move { ([("content-type", "application/json")], raw.to_owned()) },
                ),
            );
            let addr = spawn(app).await;
            let embedder =
                OpenAIEmbedder::new(config(format!("http://{addr}/v1/embeddings")), None).unwrap();
            assert!(
                embedder.embed_documents(&["a".into()]).await.is_err(),
                "{raw}"
            );
        }
    }

    #[test]
    fn request_body_matches_previous_json_shape() {
        let texts: Vec<Cow<str>> = vec![Cow::Borrowed("a"), Cow::Owned("b".to_owned())];
        let mk = |input_type: &str| {
            serde_json::to_value(EmbeddingRequest {
                model: "m",
                input: &texts,
                dimensions: 4,
                encoding_format: "float",
                input_type,
            })
            .unwrap()
        };
        let mut old =
            json!({"model":"m","input":["a","b"],"dimensions":4,"encoding_format":"float"});
        assert_eq!(mk(""), old);
        old["input_type"] = json!("query");
        assert_eq!(mk("query"), old);
    }

    #[tokio::test]
    async fn multi_segment_and_single_segment_mix_pools_in_order() {
        let (_mock, url) = start(Mock::default()).await;
        let mut cfg = config(url);
        cfg.max_batch_size = 10;
        let embedder = OpenAIEmbedder::new(cfg, None).unwrap();
        let long = "a".repeat(50);
        let out = embedder
            .embed_documents(&["xy".into(), long, "z".into()])
            .await
            .unwrap();
        assert_eq!(out.len(), 3);
        assert_eq!(out[0][0], 2.0);
        assert_eq!(out[2][0], 1.0);
        let norm: f32 = out[1].iter().map(|v| v * v).sum::<f32>().sqrt();
        assert!((norm - 1.0).abs() < 1e-5);
    }

    // ---- S8 查询 single-flight ----

    #[tokio::test]
    async fn concurrent_identical_cold_queries_share_one_http_call() {
        let (mock, url) = start(Mock::default()).await;
        let embedder = Arc::new(OpenAIEmbedder::new(config(url), None).unwrap());
        let mut tasks = Vec::new();
        for _ in 0..8 {
            let embedder = embedder.clone();
            tasks.push(tokio::spawn(async move {
                oce_core::usage::collect_usage(embedder.embed_query("same question")).await
            }));
        }
        let mut totals = Vec::new();
        let mut first: Option<Vec<f32>> = None;
        for task in tasks {
            let (res, total) = task.await.unwrap();
            let vector = res.unwrap();
            assert_eq!(first.get_or_insert_with(|| vector.clone()), &vector);
            totals.push(total);
        }
        assert_eq!(mock.calls.load(Ordering::SeqCst), 1);
        // 供应商用量只记 leader 的那一次（mock 每次返回 7），等待者的请求级账本为 0（同缓存命中语义）。
        assert_eq!(totals.iter().sum::<u64>(), 7);
        assert_eq!(totals.iter().filter(|t| **t == 7).count(), 1);
        // 之后命中 LRU，仍是 1 次调用。
        embedder.embed_query("same question").await.unwrap();
        assert_eq!(mock.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn different_queries_are_not_merged() {
        let (mock, url) = start(Mock::default()).await;
        let embedder = Arc::new(OpenAIEmbedder::new(config(url), None).unwrap());
        let (a, b) = tokio::join!(embedder.embed_query("a"), embedder.embed_query("bb"));
        assert_ne!(a.unwrap(), b.unwrap());
        assert_eq!(mock.calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn leader_error_is_broadcast_but_not_cached() {
        // 前 3 次调用（leader 的 1 次尝试 + 2 次重试）失败，第 4 次起成功。
        let (mock, url) = start(Mock {
            fail_first: 3,
            ..Mock::default()
        })
        .await;
        let embedder = Arc::new(
            OpenAIEmbedder::new(config(url), None)
                .unwrap()
                .with_retry_policy(fast_retry()),
        );
        let results = futures::future::join_all((0..5).map(|_| embedder.embed_query("q"))).await;
        assert!(results.iter().all(Result::is_err));
        assert_eq!(mock.calls.load(Ordering::SeqCst), 3);
        // 失败不缓存：之后的请求重新发起并成功。
        embedder.embed_query("q").await.unwrap();
        assert_eq!(mock.calls.load(Ordering::SeqCst), 4);
    }

    /// 竞态复现：请求在 LRU 未命中之后、`join_flight` 之前被抢占，期间别人已写入 LRU 并摘掉 flight。
    /// 该请求成为 leader 后必须复查 LRU：不发请求、返回已缓存的向量，并把它发布给等待者。
    #[tokio::test]
    async fn new_leader_rechecks_cache_instead_of_calling_model_again() {
        let (mock, url) = start(Mock::default()).await;
        let embedder = OpenAIEmbedder::new(config(url), None).unwrap();
        let key = format!("{}\0{}\0{}", "m", 4, "raced");
        let cached = Arc::new(vec![9.0, 9.0, 9.0, 9.0]);
        // 先注册 flight（模拟「已错过缓存检查的请求」成为 leader），再让别人写入 LRU。
        let FlightRole::Lead(guard) = embedder.join_flight(&key) else {
            panic!("应成为 leader");
        };
        let FlightRole::Wait(mut rx) = embedder.join_flight(&key) else {
            panic!("应成为等待者");
        };
        embedder
            .query_cache
            .lock()
            .unwrap()
            .put(key.clone(), cached.clone());
        let got = embedder.lead_query(guard, &key, "raced").await.unwrap();
        assert_eq!(got, cached);
        assert_eq!(mock.calls.load(Ordering::SeqCst), 0);
        let state = rx.borrow_and_update().clone();
        assert!(matches!(state, FlightState::Done(Ok(v)) if v == cached));
        assert!(embedder.flights.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn waiter_takes_over_when_leader_is_cancelled() {
        let (mock, url) = start(Mock::default()).await;
        let embedder = Arc::new(OpenAIEmbedder::new(config(url), None).unwrap());
        let leader = {
            let embedder = embedder.clone();
            tokio::spawn(async move { embedder.embed_query("q").await })
        };
        tokio::time::sleep(Duration::from_millis(10)).await;
        let waiter = {
            let embedder = embedder.clone();
            tokio::spawn(async move { embedder.embed_query("q").await })
        };
        tokio::time::sleep(Duration::from_millis(5)).await;
        leader.abort();
        let _ = leader.await;
        // 等待者没有永久挂起，也没有收到 leader 的取消：它接手重新请求并成功。
        let vector = tokio::time::timeout(Duration::from_secs(3), waiter)
            .await
            .expect("等待者不应挂起")
            .unwrap()
            .unwrap();
        assert_eq!(vector.len(), 4);
        assert!(mock.calls.load(Ordering::SeqCst) <= 2);
        assert!(embedder.flights.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn cancelled_waiter_does_not_affect_leader_or_others() {
        let (mock, url) = start(Mock::default()).await;
        let embedder = Arc::new(OpenAIEmbedder::new(config(url), None).unwrap());
        let leader = {
            let embedder = embedder.clone();
            tokio::spawn(async move { embedder.embed_query("q").await })
        };
        tokio::time::sleep(Duration::from_millis(5)).await;
        let doomed = {
            let embedder = embedder.clone();
            tokio::spawn(async move { embedder.embed_query("q").await })
        };
        let kept = {
            let embedder = embedder.clone();
            tokio::spawn(async move { embedder.embed_query("q").await })
        };
        tokio::time::sleep(Duration::from_millis(5)).await;
        doomed.abort();
        let _ = doomed.await;
        leader.await.unwrap().unwrap();
        kept.await.unwrap().unwrap();
        assert_eq!(mock.calls.load(Ordering::SeqCst), 1);
        assert!(embedder.flights.lock().unwrap().is_empty());
    }

    // ---- S3（provider 部分）短输入借用 ----

    #[test]
    fn short_input_is_borrowed_and_long_input_is_owned() {
        let embedder = OpenAIEmbedder::new(config("http://x".into()), None).unwrap();
        let short = embedder.split_input("abc");
        assert!(matches!(short.as_slice(), [Cow::Borrowed("abc")]));
        let long = "a".repeat(50);
        let parts = embedder.split_input(&long);
        assert!(parts.len() > 1 && parts.iter().all(|p| matches!(p, Cow::Owned(_))));
    }

    /// Cow 请求体与旧的 `Vec<String>` 请求体逐字节相同。
    #[test]
    fn cow_request_body_is_byte_identical_to_owned_strings() {
        #[derive(Serialize)]
        struct Old<'a> {
            model: &'a str,
            input: &'a [String],
            dimensions: usize,
            encoding_format: &'static str,
            #[serde(skip_serializing_if = "str::is_empty")]
            input_type: &'a str,
        }
        let owned = vec!["a\"b\n".to_owned(), "你好".to_owned(), String::new()];
        let cows: Vec<Cow<str>> = vec![
            Cow::Borrowed("a\"b\n"),
            Cow::Owned("你好".to_owned()),
            Cow::Borrowed(""),
        ];
        for input_type in ["", "passage"] {
            let old = serde_json::to_vec(&Old {
                model: "m",
                input: &owned,
                dimensions: 4,
                encoding_format: "float",
                input_type,
            })
            .unwrap();
            let new = serde_json::to_vec(&EmbeddingRequest {
                model: "m",
                input: &cows,
                dimensions: 4,
                encoding_format: "float",
                input_type,
            })
            .unwrap();
            assert_eq!(old, new);
        }
    }
}
