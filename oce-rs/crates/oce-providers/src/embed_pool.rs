//! 模型分组的嵌入渠道池（设计 §5.5–§5.6）：实现 [`Embedder`]。
//!
//! 与单条凭据的 `OpenAIEmbedder` 的分工：
//! - 切段、池化、查询指令、`input_type`、维度由**分组**决定（整组一致，结果与渠道无关）；
//! - 端点、模型名、密钥、超时、批大小 / 字符上限、并发、RPM、TPM 由**渠道**决定；
//! - 查询缓存与 single-flight 放在池这一层，键 = 分组 model + 维度 + 文本；
//! - 重试与退避不在渠道内做：每次 HTTP 尝试对应一次选渠道，失败即冷却并换渠道（见 `channel_pool`）。

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures::future::BoxFuture;
use oce_core::credentials::{ChannelRuntimeStats, purpose_allows_index, purpose_allows_query};
use oce_core::metrics::MetricsSink;
use oce_core::ports::Embedder;
use oce_core::{OceError, OceResult};
use reqwest::Client;
use tokio::sync::watch;

use crate::channel_observe::{BatchEnd, ChannelRuntimeReport, EmbedTraffic, index_traffic};
use crate::channel_pool::{
    AttemptFailure, BatchWork, Channel, ChannelSet, ChannelSpec, DispatchMode, PoolPolicy,
    run_batches,
};
use crate::embed_throttle::{EmbedThrottle, ThrottleConfig};
use crate::embedder::{
    EmbeddingRequest, FlightRole, FlightState, QUERY_CACHE_CAPACITY, QueryCache, join_flight,
    parse_embedding_response, pool_weighted, split_text,
};
use crate::http::{
    QUERY_ERROR_BODY_TIMEOUT, Ticket, WarmTarget, client_for_proxy, read_error_body,
    read_error_body_within, retry_after,
};
use crate::rate_limiter::estimate_tokens;
use crate::usage::UsageReporter;

/// 嵌入渠道的调用参数（分组模式下一个渠道 = 一条凭据）。
#[derive(Debug, Clone)]
pub struct EmbedChannelConfig {
    pub credential_id: i64,
    pub group_id: i64,
    pub name: String,
    pub priority: i64,
    /// 检索路径（算查询向量）的优先级；`None` = 与 `priority` 相同。建索引路径按 `priority`。
    pub query_priority: Option<i64>,
    /// 用途（`CHANNEL_PURPOSES` 之一；空串 = `all`）：不含某条路径时该渠道不参与那条路径。
    pub purpose: String,
    /// 完整 URL，例如 `https://api.example.com/v1/embeddings`。
    pub endpoint: String,
    pub api_key: String,
    /// 该平台上的模型名（组内各渠道可以不同）。
    pub model: String,
    pub timeout_seconds: f64,
    pub max_batch_size: usize,
    pub max_batch_chars: usize,
    /// 同时在途请求数上限（必须 > 0）。
    pub max_concurrency: usize,
    /// RPM；`None` = 不限。
    pub rpm: Option<u64>,
    /// TPM；`None` = 不限（分组模式不回落环境变量）。
    pub tpm: Option<u64>,
    pub tpm_burst_tokens: u64,
    pub tpm_optimistic_start: bool,
    pub proxy: Option<String>,
}

/// 嵌入分组的组级参数与渠道列表。
#[derive(Debug, Clone)]
pub struct EmbedPoolConfig {
    /// 分组 model：决定缓存键（渠道各自的模型名不参与）。
    pub model: String,
    pub dimensions: usize,
    pub max_input_chars: usize,
    pub input_overlap_chars: usize,
    /// 已按「分组 → 环境变量 → 默认值」解析好的查询指令（可为空串）。
    pub query_instruction: String,
    pub query_input_type: String,
    pub document_input_type: String,
    pub channels: Vec<EmbedChannelConfig>,
}

struct EmbedChannelClient {
    client: Client,
    /// 走代理（独立 client、独立连接池）。
    proxied: bool,
    endpoint: String,
    api_key: String,
    model: String,
    max_batch_size: usize,
    max_batch_chars: usize,
    usage: UsageReporter,
}

pub struct ChannelPoolEmbedder {
    group_model: String,
    dimensions: usize,
    max_input_chars: usize,
    input_overlap_chars: usize,
    query_instruction: String,
    query_input_type: String,
    document_input_type: String,
    set: ChannelSet,
    /// 与 `set` 的渠道一一对应（按 `Channel::index`）。
    clients: Vec<EmbedChannelClient>,
    query_cache: Mutex<QueryCache>,
    flights: Mutex<HashMap<String, Arc<crate::embedder::Flight>>>,
    /// 查询嵌入的延迟对冲阈值（`EMBED_QUERY_HEDGE_MS`）；`None` = 不对冲（默认）。
    query_hedge: Option<Duration>,
}

impl ChannelPoolEmbedder {
    pub fn new(config: EmbedPoolConfig, metrics: Option<Arc<dyn MetricsSink>>) -> OceResult<Self> {
        if config.channels.is_empty() {
            return Err(OceError::infra("Embedding group has no channels"));
        }
        if config.dimensions == 0 || config.max_input_chars < 1 {
            return Err(OceError::infra("Embedding group parameters are invalid"));
        }
        if config.input_overlap_chars >= config.max_input_chars {
            return Err(OceError::infra(
                "Embedding input overlap must be smaller than its window",
            ));
        }
        let mut channels = config.channels;
        for (path, allowed) in [
            ("indexing", purpose_allows_index as fn(&str) -> bool),
            ("queries", purpose_allows_query),
        ] {
            if !channels.iter().any(|c| allowed(&c.purpose)) {
                return Err(OceError::infra(format!(
                    "Embedding group has no channel for {path}"
                )));
            }
        }
        channels.sort_by_key(|c| (c.priority, c.credential_id));
        let mut specs = Vec::with_capacity(channels.len());
        let mut clients = Vec::with_capacity(channels.len());
        for c in channels {
            if c.max_batch_size < 1 || c.max_concurrency < 1 || c.max_batch_chars < 1 {
                return Err(OceError::infra(format!(
                    "Embedding channel `{}` batch size and concurrency must be positive",
                    c.name
                )));
            }
            let throttle = c.tpm.and_then(|tpm| {
                EmbedThrottle::new(ThrottleConfig {
                    tokens_per_minute: tpm,
                    burst_tokens: c.tpm_burst_tokens,
                    optimistic_start: c.tpm_optimistic_start,
                })
            });
            specs.push(ChannelSpec {
                id: c.credential_id,
                name: c.name.clone(),
                kind: "embed".to_owned(),
                group_id: c.group_id,
                priority: c.priority,
                query_priority: c.query_priority,
                in_query_path: purpose_allows_query(&c.purpose),
                in_index_path: purpose_allows_index(&c.purpose),
                max_concurrency: Some(c.max_concurrency),
                rpm: c.rpm,
                tpm_bucket: None,
                embed_throttle: throttle,
                timeout: Duration::from_secs_f64(c.timeout_seconds.max(0.001)),
                max_batch_size: Some(c.max_batch_size),
                max_batch_chars: Some(c.max_batch_chars),
            });
            clients.push(EmbedChannelClient {
                client: client_for_proxy(c.proxy.as_deref())?,
                proxied: c.proxy.as_deref().is_some_and(|p| !p.trim().is_empty()),
                endpoint: c.endpoint,
                api_key: c.api_key,
                model: c.model,
                max_batch_size: c.max_batch_size,
                max_batch_chars: c.max_batch_chars,
                usage: UsageReporter::new(metrics.clone(), c.credential_id),
            });
        }
        Ok(Self {
            group_model: config.model,
            dimensions: config.dimensions,
            max_input_chars: config.max_input_chars,
            input_overlap_chars: config.input_overlap_chars,
            query_instruction: config.query_instruction,
            query_input_type: config.query_input_type,
            document_input_type: config.document_input_type,
            set: ChannelSet::new(specs, PoolPolicy::default()),
            clients,
            query_cache: Mutex::new(QueryCache::new(QUERY_CACHE_CAPACITY)),
            flights: Mutex::new(HashMap::new()),
            query_hedge: None,
        })
    }

    /// 检索路径（查询嵌入）整轮截止的上限（`EMBED_QUERY_DEADLINE_MS`）；`None` = 按检索路径渠道最长超时（原行为）。
    pub fn with_query_deadline(mut self, deadline: Option<Duration>) -> Self {
        self.set.policy.retrieval_deadline = deadline.filter(|d| !d.is_zero());
        self
    }

    /// 查询嵌入的延迟对冲（`EMBED_QUERY_HEDGE_MS`）：检索路径的请求超过 `after` 仍未返回、且另一个渠道
    /// 此刻可放行（并发、RPM / TPM、冷却照常准入）时，向它并发发送同一请求，先成功的一方胜出、另一方取消；
    /// 每次查询最多额外发一次。`None` 或 0 = 不对冲。建索引不对冲。
    pub fn with_query_hedge(mut self, after: Option<Duration>) -> Self {
        self.query_hedge = after.filter(|after| !after.is_zero());
        self
    }

    /// 覆盖冷却 / 等待策略（测试用毫秒级值）。必须在首次使用前调用。
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn with_policy(mut self, policy: PoolPolicy) -> Self {
        self.set.set_policy(policy);
        self
    }

    /// 调整查询向量缓存容量（0 = 关闭缓存）。
    pub fn with_query_cache_capacity(mut self, capacity: usize) -> Self {
        self.query_cache = Mutex::new(QueryCache::new(capacity));
        self
    }

    /// 渠道数。
    pub fn channel_count(&self) -> usize {
        self.set.len()
    }

    /// 各渠道的运行时统计（按 priority、id 升序）。
    pub fn channel_stats(&self) -> Vec<ChannelRuntimeStats> {
        self.set.stats()
    }

    /// 各渠道的运行时统计 + 观测字段（生效限制、耗时分位数、装批分布、在途积分、分流量统计）。
    pub fn channel_runtime(&self) -> Vec<ChannelRuntimeReport> {
        self.set.runtime()
    }

    /// 连接预热目标（`OCE_MODEL_WARMUP`）：检索路径首选层（按检索优先级）的渠道，用各自的 client；
    /// 开启查询对冲时连下一层一起（对冲请求会发到那里，冷连接会吃掉对冲的收益）。
    pub fn warm_targets(&self) -> Vec<WarmTarget> {
        let depth = if self.query_hedge.is_some() { 2 } else { 1 };
        self.set
            .leading_query_channels(depth)
            .into_iter()
            .filter_map(|index| {
                let c = &self.clients[index];
                WarmTarget::new(c.client.clone(), &c.endpoint, &c.api_key, c.proxied)
            })
            .collect()
    }

    /// 切段（分组参数）→ 共享队列分批并发发送 → 按序号组装并对多段输入加权池化。
    async fn embed_texts(
        &self,
        texts: &[String],
        input_type: &str,
        mode: DispatchMode,
    ) -> OceResult<Vec<Vec<f32>>> {
        if texts.is_empty() {
            return Ok(Vec::new());
        }
        let mut segments: Vec<Cow<'_, str>> = Vec::with_capacity(texts.len());
        let mut counts: Vec<usize> = Vec::with_capacity(texts.len());
        let mut weights: Vec<usize> = Vec::new();
        for text in texts {
            let parts = split_text(text, self.max_input_chars, self.input_overlap_chars);
            counts.push(parts.len());
            if parts.len() > 1 {
                weights.extend(parts.iter().map(|s| s.chars().count().max(1)));
            }
            segments.extend(parts);
        }
        let total = segments.len();
        let work = EmbedWork {
            pool: self,
            input_type,
            chars: segments.iter().map(|s| s.chars().count().max(1)).collect(),
            tokens: segments.iter().map(|s| estimate_tokens(s)).collect(),
            segments: &segments,
            results: Mutex::new(vec![None; total]),
            is_document: mode == DispatchMode::Index,
            traffic: match mode {
                DispatchMode::Index => index_traffic(),
                DispatchMode::Retrieval => EmbedTraffic::Query,
            },
        };
        run_batches(&self.set, &work, total, mode, "embedding request").await?;
        let vectors: Vec<Vec<f32>> = work
            .results
            .into_inner()
            .unwrap_or_else(|p| p.into_inner())
            .into_iter()
            .collect::<Option<_>>()
            .ok_or_else(|| OceError::infra("Embedding segment count mismatch"))?;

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
            output.push(pool_weighted(&group, head, self.dimensions)?);
        }
        Ok(output)
    }

    /// 真正的一次查询嵌入；成功写入 LRU（先于 flight 结束），失败不缓存。
    async fn fetch_query(&self, key: &str, text: &str) -> OceResult<Arc<Vec<f32>>> {
        let prompt = format!("{}{}", self.query_instruction, text);
        let mut vectors = self
            .embed_texts(&[prompt], &self.query_input_type, DispatchMode::Retrieval)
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

    /// leader 的执行体：取得 leader 身份后复查一次缓存（原因同 `OpenAIEmbedder::lead_query`）。
    async fn lead_query(
        &self,
        guard: crate::embedder::LeaderGuard<'_>,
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
}

struct EmbedWork<'a> {
    pool: &'a ChannelPoolEmbedder,
    input_type: &'a str,
    segments: &'a [Cow<'a, str>],
    chars: Vec<usize>,
    tokens: Vec<u64>,
    results: Mutex<Vec<Option<Vec<f32>>>>,
    /// 文档路径的 TPM 要等额度；查询路径只记账。
    is_document: bool,
    /// 观测用：建索引正文 / 建索引路径 / 查询。
    traffic: EmbedTraffic,
}

impl BatchWork for EmbedWork<'_> {
    fn take_count(&self, channel: &Channel, queue: &std::collections::VecDeque<usize>) -> usize {
        let client = &self.pool.clients[channel.index];
        let mut count = 0;
        let mut chars = 0usize;
        for &item in queue {
            let item_chars = self.chars[item];
            if count > 0
                && (count >= client.max_batch_size || chars + item_chars > client.max_batch_chars)
            {
                break;
            }
            count += 1;
            chars += item_chars;
        }
        count
    }

    fn item_tokens(&self, item: usize) -> u64 {
        self.tokens[item]
    }

    fn wait_embed_tpm(&self) -> bool {
        self.is_document
    }

    fn traffic(&self) -> EmbedTraffic {
        self.traffic
    }

    fn batch_chars(&self, batch: &[usize]) -> u64 {
        batch
            .iter()
            .map(|&item| u64::try_from(self.chars[item]).unwrap_or(u64::MAX))
            .sum()
    }

    fn hedge_after(&self) -> Option<Duration> {
        // 只对查询嵌入对冲：建索引批量大、不在检索的关键路径上。
        if self.is_document {
            None
        } else {
            self.pool.query_hedge
        }
    }

    fn limit_end(
        &self,
        channel: &Channel,
        _queue: &std::collections::VecDeque<usize>,
        count: usize,
    ) -> BatchEnd {
        // `take_count` 只会因条数或字符上限停下（队列取完与失败重拆由调度器先判断）。
        if count >= self.pool.clients[channel.index].max_batch_size {
            BatchEnd::FullItems
        } else {
            BatchEnd::FullChars
        }
    }

    fn send<'a>(
        &'a self,
        channel: &'a Channel,
        batch: &'a [usize],
        ticket: Option<Ticket>,
    ) -> BoxFuture<'a, Result<u64, AttemptFailure>> {
        Box::pin(async move {
            let client = &self.pool.clients[channel.index];
            let texts: Vec<Cow<'_, str>> = batch
                .iter()
                .map(|&i| Cow::Borrowed(self.segments[i].as_ref()))
                .collect();
            let body = EmbeddingRequest {
                model: &client.model,
                input: &texts,
                dimensions: self.pool.dimensions,
                encoding_format: "float",
                input_type: self.input_type,
            };
            let raw_estimate: u64 = batch.iter().map(|&i| self.tokens[i]).sum();
            let response = client
                .client
                .post(&client.endpoint)
                .bearer_auth(&client.api_key)
                .timeout(channel.timeout)
                .json(&body)
                .send()
                .await
                .map_err(AttemptFailure::from_reqwest)?;
            let status = response.status();
            if !status.is_success() {
                let retry = retry_after(&response);
                // 错误分类只看状态码与 Retry-After：查询路径读错误体只给 100 毫秒，慢速错误体不拖住换渠道；
                // 建索引路径保持原来的 1 秒上限。
                let text = if self.is_document {
                    read_error_body(response).await
                } else {
                    read_error_body_within(response, QUERY_ERROR_BODY_TIMEOUT).await
                };
                let failure = AttemptFailure::from_status(status.as_u16(), retry, &text);
                if let (AttemptFailure::RateLimited { .. }, Some(throttle), Some(ticket)) =
                    (&failure, &channel.embed_throttle, ticket)
                {
                    throttle.rate_limited(ticket);
                }
                return Err(failure);
            }
            let raw = response
                .bytes()
                .await
                .map_err(AttemptFailure::from_reqwest)?;
            // 条数 / 维度 / 格式错误都是渠道故障（换渠道），不是调用方的错。
            let (vectors, tokens) =
                parse_embedding_response(&raw, texts.len(), self.pool.dimensions).map_err(|e| {
                    tracing::warn!(channel = %channel.name, "嵌入渠道响应不合规: {e}");
                    AttemptFailure::Transient(e.to_string())
                })?;
            drop(raw);
            // embed 无 prompt/completion 之分：总量记入 prompt，并按该渠道的 credential_id 记账。
            client.usage.report("embed", &client.model, tokens, 0);
            if let (Some(throttle), Some(ticket)) = (&channel.embed_throttle, ticket) {
                throttle.settle(ticket, raw_estimate, tokens);
            }
            let mut results = self.results.lock().unwrap_or_else(|p| p.into_inner());
            for (&item, vector) in batch.iter().zip(vectors) {
                // 先写者胜：对冲时同一批可能有两份请求，调度器取先成功返回的一方并取消另一方，
                // 这里再保证后到的结果（不同平台的数值可能略有差异）不会覆盖已提交的结果。
                // 不对冲时每个条目只会被成功写入一次，行为不变。
                let slot = &mut results[item];
                if slot.is_none() {
                    *slot = Some(vector);
                }
            }
            Ok(tokens)
        })
    }
}

#[async_trait]
impl Embedder for ChannelPoolEmbedder {
    async fn embed_documents(&self, texts: &[String]) -> OceResult<Vec<Vec<f32>>> {
        self.embed_texts(texts, &self.document_input_type, DispatchMode::Index)
            .await
    }

    async fn embed_query(&self, text: &str) -> OceResult<Vec<f32>> {
        // 规范化只去首尾空白：中间空白可能影响嵌入结果，不做合并。
        let text = text.trim();
        let key = format!("{}\0{}\0{}", self.group_model, self.dimensions, text);
        loop {
            if let Some(hit) = self
                .query_cache
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .get(&key)
            {
                return Ok(hit.as_ref().clone());
            }
            match join_flight(&self.flights, &key) {
                FlightRole::Direct => {
                    return Ok(self.fetch_query(&key, text).await?.as_ref().clone());
                }
                FlightRole::Lead(guard) => {
                    let outcome = self.lead_query(guard, &key, text).await;
                    return outcome.map(|v| v.as_ref().clone());
                }
                FlightRole::Wait(mut rx) => {
                    // 等待者不发请求也不记账：用量只由 leader 的那次调用记录一次。
                    wait_flight(&mut rx).await?;
                    if let FlightState::Done(Ok(vector)) = rx.borrow().clone() {
                        return Ok(vector.as_ref().clone());
                    }
                }
            }
        }
    }
}

/// 等一次 in-flight 查询结束：成功 / leader 被取消都返回 `Ok(())`（调用方复查状态或重新竞争），
/// 失败只广播给当前等待者。
async fn wait_flight(rx: &mut watch::Receiver<FlightState>) -> OceResult<()> {
    loop {
        let state = rx.borrow_and_update().clone();
        match state {
            FlightState::Pending => {
                if rx.changed().await.is_err() {
                    return Ok(());
                }
            }
            FlightState::Done(Ok(_)) | FlightState::Abandoned => return Ok(()),
            FlightState::Done(Err(message)) => return Err(OceError::Infrastructure(message)),
        }
    }
}
