//! 凭据驱动的惰性包装器（对应 Python `credential_embedder / credential_reranker /
//! credential_llm_client / credential_provider`）。
//!
//! 首次调用时经 `CredentialResolver::resolve_active` 解析生效凭据：取到就用凭据（缺失字段逐项回落
//! settings），否则回落环境变量配置。委托对象用 `ArcSwap` 持有，`reload` 重新解析后原子替换；
//! 在途调用持有旧 `Arc`，自然继续用旧对象并在结束时释放（reqwest client 无需显式关闭）。

use std::future::Future;
use std::sync::{Arc, Mutex as StdMutex};

use arc_swap::ArcSwapOption;
use async_trait::async_trait;
use oce_config::settings::{EmbeddingSettings, LLMSettings, RerankSettings, RetrievalSettings};
use oce_core::credentials::{
    ActiveCredential, ActiveGroup, ChannelRuntimeStats, CredentialResolver, purpose_allows_index,
    purpose_allows_query,
};
use oce_core::intent::{IntentPrediction, IntentProvider, IntentProviderError};
use oce_core::metrics::MetricsSink;
use oce_core::ports::{ChatMessage, Embedder, LLMClient, NoopReranker, RerankOutcome, Reranker};
use oce_core::{OceError, OceResult, SearchHit};
use reqwest::Url;
use serde_json::{Value, json};
use tokio::sync::Mutex;

use crate::channel_observe::ChannelRuntimeReport;
use crate::channel_pool::PoolPolicy;
use crate::embed_pool::{ChannelPoolEmbedder, EmbedChannelConfig, EmbedPoolConfig};
use crate::embedder::{
    EmbedderConfig, OpenAIEmbedder, default_input_types, default_query_instruction,
};
use crate::http::{WarmTarget, client_for_proxy, note_query_activity};
use crate::intent::{OpenAIIntentProvider, TypeSafeIntentConfig, TypeSafeIntentProvider};
use crate::llm_client::{LLMClientConfig, OpenAICompatibleLLMClient};
use crate::rerank_input::RerankInputConfig;
use crate::rerank_pool::{ChannelPoolReranker, RerankChannelConfig, RerankPoolConfig};
use crate::reranker::{OpenAIReranker, RerankerConfig, default_rerank_instruction};

type Metrics = Option<Arc<dyn MetricsSink>>;

/// `prepare_reload()` 的产物：已构造好但尚未生效的委托。`activate` 才会发布；丢弃它不改变任何状态。
pub struct PreparedReload<T>(Arc<T>);

pub type PreparedEmbedderReload = PreparedReload<EmbedderDelegate>;
pub type PreparedRerankerReload = PreparedReload<RerankerDelegate>;
pub type PreparedLLMClientReload = PreparedReload<LlmDelegate>;
pub type PreparedIntentProviderReload = PreparedReload<Arc<dyn IntentProvider>>;

/// 惰性初始化 + 原子替换的委托槽。
struct Lazy<T> {
    slot: ArcSwapOption<T>,
    /// 只串行化首次构建，避免并发首调用重复解析；热路径只读 `slot`，不加锁。
    init: Mutex<()>,
    /// 发布互斥：首次初始化的「槽为空才写入」与 reload 的无条件写入共用这把锁，
    /// 因而较早开始解析凭据的初始化不可能在 reload 发布之后再把旧委托写回去。
    publish: StdMutex<()>,
}

impl<T> Lazy<T> {
    fn new() -> Self {
        Self {
            slot: ArcSwapOption::empty(),
            init: Mutex::new(()),
            publish: StdMutex::new(()),
        }
    }

    async fn get_or_init<Fut>(&self, build: impl FnOnce() -> Fut) -> OceResult<Arc<T>>
    where
        Fut: Future<Output = OceResult<Arc<T>>>,
    {
        if let Some(current) = self.slot.load_full() {
            return Ok(current);
        }
        let _guard = self.init.lock().await;
        if let Some(current) = self.slot.load_full() {
            return Ok(current);
        }
        let built = build().await?;
        // 构建期间 reload 可能已发布更新的委托：槽非空则放弃自己的结果。
        let _publish = self.publish.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(current) = self.slot.load_full() {
            return Ok(current);
        }
        self.slot.store(Some(built.clone()));
        Ok(built)
    }

    fn replace(&self, value: Arc<T>) {
        let _publish = self.publish.lock().unwrap_or_else(|e| e.into_inner());
        self.slot.store(Some(value));
    }
}

/// 凭据整数列：仅正数有效，否则回落。
fn positive_usize(value: Option<i64>, fallback: usize) -> usize {
    value
        .and_then(|v| usize::try_from(v).ok())
        .filter(|v| *v > 0)
        .unwrap_or(fallback)
}

fn positive_f64(value: i64, fallback: f64) -> f64 {
    if value > 0 { value as f64 } else { fallback }
}

/// 毫秒配置：0 = 关闭。
fn millis(ms: u64) -> Option<std::time::Duration> {
    (ms > 0).then(|| std::time::Duration::from_millis(ms))
}

fn non_empty(value: &Option<String>) -> Option<&str> {
    value.as_deref().map(str::trim).filter(|v| !v.is_empty())
}

// ---------------------------------------------------------------------------
// Embedder
// ---------------------------------------------------------------------------

pub struct CredentialConfiguredEmbedder {
    resolver: Arc<dyn CredentialResolver>,
    fallback: EmbeddingSettings,
    expected_dimensions: usize,
    metrics: Metrics,
    delegate: Lazy<EmbedderDelegate>,
}

/// 嵌入委托：有启用分组走渠道池，否则是原来的单条凭据嵌入器。
pub enum EmbedderDelegate {
    Single(Box<OpenAIEmbedder>),
    Pool(Box<ChannelPoolEmbedder>),
}

#[async_trait]
impl Embedder for EmbedderDelegate {
    async fn embed_documents(&self, texts: &[String]) -> OceResult<Vec<Vec<f32>>> {
        match self {
            Self::Single(embedder) => embedder.embed_documents(texts).await,
            Self::Pool(pool) => pool.embed_documents(texts).await,
        }
    }

    async fn embed_query(&self, text: &str) -> OceResult<Vec<f32>> {
        match self {
            Self::Single(embedder) => embedder.embed_query(text).await,
            Self::Pool(pool) => pool.embed_query(text).await,
        }
    }
}

/// 凭据整数列：仅正数有效，否则 `None`（分组渠道的限制里空或 0 = 不限）。
fn positive_u64(value: Option<i64>) -> Option<u64> {
    value.and_then(|v| u64::try_from(v).ok()).filter(|v| *v > 0)
}

impl CredentialConfiguredEmbedder {
    pub fn new(
        resolver: Arc<dyn CredentialResolver>,
        fallback: EmbeddingSettings,
        expected_dimensions: usize,
        metrics: Metrics,
    ) -> Self {
        Self {
            resolver,
            fallback,
            expected_dimensions,
            metrics,
            delegate: Lazy::new(),
        }
    }

    /// 分组模式：组级参数决定结果（维度、切段、查询指令），渠道级参数决定怎么调用。
    fn build_pool(&self, group: ActiveGroup) -> OceResult<ChannelPoolEmbedder> {
        let fb = &self.fallback;
        let name = group.name.clone();
        let not_ready =
            |reason: String| OceError::ServiceNotReady(format!("分组「{name}」{reason}"));
        let dimensions = positive_usize(group.dimensions, 0);
        if dimensions == 0 {
            return Err(not_ready("没有配置向量维度".into()));
        }
        if dimensions != self.expected_dimensions {
            return Err(not_ready(format!(
                "的向量维度 {dimensions} 与 MILVUS_DENSE_DIM（{}）不一致",
                self.expected_dimensions
            )));
        }
        let max_input_chars = positive_usize(group.max_input_chars, fb.max_input_chars);
        let input_overlap_chars = group
            .input_overlap_chars
            .and_then(|v| usize::try_from(v).ok())
            .unwrap_or(fb.input_overlap_chars);
        if input_overlap_chars >= max_input_chars {
            return Err(not_ready("的切段重叠字符数必须小于最大输入字符数".into()));
        }
        // 查询指令：分组 → 环境变量 → 按分组 model 推导的默认值。
        // 空串 / 全空白视为未设置；生效的指令保持原样（结尾的空格是指令的一部分，不能 trim）。
        let query_instruction = group
            .query_instruction
            .as_deref()
            .filter(|v| !v.trim().is_empty())
            .or(Some(fb.query_instruction.as_str()).filter(|v| !v.trim().is_empty()))
            .map_or_else(
                || default_query_instruction(&group.model).to_owned(),
                str::to_owned,
            );
        // 非对称 input_type：环境变量 → 按分组 model 推导的默认值。
        let (mut query_input_type, mut document_input_type) =
            (fb.query_input_type.clone(), fb.document_input_type.clone());
        if query_input_type.is_empty() && document_input_type.is_empty() {
            if let Some((query, document)) = default_input_types(&group.model) {
                query_input_type = query.to_owned();
                document_input_type = document.to_owned();
            }
        }
        let mut channels = Vec::with_capacity(group.channels.len());
        let mut too_small: Vec<String> = Vec::new();
        for c in &group.channels {
            let (Some(endpoint), Some(model)) = (non_empty(&c.endpoint), non_empty(&c.model))
            else {
                tracing::warn!(channel = %c.name, "分组渠道缺少 endpoint 或 model，已跳过");
                continue;
            };
            // 切段窗口由分组决定、结果与渠道无关，不能按渠道重新切段：单请求字符上限装不下一个窗口的渠道
            // 会被上游拒绝（400/413），只能排除。
            let max_batch_chars = positive_usize(c.max_batch_chars, fb.max_batch_chars);
            if max_batch_chars < max_input_chars {
                tracing::warn!(
                    channel = %c.name,
                    max_batch_chars,
                    max_input_chars,
                    "分组渠道的 max_batch_chars 小于分组切段窗口 max_input_chars，已排除"
                );
                too_small.push(c.name.clone());
                continue;
            }
            channels.push(EmbedChannelConfig {
                credential_id: c.id,
                group_id: group.id,
                name: c.name.clone(),
                priority: c.priority,
                query_priority: c.query_priority,
                purpose: c.purpose.clone(),
                endpoint: endpoint.to_owned(),
                api_key: c.api_key.clone(),
                model: model.to_owned(),
                timeout_seconds: positive_f64(c.timeout_seconds, fb.timeout_seconds),
                max_batch_size: positive_usize(c.max_batch_size, fb.max_batch_size),
                max_batch_chars,
                max_concurrency: positive_usize(c.max_concurrency, fb.max_concurrency),
                // 限制空或 0 = 不限：不回落环境变量（环境变量的限额是给环境变量那个渠道配的）。
                rpm: positive_u64(c.rate_limit),
                tpm: positive_u64(c.tpm_limit),
                tpm_burst_tokens: fb.tpm_burst_tokens,
                tpm_optimistic_start: fb.tpm_optimistic_start,
                proxy: fb.proxy.clone(),
            });
        }
        if channels.is_empty() {
            if !too_small.is_empty() {
                return Err(not_ready(format!(
                    "没有可用渠道：渠道 {} 的单请求字符上限（max_batch_chars）小于分组切段窗口（max_input_chars={max_input_chars}）",
                    too_small.join("、")
                )));
            }
            return Err(not_ready("没有可用渠道".into()));
        }
        // 渠道用途可以只选检索或只选建索引：两条路径各自至少要有一个渠道。
        for (path, allowed) in [
            ("建索引", purpose_allows_index as fn(&str) -> bool),
            ("检索", purpose_allows_query),
        ] {
            if !channels.iter().any(|c| allowed(&c.purpose)) {
                return Err(not_ready(format!(
                    "没有可用于{path}的渠道（检查组内渠道的用途）"
                )));
            }
        }
        let pool = ChannelPoolEmbedder::new(
            EmbedPoolConfig {
                model: group.model.clone(),
                dimensions,
                max_input_chars,
                input_overlap_chars,
                query_instruction,
                query_input_type,
                document_input_type,
                channels,
            },
            self.metrics.clone(),
        )
        .map_err(|e| OceError::ServiceNotReady(format!("Invalid embedding group: {e}")))?;
        Ok(pool
            .with_query_hedge(millis(fb.query_hedge_ms))
            .with_query_deadline(millis(fb.query_deadline_ms)))
    }

    async fn build(&self) -> OceResult<Arc<EmbedderDelegate>> {
        if let Some(group) = self.resolver.resolve_active_group("embed").await? {
            return Ok(Arc::new(EmbedderDelegate::Pool(Box::new(
                self.build_pool(group)?,
            ))));
        }
        let fb = &self.fallback;
        let config = match self.resolver.resolve_active("embed", true).await? {
            None => {
                let key = fb
                    .api_key
                    .clone()
                    .filter(|k| !k.is_empty())
                    .ok_or_else(|| {
                        OceError::ServiceNotReady(
                            "No active embedding credential or EMBED_API_KEY is configured".into(),
                        )
                    })?;
                EmbedderConfig {
                    endpoint: fb.endpoint.clone(),
                    api_key: key,
                    model: fb.model.clone(),
                    dimensions: fb.dimensions,
                    max_batch_size: fb.max_batch_size,
                    max_batch_chars: fb.max_batch_chars,
                    max_input_chars: fb.max_input_chars,
                    input_overlap_chars: fb.input_overlap_chars,
                    max_concurrency: fb.max_concurrency,
                    timeout_seconds: fb.timeout_seconds,
                    proxy: fb.proxy.clone(),
                    query_instruction: fb.query_instruction.clone(),
                    query_input_type: fb.query_input_type.clone(),
                    document_input_type: fb.document_input_type.clone(),
                    credential_id: 0,
                    tpm_limit: fb.tpm_limit,
                    tpm_burst_tokens: fb.tpm_burst_tokens,
                    tpm_optimistic_start: fb.tpm_optimistic_start,
                }
            }
            Some(c) => EmbedderConfig {
                endpoint: c.endpoint.clone().unwrap_or_else(|| fb.endpoint.clone()),
                api_key: c.api_key.clone(),
                model: c.model.clone().unwrap_or_else(|| fb.model.clone()),
                // kind 专属参数列可能为空（如仅填 endpoint/model 的最简嵌入行），逐字段回落。
                dimensions: positive_usize(c.dimensions, fb.dimensions),
                max_batch_size: positive_usize(c.max_batch_size, fb.max_batch_size),
                max_batch_chars: positive_usize(c.max_batch_chars, fb.max_batch_chars),
                max_input_chars: positive_usize(c.max_input_chars, fb.max_input_chars),
                input_overlap_chars: c
                    .input_overlap_chars
                    .and_then(|v| usize::try_from(v).ok())
                    .unwrap_or(fb.input_overlap_chars),
                max_concurrency: fb.max_concurrency,
                timeout_seconds: positive_f64(c.timeout_seconds, fb.timeout_seconds),
                proxy: fb.proxy.clone(),
                query_instruction: fb.query_instruction.clone(),
                query_input_type: fb.query_input_type.clone(),
                document_input_type: fb.document_input_type.clone(),
                credential_id: c.id,
                // 凭据显式值优先（显式 0 = 关闭），否则回落环境变量；突发/乐观启动只有环境变量入口。
                tpm_limit: c
                    .tpm_limit
                    .map_or(fb.tpm_limit, |v| u64::try_from(v).unwrap_or(0)),
                tpm_burst_tokens: fb.tpm_burst_tokens,
                tpm_optimistic_start: fb.tpm_optimistic_start,
            },
        };
        if config.dimensions != self.expected_dimensions {
            return Err(OceError::ServiceNotReady(
                "Embedding credential dimensions do not match MILVUS_DENSE_DIM".into(),
            ));
        }
        let embedder = OpenAIEmbedder::new(config, self.metrics.clone()).map_err(|e| {
            OceError::ServiceNotReady(format!("Invalid embedding configuration: {e}"))
        })?;
        Ok(Arc::new(EmbedderDelegate::Single(Box::new(embedder))))
    }

    /// 准备阶段：重新解析凭据并构造替换委托，不改变当前生效状态；失败时旧委托不受影响。
    pub async fn prepare_reload(&self) -> OceResult<PreparedReload<EmbedderDelegate>> {
        self.build().await.map(PreparedReload)
    }

    /// 激活阶段：发布 `prepare_reload` 的产物（无 I/O、不会失败）。
    pub fn activate(&self, prepared: PreparedReload<EmbedderDelegate>) {
        self.delegate.replace(prepared.0);
    }

    /// `prepare_reload` + `activate`；解析失败时保留旧委托。
    pub async fn reload(&self) -> OceResult<()> {
        let prepared = self.prepare_reload().await?;
        self.activate(prepared);
        Ok(())
    }

    async fn delegate(&self) -> OceResult<Arc<EmbedderDelegate>> {
        self.delegate.get_or_init(|| self.build()).await
    }

    /// 嵌入渠道池的运行时统计；单条模式（或尚未初始化）返回空。
    pub fn channel_stats(&self) -> Vec<ChannelRuntimeStats> {
        match self.delegate.slot.load_full().as_deref() {
            Some(EmbedderDelegate::Pool(pool)) => pool.channel_stats(),
            _ => Vec::new(),
        }
    }

    /// 嵌入渠道池的运行时统计 + 观测字段；单条模式（或尚未初始化）返回空。
    pub fn channel_runtime(&self) -> Vec<ChannelRuntimeReport> {
        match self.delegate.slot.load_full().as_deref() {
            Some(EmbedderDelegate::Pool(pool)) => pool.channel_runtime(),
            _ => Vec::new(),
        }
    }

    /// 连接预热目标（`OCE_MODEL_WARMUP`）：分组模式 = 检索路径首选层的渠道，单条模式 = 该凭据的端点。
    /// 委托尚未构造时顺带完成凭据解析与构造（与首个真实请求要做的事相同）；构造失败（如没有可用凭据）返回空。
    pub async fn warm_targets(&self) -> Vec<WarmTarget> {
        match self.delegate().await {
            Ok(delegate) => match delegate.as_ref() {
                EmbedderDelegate::Pool(pool) => pool.warm_targets(),
                EmbedderDelegate::Single(embedder) => embedder.warm_target().into_iter().collect(),
            },
            Err(error) => {
                tracing::debug!("嵌入委托尚未就绪，跳过预热: {error}");
                Vec::new()
            }
        }
    }

    /// 当前生效的并发池大小：分组模式 = 渠道数，单条模式 = 1。
    pub fn pool_size(&self) -> usize {
        match self.delegate.slot.load_full().as_deref() {
            Some(EmbedderDelegate::Pool(pool)) => pool.channel_count(),
            _ => 1,
        }
    }
}

#[async_trait]
impl Embedder for CredentialConfiguredEmbedder {
    async fn embed_documents(&self, texts: &[String]) -> OceResult<Vec<Vec<f32>>> {
        self.delegate().await?.embed_documents(texts).await
    }

    async fn embed_query(&self, text: &str) -> OceResult<Vec<f32>> {
        let delegate = self.delegate().await?;
        if matches!(delegate.as_ref(), EmbedderDelegate::Single(_)) {
            // 单条模式没有渠道池记录真实请求：在入口记查询路径活动（渠道池在每次真实 HTTP 尝试时记）。
            note_query_activity();
        }
        delegate.embed_query(text).await
    }
}

// ---------------------------------------------------------------------------
// Reranker
// ---------------------------------------------------------------------------

/// 取整精度与缓存不随凭据变化，一律取自启动配置；单条模式的整轮截止上限（`RERANK_DEADLINE_MS`）
/// 就是单次请求超时的上限（单条模式只发一次请求）。
fn apply_determinism(config: &mut RerankerConfig, fb: &RerankSettings) {
    config.score_precision = fb.score_precision;
    config.cache_size = fb.cache_size;
    config.cache_ttl_seconds = fb.cache_ttl_seconds;
    if let Some(deadline) = millis(fb.deadline_ms) {
        config.timeout_seconds = config.timeout_seconds.min(deadline.as_secs_f64());
    }
}

/// 重排输入的裁剪方式与预算（`RERANK_INPUT_*`），单条凭据与分组两条路径一致。
fn apply_input(config: &mut RerankerConfig, fb: &RerankSettings) {
    config.char_budget = fb.input_char_budget;
    config.input = RerankInputConfig::from_settings(fb);
}

pub struct CredentialConfiguredReranker {
    resolver: Arc<dyn CredentialResolver>,
    fallback: RerankSettings,
    /// RERANK 未单独配 key 时复用 EMBED key。
    fallback_embedding_key: Option<String>,
    metrics: Metrics,
    delegate: Lazy<RerankerDelegate>,
}

/// 重排委托：`reranker` 是实际调用的对象；分组模式下 `pool` 同时持有渠道池，供读取运行时统计。
pub struct RerankerDelegate {
    reranker: Arc<dyn Reranker>,
    pool: Option<Arc<ChannelPoolReranker>>,
    /// 连接预热目标：分组模式 = priority 最小那一层的渠道，单条模式 = 该凭据的端点，Noop 为空。
    /// 重排渠道一律用共享 client（不走代理），预热用同一个 client 才能把连接留在它的池里。
    warm: Vec<WarmTarget>,
}

impl RerankerDelegate {
    fn single(reranker: Arc<dyn Reranker>, warm: Vec<WarmTarget>) -> Arc<Self> {
        Arc::new(Self {
            reranker,
            pool: None,
            warm,
        })
    }
}

/// 重排端点的预热目标（共享 client，与重排器实际使用的一致）。
fn rerank_warm_target(endpoint: &str, api_key: &str) -> OceResult<Option<WarmTarget>> {
    Ok(WarmTarget::new(
        client_for_proxy(None)?,
        endpoint,
        api_key,
        false,
    ))
}

impl CredentialConfiguredReranker {
    pub fn new(
        resolver: Arc<dyn CredentialResolver>,
        fallback: RerankSettings,
        fallback_embedding_key: Option<String>,
        metrics: Metrics,
    ) -> Self {
        Self {
            resolver,
            fallback,
            fallback_embedding_key,
            metrics,
            delegate: Lazy::new(),
        }
    }

    /// 分组模式：组级参数（top_n、min_score、模型类）整组一致，渠道级参数决定怎么调用。
    fn build_pool(&self, group: ActiveGroup) -> OceResult<Arc<RerankerDelegate>> {
        let fb = &self.fallback;
        let name = group.name.clone();
        let mut channels = Vec::with_capacity(group.channels.len());
        for c in &group.channels {
            let (Some(endpoint), Some(model)) = (non_empty(&c.endpoint), non_empty(&c.model))
            else {
                tracing::warn!(channel = %c.name, "分组渠道缺少 endpoint 或 model，已跳过");
                continue;
            };
            channels.push(RerankChannelConfig {
                credential_id: c.id,
                group_id: group.id,
                name: c.name.clone(),
                priority: c.priority,
                endpoint: endpoint.to_owned(),
                api_key: c.api_key.clone(),
                model: model.to_owned(),
                timeout_seconds: positive_f64(c.timeout_seconds, fb.timeout_seconds),
                // 空 = 不拆分；并发、RPM、TPM 空或 0 = 不限（不回落环境变量）。
                max_batch_size: c
                    .max_batch_size
                    .and_then(|v| usize::try_from(v).ok())
                    .filter(|v| *v > 0),
                max_concurrency: c
                    .max_concurrency
                    .and_then(|v| usize::try_from(v).ok())
                    .filter(|v| *v > 0),
                rpm: positive_u64(c.rate_limit),
                tpm: positive_u64(c.tpm_limit),
            });
        }
        if channels.is_empty() {
            return Err(OceError::ServiceNotReady(format!(
                "分组「{name}」没有可用渠道"
            )));
        }
        // 重排按 priority 分层：最小 priority 那一层就是检索时先落到的渠道。
        let first_tier = channels.iter().map(|c| c.priority).min();
        let mut warm = Vec::new();
        for c in channels.iter().filter(|c| Some(c.priority) == first_tier) {
            warm.extend(rerank_warm_target(&c.endpoint, &c.api_key)?);
        }
        // 重排指令：环境变量 → 按分组 model 推导的默认值。
        let instruct = non_empty(&fb.instruct)
            .map(str::to_owned)
            .or_else(|| default_rerank_instruction(&group.model).map(str::to_owned));
        let mut pool = ChannelPoolReranker::new(
            RerankPoolConfig {
                model: group.model.clone(),
                top_n: positive_usize(group.top_n, fb.top_n),
                min_score: group.min_score.unwrap_or(fb.min_score),
                instruct,
                char_budget: fb.input_char_budget,
                input: RerankInputConfig::from_settings(fb),
                score_precision: fb.score_precision,
                cache_size: fb.cache_size,
                cache_ttl_seconds: fb.cache_ttl_seconds,
                channels,
            },
            self.metrics.clone(),
        )
        .map_err(|e| OceError::ServiceNotReady(format!("Invalid rerank group: {e}")))?;
        if let Some(deadline) = millis(fb.deadline_ms) {
            // 整轮截止上限（`RERANK_DEADLINE_MS`）；其余策略保持默认。
            pool = pool.with_policy(PoolPolicy {
                retrieval_deadline: Some(deadline),
                ..PoolPolicy::default()
            });
        }
        let pool = Arc::new(pool);
        Ok(Arc::new(RerankerDelegate {
            reranker: pool.clone(),
            pool: Some(pool),
            warm,
        }))
    }

    async fn build(&self) -> OceResult<Arc<RerankerDelegate>> {
        let fb = &self.fallback;
        if !fb.enabled {
            return Ok(RerankerDelegate::single(Arc::new(NoopReranker), Vec::new()));
        }
        if let Some(group) = self.resolver.resolve_active_group("rerank").await? {
            return self.build_pool(group);
        }
        let config = if let Some(c) = self.resolver.resolve_active("rerank", true).await? {
            let mut config = RerankerConfig::new(
                c.endpoint.clone().unwrap_or_else(|| fb.endpoint.clone()),
                c.api_key.clone(),
                c.model.clone().unwrap_or_else(|| fb.model.clone()),
            );
            config.top_n = positive_usize(c.top_n, fb.top_n);
            config.min_score = c.min_score.unwrap_or(fb.min_score);
            config.timeout_seconds = positive_f64(c.timeout_seconds, fb.timeout_seconds);
            config.credential_id = c.id;
            config.instruct = fb.instruct.clone().filter(|i| !i.is_empty());
            apply_determinism(&mut config, fb);
            apply_input(&mut config, fb);
            config
        } else {
            let key = non_empty(&fb.api_key).or_else(|| non_empty(&self.fallback_embedding_key));
            let Some(key) = key else {
                return Ok(RerankerDelegate::single(Arc::new(NoopReranker), Vec::new()));
            };
            let mut config =
                RerankerConfig::new(fb.endpoint.clone(), key.to_owned(), fb.model.clone());
            config.top_n = fb.top_n;
            config.min_score = fb.min_score;
            config.timeout_seconds = fb.timeout_seconds;
            config.instruct = fb.instruct.clone().filter(|i| !i.is_empty());
            apply_determinism(&mut config, fb);
            apply_input(&mut config, fb);
            config
        };
        let warm = rerank_warm_target(&config.endpoint, &config.api_key)?;
        let reranker: Arc<dyn Reranker> =
            Arc::new(OpenAIReranker::new(config, self.metrics.clone())?);
        Ok(RerankerDelegate::single(
            reranker,
            warm.into_iter().collect(),
        ))
    }

    /// 准备阶段：重新解析凭据并构造替换委托，不改变当前生效状态；失败时旧委托不受影响。
    pub async fn prepare_reload(&self) -> OceResult<PreparedReload<RerankerDelegate>> {
        self.build().await.map(PreparedReload)
    }

    /// 激活阶段：发布 `prepare_reload` 的产物（无 I/O、不会失败）。
    pub fn activate(&self, prepared: PreparedReload<RerankerDelegate>) {
        self.delegate.replace(prepared.0);
    }

    /// `prepare_reload` + `activate`；解析失败时保留旧委托。
    pub async fn reload(&self) -> OceResult<()> {
        let prepared = self.prepare_reload().await?;
        self.activate(prepared);
        Ok(())
    }
}

#[async_trait]
impl Reranker for CredentialConfiguredReranker {
    async fn rerank(&self, query: &str, hits: Vec<SearchHit>) -> OceResult<Vec<SearchHit>> {
        let delegate = self.delegate.get_or_init(|| self.build()).await?;
        delegate.note_activity();
        delegate.reranker.rerank(query, hits).await
    }

    /// 原样转发委托（单条凭据重排器、分组渠道池或 Noop）显式报告的评分状态。
    async fn rerank_checked(&self, query: &str, hits: Vec<SearchHit>) -> OceResult<RerankOutcome> {
        let delegate = self.delegate.get_or_init(|| self.build()).await?;
        delegate.note_activity();
        delegate.reranker.rerank_checked(query, hits).await
    }

    /// 转发给当前委托（Noop 不提供）；凭据解析失败时不提供，由随后的 `rerank_checked` 报错。
    async fn input_cost(&self, query: &str, hits: &[SearchHit]) -> Option<(usize, usize)> {
        let delegate = self.delegate.get_or_init(|| self.build()).await.ok()?;
        delegate.reranker.input_cost(query, hits).await
    }
}

impl RerankerDelegate {
    /// 单条模式没有渠道池记录真实请求：在入口记查询路径活动（渠道池在每次真实 HTTP 尝试时记）。
    fn note_activity(&self) {
        if self.pool.is_none() && !self.warm.is_empty() {
            note_query_activity();
        }
    }
}

impl CredentialConfiguredReranker {
    /// 连接预热目标（`OCE_MODEL_WARMUP`）；委托尚未构造时顺带完成凭据解析与构造，失败返回空。
    pub async fn warm_targets(&self) -> Vec<WarmTarget> {
        match self.delegate.get_or_init(|| self.build()).await {
            Ok(delegate) => delegate.warm.clone(),
            Err(error) => {
                tracing::debug!("重排委托尚未就绪，跳过预热: {error}");
                Vec::new()
            }
        }
    }

    /// 重排渠道池的运行时统计；单条模式（或尚未初始化）返回空。
    pub fn channel_stats(&self) -> Vec<ChannelRuntimeStats> {
        self.delegate
            .slot
            .load_full()
            .and_then(|d| d.pool.as_ref().map(|pool| pool.channel_stats()))
            .unwrap_or_default()
    }

    /// 重排渠道池的运行时统计 + 观测字段；单条模式（或尚未初始化）返回空。
    pub fn channel_runtime(&self) -> Vec<ChannelRuntimeReport> {
        self.delegate
            .slot
            .load_full()
            .and_then(|d| d.pool.as_ref().map(|pool| pool.channel_runtime()))
            .unwrap_or_default()
    }
}

// ---------------------------------------------------------------------------
// LLM client（llm_rerank / query_rewrite 各一个实例）
// ---------------------------------------------------------------------------

/// 默认超时：env 回落分支没有凭据 timeout_seconds 时沿用。
const DEFAULT_LLM_TIMEOUT: f64 = 120.0;

pub struct LlmDelegate {
    client: OpenAICompatibleLLMClient,
    /// 凭据里的 model；优先于调用方传入的 model。
    model: Option<String>,
}

pub struct CredentialConfiguredLLMClient {
    kind: String,
    resolver: Arc<dyn CredentialResolver>,
    fallback: LLMSettings,
    fallback_model: String,
    metrics: Metrics,
    delegate: Lazy<LlmDelegate>,
}

impl CredentialConfiguredLLMClient {
    pub fn new(
        kind: impl Into<String>,
        resolver: Arc<dyn CredentialResolver>,
        fallback: LLMSettings,
        fallback_model: impl Into<String>,
        metrics: Metrics,
    ) -> Self {
        Self {
            kind: kind.into(),
            resolver,
            fallback,
            fallback_model: fallback_model.into(),
            metrics,
            delegate: Lazy::new(),
        }
    }

    async fn build(&self) -> OceResult<Arc<LlmDelegate>> {
        let fb = &self.fallback;
        let credential = self
            .resolver
            .resolve_active(&self.kind, false)
            .await?
            .filter(|c| !c.api_key.is_empty());
        let (config, model) = match credential {
            Some(c) => {
                let mut config = LLMClientConfig::new(
                    c.api_key.clone(),
                    non_empty(&c.endpoint).map_or_else(|| fb.base_url.clone(), str::to_owned),
                );
                config.tpm_limit = Some(
                    c.tpm_limit
                        .map_or(fb.tpm_limit, |v| u64::try_from(v).unwrap_or(0)),
                );
                config.timeout_seconds = positive_f64(c.timeout_seconds, DEFAULT_LLM_TIMEOUT);
                config.credential_id = c.id;
                (config, c.model.clone())
            }
            None => {
                let mut config = LLMClientConfig::new(fb.api_key.clone(), fb.base_url.clone());
                config.tpm_limit = Some(fb.tpm_limit);
                config.timeout_seconds = DEFAULT_LLM_TIMEOUT;
                (config, None)
            }
        };
        let mut config = config;
        config.proxy = fb.proxy.clone();
        let client = OpenAICompatibleLLMClient::new(config, self.metrics.clone())?;
        Ok(Arc::new(LlmDelegate { client, model }))
    }

    /// 准备阶段：重新解析凭据并构造替换委托，不改变当前生效状态；失败时旧委托不受影响。
    pub async fn prepare_reload(&self) -> OceResult<PreparedReload<LlmDelegate>> {
        self.build().await.map(PreparedReload)
    }

    /// 激活阶段：发布 `prepare_reload` 的产物（无 I/O、不会失败）。
    pub fn activate(&self, prepared: PreparedReload<LlmDelegate>) {
        self.delegate.replace(prepared.0);
    }

    /// `prepare_reload` + `activate`；解析失败时保留旧委托。
    pub async fn reload(&self) -> OceResult<()> {
        let prepared = self.prepare_reload().await?;
        self.activate(prepared);
        Ok(())
    }
}

#[async_trait]
impl LLMClient for CredentialConfiguredLLMClient {
    async fn chat(&self, messages: &[ChatMessage], options: &Value) -> OceResult<String> {
        let delegate = self.delegate.get_or_init(|| self.build()).await?;
        // 凭据 model 优先；其次调用方传入的 model；最后回落 env 默认模型。
        let model = delegate
            .model
            .clone()
            .or_else(|| {
                options
                    .get("model")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            })
            .unwrap_or_else(|| self.fallback_model.clone());
        let mut options = options.clone();
        match options.as_object_mut() {
            Some(map) => {
                map.insert("model".into(), json!(model));
            }
            None => options = json!({"model": model}),
        }
        delegate.client.chat(messages, &options).await
    }
}

// ---------------------------------------------------------------------------
// Intent provider
// ---------------------------------------------------------------------------

/// endpoint 主机是 `typesafe.ai` 或其子域。
pub fn is_typesafe_endpoint(endpoint: &str) -> bool {
    Url::parse(endpoint)
        .ok()
        .and_then(|u| u.host_str().map(str::to_ascii_lowercase))
        .is_some_and(|host| host == "typesafe.ai" || host.ends_with(".typesafe.ai"))
}

/// 去掉凭据 endpoint 可能带的 `/v1/systemone`、`/v1` 后缀，得到根地址。
pub fn typesafe_base_url(endpoint: &str) -> String {
    let endpoint = endpoint.trim_end_matches('/');
    for suffix in ["/v1/systemone", "/v1"] {
        if let Some(base) = endpoint.strip_suffix(suffix) {
            return base.to_owned();
        }
    }
    endpoint.to_owned()
}

/// 无可用凭据时的占位：每次预测都报 `no_credentials`，调用方据此降级。
struct UnavailableIntentProvider;

#[async_trait]
impl IntentProvider for UnavailableIntentProvider {
    async fn predict(&self, _query: &str) -> Result<IntentPrediction, IntentProviderError> {
        Err(IntentProviderError::new("no_credentials"))
    }
}

pub struct CredentialConfiguredIntentProvider {
    resolver: Arc<dyn CredentialResolver>,
    retrieval: RetrievalSettings,
    llm_fallback: LLMSettings,
    metrics: Metrics,
    delegate: Lazy<Arc<dyn IntentProvider>>,
}

impl CredentialConfiguredIntentProvider {
    pub fn new(
        resolver: Arc<dyn CredentialResolver>,
        retrieval: RetrievalSettings,
        llm_fallback: LLMSettings,
        metrics: Metrics,
    ) -> Self {
        Self {
            resolver,
            retrieval,
            llm_fallback,
            metrics,
            delegate: Lazy::new(),
        }
    }

    /// 解析顺序：凭据 -> `RETRIEVAL_INTENT_PROVIDER_API_KEY`（TypeSafe）-> LLM key（OpenAI 通道）-> 无。
    async fn build(&self) -> OceResult<Arc<Arc<dyn IntentProvider>>> {
        self.build_provider().await.map(Arc::new)
    }

    async fn build_provider(&self) -> OceResult<Arc<dyn IntentProvider>> {
        let (r, llm) = (&self.retrieval, &self.llm_fallback);
        let credential = self
            .resolver
            .resolve_active("intent", false)
            .await?
            .filter(|c| !c.api_key.is_empty());
        if let Some(c) = credential {
            return self.build_from_credential(&c);
        }
        let dedicated = r.intent_provider_api_key.trim();
        if !dedicated.is_empty() {
            return self.typesafe(
                dedicated,
                &r.intent_provider_base_url,
                &r.intent_provider_model,
                r.intent_provider_timeout_seconds,
                0,
            );
        }
        let legacy = llm.api_key.trim();
        if !legacy.is_empty() {
            let mut config = LLMClientConfig::new(legacy, llm.base_url.trim_end_matches('/'));
            config.timeout_seconds = r.intent_provider_timeout_seconds;
            config.proxy = llm.proxy.clone();
            config.tpm_limit = Some(llm.tpm_limit);
            return self.openai(config, llm.model.clone());
        }
        Ok(Arc::new(UnavailableIntentProvider))
    }

    fn build_from_credential(&self, c: &ActiveCredential) -> OceResult<Arc<dyn IntentProvider>> {
        let (r, llm) = (&self.retrieval, &self.llm_fallback);
        let endpoint = non_empty(&c.endpoint);
        // 显式 endpoint 是权威：旧版 OpenAI key 不能仅因新默认值指向 TypeSafe 就被发过去。
        let typesafe = match endpoint {
            Some(endpoint) => is_typesafe_endpoint(endpoint),
            None => {
                c.provider
                    .as_deref()
                    .is_some_and(|p| p.eq_ignore_ascii_case("typesafe"))
                    || c.model.as_deref().is_some_and(|m| m.starts_with("jev-"))
            }
        };
        let timeout = positive_f64(c.timeout_seconds, r.intent_provider_timeout_seconds);
        if typesafe {
            let base = endpoint.unwrap_or(&r.intent_provider_base_url);
            let model = non_empty(&c.model).unwrap_or(&r.intent_provider_model);
            self.typesafe(&c.api_key, &typesafe_base_url(base), model, timeout, c.id)
        } else {
            let mut config = LLMClientConfig::new(
                c.api_key.clone(),
                endpoint.unwrap_or(&llm.base_url).trim_end_matches('/'),
            );
            config.timeout_seconds = timeout;
            config.proxy = llm.proxy.clone();
            config.tpm_limit = Some(
                c.tpm_limit
                    .map_or(llm.tpm_limit, |v| u64::try_from(v).unwrap_or(0)),
            );
            config.credential_id = c.id;
            self.openai(config, non_empty(&c.model).unwrap_or(&llm.model).to_owned())
        }
    }

    fn typesafe(
        &self,
        api_key: &str,
        base_url: &str,
        model: &str,
        timeout_seconds: f64,
        credential_id: i64,
    ) -> OceResult<Arc<dyn IntentProvider>> {
        let provider = TypeSafeIntentProvider::new(
            TypeSafeIntentConfig {
                api_key: api_key.to_owned(),
                base_url: typesafe_base_url(base_url),
                model: model.to_owned(),
                timeout_seconds,
                cache_size: self.retrieval.intent_provider_cache_size,
                credential_id,
            },
            self.metrics.clone(),
        )
        .map_err(OceError::infra)?;
        Ok(Arc::new(provider))
    }

    fn openai(&self, config: LLMClientConfig, model: String) -> OceResult<Arc<dyn IntentProvider>> {
        let timeout = config.timeout_seconds;
        let client = OpenAICompatibleLLMClient::new(config, self.metrics.clone())?;
        Ok(Arc::new(OpenAIIntentProvider::new(
            Arc::new(client),
            model,
            timeout,
        )))
    }

    /// 准备阶段：重新解析凭据并构造替换委托，不改变当前生效状态；失败时旧委托不受影响。
    pub async fn prepare_reload(&self) -> OceResult<PreparedReload<Arc<dyn IntentProvider>>> {
        self.build().await.map(PreparedReload)
    }

    /// 激活阶段：发布 `prepare_reload` 的产物（无 I/O、不会失败）。
    pub fn activate(&self, prepared: PreparedReload<Arc<dyn IntentProvider>>) {
        self.delegate.replace(prepared.0);
    }

    /// `prepare_reload` + `activate`；解析失败时保留旧委托。
    pub async fn reload(&self) -> OceResult<()> {
        let prepared = self.prepare_reload().await?;
        self.activate(prepared);
        Ok(())
    }
}

#[async_trait]
impl IntentProvider for CredentialConfiguredIntentProvider {
    async fn predict(&self, query: &str) -> Result<IntentPrediction, IntentProviderError> {
        let delegate = self
            .delegate
            .get_or_init(|| self.build())
            .await
            .map_err(|_| IntentProviderError::new("credential_resolve_failed"))?;
        delegate.predict(query).await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Mutex as StdMutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::extract::State;
    use axum::routing::post;
    use axum::{Json, Router};

    use oce_core::intent::QueryIntent;

    use super::*;
    use crate::test_util::spawn;

    /// 内存版 CredentialResolver：按 kind 返回预置凭据，并统计调用次数。
    #[derive(Default)]
    struct MemResolver {
        creds: StdMutex<HashMap<String, ActiveCredential>>,
        calls: AtomicUsize,
    }

    impl MemResolver {
        fn set(&self, c: ActiveCredential) {
            self.creds.lock().unwrap().insert(c.kind.clone(), c);
        }
    }

    #[async_trait]
    impl CredentialResolver for MemResolver {
        async fn resolve_active(
            &self,
            kind: &str,
            _req: bool,
        ) -> OceResult<Option<ActiveCredential>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(self.creds.lock().unwrap().get(kind).cloned())
        }
    }

    fn cred(kind: &str, id: i64) -> ActiveCredential {
        ActiveCredential {
            id,
            kind: kind.into(),
            provider: None,
            api_key: format!("key-{id}"),
            endpoint: None,
            model: None,
            timeout_seconds: 5,
            dimensions: None,
            max_batch_size: None,
            max_batch_chars: None,
            max_input_chars: None,
            input_overlap_chars: None,
            top_n: None,
            min_score: None,
            tpm_limit: None,
            max_candidates: None,
            output_top_k: None,
            snippet_chars: None,
            num_rewrites: None,
            ..Default::default()
        }
    }

    #[derive(Default)]
    struct Hits {
        embed: StdMutex<Vec<(String, Value)>>,
        rerank: AtomicUsize,
        chat: StdMutex<Vec<Value>>,
        systemone: AtomicUsize,
    }

    async fn start() -> (Arc<Hits>, String) {
        let hits = Arc::new(Hits::default());
        let app = Router::new()
            .route(
                "/v1/embeddings",
                post(|State(h): State<Arc<Hits>>, headers: axum::http::HeaderMap, Json(b): Json<Value>| async move {
                    let n = b["input"].as_array().unwrap().len();
                    let dims = b["dimensions"].as_u64().unwrap() as usize;
                    let auth = headers["authorization"].to_str().unwrap().to_owned();
                    h.embed.lock().unwrap().push((auth, b));
                    let data: Vec<Value> =
                        (0..n).map(|i| json!({"index": i, "embedding": vec![0.5; dims]})).collect();
                    Json(json!({"data": data, "usage": {"total_tokens": 1}}))
                }),
            )
            .route(
                "/v1/rerank",
                post(|State(h): State<Arc<Hits>>, Json(_): Json<Value>| async move {
                    h.rerank.fetch_add(1, Ordering::SeqCst);
                    Json(json!({"results": [{"index": 1, "relevance_score": 0.9}]}))
                }),
            )
            .route(
                "/v1/chat/completions",
                post(|State(h): State<Arc<Hits>>, Json(b): Json<Value>| async move {
                    h.chat.lock().unwrap().push(b);
                    Json(json!({"choices": [{"message": {"content": "{\"intent\":\"P\",\"confidence\":0.7}"}}]}))
                }),
            )
            .route(
                "/v1/systemone",
                post(|State(h): State<Arc<Hits>>, Json(_): Json<Value>| async move {
                    h.systemone.fetch_add(1, Ordering::SeqCst);
                    Json(json!({"answers": {"intent": {"choice": "F", "confidence": 0.9}}}))
                }),
            )
            .with_state(hits.clone());
        let addr = spawn(app).await;
        (hits, format!("http://{addr}"))
    }

    fn embed_settings(base: &str, key: Option<&str>) -> EmbeddingSettings {
        EmbeddingSettings {
            endpoint: format!("{base}/v1/embeddings"),
            api_key: key.map(str::to_owned),
            dimensions: 4,
            ..EmbeddingSettings::default()
        }
    }

    fn hit(name: &str) -> SearchHit {
        SearchHit {
            blob_name: name.into(),
            path: format!("{name}.rs"),
            content: name.into(),
            score: 0.0,
            content_hash: String::new(),
            start_line: 1,
            end_line: 1,
        }
    }

    #[tokio::test]
    async fn embedder_falls_back_to_settings_then_credential_after_reload() {
        let (hits, base) = start().await;
        let resolver = Arc::new(MemResolver::default());
        let e = CredentialConfiguredEmbedder::new(
            resolver.clone(),
            embed_settings(&base, Some("env-key")),
            4,
            None,
        );
        assert_eq!(
            resolver.calls.load(Ordering::SeqCst),
            0,
            "惰性：构造时不解析"
        );
        e.embed_documents(&["a".into()]).await.unwrap();
        e.embed_query("b").await.unwrap();
        assert_eq!(resolver.calls.load(Ordering::SeqCst), 1);
        assert_eq!(hits.embed.lock().unwrap()[0].0, "Bearer env-key");

        let mut c = cred("embed", 7);
        c.endpoint = Some(format!("{base}/v1/embeddings"));
        c.model = Some("cred-model".into());
        resolver.set(c);
        e.reload().await.unwrap();
        e.embed_query("c").await.unwrap();
        let last = hits.embed.lock().unwrap().last().cloned().unwrap();
        assert_eq!(last.0, "Bearer key-7");
        assert_eq!(last.1["model"], "cred-model");
        assert_eq!(last.1["dimensions"], 4); // 凭据缺失字段回落 settings
    }

    #[tokio::test]
    async fn query_vector_cache_survives_repeat_but_not_credential_reload() {
        let (hits, base) = start().await;
        let resolver = Arc::new(MemResolver::default());
        let e = CredentialConfiguredEmbedder::new(
            resolver.clone(),
            embed_settings(&base, Some("env-key")),
            4,
            None,
        );
        e.embed_query("same").await.unwrap();
        e.embed_query("same").await.unwrap();
        assert_eq!(hits.embed.lock().unwrap().len(), 1, "重复查询命中缓存");

        let mut c = cred("embed", 9);
        c.endpoint = Some(format!("{base}/v1/embeddings"));
        resolver.set(c);
        e.reload().await.unwrap();
        e.embed_query("same").await.unwrap();
        let calls = hits.embed.lock().unwrap().clone();
        assert_eq!(calls.len(), 2, "凭据 reload 后缓存失效");
        assert_eq!(calls[1].0, "Bearer key-9");
    }

    #[tokio::test]
    async fn embedder_not_ready_without_key_or_on_dimension_mismatch() {
        let (_h, base) = start().await;
        let resolver = Arc::new(MemResolver::default());
        let e = CredentialConfiguredEmbedder::new(
            resolver.clone(),
            embed_settings(&base, None),
            4,
            None,
        );
        assert!(matches!(
            e.embed_query("x").await,
            Err(OceError::ServiceNotReady(_))
        ));

        let mut c = cred("embed", 1);
        c.dimensions = Some(8);
        resolver.set(c);
        let e = CredentialConfiguredEmbedder::new(resolver, embed_settings(&base, None), 4, None);
        assert!(matches!(
            e.embed_query("x").await,
            Err(OceError::ServiceNotReady(_))
        ));
    }

    #[tokio::test]
    async fn failed_reload_keeps_previous_delegate() {
        let (_h, base) = start().await;
        let resolver = Arc::new(MemResolver::default());
        let e = CredentialConfiguredEmbedder::new(
            resolver.clone(),
            embed_settings(&base, Some("k")),
            4,
            None,
        );
        e.embed_query("x").await.unwrap();
        let mut c = cred("embed", 1);
        c.dimensions = Some(8);
        resolver.set(c);
        assert!(e.reload().await.is_err());
        e.embed_query("y").await.unwrap();
    }

    #[tokio::test]
    async fn reranker_noop_when_disabled_or_no_key_and_reuses_embed_key() {
        let (hits, base) = start().await;
        let resolver = Arc::new(MemResolver::default());
        let settings = RerankSettings {
            endpoint: format!("{base}/v1/rerank"),
            api_key: None,
            min_score: 0.0,
            ..RerankSettings::default()
        };
        // 无 key：Noop，原样返回，不发请求；委托如实报告「未评分」。
        let r = CredentialConfiguredReranker::new(resolver.clone(), settings.clone(), None, None);
        let out = r.rerank("q", vec![hit("a"), hit("b")]).await.unwrap();
        assert_eq!(out.len(), 2);
        let checked = r
            .rerank_checked("q", vec![hit("a"), hit("b")])
            .await
            .unwrap();
        assert!(!checked.scored);
        assert_eq!(checked.hits.len(), 2);
        assert_eq!(hits.rerank.load(Ordering::SeqCst), 0);

        // 复用 embed key
        let r = CredentialConfiguredReranker::new(
            resolver.clone(),
            settings.clone(),
            Some("ek".into()),
            None,
        );
        let out = r.rerank("q", vec![hit("a"), hit("b")]).await.unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].blob_name, "b");

        // 未启用
        let disabled = RerankSettings {
            enabled: false,
            ..settings.clone()
        };
        let r =
            CredentialConfiguredReranker::new(resolver.clone(), disabled, Some("ek".into()), None);
        assert_eq!(
            r.rerank("q", vec![hit("a"), hit("b")]).await.unwrap().len(),
            2
        );
        assert_eq!(hits.rerank.load(Ordering::SeqCst), 1);

        // 凭据生效 + reload 从 Noop 切换到真实 reranker
        let r = CredentialConfiguredReranker::new(
            resolver.clone(),
            RerankSettings {
                api_key: None,
                ..settings
            },
            None,
            None,
        );
        assert_eq!(
            r.rerank("q", vec![hit("a"), hit("b")]).await.unwrap().len(),
            2
        );
        let mut c = cred("rerank", 3);
        c.endpoint = Some(format!("{base}/v1/rerank"));
        c.model = Some("rm".into());
        c.min_score = Some(0.0);
        resolver.set(c);
        r.reload().await.unwrap();
        assert_eq!(
            r.rerank("q", vec![hit("a"), hit("b")]).await.unwrap().len(),
            1
        );
    }

    #[tokio::test]
    async fn reranker_input_settings_reach_the_delegate() {
        let (_hits, base) = start().await;
        let resolver = Arc::new(MemResolver::default());
        let long = SearchHit {
            content: "x = 1\n".repeat(2_000),
            ..hit("a")
        };
        let one = std::slice::from_ref(&long);
        let settings = RerankSettings {
            endpoint: format!("{base}/v1/rerank"),
            api_key: Some("k".into()),
            ..RerankSettings::default()
        };
        // 默认 chars 模式：32000 字符预算，1.2 万字符的候选原样发送。
        let chars =
            CredentialConfiguredReranker::new(resolver.clone(), settings.clone(), None, None);
        let full = crate::reranker::document_text(&long).chars().count();
        assert_eq!(chars.input_cost("q", one).await.map(|c| c.0), Some(full));
        let small = RerankSettings {
            input_char_budget: 1_000,
            ..settings.clone()
        };
        let small = CredentialConfiguredReranker::new(resolver.clone(), small, None, None);
        assert_eq!(small.input_cost("q", one).await.map(|c| c.0), Some(1_000));
        let evidence = RerankSettings {
            input_mode: "evidence".into(),
            input_max_doc_tokens: 100,
            ..settings.clone()
        };
        let evidence = CredentialConfiguredReranker::new(resolver.clone(), evidence, None, None);
        let (_, tokens) = evidence.input_cost("q", one).await.unwrap();
        assert!(tokens <= 100, "{tokens}");
        // 未启用（Noop）不提供输入量。
        let disabled = RerankSettings {
            enabled: false,
            ..settings
        };
        let disabled = CredentialConfiguredReranker::new(resolver, disabled, None, None);
        assert_eq!(disabled.input_cost("q", one).await, None);
    }

    fn llm_settings(base: &str, key: &str) -> LLMSettings {
        LLMSettings {
            api_key: key.into(),
            base_url: format!("{base}/v1"),
            ..LLMSettings::default()
        }
    }

    #[tokio::test]
    async fn llm_client_model_priority_and_reload() {
        let (hits, base) = start().await;
        let resolver = Arc::new(MemResolver::default());
        let c = CredentialConfiguredLLMClient::new(
            "llm_rerank",
            resolver.clone(),
            llm_settings(&base, "env"),
            "fb-model",
            None,
        );
        // 无凭据：调用方 model 优先于 fallback_model
        c.chat(&[ChatMessage::user("x")], &json!({"model": "caller"}))
            .await
            .unwrap();
        c.chat(&[ChatMessage::user("x")], &json!({})).await.unwrap();
        {
            let seen = hits.chat.lock().unwrap();
            assert_eq!(seen[0]["model"], "caller");
            assert_eq!(seen[1]["model"], "fb-model");
        }
        let mut cr = cred("llm_rerank", 2);
        cr.endpoint = Some(format!("{base}/v1"));
        cr.model = Some("cred-model".into());
        resolver.set(cr);
        c.reload().await.unwrap();
        c.chat(&[ChatMessage::user("x")], &json!({"model": "caller"}))
            .await
            .unwrap();
        assert_eq!(hits.chat.lock().unwrap()[2]["model"], "cred-model");
    }

    #[tokio::test]
    async fn intent_resolution_order() {
        let (hits, base) = start().await;
        let resolver = Arc::new(MemResolver::default());
        let retrieval = RetrievalSettings {
            intent_provider_base_url: base.clone(),
            ..RetrievalSettings::default()
        };

        // 全无 -> no_credentials
        let p = CredentialConfiguredIntentProvider::new(
            resolver.clone(),
            retrieval.clone(),
            llm_settings(&base, ""),
            None,
        );
        assert_eq!(p.predict("q").await.unwrap_err().reason, "no_credentials");

        // LLM key -> OpenAI 通道（chat/completions）
        let p = CredentialConfiguredIntentProvider::new(
            resolver.clone(),
            retrieval.clone(),
            llm_settings(&base, "llm-key"),
            None,
        );
        assert_eq!(p.predict("q").await.unwrap().intent, QueryIntent::Path);
        assert_eq!(hits.chat.lock().unwrap().len(), 1);

        // 专用 key -> TypeSafe 优先于 LLM key
        let with_key = RetrievalSettings {
            intent_provider_api_key: "ts-key".into(),
            ..retrieval.clone()
        };
        let p = CredentialConfiguredIntentProvider::new(
            resolver.clone(),
            with_key,
            llm_settings(&base, "llm-key"),
            None,
        );
        assert_eq!(p.predict("q").await.unwrap().intent, QueryIntent::Feature);
        assert_eq!(hits.systemone.load(Ordering::SeqCst), 1);

        // 凭据（显式非 typesafe endpoint）经 reload 生效，走 OpenAI 通道
        let p = CredentialConfiguredIntentProvider::new(
            resolver.clone(),
            retrieval,
            llm_settings(&base, ""),
            None,
        );
        assert!(p.predict("q").await.is_err());
        let mut c = cred("intent", 9);
        c.endpoint = Some(format!("{base}/v1"));
        c.model = Some("jev-1".into()); // endpoint 显式给出时，jev- 前缀不应改判为 TypeSafe
        resolver.set(c);
        p.reload().await.unwrap();
        assert_eq!(p.predict("q").await.unwrap().intent, QueryIntent::Path);
        assert_eq!(hits.systemone.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn typesafe_detection() {
        assert!(is_typesafe_endpoint("https://api.typesafe.ai/v1"));
        assert!(is_typesafe_endpoint("https://typesafe.ai"));
        assert!(!is_typesafe_endpoint(
            "https://evil-typesafe.ai.example.com"
        ));
        assert!(!is_typesafe_endpoint("http://127.0.0.1:1/v1"));
        assert_eq!(
            typesafe_base_url("https://api.typesafe.ai/v1/systemone/"),
            "https://api.typesafe.ai"
        );
        assert_eq!(
            typesafe_base_url("https://api.typesafe.ai/v1"),
            "https://api.typesafe.ai"
        );
    }

    #[test]
    fn typesafe_by_provider_or_model_when_no_endpoint() {
        let p = CredentialConfiguredIntentProvider::new(
            Arc::new(MemResolver::default()),
            RetrievalSettings::default(),
            LLMSettings::default(),
            None,
        );
        // 无 endpoint 时按 provider / model 判定；这里只验证能构造出 provider。
        let mut c = cred("intent", 1);
        c.provider = Some("TypeSafe".into());
        assert!(p.build_from_credential(&c).is_ok());
        let mut c = cred("intent", 2);
        c.model = Some("jev-x".into());
        assert!(p.build_from_credential(&c).is_ok());
    }

    /// 首次解析被卡住的 resolver：第 1 次调用先抓取当时的凭据快照，通知 `started` 后等 `release`，
    /// 之后才返回快照（模拟「较早开始、较晚完成」的初始化）。其余调用立即返回当前凭据。
    struct GatedResolver {
        inner: MemResolver,
        started: tokio::sync::Notify,
        release: tokio::sync::Notify,
    }

    #[async_trait]
    impl CredentialResolver for GatedResolver {
        async fn resolve_active(
            &self,
            kind: &str,
            req: bool,
        ) -> OceResult<Option<ActiveCredential>> {
            let first = self.inner.calls.load(Ordering::SeqCst) == 0;
            let snapshot = self.inner.resolve_active(kind, req).await?;
            if first {
                self.started.notify_one();
                self.release.notified().await;
            }
            Ok(snapshot)
        }
    }

    #[tokio::test]
    async fn lazy_init_never_overwrites_published_reload() {
        let lazy: Arc<Lazy<&'static str>> = Arc::new(Lazy::new());
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let init = {
            let (lazy, started, release) = (lazy.clone(), started.clone(), release.clone());
            tokio::spawn(async move {
                lazy.get_or_init(|| async {
                    started.notify_one();
                    release.notified().await;
                    Ok(Arc::new("old"))
                })
                .await
            })
        };
        started.notified().await;
        // 初始化已开始解析（旧凭据），此时 reload 先发布了新委托。
        lazy.replace(Arc::new("new"));
        release.notify_one();
        assert_eq!(*init.await.unwrap().unwrap(), "new");
        assert_eq!(*lazy.slot.load_full().unwrap(), "new");
    }

    #[tokio::test]
    async fn embedder_first_init_does_not_clobber_concurrent_reload() {
        let (hits, base) = start().await;
        let resolver = Arc::new(GatedResolver {
            inner: MemResolver::default(),
            started: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        });
        let mut old = cred("embed", 1);
        old.endpoint = Some(format!("{base}/v1/embeddings"));
        old.dimensions = Some(4);
        resolver.inner.set(old);
        let e = Arc::new(CredentialConfiguredEmbedder::new(
            resolver.clone(),
            embed_settings(&base, None),
            4,
            None,
        ));
        let init = {
            let e = e.clone();
            tokio::spawn(async move { e.embed_query("first").await })
        };
        resolver.started.notified().await; // 初始化已拿到旧凭据快照并停住

        let mut new = cred("embed", 2);
        new.endpoint = Some(format!("{base}/v1/embeddings"));
        new.dimensions = Some(4);
        resolver.inner.set(new);
        e.reload().await.unwrap(); // reload 抢先发布新凭据

        resolver.release.notify_one();
        init.await.unwrap().unwrap();
        e.embed_query("second").await.unwrap();
        let auths: Vec<String> = hits
            .embed
            .lock()
            .unwrap()
            .iter()
            .map(|h| h.0.clone())
            .collect();
        assert_eq!(
            auths,
            ["Bearer key-2", "Bearer key-2"],
            "旧凭据不得覆盖新凭据"
        );
    }

    #[tokio::test]
    async fn prepare_reload_does_not_change_state_until_activate() {
        let (hits, base) = start().await;
        let resolver = Arc::new(MemResolver::default());
        let e = CredentialConfiguredEmbedder::new(
            resolver.clone(),
            embed_settings(&base, Some("env-key")),
            4,
            None,
        );
        e.embed_query("a").await.unwrap();
        let mut c = cred("embed", 9);
        c.endpoint = Some(format!("{base}/v1/embeddings"));
        resolver.set(c);
        let prepared = e.prepare_reload().await.unwrap();
        e.embed_query("b").await.unwrap();
        assert_eq!(
            hits.embed.lock().unwrap().last().unwrap().0,
            "Bearer env-key"
        );
        e.activate(prepared);
        e.embed_query("c").await.unwrap();
        assert_eq!(hits.embed.lock().unwrap().last().unwrap().0, "Bearer key-9");

        // 准备失败（维度不符）不改变现有委托。
        let mut bad = cred("embed", 10);
        bad.endpoint = Some(format!("{base}/v1/embeddings"));
        bad.dimensions = Some(8);
        resolver.set(bad);
        assert!(e.prepare_reload().await.is_err());
        e.embed_query("d").await.unwrap();
        assert_eq!(hits.embed.lock().unwrap().last().unwrap().0, "Bearer key-9");
    }
}
