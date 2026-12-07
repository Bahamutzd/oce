//! 凭据驱动的惰性包装器（对应 Python `credential_embedder / credential_reranker /
//! credential_llm_client / credential_provider`）。
//!
//! 首次调用时经 `CredentialResolver::resolve_active` 解析生效凭据：取到就用凭据（缺失字段逐项回落
//! settings），否则回落环境变量配置。委托对象用 `ArcSwap` 持有，`reload` 重新解析后原子替换；
//! 在途调用持有旧 `Arc`，自然继续用旧对象并在结束时释放（reqwest client 无需显式关闭）。

use std::future::Future;
use std::sync::Arc;

use arc_swap::ArcSwapOption;
use async_trait::async_trait;
use oce_config::settings::{EmbeddingSettings, LLMSettings, RerankSettings, RetrievalSettings};
use oce_core::credentials::{ActiveCredential, CredentialResolver};
use oce_core::intent::{IntentPrediction, IntentProvider, IntentProviderError};
use oce_core::metrics::MetricsSink;
use oce_core::ports::{ChatMessage, Embedder, LLMClient, NoopReranker, Reranker};
use oce_core::{OceError, OceResult, SearchHit};
use reqwest::Url;
use serde_json::{Value, json};
use tokio::sync::Mutex;

use crate::embedder::{EmbedderConfig, OpenAIEmbedder};
use crate::intent::{OpenAIIntentProvider, TypeSafeIntentConfig, TypeSafeIntentProvider};
use crate::llm_client::{LLMClientConfig, OpenAICompatibleLLMClient};
use crate::reranker::{OpenAIReranker, RerankerConfig};

type Metrics = Option<Arc<dyn MetricsSink>>;

/// 惰性初始化 + 原子替换的委托槽。
struct Lazy<T> {
    slot: ArcSwapOption<T>,
    /// 只串行化首次构建，避免并发首调用重复解析；热路径只读 `slot`，不加锁。
    init: Mutex<()>,
}

impl<T> Lazy<T> {
    fn new() -> Self {
        Self {
            slot: ArcSwapOption::empty(),
            init: Mutex::new(()),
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
        self.slot.store(Some(built.clone()));
        Ok(built)
    }

    fn replace(&self, value: Arc<T>) {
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
    delegate: Lazy<OpenAIEmbedder>,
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

    async fn build(&self) -> OceResult<Arc<OpenAIEmbedder>> {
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
                    credential_id: 0,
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
                credential_id: c.id,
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
        Ok(Arc::new(embedder))
    }

    /// 重新解析凭据并原子替换委托；解析失败时保留旧委托。
    pub async fn reload(&self) -> OceResult<()> {
        let replacement = self.build().await?;
        self.delegate.replace(replacement);
        Ok(())
    }

    async fn delegate(&self) -> OceResult<Arc<OpenAIEmbedder>> {
        self.delegate.get_or_init(|| self.build()).await
    }
}

#[async_trait]
impl Embedder for CredentialConfiguredEmbedder {
    async fn embed_documents(&self, texts: &[String]) -> OceResult<Vec<Vec<f32>>> {
        self.delegate().await?.embed_documents(texts).await
    }

    async fn embed_query(&self, text: &str) -> OceResult<Vec<f32>> {
        self.delegate().await?.embed_query(text).await
    }
}

// ---------------------------------------------------------------------------
// Reranker
// ---------------------------------------------------------------------------

pub struct CredentialConfiguredReranker {
    resolver: Arc<dyn CredentialResolver>,
    fallback: RerankSettings,
    /// RERANK 未单独配 key 时复用 EMBED key。
    fallback_embedding_key: Option<String>,
    metrics: Metrics,
    delegate: Lazy<Arc<dyn Reranker>>,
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

    async fn build(&self) -> OceResult<Arc<Arc<dyn Reranker>>> {
        let fb = &self.fallback;
        if !fb.enabled {
            return Ok(Arc::new(Arc::new(NoopReranker)));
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
            config
        } else {
            let key = non_empty(&fb.api_key).or_else(|| non_empty(&self.fallback_embedding_key));
            let Some(key) = key else {
                return Ok(Arc::new(Arc::new(NoopReranker)));
            };
            let mut config =
                RerankerConfig::new(fb.endpoint.clone(), key.to_owned(), fb.model.clone());
            config.top_n = fb.top_n;
            config.min_score = fb.min_score;
            config.timeout_seconds = fb.timeout_seconds;
            config
        };
        let reranker: Arc<dyn Reranker> =
            Arc::new(OpenAIReranker::new(config, self.metrics.clone())?);
        Ok(Arc::new(reranker))
    }

    pub async fn reload(&self) -> OceResult<()> {
        let replacement = self.build().await?;
        self.delegate.replace(replacement);
        Ok(())
    }
}

#[async_trait]
impl Reranker for CredentialConfiguredReranker {
    async fn rerank(&self, query: &str, hits: Vec<SearchHit>) -> OceResult<Vec<SearchHit>> {
        let delegate = self.delegate.get_or_init(|| self.build()).await?;
        delegate.rerank(query, hits).await
    }
}

// ---------------------------------------------------------------------------
// LLM client（llm_rerank / query_rewrite 各一个实例）
// ---------------------------------------------------------------------------

/// 默认超时：env 回落分支没有凭据 timeout_seconds 时沿用。
const DEFAULT_LLM_TIMEOUT: f64 = 120.0;

struct LlmDelegate {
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

    pub async fn reload(&self) -> OceResult<()> {
        let replacement = self.build().await?;
        self.delegate.replace(replacement);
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

    pub async fn reload(&self) -> OceResult<()> {
        let replacement = self.build().await?;
        self.delegate.replace(replacement);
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
        // 无 key：Noop，原样返回，不发请求
        let r = CredentialConfiguredReranker::new(resolver.clone(), settings.clone(), None, None);
        let out = r.rerank("q", vec![hit("a"), hit("b")]).await.unwrap();
        assert_eq!(out.len(), 2);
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
}
