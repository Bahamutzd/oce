//! 模型调用：embedder / reranker / LLM / TypeSafe intent、凭据解析、限流、重试。
//!
//! 所有 HTTP 调用共享同一个 `reqwest::Client`（连接复用）；只有配置了代理的通道才单独建 client。
//! 用量统一经 [`usage::UsageReporter`] 落账：先同步写请求级账本，再旁路上报 `MetricsSink`。

mod channel_observe;
mod channel_pool;
mod credential;
mod embed_pool;
mod embed_throttle;
mod embedder;
mod http;
mod intent;
mod llm_client;
mod rate_limiter;
mod rerank_cache;
mod rerank_input;
mod rerank_pool;
mod reranker;
mod usage;

#[cfg(test)]
mod embed_tpm_tests;
#[cfg(test)]
mod pool_tests;
#[cfg(test)]
mod test_util;

pub use channel_observe::{
    BatchEndCounts, ChannelObservation, ChannelRuntimeReport, EmbedTraffic, HedgeCounts,
    HistogramBucket, TrafficBreakdown, TrafficCounts, with_embed_traffic,
};
pub use channel_pool::PoolPolicy;
pub use credential::{
    CredentialConfiguredEmbedder, CredentialConfiguredIntentProvider,
    CredentialConfiguredLLMClient, CredentialConfiguredReranker, EmbedderDelegate, LlmDelegate,
    PreparedEmbedderReload, PreparedIntentProviderReload, PreparedLLMClientReload, PreparedReload,
    PreparedRerankerReload, RerankerDelegate, is_typesafe_endpoint, typesafe_base_url,
};
pub use embed_pool::{ChannelPoolEmbedder, EmbedChannelConfig, EmbedPoolConfig};
pub use embedder::{EmbedderConfig, OpenAIEmbedder};
pub use http::{
    HttpOptions, RetryPolicy, WarmOutcome, WarmTarget, client_for_proxy, configure_http,
    query_idle_for, shared_client, warm_up,
};
pub use intent::{
    OpenAIIntentProvider, TypeSafeIntentConfig, TypeSafeIntentProvider, build_typesafe_provider,
};
pub use llm_client::{LLMClientConfig, OpenAICompatibleLLMClient};
pub use rate_limiter::{TokenRateLimiter, estimate_tokens};
pub use rerank_input::{EvidenceFallback, RerankInputConfig, RerankInputMode};
pub use rerank_pool::{ChannelPoolReranker, RerankChannelConfig, RerankPoolConfig};
pub use reranker::{OpenAIReranker, RerankerConfig};
pub use usage::UsageReporter;
