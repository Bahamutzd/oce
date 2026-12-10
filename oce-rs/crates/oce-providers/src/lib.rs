//! 模型调用：embedder / reranker / LLM / TypeSafe intent、凭据解析、限流、重试。
//!
//! 所有 HTTP 调用共享同一个 `reqwest::Client`（连接复用）；只有配置了代理的通道才单独建 client。
//! 用量统一经 [`usage::UsageReporter`] 落账：先同步写请求级账本，再旁路上报 `MetricsSink`。

mod credential;
mod embed_throttle;
mod embedder;
mod http;
mod intent;
mod llm_client;
mod rate_limiter;
mod rerank_cache;
mod reranker;
mod usage;

#[cfg(test)]
mod embed_tpm_tests;
#[cfg(test)]
mod test_util;

pub use credential::{
    CredentialConfiguredEmbedder, CredentialConfiguredIntentProvider,
    CredentialConfiguredLLMClient, CredentialConfiguredReranker, LlmDelegate,
    PreparedEmbedderReload, PreparedIntentProviderReload, PreparedLLMClientReload, PreparedReload,
    PreparedRerankerReload, is_typesafe_endpoint, typesafe_base_url,
};
pub use embedder::{EmbedderConfig, OpenAIEmbedder};
pub use http::{RetryPolicy, client_for_proxy, shared_client};
pub use intent::{
    OpenAIIntentProvider, TypeSafeIntentConfig, TypeSafeIntentProvider, build_typesafe_provider,
};
pub use llm_client::{LLMClientConfig, OpenAICompatibleLLMClient};
pub use rate_limiter::{TokenRateLimiter, estimate_tokens};
pub use reranker::{OpenAIReranker, RerankerConfig};
pub use usage::UsageReporter;
