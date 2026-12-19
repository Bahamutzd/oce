//! 检索管线：dense+exact+path -> RRF 融合 -> rerank -> source priority -> HTTP 接口提升（仅 API rerank 评过分时）
//! / LLM rerank -> coverage select -> formatter
//!
//! 对应 Python `domain/services/{retrieval,formatter,selector,llm}`。管线内的并发一律在当前任务里做
//! （`futures::join!/join_all`、`FuturesUnordered`、`tokio::select!`），不使用 `tokio::spawn`
//! （spawn 出去的任务看不到任务本地的 usage 账本）。

pub mod audit;
pub mod endpoints;
pub mod formatter;
pub mod llm;
pub mod pipeline;
pub mod prompts;
pub mod ranking;
pub mod segments;
pub mod selector;

pub use audit::RetrievalAudit;
pub use endpoints::{asks_for_http_endpoint, defines_http_handler, promote_http_handlers};
pub use formatter::{HEADER, IDENT_PENDING_NOTICE, format_retrieval, format_retrieval_with_notice};
pub use llm::{LLMReranker, QueryRewriter};
pub use pipeline::{RetrievalDeps, RetrievalPipeline, SearchOutcome};
pub use ranking::{path_query_priority_factor, source_priority_factor};
pub use segments::{ExactRun, RetrievalSegments, SegmentStats};
pub use selector::{CoverageSelector, search_hit_key};
