//! 应用层：命令/查询编排、worker、热改、装配（composition root）。
//!
//! HTTP 层只依赖 [`api`] 中的 `RetrievalApi` / `AdminApi` 与结果类型。
//! 与 Python 版不同，这里不设 command/query bus，直接用服务结构体。

pub mod admin;
pub mod api;
pub mod container;
pub mod downgrade;
mod gc;
pub mod ident_warmup;
pub mod indexing;
mod model_groups;
pub mod retrieval_service;
mod runtime;
pub mod symbol_backfill;
mod warmup;
pub mod worker;

pub use admin::{AdminService, HOT_CONFIG_ENV, HotConfigGate};
pub use api::{
    AdminApi, BatchUploadResult, BlobStatusResult, BlobUpload, ChainListItem, ChainListResult,
    ChannelRuntimeReport, CheckpointResult, DeleteChainsResult, FindMissingResult, GcResult,
    GcRunRecord, GcStatus, QueueStatus, ReloadResult, RequeueStaleResult, ResetMode,
    ResetQueueResult, RetrievalApi, RetrievalConfigResult, RetrieveResult,
};
pub use container::{BuildOptions, Container};
pub use downgrade::DowngradeOutcome;
pub use ident_warmup::{IdentWarmup, IdentWarmupStatus};
pub use indexing::{IndexingService, IngestItem};
pub use retrieval_service::{RetrievalService, compute_blob_name};
pub use symbol_backfill::{SymbolBackfill, SymbolBackfillStatus};
pub use worker::EmbedWorker;
