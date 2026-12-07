//! 应用层：命令/查询编排、worker、热改、装配（composition root）。
//!
//! HTTP 层只依赖 [`api`] 中的 `RetrievalApi` / `AdminApi` 与结果类型。

pub mod api;
pub mod container;

pub use api::{
    AdminApi, BatchUploadResult, BlobStatusResult, BlobUpload, CheckpointResult, FindMissingResult,
    GcResult, QueueStatus, ReloadResult, RequeueStaleResult, ResetMode, ResetQueueResult,
    RetrievalApi, RetrievalConfigResult, RetrieveResult,
};
pub use container::Container;
