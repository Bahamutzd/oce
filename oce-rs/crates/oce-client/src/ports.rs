//! 对应 Python `ports.py`：同步上下文依赖的 OCE API 抽象。真实实现是 [`crate::http::OceHttpClient`]，
//! 测试用本地替身实现同一个 trait。

use crate::error::ClientResult;
use crate::models::{
    BlobStatusResult, BlobUpload, CheckpointResult, MissingResult, RetrievalResult, UploadResult,
};

/// Python `BlobApi`。`Send + Sync`：并发上传时多个线程共用同一个实现。
pub trait BlobApi: Send + Sync {
    fn find_missing(&self, blob_names: &[String]) -> ClientResult<MissingResult>;

    fn batch_upload(&self, blobs: &[BlobUpload]) -> ClientResult<UploadResult>;

    fn blob_status(
        &self,
        blob_names: &[String],
        checkpoint_id: Option<&str>,
    ) -> ClientResult<BlobStatusResult>;

    fn checkpoint(
        &self,
        checkpoint_id: Option<&str>,
        added_blobs: &[String],
        deleted_blobs: &[String],
    ) -> ClientResult<CheckpointResult>;

    fn retrieve(
        &self,
        query: &str,
        checkpoint_id: Option<&str>,
        added_blobs: &[String],
        deleted_blobs: &[String],
    ) -> ClientResult<RetrievalResult>;

    /// Python `close`：释放底层连接（默认什么都不做）。
    fn close(&self) {}
}
