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

    /// 拥有批次所有权的上传入口：实现可在序列化请求体之后立刻释放文件原文，再等待响应。
    /// 默认实现退化为借用版（测试替身无需改动）。
    fn batch_upload_owned(&self, blobs: Vec<BlobUpload>) -> ClientResult<UploadResult> {
        self.batch_upload(&blobs)
    }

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
