//! Blob 聚合根：文件抽象（对应 Python `domain/blob/blob.py`）。

use chrono::{DateTime, Duration, Utc};

use crate::chunk::ChunkRef;
use crate::errors::{OceError, OceResult};

/// 状态机：pending -> ready / error。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BlobStatus {
    Pending,
    Ready,
    Error,
}

impl BlobStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Ready => "ready",
            Self::Error => "error",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "pending" => Some(Self::Pending),
            "ready" => Some(Self::Ready),
            "error" => Some(Self::Error),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct Blob {
    /// 主键：sha256(path + content) 的小写 hex。
    pub blob_name: String,
    pub path: String,
    pub status: BlobStatus,
    pub chunks: Vec<ChunkRef>,
    pub content_size: i64,
    pub language: Option<String>,
    pub file_type: String,
    pub retry_count: i32,
    pub last_seen: DateTime<Utc>,
    pub created_at: DateTime<Utc>,
    pub error_message: Option<String>,
}

pub fn is_valid_sha256(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|b| b.is_ascii_hexdigit())
}

impl Blob {
    pub fn new(blob_name: impl Into<String>, path: impl Into<String>) -> OceResult<Self> {
        let blob_name = blob_name.into();
        if !is_valid_sha256(&blob_name) {
            return Err(OceError::domain(format!(
                "Invalid blob_name (not SHA256): {blob_name}"
            )));
        }
        let now = Utc::now();
        Ok(Self {
            blob_name,
            path: path.into(),
            status: BlobStatus::Pending,
            chunks: Vec::new(),
            content_size: 0,
            language: None,
            file_type: "text".to_owned(),
            retry_count: 0,
            last_seen: now,
            created_at: now,
            error_message: None,
        })
    }

    pub fn add_chunk(&mut self, chunk_ref: ChunkRef) {
        if !self.chunks.contains(&chunk_ref) {
            self.chunks.push(chunk_ref);
        }
    }

    pub fn mark_ready(&mut self) {
        self.status = BlobStatus::Ready;
        self.error_message = None;
    }

    pub fn mark_error(&mut self, error_message: impl Into<String>) {
        self.status = BlobStatus::Error;
        self.error_message = Some(error_message.into());
    }

    /// 增加重试计数，超限自动 `mark_error`；返回是否已超限。
    pub fn increment_retry(&mut self, max_retries: i32) -> bool {
        self.retry_count += 1;
        if self.retry_count >= max_retries {
            self.mark_error(format!("Failed after {} retries", self.retry_count));
            return true;
        }
        false
    }

    pub fn reset_retry(&mut self) {
        self.retry_count = 0;
        self.error_message = None;
        if self.status == BlobStatus::Error {
            self.status = BlobStatus::Pending;
        }
    }

    pub fn touch(&mut self) {
        self.last_seen = Utc::now();
    }

    pub fn is_expired(&self, ttl_days: i64) -> bool {
        self.last_seen < Utc::now() - Duration::days(ttl_days)
    }

    pub fn is_ready(&self) -> bool {
        self.status == BlobStatus::Ready
    }

    pub fn is_pending(&self) -> bool {
        self.status == BlobStatus::Pending
    }

    pub fn chunk_count(&self) -> usize {
        self.chunks.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NAME: &str = "a3f1c2d4e5b60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f90";

    #[test]
    fn rejects_non_sha256_name() {
        assert!(Blob::new("not-a-hash", "a.py").is_err());
        assert!(Blob::new(NAME, "a.py").is_ok());
    }

    #[test]
    fn retry_overflow_marks_error_and_reset_goes_back_to_pending() {
        let mut blob = Blob::new(NAME, "a.py").unwrap();
        assert!(!blob.increment_retry(3));
        assert!(!blob.increment_retry(3));
        assert!(blob.increment_retry(3));
        assert_eq!(blob.status, BlobStatus::Error);
        assert_eq!(
            blob.error_message.as_deref(),
            Some("Failed after 3 retries")
        );
        blob.reset_retry();
        assert_eq!(blob.status, BlobStatus::Pending);
        assert_eq!(blob.retry_count, 0);
    }

    #[test]
    fn add_chunk_deduplicates() {
        let mut blob = Blob::new(NAME, "a.py").unwrap();
        let chunk = ChunkRef::new(NAME, 1, 3).unwrap();
        blob.add_chunk(chunk.clone());
        blob.add_chunk(chunk);
        assert_eq!(blob.chunk_count(), 1);
    }
}
