//! 对应 Python `models.py`。字段名与 Python dataclass 相同；元组字段用 `Vec`。

use std::collections::BTreeMap;

/// Python `FileStatus`（str 枚举，值即状态库与 JSON 中的字符串）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FileStatus {
    Present,
    Skipped,
    Deleted,
}

impl FileStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            FileStatus::Present => "present",
            FileStatus::Skipped => "skipped",
            FileStatus::Deleted => "deleted",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "present" => Some(FileStatus::Present),
            "skipped" => Some(FileStatus::Skipped),
            "deleted" => Some(FileStatus::Deleted),
            _ => None,
        }
    }
}

/// `files.source` 的内部枚举：同步内部据此判断，避免为 "filesystem"/"explicit" 反复分配字符串。
/// 公开的 [`FileRecord::source`] 仍是原样字符串；未知值（例如 Python 版留下的其它取值）原样保留在 `Other` 里。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SourceKind {
    Filesystem,
    Explicit,
    Other(String),
}

impl SourceKind {
    pub fn parse(value: &str) -> Self {
        match value {
            "filesystem" => SourceKind::Filesystem,
            "explicit" => SourceKind::Explicit,
            other => SourceKind::Other(other.to_string()),
        }
    }

    pub fn as_str(&self) -> &str {
        match self {
            SourceKind::Filesystem => "filesystem",
            SourceKind::Explicit => "explicit",
            SourceKind::Other(value) => value,
        }
    }
}

/// Python `BlobStatus`。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BlobStatus {
    Local,
    Uploaded,
    Ready,
    Failed,
}

impl BlobStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            BlobStatus::Local => "local",
            BlobStatus::Uploaded => "uploaded",
            BlobStatus::Ready => "ready",
            BlobStatus::Failed => "failed",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileRecord {
    pub path: String,
    pub blob_name: Option<String>,
    pub status: FileStatus,
    pub content: Option<String>,
    pub size: i64,
    pub mtime_ns: Option<i64>,
    /// "filesystem"（扫描得到）或 "editor"（observe 暂存）。
    pub source: String,
    pub generation: i64,
    pub committed_blob_name: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlobUpload {
    pub path: String,
    pub content: String,
    pub blob_name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct BlobDelta {
    pub checkpoint_id: Option<String>,
    pub added_blobs: Vec<String>,
    pub deleted_blobs: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct UploadPlan {
    pub uploads: Vec<BlobUpload>,
    pub delta: BlobDelta,
    pub skipped_paths: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct UploadResult {
    pub blob_names: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct MissingResult {
    pub unknown_blob_names: Vec<String>,
    pub nonindexed_blob_names: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct BlobStatusResult {
    pub unknown_blob_names: Vec<String>,
    pub nonindexed_blob_names: Vec<String>,
    pub checkpoint_not_found: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CheckpointResult {
    pub new_checkpoint_id: String,
    /// 服务端（Rust 版）在链里登记了、却已不存在的 blob（例如查缺之后、checkpoint 之前被清理掉）。
    /// 客户端补传这些文件即可；旧服务端与 Python 版不返回这个字段（为空）。
    pub missing_blob_names: Vec<String>,
    /// 还有更多需要处理的成员（响应只列了前一部分）：补传并等就绪后再发一次 checkpoint 取下一批。
    pub missing_has_more: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RetrievalResult {
    pub formatted_retrieval: String,
    pub elapsed_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SyncResult {
    pub uploaded_blob_names: Vec<String>,
    pub checkpoint_id: Option<String>,
    pub added_blobs: Vec<String>,
    pub deleted_blobs: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct WorkspaceSnapshot {
    /// 键为工作区相对路径（posix 分隔符）；有序便于输出稳定。
    pub files: BTreeMap<String, FileRecord>,
    pub checkpoint_id: Option<String>,
    pub generation: i64,
}
