//! 对应 Python `context.py`：工作区清单对账、同步规划、上传、checkpoint 与检索。
//!
//! 骨架（client-core 实现）：`WorkspaceContext::{sync, sync_paths, retrieve}` 的签名是与 client-mcp 的约定。

use std::path::PathBuf;

use crate::error::ClientResult;
use crate::models::{RetrievalResult, SyncResult};

/// Python `retrieve(scope=...)` 的取值。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RetrievalScope {
    #[default]
    Workspace,
    WorkingSet,
}

/// Python `WorkspaceContext`。
pub struct WorkspaceContext {
    _private: (),
}

impl WorkspaceContext {
    /// 全量对账后同步（Python `sync`）。
    pub fn sync(&mut self) -> ClientResult<SyncResult> {
        unimplemented!("client-core")
    }

    /// 只对账给定的变更路径后同步（Python `sync_paths`；路径为绝对路径或相对工作区根的路径）。
    pub fn sync_paths(&mut self, changed_paths: &[PathBuf]) -> ClientResult<SyncResult> {
        let _ = changed_paths;
        unimplemented!("client-core")
    }

    /// Python `retrieve(query, scope=...)`。
    pub fn retrieve(&mut self, query: &str, scope: RetrievalScope) -> ClientResult<RetrievalResult> {
        let _ = (query, scope);
        unimplemented!("client-core")
    }
}
