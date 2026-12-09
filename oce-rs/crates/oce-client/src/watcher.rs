//! 对应 Python `watcher.py`：后台线程监听工作区，按防抖窗口批量回调变更路径
//! （忽略 `.git`、`.oce-client` 内部目录）。
//!
//! 骨架（client-core 实现）：`WatchHandle::{new, stop, join}` 的签名是与 client-mcp 的约定。

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::error::ClientResult;

/// 变更回调：参数为一个防抖窗口内的绝对路径集合。
pub type ChangeCallback = Box<dyn Fn(HashSet<PathBuf>) + Send + Sync + 'static>;

/// Python `WatchHandle`。
pub struct WatchHandle {
    _private: (),
}

impl WatchHandle {
    pub fn new(root: &Path, callback: ChangeCallback, debounce_ms: u64) -> ClientResult<Self> {
        let _ = (root, callback, debounce_ms);
        unimplemented!("client-core")
    }

    pub fn stop(&self) {
        unimplemented!("client-core")
    }

    pub fn join(&mut self, timeout: Option<Duration>) {
        let _ = timeout;
        unimplemented!("client-core")
    }
}
