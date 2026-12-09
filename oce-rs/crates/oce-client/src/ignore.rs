//! 对应 Python `ignore.py`：内置默认规则 < 运行时规则（`--ignore`/`OCE_IGNORE`）< `.gitignore` < `.oceignore`
//! 的分层忽略（根目录与各子目录的规则文件都生效）。
//!
//! 骨架（client-core 实现）：`LayeredIgnoreMatcher::{new, ignores}` 的签名是与 client-mcp 的约定。

use std::path::Path;

/// Python `LayeredIgnoreMatcher`。构造时遍历目录树收集规则文件（较慢，调用方应缓存）。
pub struct LayeredIgnoreMatcher {
    _private: (),
}

impl LayeredIgnoreMatcher {
    pub fn new(root: &Path, runtime_patterns: &[String]) -> Self {
        let _ = (root, runtime_patterns);
        unimplemented!("client-core")
    }

    /// `path` 为工作区相对路径（posix 分隔符）。
    pub fn ignores(&self, path: &str, is_dir: bool) -> bool {
        let _ = (path, is_dir);
        unimplemented!("client-core")
    }
}
