//! 查询信号提取（对应 Python `intent/{patterns,signals}.py`）。
//!
//! TODO(intent agent)：按 Python 版的正则与掩码逻辑实现；当前为占位实现，仅保证编译。

use serde::Serialize;

/// 从查询中确定性提取的结构事实；可整体序列化进审计记录。
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Signals {
    pub is_empty: bool,
    /// 具体代码符号（已掩掉路径与文件名后提取）
    pub has_symbol: bool,
    pub symbols: Vec<String>,
    /// 显式的文件/目录/路径事实或定位请求
    pub has_path: bool,
    pub has_filename: bool,
    /// 多步调用/执行路径
    pub has_flow: bool,
    /// API 契约语义（签名、参数、调用示例）-> R
    pub has_reference: bool,
    /// 引用点/调用点 -> U
    pub has_usage: bool,
    /// 定义/声明/源码位置 -> S
    pub has_definition: bool,
    /// 系统级设计语义 -> O
    pub has_overview: bool,
    /// 功能/行为/业务规则 -> F
    pub has_feature: bool,
    /// 多个独立检索目标 -> M
    pub has_independent_clauses: bool,
    pub clause_count: usize,
}

impl Default for Signals {
    fn default() -> Self {
        Self {
            is_empty: false,
            has_symbol: false,
            symbols: Vec::new(),
            has_path: false,
            has_filename: false,
            has_flow: false,
            has_reference: false,
            has_usage: false,
            has_definition: false,
            has_overview: false,
            has_feature: false,
            has_independent_clauses: false,
            clause_count: 1,
        }
    }
}

pub fn extract_signals(query: &str) -> Signals {
    Signals { is_empty: query.trim().is_empty(), ..Signals::default() }
}

/// 提取代码标识符，保持出现顺序、去重。
pub fn extract_symbols(_text: &str) -> Vec<String> {
    Vec::new()
}

/// 按独立子句拆分（仅 COMPOUND 意图使用）；不可拆时返回 `[query]`。
pub fn split_independent_clauses(query: &str) -> Vec<String> {
    vec![query.to_owned()]
}
