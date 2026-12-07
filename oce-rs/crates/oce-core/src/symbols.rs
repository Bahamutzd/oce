//! 代码标识符出现位置（对应 Python `infrastructure/persistence/symbol_extractor.py` 的输出与
//! `symbol_occurrences` 表）。由 `oce-chunk` 提取、`oce-store` 持久化、精确检索召回。

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum SymbolKind {
    /// 路由/命令注册点（`@app.get`、`#[tauri::command]` …）；优先级最高。
    Endpoint,
    /// 定义/声明（`def`、`class`、`fn`、`struct` …）。
    Definition,
}

impl SymbolKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Endpoint => "endpoint",
            Self::Definition => "definition",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "endpoint" => Some(Self::Endpoint),
            "definition" => Some(Self::Definition),
            _ => None,
        }
    }
}

/// 一个 chunk 内的一个标识符。`start_line/end_line` 记录所在 chunk 的行区间。
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SymbolOccurrence {
    pub identifier: String,
    pub kind: SymbolKind,
    pub start_line: u32,
    pub end_line: u32,
}
