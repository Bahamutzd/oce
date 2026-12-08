//! 从 chunk 内容提取标识符（对应 Python `infrastructure/persistence/symbol_extractor.py`）。
//!
//! 多语言正则：ENDPOINT（tauri command、FastAPI/Flask、NestJS 装饰器）与 DEFINITION（函数/类/结构体等）。

use oce_core::symbols::{SymbolKind, SymbolOccurrence};
use once_cell::sync::Lazy;
use regex::Regex;

/// 词边界一律用 ASCII 版 `(?-u:\b)`：Unicode 版 `\b` 会让 regex 的 DFA 在遇到任何非 ASCII 字节（中文注释、
/// 字符串里的 emoji）时放弃，整段退回逐位置回溯的慢路径（剖析里占索引 CPU 近 9%）。标识符本身只含 ASCII，
/// 唯一的行为差别是「标识符后紧跟非 ASCII 字母」这种几乎不存在的写法。
fn compile(patterns: &[&str]) -> Vec<Regex> {
    // 固定模式；某项编译失败只丢弃该项，不 panic。
    patterns.iter().filter_map(|p| Regex::new(p).ok()).collect()
}

static ENDPOINT_PATTERNS: Lazy<Vec<Regex>> = Lazy::new(|| {
    compile(&[
        // Tauri command
        r"(?ms)#\[(?:tauri::command|pytauri::command)[^\]]*\]\s*(?:pub(?:\([^)]*\))?\s+)?(?:async\s+)?fn\s+([A-Za-z_][A-Za-z0-9_]*)(?-u:\b)",
        // Python FastAPI/Flask
        r"(?m)@(?:app|router)\.(?:get|post|put|patch|delete|websocket)\([^\n]*\)\s*(?:async\s+)?def\s+([A-Za-z_][A-Za-z0-9_]*)(?-u:\b)",
        // TypeScript/JavaScript 装饰器（Express/NestJS）
        r"(?m)@(?:Get|Post|Put|Patch|Delete|Controller)\([^\n]*\)\s*(?:async\s+)?(?:function\s+)?([A-Za-z_$][A-Za-z0-9_$]*)(?-u:\b)",
    ])
});

static DEFINITION_PATTERNS: Lazy<Vec<Regex>> = Lazy::new(|| {
    compile(&[
        // Rust
        r"(?m)^\s*(?:pub(?:\([^)]*\))?\s+)?(?:async\s+)?(?:fn|struct|enum|trait|type|const|static)\s+([A-Za-z_][A-Za-z0-9_]*)(?-u:\b)",
        // Python
        r"(?m)^\s*(?:async\s+)?(?:def|class)\s+([A-Za-z_][A-Za-z0-9_]*)(?-u:\b)",
        // TypeScript/JavaScript
        r"(?m)^\s*(?:export\s+)?(?:default\s+)?(?:async\s+)?(?:function|class|interface|type|enum)\s+([A-Za-z_$][A-Za-z0-9_$]*)(?-u:\b)",
        r"(?m)^\s*(?:export\s+)?(?:const|let|var)\s+([A-Za-z_$][A-Za-z0-9_$]*)\s*=",
    ])
});

/// 提取 chunk 内的标识符，按 `(identifier, kind)` 去重；已是 endpoint 的名字不再记 definition。
pub fn extract_symbols(content: &str, start_line: u32, end_line: u32) -> Vec<SymbolOccurrence> {
    let mut symbols: Vec<SymbolOccurrence> = Vec::new();
    let has = |symbols: &[SymbolOccurrence], id: &str, kind: SymbolKind| {
        symbols.iter().any(|s| s.kind == kind && s.identifier == id)
    };

    for re in ENDPOINT_PATTERNS.iter() {
        for caps in re.captures_iter(content) {
            let Some(id) = caps.get(1).map(|m| m.as_str()) else {
                continue;
            };
            if id.chars().count() >= 2 && !has(&symbols, id, SymbolKind::Endpoint) {
                symbols.push(SymbolOccurrence {
                    identifier: id.to_string(),
                    kind: SymbolKind::Endpoint,
                    start_line,
                    end_line,
                });
            }
        }
    }
    for re in DEFINITION_PATTERNS.iter() {
        for caps in re.captures_iter(content) {
            let Some(id) = caps.get(1).map(|m| m.as_str()) else {
                continue;
            };
            if id.chars().count() >= 2
                && !has(&symbols, id, SymbolKind::Endpoint)
                && !has(&symbols, id, SymbolKind::Definition)
            {
                symbols.push(SymbolOccurrence {
                    identifier: id.to_string(),
                    kind: SymbolKind::Definition,
                    start_line,
                    end_line,
                });
            }
        }
    }
    symbols
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ids(symbols: &[SymbolOccurrence], kind: SymbolKind) -> Vec<&str> {
        symbols
            .iter()
            .filter(|s| s.kind == kind)
            .map(|s| s.identifier.as_str())
            .collect()
    }

    #[test]
    fn tauri_endpoint_不重复记为定义() {
        let src = "#[tauri::command]\npub async fn delete_profile(id: u32) {}\n\nstruct Profile {}\nfn helper() {}\n";
        let s = extract_symbols(src, 3, 9);
        assert_eq!(ids(&s, SymbolKind::Endpoint), vec!["delete_profile"]);
        assert_eq!(ids(&s, SymbolKind::Definition), vec!["Profile", "helper"]);
        assert!(s.iter().all(|x| x.start_line == 3 && x.end_line == 9));
    }

    #[test]
    fn python_fastapi() {
        let src = "@router.get(\"/x\")\nasync def list_x():\n    pass\n\nclass Foo:\n    def bar(self): ...\n";
        let s = extract_symbols(src, 1, 6);
        assert_eq!(ids(&s, SymbolKind::Endpoint), vec!["list_x"]);
        assert_eq!(ids(&s, SymbolKind::Definition), vec!["Foo", "bar"]);
    }

    #[test]
    fn ts_定义与_const() {
        let src = "export interface User {}\nexport const handler = () => {}\nexport default async function main() {}\nlet a = 1\n";
        let s = extract_symbols(src, 1, 4);
        assert_eq!(
            ids(&s, SymbolKind::Definition),
            vec!["User", "main", "handler"]
        );
    }

    #[test]
    fn 含非_ascii_内容照常提取() {
        let src = "// 中文注释 🚀\nfn 处理() {}\npub struct Config {}\nclass Foo:\n    def bar(self): ...\n";
        let s = extract_symbols(src, 1, 5);
        assert_eq!(
            ids(&s, SymbolKind::Definition),
            vec!["Config", "Foo", "bar"]
        );
    }

    #[test]
    fn nest_装饰器() {
        let s = extract_symbols("@Get('/a')\nasync findAll() {}\n", 1, 2);
        assert_eq!(ids(&s, SymbolKind::Endpoint), vec!["findAll"]);
    }
}
