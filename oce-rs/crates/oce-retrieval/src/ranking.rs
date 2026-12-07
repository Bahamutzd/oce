//! 排序先验与符号端点提升（对应 Python `retrieval.py` 里的 `source_priority_factor` 与
//! `_promote_symbol_endpoints`）。

use oce_core::search::SearchHit;
use regex::Regex;

/// 源码优先先验：文档/测试类路径乘性降权，普通源码 1.0。
pub fn source_priority_factor(path: &str) -> f64 {
    let p = path.replace('\\', "/").to_lowercase();
    let name = p.rsplit('/').next().unwrap_or("");
    let stem = name.split('.').next().unwrap_or("");
    let slashed = format!("/{p}");

    // 法律文件最重降权
    if matches!(stem, "license" | "notice" | "copying") {
        return 0.1;
    }
    // 主 README 不降权，多语言 README 降权
    // `README.zh-CN.md` 这类带语言后缀的名字按点分割后 stem 仍是 readme（Python 版漏判），这里一并降权。
    if stem == "readme" {
        return if name.matches('.').count() >= 2 {
            0.2
        } else {
            1.0
        };
    }
    if stem.starts_with("readme") {
        return 0.2;
    }
    if slashed.contains("/docs/") || [".md", ".rst", ".txt"].iter().any(|ext| p.ends_with(ext)) {
        return 0.5;
    }
    if slashed.contains("/tests/")
        || name.starts_with("test_")
        || name == "conftest.py"
        || name.contains(".test.")
        || name.contains(".spec.")
    {
        return 0.6;
    }
    if matches!(
        name,
        "index.ts" | "index.tsx" | "index.js" | "index.jsx" | "types.ts"
    ) {
        return 0.85;
    }
    1.0
}

/// 路径类查询不做源码优先降权：「XX 文件在哪里」中任何文件类型都可能是目标。
pub fn path_query_priority_factor(_path: &str) -> f64 {
    1.0
}

const LOCATION_MARKERS: [&str; 11] = [
    "实现位置",
    "实现文件",
    "源码位置",
    "哪个文件",
    "在哪个文件",
    "在哪里定义",
    "哪里定义",
    "函数在哪",
    "defined",
    "definition",
    "implementation",
];

/// 符号定位类查询里，框架 endpoint 定义稳定排在同名内部实现之前（稳定排序）。
/// 调用方只在意图为 SYMBOL 时调用。
pub fn promote_symbol_endpoints(
    query: &str,
    identifiers: &[String],
    mut hits: Vec<SearchHit>,
) -> Vec<SearchHit> {
    let lowered = query.to_lowercase();
    if identifiers.is_empty() || !LOCATION_MARKERS.iter().any(|m| lowered.contains(m)) {
        return hits;
    }
    let patterns: Vec<Regex> = identifiers
        .iter()
        .filter_map(|identifier| {
            let name = identifier.rsplit("::").next().unwrap_or(identifier);
            let pattern = format!(
                r"(?ms)(?:#\[(?:tauri::command|pytauri::command)[^\]]*\]|@(?:app|router)\.(?:get|post|put|patch|delete)\([^\n]*\))\s*(?:(?:pub|export)(?:\([^)]*\))?\s+)?(?:(?:async|default)\s+)?(?:fn|def|function)\s+{}\b",
                regex::escape(name)
            );
            Regex::new(&pattern).ok()
        })
        .collect();
    hits.sort_by_key(|hit| std::cmp::Reverse(patterns.iter().any(|p| p.is_match(&hit.content))));
    hits
}
