//! 查询信号提取（对应 Python `intent/{patterns,signals}.py`）。
//!
//! 纯函数、无副作用；正则集中在 `patterns`。

use crate::patterns::*;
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

/// 把匹配区间替换为空格，保持**字节偏移**稳定（多字节字符替换为等长空格），换行保留。
fn mask_spans(text: &str, pats: &[&Pat]) -> String {
    let mut current = text.to_owned();
    for pat in pats {
        let spans = pat.spans(&current);
        if spans.is_empty() {
            continue;
        }
        let mut out = String::with_capacity(current.len());
        let mut last = 0;
        for (s, e) in spans {
            out.push_str(&current[last..s]);
            for c in current[s..e].chars() {
                if c == '\n' {
                    out.push('\n');
                } else {
                    for _ in 0..c.len_utf8() {
                        out.push(' ');
                    }
                }
            }
            last = e;
        }
        out.push_str(&current[last..]);
        current = out;
    }
    current
}

fn add_symbol(found: &mut Vec<String>, value: &str) {
    let value = value.trim().trim_matches('`');
    if value.chars().count() > 2
        && !NON_SYMBOL_TERMS.contains(&value)
        && !found.iter().any(|v| v == value)
        && IDENTIFIER_SHAPE.is_match(value)
    {
        found.push(value.to_owned());
    }
}

/// 提取代码标识符，保持出现顺序、去重。
///
/// 顺序很重要：先收集反引号里的标识符并掩掉整个反引号区间，再掩掉路径和文件名，
/// 最后才扫通用标识符形状，否则 `src/module_008.yaml` 里的 `module_008` 会变成假符号。
pub fn extract_symbols(text: &str) -> Vec<String> {
    let raw = text;
    let mut found: Vec<String> = Vec::new();

    // 1. 反引号：显式符号标注。路径、含空白的短语、带连字符的特性 ID 不是符号。
    for caps in BACKTICK.captures_all(raw) {
        let Some(m) = caps.get(1) else { continue };
        let value = m.as_str().trim();
        let suffix = value
            .rsplit_once('.')
            .map(|(_, s)| s.to_lowercase())
            .unwrap_or_default();
        let looks_like_path_or_prose = value.contains('/')
            || value.contains('\\')
            || value.chars().any(char::is_whitespace)
            || value.contains('-')
            || (!suffix.is_empty() && file_extensions().any(|e| e == suffix));
        if !looks_like_path_or_prose {
            add_symbol(&mut found, value);
        }
    }

    // 2. 掩掉反引号区间、路径、文件名，再扫裸标识符。
    let scan = mask_spans(
        raw,
        &[&BACKTICK, &PATH_TOKEN, &FILENAME_TOKEN, &SPECIAL_FILENAME],
    );
    for pat in [&*QUALIFIED_IDENTIFIER, &*SNAKE_IDENTIFIER, &*FUNCTION_CALL] {
        for (s, e) in pat.spans(&scan) {
            let value = &scan[s..e];
            // FUNCTION_CALL 抓到了调用形式，取函数名。
            let value = value.split('(').next().unwrap_or(value);
            add_symbol(&mut found, value);
        }
    }

    // 3. 裸 CamelCase 与产品名歧义，只在有明确符号动作时承认。
    if CAMEL_SYMBOL_CONTEXT.is_match(raw) {
        for (s, e) in CAMEL_IDENTIFIER.spans(&scan) {
            add_symbol(&mut found, &scan[s..e]);
        }
        // 单词类型名（`Provider 的类型定义`）需要紧邻的类型/定义词作证据。
        for caps in TYPE_IDENTIFIER.captures_all(&scan) {
            if let Some(m) = caps.get(1) {
                add_symbol(&mut found, m.as_str());
            }
        }
    }
    found
}

const STRIP_CHARS: &[char] = &[
    ' ', '\t', '，', ',', '。', '；', ';', '、', '？', '?', '\u{3000}',
];

fn strip(s: &str) -> &str {
    s.trim_matches(|c| STRIP_CHARS.contains(&c))
}

/// 只合并连接词后的延续，不抹掉同一句里的其他独立任务。
fn split_connected_tasks(text: &str) -> Vec<String> {
    let outside = mask_spans(text, &[&BACKTICK]);
    let connectors = CONNECTOR.spans(&outside);
    let noun_spans = NOUN_CONJUNCTION.spans(&outside);
    let mut parts: Vec<String> = Vec::new();
    let mut start = 0usize;
    for (index, &(c_start, c_end)) in connectors.iter().enumerate() {
        let right_end = connectors.get(index + 1).map_or(text.len(), |c| c.0);
        // 上一个连接词被跳过后 start 可能落在当前连接词之后，需要防御切片越界。
        if start > c_start || c_end > right_end {
            continue;
        }
        let left = &outside[start..c_start];
        let right = strip(&outside[c_end..right_end]);
        let skip = (CONTRACT_CONTINUATION.match_at(&outside, c_start)
            && REFERENCE_CONTRACT.is_match(left))
            || (FLOW_CONTINUATION.match_at(right, 0)
                && (FLOW.is_match(left)
                    || FLOW_ARROW.is_match(left)
                    || FLOW_CONTINUATION_CONTEXT.is_match(left)))
            || noun_spans
                .iter()
                .any(|&(ns, ne)| ns <= c_start && c_start < ne);
        if skip {
            continue;
        }
        let part = strip(&text[start..c_start]);
        if !part.is_empty() {
            parts.push(part.to_owned());
        }
        start = c_end;
    }
    let tail = strip(&text[start..]);
    if !tail.is_empty() {
        parts.push(tail.to_owned());
    }
    let taskful = parts
        .iter()
        .filter(|p| TASK_VERB.is_match(&mask_spans(p, &[&BACKTICK])))
        .count();
    if taskful >= 2 {
        parts
    } else {
        vec![strip(text).to_owned()]
    }
}

/// 判定与召回拆分共用边界，避免判为 M 却没有子查询。
fn independent_parts(text: &str) -> Vec<String> {
    let mut parts = Vec::new();
    let mut start = 0usize;
    let masked = mask_spans(text, &[&BACKTICK]);
    for (b_start, b_end) in CLAUSE_BOUNDARY.spans(&masked) {
        let segment = text[start..b_start].trim();
        if !segment.is_empty() {
            parts.extend(split_connected_tasks(segment));
        }
        start = b_end;
    }
    let segment = text[start..].trim();
    if !segment.is_empty() {
        parts.extend(split_connected_tasks(segment));
    }
    parts
}

fn clause_count(text: &str) -> usize {
    independent_parts(text).len().max(1)
}

/// 把查询解析为结构事实，是判定表唯一的输入来源。
pub fn extract_signals(query: &str) -> Signals {
    let raw = query;
    let stripped = raw.trim();
    if stripped.is_empty()
        || !stripped
            .chars()
            .any(|c| c.is_alphanumeric() || ('\u{4e00}'..='\u{9fff}').contains(&c))
    {
        return Signals {
            is_empty: true,
            ..Signals::default()
        };
    }
    let symbols = extract_symbols(raw);
    // 语义词只在反引号外匹配：`invoke_handler` 里的 invoke 不该触发 flow。
    let outside = mask_spans(raw, &[&BACKTICK]);
    let filename = FILENAME_TOKEN.is_match(raw) || SPECIAL_FILENAME.is_match(raw);
    let path_shape = PATH_TOKEN.is_match(raw);
    let count = clause_count(raw);
    Signals {
        is_empty: false,
        has_symbol: !symbols.is_empty(),
        symbols,
        has_path: filename || path_shape || PATH_REQUEST.is_match(&outside),
        has_filename: filename,
        has_flow: FLOW.is_match(&outside) || FLOW_ARROW.is_match(&outside),
        has_reference: REFERENCE_CONTRACT.is_match(&outside),
        has_usage: USAGE_SITE.is_match(&outside),
        has_definition: DEFINITION.is_match(&outside),
        has_overview: OVERVIEW.is_match(&outside),
        has_feature: FEATURE.is_match(&outside),
        has_independent_clauses: count >= 2,
        clause_count: count,
    }
}

/// 按标点与连接词拆出独立子查询；非复合查询原样返回（仅 COMPOUND 意图使用）。
pub fn split_independent_clauses(query: &str) -> Vec<String> {
    let parts = independent_parts(query);
    if parts.len() >= 2 {
        parts
    } else {
        vec![query.to_owned()]
    }
}
