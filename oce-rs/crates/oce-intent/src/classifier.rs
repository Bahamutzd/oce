//! 同步便捷入口（对应 Python `query_classifier.py`），全部委托给规则判定。

use crate::resolver::resolve_rules;
use crate::signals::extract_symbols;
use oce_core::intent::QueryIntent;

pub fn classify_query_intent(query: &str) -> QueryIntent {
    resolve_rules(query).intent
}

pub fn extract_code_identifiers(query: &str) -> Vec<String> {
    extract_symbols(query)
}

/// 是否为文件名查询，返回 `(判定, 置信度)`。
pub fn is_filename_query(query: &str) -> (bool, f64) {
    if classify_query_intent(query) == QueryIntent::Path {
        (true, 0.9)
    } else {
        (false, 0.0)
    }
}

/// 是否走路径索引：规则判为 PATH 时为真。
pub fn should_use_path_index(query: &str) -> bool {
    classify_query_intent(query) == QueryIntent::Path
}
