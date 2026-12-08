//! 启发式查询规划（对应 Python `query_planner.py`）：保留完整请求，只追加显式的句级子查询。

use once_cell::sync::Lazy;
use regex::Regex;

static BOUNDARY: Lazy<Regex> =
    Lazy::new(|| Regex::new(r"(?:\r?\n+|[!?;。！？；]+|\.(?:\s|$))").expect("valid regex"));
static BULLET: Lazy<Regex> =
    Lazy::new(|| Regex::new(r"^\s*(?:[-*+]\s+|\d+[.)]\s*)").expect("valid regex"));

#[derive(Debug, Clone)]
pub struct HeuristicQueryPlanner {
    pub max_queries: usize,
    pub min_facet_chars: usize,
}

impl Default for HeuristicQueryPlanner {
    fn default() -> Self {
        Self {
            max_queries: 4,
            min_facet_chars: 8,
        }
    }
}

impl HeuristicQueryPlanner {
    pub fn new(max_queries: usize, min_facet_chars: usize) -> Self {
        Self {
            max_queries: max_queries.max(1),
            min_facet_chars: min_facet_chars.max(1),
        }
    }

    /// 返回 `[完整查询, 子查询...]`；子查询少于 2 个时只返回完整查询。
    pub fn plan(&self, query: &str) -> Vec<String> {
        let normalized = normalize(query);
        if normalized.is_empty() {
            return Vec::new();
        }
        if self.max_queries == 1 {
            return vec![normalized];
        }
        let mut seen = vec![normalized.to_lowercase()];
        let mut facets = Vec::new();
        for raw in BOUNDARY.split(query) {
            let facet = normalize(&BULLET.replace(raw, ""));
            let key = facet.to_lowercase();
            if facet.chars().count() < self.min_facet_chars || seen.contains(&key) {
                continue;
            }
            seen.push(key);
            facets.push(facet);
        }
        if facets.len() < 2 {
            return vec![normalized];
        }
        facets.truncate(self.max_queries - 1);
        let mut out = vec![normalized];
        out.extend(facets);
        out
    }
}

fn normalize(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn single_sentence_returns_only_full_query() {
        let planner = HeuristicQueryPlanner::default();
        assert_eq!(
            planner.plan("  where is   the config loader  "),
            vec!["where is the config loader"]
        );
        assert!(planner.plan("   ").is_empty());
    }

    #[test]
    fn multi_sentence_adds_facets() {
        let planner = HeuristicQueryPlanner::new(3, 8);
        let plan =
            planner.plan("How is auth handled? Where are sessions stored? Who renders templates?");
        assert_eq!(plan.len(), 3);
        assert_eq!(plan[1], "How is auth handled");
        assert_eq!(plan[2], "Where are sessions stored");
    }
}
