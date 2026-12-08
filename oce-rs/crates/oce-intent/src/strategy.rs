//! 意图 -> 检索策略（对应 Python `retrieval_strategy.py`）。任意两个意图的策略必须不同。

use oce_core::intent::QueryIntent;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetrievalStrategy {
    pub enable_path_index: bool,
    pub enable_query_rewrite: bool,
    pub enable_llm_rerank: bool,
    /// 提升定义位置权重
    pub boost_definitions: bool,
    /// 提升文档权重
    pub boost_docs: bool,
    pub max_chunks_per_path: usize,
    /// 按独立子句拆成多路召回（只有 COMPOUND 需要）
    pub split_clauses: bool,
    /// 广度优先：引用点查询要跨文件铺开
    pub prefer_breadth: bool,
}

const BASE: RetrievalStrategy = RetrievalStrategy {
    enable_path_index: false,
    enable_query_rewrite: false,
    enable_llm_rerank: false,
    boost_definitions: false,
    boost_docs: false,
    max_chunks_per_path: 3,
    split_clauses: false,
    prefer_breadth: false,
};

pub fn get_strategy(intent: QueryIntent) -> RetrievalStrategy {
    match intent {
        // S：符号定义。定义位置加权，块数少而精。
        QueryIntent::Symbol => RetrievalStrategy {
            enable_query_rewrite: true,
            enable_llm_rerank: true,
            boost_definitions: true,
            max_chunks_per_path: 2,
            ..BASE
        },
        // C：调用链。不改写，保留方向与边界信息。
        QueryIntent::CallChain => RetrievalStrategy {
            enable_llm_rerank: true,
            ..BASE
        },
        // R：API 契约。签名与调用示例，位置权威且少量。
        QueryIntent::Reference => RetrievalStrategy {
            enable_query_rewrite: true,
            enable_llm_rerank: true,
            max_chunks_per_path: 2,
            ..BASE
        },
        // U：引用点。跨文件铺开，不做定义加权，块数放宽。
        QueryIntent::Usage => RetrievalStrategy {
            enable_query_rewrite: true,
            max_chunks_per_path: 5,
            prefer_breadth: true,
            ..BASE
        },
        // P：文件路径。路径索引负责召回。
        QueryIntent::Path => RetrievalStrategy {
            enable_path_index: true,
            enable_query_rewrite: true,
            enable_llm_rerank: true,
            max_chunks_per_path: 2,
            ..BASE
        },
        // F：功能实现。
        QueryIntent::Feature => RetrievalStrategy {
            enable_query_rewrite: true,
            enable_llm_rerank: true,
            ..BASE
        },
        // O：架构概览。提升文档权重，不改写。
        QueryIntent::Overview => RetrievalStrategy {
            enable_llm_rerank: true,
            boost_docs: true,
            ..BASE
        },
        // M：复合查询。按独立子句拆成多路召回。
        QueryIntent::Compound => RetrievalStrategy {
            enable_query_rewrite: true,
            enable_llm_rerank: true,
            split_clauses: true,
            ..BASE
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use oce_core::intent::LABELS;

    #[test]
    fn every_intent_has_a_distinct_strategy() {
        for (i, a) in LABELS.iter().enumerate() {
            for b in &LABELS[i + 1..] {
                assert_ne!(get_strategy(*a), get_strategy(*b), "{a:?} vs {b:?}");
            }
        }
    }
}
