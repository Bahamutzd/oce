//! 检索命中与路径检索结果（对应 Python `domain/services/{search,path_search}.py`）。

#[derive(Debug, Clone, PartialEq)]
pub struct SearchHit {
    pub blob_name: String,
    pub path: String,
    pub content: String,
    pub score: f64,
    pub content_hash: String,
    pub start_line: u32,
    pub end_line: u32,
}

impl SearchHit {
    /// 标识同一处源码出现位置；无 content_hash 的旧命中退化为用 content 区分。
    pub fn key(&self) -> (&str, &str, u32, u32, &str) {
        let discriminator = if self.content_hash.is_empty() {
            &self.content
        } else {
            &self.content_hash
        };
        (
            &self.blob_name,
            &self.path,
            self.start_line,
            self.end_line,
            discriminator,
        )
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct PathSearchResult {
    pub path: String,
    pub blob_name: String,
    pub score: f64,
}

/// 标识符「出现位置」召回的查询词（见 [`crate::ports::IdentSearchStore`]）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdentTerm {
    /// 标识符原文；注解保留 `@` 前缀（`@CestcIgnore`）。
    pub text: String,
    /// 低置信线索（中文问句里首字母大写的单个库名：`Feign`、`Camunda`）：降权、不参与保底。
    pub weak: bool,
}

impl IdentTerm {
    pub fn strong(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            weak: false,
        }
    }

    pub fn weak(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            weak: true,
        }
    }
}

/// 标识符出现位置召回的结果。
#[derive(Debug, Clone, Default)]
pub struct IdentRecall {
    /// 已按相关度降序排好的命中。
    pub hits: Vec<SearchHit>,
    /// 按各标识符在 scope 内的选择性（命中文件占比，类似 IDF）得出的 RRF 权重折扣，(0, 1]；
    /// 常见词（`Feign` 命中数百个文件）折扣大，稀有词为 1。没有命中时为 0。
    pub weight_scale: f64,
    /// 参与保底的标识符（小写、不含 `@`）：强且选择性足够的；低置信线索、常见词不保底。
    pub reserve: Vec<String>,
    /// 最终选择阶段要「保底」入选的 chunk（已带正文）：来自本通道自己的排序（定义/处理用法优先），
    /// 对每个强且选择性足够的标识符取前 1–2 个（同一文件只取 1 个），多标识符按标识符轮流排列。
    /// 不依赖 rerank 的幸存者——它们常被与完整问题比对得分低而截掉。
    pub reserved_hits: Vec<SearchHit>,
    /// 通道被触发却没能给出召回（索引未就绪/超时/读取失败）时的原因；上层据此在输出最前面明确提示，
    /// 并写进检索审计。`None` 表示通道正常（命中为空也是正常）。
    pub index_pending: Option<String>,
}
