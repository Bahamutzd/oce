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
