//! 内存 BM25 倒排索引（BM25F 简化版：路径词项以更高权重并入同一文档的词频）。
//!
//! 文档粒度 = 一条 `blob_chunks` 记录（同一段内容出现在不同文件是不同文档，路径词项各不相同）。
//! 打分只遍历查询词项的 posting，毫秒级；范围（scope）用 blob 位图过滤。

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use oce_core::search::SearchHit;

use crate::tokenizer::{query_terms, tokenize};

const K1: f64 = 1.2;
const B: f64 = 0.75;
/// 路径词项在词频里的权重：文件名/目录名命中比正文里出现一次更能说明「这就是那个文件」。
const PATH_WEIGHT: f64 = 3.0;

/// 一段内容（按 `content_hash` 去重）分词后的词频，可被多个文档复用。
#[derive(Debug)]
pub struct ChunkTerms {
    pub content: Arc<str>,
    pub len: u32,
    pub tf: Vec<(String, u32)>,
}

impl ChunkTerms {
    pub fn from_text(content: &str) -> Self {
        let tokens = tokenize(content);
        let len = u32::try_from(tokens.len()).unwrap_or(u32::MAX);
        let mut counts: HashMap<String, u32> = HashMap::new();
        for token in tokens {
            *counts.entry(token).or_insert(0) += 1;
        }
        Self {
            content: Arc::from(content),
            len,
            tf: counts.into_iter().collect(),
        }
    }
}

/// 建索引的输入：一条 blob-chunk 记录。
#[derive(Debug, Clone)]
pub struct LexicalDocInput {
    pub blob_name: String,
    pub path: String,
    pub content_hash: String,
    pub start_line: u32,
    pub end_line: u32,
    pub terms: Arc<ChunkTerms>,
}

struct DocMeta {
    blob_id: u32,
    path: String,
    content_hash: String,
    start_line: u32,
    end_line: u32,
    content: Arc<str>,
}

pub struct LexicalIndex {
    docs: Vec<DocMeta>,
    doc_len: Vec<f32>,
    avg_len: f64,
    postings: HashMap<String, Vec<(u32, f32)>>,
    blob_ids: HashMap<String, u32>,
    blob_names: Vec<String>,
}

impl LexicalIndex {
    pub fn empty() -> Self {
        Self::build(Vec::new())
    }

    pub fn build(inputs: Vec<LexicalDocInput>) -> Self {
        let mut docs = Vec::with_capacity(inputs.len());
        let mut doc_len = Vec::with_capacity(inputs.len());
        let mut postings: HashMap<String, Vec<(u32, f32)>> = HashMap::new();
        let mut blob_ids: HashMap<String, u32> = HashMap::new();
        let mut blob_names: Vec<String> = Vec::new();
        // 同一个 blob 的所有 chunk 共用路径词频，只分词一次。
        let mut path_tf: HashMap<String, Arc<Vec<(String, u32)>>> = HashMap::new();
        let mut total_len = 0f64;

        for (doc_idx, input) in inputs.into_iter().enumerate() {
            let doc_id = u32::try_from(doc_idx).unwrap_or(u32::MAX);
            let blob_id = match blob_ids.get(&input.blob_name) {
                Some(id) => *id,
                None => {
                    let id = u32::try_from(blob_names.len()).unwrap_or(u32::MAX);
                    blob_ids.insert(input.blob_name.clone(), id);
                    blob_names.push(input.blob_name.clone());
                    id
                }
            };
            let path_terms = path_tf
                .entry(input.blob_name.clone())
                .or_insert_with(|| {
                    let mut counts: HashMap<String, u32> = HashMap::new();
                    for token in tokenize(&input.path) {
                        *counts.entry(token).or_insert(0) += 1;
                    }
                    Arc::new(counts.into_iter().collect())
                })
                .clone();

            let mut merged: HashMap<&str, f64> = HashMap::new();
            for (term, tf) in &input.terms.tf {
                *merged.entry(term.as_str()).or_insert(0.0) += f64::from(*tf);
            }
            for (term, tf) in path_terms.iter() {
                *merged.entry(term.as_str()).or_insert(0.0) += PATH_WEIGHT * f64::from(*tf);
            }
            for (term, tf) in merged {
                let list = match postings.get_mut(term) {
                    Some(list) => list,
                    None => postings.entry(term.to_owned()).or_default(),
                };
                list.push((doc_id, tf as f32));
            }

            let len = f64::from(input.terms.len)
                + path_terms.iter().map(|(_, c)| f64::from(*c)).sum::<f64>();
            total_len += len;
            doc_len.push(len as f32);
            docs.push(DocMeta {
                blob_id,
                path: input.path,
                content_hash: input.content_hash,
                start_line: input.start_line,
                end_line: input.end_line,
                content: input.terms.content.clone(),
            });
        }
        let avg_len = if docs.is_empty() {
            1.0
        } else {
            (total_len / docs.len() as f64).max(1.0)
        };
        Self {
            docs,
            doc_len,
            avg_len,
            postings,
            blob_ids,
            blob_names,
        }
    }

    pub fn len(&self) -> usize {
        self.docs.len()
    }

    pub fn is_empty(&self) -> bool {
        self.docs.is_empty()
    }

    /// BM25 召回：只在 `allowed_blob_names` 内的文档里打分，按分数降序返回前 `top_k` 个命中。
    pub fn search(
        &self,
        query: &str,
        allowed_blob_names: &[String],
        top_k: usize,
    ) -> Vec<SearchHit> {
        let terms = query_terms(query);
        if terms.is_empty() || self.docs.is_empty() || top_k == 0 {
            return Vec::new();
        }
        let mut allowed = vec![false; self.blob_names.len()];
        for name in allowed_blob_names {
            if let Some(id) = self.blob_ids.get(name) {
                allowed[*id as usize] = true;
            }
        }
        let n = self.docs.len() as f64;
        let mut scores: HashMap<u32, f64> = HashMap::new();
        let mut seen: HashSet<&str> = HashSet::new();
        for term in &terms {
            if !seen.insert(term.as_str()) {
                continue;
            }
            let Some(list) = self.postings.get(term) else {
                continue;
            };
            let df = list.len() as f64;
            let idf = ((n - df + 0.5) / (df + 0.5) + 1.0).ln();
            for &(doc_id, tf) in list {
                let doc = &self.docs[doc_id as usize];
                if !allowed[doc.blob_id as usize] {
                    continue;
                }
                let tf = f64::from(tf);
                let norm =
                    K1 * (1.0 - B + B * f64::from(self.doc_len[doc_id as usize]) / self.avg_len);
                *scores.entry(doc_id).or_insert(0.0) += idf * tf * (K1 + 1.0) / (tf + norm);
            }
        }
        let mut ranked: Vec<(u32, f64)> = scores.into_iter().collect();
        // 同分按文档序，保证结果可复现。
        ranked.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
        ranked.truncate(top_k);
        ranked
            .into_iter()
            .map(|(doc_id, score)| {
                let doc = &self.docs[doc_id as usize];
                SearchHit {
                    blob_name: self.blob_names[doc.blob_id as usize].clone(),
                    path: doc.path.clone(),
                    content: doc.content.to_string(),
                    score,
                    content_hash: doc.content_hash.clone(),
                    start_line: doc.start_line,
                    end_line: doc.end_line,
                }
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn doc(blob: &str, path: &str, content: &str) -> LexicalDocInput {
        LexicalDocInput {
            blob_name: blob.into(),
            path: path.into(),
            content_hash: format!("h-{blob}"),
            start_line: 1,
            end_line: 10,
            terms: Arc::new(ChunkTerms::from_text(content)),
        }
    }

    fn names(hits: &[SearchHit]) -> Vec<&str> {
        hits.iter().map(|h| h.blob_name.as_str()).collect()
    }

    #[test]
    fn ranks_by_rare_term_and_respects_scope() {
        let index = LexicalIndex::build(vec![
            doc("a", "src/a.py", "def handle_request(): pass"),
            doc(
                "b",
                "src/b.py",
                "def handle_signal(): pass # signal handler",
            ),
            doc("c", "src/c.py", "def other(): pass"),
        ]);
        let all: Vec<String> = ["a", "b", "c"].map(String::from).to_vec();
        assert_eq!(names(&index.search("signal handler", &all, 5)), vec!["b"]);
        let only_a = vec!["a".to_owned()];
        assert!(index.search("signal", &only_a, 5).is_empty());
    }

    #[test]
    fn path_terms_match_file_names() {
        let index = LexicalIndex::build(vec![
            doc("a", "pyproject.toml", "[project]\nname = \"x\""),
            doc("b", "src/app.py", "def run(): pass"),
        ]);
        let all: Vec<String> = ["a", "b"].map(String::from).to_vec();
        assert_eq!(names(&index.search("pyproject.toml", &all, 5)), vec!["a"]);
    }

    #[test]
    fn identifier_variants_match() {
        let index = LexicalIndex::build(vec![doc("a", "x.py", "class JSONProvider: ...")]);
        let all = vec!["a".to_owned()];
        assert_eq!(index.search("json_provider", &all, 5).len(), 1);
    }
}
