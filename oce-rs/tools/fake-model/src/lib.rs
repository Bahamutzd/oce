//! 确定性的 OpenAI 兼容模型服务替身。
//!
//! 契约测试与性能基线需要零外部依赖、可复现的模型端点。向量用特征哈希（标识符子词 +
//! CJK 单字/二元组）生成：检索结果具备词面相关性而非随机噪声，评测分数因此能在
//! Python 与 Rust 两版之间横向比较；但它不代表真实嵌入模型的语义质量。

use serde::Deserialize;
use serde_json::{Value, json};

/// rerank 打分用的内部向量维度；比默认嵌入维度大，减少哈希碰撞对排序的干扰。
const RERANK_DIM: usize = 4096;

#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub enum EmbeddingInput {
    One(String),
    Many(Vec<String>),
}

#[derive(Debug, Deserialize)]
pub struct EmbeddingRequest {
    pub model: String,
    pub input: EmbeddingInput,
    pub dimensions: Option<usize>,
}

#[derive(Debug, Deserialize)]
pub struct RerankRequest {
    pub model: String,
    pub query: String,
    pub documents: Vec<String>,
    pub top_n: Option<usize>,
}

#[derive(Debug, Deserialize)]
pub struct ChatRequest {
    pub model: String,
    #[serde(default)]
    pub messages: Vec<Value>,
}

/// `/v1/embeddings` 响应体（OpenAI 格式，openai SDK 要求 `usage` 两个字段都在）。
pub fn embeddings_response(req: EmbeddingRequest, default_dim: usize) -> Result<Value, String> {
    let dim = req.dimensions.unwrap_or(default_dim);
    if dim == 0 {
        return Err("dimensions must be positive".to_owned());
    }
    let inputs = match req.input {
        EmbeddingInput::One(text) => vec![text],
        EmbeddingInput::Many(texts) => texts,
    };
    let tokens: usize = inputs.iter().map(|text| estimate_tokens(text)).sum();
    let data: Vec<Value> = inputs
        .iter()
        .enumerate()
        .map(|(index, text)| json!({"object": "embedding", "index": index, "embedding": embed(text, dim)}))
        .collect();
    Ok(json!({
        "object": "list",
        "data": data,
        "model": req.model,
        "usage": {"prompt_tokens": tokens, "total_tokens": tokens},
    }))
}

/// `/v1/rerank` 响应体（Jina/Cohere 风格）：按余弦相似度降序，同分保持输入顺序。
pub fn rerank_response(req: RerankRequest) -> Value {
    let query = embed(&req.query, RERANK_DIM);
    let mut scored: Vec<(usize, f32)> = req
        .documents
        .iter()
        .enumerate()
        .map(|(index, doc)| (index, dot(&query, &embed(doc, RERANK_DIM)).clamp(0.0, 1.0)))
        .collect();
    scored.sort_by(|a, b| b.1.total_cmp(&a.1));
    scored.truncate(req.top_n.unwrap_or(scored.len()));
    let tokens = estimate_tokens(&req.query)
        + req
            .documents
            .iter()
            .map(|doc| estimate_tokens(doc))
            .sum::<usize>();
    json!({
        "model": req.model,
        "results": scored
            .iter()
            .map(|(index, score)| json!({"index": index, "relevance_score": score}))
            .collect::<Vec<_>>(),
        "meta": {"tokens": {"input_tokens": tokens}},
    })
}

/// `/v1/chat/completions` 响应体：内容恒为空串。
///
/// 下游 LLM 重排/查询改写在空回复时回落原顺序/不改写，结果保持确定。
pub fn chat_response(req: ChatRequest) -> Value {
    let prompt_tokens: usize = req
        .messages
        .iter()
        .filter_map(|message| message.get("content").and_then(Value::as_str))
        .map(estimate_tokens)
        .sum();
    json!({
        "id": "chatcmpl-fake",
        "object": "chat.completion",
        "created": 0,
        "model": req.model,
        "choices": [{
            "index": 0,
            "message": {"role": "assistant", "content": ""},
            "finish_reason": "stop",
        }],
        "usage": {"prompt_tokens": prompt_tokens, "completion_tokens": 0, "total_tokens": prompt_tokens},
    })
}

/// 特征哈希向量（L2 归一化）。无任何特征时返回首维为 1 的单位向量，避免 COSINE 遇到零向量。
pub fn embed(text: &str, dim: usize) -> Vec<f32> {
    let mut vector = vec![0.0f32; dim];
    for_each_feature(text, |feature| {
        let hash = fnv1a(feature.as_bytes());
        let slot = (hash % dim as u64) as usize;
        vector[slot] += if hash >> 63 == 0 { 1.0 } else { -1.0 };
    });
    let norm = dot(&vector, &vector).sqrt();
    if norm == 0.0 {
        vector[0] = 1.0;
    } else {
        vector.iter_mut().for_each(|x| *x /= norm);
    }
    vector
}

fn dot(a: &[f32], b: &[f32]) -> f32 {
    a.iter().zip(b).map(|(x, y)| x * y).sum()
}

/// 逐个产出特征：拉丁词整体（小写）+ 驼峰/数字边界子词；CJK 字符的单字与相邻二元组。
fn for_each_feature(text: &str, mut emit: impl FnMut(&str)) {
    let mut word = String::new();
    let mut prev_cjk: Option<char> = None;
    for c in text.chars().chain(std::iter::once(' ')) {
        if is_cjk(c) {
            flush_word(&mut word, &mut emit);
            let mut buf = [0u8; 8];
            emit(c.encode_utf8(&mut buf));
            if let Some(p) = prev_cjk {
                emit(&format!("{p}{c}"));
            }
            prev_cjk = Some(c);
        } else if c.is_alphanumeric() {
            prev_cjk = None;
            word.push(c);
        } else {
            prev_cjk = None;
            flush_word(&mut word, &mut emit);
        }
    }
}

fn flush_word(word: &mut String, emit: &mut impl FnMut(&str)) {
    if word.is_empty() {
        return;
    }
    let parts = split_subwords(word);
    emit(&word.to_lowercase());
    if parts.len() > 1 {
        for part in parts {
            emit(&part.to_lowercase());
        }
    }
    word.clear();
}

/// 在 小写→大写、字母↔数字、`HTTPServer` 这类缩写尾 处切分。
fn split_subwords(word: &str) -> Vec<&str> {
    let chars: Vec<(usize, char)> = word.char_indices().collect();
    let mut parts = Vec::new();
    let mut start = 0;
    for i in 1..chars.len() {
        let (pos, cur) = chars[i];
        let prev = chars[i - 1].1;
        let next_lower = chars.get(i + 1).is_some_and(|&(_, n)| n.is_lowercase());
        let boundary = (prev.is_lowercase() && cur.is_uppercase())
            || (prev.is_alphabetic() != cur.is_alphabetic())
            || (prev.is_uppercase() && cur.is_uppercase() && next_lower);
        if boundary {
            parts.push(&word[start..pos]);
            start = pos;
        }
    }
    parts.push(&word[start..]);
    parts
}

fn is_cjk(c: char) -> bool {
    matches!(c, '\u{3040}'..='\u{30ff}' | '\u{3400}'..='\u{4dbf}' | '\u{4e00}'..='\u{9fff}' | '\u{ac00}'..='\u{d7af}')
}

fn fnv1a(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325, |hash, &b| {
        (hash ^ u64::from(b)).wrapping_mul(0x0000_0100_0000_01b3)
    })
}

/// 粗略 token 估算（约 4 字符一个 token），只用于填充 usage 字段。
fn estimate_tokens(text: &str) -> usize {
    text.chars().count().div_ceil(4)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cosine(a: &str, b: &str) -> f32 {
        dot(&embed(a, 1024), &embed(b, 1024))
    }

    #[test]
    fn embedding_is_deterministic_and_unit_length() {
        let a = embed("def load_config(path): pass", 1024);
        assert_eq!(a, embed("def load_config(path): pass", 1024));
        assert!((dot(&a, &a) - 1.0).abs() < 1e-5);
    }

    #[test]
    fn empty_text_still_unit_vector() {
        let v = embed("  ...  ", 8);
        assert_eq!(v[0], 1.0);
        assert_eq!(v.iter().filter(|x| **x != 0.0).count(), 1);
    }

    #[test]
    fn lexical_overlap_ranks_higher() {
        let query = "where is the session cookie configured";
        let related = "SESSION_COOKIE_NAME configures the session cookie";
        let unrelated = "render template with jinja environment";
        assert!(cosine(query, related) > cosine(query, unrelated));
    }

    #[test]
    fn camel_case_matches_spaced_words() {
        assert!(cosine("loadConfigFile", "load config file") > 0.5);
    }

    #[test]
    fn subword_split_handles_acronyms_and_digits() {
        assert_eq!(split_subwords("HTTPServer"), vec!["HTTP", "Server"]);
        assert_eq!(split_subwords("parseJSON2"), vec!["parse", "JSON", "2"]);
        assert_eq!(split_subwords("snake"), vec!["snake"]);
    }

    #[test]
    fn cjk_bigrams_link_queries() {
        assert!(cosine("配置文件在哪里", "读取配置文件") > cosine("配置文件在哪里", "渲染模板"));
    }

    #[test]
    fn embeddings_accepts_string_or_list() {
        let one: EmbeddingRequest =
            serde_json::from_value(json!({"model": "m", "input": "hi", "dimensions": 4})).unwrap();
        let resp = embeddings_response(one, 1024).unwrap();
        assert_eq!(resp["data"][0]["embedding"].as_array().unwrap().len(), 4);

        let many: EmbeddingRequest = serde_json::from_value(
            json!({"model": "m", "input": ["a", "b"], "encoding_format": "float"}),
        )
        .unwrap();
        let resp = embeddings_response(many, 16).unwrap();
        assert_eq!(resp["data"][1]["index"], 1);
        assert_eq!(resp["data"][1]["embedding"].as_array().unwrap().len(), 16);
        assert_eq!(
            resp["usage"]["prompt_tokens"],
            resp["usage"]["total_tokens"]
        );
    }

    #[test]
    fn embeddings_rejects_zero_dimensions() {
        let req: EmbeddingRequest =
            serde_json::from_value(json!({"model": "m", "input": "x", "dimensions": 0})).unwrap();
        assert!(embeddings_response(req, 1024).is_err());
    }

    #[test]
    fn rerank_orders_by_relevance_and_truncates() {
        let req: RerankRequest = serde_json::from_value(json!({
            "model": "m",
            "query": "session cookie",
            "documents": ["render template", "session cookie name", "cookie jar"],
            "top_n": 2,
            "return_documents": false,
        }))
        .unwrap();
        let resp = rerank_response(req);
        let results = resp["results"].as_array().unwrap();
        assert_eq!(results.len(), 2);
        assert_eq!(results[0]["index"], 1);
    }

    #[test]
    fn chat_returns_empty_content() {
        let req: ChatRequest = serde_json::from_value(json!({
            "model": "m",
            "messages": [{"role": "user", "content": "rank these"}],
            "temperature": 0,
        }))
        .unwrap();
        let resp = chat_response(req);
        assert_eq!(resp["choices"][0]["message"]["content"], "");
    }
}
