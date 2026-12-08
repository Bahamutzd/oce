//! 代码感知分词：标识符按 camelCase / snake_case / 字母数字边界拆分，CJK 取二元组。
//!
//! 索引与查询共用同一套规则，保证 `getJSON`、`get_json`、`get json` 能互相命中：
//! 每个复合标识符同时产出「拼接全词」与各子词。

use std::collections::HashSet;

/// 英文停用词：只放对代码检索几乎无区分度的虚词与问句词；IDF 已经压低其余高频词。
const STOP_WORDS: &[&str] = &[
    "the", "an", "of", "in", "to", "is", "are", "and", "or", "for", "with", "how", "what", "where",
    "which", "does", "do", "did", "this", "that", "it", "its", "be", "by", "on", "at", "as",
    "from", "can", "should", "when", "who", "why", "me", "my", "there", "their", "into", "than",
    "then", "also", "any", "all", "has", "have", "had", "was", "were", "will", "would",
];

/// CJK 二元组里出现即丢弃的虚字/疑问字（含这些字的二元组几乎只是句式噪声）。
const CJK_STOP_CHARS: &str =
    "的了是在和与及或哪里什么如何怎么为有被将把对从到由个这那它其等吗呢吧么之以并而且";

fn is_cjk(c: char) -> bool {
    matches!(c as u32, 0x3400..=0x4DBF | 0x4E00..=0x9FFF | 0xF900..=0xFAFF | 0x3040..=0x30FF | 0xAC00..=0xD7AF)
}

fn is_word_char(c: char) -> bool {
    !is_cjk(c) && (c.is_alphanumeric() || c == '_')
}

/// 把一个「词」（字母数字与下划线的连续段）拆成小写子词。
/// 边界：下划线；小写/数字 -> 大写；大写串后接「大写+小写」（`JSONProvider` -> json, provider）；字母与数字互换。
fn split_parts(word: &str) -> Vec<String> {
    let chars: Vec<char> = word.chars().collect();
    let mut parts: Vec<String> = Vec::new();
    let mut current = String::new();
    let flush = |current: &mut String, parts: &mut Vec<String>| {
        if !current.is_empty() {
            parts.push(std::mem::take(current).to_lowercase());
        }
    };
    for (i, &c) in chars.iter().enumerate() {
        if c == '_' {
            flush(&mut current, &mut parts);
            continue;
        }
        if let Some(prev) = current.chars().last() {
            let next = chars.get(i + 1).copied();
            let boundary = (prev.is_lowercase() && c.is_uppercase())
                || (prev.is_alphabetic() && c.is_ascii_digit())
                || (prev.is_ascii_digit() && c.is_alphabetic())
                || (prev.is_uppercase()
                    && c.is_uppercase()
                    && next.is_some_and(char::is_lowercase));
            if boundary {
                flush(&mut current, &mut parts);
            }
        }
        current.push(c);
    }
    flush(&mut current, &mut parts);
    parts
}

/// 轻量词干：去掉复数 `s`/`es`/`ies`，只处理长度足够的英文词；索引与查询同样处理。
fn stem(term: &str) -> String {
    if !term.is_ascii() || term.len() <= 3 {
        return term.to_owned();
    }
    if let Some(base) = term.strip_suffix("ies") {
        return format!("{base}y");
    }
    if term.ends_with("ss") || term.ends_with("us") || term.ends_with("is") {
        return term.to_owned();
    }
    if let Some(base) = term.strip_suffix('s') {
        return base.to_owned();
    }
    term.to_owned()
}

fn push_term(out: &mut Vec<String>, term: String) {
    if term.chars().count() < 2 || STOP_WORDS.contains(&term.as_str()) {
        return;
    }
    out.push(stem(&term));
}

/// 文本 -> 词项序列（保留重复，用于词频统计）。
pub fn tokenize(text: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let mut word = String::new();
    let mut cjk_run: Vec<char> = Vec::new();

    let flush_word = |word: &mut String, out: &mut Vec<String>| {
        if word.is_empty() {
            return;
        }
        let parts = split_parts(word);
        word.clear();
        if parts.len() > 1 {
            // 复合标识符：拼接全词（`getjson`）+ 各子词。
            push_term(out, parts.concat());
        }
        for part in parts {
            push_term(out, part);
        }
    };
    let flush_cjk = |run: &mut Vec<char>, out: &mut Vec<String>| {
        let usable = |c: &char| !CJK_STOP_CHARS.contains(*c);
        match run.len() {
            0 => {}
            1 => {
                // 单个 CJK 字不成词，丢弃（避免单字噪声）。
            }
            _ => {
                for pair in run.windows(2) {
                    if pair.iter().all(usable) {
                        out.push(pair.iter().collect());
                    }
                }
            }
        }
        run.clear();
    };

    for c in text.chars() {
        if is_cjk(c) {
            flush_word(&mut word, &mut out);
            cjk_run.push(c);
        } else if is_word_char(c) {
            flush_cjk(&mut cjk_run, &mut out);
            word.push(c);
        } else {
            flush_word(&mut word, &mut out);
            flush_cjk(&mut cjk_run, &mut out);
        }
    }
    flush_word(&mut word, &mut out);
    flush_cjk(&mut cjk_run, &mut out);
    out
}

/// 查询词项：去重并保持首次出现顺序。
pub fn query_terms(query: &str) -> Vec<String> {
    let mut seen: HashSet<String> = HashSet::new();
    tokenize(query)
        .into_iter()
        .filter(|t| seen.insert(t.clone()))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_camel_snake_and_digits() {
        assert_eq!(
            tokenize("JSONProvider"),
            vec!["jsonprovider", "json", "provider"]
        );
        assert_eq!(
            tokenize("get_json_data"),
            vec!["getjsondata", "get", "json", "data"]
        );
        assert_eq!(tokenize("utf8Decode"), vec!["utf8decode", "utf", "decode"]);
    }

    #[test]
    fn same_terms_for_camel_and_snake() {
        let a = query_terms("getJsonData");
        let b = query_terms("get_json_data");
        assert_eq!(a, b);
    }

    #[test]
    fn drops_stop_words_and_stems_plurals() {
        assert_eq!(
            tokenize("the signals of blueprints"),
            vec!["signal", "blueprint"]
        );
    }

    #[test]
    fn cjk_bigrams_skip_stop_chars() {
        let t = tokenize("模板加载");
        assert_eq!(t, vec!["模板", "板加", "加载"]);
        assert!(tokenize("的是").is_empty());
    }

    #[test]
    fn file_names_are_split_on_punctuation() {
        assert_eq!(tokenize("pyproject.toml"), vec!["pyproject", "toml"]);
    }
}
