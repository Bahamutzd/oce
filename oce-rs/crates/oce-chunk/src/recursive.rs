//! `RecursiveChunker`：移植 langchain `RecursiveCharacterTextSplitter` 的切点决策，
//! 再把切点映射为行对齐、互不重叠、覆盖全文的行区间（对应 Python `domain/chunk/recursive_chunker.py`）。
//!
//! splitter 只决定边界，块文本永远从源码行里截取：splitter 自己的输出会在每个分隔符处 strip 空白，
//! 与行号对不上。`chunk_overlap` 只影响切点位置，不产生块间重叠——两个块声明同样的行会把同一段源码
//! 索引两遍并占掉两个检索位。

use std::collections::HashMap;

use oce_core::Chunk;
use once_cell::sync::Lazy;
use regex::Regex;

use crate::lang::detect_language;
use crate::spans::{cap_span, char_len, split_lines, trim_trailing_blank_lines};

pub const DEFAULT_MAX_CHUNK_CHARS: usize = 6_000;
pub const DEFAULT_CHUNK_OVERLAP: usize = 200;

/// 块文本的硬上限，与 `chunk_size` 无关：超过它 embedding 客户端会二次切分、向量库会截断文本字段。
pub const MAX_SPAN_CHARS: usize = 6_000;

/// 是否含有效信息（至少一个字母/数字）。
pub fn is_meaningful(text: &str) -> bool {
    text.chars().any(char::is_alphanumeric)
}

/// 每行起始的字节偏移（按 `\n` 切行，与 `split_lines` 一致）。
pub(crate) fn line_offsets(content: &str) -> Vec<usize> {
    let mut offsets = vec![0];
    for (i, b) in content.bytes().enumerate() {
        if b == b'\n' {
            offsets.push(i + 1);
        }
    }
    offsets
}

/// 字节偏移所在的 1 基行号。
pub(crate) fn line_of(offsets: &[usize], position: usize) -> u32 {
    offsets.partition_point(|&o| o <= position).max(1) as u32
}

const GENERIC: &[&str] = &["\n\n", "\n", " ", ""];

fn with_generic(head: &[&'static str]) -> Vec<&'static str> {
    let mut v: Vec<&'static str> = head.to_vec();
    v.extend_from_slice(GENERIC);
    v
}

/// langchain `get_separators_for_language` 的分隔符表（正则）。
fn separator_table(language: &str) -> Vec<&'static str> {
    let js = [
        "\nfunction ",
        "\nconst ",
        "\nlet ",
        "\nvar ",
        "\nclass ",
        "\nif ",
        "\nfor ",
        "\nwhile ",
        "\nswitch ",
        "\ncase ",
        "\ndefault ",
    ];
    match language {
        "python" => with_generic(&["\nclass ", "\ndef ", "\n\tdef "]),
        "javascript" | "jsx" => with_generic(&js),
        "typescript" | "tsx" => {
            let mut head = vec!["\nenum ", "\ninterface ", "\nnamespace ", "\ntype "];
            head.extend_from_slice(&js);
            with_generic(&head)
        }
        "java" => with_generic(&[
            "\nclass ",
            "\npublic ",
            "\nprotected ",
            "\nprivate ",
            "\nstatic ",
            "\nif ",
            "\nfor ",
            "\nwhile ",
            "\nswitch ",
            "\ncase ",
        ]),
        "cpp" => with_generic(&[
            "\nclass ",
            "\nvoid ",
            "\nint ",
            "\nfloat ",
            "\ndouble ",
            "\nif ",
            "\nfor ",
            "\nwhile ",
            "\nswitch ",
            "\ncase ",
        ]),
        "go" => with_generic(&[
            "\nfunc ",
            "\nvar ",
            "\nconst ",
            "\ntype ",
            "\nif ",
            "\nfor ",
            "\nswitch ",
            "\ncase ",
        ]),
        "rust" => with_generic(&[
            "\nfn ", "\nconst ", "\nlet ", "\nif ", "\nwhile ", "\nfor ", "\nloop ", "\nmatch ",
        ]),
        "markdown" => vec![
            "\n#{1,6} ",
            "```\n",
            "\n\\*\\*\\*+\n",
            "\n---+\n",
            "\n___+\n",
            "\n\n",
            "\n",
            " ",
            "",
        ],
        "html" => vec![
            "<body", "<div", "<p", "<br", "<li", "<h1", "<h2", "<h3", "<h4", "<h5", "<h6", "<span",
            "<table", "<tr", "<td", "<th", "<ul", "<ol", "<header", "<footer", "<nav", "<head",
            "<style", "<script", "<meta", "<title", " ", "",
        ],
        _ => GENERIC.to_vec(),
    }
}

/// 一个分隔符；`None` 表示空串（按字符切）。
type Separators = Vec<Option<Regex>>;

static SEPARATORS: Lazy<HashMap<&'static str, Separators>> = Lazy::new(|| {
    let mut map = HashMap::new();
    for lang in [
        "python",
        "javascript",
        "jsx",
        "typescript",
        "tsx",
        "java",
        "cpp",
        "go",
        "rust",
        "markdown",
        "html",
        "",
    ] {
        map.insert(lang, compile(&separator_table(lang)));
    }
    map
});

fn compile(raw: &[&str]) -> Separators {
    // 表内都是固定正则；万一写错某一项，丢弃该项而不是 panic。
    raw.iter()
        .filter_map(|s| {
            if s.is_empty() {
                Some(None)
            } else {
                Regex::new(s).ok().map(Some)
            }
        })
        .collect()
}

pub struct RecursiveChunker {
    chunk_size: usize,
    chunk_overlap: usize,
}

impl Default for RecursiveChunker {
    fn default() -> Self {
        Self {
            chunk_size: DEFAULT_MAX_CHUNK_CHARS,
            chunk_overlap: DEFAULT_CHUNK_OVERLAP,
        }
    }
}

impl RecursiveChunker {
    /// `chunk_size > 0` 且 `chunk_overlap < chunk_size`，否则报错（对应 Python 的 ValueError）。
    pub fn new(chunk_size: usize, chunk_overlap: usize) -> Result<Self, String> {
        if chunk_size == 0 {
            return Err("chunk_size 必须 > 0".into());
        }
        if chunk_overlap >= chunk_size {
            return Err("chunk_overlap 必须 ∈ [0, chunk_size)".into());
        }
        Ok(Self {
            chunk_size,
            chunk_overlap,
        })
    }

    pub fn chunk(&self, content: &str, path: &str) -> Vec<Chunk> {
        if !is_meaningful(content) {
            return Vec::new();
        }
        let lines = split_lines(content);
        if lines.is_empty() {
            return Vec::new();
        }
        // CRLF 归一化后再切：回车不应计入字符预算，也不应让 CRLF 文件与 LF 文件切点不同。行结构不变。
        let normalized;
        let content = if content.contains('\r') {
            normalized = content.replace("\r\n", "\n");
            normalized.as_str()
        } else {
            content
        };
        let language = detect_language(path).unwrap_or("");
        let seps = SEPARATORS.get(language).or_else(|| SEPARATORS.get(""));
        let Some(seps) = seps else {
            return Vec::new();
        };
        let pieces = self.split_rec(content, 0, content.len(), seps);
        let offsets = line_offsets(content);
        let starts: Vec<u32> = pieces
            .iter()
            .map(|(s, _)| line_of(&offsets, (*s).min(content.len())))
            .collect();
        self.emit(&tile(&starts, lines.len() as u32), &lines, path)
    }

    /// 在 `content[lo..hi]` 上按分隔符优先级递归切分，返回绝对字节区间（已 strip 空白）。
    fn split_rec(
        &self,
        content: &str,
        lo: usize,
        hi: usize,
        seps: &[Option<Regex>],
    ) -> Vec<(usize, usize)> {
        let text = &content[lo..hi];
        // 选第一个在文本中出现的分隔符；空串总是命中。
        let mut chosen = seps.len().saturating_sub(1);
        for (i, sep) in seps.iter().enumerate() {
            match sep {
                None => {
                    chosen = i;
                    break;
                }
                Some(re) if re.is_match(text) => {
                    chosen = i;
                    break;
                }
                _ => {}
            }
        }
        let rest = seps.get(chosen + 1..).unwrap_or(&[]);

        // 分隔符保留在后一片的开头：在每个匹配起点切。
        let mut pieces: Vec<(usize, usize)> = Vec::new();
        match seps.get(chosen).and_then(|s| s.as_ref()) {
            None => {
                let mut prev = lo;
                for (i, ch) in text.char_indices() {
                    let s = lo + i;
                    let e = s + ch.len_utf8();
                    pieces.push((s, e));
                    prev = e;
                }
                debug_assert!(prev == hi || text.is_empty());
            }
            Some(re) => {
                let mut cuts: Vec<usize> = vec![lo];
                for m in re.find_iter(text) {
                    let at = lo + m.start();
                    if m.end() > m.start() && at > *cuts.last().unwrap_or(&lo) {
                        cuts.push(at);
                    }
                }
                cuts.push(hi);
                for w in cuts.windows(2) {
                    if w[1] > w[0] {
                        pieces.push((w[0], w[1]));
                    }
                }
            }
        }

        let mut out: Vec<(usize, usize)> = Vec::new();
        let mut good: Vec<(usize, usize, usize)> = Vec::new(); // (start, end, chars)
        for (s, e) in pieces {
            let len = char_len(&content[s..e]);
            if len < self.chunk_size {
                good.push((s, e, len));
            } else {
                if !good.is_empty() {
                    self.merge_splits(content, &good, &mut out);
                    good.clear();
                }
                if rest.is_empty() {
                    out.push(strip_range(content, s, e));
                } else {
                    out.extend(self.split_rec(content, s, e, rest));
                }
            }
        }
        if !good.is_empty() {
            self.merge_splits(content, &good, &mut out);
        }
        out.retain(|(s, e)| e > s);
        out
    }

    /// langchain `_merge_splits`（分隔符已随片保留，故分隔符长度为 0）。
    fn merge_splits(
        &self,
        content: &str,
        splits: &[(usize, usize, usize)],
        out: &mut Vec<(usize, usize)>,
    ) {
        let mut current: std::collections::VecDeque<(usize, usize, usize)> = Default::default();
        let mut total = 0usize;
        let flush = |current: &std::collections::VecDeque<(usize, usize, usize)>,
                     out: &mut Vec<(usize, usize)>| {
            if let (Some(first), Some(last)) = (current.front(), current.back()) {
                let (s, e) = strip_range(content, first.0, last.1);
                if e > s {
                    out.push((s, e));
                }
            }
        };
        for &d in splits {
            let len = d.2;
            if total + len > self.chunk_size && !current.is_empty() {
                flush(&current, out);
                while total > self.chunk_overlap || (total + len > self.chunk_size && total > 0) {
                    match current.pop_front() {
                        Some(front) => total -= front.2,
                        None => break,
                    }
                }
            }
            current.push_back(d);
            total += len;
        }
        flush(&current, out);
    }

    fn emit(&self, spans: &[(u32, u32)], lines: &[&str], path: &str) -> Vec<Chunk> {
        let mut chunks = Vec::new();
        for &(start, end) in spans {
            let trimmed = trim_trailing_blank_lines(lines, start, end);
            for (s, e, text) in cap_span(lines, start, trimmed, self.chunk_size.max(MAX_SPAN_CHARS))
            {
                if !is_meaningful(&text) {
                    continue;
                }
                if let Ok(chunk) = Chunk::new(path, text, s, e, Some("recursive".into())) {
                    chunks.push(chunk);
                }
            }
        }
        chunks
    }
}

/// 去掉区间首尾空白，保持绝对偏移。
fn strip_range(content: &str, s: usize, e: usize) -> (usize, usize) {
    let text = &content[s..e];
    let trimmed_start = text.trim_start();
    let new_s = s + (text.len() - trimmed_start.len());
    let new_e = new_s + trimmed_start.trim_end().len();
    (new_s, new_e)
}

/// 起始行 → 连续、互不重叠的行区间，首块从第 1 行开始、末块到文件末尾。
pub(crate) fn tile(starts: &[u32], total_lines: u32) -> Vec<(u32, u32)> {
    let mut ordered: Vec<u32> = starts
        .iter()
        .copied()
        .filter(|s| (1..=total_lines).contains(s))
        .collect();
    ordered.sort_unstable();
    ordered.dedup();
    if ordered.first() != Some(&1) {
        ordered.insert(0, 1);
    }
    let mut spans = Vec::new();
    for (i, &start) in ordered.iter().enumerate() {
        let end = ordered.get(i + 1).map_or(total_lines, |n| n - 1);
        if end >= start {
            spans.push((start, end));
        }
    }
    spans
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spans::slice_lines;

    fn assert_invariants(chunks: &[Chunk], content: &str) {
        let lines = split_lines(content);
        let mut prev_end = 0;
        for c in chunks {
            assert_eq!(c.content, slice_lines(&lines, c.start_line, c.end_line));
            assert!(c.start_line > prev_end, "区间需升序且不重叠");
            assert!(c.content.chars().count() <= 6000);
            prev_end = c.end_line;
        }
    }

    #[test]
    fn 空与纯空白() {
        let c = RecursiveChunker::default();
        assert!(c.chunk("", "a.txt").is_empty());
        assert!(c.chunk("  \n\n  ", "a.txt").is_empty());
        assert!(c.chunk("---\n***\n", "a.txt").is_empty());
    }

    #[test]
    fn 小文件单块() {
        let c = RecursiveChunker::default();
        let text = "hello\nworld\n";
        let chunks = c.chunk(text, "a.txt");
        assert_eq!(chunks.len(), 1);
        assert_eq!((chunks[0].start_line, chunks[0].end_line), (1, 2));
        assert_eq!(chunks[0].chunk_type.as_deref(), Some("recursive"));
    }

    #[test]
    fn 大文件切分且覆盖不重叠() {
        let c = RecursiveChunker::new(200, 50).unwrap();
        let text: String = (1..=100)
            .map(|i| format!("line number {i} with some text\n"))
            .collect();
        let chunks = c.chunk(&text, "a.txt");
        assert!(chunks.len() > 5);
        assert_invariants(&chunks, &text);
        assert_eq!(chunks[0].start_line, 1);
        // 覆盖：相邻块无缺口
        for w in chunks.windows(2) {
            assert!(w[1].start_line <= w[0].end_line + 2);
        }
        assert_eq!(chunks.last().map(|c| c.end_line), Some(100));
    }

    #[test]
    fn 超长行被丢弃() {
        let c = RecursiveChunker::default();
        let text = format!("short line\n{}\nanother line\n", "x".repeat(7000));
        let chunks = c.chunk(&text, "a.txt");
        assert_invariants(&chunks, &text);
        assert!(chunks.iter().all(|c| !c.content.contains("xxxx")));
        assert!(!chunks.is_empty());
    }

    #[test]
    fn crlf_不带回车() {
        let c = RecursiveChunker::new(30, 0).unwrap();
        let text = "alpha beta\r\ngamma delta\r\nepsilon zeta\r\neta theta\r\n";
        let chunks = c.chunk(text, "a.txt");
        assert_invariants(&chunks, text);
        assert!(chunks.iter().all(|c| !c.content.contains('\r')));
    }

    #[test]
    fn 参数校验() {
        assert!(RecursiveChunker::new(0, 0).is_err());
        assert!(RecursiveChunker::new(10, 10).is_err());
    }

    #[test]
    fn 语言分隔符按函数边界切() {
        let c = RecursiveChunker::new(40, 0).unwrap();
        let text = "def a():\n    return 1\n\ndef b():\n    return 2\n\ndef c():\n    return 3\n";
        let chunks = c.chunk(text, "m.py");
        assert_invariants(&chunks, text);
        assert!(chunks.len() >= 2);
    }
}
