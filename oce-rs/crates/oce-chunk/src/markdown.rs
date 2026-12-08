//! Markdown 结构化切块（对应 Python `chunkers/markdown_chunker.py`）。
//!
//! 按 h1–h3 标题分节，代码围栏内的 `#` 不算标题；节边界只决定行区间，文本从源码行截取。
//! 小于 `min_chunk_chars` 的小节向后合并，避免参考文档被切成只有标题没有内容的碎片。

use std::sync::Arc;

use oce_core::Chunk;

use crate::recursive::{RecursiveChunker, is_meaningful, tile};
use crate::spans::{cap_span, char_len, split_lines, trim_trailing_blank_lines};

pub const DEFAULT_MAX_CHUNK_CHARS: usize = 6_000;
/// 小于该字符数的小节向后合并。
pub const DEFAULT_MIN_CHUNK_CHARS: usize = 700;

pub struct MarkdownChunker {
    fallback: Arc<RecursiveChunker>,
    max_chunk_chars: usize,
    min_chunk_chars: usize,
}

impl MarkdownChunker {
    pub fn new(fallback: Arc<RecursiveChunker>) -> Self {
        Self {
            fallback,
            max_chunk_chars: DEFAULT_MAX_CHUNK_CHARS,
            min_chunk_chars: DEFAULT_MIN_CHUNK_CHARS,
        }
    }

    pub fn with_limits(
        fallback: Arc<RecursiveChunker>,
        max_chunk_chars: usize,
        min_chunk_chars: usize,
    ) -> Result<Self, String> {
        if max_chunk_chars == 0 {
            return Err("max_chunk_chars 必须 > 0".into());
        }
        if min_chunk_chars >= max_chunk_chars {
            return Err("min_chunk_chars 必须 ∈ [0, max_chunk_chars)".into());
        }
        Ok(Self {
            fallback,
            max_chunk_chars,
            min_chunk_chars,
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
        let total = lines.len() as u32;
        let starts = heading_starts(&lines);
        // 没有任何标题：整篇作为一节，仍按 markdown 类型输出并受字符预算约束。
        let spans = if starts.is_empty() {
            vec![(1, total)]
        } else {
            self.merge_short(&tile(&starts, total), &lines)
        };
        let chunks = self.emit(&spans, &lines, path);
        if chunks.is_empty() {
            return self.fallback.chunk(content, path);
        }
        chunks
    }

    /// 把过小的小节并入后一节；外层标题因此留在合并块的顶部。
    fn merge_short(&self, spans: &[(u32, u32)], lines: &[&str]) -> Vec<(u32, u32)> {
        if self.min_chunk_chars == 0 {
            return spans.to_vec();
        }
        let mut merged: Vec<(u32, u32)> = Vec::new();
        let mut pending: Option<u32> = None;
        for &(start, end) in spans {
            let current = pending.unwrap_or(start);
            let size: usize = (current as usize - 1..end as usize)
                .map(|r| char_len(lines[r]) + 1)
                .sum();
            if size < self.min_chunk_chars {
                pending = Some(current);
                continue;
            }
            merged.push((current, end));
            pending = None;
        }
        if let (Some(p), Some(last)) = (pending, spans.last()) {
            match merged.last_mut() {
                Some(m) => m.1 = last.1,
                None => merged.push((p, last.1)),
            }
        }
        merged
    }

    fn emit(&self, spans: &[(u32, u32)], lines: &[&str], path: &str) -> Vec<Chunk> {
        let mut chunks = Vec::new();
        let headings = heading_starts(lines);
        for &(start, end) in spans {
            let trimmed = trim_trailing_blank_lines(lines, start, end);
            for (s, e, text) in cap_span(lines, start, trimmed, self.max_chunk_chars) {
                if text.trim().is_empty() {
                    continue;
                }
                if let Ok(c) = Chunk::new(path, text, s, e, Some("markdown".into())) {
                    chunks.push(c.with_scope(heading_path(lines, &headings, s)));
                }
            }
        }
        chunks
    }
}

/// 块起始行之前（不含）的标题路径：栈里只留比后来者更高层级的标题，拼成 `外层 > 内层`。
/// 起始行本身的标题已在块文本里，不重复。
fn heading_path(lines: &[&str], headings: &[u32], start: u32) -> Option<String> {
    let mut stack: Vec<(usize, &str)> = Vec::new();
    for line in headings {
        if *line >= start {
            break;
        }
        let text = lines[*line as usize - 1].trim_start();
        let level = text.bytes().take_while(|&b| b == b'#').count();
        while stack.last().is_some_and(|(l, _)| *l >= level) {
            stack.pop();
        }
        stack.push((level, text[level..].trim()));
    }
    // 块自己以标题开头：同级及更深的标题属于它自己，不是它的上文。
    if headings.contains(&start) {
        let own = lines[start as usize - 1]
            .trim_start()
            .bytes()
            .take_while(|&b| b == b'#')
            .count();
        while stack.last().is_some_and(|(l, _)| *l >= own) {
            stack.pop();
        }
    }
    (!stack.is_empty()).then(|| {
        stack
            .iter()
            .map(|(_, t)| *t)
            .collect::<Vec<_>>()
            .join(" > ")
    })
}

/// 是否 h1–h3 标题行（允许最多 3 个前导空格，`#` 后必须有空白与内容）。
fn is_heading(line: &str) -> bool {
    let indent = line.len() - line.trim_start_matches(' ').len();
    if indent > 3 {
        return false;
    }
    let rest = &line[indent..];
    let hashes = rest.bytes().take_while(|&b| b == b'#').count();
    if !(1..=3).contains(&hashes) {
        return false;
    }
    let after = &rest[hashes..];
    after.starts_with([' ', '\t']) && !after.trim().is_empty()
}

/// 围栏外的标题所在行（1 基）。围栏用 ``` / ~~~，遇到同种围栏闭合。
fn heading_starts(lines: &[&str]) -> Vec<u32> {
    let mut starts = Vec::new();
    let mut fence: Option<&str> = None;
    for (i, line) in lines.iter().enumerate() {
        let trimmed = line.trim_start();
        let marker = if trimmed.starts_with("```") {
            Some("```")
        } else if trimmed.starts_with("~~~") {
            Some("~~~")
        } else {
            None
        };
        match (fence, marker) {
            (None, Some(m)) => {
                fence = Some(m);
                continue;
            }
            (Some(open), Some(m)) if open == m => {
                fence = None;
                continue;
            }
            (Some(_), _) => continue,
            _ => {}
        }
        if is_heading(line) {
            starts.push(i as u32 + 1);
        }
    }
    starts
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spans::slice_lines;

    fn chunker() -> MarkdownChunker {
        MarkdownChunker::with_limits(Arc::new(RecursiveChunker::default()), 6000, 0).unwrap()
    }

    const DOC: &str = "# Title\nintro text\n\n## Install\n```bash\n# not a heading\nnpm i\n```\n\n## Usage\nrun it\n\n### Deep\ndetails\n";

    #[test]
    fn 块带标题路径() {
        let chunks = chunker().chunk(DOC, "README.md");
        let scopes: Vec<Option<&str>> = chunks.iter().map(|c| c.scope.as_deref()).collect();
        // Title / Install 各自从标题行起，Usage 同级不继承 Install；Deep 继承 Usage。
        assert_eq!(scopes[0], None);
        assert_eq!(scopes[1], Some("Title"));
        assert_eq!(scopes[2], Some("Title"));
        assert_eq!(scopes[3], Some("Title > Usage"));
        // 段内被预算切开的后半块带上本节标题。
    }

    #[test]
    fn 按标题分节且围栏内不切() {
        let chunks = chunker().chunk(DOC, "README.md");
        let starts: Vec<u32> = chunks.iter().map(|c| c.start_line).collect();
        assert_eq!(starts, vec![1, 4, 10, 13]);
        assert!(
            chunks
                .iter()
                .all(|c| c.chunk_type.as_deref() == Some("markdown"))
        );
        let lines = split_lines(DOC);
        for c in &chunks {
            assert_eq!(c.content, slice_lines(&lines, c.start_line, c.end_line));
            assert!(!lines[c.start_line as usize - 1].starts_with("```"));
        }
        assert!(chunks[1].content.contains("# not a heading"));
    }

    #[test]
    fn 小节合并() {
        let c = MarkdownChunker::new(Arc::new(RecursiveChunker::default()));
        let chunks = c.chunk(DOC, "README.md");
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0].end_line, 14);
    }

    #[test]
    fn 无标题仍切块() {
        let chunks = chunker().chunk("just some text\nmore text\n", "a.md");
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0].chunk_type.as_deref(), Some("markdown"));
    }

    #[test]
    fn 空白文档无块与预算() {
        assert!(chunker().chunk("  \n\n", "a.md").is_empty());
        let long: String = (0..400)
            .map(|i| format!("# H{i}\nline of body text number {i}\n"))
            .collect();
        let c = MarkdownChunker::new(Arc::new(RecursiveChunker::default()));
        for ch in c.chunk(&long, "a.md") {
            assert!(ch.content.chars().count() <= 6000);
        }
    }
}
