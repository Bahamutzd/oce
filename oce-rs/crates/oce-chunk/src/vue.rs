//! Vue / Svelte 单文件组件切块（对应 Python `chunkers/vue_chunker.py`）：
//! 按顶层 template/script/style 段切，标签与内容不分离。

use std::sync::Arc;

use oce_core::Chunk;
use once_cell::sync::Lazy;
use regex::Regex;

use crate::recursive::{RecursiveChunker, is_meaningful, line_of, line_offsets};
use crate::spans::{cap_span, split_lines, trim_trailing_blank_lines};

pub const DEFAULT_MAX_CHUNK_CHARS: usize = 6_000;

static SECTION_TAG: Lazy<Option<Regex>> =
    Lazy::new(|| Regex::new(r"(?i)<\s*(/)?\s*(template|script|style)\b[^>]*>").ok());

/// `(标签, 起始行, 结束行)`，1 基闭区间。
type Section = (String, u32, u32);

pub struct VueChunker {
    fallback: Arc<RecursiveChunker>,
    max_chunk_chars: usize,
}

impl VueChunker {
    pub fn new(fallback: Arc<RecursiveChunker>) -> Self {
        Self {
            fallback,
            max_chunk_chars: DEFAULT_MAX_CHUNK_CHARS,
        }
    }

    pub fn with_max_chunk_chars(
        fallback: Arc<RecursiveChunker>,
        max_chunk_chars: usize,
    ) -> Result<Self, String> {
        if max_chunk_chars == 0 {
            return Err("max_chunk_chars 必须 > 0".into());
        }
        Ok(Self {
            fallback,
            max_chunk_chars,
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
        let language = if path.to_lowercase().ends_with(".svelte") {
            "svelte"
        } else {
            "vue"
        };
        let Some(mut sections) = locate_sections(content) else {
            return self.fallback.chunk(content, path);
        };
        if language == "svelte" {
            sections.retain(|s| s.0 == "script" || s.0 == "style");
            let markup = locate_svelte_markup(&lines, &sections);
            sections.extend(markup);
        }
        if sections.is_empty() {
            return self.fallback.chunk(content, path);
        }
        let chunks = self.emit(&sections, &lines, path, language);
        if chunks.is_empty() {
            self.fallback.chunk(content, path)
        } else {
            chunks
        }
    }

    fn emit(&self, sections: &[Section], lines: &[&str], path: &str, language: &str) -> Vec<Chunk> {
        let styles: Vec<&Section> = sections.iter().filter(|s| s.0 == "style").collect();
        let primary: Vec<&Section> = sections.iter().filter(|s| s.0 != "style").collect();
        let mut groups = self.primary_groups(&primary, &styles, lines, language);
        groups.extend(styles.iter().map(|s| (s.1, s.2, "style".to_string())));
        groups.sort_by_key(|g| g.0);

        let mut chunks = Vec::new();
        for (start, end, section_type) in groups {
            let trimmed = trim_trailing_blank_lines(lines, start, end);
            for (s, e, text) in cap_span(lines, start, trimmed, self.max_chunk_chars) {
                if text.trim().is_empty() {
                    continue;
                }
                if let Ok(c) =
                    Chunk::new(path, text, s, e, Some(format!("{language}:{section_type}")))
                {
                    chunks.push(c);
                }
            }
        }
        chunks
    }

    fn primary_groups(
        &self,
        primary: &[&Section],
        styles: &[&Section],
        lines: &[&str],
        language: &str,
    ) -> Vec<(u32, u32, String)> {
        let (Some(start), Some(end)) = (
            primary.iter().map(|s| s.1).min(),
            primary.iter().map(|s| s.2).max(),
        ) else {
            return Vec::new();
        };
        let crosses_style = styles.iter().any(|s| s.1 <= end && s.2 >= start);
        let mut tags: Vec<&str> = primary.iter().map(|s| s.0.as_str()).collect();
        tags.sort_unstable();
        tags.dedup();
        let combined_type = if tags.len() == 1 {
            tags[0].to_string()
        } else if language == "vue" {
            "template+script".to_string()
        } else {
            "markup+script".to_string()
        };
        let combined_chars = crate::spans::span_chars(lines, start, end);
        if !crosses_style && combined_chars <= self.max_chunk_chars {
            return vec![(start, end, combined_type)];
        }
        primary.iter().map(|s| (s.1, s.2, s.0.clone())).collect()
    }
}

/// 定位完整的顶层 SFC 块；标签未闭合返回 `None`（调用方回落递归切分）。
fn locate_sections(content: &str) -> Option<Vec<Section>> {
    let re = SECTION_TAG.as_ref()?;
    let offsets = line_offsets(content);
    let mut sections = Vec::new();
    let mut active: Option<String> = None;
    let mut active_start = 0usize;
    let mut depth = 0i32;

    for caps in re.captures_iter(content) {
        let whole = caps.get(0)?;
        let tag = caps.get(2)?.as_str().to_lowercase();
        let closing = caps.get(1).is_some();
        let Some(active_tag) = active.clone() else {
            if closing {
                continue;
            }
            active = Some(tag);
            active_start = whole.start();
            depth = 1;
            continue;
        };
        if tag != active_tag {
            continue;
        }
        if active_tag == "template" && !closing {
            depth += 1;
            continue;
        }
        if !closing {
            continue;
        }
        depth -= 1;
        if depth > 0 {
            continue;
        }
        let start_line = line_of(&offsets, active_start);
        let end_line = line_of(&offsets, whole.end().saturating_sub(1));
        sections.push((active_tag, start_line, end_line));
        active = None;
    }
    if active.is_some() {
        return None;
    }
    Some(sections)
}

/// Svelte：script/style 之外有内容的根级部分视为 markup。
fn locate_svelte_markup(lines: &[&str], sections: &[Section]) -> Vec<Section> {
    let mut excluded = vec![false; lines.len() + 2];
    for (tag, start, end) in sections {
        if tag == "script" || tag == "style" {
            for l in *start..=*end {
                if let Some(slot) = excluded.get_mut(l as usize) {
                    *slot = true;
                }
            }
        }
    }
    let mut markup = Vec::new();
    let mut start: Option<u32> = None;
    for (i, line) in lines.iter().enumerate() {
        let line_no = i as u32 + 1;
        let is_excluded = excluded[line_no as usize];
        if !is_excluded && !line.trim().is_empty() && start.is_none() {
            start = Some(line_no);
        }
        if let Some(s) = start {
            if is_excluded || line_no as usize == lines.len() {
                let mut end = if is_excluded { line_no - 1 } else { line_no };
                while end >= s && lines[end as usize - 1].trim().is_empty() {
                    end -= 1;
                }
                if end >= s {
                    markup.push(("markup".to_string(), s, end));
                }
                start = None;
            }
        }
    }
    markup
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spans::slice_lines;

    fn chunker() -> VueChunker {
        VueChunker::new(Arc::new(RecursiveChunker::default()))
    }

    const SFC: &str = "<template>\n  <div>{{ msg }}</div>\n</template>\n\n<script>\nexport default { data() { return { msg: 'hi' } } }\n</script>\n\n<style>\n.a { color: red; }\n</style>\n";

    #[test]
    fn template_script_合并_style_独立() {
        let chunks = chunker().chunk(SFC, "A.vue");
        let types: Vec<_> = chunks
            .iter()
            .map(|c| c.chunk_type.clone().unwrap_or_default())
            .collect();
        assert_eq!(types, vec!["vue:template+script", "vue:style"]);
        let lines = split_lines(SFC);
        for c in &chunks {
            assert_eq!(c.content, slice_lines(&lines, c.start_line, c.end_line));
        }
    }

    #[test]
    fn 嵌套template与大小写() {
        let src = "<TEMPLATE lang=\"pug\">\n<template v-if=\"a\">x</template>\n</TEMPLATE>\n";
        let chunks = chunker().chunk(src, "B.vue");
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0].chunk_type.as_deref(), Some("vue:template"));
        assert_eq!(chunks[0].end_line, 3);
    }

    #[test]
    fn 未闭合回落递归() {
        let chunks = chunker().chunk("<template>\n<div>\n", "C.vue");
        assert_eq!(chunks[0].chunk_type.as_deref(), Some("recursive"));
    }

    #[test]
    fn svelte_markup() {
        let src = "<script>\nlet a = 1;\n</script>\n\n<h1>{a}</h1>\n\n<style>\nh1 { color: red }\n</style>\n";
        let chunks = chunker().chunk(src, "A.svelte");
        let types: Vec<_> = chunks
            .iter()
            .map(|c| c.chunk_type.clone().unwrap_or_default())
            .collect();
        assert_eq!(types, vec!["svelte:markup+script", "svelte:style"]);
    }

    #[test]
    fn 超大段按预算切() {
        let body: String = (0..2000).map(|i| format!("let v{i} = {i};\n")).collect();
        let src = format!("<script>\n{body}</script>\n");
        let chunks = chunker().chunk(&src, "D.vue");
        assert!(chunks.len() > 1);
        assert!(chunks.iter().all(|c| c.content.chars().count() <= 6000));
        assert!(chunker().chunk("  \n", "D.vue").is_empty());
    }
}
