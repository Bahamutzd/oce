//! JSP 系列模板切块（对应 Python `chunkers/jsp_chunker.py`）：
//! 遮蔽 `<% %>` 里的 Java 后用 html grammar 找 `<body>` 下的顶层元素作为边界，类型 `jsp:<tag>`。

use std::sync::Arc;

use oce_core::Chunk;
use once_cell::sync::Lazy;
use regex::Regex;
use tree_sitter::Node;

use crate::parsers;
use crate::recursive::{RecursiveChunker, is_meaningful};
use crate::spans::{cap_span, split_lines, trim_trailing_blank_lines};

pub const DEFAULT_MAX_CHUNK_CHARS: usize = 6_000;

static JSP_BLOCK: Lazy<Option<Regex>> = Lazy::new(|| Regex::new(r"(?s)<%.*?%>").ok());
/// Rust 的 regex 不支持反向引用，三种 XML 语法的代码标签各编一个。
static JSP_XML_CODE: Lazy<Vec<Regex>> = Lazy::new(|| {
    ["scriptlet", "expression", "declaration"]
        .iter()
        .filter_map(|kind| {
            Regex::new(&format!(
                r"(?is)(?P<open><jsp:{kind}\b[^>]*>)(?P<body>.*?)(?P<close></jsp:{kind}\s*>)"
            ))
            .ok()
        })
        .collect()
});

const CONTENT_NODE_TYPES: [&str; 3] = ["element", "script_element", "style_element"];

/// `(起始行, 标签名)`。
type Boundary = (u32, String);

pub struct JspChunker {
    fallback: Arc<RecursiveChunker>,
    max_chunk_chars: usize,
}

impl JspChunker {
    pub fn new(fallback: Arc<RecursiveChunker>) -> Self {
        Self {
            fallback,
            max_chunk_chars: DEFAULT_MAX_CHUNK_CHARS,
        }
    }

    pub fn chunk(&self, content: &str, path: &str) -> Vec<Chunk> {
        if !is_meaningful(content) {
            return Vec::new();
        }
        let lines = split_lines(content);
        if lines.is_empty() {
            return Vec::new();
        }
        let masked = mask_jsp_code(content);
        let Some(tree) = parsers::parse("html", &masked) else {
            return self.fallback.chunk(content, path);
        };
        let boundaries = content_boundaries(tree.root_node(), masked.as_bytes());
        if boundaries.is_empty() {
            return self.fallback.chunk(content, path);
        }
        self.emit(&boundaries, &lines, path)
    }

    fn emit(&self, boundaries: &[Boundary], lines: &[&str], path: &str) -> Vec<Chunk> {
        let mut chunks = Vec::new();
        for (i, (boundary_start, tag)) in boundaries.iter().enumerate() {
            // 第一段把页面指令（page/taglib）一并吞进来。
            let start = if i == 0 { 1 } else { *boundary_start };
            let end = boundaries
                .get(i + 1)
                .map_or(lines.len() as u32, |b| b.0 - 1);
            if end < start {
                continue;
            }
            let end = trim_trailing_blank_lines(lines, start, end);
            for (s, e, text) in cap_span(lines, start, end, self.max_chunk_chars) {
                if text.trim().is_empty() {
                    continue;
                }
                if let Ok(c) = Chunk::new(path, text, s, e, Some(format!("jsp:{tag}"))) {
                    chunks.push(c);
                }
            }
        }
        chunks
    }
}

/// 把嵌入的 Java 替换成空格（保留换行），行列位置不变。
fn mask_jsp_code(content: &str) -> String {
    fn blank(value: &str) -> String {
        value
            .chars()
            .map(|c| if c == '\n' { '\n' } else { ' ' })
            .collect()
    }
    let mut masked = match JSP_BLOCK.as_ref() {
        Some(re) => re
            .replace_all(content, |m: &regex::Captures| blank(&m[0]))
            .into_owned(),
        None => content.to_string(),
    };
    for re in JSP_XML_CODE.iter() {
        masked = re
            .replace_all(&masked, |m: &regex::Captures| {
                format!("{}{}{}", &m["open"], blank(&m["body"]), &m["close"])
            })
            .into_owned();
    }
    masked
}

fn is_content(node: Node) -> bool {
    CONTENT_NODE_TYPES.contains(&node.kind())
}

fn content_boundaries(root: Node, src: &[u8]) -> Vec<Boundary> {
    if let Some(body) = find_element(root, "body", src) {
        let b = direct_content_children(body, src);
        if !b.is_empty() {
            return b;
        }
    }
    let mut cursor = root.walk();
    let top_level: Vec<Node> = root
        .children(&mut cursor)
        .filter(|n| is_content(*n))
        .collect();
    if top_level.len() == 1 {
        let name = tag_name(top_level[0], src);
        if matches!(name.as_deref(), Some("html") | Some("jsp:root")) {
            let nested = direct_content_children(top_level[0], src);
            if nested.len() > 1 {
                return nested;
            }
        }
    }
    as_boundaries(&top_level, src)
}

/// 先序（文档顺序）找第一个指定标签的元素。
/// 嵌套深度由上传内容决定，不能递归，否则数万层嵌套会栈溢出；用 TreeCursor 迭代遍历。
fn find_element<'a>(node: Node<'a>, name: &str, src: &[u8]) -> Option<Node<'a>> {
    let mut cursor = node.walk();
    loop {
        let current = cursor.node();
        if is_content(current) && tag_name(current, src).as_deref() == Some(name) {
            return Some(current);
        }
        if cursor.goto_first_child() {
            continue;
        }
        loop {
            if cursor.node().id() == node.id() {
                return None;
            }
            if cursor.goto_next_sibling() {
                break;
            }
            if !cursor.goto_parent() {
                return None;
            }
        }
    }
}

fn direct_content_children(node: Node, src: &[u8]) -> Vec<Boundary> {
    let mut cursor = node.walk();
    let kids: Vec<Node> = node
        .children(&mut cursor)
        .filter(|n| is_content(*n))
        .collect();
    as_boundaries(&kids, src)
}

fn as_boundaries(nodes: &[Node], src: &[u8]) -> Vec<Boundary> {
    let mut out: Vec<Boundary> = Vec::new();
    for node in nodes {
        let line = node.start_position().row as u32 + 1;
        let tag = tag_name(*node, src).unwrap_or_else(|| "section".to_string());
        if out.last().is_some_and(|b| b.0 == line) {
            continue;
        }
        out.push((line, tag));
    }
    out
}

/// 元素的标签名：广度优先进入 start_tag / self_closing_tag 找 `tag_name`。
fn tag_name(node: Node, src: &[u8]) -> Option<String> {
    let mut cursor = node.walk();
    let mut pending: std::collections::VecDeque<Node> = node.children(&mut cursor).collect();
    while let Some(current) = pending.pop_front() {
        if current.kind() == "tag_name" {
            let text = current.utf8_text(src).ok()?;
            return Some(text.to_lowercase());
        }
        if matches!(current.kind(), "start_tag" | "self_closing_tag") {
            let mut c = current.walk();
            let kids: Vec<Node> = current.children(&mut c).collect();
            for (i, k) in kids.into_iter().enumerate() {
                pending.insert(i, k);
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spans::slice_lines;

    fn chunker() -> JspChunker {
        JspChunker::new(Arc::new(RecursiveChunker::default()))
    }

    const PAGE: &str = "<%@ page contentType=\"text/html\" %>\n<%@ taglib prefix=\"c\" uri=\"x\" %>\n<html>\n<body>\n<div id=\"a\">\n<% for (int i = 0; i < 3; i++) { %>\n  <p>${i}</p>\n<% } %>\n</div>\n<table>\n<tr><td>x</td></tr>\n</table>\n</body>\n</html>\n";

    #[test]
    fn body_顶层元素独立成块() {
        let chunks = chunker().chunk(PAGE, "a.jsp");
        let types: Vec<_> = chunks
            .iter()
            .map(|c| c.chunk_type.clone().unwrap_or_default())
            .collect();
        assert_eq!(types, vec!["jsp:div", "jsp:table"]);
        // 指令并入第一段
        assert_eq!(chunks[0].start_line, 1);
        let lines = split_lines(PAGE);
        for c in &chunks {
            assert_eq!(c.content, slice_lines(&lines, c.start_line, c.end_line));
        }
        assert!(chunks[0].content.contains("for (int i"));
    }

    #[test]
    fn 无模板结构回落() {
        let src = "public class A {\n  void f() {}\n}\n";
        let chunks = chunker().chunk(src, "A.jsp");
        assert!(!chunks.is_empty());
        assert!(
            chunks
                .iter()
                .all(|c| !c.chunk_type.as_deref().unwrap_or("").starts_with("jsp:div"))
        );
    }

    #[test]
    fn jspx_xml_语法的代码被遮蔽() {
        let src = "<jsp:root>\n<body>\n<div>a</div>\n<jsp:scriptlet>\nif (a < b) { }\n</jsp:scriptlet>\n<span>b</span>\n</body>\n</jsp:root>\n";
        let chunks = chunker().chunk(src, "a.jspx");
        assert!(chunks.len() >= 2);
    }

    #[test]
    fn 数万层嵌套不栈溢出且满足不变量() {
        let depth = 6_000; // tree-sitter-html 的闭合标签匹配随深度二次增长，再大测试太慢
        let mut src = String::from("<html>\n<body>\n");
        src.push_str(&"<div>\n".repeat(depth));
        src.push_str("x\n");
        src.push_str(&"</div>\n".repeat(depth));
        src.push_str("</body>\n</html>\n");
        // 放进小栈线程里跑：若遍历仍是递归，必然溢出。
        let handle = std::thread::Builder::new()
            .stack_size(256 * 1024)
            .spawn(move || {
                let chunks = chunker().chunk(&src, "deep.jsp");
                let lines = split_lines(&src);
                for c in &chunks {
                    assert_eq!(c.content, slice_lines(&lines, c.start_line, c.end_line));
                }
                chunks.len()
            })
            .expect("spawn");
        let _ = handle.join().expect("不应崩溃");
    }

    #[test]
    fn 空白为空() {
        assert!(chunker().chunk("\n  \n", "a.jsp").is_empty());
    }
}
