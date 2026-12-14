//! `CastChunker`：tree-sitter AST 切块（cAST 思路，对应 Python `astchunk/*` 与 `cast_chunker.py`）。
//!
//! AST 只决定边界，文本永远从源码行截取，保证「块文本 == 声明行区间原文」。
//!
//! 流程：
//! 1. 以非空白字符数为尺度，把同级 AST 节点贪心装箱成窗口（上限 `ast_max_size`）；
//! 2. 超限节点递归拆子节点；但带 body 且不超过 `max(ast_max_size, max_chunk_chars*0.67)` 的定义整体保留，
//!    避免把一个函数/类劈成两半；
//! 3. jsx/tsx 顶层的 React 组件单独成窗；
//! 4. 窗口转成行区间（消除重叠），过小区间（< `min_chunk_chars`）并入邻居，再 `cap_span` 到字符预算。
//!
//! 不支持的语言、grammar 加载失败、解析失败都回落到递归切分。`ast_overlap` 对带行号的块没有意义
//! （重叠会让两个块声明同样的行），故不使用。

use std::sync::Arc;

use oce_core::Chunk;
use tree_sitter::Node;

use crate::lang::detect_language;
use crate::parsers;
use crate::recursive::{RecursiveChunker, is_meaningful, line_of, line_offsets};
use crate::spans::{cap_span, span_chars, split_lines, trim_trailing_blank_lines};

/// 块文本上限，保证落在 embedding 客户端单输入窗口与向量库文本字段之内。
pub const DEFAULT_MAX_CHUNK_CHARS: usize = 6_000;
/// 低于该字符数的区间并入邻居：只含签名或收尾括号的块能匹配名字却回答不了问题。
pub const DEFAULT_MIN_CHUNK_CHARS: usize = 300;
/// 非空白字符占源码字符的最低比例（按支持语言实测，Swift 最低 0.67），用于把字符预算换算成非空白预算。
const MIN_NWS_DENSITY: f64 = 0.67;
/// 递归深度上限，防止病态嵌套栈溢出；到顶的节点整体作为一个窗口（之后由 `cap_span` 按行切）。
const MAX_DEPTH: usize = 96;

/// 有专用 chunker 或不走 AST 的语言。
const EXCLUDED: [&str; 5] = ["markdown", "jsp", "vue", "svelte", "html"];

pub struct CastChunker {
    max_chunk_size: usize,
    fallback: Arc<RecursiveChunker>,
    max_chunk_chars: usize,
    min_chunk_chars: usize,
    /// 实验开关：Java 类体超过窗口时按成员切分（`CHUNK_JAVA_METHOD_SPLIT`），默认关闭。
    java_method_split: bool,
}

struct Ctx<'a> {
    nws: &'a [u32],
    max: usize,
    intact: usize,
    /// Java 成员级切分：超窗口的类型声明（类/接口/枚举/record/注解类型）不再整体保留，
    /// 展开成「头部 + 各成员」装箱；成员前的注释（javadoc）与成员绑在一起。
    member_split: bool,
    /// Vue script 切分：`export default {…}`、`methods: {…}` 之类的容器超窗口时必须拆开，不能当作「带 body 的定义」整体保留。
    vue_script: bool,
}

impl Ctx<'_> {
    fn size(&self, node: Node) -> usize {
        (self.nws[node.end_byte()] - self.nws[node.start_byte()]) as usize
    }
}

/// 开放窗口：字节区间 + 非空白字符数。
struct Window {
    start: usize,
    end: usize,
    size: usize,
}

impl CastChunker {
    pub fn new(max_chunk_size: usize, fallback: Arc<RecursiveChunker>) -> Result<Self, String> {
        Self::with_limits(
            max_chunk_size,
            fallback,
            DEFAULT_MAX_CHUNK_CHARS,
            DEFAULT_MIN_CHUNK_CHARS,
        )
    }

    /// 默认参数的构造（不可失败），供装配层在参数非法时兜底。
    pub fn default_with(fallback: Arc<RecursiveChunker>) -> Self {
        Self {
            max_chunk_size: 1_500,
            fallback,
            max_chunk_chars: DEFAULT_MAX_CHUNK_CHARS,
            min_chunk_chars: DEFAULT_MIN_CHUNK_CHARS,
            java_method_split: false,
        }
    }

    /// 打开/关闭 Java 成员级切分（默认关闭，关闭时与旧行为逐位相同）。
    pub fn with_java_method_split(mut self, enabled: bool) -> Self {
        self.java_method_split = enabled;
        self
    }

    pub fn with_limits(
        max_chunk_size: usize,
        fallback: Arc<RecursiveChunker>,
        max_chunk_chars: usize,
        min_chunk_chars: usize,
    ) -> Result<Self, String> {
        if max_chunk_size == 0 {
            return Err("max_chunk_size 必须 > 0".into());
        }
        if max_chunk_chars == 0 {
            return Err("max_chunk_chars 必须 > 0".into());
        }
        if min_chunk_chars >= max_chunk_chars {
            return Err("min_chunk_chars 必须 ∈ [0, max_chunk_chars)".into());
        }
        Ok(Self {
            max_chunk_size,
            fallback,
            max_chunk_chars,
            min_chunk_chars,
            java_method_split: false,
        })
    }

    /// 该语言是否走 AST 切块（有 grammar 且 ABI 兼容，且没有专用 chunker）。
    pub fn supports(language: &str) -> bool {
        !EXCLUDED.contains(&language) && parsers::is_supported(language)
    }

    /// 整体保留的定义上限（非空白字符）：字符预算按最低密度换算，且不低于窗口大小。
    fn intact_node_size(&self) -> usize {
        self.max_chunk_size
            .max((self.max_chunk_chars as f64 * MIN_NWS_DENSITY) as usize)
    }

    /// 带作用域链的切块（等价于 `chunk_scoped(.., true)`）。
    pub fn chunk(&self, content: &str, path: &str) -> Vec<Chunk> {
        self.chunk_scoped(content, path, true)
    }

    /// `with_scope=false` 时完全跳过 AST 定位与签名字符串分配（路由层默认关闭 scope）。
    pub fn chunk_scoped(&self, content: &str, path: &str, with_scope: bool) -> Vec<Chunk> {
        if content.is_empty() {
            return Vec::new();
        }
        let Some(language) = detect_language(path) else {
            return self.fallback.chunk(content, path);
        };
        if !Self::supports(language) {
            return self.fallback.chunk(content, path);
        }
        let Some(tree) = parsers::parse(language, content) else {
            return self.fallback.chunk(content, path);
        };

        let nws = nws_prefix(content);
        let java_split = self.java_method_split && language == "java";
        let ctx = Ctx {
            nws: &nws,
            max: self.max_chunk_size,
            intact: self.intact_node_size(),
            member_split: java_split,
            vue_script: false,
        };
        let root = tree.root_node();
        let mut windows: Vec<(usize, usize)> = Vec::new();
        let top = children_of(root);
        let react = matches!(language, "jsx" | "tsx");
        assign(&top, &ctx, &mut windows, 0, react, content.as_bytes());
        if windows.is_empty() {
            return self.fallback.chunk(content, path);
        }

        let lines = split_lines(content);
        let offsets = line_offsets(content);
        let ranges = self.to_line_ranges(&windows, &offsets, &lines);
        let had_ranges = !ranges.is_empty();
        let mut chunks = Vec::new();
        for (start, end) in self.merge_small(ranges, &lines) {
            for (s, e, text) in cap_span(&lines, start, end, self.max_chunk_chars) {
                if text.trim().is_empty() {
                    continue;
                }
                if let Ok(c) = Chunk::new(path, text, s, e, Some("ast".into())) {
                    chunks.push(if with_scope || java_split {
                        c.with_scope(scope_chain(root, content, &offsets, s, java_split))
                    } else {
                        c
                    });
                }
            }
        }
        if !chunks.is_empty() {
            return chunks;
        }
        // 解析成功但所有行都超出字符预算：压缩包或单行生成产物，退回递归只会按字符切回来，所以不产出。
        if had_ranges && lines.iter().any(|l| is_meaningful(l)) {
            return Vec::new();
        }
        self.fallback.chunk(content, path)
    }

    /// Vue `<script>` 内文的切块区间（相对内文的 1 基行号闭区间，升序、不重叠）。
    /// `language` 取 javascript / typescript / jsx / tsx；解析失败或没有窗口返回 `None`（调用方沿用整段）。
    /// 与普通 AST 切块的区别：超窗口的 `export default {…}` / `methods: {…}` / `defineComponent({…})` 容器不整体保留，
    /// 逐个方法装箱；其余函数、声明沿用 cAST 规则（≤ intact 且带 body 的整体保留，更长的再递归）。
    pub(crate) fn script_ranges(&self, inner: &str, language: &str) -> Option<Vec<(u32, u32)>> {
        if !parsers::is_supported(language) {
            return None;
        }
        let tree = parsers::parse(language, inner)?;
        let nws = nws_prefix(inner);
        let ctx = Ctx {
            nws: &nws,
            max: self.max_chunk_size,
            intact: self.intact_node_size(),
            member_split: false,
            vue_script: true,
        };
        let top = children_of(tree.root_node());
        let mut windows: Vec<(usize, usize)> = Vec::new();
        assign(&top, &ctx, &mut windows, 0, false, inner.as_bytes());
        if windows.is_empty() {
            return None;
        }
        let lines = split_lines(inner);
        let offsets = line_offsets(inner);
        let ranges = self.to_line_ranges(&windows, &offsets, &lines);
        let merged = self.merge_small(ranges, &lines);
        (!merged.is_empty()).then_some(merged)
    }

    /// 字节窗口 → 升序、互不重叠的 1 基行区间。
    ///
    /// 两个窗口可能起止在同一行（一行里有多条语句被装进不同窗口）；后者的起点后移到前者结束行的下一行，
    /// 被完全覆盖的丢弃，这样并集仍覆盖输入。
    fn to_line_ranges(
        &self,
        windows: &[(usize, usize)],
        offsets: &[usize],
        lines: &[&str],
    ) -> Vec<(u32, u32)> {
        let total = lines.len() as u32;
        let mut raw: Vec<(u32, u32)> = windows
            .iter()
            .filter(|(s, e)| e > s)
            .map(|&(s, e)| {
                let start = line_of(offsets, s).min(total);
                let end = line_of(offsets, e - 1).min(total).max(start);
                (start, trim_trailing_blank_lines(lines, start, end))
            })
            .collect();
        raw.sort_unstable();
        let mut out: Vec<(u32, u32)> = Vec::new();
        let mut prev_end = 0u32;
        for (mut start, end) in raw {
            if end <= prev_end {
                continue;
            }
            if start <= prev_end {
                start = prev_end + 1;
            }
            out.push((start, end));
            prev_end = end;
        }
        out
    }

    /// 把过小的区间并入邻居，保持顺序与覆盖：已 < 下限的前一个吞并当前；自身过小的贴到前一个。
    fn merge_small(&self, ranges: Vec<(u32, u32)>, lines: &[&str]) -> Vec<(u32, u32)> {
        if self.min_chunk_chars == 0 {
            return ranges;
        }
        let mut merged: Vec<(u32, u32)> = Vec::new();
        for (start, end) in ranges {
            if let Some(&(prev_start, prev_end)) = merged.last() {
                if end <= prev_end {
                    continue;
                }
                if span_chars(lines, prev_start, prev_end) < self.min_chunk_chars
                    || span_chars(lines, start, end) < self.min_chunk_chars
                {
                    if let Some(last) = merged.last_mut() {
                        last.1 = end;
                    }
                    continue;
                }
            }
            merged.push((start, end));
        }
        merged
    }
}

/// 字节偏移 → 该位置之前的非空白字符数（按字符而非字节计数，与 Python `len` 口径一致）。
fn nws_prefix(content: &str) -> Vec<u32> {
    let mut prefix = Vec::with_capacity(content.len() + 1);
    let mut count = 0u32;
    prefix.push(0);
    for &b in content.as_bytes() {
        // 续字节不是新字符；ASCII 空白不计，多字节字符计 1。
        if b & 0xC0 != 0x80 && !b.is_ascii_whitespace() {
            count += 1;
        }
        prefix.push(count);
    }
    prefix
}

fn children_of(node: Node) -> Vec<Node> {
    let mut cursor = node.walk();
    node.children(&mut cursor).collect()
}

fn flush(cur: &mut Option<Window>, windows: &mut Vec<(usize, usize)>) {
    if let Some(w) = cur.take() {
        windows.push((w.start, w.end));
    }
}

/// 把一组同级节点装箱成窗口。
fn assign(
    nodes: &[Node],
    ctx: &Ctx,
    windows: &mut Vec<(usize, usize)>,
    depth: usize,
    react_top: bool,
    src: &[u8],
) {
    let mut cur: Option<Window> = None;
    // 成员级切分时：已看到、尚未归入窗口的前导注释（起点字节, 非空白字符数），与紧随其后的成员一起装箱。
    let mut lead: Option<(usize, usize)> = None;
    for (i, &node) in nodes.iter().enumerate() {
        let own_size = ctx.size(node);
        if ctx.member_split
            && is_comment(node)
            && i + 1 < nodes.len()
            && !(i > 0 && nodes[i - 1].end_position().row == node.start_position().row)
        {
            lead = Some(match lead {
                Some((start, size)) => (start, size + own_size),
                None => (node.start_byte(), own_size),
            });
            continue;
        }
        let lead_start = lead.map(|(start, _)| start);
        let (start, size) = match lead.take() {
            Some((start, lead_size)) => (start, lead_size + own_size),
            None => (node.start_byte(), own_size),
        };
        // 前导注释单独成窗（成员本身要被拆开时）。
        let flush_lead = |windows: &mut Vec<(usize, usize)>| {
            if let Some(ls) = lead_start {
                windows.push((ls, node.start_byte()));
            }
        };
        if ctx.member_split && own_size > ctx.max && is_java_type(node) {
            flush(&mut cur, windows);
            flush_lead(windows);
            split_type_members(node, ctx, windows, depth, src);
            continue;
        }
        if react_top && is_react_component(node, src) {
            flush(&mut cur, windows);
            if size <= ctx.intact {
                windows.push((node.start_byte(), node.end_byte()));
            } else {
                split_oversized(node, ctx, windows, depth, src);
            }
            continue;
        }
        if size > ctx.max {
            flush(&mut cur, windows);
            if size <= ctx.intact
                && carries_body(node, 3)
                && !(ctx.vue_script && is_container(node))
            {
                windows.push((start, node.end_byte()));
            } else {
                flush_lead(windows);
                split_oversized(node, ctx, windows, depth, src);
            }
            continue;
        }
        match cur.as_mut() {
            Some(w) if w.size + size <= ctx.max => {
                w.end = node.end_byte();
                w.size += size;
            }
            Some(_) => {
                flush(&mut cur, windows);
                cur = Some(Window {
                    start,
                    end: node.end_byte(),
                    size,
                });
            }
            None => {
                cur = Some(Window {
                    start,
                    end: node.end_byte(),
                    size,
                });
            }
        }
    }
    flush(&mut cur, windows);
}

fn is_comment(node: Node) -> bool {
    matches!(node.kind(), "line_comment" | "block_comment")
}

/// Java 的类型声明：类、接口、枚举、record、注解类型。
fn is_java_type(node: Node) -> bool {
    matches!(
        node.kind(),
        "class_declaration"
            | "interface_declaration"
            | "enum_declaration"
            | "record_declaration"
            | "annotation_type_declaration"
    )
}

/// 把类型声明展平成「头部各部件 + 类体内各成员」再装箱：头部（注解、修饰符、`class X extends Y`、`{`）
/// 与首批成员同窗，成员按窗口上限贪心合并（getter/字段这类小成员合成「字段组」），超窗口的方法照旧
/// 按 `intact` 整体保留或递归；内部类型超窗口时同样展开。
fn split_type_members(
    node: Node,
    ctx: &Ctx,
    windows: &mut Vec<(usize, usize)>,
    depth: usize,
    src: &[u8],
) {
    let mut flat: Vec<Node> = Vec::new();
    for child in children_of(node) {
        if child.kind().ends_with("_body") {
            flat.extend(children_of(child));
        } else {
            flat.push(child);
        }
    }
    if flat.is_empty() || depth >= MAX_DEPTH {
        windows.push((node.start_byte(), node.end_byte()));
    } else {
        assign(&flat, ctx, windows, depth + 1, false, src);
    }
}

/// Vue script 里的「容器」：超窗口时必须拆开的包装层（`export default {…}`、对象字面量、
/// `methods: {…}` 这种值是对象的键值对、`defineComponent({…})` 这种直接被 export 的调用）。
fn is_container(node: Node) -> bool {
    match node.kind() {
        "export_statement" | "object" | "arguments" => true,
        "pair" => node
            .child_by_field_name("value")
            .is_some_and(|v| v.kind() == "object"),
        "call_expression" => node
            .parent()
            .is_some_and(|p| p.kind() == "export_statement"),
        _ => false,
    }
}

/// 超限节点：有子节点就递归拆，叶子或太深则整体作为一个窗口。
fn split_oversized(
    node: Node,
    ctx: &Ctx,
    windows: &mut Vec<(usize, usize)>,
    depth: usize,
    src: &[u8],
) {
    let kids = children_of(node);
    if kids.is_empty() || depth >= MAX_DEPTH {
        windows.push((node.start_byte(), node.end_byte()));
    } else {
        assign(&kids, ctx, windows, depth + 1, false, src);
    }
}

/// 作用域链最多保留的层数（取最内层）与单层签名的字符上限：嵌入文本里这一行只是线索，不该喧宾夺主。
const MAX_SCOPE_DEPTH: usize = 4;
const MAX_SCOPE_SIGNATURE_CHARS: usize = 100;

/// 声明了名字/类型/declarator 并带 `body` 的节点才算作用域（类、函数、impl、模块……）；
/// 靠语法字段识别而非逐语言的节点表，闭包、控制流语句没有这些字段，不会混入。
fn is_scope_node(node: Node) -> bool {
    node.is_named()
        && node.child_by_field_name("body").is_some()
        && ["name", "type", "declarator"]
            .iter()
            .any(|field| node.child_by_field_name(field).is_some())
}

/// 节点首行去掉行尾的 `{` / `:` 后的签名文本。
fn signature_line(node: Node, content: &str, offsets: &[usize], java: bool) -> String {
    let text = content
        .get(node.start_byte()..node.end_byte())
        .unwrap_or("");
    let mut line = text.lines().next().unwrap_or("");
    // Java 声明常以独占一行的注解开头（`@Service`）；改取名字所在行（`public class X extends Y {`）。
    let name_line = java
        .then(|| node.child_by_field_name("name"))
        .flatten()
        .and_then(|n| offsets.get(n.start_position().row).copied())
        .and_then(|begin| content.get(begin..))
        .and_then(|rest| rest.split('\n').next());
    if let Some(l) = name_line {
        line = l;
    }
    let line = line.trim().trim_end_matches(['{', ':']).trim_end();
    line.chars().take(MAX_SCOPE_SIGNATURE_CHARS).collect()
}

/// 以第 `line` 行首个非空白字符为起点向上找「起点早于该行」的作用域祖先，拼成 `外层 > 内层`。
/// 起点就在该行的定义已在块文本里，不重复列出。
fn scope_chain(
    root: Node,
    content: &str,
    offsets: &[usize],
    line: u32,
    java: bool,
) -> Option<String> {
    let row_start = *offsets.get(line as usize - 1)?;
    let row = content.get(row_start..)?.split('\n').next()?;
    let position = row_start + (row.len() - row.trim_start().len());
    let mut node = root.descendant_for_byte_range(position, position)?;
    let mut chain: Vec<String> = Vec::new();
    loop {
        if (node.start_position().row as u32) + 1 < line && is_scope_node(node) {
            let signature = signature_line(node, content, offsets, java);
            if !signature.is_empty() {
                chain.push(signature);
            }
        }
        match node.parent() {
            Some(parent) => node = parent,
            None => break,
        }
    }
    chain.truncate(MAX_SCOPE_DEPTH);
    chain.reverse();
    (!chain.is_empty()).then(|| chain.join(" > "))
}

/// 节点是否「带主体」：有 `body` 字段，或（浅层内）有 block/body/suite 之类的子节点。
fn carries_body(node: Node, depth: usize) -> bool {
    if node.child_by_field_name("body").is_some() {
        return true;
    }
    let mut cursor = node.walk();
    for child in node.children(&mut cursor) {
        let kind = child.kind();
        if kind.ends_with("body")
            || kind.ends_with("block")
            || matches!(
                kind,
                "suite"
                    | "declaration_list"
                    | "compound_statement"
                    | "field_declaration_list"
                    | "do_block"
            )
        {
            return true;
        }
        if depth > 0 && child.is_named() && carries_body(child, depth - 1) {
            return true;
        }
    }
    false
}

/// jsx/tsx 顶层的 React 组件：PascalCase 命名的函数/类/变量声明，且含 JSX 或继承 Component。
fn is_react_component(node: Node, src: &[u8]) -> bool {
    let decl = if node.kind() == "export_statement" {
        node.child_by_field_name("declaration").unwrap_or(node)
    } else {
        node
    };
    let name = match decl.kind() {
        "function_declaration" | "class_declaration" | "generator_function_declaration" => {
            decl.child_by_field_name("name")
        }
        "lexical_declaration" | "variable_declaration" => {
            let mut cursor = decl.walk();
            let first = decl
                .children(&mut cursor)
                .find(|c| c.kind() == "variable_declarator");
            first.and_then(|d| d.child_by_field_name("name"))
        }
        _ => None,
    };
    let Some(name) = name else {
        return false;
    };
    let pascal = name
        .utf8_text(src)
        .ok()
        .and_then(|t| t.chars().next())
        .is_some_and(char::is_uppercase);
    pascal && (contains_jsx(decl) || extends_component(decl, src))
}

fn extends_component(node: Node, src: &[u8]) -> bool {
    node.kind() == "class_declaration"
        && node
            .utf8_text(src)
            .is_ok_and(|t| t.lines().next().is_some_and(|l| l.contains("Component")))
}

fn contains_jsx(node: Node) -> bool {
    let mut cursor = node.walk();
    let mut depth = 0usize;
    loop {
        if cursor.node().kind().starts_with("jsx_") {
            return true;
        }
        if cursor.goto_first_child() {
            depth += 1;
            continue;
        }
        loop {
            if depth == 0 {
                return false;
            }
            if cursor.goto_next_sibling() {
                break;
            }
            if !cursor.goto_parent() {
                return false;
            }
            depth -= 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spans::slice_lines;

    fn chunker(max: usize) -> CastChunker {
        CastChunker::with_limits(max, Arc::new(RecursiveChunker::default()), 6000, 0).unwrap()
    }

    fn check(chunks: &[Chunk], content: &str) {
        let lines = split_lines(content);
        let mut prev = 0;
        for c in chunks {
            assert_eq!(c.content, slice_lines(&lines, c.start_line, c.end_line));
            assert!(c.start_line > prev);
            assert!(c.content.chars().count() <= 6000);
            prev = c.end_line;
        }
    }

    #[test]
    fn 深层嵌套不栈溢出且满足不变量() {
        let depth = 20_000;
        let cases = [
            (
                "deep.py",
                format!("x = {}1{}\n", "(".repeat(depth), ")".repeat(depth)),
            ),
            (
                "deep.js",
                format!("const a = {}1{};\n", "[".repeat(depth), "]".repeat(depth)),
            ),
            (
                "deep.json",
                format!("{}1{}\n", "[".repeat(depth), "]".repeat(depth)),
            ),
        ];
        for (path, src) in cases {
            // 小栈线程：遍历若无界递归必然溢出。
            let handle = std::thread::Builder::new()
                .stack_size(512 * 1024)
                .spawn(move || {
                    let chunks = chunker(200).chunk(&src, path);
                    let lines = split_lines(&src);
                    for c in &chunks {
                        assert_eq!(c.content, slice_lines(&lines, c.start_line, c.end_line));
                    }
                })
                .expect("spawn");
            handle.join().expect("不应崩溃");
        }
    }

    #[test]
    fn python_函数各自成块() {
        let src = "import os\n\ndef a():\n    x = 1\n    return x\n\ndef b():\n    y = 2\n    return y\n\nclass C:\n    def m(self):\n        return 3\n";
        let chunks = chunker(40).chunk(src, "m.py");
        check(&chunks, src);
        assert!(chunks.len() >= 3, "{chunks:?}");
        assert!(
            chunks
                .iter()
                .all(|c| c.chunk_type.as_deref() == Some("ast"))
        );
        assert!(chunks.iter().any(|c| c.content.contains("def a")));
    }

    #[test]
    fn 定义整体保留() {
        let body: String = (0..30)
            .map(|i| format!("    value_{i} = compute({i})\n"))
            .collect();
        let src = format!("def big():\n{body}\ndef small():\n    return 1\n");
        // 窗口 100 非空白字符，函数约 500 > 100 但 < intact(4020)：整体保留。
        let chunks = chunker(100).chunk(&src, "m.py");
        check(&chunks, &src);
        assert!(
            chunks
                .iter()
                .any(|c| c.start_line == 1 && c.content.contains("value_29"))
        );
    }

    #[test]
    fn 合并过小区间() {
        let src = "def a():\n    return 1\n\ndef b():\n    return 2\n";
        let c = CastChunker::new(10, Arc::new(RecursiveChunker::default())).unwrap();
        let chunks = c.chunk(src, "m.py");
        assert_eq!(chunks.len(), 1);
        check(&chunks, src);
    }

    #[test]
    fn rust_go_java_ts() {
        let samples = [
            (
                "a.rs",
                "fn a() -> i32 {\n    1\n}\n\nstruct S {\n    x: i32,\n}\n\nimpl S {\n    fn m(&self) -> i32 {\n        self.x\n    }\n}\n",
            ),
            (
                "a.go",
                "package main\n\nfunc a() int {\n\treturn 1\n}\n\ntype S struct {\n\tx int\n}\n\nfunc (s S) m() int {\n\treturn s.x\n}\n",
            ),
            (
                "A.java",
                "package p;\n\npublic class A {\n    int x;\n    public int m() {\n        return x;\n    }\n    public int n() {\n        return 2;\n    }\n}\n",
            ),
            (
                "a.ts",
                "interface I {\n  a: number\n}\n\nexport function f(i: I): number {\n  return i.a\n}\n\nexport class K {\n  m() {\n    return 1\n  }\n}\n",
            ),
        ];
        for (path, src) in samples {
            let chunks = chunker(30).chunk(src, path);
            assert!(!chunks.is_empty(), "{path}");
            assert!(
                chunks
                    .iter()
                    .all(|c| c.chunk_type.as_deref() == Some("ast")),
                "{path} 应走 AST（grammar 不可用会回落递归）"
            );
            check(&chunks, src);
        }
    }

    #[test]
    fn 块带作用域链() {
        let body: String = (0..150)
            .map(|i| {
                format!(
                    "        self.value_{i} = compute(self.value_{}) + 1\n",
                    i.max(1) - 1
                )
            })
            .collect();
        let src = format!(
            "class Flask(App):\n    def wsgi_app(self, environ, start_response):\n{body}\n    def other(self):\n        return 1\n\ndef top():\n    return 2\n"
        );
        let chunks = chunker(40).chunk(&src, "a.py");
        check(&chunks, &src);
        // 被切开的方法体：链上有类与方法；顶层函数没有作用域。
        assert!(
            chunks.iter().any(|c| c.scope.as_deref()
                == Some("class Flask(App) > def wsgi_app(self, environ, start_response)")),
            "{:?}",
            chunks
                .iter()
                .map(|c| (&c.scope, c.start_line))
                .collect::<Vec<_>>()
        );
        assert!(
            chunks
                .iter()
                .any(|c| c.content.contains("def top") && c.scope.is_none())
        );
        assert!(
            chunks
                .iter()
                .all(|c| c.scope.as_deref().is_none_or(|s| !s.contains("compute")))
        );
    }

    #[test]
    fn react_组件独立成块() {
        let src = "import React from 'react'\n\nexport function Header() {\n  return <header>Header</header>\n}\n\nexport const Footer: React.FC = () => {\n  return <footer>Footer</footer>\n}\n";
        let chunks = chunker(40).chunk(src, "src/App.tsx");
        check(&chunks, src);
        assert!(
            chunks
                .iter()
                .any(|c| c.content.contains("function Header") && !c.content.contains("Footer"))
        );
        assert!(
            chunks
                .iter()
                .any(|c| c.content.contains("const Footer") && !c.content.contains("Header"))
        );
    }

    #[test]
    fn 不支持语言与空文件() {
        let c = chunker(100);
        assert!(c.chunk("", "a.py").is_empty());
        let chunks = c.chunk("key: value\nother: thing\n", "a.yaml");
        assert_eq!(chunks[0].chunk_type.as_deref(), Some("recursive"));
        let chunks = c.chunk("hello world\n", "noext");
        assert_eq!(chunks[0].chunk_type.as_deref(), Some("recursive"));
    }

    #[test]
    fn 超长单行被丢弃() {
        let src = format!("x = 1\nblob = \"{}\"\ny = 2\n", "a".repeat(7000));
        let chunks = chunker(1500).chunk(&src, "a.py");
        check(&chunks, &src);
        assert!(chunks.iter().all(|c| !c.content.contains("aaaa")));
    }

    #[test]
    fn 所有声明的语言grammar可用() {
        for lang in [
            "python",
            "javascript",
            "typescript",
            "tsx",
            "jsx",
            "java",
            "csharp",
            "c",
            "cpp",
            "go",
            "rust",
            "ruby",
            "php",
            "kotlin",
            "swift",
            "scala",
            "bash",
            "lua",
        ] {
            assert!(CastChunker::supports(lang), "grammar 不可用: {lang}");
        }
    }

    #[test]
    fn 关闭作用域与开启后清空等价() {
        let long_fn: String = (0..120)
            .map(|i| format!("        total += compute({i}) + helper({i})\n"))
            .collect();
        let py = format!(
            "class A:\n    class B:\n        def deep(self):\n{long_fn}\n    def other(self):\n        return 1\n\ndef top():\n    return 2\n"
        );
        let rs = "struct S;\nimpl S {\n    fn a(&self) -> i32 {\n        1\n    }\n    fn b(&self) -> i32 {\n        2\n    }\n}\nmod m {\n    pub fn f() {\n        let x = 1;\n    }\n}\n";
        let java = "package p;\npublic class A {\n    public int m() {\n        return 1;\n    }\n    static class In {\n        void q() {\n            int y = 2;\n        }\n    }\n}\n";
        let samples: [(&str, &str); 3] = [("a.py", &py), ("a.rs", rs), ("A.java", java)];
        for (path, src) in samples {
            for size in [20, 40, 1500] {
                let c = chunker(size);
                let on = c.chunk_scoped(src, path, true);
                let off = c.chunk_scoped(src, path, false);
                assert!(!on.is_empty(), "{path}");
                assert_eq!(on.len(), off.len(), "{path}");
                for (a, b) in on.iter().zip(&off) {
                    assert!(b.scope.is_none());
                    let mut a2 = a.clone();
                    a2.scope = None;
                    assert_eq!(&a2, b, "{path}");
                }
                assert_eq!(on, c.chunk(src, path));
            }
        }
    }
}
