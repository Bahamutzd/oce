//! 路由层不变量测试：多语言样例 + 伪随机输入，校验
//! 文本 == 行区间原文、区间升序不重叠、每块 ≤ 6000 字符、类型符合预期。

use oce_chunk::build_chunker;
use oce_chunk::spans::split_lines;
use oce_config::ChunkingSettings;
use oce_core::Chunk;
use oce_core::ports::Chunker;

fn router() -> std::sync::Arc<dyn Chunker> {
    build_chunker(&ChunkingSettings::default())
}

fn assert_invariants(chunks: &[Chunk], content: &str, label: &str) {
    let lines = split_lines(content);
    let mut prev_end = 0u32;
    for c in chunks {
        assert!(
            c.start_line >= 1 && c.end_line >= c.start_line,
            "{label}: 行号非法 {c:?}"
        );
        assert!(c.end_line as usize <= lines.len(), "{label}: 越界 {c:?}");
        let expected = lines[c.start_line as usize - 1..c.end_line as usize].join("\n");
        assert_eq!(c.content, expected, "{label}: 文本与行区间不一致");
        assert!(
            c.start_line > prev_end,
            "{label}: 区间未升序或重叠 prev_end={prev_end} {c:?}"
        );
        assert!(c.content.chars().count() <= 6000, "{label}: 超预算");
        assert!(!c.content.contains('\r'), "{label}: 残留回车");
        prev_end = c.end_line;
    }
}

fn big(prefix: &str, n: usize, f: impl Fn(usize) -> String) -> String {
    let mut s = prefix.to_string();
    for i in 0..n {
        s.push_str(&f(i));
    }
    s
}

fn samples() -> Vec<(&'static str, String, &'static str)> {
    vec![
        (
            "svc/app.py",
            big("import os\n\n", 120, |i| {
                format!(
                    "class C{i}:\n    def m(self, x):\n        total = x + {i}\n        return total\n\n@app.get('/p{i}')\nasync def ep{i}():\n    return {i}\n\n"
                )
            }),
            "ast",
        ),
        (
            "ui/App.tsx",
            big("import React from 'react'\n\n", 80, |i| {
                format!(
                    "export function Comp{i}() {{\n  const v = {i}\n  return <div className=\"c{i}\">{{v}}</div>\n}}\n\n"
                )
            }),
            "ast",
        ),
        (
            "src/lib.rs",
            big("use std::fmt;\n\n", 120, |i| {
                format!(
                    "pub struct S{i} {{\n    pub x: i32,\n}}\n\nimpl S{i} {{\n    pub fn get(&self) -> i32 {{\n        self.x + {i}\n    }}\n}}\n\n"
                )
            }),
            "ast",
        ),
        (
            "main.go",
            big("package main\n\n", 120, |i| {
                format!(
                    "func f{i}(a int) int {{\n\tif a > {i} {{\n\t\treturn a\n\t}}\n\treturn {i}\n}}\n\n"
                )
            }),
            "ast",
        ),
        (
            "A.java",
            format!(
                "package p;\n\npublic class A {{\n{}}}\n",
                big("", 200, |i| format!(
                    "    public int m{i}(int x) {{\n        return x * {i};\n    }}\n\n"
                ))
            ),
            "ast",
        ),
        (
            "docs/guide.md",
            big("", 100, |i| {
                format!(
                    "## Section {i}\n\nSome explanatory text for section {i}.\n\n```sh\n# comment {i}\necho {i}\n```\n\n"
                )
            }),
            "markdown",
        ),
        (
            "C.vue",
            format!(
                "<template>\n  <div>\n{}  </div>\n</template>\n\n<script>\nexport default {{}}\n</script>\n\n<style>\n.a {{ color: red }}\n</style>\n",
                big("", 300, |i| format!("    <span>item {i}</span>\n"))
            ),
            "vue",
        ),
        (
            "page.jsp",
            format!(
                "<%@ page language=\"java\" %>\n<html>\n<body>\n{}</body>\n</html>\n",
                big("", 100, |i| format!(
                    "<div id=\"d{i}\">\n<% int a{i} = {i}; %>\n<p>${{a{i}}}</p>\n</div>\n"
                ))
            ),
            "jsp",
        ),
        (
            "notes.txt",
            big("", 600, |i| {
                format!("plain text line number {i} with several words\n")
            }),
            "recursive",
        ),
        (
            "data.yaml",
            big("", 800, |i| format!("key{i}: value{i}\n")),
            "recursive",
        ),
    ]
}

#[test]
fn 多语言样例满足不变量() {
    let r = router();
    for (path, content, prefix) in samples() {
        let chunks = r.chunk(&content, path);
        assert!(!chunks.is_empty(), "{path} 应产生块");
        assert_invariants(&chunks, &content, path);
        for c in &chunks {
            let t = c.chunk_type.as_deref().unwrap_or("");
            assert!(t.starts_with(prefix), "{path}: 类型 {t} 不以 {prefix} 开头");
        }
        // 大文件应被切成多块
        assert!(chunks.len() > 1, "{path} 应被切成多块");
    }
}

#[test]
fn crlf_与_lf_产出一致行区间() {
    let r = router();
    for (path, content, _) in samples() {
        let crlf = content.replace('\n', "\r\n");
        let a = r.chunk(&content, path);
        let b = r.chunk(&crlf, path);
        assert_invariants(&b, &crlf, path);
        assert_eq!(a.len(), b.len(), "{path}: CRLF 块数不同");
        for (x, y) in a.iter().zip(&b) {
            assert_eq!(
                (x.start_line, x.end_line),
                (y.start_line, y.end_line),
                "{path}"
            );
            assert_eq!(x.content_hash, y.content_hash, "{path}");
        }
    }
}

#[test]
fn 空文件与纯空白() {
    let r = router();
    for path in ["a.py", "a.md", "a.txt", "a.vue", "a.jsp", "a.rs"] {
        assert!(r.chunk("", path).is_empty());
        assert!(r.chunk(" \n\r\n\t\n", path).is_empty());
    }
}

#[test]
fn 超长行不破坏不变量() {
    let r = router();
    let long = "z".repeat(20_000);
    for path in [
        "a.py", "a.ts", "a.rs", "a.go", "a.java", "a.md", "a.txt", "a.vue",
    ] {
        let content = format!("first line text\n{long}\nlast line text\n");
        let chunks = r.chunk(&content, path);
        assert_invariants(&chunks, &content, path);
        assert!(chunks.iter().all(|c| !c.content.contains("zzzz")), "{path}");
    }
    // 只有超长行：无块
    assert!(
        r.chunk(&long, "a.txt").is_empty()
            || r.chunk(&long, "a.txt")
                .iter()
                .all(|c| c.content.chars().count() <= 6000)
    );
}

/// 简单 LCG，保证测试可复现。
struct Lcg(u64);
impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 33
    }
}

#[test]
fn 随机输入不变量() {
    let r = router();
    let fragments = [
        "def f(x):",
        "    return x",
        "}",
        "{",
        "fn main() {",
        "# Title",
        "## Sub",
        "```",
        "<div>",
        "</div>",
        "<% x %>",
        "<template>",
        "</template>",
        "<script>",
        "class A:",
        "",
        "  ",
        "const a = () => {",
        "中文注释行",
        "func g() {",
        "\t\treturn 1",
        "public void m() {",
        "text text text text",
        "<p>hi</p>",
        "; ; ;",
        "'''",
    ];
    let paths = [
        "a.py", "a.ts", "a.tsx", "a.rs", "a.go", "A.java", "a.md", "a.vue", "a.jsp", "a.txt",
        "a.html", "a.c", "a.rb", "a.php", "a.kt", "a.swift", "a.scala", "a.sh", "a.lua", "a.cs",
        "a.cpp", "a.js", "a.jsx",
    ];
    let mut rng = Lcg(42);
    for round in 0..12 {
        let n = (rng.next() % 150) as usize + 1;
        let crlf = round % 3 == 0;
        let mut content = String::new();
        for _ in 0..n {
            content.push_str(fragments[(rng.next() as usize) % fragments.len()]);
            content.push_str(if crlf { "\r\n" } else { "\n" });
        }
        for path in paths {
            let chunks = r.chunk(&content, path);
            assert_invariants(&chunks, &content, &format!("{path}#{round}"));
        }
    }
}

#[test]
fn chunk_type_与_hash() {
    let r = router();
    let chunks = r.chunk("def a():\n    return 1\n", "a.py");
    assert_eq!(chunks.len(), 1);
    assert_eq!(chunks[0].chunk_type.as_deref(), Some("ast"));
    assert_eq!(
        chunks[0].content_hash,
        Chunk::compute_hash(&chunks[0].content)
    );
}
