//! 路径文档生成器（对应 Python `domain/services/path_document_builder.py`）：为路径索引构建可泛化的语义文档。
//!
//! 只使用路径自身的结构信息（目录/文件名/扩展名分词）加上「扩展名 → 类型」这层对任意仓库都成立的通用语义，
//! 不注入具体文件名或技术栈的先验知识，避免路径索引退化为对某个基准仓库的记忆。

/// 扩展名 → 类型语义；按顺序取第一个匹配的后缀。
const EXTENSION_SEMANTICS: &[(&str, &str)] = &[
    (".rs", "Rust source code 源码"),
    (".py", "Python source code 源码"),
    (".ts", "TypeScript source code 源码"),
    (".tsx", "TypeScript React JSX component 组件 源码"),
    (".js", "JavaScript source code 源码"),
    (".jsx", "JavaScript React JSX component 组件 源码"),
    (".vue", "Vue component 组件 源码"),
    (".go", "Go source code 源码"),
    (".java", "Java source code 源码"),
    (".kt", "Kotlin source code 源码"),
    (".rb", "Ruby source code 源码"),
    (".php", "PHP source code 源码"),
    (".cs", "C# source code 源码"),
    (".cpp", "C++ source code 源码"),
    (".c", "C source code 源码"),
    (".h", "C/C++ header 头文件"),
    (".json", "JSON configuration data 配置 数据"),
    (".toml", "TOML configuration 配置"),
    (".yaml", "YAML configuration 配置"),
    (".yml", "YAML configuration 配置"),
    (".ini", "INI configuration 配置"),
    (".md", "Markdown documentation 文档"),
    (".rst", "reStructuredText documentation 文档"),
    (".sql", "SQL database schema query 数据库 查询"),
];

/// 把路径拆成小写 token（目录、文件名片段、camelCase 边界），保序去重。
fn tokenize(path: &str) -> Vec<String> {
    let mut tokens: Vec<String> = Vec::new();
    for part in path.split(['/', '\\', '.', '_', '-']) {
        if part.is_empty() {
            continue;
        }
        for piece in split_camel(part) {
            let piece = piece.trim().to_lowercase();
            if !piece.is_empty() && !tokens.contains(&piece) {
                tokens.push(piece);
            }
        }
    }
    tokens
}

/// 在「小写字母/数字 → 大写字母」处切开。
fn split_camel(part: &str) -> Vec<&str> {
    let mut pieces = Vec::new();
    let mut start = 0;
    let mut prev: Option<char> = None;
    for (i, ch) in part.char_indices() {
        if let Some(p) = prev {
            if (p.is_lowercase() || p.is_ascii_digit()) && ch.is_uppercase() {
                pieces.push(&part[start..i]);
                start = i;
            }
        }
        prev = Some(ch);
    }
    pieces.push(&part[start..]);
    pieces
}

/// 构建路径索引的 embedding 文本：完整路径 + 文件名 + 主干 + 结构化 token + 扩展名类型语义。
pub fn build_path_document(path: &str) -> String {
    let normalized = path.replace('\\', "/");
    let filename = normalized.rsplit('/').next().unwrap_or("");
    let stem = filename.split('.').next().unwrap_or("");

    let mut parts: Vec<String> = vec![normalized.clone(), filename.to_string()];
    if !stem.is_empty() && stem != filename {
        parts.push(stem.to_string());
    }
    parts.extend(tokenize(&normalized));
    if let Some((_, keywords)) = EXTENSION_SEMANTICS
        .iter()
        .find(|(ext, _)| filename.ends_with(ext))
    {
        parts.push((*keywords).to_string());
    }

    let mut ordered: Vec<String> = Vec::new();
    for part in parts {
        if !part.is_empty() && !ordered.contains(&part) {
            ordered.push(part);
        }
    }
    ordered.join(" ")
}

/// 路径是否应被索引：排除依赖/构建目录与二进制、媒体等非文本文件。
pub fn is_indexable_path(path: &str) -> bool {
    const EXCLUDE_PATTERNS: [&str; 8] = [
        "node_modules/",
        ".git/",
        "dist/",
        "build/",
        "target/",
        "__pycache__/",
        ".pytest_cache/",
        ".venv/",
    ];
    const EXCLUDE_EXTENSIONS: [&str; 15] = [
        ".png", ".jpg", ".jpeg", ".gif", ".svg", ".ico", ".woff", ".woff2", ".ttf", ".eot", ".zip",
        ".tar", ".gz", ".exe", ".dll",
    ];
    if EXCLUDE_PATTERNS.iter().any(|p| path.contains(p)) {
        return false;
    }
    // Python 版漏了 .so/.dylib（列表里有但此处补齐，保持原意：二进制库不索引）。
    !(EXCLUDE_EXTENSIONS.iter().any(|e| path.ends_with(e))
        || path.ends_with(".so")
        || path.ends_with(".dylib"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn 路径文档包含各部分() {
        let doc = build_path_document("src/oce/UserService.py");
        assert!(doc.starts_with("src/oce/UserService.py UserService.py UserService"));
        for token in ["src", "oce", "user", "service", "py"] {
            assert!(doc.split(' ').any(|t| t == token), "缺少 {token}: {doc}");
        }
        assert!(doc.ends_with("Python source code 源码"));
    }

    #[test]
    fn 反斜杠归一化且去重() {
        let doc = build_path_document("a\\b\\a.ts");
        assert!(doc.starts_with("a/b/a.ts a.ts a "));
        assert_eq!(
            doc.matches(" a ").count() + usize::from(doc.ends_with(" a")),
            1
        );
    }

    #[test]
    fn 可索引判断() {
        assert!(is_indexable_path("src/main.rs"));
        assert!(!is_indexable_path("node_modules/x/index.js"));
        assert!(!is_indexable_path("assets/logo.png"));
        assert!(!is_indexable_path("lib/libx.so"));
        assert!(!is_indexable_path("a/target/debug/x"));
    }
}
