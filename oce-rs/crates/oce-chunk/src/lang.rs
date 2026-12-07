//! 文件路径到切块语言标识的映射（对应 Python `domain/chunk/lang.py`）。

/// 扩展名（小写，含点）到规范化语言标识。
const EXT_TO_LANG: &[(&str, &str)] = &[
    (".py", "python"),
    (".pyi", "python"),
    (".java", "java"),
    (".jsp", "jsp"),
    (".jspx", "jsp"),
    (".jspf", "jsp"),
    (".tag", "jsp"),
    (".tagx", "jsp"),
    (".cs", "csharp"),
    (".ts", "typescript"),
    (".mts", "typescript"),
    (".cts", "typescript"),
    (".tsx", "tsx"),
    (".js", "javascript"),
    (".mjs", "javascript"),
    (".cjs", "javascript"),
    (".jsx", "jsx"),
    (".c", "c"),
    (".h", "c"),
    (".cpp", "cpp"),
    (".cxx", "cpp"),
    (".cc", "cpp"),
    (".hpp", "cpp"),
    (".hxx", "cpp"),
    (".go", "go"),
    (".rs", "rust"),
    (".rb", "ruby"),
    (".php", "php"),
    (".swift", "swift"),
    (".kt", "kotlin"),
    (".kts", "kotlin"),
    (".scala", "scala"),
    (".sc", "scala"),
    (".html", "html"),
    (".htm", "html"),
    (".css", "css"),
    (".json", "json"),
    (".yaml", "yaml"),
    (".yml", "yaml"),
    (".toml", "toml"),
    (".xml", "xml"),
    (".md", "markdown"),
    (".markdown", "markdown"),
    (".mdx", "markdown"),
    (".sh", "bash"),
    (".bash", "bash"),
    (".zsh", "bash"),
    (".sql", "sql"),
    (".lua", "lua"),
    (".r", "r"),
    (".jl", "julia"),
    (".hs", "haskell"),
    (".ex", "elixir"),
    (".exs", "elixir"),
    (".erl", "erlang"),
    (".hrl", "erlang"),
    (".clj", "clojure"),
    (".cljs", "clojure"),
    (".cljc", "clojure"),
    (".ml", "ocaml"),
    (".mli", "ocaml"),
    (".zig", "zig"),
    (".nim", "nim"),
    (".dart", "dart"),
    (".pl", "perl"),
    (".pm", "perl"),
    (".cmake", "cmake"),
    (".vue", "vue"),
    (".svelte", "svelte"),
];

/// 无扩展名时按完整文件名匹配（小写比较，故 `DOCKERFILE`/`makefile` 同样命中）。
const NAME_TO_LANG: &[(&str, &str)] = &[("dockerfile", "dockerfile"), ("makefile", "make")];

/// 按扩展名推断语言标识；不支持返回 `None`。
///
/// 优先匹配扩展名，其次匹配文件名（Dockerfile / Makefile 等无扩展名文件），均大小写不敏感。
pub fn detect_language(path: &str) -> Option<&'static str> {
    let lower = path.to_lowercase();
    let base = lower.rsplit(['/', '\\']).next().unwrap_or("");
    // 与 os.path.splitext 一致：以点开头的隐藏文件（.gitignore）没有扩展名。
    if let Some(idx) = base.rfind('.') {
        if idx > 0 {
            let ext = &base[idx..];
            if let Some((_, lang)) = EXT_TO_LANG.iter().find(|(e, _)| *e == ext) {
                return Some(lang);
            }
        }
    }
    NAME_TO_LANG
        .iter()
        .find(|(n, _)| *n == base)
        .map(|(_, lang)| *lang)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn 扩展名映射() {
        assert_eq!(detect_language("a/b/main.PY"), Some("python"));
        assert_eq!(detect_language("src/App.tsx"), Some("tsx"));
        assert_eq!(detect_language("x.jsp"), Some("jsp"));
        assert_eq!(detect_language("README.md"), Some("markdown"));
        assert_eq!(detect_language("a.unknownext"), None);
        assert_eq!(detect_language("noext"), None);
    }

    #[test]
    fn 文件名映射大小写不敏感() {
        assert_eq!(detect_language("docker/Dockerfile"), Some("dockerfile"));
        assert_eq!(detect_language("dockerfile"), Some("dockerfile"));
        assert_eq!(detect_language("Makefile"), Some("make"));
        assert_eq!(detect_language("a\\MAKEFILE"), Some("make"));
    }
}
