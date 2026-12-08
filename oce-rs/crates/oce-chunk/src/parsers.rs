//! tree-sitter Parser 的按语言缓存。
//!
//! `Parser` 不是 `Sync`，且创建/`set_language` 有开销，所以每个线程各持一份（`thread_local!`），
//! 这样 Chunker 本身可以 `Send + Sync` 且无需加锁。grammar 与运行时 ABI 不兼容时 `set_language`
//! 失败，该语言记为不可用（`None`），调用方回落到递归切分。

use std::cell::RefCell;
use std::collections::HashMap;

use tree_sitter::{Language, Parser, Tree};

/// 语言标识（`detect_language` 的输出）到 grammar；`jsx` 用 javascript grammar（已含 JSX）。
pub fn grammar_for(language: &str) -> Option<Language> {
    Some(match language {
        "python" => tree_sitter_python::LANGUAGE.into(),
        "javascript" | "jsx" => tree_sitter_javascript::LANGUAGE.into(),
        "typescript" => tree_sitter_typescript::LANGUAGE_TYPESCRIPT.into(),
        "tsx" => tree_sitter_typescript::LANGUAGE_TSX.into(),
        "java" => tree_sitter_java::LANGUAGE.into(),
        "csharp" => tree_sitter_c_sharp::LANGUAGE.into(),
        "c" => tree_sitter_c::LANGUAGE.into(),
        "cpp" => tree_sitter_cpp::LANGUAGE.into(),
        "go" => tree_sitter_go::LANGUAGE.into(),
        "rust" => tree_sitter_rust::LANGUAGE.into(),
        "ruby" => tree_sitter_ruby::LANGUAGE.into(),
        "php" => tree_sitter_php::LANGUAGE_PHP.into(),
        "kotlin" => tree_sitter_kotlin_ng::LANGUAGE.into(),
        "swift" => tree_sitter_swift::LANGUAGE.into(),
        "scala" => tree_sitter_scala::LANGUAGE.into(),
        "bash" => tree_sitter_bash::LANGUAGE.into(),
        "lua" => tree_sitter_lua::LANGUAGE.into(),
        "html" => tree_sitter_html::LANGUAGE.into(),
        _ => return None,
    })
}

thread_local! {
    static PARSERS: RefCell<HashMap<String, Option<Parser>>> = RefCell::new(HashMap::new());
}

/// 该语言是否有可用 grammar（含 ABI 兼容性检查）。
pub fn is_supported(language: &str) -> bool {
    with_parser(language, |_| ()).is_some()
}

fn with_parser<R>(language: &str, f: impl FnOnce(&mut Parser) -> R) -> Option<R> {
    PARSERS.with(|cell| {
        let mut map = cell.borrow_mut();
        let slot = map.entry(language.to_string()).or_insert_with(|| {
            let grammar = grammar_for(language)?;
            let mut parser = Parser::new();
            match parser.set_language(&grammar) {
                Ok(()) => Some(parser),
                Err(error) => {
                    tracing::warn!(language, %error, "grammar 与 tree-sitter 运行时不兼容，回落递归切分");
                    None
                }
            }
        });
        slot.as_mut().map(f)
    })
}

/// 解析源码；语言不可用或解析失败返回 `None`。
pub fn parse(language: &str, source: &str) -> Option<Tree> {
    with_parser(language, |p| p.parse(source, None)).flatten()
}
