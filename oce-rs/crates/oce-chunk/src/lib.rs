//! 切块：cast(AST)、递归、markdown/vue/jsp、symbol_extractor、path_document。
//!
//! 所有 Chunker 的共同不变量：块文本 == 其声明行区间（1 基闭区间，按 `\n` 切行并去掉行尾 `\r`）
//! 原文按 `\n` 拼接；块按行号升序、互不重叠；每块不超过 6000 字符。

use std::sync::Arc;

use oce_config::ChunkingSettings;
use oce_core::ports::Chunker;

pub mod batch;
pub mod cast;
pub mod jsp;
pub mod lang;
pub mod markdown;
pub mod parsers;
pub mod path_document;
pub mod recursive;
pub mod router;
pub mod source_filter;
pub mod spans;
pub mod symbols;
pub mod vue;

pub use batch::{ChunkedContent, chunk_batch_parallel, chunk_with_symbols};
pub use cast::CastChunker;
pub use jsp::JspChunker;
pub use lang::detect_language;
pub use markdown::MarkdownChunker;
pub use path_document::{build_path_document, is_indexable_path};
pub use recursive::RecursiveChunker;
pub use router::LanguageChunkerRouter;
pub use source_filter::{is_binary_source, is_ignored_source_path};
pub use spans::{cap_span, slice_lines, trim_trailing_blank_lines};
pub use symbols::{
    SYMBOL_RULES_VERSION, extract_symbols, extract_symbols_for_language, extract_symbols_for_path,
};
pub use vue::VueChunker;

/// 装配默认的语言路由切块器（对应 Python `application/factories/chunker.py`）。
pub fn build_chunker(settings: &ChunkingSettings) -> Arc<dyn Chunker> {
    Arc::new(LanguageChunkerRouter::new(settings))
}
