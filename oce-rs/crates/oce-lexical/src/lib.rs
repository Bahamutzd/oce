//! 词面召回通道：代码感知分词 + BM25 内存倒排索引。
//!
//! 弥补纯语义召回的短板：精确的文件名、配置项、API 名、罕见标识符往往在向量空间里不突出，
//! 但在词面上区分度极高。作为与 dense / exact / path 并列的一路，进入检索管线的加权 RRF。

mod index;
mod store;
mod tokenizer;

pub use index::{ChunkTerms, LexicalDocInput, LexicalIndex};
pub use store::{LexicalSearchStore, SqlLexicalSearchStore};
pub use tokenizer::{query_terms, tokenize};
