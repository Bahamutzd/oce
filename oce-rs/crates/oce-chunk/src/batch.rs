//! 一批文件的并行切块 + 符号提取（索引热路径用）。
//!
//! 切块（tree-sitter）与符号提取（regex）都是纯 CPU 计算，且与数据库无关，所以放在专用 rayon 线程池里
//! 按文件并行；调用方应在 `spawn_blocking` 中调用，避免占用 async 线程。
//! tree-sitter 的 `Parser` 是 `thread_local!` 缓存（见 `parsers.rs`），rayon 工作线程各自持有一份，天然可用。
//! 专用线程池（而非全局池）避免与检索期的向量扫描互相抢占同一批 rayon 线程。

use std::sync::OnceLock;

use oce_core::chunk::Chunk;
use oce_core::ports::Chunker;
use oce_core::symbols::SymbolOccurrence;
use rayon::prelude::*;

use crate::symbols::extract_symbols_for_path;

/// 工作线程栈大小：切块对深层 AST 递归，给足余量（与主线程同级）。
const WORKER_STACK_BYTES: usize = 8 * 1024 * 1024;

/// 单个文件的切块结果：chunk 与 `(content_hash, occurrence)` 符号。
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ChunkedContent {
    pub chunks: Vec<Chunk>,
    pub symbols: Vec<(String, SymbolOccurrence)>,
}

/// 串行：切块并对每个 chunk 按文件语言提取符号。并行版本的结果必须与它逐项相同。
/// 符号只取决于（路径、chunk 正文、行区间）：存量回填从库里的 chunk 正文重新提取时与这里逐项相同。
pub fn chunk_with_symbols(chunker: &dyn Chunker, content: &str, path: &str) -> ChunkedContent {
    let chunks = chunker.chunk(content, path);
    let mut symbols = Vec::new();
    for chunk in &chunks {
        symbols.extend(
            extract_symbols_for_path(path, &chunk.content, chunk.start_line, chunk.end_line)
                .into_iter()
                .map(|s| (chunk.content_hash.clone(), s)),
        );
    }
    ChunkedContent { chunks, symbols }
}

fn pool() -> Option<&'static rayon::ThreadPool> {
    static POOL: OnceLock<Option<rayon::ThreadPool>> = OnceLock::new();
    POOL.get_or_init(|| {
        let threads = std::thread::available_parallelism().map_or(2, usize::from);
        rayon::ThreadPoolBuilder::new()
            .num_threads(threads)
            .thread_name(|i| format!("oce-chunk-{i}"))
            .stack_size(WORKER_STACK_BYTES)
            .build()
            .ok()
    })
    .as_ref()
}

/// 并行处理一批 `(content, path)`，结果顺序与输入一致。
/// 同步阻塞调用，只有一个文件或线程池不可用时退化为串行。
pub fn chunk_batch_parallel(chunker: &dyn Chunker, inputs: &[(&str, &str)]) -> Vec<ChunkedContent> {
    let run = |&(content, path): &(&str, &str)| chunk_with_symbols(chunker, content, path);
    match pool() {
        Some(pool) if inputs.len() > 1 => pool.install(|| inputs.par_iter().map(run).collect()),
        _ => inputs.iter().map(run).collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::build_chunker;
    use oce_config::ChunkingSettings;

    #[test]
    fn parallel_matches_serial() {
        let chunker = build_chunker(&ChunkingSettings::default());
        let sources: Vec<(String, String)> = (0..40)
            .map(|i| match i % 3 {
                0 => (
                    format!("m{i}.py"),
                    format!("import os\n\nclass C{i}:\n    def run(self):\n        return {i}\n\ndef helper{i}(x):\n    return x + {i}\n"),
                ),
                1 => (
                    format!("m{i}.rs"),
                    format!("pub struct S{i};\nimpl S{i} {{\n    pub fn go(&self) -> u32 {{ {i} }}\n}}\n"),
                ),
                _ => (format!("README{i}.md"), format!("# Title {i}\n\ntext\n\n## Sub\n\nmore\n")),
            })
            .collect();
        let inputs: Vec<(&str, &str)> = sources
            .iter()
            .map(|(p, c)| (c.as_str(), p.as_str()))
            .collect();
        let serial: Vec<ChunkedContent> = inputs
            .iter()
            .map(|(c, p)| chunk_with_symbols(chunker.as_ref(), c, p))
            .collect();
        let parallel = chunk_batch_parallel(chunker.as_ref(), &inputs);
        assert_eq!(serial, parallel);
        assert!(serial.iter().any(|c| !c.symbols.is_empty()));
    }

    #[test]
    fn empty_and_single_inputs() {
        let chunker = build_chunker(&ChunkingSettings::default());
        assert!(chunk_batch_parallel(chunker.as_ref(), &[]).is_empty());
        let one = chunk_batch_parallel(chunker.as_ref(), &[("x = 1\n", "a.py")]);
        assert_eq!(one.len(), 1);
    }
}
