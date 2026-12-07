//! 拼装 `formatted_retrieval`（对应 Python `domain/services/formatter.py`）。
//!
//! 输出是对外契约（bench 解析 `Path:` 行），格式不可更改：
//! ```text
//! The following code sections were retrieved:
//! Path: main.py
//! Lines: 1-3
//!      1\txxx
//! ```

use oce_core::search::SearchHit;

pub const HEADER: &str = "The following code sections were retrieved:";

/// 每个 hit 独立成段（不合并同文件的多个 chunk），保留输入顺序；行号从 `start_line` 起。
pub fn format_retrieval(hits: &[SearchHit]) -> String {
    if hits.is_empty() {
        return HEADER.to_owned();
    }
    let sections: Vec<String> = hits
        .iter()
        .map(|hit| {
            let body = hit
                .content
                .lines()
                .enumerate()
                .map(|(offset, line)| format!("{:>6}\t{}", hit.start_line as usize + offset, line))
                .collect::<Vec<_>>()
                .join("\n");
            format!(
                "Path: {}\nLines: {}-{}\n{}",
                hit.path, hit.start_line, hit.end_line, body
            )
        })
        .collect();
    format!("{HEADER}\n{}", sections.join("\n\n"))
}
