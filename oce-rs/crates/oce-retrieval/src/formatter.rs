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

/// 标识符出现位置通道被触发却没能召回时，放在 `formatted_retrieval` 最前面的固定提示：
/// 明确告知调用方这次结果不含标识符召回，而不是悄悄少一路。
pub const IDENT_PENDING_NOTICE: &str =
    "[提示] 标识符索引尚未就绪，本次结果未包含标识符召回，请稍后重试。";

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

/// 带通道状态的输出：`ident_pending` 有值时在最前面加 [`IDENT_PENDING_NOTICE`] 一行，否则与 [`format_retrieval`] 相同。
pub fn format_retrieval_with_notice(hits: &[SearchHit], ident_pending: bool) -> String {
    let body = format_retrieval(hits);
    if ident_pending {
        format!("{IDENT_PENDING_NOTICE}\n{body}")
    } else {
        body
    }
}
