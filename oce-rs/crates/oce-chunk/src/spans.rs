//! 行区间工具（对应 Python `domain/chunk/spans.py`）。
//!
//! span = 1 基闭区间行号 + 这些行的原文。块文本与其声明行区间必须一致，因为格式化器按
//! `start_line + offset` 打印每一行。`cap_span` 按字符预算切分；单行超预算无法在不破坏该不变量
//! 的前提下切开，所以直接丢弃（压缩包/生成产物，截半的 token 对读者没有意义）。

/// `(start_line, end_line, text)`，行号 1 基闭区间。
pub type Span = (u32, u32, String);

/// 按 `\n` 切行并去掉行尾 `\r`；末尾换行不产生多余的空行（与 Python `splitlines` 对齐）。
pub fn split_lines(content: &str) -> Vec<&str> {
    let mut lines: Vec<&str> = content
        .split('\n')
        .map(|l| l.strip_suffix('\r').unwrap_or(l))
        .collect();
    if lines.last().is_some_and(|l| l.is_empty()) {
        lines.pop();
    }
    lines
}

/// 字符数（Python `len`），ASCII 走快路径。
pub fn char_len(s: &str) -> usize {
    if s.is_ascii() {
        s.len()
    } else {
        s.chars().count()
    }
}

/// 1 基闭区间的原文。
pub fn slice_lines(lines: &[&str], start_line: u32, end_line: u32) -> String {
    let start = (start_line as usize).saturating_sub(1).min(lines.len());
    let end = (end_line as usize).min(lines.len()).max(start);
    lines[start..end].join("\n")
}

/// 把 `end_line` 回退过尾部空白行：`join` 会吞掉末尾空元素，范围若止于空行则文本行数少于声明。
pub fn trim_trailing_blank_lines(lines: &[&str], start_line: u32, mut end_line: u32) -> u32 {
    while end_line > start_line
        && lines
            .get(end_line as usize - 1)
            .is_some_and(|l| l.trim().is_empty())
    {
        end_line -= 1;
    }
    end_line
}

/// 范围字符数（含换行）。
pub fn span_chars(lines: &[&str], start: u32, end: u32) -> usize {
    let skip = (start as usize).saturating_sub(1);
    let take = (end as usize).min(lines.len()).saturating_sub(skip);
    let total: usize = lines
        .iter()
        .skip(skip)
        .take(take)
        .map(|l| char_len(l) + 1)
        .sum();
    total.saturating_sub(1)
}

/// 把一个行区间切成文本不超过 `max_chars` 的 span，只在行边界切；
/// 单行超预算的行被跳过，因此每个 span 的文本都等于其声明行的原文。
pub fn cap_span(lines: &[&str], start_line: u32, end_line: u32, max_chars: usize) -> Vec<Span> {
    let max_chars = max_chars.max(1);
    let end_line = end_line.min(lines.len() as u32);
    let mut spans: Vec<Span> = Vec::new();
    let mut buffer: Vec<&str> = Vec::new();
    let mut current_start = start_line;
    let mut length = 0usize;

    for line_no in start_line.max(1)..=end_line {
        let line = lines[line_no as usize - 1];
        let line_len = char_len(line);
        if line_len > max_chars {
            if !buffer.is_empty() {
                spans.push((current_start, line_no - 1, buffer.join("\n")));
                buffer.clear();
                length = 0;
            }
            current_start = line_no + 1;
            continue;
        }
        let mut addition = line_len + usize::from(!buffer.is_empty());
        if !buffer.is_empty() && length + addition > max_chars {
            spans.push((current_start, line_no - 1, buffer.join("\n")));
            buffer.clear();
            length = 0;
            current_start = line_no;
            addition = line_len;
        }
        buffer.push(line);
        length += addition;
    }
    if !buffer.is_empty() {
        spans.push((current_start, end_line, buffer.join("\n")));
    }
    spans
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn 行切分处理crlf与末尾换行() {
        assert_eq!(split_lines("a\r\nb\r\n"), vec!["a", "b"]);
        assert_eq!(split_lines("a\n\nb"), vec!["a", "", "b"]);
        assert!(split_lines("").is_empty());
    }

    #[test]
    fn slice_与_trim() {
        let lines = ["a", "b", "", ""];
        assert_eq!(slice_lines(&lines, 1, 2), "a\nb");
        assert_eq!(trim_trailing_blank_lines(&lines, 1, 4), 2);
        assert_eq!(trim_trailing_blank_lines(&lines, 3, 4), 3);
    }

    #[test]
    fn cap_span_按预算切分() {
        let lines = ["aaaa", "bbbb", "cccc"];
        let spans = cap_span(&lines, 1, 3, 9);
        assert_eq!(
            spans,
            vec![(1, 2, "aaaa\nbbbb".to_string()), (3, 3, "cccc".to_string())]
        );
    }

    #[test]
    fn cap_span_丢弃超长行并断开相邻区间() {
        let long = "x".repeat(20);
        let lines = ["aa", long.as_str(), "bb"];
        let spans = cap_span(&lines, 1, 3, 10);
        assert_eq!(
            spans,
            vec![(1, 1, "aa".to_string()), (3, 3, "bb".to_string())]
        );
    }

    #[test]
    fn cap_span_全部超长返回空() {
        let long = "x".repeat(20);
        assert!(cap_span(&[long.as_str()], 1, 1, 10).is_empty());
    }
}
