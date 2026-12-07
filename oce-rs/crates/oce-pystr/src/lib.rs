//! Python `str` 语义的 Rust 复刻。
//!
//! 切块结果派生 `content_hash` 与 Milvus 主键，格式化输出被 bench 解析，二者都要求与
//! Python 版逐字节一致。Rust 标准库的 `lines()`/`trim()`/`len()` 语义不同，统一经由
//! 本 crate，避免各处各自近似。

/// Python `str.splitlines()` 认定的行边界（`\r\n` 作为一个整体单独处理）。
///
/// 注意 `\x1f` 是 `isspace()` 但不是行边界。
pub fn is_line_break(c: char) -> bool {
    matches!(
        c,
        '\n' | '\r'
            | '\x0b'
            | '\x0c'
            | '\x1c'
            | '\x1d'
            | '\x1e'
            | '\u{85}'
            | '\u{2028}'
            | '\u{2029}'
    )
}

/// Python `str.splitlines()`：丢弃行尾分隔符，末尾不产生空元素，空串返回空列表。
pub fn splitlines(s: &str) -> Vec<&str> {
    split_lines(s, false)
}

/// Python `str.splitlines(keepends=True)`。
pub fn splitlines_keepends(s: &str) -> Vec<&str> {
    split_lines(s, true)
}

fn split_lines(s: &str, keepends: bool) -> Vec<&str> {
    let mut lines = Vec::new();
    let mut start = 0;
    let mut chars = s.char_indices().peekable();
    while let Some((i, c)) = chars.next() {
        if !is_line_break(c) {
            continue;
        }
        let mut end = i + c.len_utf8();
        if c == '\r' && chars.next_if(|&(_, next)| next == '\n').is_some() {
            end += 1;
        }
        lines.push(if keepends {
            &s[start..end]
        } else {
            &s[start..i]
        });
        start = end;
    }
    if start < s.len() {
        lines.push(&s[start..]);
    }
    lines
}

/// Python `str.isspace()` 的单字符判定（Unicode 空白 + `\x1c`-`\x1f` 信息分隔符）。
///
/// 与 `char::is_whitespace` 的差异：Python 含 `\x1c`-`\x1f`，不含 U+200B 等零宽字符。
pub fn is_space(c: char) -> bool {
    matches!(
        c,
        '\t'..='\r'
            | '\x1c'..='\x1f'
            | ' '
            | '\u{85}'
            | '\u{a0}'
            | '\u{1680}'
            | '\u{2000}'..='\u{200a}'
            | '\u{2028}'
            | '\u{2029}'
            | '\u{202f}'
            | '\u{205f}'
            | '\u{3000}'
    )
}

/// Python `str.isspace()`：空串为 false。
pub fn str_is_space(s: &str) -> bool {
    !s.is_empty() && s.chars().all(is_space)
}

/// Python 无参 `str.strip()`。
pub fn strip(s: &str) -> &str {
    s.trim_matches(is_space)
}

/// Python 无参 `str.lstrip()`。
pub fn lstrip(s: &str) -> &str {
    s.trim_start_matches(is_space)
}

/// Python 无参 `str.rstrip()`。
pub fn rstrip(s: &str) -> &str {
    s.trim_end_matches(is_space)
}

/// Python `len(str)`：按码点计数。所有字符预算（切块、上下文、片段截断）都以此为单位。
pub fn char_len(s: &str) -> usize {
    s.chars().count()
}

#[cfg(test)]
mod tests {
    use super::*;

    // 期望值由 CPython 3.13 现场生成，修改前先用 Python 复核。
    #[test]
    fn splitlines_matches_cpython() {
        let cases: &[(&str, &[&str], &[&str])] = &[
            ("", &[], &[]),
            ("\n", &[""], &["\n"]),
            ("a\n", &["a"], &["a\n"]),
            ("a\n\nb", &["a", "", "b"], &["a\n", "\n", "b"]),
            ("a\r\nb\rc", &["a", "b", "c"], &["a\r\n", "b\r", "c"]),
            ("x\x0by\x0cz", &["x", "y", "z"], &["x\x0b", "y\x0c", "z"]),
            (
                "p\x1cq\x1dr\x1es\x1ft",
                &["p", "q", "r", "s\x1ft"],
                &["p\x1c", "q\x1d", "r\x1e", "s\x1ft"],
            ),
            (
                "u\u{85}v\u{2028}w\u{2029}x",
                &["u", "v", "w", "x"],
                &["u\u{85}", "v\u{2028}", "w\u{2029}", "x"],
            ),
            ("\r\n\r\n", &["", ""], &["\r\n", "\r\n"]),
            ("end\r", &["end"], &["end\r"]),
            ("中文\n😀\r\n", &["中文", "😀"], &["中文\n", "😀\r\n"]),
        ];
        for (input, plain, keep) in cases {
            assert_eq!(splitlines(input), *plain, "splitlines({input:?})");
            assert_eq!(splitlines_keepends(input), *keep, "keepends({input:?})");
        }
    }

    #[test]
    fn keepends_round_trips() {
        let s = "a\r\nb\rc\u{2028}d\x0c\n";
        assert_eq!(splitlines_keepends(s).concat(), s);
    }

    #[test]
    fn is_space_matches_cpython_table() {
        let expected: Vec<u32> = vec![
            0x9, 0xa, 0xb, 0xc, 0xd, 0x1c, 0x1d, 0x1e, 0x1f, 0x20, 0x85, 0xa0, 0x1680, 0x2000,
            0x2001, 0x2002, 0x2003, 0x2004, 0x2005, 0x2006, 0x2007, 0x2008, 0x2009, 0x200a, 0x2028,
            0x2029, 0x202f, 0x205f, 0x3000,
        ];
        let actual: Vec<u32> = (0..=0x10ffff_u32)
            .filter_map(char::from_u32)
            .filter(|&c| is_space(c))
            .map(u32::from)
            .collect();
        assert_eq!(actual, expected);
    }

    #[test]
    fn strip_matches_cpython() {
        assert_eq!(strip(" \x1f a \x1c"), "a");
        assert_eq!(strip("\u{3000}x\u{a0}"), "x");
        assert_eq!(strip("\0y\0"), "\0y\0");
        assert_eq!(strip("\u{200b}z\u{200b}"), "\u{200b}z\u{200b}");
        assert_eq!(lstrip("  a  "), "a  ");
        assert_eq!(rstrip("  a  "), "  a");
    }

    #[test]
    fn str_is_space_empty_is_false() {
        assert!(!str_is_space(""));
        assert!(str_is_space(" \t\x1f\u{3000}"));
        assert!(!str_is_space(" x "));
    }

    #[test]
    fn char_len_counts_code_points() {
        assert_eq!(char_len("abc"), 3);
        assert_eq!(char_len("中文"), 2);
        assert_eq!(char_len("😀"), 1);
    }
}
