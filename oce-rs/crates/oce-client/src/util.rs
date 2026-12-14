//! 与 Python 标准库行为对齐的小工具：字符串处理、`repr` 风格输出、路径展开与 `resolve()`、
//! `json.dumps(..., sort_keys=True, ensure_ascii=False)` 风格的 JSON 输出。
//! 这些行为会体现在 CLI 输出、错误文本与规则文件解析里，所以单独集中实现并测试。

use std::fs::Metadata;
use std::path::{Component, Path, PathBuf};

use serde_json::Value;

/// Python `str.isspace()` 认定的空白（比 Rust `char::is_whitespace` 多 `\x1c`–`\x1f`）。
pub fn is_py_space(c: char) -> bool {
    c.is_whitespace() || matches!(c, '\u{1c}'..='\u{1f}')
}

/// Python `str.strip()`。
pub fn py_strip(value: &str) -> &str {
    value.trim_matches(is_py_space)
}

/// Python `str.rstrip()`。
pub fn py_rstrip(value: &str) -> &str {
    value.trim_end_matches(is_py_space)
}

/// Python `str.splitlines()`：按 `\n`、`\r`、`\r\n`、`\v`、`\f`、`\x1c`–`\x1e`、`\x85`、`\u2028`、`\u2029` 切行。
pub fn py_splitlines(value: &str) -> Vec<&str> {
    let mut lines = Vec::new();
    let mut start = 0;
    let bytes = value.as_bytes();
    let mut iter = value.char_indices();
    while let Some((index, ch)) = iter.next() {
        let is_break = matches!(
            ch,
            '\n' | '\r'
                | '\u{0b}'
                | '\u{0c}'
                | '\u{1c}'
                | '\u{1d}'
                | '\u{1e}'
                | '\u{85}'
                | '\u{2028}'
                | '\u{2029}'
        );
        if !is_break {
            continue;
        }
        lines.push(&value[start..index]);
        let mut end = index + ch.len_utf8();
        if ch == '\r' && bytes.get(end) == Some(&b'\n') {
            iter.next();
            end += 1;
        }
        start = end;
    }
    if start < value.len() {
        lines.push(&value[start..]);
    }
    lines
}

/// Python 字符串的 `repr`（优先单引号）。
pub fn py_str_repr(value: &str) -> String {
    let quote = if value.contains('\'') && !value.contains('"') {
        '"'
    } else {
        '\''
    };
    let mut out = String::with_capacity(value.len() + 2);
    out.push(quote);
    for ch in value.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c == quote => {
                out.push('\\');
                out.push(c);
            }
            c if (c as u32) < 0x20 || c as u32 == 0x7f => {
                out.push_str(&format!("\\x{:02x}", c as u32));
            }
            c => out.push(c),
        }
    }
    out.push(quote);
    out
}

/// Python `list[str]` 的 `repr`，例如 `['a', 'b']`。
pub fn py_list_repr<S: AsRef<str>>(items: &[S]) -> String {
    let parts: Vec<String> = items
        .iter()
        .map(|item| py_str_repr(item.as_ref()))
        .collect();
    format!("[{}]", parts.join(", "))
}

/// Python `tuple[str, ...]` 的 `repr`，例如 `('a',)`、`()`。
pub fn py_tuple_repr<S: AsRef<str>>(items: &[S]) -> String {
    let parts: Vec<String> = items
        .iter()
        .map(|item| py_str_repr(item.as_ref()))
        .collect();
    match parts.len() {
        0 => "()".to_string(),
        1 => format!("({},)", parts[0]),
        _ => format!("({})", parts.join(", ")),
    }
}

/// JSON 值按 Python `str()` 的样子输出（服务端返回的 `detail` 不是字符串时使用）。
pub fn py_value_str(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        other => py_value_repr(other),
    }
}

fn py_value_repr(value: &Value) -> String {
    match value {
        Value::Null => "None".to_string(),
        Value::Bool(true) => "True".to_string(),
        Value::Bool(false) => "False".to_string(),
        Value::Number(number) => number.to_string(),
        Value::String(text) => py_str_repr(text),
        Value::Array(items) => {
            let parts: Vec<String> = items.iter().map(py_value_repr).collect();
            format!("[{}]", parts.join(", "))
        }
        Value::Object(map) => {
            let parts: Vec<String> = map
                .iter()
                .map(|(key, item)| format!("{}: {}", py_str_repr(key), py_value_repr(item)))
                .collect();
            format!("{{{}}}", parts.join(", "))
        }
    }
}

/// 等价于 Python `json.dumps(value, ensure_ascii=False, sort_keys=True)`（默认分隔符 `", "` 与 `": "`）。
pub fn dump_json(value: &Value) -> String {
    let mut out = String::new();
    write_json(value, &mut out);
    out
}

fn write_json(value: &Value, out: &mut String) {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(flag) => out.push_str(if *flag { "true" } else { "false" }),
        Value::Number(number) => out.push_str(&number.to_string()),
        Value::String(text) => out.push_str(&serde_json::to_string(text).unwrap_or_default()),
        Value::Array(items) => {
            out.push('[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push_str(", ");
                }
                write_json(item, out);
            }
            out.push(']');
        }
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            out.push('{');
            for (index, key) in keys.into_iter().enumerate() {
                if index > 0 {
                    out.push_str(", ");
                }
                out.push_str(&serde_json::to_string(key).unwrap_or_default());
                out.push_str(": ");
                if let Some(item) = map.get(key) {
                    write_json(item, out);
                }
            }
            out.push('}');
        }
    }
}

/// Python `Path.expanduser()`：只处理开头的 `~` 与 `~/`、`~\`。
pub fn expand_user(raw: &str) -> PathBuf {
    let tilde = raw == "~" || raw.starts_with("~/") || (cfg!(windows) && raw.starts_with("~\\"));
    if tilde && let Some(home) = home_dir() {
        let rest = raw[1..].trim_start_matches(['/', '\\']);
        return if rest.is_empty() {
            home
        } else {
            home.join(rest)
        };
    }
    PathBuf::from(raw)
}

/// 用户主目录（`HOME`，Windows 回落 `USERPROFILE`）。
pub fn home_dir() -> Option<PathBuf> {
    let value = std::env::var_os("HOME")
        .filter(|v| !v.is_empty())
        .or_else(|| std::env::var_os("USERPROFILE").filter(|v| !v.is_empty()))?;
    Some(PathBuf::from(value))
}

/// 去掉 `.`、折叠 `..`（不访问文件系统）。
fn lexical_normalize(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                if !out.pop() {
                    out.push("..");
                }
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

/// 状态库文件及 SQLite 的辅助文件（`-wal`/`-shm`/`-journal`）的解析后路径。
/// 状态库放在工作区内时，它们的变化不能触发监听/同步，也不能被当作工作区文件扫描。
pub fn state_file_paths(db_path: &Path) -> Vec<PathBuf> {
    let db = resolve_path(db_path);
    let mut paths = vec![db.clone()];
    for suffix in ["-wal", "-shm", "-journal"] {
        let mut name = db.as_os_str().to_os_string();
        name.push(suffix);
        paths.push(PathBuf::from(name));
    }
    paths
}

/// Python `Path.resolve()`（非 strict）：相对路径按当前目录补全，解析已存在部分的符号链接，
/// 不存在的尾部原样保留。
pub fn resolve_path(path: &Path) -> PathBuf {
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map(|cwd| cwd.join(path))
            .unwrap_or_else(|_| path.to_path_buf())
    };
    let absolute = lexical_normalize(&absolute);
    if let Ok(real) = absolute.canonicalize() {
        return strip_verbatim(real);
    }
    // 找到最长的已存在前缀，解析它，再接回不存在的尾部。
    let mut tail: Vec<std::ffi::OsString> = Vec::new();
    let mut head = absolute.clone();
    loop {
        if let Ok(real) = head.canonicalize() {
            let mut result = strip_verbatim(real);
            for part in tail.iter().rev() {
                result.push(part);
            }
            return result;
        }
        match (head.file_name().map(|n| n.to_os_string()), head.parent()) {
            (Some(name), Some(parent)) => {
                tail.push(name);
                head = parent.to_path_buf();
            }
            _ => return absolute,
        }
    }
}

/// Windows 的 `\\?\` 前缀会让路径比较与展示都变奇怪，规范化后去掉。
pub fn strip_verbatim(path: PathBuf) -> PathBuf {
    #[cfg(windows)]
    {
        let text = path.to_string_lossy();
        if let Some(rest) = text.strip_prefix(r"\\?\") {
            if !rest.starts_with("UNC\\") {
                return PathBuf::from(rest);
            }
        }
    }
    path
}

/// Python `Path.as_posix()`。
pub fn as_posix(path: &Path) -> String {
    let text = path.to_string_lossy();
    if std::path::MAIN_SEPARATOR == '/' {
        text.into_owned()
    } else {
        text.replace(std::path::MAIN_SEPARATOR, "/")
    }
}

/// 等价于 `os.stat_result.st_mtime_ns`。
pub fn mtime_ns(metadata: &Metadata) -> i64 {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        metadata
            .mtime()
            .saturating_mul(1_000_000_000)
            .saturating_add(metadata.mtime_nsec())
    }
    #[cfg(not(unix))]
    {
        match metadata
            .modified()
            .ok()
            .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
        {
            Some(duration) => i64::try_from(duration.as_nanos()).unwrap_or(i64::MAX),
            None => 0,
        }
    }
}

/// `path` 以 `prefix`（posix 前缀，按 `/` 分级）的各级目录开头时返回其余部分（非空）；否则 `None`。
///
/// 按 `path` 里实际的分隔符切出组件、逐级比较、按组件边界前进，不按前缀的字节长度切片：不分大小写时同一个字母
/// 两种写法的 UTF-8 字节数可能不同（`Ⱥ` 2 字节、`ⱥ` 3 字节）。`windows` 时组件不分大小写（`to_lowercase`）比较，
/// `\` 也算分隔符。子集链的成员筛选（状态库）与结果路径的前缀裁剪（MCP）共用它，两处判定一致。
pub fn strip_path_prefix<'a>(path: &'a str, prefix: &str, windows: bool) -> Option<&'a str> {
    let is_separator = |c: char| c == '/' || (windows && c == '\\');
    let mut rest = path;
    for part in prefix.split('/').filter(|part| !part.is_empty()) {
        let end = rest.find(is_separator)?;
        let head = &rest[..end];
        let same = if windows {
            head.to_lowercase() == part.to_lowercase()
        } else {
            head == part
        };
        if !same {
            return None;
        }
        // 分隔符都是单字节，`end + 1` 一定落在字符边界上。
        rest = &rest[end + 1..];
    }
    (!rest.is_empty() && rest.len() < path.len()).then_some(rest)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn strip_path_prefix_compares_whole_components() {
        // Unicode 大小写变长：`Ⱥ`（2 字节）与 `ⱥ`（3 字节）不分大小写时是同一级目录。
        assert_eq!("Ⱥ".len(), 2);
        assert_eq!("ⱥ".len(), 3);
        assert_eq!(strip_path_prefix("ⱥ/src/a.rs", "Ⱥ", true), Some("src/a.rs"));
        assert_eq!(strip_path_prefix("Ⱥ/src/a.rs", "ⱥ", true), Some("src/a.rs"));
        assert_eq!(
            strip_path_prefix("ⱥ\\src\\a.rs", "Ⱥ/src", true),
            Some("a.rs")
        );
        // 区分大小写时不匹配。
        assert_eq!(strip_path_prefix("ⱥ/src/a.rs", "Ⱥ", false), None);
        assert_eq!(
            strip_path_prefix("DTP_Web/src/a.js", "dtp_web", false),
            None
        );
        // 多级前缀、首尾 `/`、`\` 分隔（只在 windows 规则下算分隔符）。
        assert_eq!(
            strip_path_prefix("dtp_web/src/a.js", "dtp_web/src", false),
            Some("a.js")
        );
        assert_eq!(
            strip_path_prefix("dtp_web/src/a.js", "/dtp_web/", false),
            Some("src/a.js")
        );
        assert_eq!(
            strip_path_prefix("DTP_Web\\Src/a.js", "dtp_web/src", true),
            Some("a.js")
        );
        assert_eq!(
            strip_path_prefix("dtp_web\\src\\a.js", "dtp_web", false),
            None
        );
        // 前缀等于整条路径、名字前缀相同的兄弟目录、不在前缀下、空前缀：都是 `None`。
        assert_eq!(strip_path_prefix("dtp_web/src", "dtp_web/src", false), None);
        assert_eq!(
            strip_path_prefix("dtp_web/src/", "dtp_web/src", false),
            None
        );
        assert_eq!(strip_path_prefix("dtp_webx/a.js", "dtp_web", true), None);
        assert_eq!(strip_path_prefix("dtp_web0/a.js", "dtp_web", false), None);
        assert_eq!(strip_path_prefix("other/a.js", "dtp_web", true), None);
        assert_eq!(strip_path_prefix("a.js", "", false), None);
    }

    #[test]
    fn splitlines_matches_python() {
        assert_eq!(py_splitlines("a\nb\r\nc\rd"), vec!["a", "b", "c", "d"]);
        assert_eq!(py_splitlines("a\n"), vec!["a"]);
        assert_eq!(py_splitlines("a\n\nb"), vec!["a", "", "b"]);
        assert_eq!(py_splitlines(""), Vec::<&str>::new());
        assert_eq!(py_splitlines("a\u{2028}b\u{0b}c"), vec!["a", "b", "c"]);
    }

    #[test]
    fn repr_helpers() {
        assert_eq!(py_tuple_repr(&["a"]), "('a',)");
        assert_eq!(py_tuple_repr::<&str>(&[]), "()");
        assert_eq!(py_tuple_repr(&["a", "b"]), "('a', 'b')");
        assert_eq!(py_list_repr(&["a", "b"]), "['a', 'b']");
        assert_eq!(py_str_repr("it's"), "\"it's\"");
        assert_eq!(
            py_value_str(&json!([{"loc": ["body"], "ok": true, "n": null}])),
            "[{'loc': ['body'], 'n': None, 'ok': True}]"
        );
    }

    #[test]
    fn dump_json_is_python_style() {
        let value = json!({"b": [1, 2], "a": {"z": "中文\n", "y": null}});
        assert_eq!(
            dump_json(&value),
            "{\"a\": {\"y\": null, \"z\": \"中文\\n\"}, \"b\": [1, 2]}"
        );
        assert_eq!(dump_json(&json!({})), "{}");
        assert_eq!(dump_json(&json!([])), "[]");
    }

    #[test]
    fn resolve_keeps_nonexistent_tail() {
        let resolved = resolve_path(Path::new("/tmp/definitely-not-here-xyz/../abc/def"));
        assert!(resolved.ends_with("abc/def"));
    }
}
