//! 索引准入规则（对应 Python `domain/services/source_filter.py`）。

const IGNORED_DIRECTORY_NAMES: &[&str] = &[
    ".cache",
    ".eggs",
    ".git",
    ".gradle",
    ".hg",
    ".idea",
    ".mypy_cache",
    ".next",
    ".nuxt",
    ".output",
    ".pytest_cache",
    ".ruff_cache",
    ".svelte-kit",
    ".svn",
    ".tox",
    ".turbo",
    ".venv",
    ".vscode",
    "bower_components",
    "build",
    "coverage",
    "dist",
    "generated",
    "node_modules",
    "site-packages",
    "target",
    "vendor",
    "venv",
    "__pycache__",
];

const IGNORED_FILE_SUFFIXES: &[&str] = &[
    ".min.js", ".min.css", ".map", ".lock", ".log", ".tmp", ".bak", ".swp", ".jsonl", ".csv",
    ".tsv", ".png", ".jpg", ".jpeg", ".gif", ".bmp", ".ico", ".icns", ".webp", ".tiff", ".svg",
    ".mp3", ".mp4", ".wav", ".avi", ".mov", ".flac", ".ogg", ".webm", ".mkv", ".woff", ".woff2",
    ".ttf", ".otf", ".eot", ".pdf", ".doc", ".docx", ".xls", ".xlsx", ".ppt", ".pptx", ".zip",
    ".tar", ".gz", ".tgz", ".rar", ".7z", ".bz2", ".xz", ".pyc", ".pyo", ".class", ".o", ".obj",
    ".a", ".so", ".dll", ".dylib", ".exe", ".bin", ".wasm", ".sqlite", ".db",
];

/// 路径是否属于依赖、生成物或非源码内容（目录名按大小写不敏感匹配，仅检查目录部分）。
pub fn is_ignored_source_path(path: &str) -> bool {
    let normalized = path.replace('\\', "/").to_lowercase();
    let parts: Vec<&str> = normalized.split('/').filter(|p| !p.is_empty()).collect();
    let dirs = &parts[..parts.len().saturating_sub(1)];
    if dirs
        .iter()
        .any(|p| IGNORED_DIRECTORY_NAMES.contains(p) || p.ends_with(".egg-info"))
    {
        return true;
    }
    IGNORED_FILE_SUFFIXES
        .iter()
        .any(|s| normalized.ends_with(s))
}

/// 与 Git 的廉价二进制判断一致：含 NUL 即二进制。
pub fn is_binary_source(content: &str) -> bool {
    content.contains('\0')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn 忽略规则() {
        assert!(is_ignored_source_path("node_modules/a/b.js"));
        assert!(is_ignored_source_path("a\\Node_Modules\\b.js"));
        assert!(is_ignored_source_path("pkg.egg-info/PKG-INFO"));
        assert!(is_ignored_source_path("static/app.MIN.js"));
        assert!(is_ignored_source_path("logo.PNG"));
        assert!(!is_ignored_source_path("src/main.rs"));
        // 文件名本身叫 build 不算忽略目录
        assert!(!is_ignored_source_path("src/build"));
    }

    #[test]
    fn 二进制检测() {
        assert!(is_binary_source("ab\0cd"));
        assert!(!is_binary_source("plain text"));
    }
}
