//! 对应 Python `ignore.py`：分层忽略规则（硬规则 > 运行时(`--ignore`/`OCE_IGNORE`) > 各目录 `.oceignore` >
//! 各目录 `.gitignore` > 内置默认）。根目录与各子目录的规则文件都生效，规则只管辖自己所在目录的子树。
//!
//! 判定结果必须与 Python 版（`pathspec` 的 `GitIgnoreSpecPattern`）完全一致，所以这里没有用 `ignore` crate，
//! 而是把 pathspec 的「gitignore 模式 → 正则」转换逐段移植过来，再用 `regex` 逐层求「最后一条命中规则」。
//! 与 Python 的唯一差别：Python 遇到非法模式（如反向范围 `[z-a]`、末尾孤立的 `\`）会在构造时抛异常，
//! 这里直接丢弃该条模式（git 本身也会忽略这类模式）。

use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use regex::{Regex, RegexSet, RegexSetBuilder};

use crate::util::{py_rstrip, py_splitlines};

/// 各语言/工具链的构建产物与缓存目录（无前导斜杠 = 匹配任意层级，同 git）。
/// 只收录「几乎不可能是源码」的目录名；刻意排除 bin/ lib/ out/ env/ packages/ vendor/ 这类语义冲突的通用名。
pub const DEFAULT_PATTERNS: &[&str] = &[
    // 通用
    "__pycache__/",
    ".pytest_cache/",
    ".mypy_cache/",
    ".ruff_cache/",
    ".cache/",
    ".sandbox/",
    // Python
    ".venv/",
    "venv/",
    ".tox/",
    ".nox/",
    ".eggs/",
    "*.egg-info/",
    ".ipynb_checkpoints/",
    ".hypothesis/",
    // Node / 前端
    "node_modules/",
    ".next/",
    ".nuxt/",
    ".svelte-kit/",
    ".astro/",
    ".turbo/",
    ".parcel-cache/",
    ".vite/",
    ".yarn/",
    ".pnpm-store/",
    "bower_components/",
    // 通用产物目录
    "dist/",
    "build/",
    "coverage/",
    // Rust / Go / JVM / Scala
    "target/",
    ".gradle/",
    ".mvn/",
    ".bloop/",
    ".metals/",
    // CMake / C / C++
    "cmake-build-debug/",
    "cmake-build-release/",
    "CMakeFiles/",
    // C# / .NET
    "obj/",
    // Apple / 移动端
    "Pods/",
    "DerivedData/",
    ".dart_tool/",
    ".pub-cache/",
    "flutter/ephemeral/",
    // Elixir / Erlang / OCaml / Haskell / Swift
    "_build/",
    "deps/",
    ".stack-work/",
    "dist-newstyle/",
    ".build/",
    // 基础设施 / 编辑器 / 工具
    ".terraform/",
    ".terragrunt-cache/",
    ".idea/",
    ".vscode/",
    ".history/",
    ".ccls-cache/",
    ".clangd/",
];

/// 编译产物与二进制后缀，按文件名匹配。
pub const DEFAULT_FILE_PATTERNS: &[&str] = &[
    "*.pyc",
    "*.pyo",
    "*.class",
    "*.o",
    "*.obj",
    "*.so",
    "*.dylib",
    "*.dll",
    "*.a",
    "*.lib",
    "*.exe",
    "*.wasm",
    "*.min.js",
    "*.min.css",
    "*.map",
];

/// 硬规则：任何层（含 `.gitignore` 的 `!` 反选）都无法反选。
const HARD_PATTERNS: &[&str] = &[".git/", ".git/**", ".oce-client/", ".oce-client/**"];

/// 扫描规则文件时不下探的目录：工具/依赖目录，其规则文件对本项目无意义，且体量巨大。
const SKIP_DIRS: &[&str] = &[
    ".git",
    ".hg",
    ".svn",
    ".oce-client",
    ".venv",
    "venv",
    "node_modules",
    ".tox",
    ".nox",
    ".next",
    ".nuxt",
    "target",
    "Pods",
    "DerivedData",
    ".dart_tool",
    "_build",
    "dist-newstyle",
];

/// 限制规则文件扫描深度：正常源码树远小于此，超出即视为产物目录。
const MAX_SCAN_DEPTH: usize = 12;

// ---------------------------------------------------------------------------------------------
// gitignore 模式 → 正则（移植自 pathspec 1.x `GitIgnoreSpecPattern.pattern_to_regex`）
// ---------------------------------------------------------------------------------------------

/// 把单个 gitignore 模式转成 `(正则, include)`；注释、空行、非法模式返回 `None`（不参与匹配）。
/// `include == true` 表示命中则忽略，`!` 开头的反选为 `false`。
fn pattern_to_regex(pattern: &str) -> Option<(String, bool)> {
    let mut text = pattern;
    if !text.ends_with("\\ ") {
        // 只去掉尾部空白；前导空白按 git 的做法保留。
        text = py_rstrip(text);
    }
    if text.is_empty() || text.starts_with('#') || text == "/" {
        return None;
    }
    let include = !text.starts_with('!');
    if !include {
        text = &text[1..];
    }
    let mut segments: Vec<String> = text.split('/').map(str::to_string).collect();
    let is_dir_pattern = segments.last().is_some_and(|last| last.is_empty());

    let regex = match normalize_segments(is_dir_pattern, &mut segments)? {
        Normalized::Override(regex) => regex,
        Normalized::Segments => translate_segments(is_dir_pattern, &segments)?,
    };
    Some((regex, include))
}

enum Normalized {
    /// 特殊模式直接给出正则。
    Override(String),
    /// 规范化后的分段（原地修改）。
    Segments,
}

fn normalize_segments(is_dir_pattern: bool, segs: &mut Vec<String>) -> Option<Normalized> {
    if segs[0].is_empty() {
        // 以 `/` 开头：相对该规则文件所在目录锚定。
        segs.remove(0);
    } else if segs.len() == 1 || (segs.len() == 2 && segs[1].is_empty()) {
        // 单段模式（可带结尾斜杠）匹配任意层级，等价于 `**/pattern`。
        if segs[0] != "**" {
            segs.insert(0, "**".to_string());
        }
    }
    if segs.is_empty() {
        return None;
    }
    if let Some(last) = segs.last_mut() {
        if last.is_empty() {
            // 结尾斜杠：匹配目录下的全部后代，等价于 `pattern/**`。
            *last = "**".to_string();
        }
    }
    // 折叠连续的 `**/**`。
    let mut i = segs.len() - 1;
    while i > 0 {
        if segs[i - 1] == "**" && segs[i] == "**" {
            segs.remove(i);
        }
        i -= 1;
    }
    let count = segs.len();
    if count == 1 && segs[0] == "**" {
        return Some(Normalized::Override(
            if is_dir_pattern { "/" } else { "." }.to_string(),
        ));
    }
    if count == 2 && segs[0] == "**" && segs[1] == "*" {
        return Some(Normalized::Override(".".to_string()));
    }
    if count == 3 && segs[0] == "**" && segs[1] == "*" && segs[2] == "**" {
        return Some(Normalized::Override("/".to_string()));
    }
    Some(Normalized::Segments)
}

fn translate_segments(is_dir_pattern: bool, segs: &[String]) -> Option<String> {
    let mut out = String::new();
    let mut need_slash = false;
    let end = segs.len() - 1;
    for (i, seg) in segs.iter().enumerate() {
        if seg == "**" {
            if i == 0 {
                // 开头的 `**`：匹配任意层前缀。
                out.push_str("^(?:.+/)?");
            } else if i < end {
                // 中间的 `**`：匹配零到多层。
                out.push_str("(?:/.+)?");
                need_slash = true;
            } else {
                // 结尾的 `**`：匹配全部后代（目录模式与非目录模式在 pathspec 里都是 `/`）。
                let _ = is_dir_pattern;
                out.push('/');
            }
        } else {
            if i == 0 {
                out.push('^');
            }
            if need_slash {
                out.push('/');
            }
            if seg == "*" {
                out.push_str("[^/]+");
            } else {
                // 非法范围写法：git 丢弃整条模式。
                out.push_str(&translate_segment_glob(seg)?);
            }
            if i == end {
                // 不以斜杠结尾的模式既匹配文件也匹配目录（及其后代）。
                out.push_str("(?:/|$)");
            }
            need_slash = true;
        }
    }
    Some(out)
}

/// 移植自 `_GitIgnoreBasePattern._translate_segment_glob(range_error='raise')`；
/// 返回 `None` 表示模式非法（孤立转义、括号未闭合）。
fn translate_segment_glob(pattern: &str) -> Option<String> {
    let chars: Vec<char> = pattern.chars().collect();
    let end = chars.len();
    let mut regex = String::new();
    let mut escape = false;
    let mut i = 0;
    while i < end {
        let ch = chars[i];
        i += 1;
        if escape {
            escape = false;
            regex.push_str(&regex::escape(&ch.to_string()));
        } else if ch == '\\' {
            escape = true;
        } else if ch == '*' {
            regex.push_str("[^/]*");
        } else if ch == '?' {
            regex.push_str("[^/]");
        } else if ch == '[' {
            let mut j = i;
            if j < end && (chars[j] == '!' || chars[j] == '^') {
                j += 1;
            }
            if j < end && chars[j] == ']' {
                j += 1;
            }
            while j < end && chars[j] != ']' {
                j += 1;
            }
            if j >= end {
                return None;
            }
            j += 1;
            let mut class = String::from("[");
            if chars[i] == '!' || chars[i] == '^' {
                class.push('^');
                i += 1;
            }
            // 括号内除范围连字符外全部按字面处理（pathspec 把反斜杠也转成字面量）。
            let body = &chars[i..j - 1];
            let mut k = 0;
            while k < body.len() {
                let first = body[k];
                if k + 2 < body.len() && body[k + 1] == '-' {
                    class.push_str(&format!(
                        "\\x{{{:x}}}-\\x{{{:x}}}",
                        first as u32,
                        body[k + 2] as u32
                    ));
                    k += 3;
                } else {
                    class.push_str(&format!("\\x{{{:x}}}", first as u32));
                    k += 1;
                }
            }
            class.push(']');
            regex.push_str(&class);
            i = j;
        } else {
            regex.push_str(&regex::escape(&ch.to_string()));
        }
    }
    if escape {
        return None;
    }
    Some(regex)
}

// ---------------------------------------------------------------------------------------------
// 规则层
// ---------------------------------------------------------------------------------------------

struct CompiledLayer {
    set: Option<RegexSet>,
    /// 与 `set` 的下标一一对应。
    includes: Vec<bool>,
}

/// Python `_RuleLayer`：同一份规则文件（或同一组模式）里「最后一条命中」决定结论。
/// 正则在首次匹配时才编译：大仓库里有大量子目录规则文件，其中多数永远不会被问到。
struct RuleLayer {
    entries: Vec<(String, bool)>,
    compiled: OnceLock<CompiledLayer>,
}

impl RuleLayer {
    fn new<'a, I: IntoIterator<Item = &'a str>>(lines: I) -> Self {
        let mut entries = Vec::new();
        for raw in lines {
            let line = raw.trim_matches(['\r', '\n']);
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            if let Some(entry) = pattern_to_regex(line) {
                entries.push(entry);
            }
        }
        Self {
            entries,
            compiled: OnceLock::new(),
        }
    }

    fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    fn compile(&self) -> CompiledLayer {
        let sources: Vec<&str> = self
            .entries
            .iter()
            .map(|(regex, _)| regex.as_str())
            .collect();
        let build = |patterns: &[&str]| {
            RegexSetBuilder::new(patterns)
                .size_limit(64 * 1024 * 1024)
                .build()
        };
        if let Ok(set) = build(&sources) {
            return CompiledLayer {
                set: Some(set),
                includes: self.entries.iter().map(|(_, include)| *include).collect(),
            };
        }
        // 个别模式正则非法（例如反向范围）：逐条检查，只丢弃非法的那几条。
        let mut valid_sources = Vec::new();
        let mut includes = Vec::new();
        for (regex, include) in &self.entries {
            if Regex::new(regex).is_ok() {
                valid_sources.push(regex.as_str());
                includes.push(*include);
            }
        }
        CompiledLayer {
            set: build(&valid_sources).ok(),
            includes,
        }
    }

    /// Python `_RuleLayer.match`：`Some(true)` 忽略，`Some(false)` 反选，`None` 本层无结论。
    fn matches(&self, path: &str, is_dir: bool) -> Option<bool> {
        if self.is_empty() {
            return None;
        }
        let compiled = self.compiled.get_or_init(|| self.compile());
        let set = compiled.set.as_ref()?;
        let trimmed = path.trim_end_matches('/');
        let hit = if is_dir {
            let mut candidate = String::with_capacity(trimmed.len() + 1);
            candidate.push_str(trimmed);
            candidate.push('/');
            set.matches(&candidate).iter().max()
        } else {
            set.matches(trimmed).iter().max()
        };
        hit.map(|index| compiled.includes[index])
    }
}

/// Python `_ScopedRules`：某目录下的规则文件，模式相对该目录解释，只管辖该目录子树。
struct ScopedRules {
    /// 相对工作区根的目录（posix 分隔符），根目录为空串。
    base: String,
    /// 目录深度（根=0，sub=1，sub/deeper=2），用于深层优先排序。
    depth: usize,
    layer: RuleLayer,
}

impl ScopedRules {
    fn new(base: String, layer: RuleLayer) -> Self {
        let depth = if base.is_empty() {
            0
        } else {
            base.split('/').count()
        };
        Self { base, depth, layer }
    }

    fn matches(&self, path: &str, is_dir: bool) -> Option<bool> {
        if self.base.is_empty() {
            return self.layer.matches(path, is_dir);
        }
        let rest = path.strip_prefix(self.base.as_str())?.strip_prefix('/')?;
        self.layer.matches(rest, is_dir)
    }
}

fn hard_layer() -> &'static RuleLayer {
    static HARD: OnceLock<RuleLayer> = OnceLock::new();
    HARD.get_or_init(|| RuleLayer::new(HARD_PATTERNS.iter().copied()))
}

fn default_layer() -> &'static RuleLayer {
    static DEFAULTS: OnceLock<RuleLayer> = OnceLock::new();
    DEFAULTS.get_or_init(|| {
        RuleLayer::new(
            DEFAULT_PATTERNS
                .iter()
                .chain(DEFAULT_FILE_PATTERNS.iter())
                .copied(),
        )
    })
}

/// Python `LayeredIgnoreMatcher`。构造时遍历目录树收集规则文件（较慢，调用方应缓存）。
///
/// 优先级（高 → 低）：硬规则 > 运行时(`--ignore`) > 各目录 `.oceignore` > 各目录 `.gitignore` > 内置默认。
/// 同层级里目录越深越优先；不同规则文件家族之间 `.oceignore` 整体优先于 `.gitignore`。首个给出结论的层即生效。
pub struct LayeredIgnoreMatcher {
    root: PathBuf,
    runtime: RuleLayer,
    oce: Vec<ScopedRules>,
    git: Vec<ScopedRules>,
}

impl LayeredIgnoreMatcher {
    pub fn new(root: &Path, runtime_patterns: &[String]) -> Self {
        Self::with_options(root, runtime_patterns, ".oceignore", ".gitignore", true)
    }

    /// Python 构造函数的关键字参数（规则文件名、是否扫描子目录）。
    pub fn with_options(
        root: &Path,
        runtime_patterns: &[String],
        oceignore_name: &str,
        gitignore_name: &str,
        scan_ignore_files: bool,
    ) -> Self {
        let runtime = RuleLayer::new(runtime_patterns.iter().map(String::as_str));
        let mut oce = vec![ScopedRules::new(
            String::new(),
            layer_from_file(&root.join(oceignore_name)),
        )];
        let mut git = vec![ScopedRules::new(
            String::new(),
            layer_from_file(&root.join(gitignore_name)),
        )];
        if scan_ignore_files {
            scan_rules(root, oceignore_name, gitignore_name, &mut oce, &mut git);
        }
        // 深层规则优先于浅层（稳定排序；同深度的规则作用域互不相交，顺序无关）。
        oce.sort_by_key(|item| std::cmp::Reverse(item.depth));
        git.sort_by_key(|item| std::cmp::Reverse(item.depth));
        Self {
            root: root.to_path_buf(),
            runtime,
            oce,
            git,
        }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// `path` 为工作区相对路径（posix 分隔符）。
    pub fn ignores(&self, path: &str, is_dir: bool) -> bool {
        let replaced;
        let mut normalized: &str = if path.contains('\\') {
            replaced = path.replace('\\', "/");
            &replaced
        } else {
            path
        };
        while let Some(rest) = normalized.strip_prefix("./") {
            normalized = rest;
        }
        // 硬规则不会被任何更高优先级层的反选撤销。
        if hard_layer().matches(normalized, is_dir) == Some(true) {
            return true;
        }
        if let Some(decision) = self.runtime.matches(normalized, is_dir) {
            return decision;
        }
        for scoped in &self.oce {
            if let Some(decision) = scoped.matches(normalized, is_dir) {
                return decision;
            }
        }
        for scoped in &self.git {
            if let Some(decision) = scoped.matches(normalized, is_dir) {
                return decision;
            }
        }
        default_layer().matches(normalized, is_dir).unwrap_or(false)
    }
}

/// Python `_read_lines`：读不出来（不存在、非 UTF-8、无权限）一律当作没有规则。
fn read_lines(path: &Path) -> Vec<String> {
    match fs::read(path) {
        Ok(bytes) => match String::from_utf8(bytes) {
            Ok(text) => py_splitlines(&text)
                .into_iter()
                .map(str::to_string)
                .collect(),
            Err(_) => Vec::new(),
        },
        Err(_) => Vec::new(),
    }
}

fn layer_from_file(path: &Path) -> RuleLayer {
    let lines = read_lines(path);
    RuleLayer::new(lines.iter().map(String::as_str))
}

/// 一次遍历收集两族规则文件（根目录那两份由调用方负责）。
fn scan_rules(
    root: &Path,
    oceignore_name: &str,
    gitignore_name: &str,
    oce_found: &mut Vec<ScopedRules>,
    git_found: &mut Vec<ScopedRules>,
) {
    let skip: HashSet<&str> = SKIP_DIRS.iter().copied().collect();
    // (目录, 相对根的 posix 路径, 深度)
    let mut stack: Vec<(PathBuf, String, usize)> = vec![(root.to_path_buf(), String::new(), 0)];
    while let Some((directory, base, depth)) = stack.pop() {
        if depth >= MAX_SCAN_DEPTH {
            continue;
        }
        let Ok(entries) = fs::read_dir(&directory) else {
            continue;
        };
        let mut has_oce = false;
        let mut has_git = false;
        for entry in entries.flatten() {
            let Ok(file_type) = entry.file_type() else {
                continue;
            };
            let name_os = entry.file_name();
            let Some(name) = name_os.to_str() else {
                continue;
            };
            let is_dir = if file_type.is_symlink() {
                // 指向目录的符号链接在 os.walk 里归入 dirnames：既不下探，也不算规则文件。
                fs::metadata(entry.path())
                    .map(|m| m.is_dir())
                    .unwrap_or(false)
            } else {
                file_type.is_dir()
            };
            if is_dir {
                if !file_type.is_symlink() && !skip.contains(name) {
                    let child_base = if base.is_empty() {
                        name.to_string()
                    } else {
                        format!("{base}/{name}")
                    };
                    stack.push((entry.path(), child_base, depth + 1));
                }
                continue;
            }
            if name == oceignore_name {
                has_oce = true;
            }
            if name == gitignore_name {
                has_git = true;
            }
        }
        if base.is_empty() {
            continue;
        }
        if has_oce {
            let layer = layer_from_file(&directory.join(oceignore_name));
            if !layer.is_empty() {
                oce_found.push(ScopedRules::new(base.clone(), layer));
            }
        }
        if has_git {
            let layer = layer_from_file(&directory.join(gitignore_name));
            if !layer.is_empty() {
                git_found.push(ScopedRules::new(base, layer));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn write(path: &Path, text: &str) {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        fs::write(path, text).unwrap();
    }

    fn matcher(root: &Path, runtime: &[&str]) -> LayeredIgnoreMatcher {
        let runtime: Vec<String> = runtime.iter().map(|s| s.to_string()).collect();
        LayeredIgnoreMatcher::new(root, &runtime)
    }

    #[test]
    fn ignore_layers_and_negation() {
        let dir = tempfile::tempdir().unwrap();
        write(&dir.path().join(".gitignore"), "*.log\nsecret.txt\n");
        write(&dir.path().join(".oceignore"), "!secret.txt\n");
        let m = matcher(dir.path(), &["runtime.txt"]);
        assert!(m.ignores("app.log", false));
        assert!(!m.ignores("secret.txt", false));
        assert!(m.ignores("runtime.txt", false));
        assert!(m.ignores(".git/config", false));
    }

    #[test]
    fn nested_gitignore_scoped_to_its_directory() {
        let dir = tempfile::tempdir().unwrap();
        write(&dir.path().join(".gitignore"), "*.log\n");
        write(&dir.path().join("sub/.gitignore"), "generated/\n*.tmp\n");
        fs::create_dir_all(dir.path().join("other")).unwrap();
        let m = matcher(dir.path(), &[]);
        assert!(m.ignores("sub/generated/x.py", true));
        assert!(m.ignores("sub/deep/generated/x.py", true));
        assert!(m.ignores("sub/a.tmp", false));
        assert!(m.ignores("app.log", false));
        assert!(!m.ignores("other/generated/x.py", true));
        assert!(!m.ignores("other/a.tmp", false));
    }

    #[test]
    fn deeper_gitignore_negation_wins_over_shallower() {
        let dir = tempfile::tempdir().unwrap();
        write(&dir.path().join(".gitignore"), "*.py\n");
        write(&dir.path().join("sub/.gitignore"), "!local.py\n");
        let m = matcher(dir.path(), &[]);
        assert!(!m.ignores("sub/local.py", false));
        assert!(m.ignores("sub/other.py", false));
        assert!(m.ignores("top.py", false));
    }

    #[test]
    fn language_defaults_apply_without_gitignore() {
        let dir = tempfile::tempdir().unwrap();
        let m = matcher(dir.path(), &[]);
        for ignored in [
            "__pycache__/a.pyc",
            "node_modules/x.js",
            "target/debug/app",
            ".next/cache.js",
            "dist/a.js",
            "_build/x",
            ".dart_tool/x",
            "obj/Debug/a.dll",
            "a.pyc",
            "a.min.js",
        ] {
            assert!(m.ignores(ignored, false), "{ignored}");
        }
        for kept in [
            "src/main.py",
            "packages/web/index.ts",
            "bin/run.py",
            "lib/core.cpp",
        ] {
            assert!(!m.ignores(kept, false), "{kept}");
        }
    }

    #[test]
    fn gitignore_negation_overrides_language_defaults() {
        let dir = tempfile::tempdir().unwrap();
        write(&dir.path().join(".gitignore"), "!node_modules/\n!dist/\n");
        let m = matcher(dir.path(), &[]);
        assert!(!m.ignores("node_modules/x.js", false));
        assert!(!m.ignores("dist/a.js", true));
        assert!(m.ignores(".git/config", false));
    }

    #[test]
    fn invalid_patterns_are_dropped() {
        // 反向范围与孤立转义：Python 会抛异常，这里直接忽略该条，其余规则照常生效。
        let dir = tempfile::tempdir().unwrap();
        write(
            &dir.path().join(".gitignore"),
            "[z-a].txt\ntrailing\\\n*.keep\n[abc\n",
        );
        let m = matcher(dir.path(), &[]);
        assert!(m.ignores("x.keep", false));
        assert!(!m.ignores("a.txt", false));
    }

    #[test]
    fn bracket_classes_are_literal_like_python() {
        let dir = tempfile::tempdir().unwrap();
        write(
            &dir.path().join(".gitignore"),
            "f[0-9].txt\ng[!a].md\nh[]x].c\n",
        );
        let m = matcher(dir.path(), &[]);
        assert!(m.ignores("f3.txt", false));
        assert!(!m.ignores("fa.txt", false));
        assert!(m.ignores("gb.md", false));
        assert!(!m.ignores("ga.md", false));
        assert!(m.ignores("h].c", false));
        assert!(m.ignores("hx.c", false));
    }
}
