//! 多目标问题的重排子问题拆分（纯文本）。
//!
//! 「用户密码支持哪些加密方式，SM4 和 BCrypt 的实现在哪里」同时问了几件事：rerank 拿整句比对时，
//! 只回答其中一件的片段（只回答「支持哪些加密方式」的 `EncryptDecryptData`）分数落在中段、贴着截断线，
//! 远端分数的细微波动就让它时有时无。拆成「通用子问题」与「每个目标一个子问题」分别重排后，
//! 每个片段在与它最相关的子问题里拿到明确的分数。
//!
//! 目标只认 [`extract_ident_terms`] 的强线索（`SM4`、`BCrypt`、`@CestcIgnore`）；弱线索（`Feign`）、
//! 无线索、单目标、目标过多都不拆分（返回 `None`），调用方保持原有的单查询路径。

use oce_core::search::IdentTerm;

use crate::ident_terms::{MAX_IDENT_TERMS, extract_ident_terms};
use crate::patterns::{BACKTICK, FILENAME_TOKEN, FLOW_ARROW, PATH_TOKEN};

/// 目标数上限（合并限定名之后计数）：rerank 调用次数随子问题数成倍增加，目标再多时每个子问题也不再有区分度。
pub const MAX_SPLIT_TARGETS: usize = 4;

/// 目标在问题里出现的总次数上限（含路径里的）：正常问题每个目标只写一两次；超过即不拆分，
/// 同一目标重复成千上万次的长输入不会在拆分上耗时（扫描到第 33 次就停）。
pub const MAX_TARGET_OCCURRENCES: usize = 32;

/// 子句分隔符；代码 token、反引号内、两个目标之间的逗号不算分隔。
const CLAUSE_DELIMITERS: &[char] = &['，', '。', '；', ';', ',', '.', '!', '?', '！', '？', '\n'];

/// 并列目标之间的连接词（长的在前：`以及` 先于 `及`）。去掉一个目标时，与它相邻的一个连接词一并去掉。
const CONNECTORS: &[&str] = &[
    "以及", "或者", "还有", "and", "or", "&", "和", "与", "及", "跟", "或", "、", "/", "，", ",",
];

/// 删掉目标后，删除处左侧文本不能以这些运算、关系符号结尾，右侧（[`DANGLING_AFTER`]）不能以它们开头：
/// 留下「用 + 让全局对象…」「到的注册链路…」这类残缺查询。`/`、`&` 作为并列连接词时已随目标一并去掉，
/// 这里剩下的是没能去掉的。
const DANGLING_BEFORE: &[&str] = &[
    "->", "=>", "→", "⇒", "+", "/", "|", "&", "=", "<", ">", "*", "^", "~", "-", "从", "到", "至",
];
const DANGLING_AFTER: &[&str] = &[
    "->", "=>", "→", "⇒", "+", "/", "|", "&", "=", "<", ">", "*", "^", "~", "-", "到", "至",
];

/// 子问题开头不能是这些（原问题本身就这样开头的除外）：右括号、分隔标点、运算符号与连接词。
const BAD_START_CHARS: &[char] = &[
    ')', '）', ']', '】', '>', '}', '》', '」', '』', '”', '’', '，', '。', '、', '；', '：', '？',
    '！', ',', '.', ';', ':', '?', '!', '…', '—', '～', '·', '+', '/', '|', '&', '=', '*', '^',
    '~', '-',
];
const BAD_START_WORDS: &[&str] = &[
    "以及", "或者", "还有", "和", "与", "及", "跟", "或", "到", "至", "and", "or", "->", "=>", "→",
];

/// 括号对（左、右不同的字符）；`"`、`'`、`` ` `` 另按引号处理。
const BRACKET_PAIRS: &[(char, char)] = &[
    ('(', ')'),
    ('（', '）'),
    ('[', ']'),
    ('【', '】'),
    ('<', '>'),
    ('{', '}'),
    ('《', '》'),
    ('「', '」'),
    ('『', '』'),
    ('“', '”'),
    ('‘', '’'),
];

/// 判断「有没有实质内容」时忽略的疑问词、泛指词与虚词（长的在前）：
/// 去掉目标后只剩「的实现在哪里」「怎么实现的」「是什么」的子问题对重排没有区分度。
const CJK_FILLERS: &[&str] = &[
    "在哪里",
    "在哪儿",
    "为什么",
    "怎么样",
    "是什么",
    "在哪",
    "哪里",
    "哪儿",
    "哪些",
    "哪个",
    "什么",
    "怎么",
    "怎样",
    "如何",
    "实现",
    "定义",
    "调用",
    "引用",
    "使用",
    "用法",
    "作用",
    "区别",
    "代码",
    "源码",
    "逻辑",
    "位置",
    "方法",
    "函数",
    "文件",
    "处理",
    "分别",
    "以及",
    "或者",
    "还有",
    "一下",
    "请问",
    "帮我",
    "找到",
    "查找",
    "看看",
    "的",
    "地",
    "得",
    "了",
    "吗",
    "呢",
    "吧",
    "啊",
    "是",
    "被",
    "有",
    "在",
    "和",
    "与",
    "及",
    "跟",
    "或",
    "都",
    "类",
    "找",
    "请",
];

/// 英文问句里的疑问词、助动词与泛指词（同上，只用于判断实质内容）。
const EN_FILLERS: &[&str] = &[
    "about",
    "and",
    "are",
    "between",
    "call",
    "called",
    "calls",
    "can",
    "class",
    "classes",
    "code",
    "define",
    "defined",
    "definition",
    "did",
    "difference",
    "does",
    "explain",
    "file",
    "files",
    "find",
    "for",
    "from",
    "function",
    "functions",
    "handle",
    "handled",
    "how",
    "implement",
    "implementation",
    "implemented",
    "its",
    "located",
    "logic",
    "method",
    "methods",
    "please",
    "show",
    "that",
    "the",
    "their",
    "there",
    "these",
    "this",
    "those",
    "use",
    "used",
    "uses",
    "usage",
    "was",
    "were",
    "what",
    "when",
    "where",
    "which",
    "who",
    "why",
    "with",
    "work",
    "works",
    "you",
];

fn is_ident_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_' || c == '$'
}

fn is_cjk(c: char) -> bool {
    ('\u{4e00}'..='\u{9fff}').contains(&c)
}

/// 目标在问题里的一处出现（字节区间含写法外壳：`@X`、`` `X` ``、`[X]`、`X(...)`）。
#[derive(Debug, Clone, Copy)]
struct Occurrence {
    start: usize,
    end: usize,
    /// 目标编号（按首次出现顺序）。
    target: usize,
}

/// 按标点切出的子句（字节区间不含分隔符）；`delimiter` 是紧随其后的分隔符，拼接子问题时沿用。
#[derive(Debug, Clone, Copy)]
struct Clause {
    start: usize,
    end: usize,
    delimiter: Option<char>,
}

impl Clause {
    fn contains(&self, o: &Occurrence) -> bool {
        o.start >= self.start && o.end <= self.end
    }
}

/// 多目标问题拆成重排子问题：通用子问题（若有实质内容）在前，其后每个目标一个，去重。
/// 目标少于 2 个或多于 [`MAX_SPLIT_TARGETS`] 个、出现次数超过 [`MAX_TARGET_OCCURRENCES`]、
/// 一个目标的写法外壳包住了另一个目标、不同的子问题少于 2 个时返回 `None`。
pub fn split_target_queries(query: &str) -> Option<Vec<String>> {
    split_target_queries_with(query, &extract_ident_terms(query))
}

/// 同 [`split_target_queries`]，目标取自调用方给出的线索（管线用它注入的提取函数）。
/// 线索来自 [`extract_ident_terms`]，至多 [`MAX_IDENT_TERMS`] 个：数量达到上限时可能被截断过，
/// 漏掉的线索无从判断目标数是否超限，一律不拆分。
pub fn split_target_queries_with(query: &str, terms: &[IdentTerm]) -> Option<Vec<String>> {
    if terms.len() >= MAX_IDENT_TERMS {
        return None;
    }
    let mut names: Vec<String> = Vec::new();
    for term in terms.iter().filter(|t| !t.weak) {
        let bare = term.text.trim_start_matches('@').to_ascii_lowercase();
        if !bare.is_empty() && !names.contains(&bare) {
            names.push(bare);
        }
    }
    if names.len() < 2 {
        return None;
    }
    let (occurrences, target_count) = find_occurrences(query, &names)?;
    if !(2..=MAX_SPLIT_TARGETS).contains(&target_count) {
        return None;
    }
    let clauses = split_clauses(query, &occurrences);
    let cjk = query.chars().any(is_cjk);
    let targets_in: Vec<Vec<usize>> = clauses
        .iter()
        .map(|c| {
            let mut found: Vec<usize> = occurrences
                .iter()
                .filter(|o| c.contains(o))
                .map(|o| o.target)
                .collect();
            found.sort_unstable();
            found.dedup();
            found
        })
        .collect();

    let mut queries: Vec<String> = Vec::new();
    let general_parts: Vec<(String, Option<char>)> = if targets_in.iter().any(Vec::is_empty) {
        clauses
            .iter()
            .zip(&targets_in)
            .filter(|(_, targets)| targets.is_empty())
            .map(|(c, _)| Some((render(query, c, &occurrences, |_| true)?, c.delimiter)))
            .collect::<Option<_>>()?
    } else {
        // 没有通用子句：从各子句里去掉全部目标（连同悬空的连接词），只留有实质内容的部分。
        let mut parts: Vec<(String, Option<char>)> = Vec::new();
        for c in &clauses {
            let text = render(query, c, &occurrences, |_| true)?;
            if substantive(&text) && !parts.iter().any(|(p, _)| *p == text) {
                parts.push((text, c.delimiter));
            }
        }
        parts
    };
    let general = join(&general_parts, cjk);
    if substantive(&general) {
        queries.push(general);
    }
    for target in 0..target_count {
        let parts: Vec<(String, Option<char>)> = clauses
            .iter()
            .zip(&targets_in)
            .filter(|(_, targets)| targets.is_empty() || targets.contains(&target))
            .map(|(c, _)| {
                Some((
                    render(query, c, &occurrences, |t| t != target)?,
                    c.delimiter,
                ))
            })
            .collect::<Option<_>>()?;
        let sub = join(&parts, cjk);
        if !sub.is_empty() && !queries.contains(&sub) {
            queries.push(sub);
        }
    }
    // 总兜底：宁可不拆，也不把残缺的查询送去重排。
    if queries.len() < 2 || !queries.iter().all(|q| complete(q, query)) {
        return None;
    }
    Some(queries)
}

/// 找出各目标在问题里的出现位置。按「代码 token」（限定名 `ident((.|::)ident)*`，分隔符与
/// `patterns::QUALIFIED_IDENTIFIER` 一致）匹配：token 本身或其中一段与线索大小写不敏感相等即算出现，
/// 整个 token 一起去掉（`BCrypt.encode`）。目标按「token 里命中的线索集合」区分：一个限定名里的几段
/// （`UserService.getUserById`、`UserService::get_user_by_id`）是一个目标；共享类名的不同限定名
/// （`UserService.deleteUserById`）是另一个目标；`BCrypt.encode` 与单独的 `BCrypt` 是同一个目标。
/// 路径、文件名里的同名片段不算。返回 `(出现位置, 目标数)`，目标按首次出现顺序编号。
/// 去掉目标会留下残缺写法、或拆开会丢掉问题含义时返回 `None`：出现次数超过 [`MAX_TARGET_OCCURRENCES`]；
/// 外壳包住了另一个目标（`SM4Utils(user_id)`）；参数表认不出来（括号没闭合、字符串没闭合）；
/// 目标（含外壳）挨着没能并入限定名的 `::`、`#`、成员访问或下标（`::SM4`、`SM4::<T>`、`Foo#bar`、
/// `getUserById(id).isActive()`、`` `SM4`::<Key> ``）；目标（含外壳）挨着调用链箭头（`A -> B`，问的是两者之间的关系）。
fn find_occurrences(text: &str, names: &[String]) -> Option<(Vec<Occurrence>, usize)> {
    // 标识符字符都是 ASCII，按字节扫描即可（多字节字符的字节都 >= 0x80，不会被当成标识符）。
    let bytes = text.as_bytes();
    let ident = |b: u8| b.is_ascii_alphanumeric() || b == b'_' || b == b'$';
    let ident_start = |b: u8| b.is_ascii_alphabetic() || b == b'_' || b == b'$';
    let mut paths = PathSpans::default();
    let mut seen = 0usize;
    let mut targets: Vec<Vec<usize>> = Vec::new();
    let mut occurrences: Vec<Occurrence> = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        if !ident(bytes[i]) || (i > 0 && ident(bytes[i - 1])) {
            i += 1;
            continue;
        }
        let start = i;
        let mut segments: Vec<(usize, usize)> = Vec::new();
        loop {
            let seg_start = i;
            while i < bytes.len() && ident(bytes[i]) {
                i += 1;
            }
            segments.push((seg_start, i));
            let separator = [&b"::"[..], b"."]
                .into_iter()
                .find(|sep| bytes[i..].starts_with(sep))
                .filter(|sep| bytes.get(i + sep.len()).is_some_and(|&b| ident_start(b)));
            match separator {
                Some(sep) => i += sep.len(),
                None => break,
            }
        }
        let end = i;
        let whole = &text[start..end];
        let mut matched: Vec<usize> = names
            .iter()
            .enumerate()
            .filter(|(_, name)| {
                whole.eq_ignore_ascii_case(name)
                    || segments
                        .iter()
                        .any(|&(s, e)| text[s..e].eq_ignore_ascii_case(name))
            })
            .map(|(k, _)| k)
            .collect();
        if matched.is_empty() {
            continue;
        }
        seen += 1;
        if seen > MAX_TARGET_OCCURRENCES {
            return None;
        }
        if paths.covers(text, start, end) {
            continue;
        }
        if glued(text, start, end, false) {
            return None;
        }
        matched.sort_unstable();
        let target = match targets.iter().position(|t| *t == matched) {
            Some(k) => k,
            None => {
                targets.push(matched);
                targets.len() - 1
            }
        };
        let (start, end) = with_shell(text, start, end)?;
        // 外壳（参数表）包住了后面的目标：去掉外层目标会连带去掉里面的目标，不拆分。
        if occurrences.last().is_some_and(|prev| start < prev.end) || glued(text, start, end, true)
        {
            return None;
        }
        occurrences.push(Occurrence { start, end, target });
    }
    Some((occurrences, targets.len()))
}

/// 判断 token 是否在路径或文件名里（`src/SM4/BCrypt.java`）。路径、文件名只由 `[A-Za-z0-9_.-/\]` 组成，
/// 只需在 token 所在的这类字符的最长连续段里匹配，不扫描全文；相邻 token 落在同一段时复用结果。
#[derive(Default)]
struct PathSpans {
    window: (usize, usize),
    spans: Vec<(usize, usize)>,
}

impl PathSpans {
    fn covers(&mut self, text: &str, start: usize, end: usize) -> bool {
        // `$` 不会出现在路径里，但它是标识符字符：纳入段内，边界判断才与全文扫描一致。
        let path_char = |b: u8| {
            b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-' | b'/' | b'\\' | b'$')
        };
        let bytes = text.as_bytes();
        if !(self.window.0 <= start && end <= self.window.1 && self.window.0 < self.window.1) {
            let mut lo = start;
            while lo > 0 && path_char(bytes[lo - 1]) {
                lo -= 1;
            }
            let mut hi = end;
            while hi < bytes.len() && path_char(bytes[hi]) {
                hi += 1;
            }
            let window = &text[lo..hi];
            self.window = (lo, hi);
            self.spans = PATH_TOKEN
                .spans(window)
                .into_iter()
                .chain(FILENAME_TOKEN.spans(window))
                .map(|(s, e)| (lo + s, lo + e))
                .collect();
        }
        self.spans.iter().any(|&(s, e)| start >= s && start < e)
    }
}

/// 去掉 `[start, end)` 后是否会留下残缺写法，或目标处在调用链里。`shelled` 为假时检查 token 本身：
/// 前后紧挨着没能并入限定名的 `::`、`#`，或前面紧挨着 `.`（`).isActive` 的成员）；为真时检查含外壳的区间，
/// 另外不许后面紧跟成员访问、调用、下标（`getUserById(id).isActive()`、`` `SM4`::<Key> ``），也不许前后紧贴标识符或括号。
/// 两种都检查可隔空白的调用链箭头。
fn glued(text: &str, start: usize, end: usize, shelled: bool) -> bool {
    let ident_start = |c: char| c.is_ascii_alphabetic() || c == '_' || c == '$';
    let (before, after) = (&text[..start], &text[end..]);
    let joiner_before = before.ends_with("::") || before.ends_with('#') || before.ends_with('.');
    let joiner_after = after.starts_with("::") || after.starts_with('#');
    let continued = shelled
        && (after.starts_with(['(', '[', '（'])
            || after.chars().next().is_some_and(is_ident_char)
            || after
                .strip_prefix('.')
                .is_some_and(|rest| rest.starts_with(ident_start))
            || before
                .chars()
                .next_back()
                .is_some_and(|c| is_ident_char(c) || matches!(c, ')' | ']')));
    joiner_before
        || joiner_after
        || continued
        || beside_flow_arrow(text, start, end)
        || in_generics(text, start, end)
}

/// 目标挨着泛型尖括号或位于 `<…>` 里（`SM4Cipher<KeyType>`、`HashMap<UserId, UserData>`、
/// `Map<String, SM4Cipher>`）：拆开会留下 `SM4Cipher<>`、`<KeyType>`，保守地不拆。
/// 往两侧跨过空白、逗号、标识符等类型表达式里的字符（各至多 120 个），先碰到 `<`（左侧）或 `>`（右侧）即算。
fn in_generics(text: &str, start: usize, end: usize) -> bool {
    let type_char = |c: &char| {
        c.is_ascii_alphanumeric()
            || matches!(
                c,
                '_' | '$' | '.' | ':' | ',' | ' ' | '\t' | '?' | '&' | '*' | '[' | ']'
            )
    };
    let after = text[end..].trim_start_matches([' ', '\t']);
    let before = text[..start].trim_end_matches([' ', '\t']);
    after.starts_with('<')
        || before.ends_with(['<', '>'])
        || text[..start]
            .chars()
            .rev()
            .take(120)
            .find(|c| !type_char(c))
            == Some('<')
        || text[end..].chars().take(120).find(|c| !type_char(c)) == Some('>')
}

/// 目标挨着（可隔空白）调用链箭头（`->`、`→`、`=>` …，与 `patterns::FLOW_ARROW` 一致）。
fn beside_flow_arrow(text: &str, start: usize, end: usize) -> bool {
    // 箭头至多 3 个字符：只看目标前后各 3 个字符，不扫描全文。
    let head: Vec<char> = text[..start].trim_end().chars().rev().take(3).collect();
    let head: String = head.into_iter().rev().collect();
    let tail: String = text[end..].trim_start().chars().take(3).collect();
    FLOW_ARROW
        .spans(&head)
        .iter()
        .any(|&(_, e)| e == head.len())
        || FLOW_ARROW.match_at(&tail, 0)
}

/// 把 token 区间扩展到写法外壳：紧随的参数表 `X(...)`（名字与括号之间可以有空白，全角括号同样认，
/// 如 `SM4Utils (user_id)`、`SM4（国密）`）、`@X`、`[X]`、反引号。参数表认不出来时返回 `None`。
fn with_shell(text: &str, mut start: usize, mut end: usize) -> Option<(usize, usize)> {
    let rest = &text[end..];
    let open = end + rest.len() - rest.trim_start_matches([' ', '\t', '\u{3000}']).len();
    if let Some(c) = text[open..]
        .chars()
        .next()
        .filter(|c| matches!(c, '(' | '（'))
    {
        let close = if c == '(' { ')' } else { '）' };
        end = matching_paren(text, open, c, close)? + close.len_utf8();
    }
    if text[..start].ends_with('@') {
        start -= 1;
    }
    if text[..start].ends_with('[') && text[end..].starts_with(']') {
        start -= 1;
        end += 1;
    }
    if text[..start].ends_with('`') && text[end..].starts_with('`') {
        start -= 1;
        end += 1;
    }
    Some((start, end))
}

/// `open` 处的左括号 `left` 对应的右括号 `right`：跳过字符串（`"…"`、`'…'`）里的括号与反斜杠转义的字符。
/// 跨行、过长（> 160 字符）、括号或字符串没闭合时不认。
fn matching_paren(text: &str, open: usize, left: char, right: char) -> Option<usize> {
    let mut depth = 0usize;
    let mut quote: Option<char> = None;
    let mut escaped = false;
    for (offset, c) in text[open..].char_indices().take(160) {
        if c == '\n' {
            return None;
        }
        if escaped {
            escaped = false;
            continue;
        }
        if c == '\\' {
            escaped = true;
            continue;
        }
        if let Some(q) = quote {
            if c == q {
                quote = None;
            }
            continue;
        }
        if c == '"' || c == '\'' {
            quote = Some(c);
        } else if c == left {
            depth += 1;
        } else if c == right {
            depth = depth.saturating_sub(1);
            if depth == 0 {
                return Some(open + offset);
            }
        }
    }
    None
}

/// 按标点切子句。目标（含外壳）、反引号内、标识符之间的点号（`v1.2`）、紧跟标识符起始字符的点号
/// （调用表达式里的 `(id).isActive()`）不切；
/// 两个目标之间只隔一个逗号（`SM4，BCrypt 的实现`）时逗号是并列连接，也不切。
fn split_clauses(text: &str, occurrences: &[Occurrence]) -> Vec<Clause> {
    // 反引号区间有序且不重叠，按游标前进（分隔符很多时不逐个比较全部区间）。
    let ticks = BACKTICK.spans(text);
    let mut tick = 0;
    let chars: Vec<(usize, char)> = text.char_indices().collect();
    let mut clauses = Vec::new();
    let mut start = 0;
    for (k, &(b, c)) in chars.iter().enumerate() {
        if !CLAUSE_DELIMITERS.contains(&c) {
            continue;
        }
        while tick < ticks.len() && ticks[tick].1 <= b {
            tick += 1;
        }
        let in_target = occurrences.iter().any(|o| b >= o.start && b < o.end);
        let in_ticks = ticks.get(tick).is_some_and(|&(s, e)| b > s && b < e);
        let next = chars.get(k + 1).map(|&(_, n)| n);
        let dotted = c == '.'
            && (next.is_some_and(|n| n.is_ascii_alphabetic() || n == '_' || n == '$')
                || (k > 0 && is_ident_char(chars[k - 1].1) && next.is_some_and(is_ident_char)));
        let listed = matches!(c, ',' | '，') && {
            let before = text[..b].trim_end().len();
            let after = text.len() - text[b + c.len_utf8()..].trim_start().len();
            occurrences.iter().any(|o| o.end == before)
                && occurrences.iter().any(|o| o.start == after)
        };
        if in_target || in_ticks || dotted || listed {
            continue;
        }
        if !text[start..b].trim().is_empty() {
            clauses.push(Clause {
                start,
                end: b,
                delimiter: Some(c),
            });
        }
        start = b + c.len_utf8();
    }
    if !text[start..].trim().is_empty() {
        clauses.push(Clause {
            start,
            end: text.len(),
            delimiter: None,
        });
    }
    clauses
}

/// 子句原文去掉 `drop` 为真的目标（连同外壳与相邻的一个连接词），整理空白；没有要去掉的目标时原样（去首尾空白）。
fn render(
    text: &str,
    clause: &Clause,
    occurrences: &[Occurrence],
    drop: impl Fn(usize) -> bool,
) -> Option<String> {
    let mut cuts: Vec<(usize, usize)> = Vec::new();
    for o in occurrences
        .iter()
        .filter(|o| clause.contains(o) && drop(o.target))
    {
        cuts.push((o.start, o.end));
        let free = |cut: &(usize, usize), cuts: &[(usize, usize)]| {
            !cuts.iter().any(|&(s, e)| cut.0 < e && s < cut.1)
        };
        let before = connector_before(text, clause.start, o.start).filter(|c| free(c, &cuts));
        if let Some(cut) =
            before.or_else(|| connector_after(text, o.end, clause.end).filter(|c| free(c, &cuts)))
        {
            cuts.push(cut);
        }
    }
    let raw = &text[clause.start..clause.end];
    if cuts.is_empty() {
        return Some(raw.trim().to_owned());
    }
    cuts.sort_unstable();
    // 重叠或只隔空白的删除区间合并成一处。
    let mut regions: Vec<(usize, usize)> = Vec::new();
    for (s, e) in cuts {
        match regions.last_mut() {
            Some(last) if s <= last.1 || text[last.1..s].trim().is_empty() => {
                last.1 = last.1.max(e)
            }
            _ => regions.push((s, e)),
        }
    }
    // 删除处两侧不能留下悬空的运算、关系符号（`用 + 让…`、`到的注册链路…`）。
    for (k, &(s, e)) in regions.iter().enumerate() {
        let lo = if k == 0 {
            clause.start
        } else {
            regions[k - 1].1
        };
        let hi = regions.get(k + 1).map_or(clause.end, |r| r.0);
        let left = text[lo..s].trim_end();
        let right = text[e..hi].trim_start();
        if DANGLING_BEFORE.iter().any(|op| left.ends_with(op))
            || DANGLING_AFTER.iter().any(|op| right.starts_with(op))
        {
            return None;
        }
    }
    // 删除处落在原文的一对括号、引号里时，删完后里面不能只剩空白、标点或连接词（`轮换密钥（）`、`（ / ）`）。
    // 按原文位置判断：原文本来就空的括号（`getUser()`）里没有删除处，不受影响；整对括号随外壳一起删掉的也不算。
    for pair in scan_brackets(raw).pairs {
        let (open, inner, close) = (
            clause.start + pair.open,
            clause.start + pair.inner,
            clause.start + pair.close,
        );
        let removed_with = |at: usize| regions.iter().any(|&(s, e)| s <= at && at < e);
        if removed_with(open) || removed_with(close) {
            continue;
        }
        let inside: Vec<(usize, usize)> = regions
            .iter()
            .copied()
            .filter(|&(s, e)| s >= inner && e <= close)
            .collect();
        if inside.is_empty() {
            continue;
        }
        let mut left = String::new();
        let mut pos = inner;
        for (s, e) in inside {
            left.push_str(&text[pos..s]);
            pos = e;
        }
        left.push_str(&text[pos..close]);
        if blank(&left) {
            return None;
        }
    }
    let mut out = String::with_capacity(raw.len());
    // 删除处两侧都是英文字母数字时留一个空格，免得把前后两个词粘在一起。
    let mut keep = |piece: &str| {
        let glued = out
            .chars()
            .next_back()
            .is_some_and(|c| c.is_ascii_alphanumeric())
            && piece
                .chars()
                .next()
                .is_some_and(|c| c.is_ascii_alphanumeric());
        if glued {
            out.push(' ');
        }
        out.push_str(piece);
    };
    let mut pos = clause.start;
    for (s, e) in regions {
        if s > pos {
            keep(&text[pos..s]);
        }
        pos = pos.max(e);
    }
    keep(&text[pos..clause.end]);
    Some(tidy(&out))
}

/// 位置 `at` 之前（跳过空白）紧挨着的连接词区间。英文连接词要求整词。
fn connector_before(text: &str, lo: usize, at: usize) -> Option<(usize, usize)> {
    let head = text[lo..at].trim_end();
    let end = lo + head.len();
    CONNECTORS.iter().find_map(|conn| {
        if !head.ends_with(conn) {
            return None;
        }
        let start = end - conn.len();
        let word = conn.starts_with(|c: char| c.is_ascii_alphabetic());
        let glued = text[..start]
            .chars()
            .next_back()
            .is_some_and(|c| c.is_ascii_alphanumeric());
        (!word || !glued).then_some((start, end))
    })
}

/// 位置 `at` 之后（跳过空白）紧挨着的连接词区间。英文连接词要求整词。
fn connector_after(text: &str, at: usize, hi: usize) -> Option<(usize, usize)> {
    let tail = text[at..hi].trim_start();
    let start = hi - tail.len();
    CONNECTORS.iter().find_map(|conn| {
        if !tail.starts_with(conn) {
            return None;
        }
        let end = start + conn.len();
        let word = conn.starts_with(|c: char| c.is_ascii_alphabetic());
        let glued = text[end..]
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_alphanumeric());
        (!word || !glued).then_some((start, end))
    })
}

/// 合并空白、去掉两个非 ASCII 字符（汉字、全角标点）之间因删除留下的空格、去掉开头悬空的「的」。
fn tidy(text: &str) -> String {
    let collapsed: Vec<char> = text
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .collect();
    let mut out = String::with_capacity(text.len());
    for (k, &c) in collapsed.iter().enumerate() {
        let prev = k.checked_sub(1).map(|p| collapsed[p]);
        let next = collapsed.get(k + 1).copied();
        let between_wide =
            prev.is_some_and(|p| !p.is_ascii()) && next.is_some_and(|n| !n.is_ascii());
        // 删除后贴着括号内侧的空格（`（ FlaskClient ）`）一并去掉。
        let inside_bracket = prev.is_some_and(|p| BRACKET_PAIRS.iter().any(|&(o, _)| o == p))
            || next.is_some_and(|n| BRACKET_PAIRS.iter().any(|&(_, cl)| cl == n));
        if !(c == ' ' && (between_wide || inside_bracket)) {
            out.push(c);
        }
    }
    out.strip_prefix('的').unwrap_or(&out).trim().to_owned()
}

/// 子问题是否完整：括号、引号配平；不以悬空的标点、右括号、运算符号或连接词开头（原问题本身就这样开头的除外）。
/// 删除目标后新产生的空括号在 [`render`] 里按原文位置判断（原文本来就空的 `getUser()` 不受影响）。
fn complete(sub: &str, original: &str) -> bool {
    if !scan_brackets(sub).balanced {
        return false;
    }
    let original = original.trim_start();
    let bad_char = sub
        .chars()
        .next()
        .is_some_and(|c| BAD_START_CHARS.contains(&c) && !original.starts_with(c));
    let bad_word = BAD_START_WORDS.iter().any(|w| {
        let word = w.starts_with(|c: char| c.is_ascii_alphabetic());
        sub.starts_with(w)
            && !(word
                && sub[w.len()..]
                    .chars()
                    .next()
                    .is_some_and(|c| c.is_ascii_alphanumeric()))
            && !original.starts_with(w)
    });
    !sub.trim().is_empty() && !bad_char && !bad_word
}

/// 一对配好的括号或引号（字节位置）：左括号起点、内容起点、右括号起点。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct BracketPair {
    open: usize,
    inner: usize,
    close: usize,
}

/// 括号与引号的扫描结果。
struct Brackets {
    pairs: Vec<BracketPair>,
    /// 全部配平：没有落单或错配的括号、没闭合的引号。
    balanced: bool,
}

/// 扫描括号与引号：跳过字符串里的括号与反斜杠转义；两个英文字母之间的 `'` 是撇号（`What's`），不是引号。
/// 错配或落单的括号只记为不配平，不影响其余括号对的识别。
fn scan_brackets(text: &str) -> Brackets {
    let chars: Vec<(usize, char)> = text.char_indices().collect();
    let mut stack: Vec<(char, usize, usize)> = Vec::new();
    let mut quote: Option<(char, usize)> = None;
    let mut escaped = false;
    let mut pairs = Vec::new();
    let mut balanced = true;
    for (k, &(b, c)) in chars.iter().enumerate() {
        if escaped {
            escaped = false;
            continue;
        }
        if c == '\\' {
            escaped = true;
            continue;
        }
        if let Some((q, open)) = quote {
            if c == q {
                pairs.push(BracketPair {
                    open,
                    inner: open + q.len_utf8(),
                    close: b,
                });
                quote = None;
            }
            continue;
        }
        let apostrophe = c == '\''
            && k > 0
            && chars[k - 1].1.is_ascii_alphabetic()
            && chars
                .get(k + 1)
                .is_some_and(|&(_, n)| n.is_ascii_alphabetic());
        if matches!(c, '"' | '`' | '\'') && !apostrophe {
            quote = Some((c, b));
        } else if let Some(&(_, close)) = BRACKET_PAIRS.iter().find(|&&(o, _)| o == c) {
            stack.push((close, b, b + c.len_utf8()));
        } else if BRACKET_PAIRS.iter().any(|&(_, cl)| cl == c) {
            match stack.last() {
                Some(&(expected, open, inner)) if expected == c => {
                    stack.pop();
                    pairs.push(BracketPair {
                        open,
                        inner,
                        close: b,
                    });
                }
                _ => balanced = false,
            }
        }
    }
    Brackets {
        pairs,
        balanced: balanced && stack.is_empty() && quote.is_none(),
    }
}

/// 括号里只剩空白、标点或连接词（引号算内容：`(")")` 里有一个字符串）。
fn blank(inner: &str) -> bool {
    let mut rest = inner.to_owned();
    for conn in CONNECTORS {
        rest = rest.replace(conn, " ");
    }
    rest.chars().all(|c| {
        c.is_whitespace()
            || (c.is_ascii_punctuation() && !matches!(c, '"' | '\'' | '`'))
            || matches!(c, '\u{2010}'..='\u{205e}' | '\u{3000}'..='\u{303f}' | '\u{ff00}'..='\u{ff0f}' | '\u{ff1a}'..='\u{ff20}' | '\u{ff3b}'..='\u{ff40}' | '\u{ff5b}'..='\u{ff65}')
    })
}

/// 子句按原顺序拼接，子句之间沿用原分隔符（原文最后一个子句没有分隔符时用逗号）。
fn join(parts: &[(String, Option<char>)], cjk: bool) -> String {
    let parts: Vec<&(String, Option<char>)> = parts.iter().filter(|(t, _)| !t.is_empty()).collect();
    let mut out = String::new();
    for (k, (text, delimiter)) in parts.iter().enumerate() {
        out.push_str(text);
        if k + 1 == parts.len() {
            break;
        }
        match delimiter {
            Some('\n') => out.push('\n'),
            Some(c) if c.is_ascii() => {
                out.push(*c);
                out.push(' ');
            }
            Some(c) => out.push(*c),
            None if cjk => out.push('，'),
            None => out.push_str(", "),
        }
    }
    out
}

/// 去掉疑问词、泛指词与虚词后，至少还有 2 个汉字或一个 3 个字母以上的英文词。
fn substantive(text: &str) -> bool {
    let mut rest = text.to_owned();
    for filler in CJK_FILLERS {
        rest = rest.replace(filler, " ");
    }
    if rest.chars().filter(|&c| is_cjk(c)).count() >= 2 {
        return true;
    }
    rest.split(|c: char| !c.is_ascii_alphabetic())
        .any(|w| w.len() >= 3 && !EN_FILLERS.contains(&w.to_ascii_lowercase().as_str()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn split(q: &str) -> Option<Vec<String>> {
        split_target_queries(q)
    }

    #[test]
    fn user_reported_multi_target_queries() {
        assert_eq!(
            split("用户密码支持哪些加密方式，SM4 和 BCrypt 的实现在哪里").unwrap(),
            [
                "用户密码支持哪些加密方式",
                "用户密码支持哪些加密方式，SM4 的实现在哪里",
                "用户密码支持哪些加密方式，BCrypt 的实现在哪里",
            ]
        );
        assert_eq!(
            split("SM4 和 BCrypt 加密实现").unwrap(),
            ["加密实现", "SM4 加密实现", "BCrypt 加密实现"]
        );
        assert_eq!(
            split("用户密码支持哪些加密方式。SM4 的实现在哪里。BCrypt 的实现在哪里。").unwrap(),
            [
                "用户密码支持哪些加密方式",
                "用户密码支持哪些加密方式。SM4 的实现在哪里",
                "用户密码支持哪些加密方式。BCrypt 的实现在哪里",
            ]
        );
        // 不加空格、连接词紧贴目标。
        assert_eq!(
            split("SM4和BCrypt是怎么实现的").unwrap(),
            ["SM4是怎么实现的", "BCrypt是怎么实现的"]
        );
    }

    #[test]
    fn no_split_without_multiple_strong_targets() {
        for q in [
            // 无线索
            "数据字典的缓存刷新是怎么实现的",
            "登录密码输错多次后锁定账号的逻辑在哪里",
            // 单目标
            "BCrypt 密码加密的实现在哪里",
            "加了 @CestcIgnore 注解的接口是怎么被识别为免登录放行的",
            "MinIO 文件上传是怎么实现的",
            // 只有弱线索
            "Feign 调用下游服务时如何透传请求头里的 token",
            "工作流任务审批通过时在哪里调用 Camunda 完成任务",
            // 同一个目标写了两遍（大小写不同）
            "BCrypt 和 bcrypt 的区别",
            // 限定名里的两段是一个目标
            "UserService.getUserById 在哪里调用",
            // Rust/C++ 限定名：`::` 连接的各段是一个目标
            "UserService::get_user_by_id 的实现在哪里",
            "std::collections::HashMap 怎么用",
            // 同一个限定名写两遍、或限定名与它命中的线索单独出现：仍是一个目标
            "UserService.getUserById 在哪里调用，UserService.getUserById 返回什么",
            "BCrypt.encode 和 BCrypt 的区别",
        ] {
            assert_eq!(split(q), None, "{q}");
        }
        // 弱线索不算目标：一强一弱也不拆分。
        assert_eq!(split("Feign 调用时 BCrypt 怎么用"), None);
    }

    #[test]
    fn too_many_targets_are_not_split() {
        assert!(split("SM4、SM3、AES256 和 BCrypt 的实现").is_some());
        assert_eq!(split("SM4、SM3、AES256、RSA2048 和 BCrypt 的实现"), None);
    }

    #[test]
    fn writing_shells_are_removed_with_the_target() {
        assert_eq!(
            split("`SM4` 和 `[BCrypt]` 加密实现").unwrap(),
            ["加密实现", "`SM4` 加密实现", "`[BCrypt]` 加密实现"]
        );
        assert_eq!(
            split("加了 @CestcIgnore 或 [AllowAnonymous] 的接口怎么放行").unwrap(),
            [
                "加了的接口怎么放行",
                "加了 @CestcIgnore 的接口怎么放行",
                "加了 [AllowAnonymous] 的接口怎么放行",
            ]
        );
        assert_eq!(
            split("`[CestcIgnore(\"x, y\")]` 与 @SkipAuth 是怎么放行的").unwrap(),
            [
                "是怎么放行的",
                "`[CestcIgnore(\"x, y\")]` 是怎么放行的",
                "@SkipAuth 是怎么放行的",
            ]
        );
        // `BCrypt.encode(pwd)`：整个调用一起去掉，括号里的逗号不切子句。
        assert_eq!(
            split("SM4Utils 和 BCrypt.encode(pwd, salt) 的区别").unwrap(),
            ["SM4Utils 的区别", "BCrypt.encode(pwd, salt) 的区别"]
        );
    }

    #[test]
    fn dangling_connectors_and_lists() {
        assert_eq!(
            split("SM4、SM3 以及 BCrypt 的加密实现").unwrap(),
            [
                "加密实现",
                "SM4 的加密实现",
                "SM3 的加密实现",
                "BCrypt 的加密实现",
            ]
        );
        // 两个目标之间只隔一个逗号：是并列，不切子句。
        assert_eq!(
            split("SM4，BCrypt 的实现在哪里").unwrap(),
            ["SM4 的实现在哪里", "BCrypt 的实现在哪里"]
        );
        // 去掉目标后只剩空话：不要通用子问题。
        assert_eq!(
            split("SM4 和 BCrypt 是什么").unwrap(),
            ["SM4 是什么", "BCrypt 是什么"]
        );
        assert_eq!(
            split("How are SM4 and BCrypt implemented?").unwrap(),
            ["How are SM4 implemented", "How are BCrypt implemented"]
        );
        assert_eq!(
            split("How do SM4 and BCrypt hash passwords").unwrap(),
            [
                "How do hash passwords",
                "How do SM4 hash passwords",
                "How do BCrypt hash passwords",
            ]
        );
    }

    #[test]
    fn clauses_without_targets_form_the_general_query() {
        // 通用子句可以在后面；每个子问题按原顺序拼接。
        assert_eq!(
            split("SM4 的实现在哪里，BCrypt 的实现在哪里，它们分别用于哪些业务场景").unwrap(),
            [
                "它们分别用于哪些业务场景",
                "SM4 的实现在哪里，它们分别用于哪些业务场景",
                "BCrypt 的实现在哪里，它们分别用于哪些业务场景",
            ]
        );
        // 没有通用子句、各子句去掉目标后都是空话：只有各目标的子问题。
        assert_eq!(
            split("SM4 的实现在哪里？BCrypt 的实现在哪里？").unwrap(),
            ["SM4 的实现在哪里", "BCrypt 的实现在哪里"]
        );
        // 通用子句本身是空话：不单独成为子问题，但仍拼进各目标的子问题。
        assert_eq!(
            split("请问，SM4 和 BCrypt 在哪里").unwrap(),
            ["请问，SM4 在哪里", "请问，BCrypt 在哪里"]
        );
    }

    #[test]
    fn identical_sub_queries_collapse() {
        // 目标都出现在路径里（路径不算出现位置）：子问题全都相同，不拆分。
        assert_eq!(
            split_target_queries_with(
                "src/SM4/BCrypt.java 是什么",
                &[IdentTerm::strong("SM4"), IdentTerm::strong("BCrypt")]
            ),
            None
        );
        // 线索在问题里找不到（注入的提取函数）：不拆分。
        assert_eq!(
            split_target_queries_with(
                "q",
                &[IdentTerm::strong("SM4"), IdentTerm::strong("BCrypt")]
            ),
            None
        );
    }

    #[test]
    fn qualified_names_merge_per_occurrence() {
        // 共享类名的两个限定名是两个目标。
        assert_eq!(
            split("UserService.getUserById 和 UserService.deleteUserById 的实现在哪里").unwrap(),
            [
                "UserService.getUserById 的实现在哪里",
                "UserService.deleteUserById 的实现在哪里",
            ]
        );
        // 目标数按合并限定名之后计：5 个线索、3 个目标，照常拆分。
        assert_eq!(
            split("UserService.getUserById、OrderService.getOrderById 和 BCrypt 的实现在哪里")
                .unwrap(),
            [
                "UserService.getUserById 的实现在哪里",
                "OrderService.getOrderById 的实现在哪里",
                "BCrypt 的实现在哪里",
            ]
        );
    }

    #[test]
    fn shell_enclosing_another_target_is_not_split() {
        // `SM4Utils(user_id)` 的参数表包住了另一个目标 `user_id`：去掉任何一个都会连带损坏另一个，不拆分。
        assert_eq!(split("SM4Utils(user_id) 和 BCrypt 的实现在哪里"), None);
        assert_eq!(split("SM4.encrypt(BCrypt) 和 user_id 是什么关系"), None);
        // 参数表里不是目标时照常拆分。
        assert_eq!(
            split("SM4Utils(pwd) 和 BCrypt 的实现在哪里").unwrap(),
            ["SM4Utils(pwd) 的实现在哪里", "BCrypt 的实现在哪里"]
        );
    }

    #[test]
    fn long_inputs_are_handled_in_linear_time() {
        use std::time::{Duration, Instant};

        // 同一目标重复几万次：数到第 33 次出现就放弃拆分。
        let q = "SM4;BCrypt;".repeat(50_000);
        let terms = extract_ident_terms(&q);
        let started = Instant::now();
        assert_eq!(split_target_queries_with(&q, &terms), None);
        let elapsed = started.elapsed();
        assert!(elapsed < Duration::from_millis(50), "{elapsed:?}");

        // 出现次数刚好在上限内仍照常拆分。
        let q = "SM4，BCrypt；".repeat(MAX_TARGET_OCCURRENCES / 2);
        assert!(split(&q).is_some());

        // 目标很少、分隔符与反引号很多的长输入照常拆分（反引号区间按游标扫描）。
        let q = format!("SM4 和 BCrypt 的实现{}", "；`a`".repeat(5_000));
        let subs = split(&q).unwrap();
        assert_eq!(subs.len(), 2);
        assert!(
            subs[0].starts_with("SM4 的实现；`a`；`a`"),
            "{}",
            subs[0].chars().take(20).collect::<String>()
        );
    }

    #[test]
    fn delimiters_inside_backticks_do_not_split() {
        // 游标经过前一个反引号区间后，后面区间里的分隔符同样不切子句。
        assert_eq!(
            split("`x;y` 里 SM4 和 BCrypt 的实现，`p;q` 怎么配置").unwrap(),
            [
                "`p;q` 怎么配置",
                "`x;y` 里 SM4 的实现，`p;q` 怎么配置",
                "`x;y` 里 BCrypt 的实现，`p;q` 怎么配置",
            ]
        );
    }

    #[test]
    fn rust_and_cpp_qualified_names() {
        // 两个 `::` 限定名是两个目标。`Foo`、`bar` 这类短普通词不是代码线索（真实提取器返回空），
        // 这里用注入的线索验证拆分本身；下面再用真实提取器验证同样结构的问题。
        let terms = ["Foo", "bar", "Baz", "qux"].map(IdentTerm::strong);
        assert_eq!(
            split_target_queries_with("Foo::bar 和 Baz::qux 的区别", &terms).unwrap(),
            ["Foo::bar 的区别", "Baz::qux 的区别"]
        );
        assert_eq!(split("Foo::bar 和 Baz::qux 的区别"), None);
        assert_eq!(
            split("UserService::get_user_by_id 和 OrderService::get_order_by_id 的区别").unwrap(),
            [
                "UserService::get_user_by_id 的区别",
                "OrderService::get_order_by_id 的区别",
            ]
        );
        // `.` 与 `::` 混用的限定名同样是一个目标。
        assert_eq!(
            split("crate::auth::SM4Cipher.encrypt 和 BCrypt 的实现").unwrap(),
            ["crate::auth::SM4Cipher.encrypt 的实现", "BCrypt 的实现"]
        );
    }

    #[test]
    fn unsafe_joiners_and_flow_arrows_are_not_split() {
        // 没能并入限定名的 `::`、`#`：去掉目标会留下残缺写法。
        for q in [
            "::SM4Cipher 和 BCrypt 的实现",
            "SM4Cipher::<Key> 和 BCrypt 的实现",
            "SM4Cipher#encrypt 和 BCrypt 的实现",
        ] {
            assert_eq!(split(q), None, "{q}");
        }
        // 调用链箭头连着两个目标：问的是两者之间的关系，拆开就丢了这层意思。
        for q in [
            "SM4Cipher -> BCryptHasher 的调用链",
            "SM4Cipher→BCryptHasher 是怎么调用的",
            "从 SM4Cipher => BCryptHasher 经过哪些方法",
        ] {
            assert_eq!(split(q), None, "{q}");
        }
    }

    #[test]
    fn boundaries_are_checked_again_after_shell_extension() {
        for q in [
            // 外壳（反引号）外面紧挨着调用链箭头、残缺的 `::`。
            "`SM4Cipher` -> `BCryptHasher` 的调用链",
            "`SM4Cipher`::<Key> 和 BCrypt 的实现",
            // 参数表后面继续成员访问、下标：去掉目标会留下 `.isActive()`、`[0]`。
            "UserService.getUserById(id).isActive() 怎么实现",
            "UserService.getUserById(id).isActive() 和 BCrypt 怎么实现",
            "BCrypt 和 UserService.getUserById(id).isActive() 怎么实现",
            "SM4Key[0] 和 BCrypt 的实现",
            "getUser(id).SM4Cipher 和 BCrypt 的实现",
        ] {
            assert_eq!(split(q), None, "{q}");
        }
    }

    #[test]
    fn member_access_dots_are_not_clause_delimiters() {
        // 不含目标的调用表达式 `load(id).value` 不在 `.` 处切开。
        assert_eq!(
            split("load(id).value 为空时，SM4 和 BCrypt 怎么处理").unwrap(),
            [
                "load(id).value 为空时",
                "load(id).value 为空时，SM4 怎么处理",
                "load(id).value 为空时，BCrypt 怎么处理",
            ]
        );
    }

    #[test]
    fn parameter_lists_skip_strings_and_escapes() {
        assert_eq!(
            split("SM4Utils(\")\") 和 BCrypt 的实现在哪里").unwrap(),
            ["SM4Utils(\")\") 的实现在哪里", "BCrypt 的实现在哪里"]
        );
        assert_eq!(
            split("SM4Utils('\\'', x) 和 BCrypt 的实现在哪里").unwrap(),
            ["SM4Utils('\\'', x) 的实现在哪里", "BCrypt 的实现在哪里"]
        );
        // 认不出参数表（字符串或括号没闭合）：不拆分。
        assert_eq!(split("SM4Utils(\"x 和 BCrypt 的实现在哪里"), None);
        assert_eq!(split("SM4Utils(x 和 BCrypt 的实现在哪里"), None);
    }

    #[test]
    fn possibly_truncated_terms_are_not_split() {
        // 4 个双段限定名 + BCrypt 共 9 个线索，提取结果截断到 8 个（BCrypt 被截掉）：
        // 只看截断后的线索会以为只有 4 个目标，实际是 5 个。线索数达到上限即不拆分。
        let q = "UserService.getUserById、OrderService.getOrderById、RoleService.getRoleById、\
                 MenuService.getMenuById 和 BCrypt 的实现在哪里";
        assert_eq!(extract_ident_terms(q).len(), MAX_IDENT_TERMS);
        assert_eq!(split(q), None);
        // 未达上限时照常按合并后的目标数判断。
        assert!(
            split("UserService.getUserById、OrderService.getOrderById 和 BCrypt 的实现在哪里")
                .is_some()
        );
    }

    #[test]
    fn spaced_parameter_lists_and_generics() {
        for q in [
            // 名字与参数表之间有空白：参数表照样算外壳，包住了另一个目标 `user_id`。
            "SM4Utils (user_id) 和 BCrypt 的实现在哪里",
            // 泛型：目标挨着 `<` 或位于 `<…>` 里。
            "SM4Cipher<KeyType> 和 BCrypt 的实现在哪里",
            "SM4Cipher <KeyType> 和 BCrypt 的实现在哪里",
            "HashMap<UserId, UserData> 和 BCrypt 的实现在哪里",
            "Map<String, SM4Cipher> 和 BCrypt 的实现在哪里",
            "`SM4Cipher`<Key> 和 BCrypt 的实现在哪里",
        ] {
            assert_eq!(split(q), None, "{q}");
        }
        // 带空白或全角括号的说明照样随目标一起去掉，不留半截括号。
        assert_eq!(
            split("SM4 (国密) 和 BCrypt 的实现在哪里").unwrap(),
            ["SM4 (国密) 的实现在哪里", "BCrypt 的实现在哪里"]
        );
        assert_eq!(
            split("SM4（国密）和 BCrypt 的实现在哪里").unwrap(),
            ["SM4（国密）的实现在哪里", "BCrypt 的实现在哪里"]
        );
    }

    #[test]
    fn flask_benchmark_questions() {
        // 去掉全部目标后括号里什么都不剩（`轮换密钥（）…`、`测试客户端（）…`）：通用子问题残缺，整体不拆。
        assert_eq!(
            split("轮换密钥（SECRET_KEY / SECRET_KEY_FALLBACKS）在哪里读取并用于签名？"),
            None
        );
        assert_eq!(
            split("测试客户端（test_client / FlaskClient / session_transaction）的实现在哪里？"),
            None
        );
        // `A 到 B`、`A + B`：去掉一个目标会留下悬空的「到」「+」。
        assert_eq!(
            split("register_blueprint 到 blueprint.register 的注册链路是怎么走的？"),
            None
        );
        assert_eq!(
            split("用 ContextVar + LocalProxy 让全局对象在多线程/异步下隔离的机制在哪里？"),
            None
        );
        // 普通并列：照常拆分。
        assert_eq!(
            split("请求结束时 teardown_request 和 teardown_appcontext 的清理流程？").unwrap(),
            [
                "请求结束时的清理流程",
                "请求结束时 teardown_request 的清理流程",
                "请求结束时 teardown_appcontext 的清理流程",
            ]
        );
    }

    #[test]
    fn sub_queries_must_be_complete() {
        // 括号、引号配平（跳过字符串里的括号，撇号不算引号）。
        assert!(scan_brackets("SM4Utils(\")\") 的实现").balanced);
        assert_eq!(scan_brackets("SM4Utils(\")\")").pairs.len(), 2);
        assert!(scan_brackets("a（ / ）b <> `x`").balanced);
        assert!(scan_brackets("What's SM4").balanced);
        assert!(!scan_brackets("a（b").balanced);
        assert!(!scan_brackets("a(b]").balanced);
        assert!(!scan_brackets("`a").balanced);
        assert!(complete("getUser() 的返回值", "getUser() 和 SM4 的返回值"));
        assert!(!complete(
            "轮换密钥（在哪里",
            "轮换密钥（SM4 / BCrypt）在哪里"
        ));
        // 不以悬空的标点、右括号、运算符号或连接词开头；原问题本身这样开头的不算。
        assert!(!complete("到的注册链路", "A 到 B 的注册链路"));
        assert!(!complete("）的实现", "（A）的实现"));
        assert!(!complete("+ B 的实现", "A + B 的实现"));
        assert!(!complete("and BCrypt", "SM4 and BCrypt"));
        assert!(complete("android 的实现", "SM4 和 android 的实现"));
        assert!(complete("与 SM4 相关的配置", "与 SM4 和 BCrypt 相关的配置"));
        // 原问题含悬空关系符号时，带它的子问题在删除处被拒绝。
        assert_eq!(split("SM4 = BCrypt 吗"), None);
        assert_eq!(split("从 SM4Cipher 迁移到 BCryptHasher 要改哪些地方"), None);
    }

    #[test]
    fn new_empty_brackets_are_judged_by_position() {
        // 原文别处有 `getUser()` 也不能抵消删除目标后新产生的 `轮换密钥（）`。
        assert_eq!(
            split("轮换密钥（SECRET_KEY / SECRET_KEY_FALLBACKS），getUser() 怎么实现"),
            None
        );
        // 原文本来就空的括号原样保留时照常拆分：作为目标的一部分（`getUser()`），或在通用子句里（`load()`）。
        assert_eq!(
            split("getUser() 和 BCrypt 的实现").unwrap(),
            ["getUser() 的实现", "BCrypt 的实现"]
        );
        assert_eq!(
            split("load() 返回空时，SM4 和 BCrypt 怎么处理").unwrap(),
            [
                "load() 返回空时",
                "load() 返回空时，SM4 怎么处理",
                "load() 返回空时，BCrypt 怎么处理",
            ]
        );
        // 删除处落在引号里、删完只剩空白：同样拒绝。
        assert_eq!(split("\"SM4 和 BCrypt\" 的实现在哪里"), None);
    }
}
