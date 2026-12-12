//! 标识符出现位置召回的纯函数部分：trigram 签名、查询分组、正文打分与选择。
//!
//! 不碰数据库，便于单测。签名的作用是把「扫全部正文」降为「按位切片后只读查询词 trigram 对应的几列」：
//! 每个 chunk 一个 4096 位的位图，记录正文（ASCII 小写化后）出现过的所有不含空白的 3 字节窗口；
//! 查询词的 trigram 全部命中位图才可能是子串匹配（无漏判，只有少量误判，之后在正文上精确验证）。

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};

use oce_core::search::{IdentTerm, ReserveGroup, SearchHit};

pub(crate) const SIG_BYTES: usize = 512;
/// 签名位数 = 按位切片后的列数。
pub(crate) const SIG_BITS_N: usize = SIG_BYTES * 8;
const SIG_BITS: u32 = SIG_BITS_N as u32;
const SIG_WORDS: usize = SIG_BYTES / 8;
/// 单次查询最多参与匹配的标识符数（与查询提取上限一致，再兜一层）。
pub(crate) const MAX_NEEDLES: usize = 8;
/// 标识符（去掉 `@`）至少这么长才参与；更短的子串在代码里几乎处处命中。
const MIN_NEEDLE_LEN: usize = 3;

/// 每个 trigram 置两位（两个不同的乘法散列）：同样的位数下，查询词的 trigram 要求的位更多，
/// 误判率比单散列低一个数量级以上（openidea：`AppState` 候选 221 -> 约 140，真命中 135）。
fn trigram_bits(a: u8, b: u8, c: u8) -> [u32; 2] {
    let x = (u32::from(a) << 16) | (u32::from(b) << 8) | u32::from(c);
    let shift = 32 - SIG_BITS.trailing_zeros();
    // Knuth 乘法散列取高位；第二个散列换乘数并先做一次异或移位，避免与第一个相关。
    [
        x.wrapping_mul(2_654_435_761) >> shift,
        (x ^ (x >> 7)).wrapping_mul(0x85EB_CA6B) >> shift,
    ]
}

fn is_blank(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c)
}

/// 遍历文本里每个不含空白的 3 字节窗口（ASCII 小写化）。查询侧与索引侧共用，保证一致。
fn for_each_trigram(text: &str, mut f: impl FnMut(u32)) {
    let bytes = text.as_bytes();
    if bytes.len() < 3 {
        return;
    }
    // 滑动窗口里空白字节的个数为 0 才产出。
    let lower = |b: u8| b.to_ascii_lowercase();
    for w in bytes.windows(3) {
        if is_blank(w[0]) || is_blank(w[1]) || is_blank(w[2]) {
            continue;
        }
        for bit in trigram_bits(lower(w[0]), lower(w[1]), lower(w[2])) {
            f(bit);
        }
    }
}

/// chunk 正文的签名。
pub(crate) fn signature(text: &str) -> [u8; SIG_BYTES] {
    let mut sig = [0u8; SIG_BYTES];
    for_each_trigram(text, |bit| {
        sig[(bit / 8) as usize] |= 1 << (bit % 8);
    });
    sig
}

/// 查询侧掩码：非零的 (u64 字下标, 位掩码) 列表。没有任何可用 trigram 时返回 `None`（无法预过滤）。
pub(crate) type Mask = Vec<(usize, u64)>;

pub(crate) fn mask_of(texts: &[&str]) -> Option<Mask> {
    let mut words = [0u64; SIG_WORDS];
    for text in texts {
        for_each_trigram(text, |bit| {
            words[(bit / 64) as usize] |= 1u64 << (bit % 64);
        });
    }
    let mask: Mask = words
        .iter()
        .enumerate()
        .filter(|(_, w)| **w != 0)
        .map(|(i, w)| (i, *w))
        .collect();
    (!mask.is_empty()).then_some(mask)
}

/// 掩码里置位的列号（0..SIG_BITS）：按位切片（bit-sliced）签名只需要读这些列。
pub(crate) fn mask_bits(mask: &Mask) -> Vec<usize> {
    let mut bits = Vec::new();
    for &(word, m) in mask {
        for k in 0..64 {
            if m & (1u64 << k) != 0 {
                bits.push(word * 64 + k);
            }
        }
    }
    bits
}

#[cfg(test)]
pub(crate) fn sig_matches(sig: &[u8], mask: &Mask) -> bool {
    mask.iter().all(|&(i, m)| {
        let o = i * 8;
        let word = u64::from_le_bytes([
            sig[o],
            sig[o + 1],
            sig[o + 2],
            sig[o + 3],
            sig[o + 4],
            sig[o + 5],
            sig[o + 6],
            sig[o + 7],
        ]);
        word & m == m
    })
}

#[derive(Debug, Clone)]
pub(crate) struct Needle {
    /// 小写、去掉 `@` 的标识符。
    pub bare: String,
    pub annotation: bool,
    /// 原写法首字母大写（类型/注解风格），才值得查 `X.class` / `instanceof X`。
    pub type_like: bool,
    /// 低置信线索（中文问句里的单个库名）：降权、不查处理用法、不保底。
    pub weak: bool,
    /// scope 里有它的 C# 特性类定义（只有这时才按 C# 规则认处理用法，免得 Java 的 `import …RequestAttribute;` 被当成处理方）。
    pub csharp: bool,
    /// 该特性类不带 `Attribute` 后缀（`class X : Attribute`）：不带后缀的类型引用也算处理用法。
    pub csharp_bare: bool,
    /// scope 里有它的 TS/JS 装饰器工厂定义（只有这时才认 `Reflector`/`Reflect` 元数据 API 的处理用法）。
    pub decorator: bool,
}

/// 清洗查询标识符：去重（大小写不敏感）、过短/非 ASCII 的丢弃、至多 [`MAX_NEEDLES`] 个。
pub(crate) fn parse_needles(terms: &[IdentTerm]) -> Vec<Needle> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for term in terms {
        let annotation = term.text.starts_with('@');
        let bare = term.text.trim_start_matches('@').trim();
        if bare.len() < MIN_NEEDLE_LEN || !bare.is_ascii() || bare.chars().any(char::is_whitespace)
        {
            continue;
        }
        let lower = bare.to_ascii_lowercase();
        if !seen.insert(lower.clone()) {
            continue;
        }
        out.push(Needle {
            bare: lower,
            annotation,
            type_like: !term.weak && bare.chars().next().is_some_and(|c| c.is_ascii_uppercase()),
            weak: term.weak,
            csharp: false,
            csharp_bare: false,
            decorator: false,
        });
        if out.len() >= MAX_NEEDLES {
            break;
        }
    }
    out
}

/// Java/Kotlin 注解处理侧常见的反射/查询 API（小写）。
const ANNOTATION_APIS: [&str; 6] = [
    "getannotation",
    "isannotationpresent",
    "hasmethodannotation",
    "hasannotation",
    "findannotation",
    "annotatedwith",
];
/// C# 特性反射 API（`GetCustomAttribute(s)`、ASP.NET Core 终结点的 `GetMetadata<T>`），只对 scope 里有 C# 特性类定义的标识符生效。
const CSHARP_APIS: [&str; 2] = ["getcustomattribute", "getmetadata"];
/// TS 装饰器元数据 API（reflect-metadata 与 NestJS `Reflector`），只对 scope 里有装饰器工厂定义的标识符生效。
const DECORATOR_APIS: [&str; 7] = [
    "getmetadata",
    "getownmetadata",
    "hasmetadata",
    "hasownmetadata",
    "reflector.get",
    "getallandoverride",
    "getallandmerge",
];

/// C# 特性类名的约定后缀（小写）。
const ATTRIBUTE_SUFFIX: &str = "attribute";

/// 已带 `Attribute` 后缀的名字（`CestcIgnoreAttribute`）；单独的 `Attribute` 不算。
fn has_attribute_suffix(name: &str) -> bool {
    name.len() > ATTRIBUTE_SUFFIX.len() && name.ends_with(ATTRIBUTE_SUFFIX)
}

/// 注解/特性/装饰器在其它语言里的定义与处理用法预过滤：C# 的定义、`typeof(XAttribute)`、
/// `GetCustomAttribute<XAttribute>()` 都写类全名，一组 `xattribute` 就能精确覆盖；TS 装饰器的定义
/// 带 `SetMetadata`/`createParamDecorator`/`MethodDecorator`/`PropertyDescriptor` 等特征词，NestJS 的处理方用 `Reflector`。
fn cross_language_groups(b: &str) -> Vec<Vec<String>> {
    let mut out = Vec::new();
    if !has_attribute_suffix(b) {
        out.push(vec![format!("{b}{ATTRIBUTE_SUFFIX}")]);
    }
    for word in ["decorator", "metadata", "descriptor", "reflector"] {
        out.push(vec![b.to_owned(), word.to_owned()]);
    }
    out
}

/// 预过滤分组：同一组内的 trigram 必须同时命中。
pub(crate) struct Group {
    pub ident: usize,
    /// 只有一个 trigram 的短标识符（`SM4`）：签名误判率高，需要验证更多候选才不漏真命中。
    pub short: bool,
    /// 「处理/定义」类分组（候选少而精），优先收集。
    pub handler: bool,
    /// 其它语言（C#/TS）的定义/处理用法分组：排在所有标识符的 Java/Kotlin 分组之后、候选上限更小，
    /// 免得在不用这些语言的仓库里占掉原有分组的验证名额。
    pub aux: bool,
    /// 掩码的置位列号：按位切片签名里这一组必须同时为 1 的列。
    pub bits: Vec<usize>,
}

fn push_handler_groups(groups: &mut Vec<Group>, ident: usize, aux: bool, texts: &[Vec<String>]) {
    for group in texts {
        let refs: Vec<&str> = group.iter().map(String::as_str).collect();
        if let Some(mask) = mask_of(&refs) {
            groups.push(Group {
                ident,
                handler: true,
                aux,
                short: false,
                bits: mask_bits(&mask),
            });
        }
    }
}

pub(crate) fn build_groups(needles: &[Needle]) -> Vec<Group> {
    let mut groups = Vec::new();
    let mut aux = Vec::new();
    for (i, n) in needles.iter().enumerate() {
        let b = n.bare.as_str();
        if n.annotation {
            let texts = [
                vec![format!("@interface {b}")],
                vec![format!("{b}.class")],
                vec![format!("instanceof {b}")],
                vec![b.to_owned(), "annotation".to_owned()],
            ];
            push_handler_groups(&mut groups, i, false, &texts);
        } else if n.type_like {
            // 问句没写 `@` 时也要能找到注解定义（数据驱动判定要靠它）。
            let texts = [
                vec![format!("{b}.class")],
                vec![format!("instanceof {b}")],
                vec![format!("@interface {b}")],
                vec![format!("annotation class {b}")],
            ];
            push_handler_groups(&mut groups, i, false, &texts);
        }
        if n.annotation || n.type_like {
            push_handler_groups(&mut aux, i, true, &cross_language_groups(b));
        }
        if let Some(mask) = mask_of(&[b]) {
            groups.push(Group {
                ident: i,
                handler: false,
                aux: false,
                short: b.len() <= 3,
                bits: mask_bits(&mask),
            });
        }
    }
    groups.extend(aux);
    groups
}

fn count_occurrences(haystack: &str, needle: &str) -> usize {
    haystack.matches(needle).count()
}

const DECLARATION_WORDS: [&str; 10] = [
    "class ",
    "interface ",
    "enum ",
    "record ",
    "struct ",
    "trait ",
    "fn ",
    "def ",
    "func ",
    "function ",
];

fn is_ident_byte(c: u8) -> bool {
    // 非 ASCII 字节按标识符字符算（Java/C# 允许 Unicode 标识符），宁可少判定义也不误判。
    c.is_ascii_alphanumeric() || c == b'_' || c == b'$' || c >= 0x80
}

/// `at` 处的词前面是标识符边界。
fn starts_word(b: &[u8], at: usize) -> bool {
    at == 0 || !is_ident_byte(b[at - 1])
}

/// `end` 处是标识符边界（名称到此结束）。
fn ends_word(b: &[u8], end: usize) -> bool {
    b.get(end).is_none_or(|c| !is_ident_byte(*c))
}

fn skip_ws(b: &[u8], mut i: usize) -> usize {
    while b.get(i).is_some_and(u8::is_ascii_whitespace) {
        i += 1;
    }
    i
}

/// 从 `i`（指向 `open`）跳过一对配平的括号，返回右括号之后的位置；`max` 字节内不配平返回 `None`。
fn skip_balanced(b: &[u8], i: usize, open: u8, close: u8, max: usize) -> Option<usize> {
    let mut depth = 0usize;
    for (k, &c) in b.iter().enumerate().skip(i).take(max) {
        if c == open {
            depth += 1;
        } else if c == close {
            depth = depth.saturating_sub(1);
            if depth == 0 {
                return Some(k + 1);
            }
        }
    }
    None
}

/// 一个 chunk 里关于「某标识符是不是注解」的证据，跨 chunk 用 [`AnnotationEvidence::merge`] 汇总。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct AnnotationEvidence {
    /// Java `@interface X`、Kotlin `annotation class X`：语法上就是注解。
    pub jvm: bool,
    /// C# 特性类，类名带约定后缀：`class XAttribute : Attribute`。
    pub csharp: bool,
    /// C# 不带后缀的特性类 `class X : Attribute`：别处的 `X` 引用分不清是不是在处理特性，只在问句显式写了 `@X`/`[X]` 时用。
    pub csharp_bare: bool,
    /// TS/JS 装饰器工厂：`function X` / `const X` 的声明里有装饰器特征。
    pub decorator: bool,
    /// 有 `@X` 贴用（TS 装饰器、Java/Kotlin 注解）。
    pub at_applied: bool,
    /// 有 C# 贴特性写法 `[X]`、`[X(...)]`、`[A, X]`、`[method: X]`。
    pub bracket_applied: bool,
}

impl AnnotationEvidence {
    pub fn merge(&mut self, other: Self) {
        self.jvm |= other.jvm;
        self.csharp |= other.csharp;
        self.csharp_bare |= other.csharp_bare;
        self.decorator |= other.decorator;
        self.at_applied |= other.at_applied;
        self.bracket_applied |= other.bracket_applied;
    }

    /// 有任何一种定义（问句显式写了 `@X` 时，定义 chunk 按处理用法加分）。
    pub fn defines(&self) -> bool {
        self.jvm || self.csharp || self.csharp_bare || self.decorator
    }

    /// 数据驱动判定（问句没写 `@`）：Java/Kotlin 定义本身就够；C# 特性类与 TS 装饰器工厂还要在 scope 里真的被贴用过
    /// （`[X]` / `@X`）——装饰器工厂本质是普通函数，词法上的误判（字符串、正则、无分号语句边界等）由「没人贴用」兜住，
    /// 不会把普通常量升级为注解、进而把它的正常引用当噪声过滤。
    pub fn data_driven(&self) -> bool {
        self.jvm || (self.csharp && self.bracket_applied) || (self.decorator && self.at_applied)
    }
}

/// 正文里是否含该标识符的注解（或其它语言里的同类物）定义，见 [`annotation_evidence`]。
#[cfg(test)]
pub(crate) fn defines_annotation(orig: &str, lc: &str, bare: &str) -> bool {
    annotation_evidence(orig, lc, bare).defines()
}

/// 收集正文里该标识符的注解证据。`lc` 是 `orig` 的 ASCII 小写化（字节偏移一致），`bare` 为小写标识符：
/// - 定义：Java `@interface X`、Kotlin `annotation class X`；C# 特性类 `class XAttribute : Attribute`（见 [`csharp_attribute_base`]）；
///   TS/JS 装饰器 `function X(…)` / `const X = …` 的声明体里有装饰器特征（见 [`decorator_body`]）。
///   名称末尾都必须是标识符边界：`@interface TaskLockGuard` 不是 `TaskLock` 的定义。
/// - 贴用：`@X`；C# `[X]`、`[X(...)]`、`[A, X]`、`[method: X]`（`cache[X]` 这类下标不算）。
pub(crate) fn annotation_evidence(orig: &str, lc: &str, bare: &str) -> AnnotationEvidence {
    let b = lc.as_bytes();
    let ob = orig.as_bytes();
    // 整个 chunk 的「是不是代码」标记：只在名字紧跟声明关键字时才需要，按需算一次。
    let code = std::cell::OnceCell::new();
    let is_code = |pos: usize| code.get_or_init(|| code_mask(b))[pos];
    let mut ev = AnnotationEvidence::default();
    for (at, _) in lc.match_indices(bare) {
        let end = at + bare.len();
        let before = &lc[..at];
        // Java / Kotlin：沿用原判定（名称后的 Unicode 字母数字也算名称的一部分）。
        if (before.ends_with("@interface ") || before.ends_with("annotation class "))
            && lc[end..]
                .chars()
                .next()
                .is_none_or(|c| !(c.is_alphanumeric() || c == '_' || c == '$'))
        {
            ev.jvm = true;
            continue;
        }
        if !starts_word(b, at) {
            continue;
        }
        // 名字是 `X` 本身或 `XAttribute`。
        let suffixed_here = !has_attribute_suffix(bare)
            && lc[end..].starts_with(ATTRIBUTE_SUFFIX)
            && ends_word(b, end + ATTRIBUTE_SUFFIX.len());
        let name_end = if suffixed_here {
            end + ATTRIBUTE_SUFFIX.len()
        } else {
            end
        };
        if !ends_word(b, name_end) {
            continue;
        }
        // 贴用（必须是代码：字符串、注释里的 `@X`、`[X]` 示例不算）。
        if let Some(sign) = at_sign(b, at) {
            ev.at_applied |= is_code(sign);
            continue;
        }
        if bracket_applied(b, at, name_end) {
            ev.bracket_applied |= is_code(at);
            continue;
        }
        // C#/TS 的声明关键字必须是代码（不在注释、字符串里的示例文本中）；先比关键字，命中了才看词法标记。
        let keyword = |kw: &str| {
            before.ends_with(kw) && starts_word(b, at - kw.len()) && is_code(at - kw.len())
        };
        if keyword("class ") {
            if csharp_attribute_base(ob, b, name_end) {
                if suffixed_here || has_attribute_suffix(bare) {
                    ev.csharp = true;
                } else {
                    ev.csharp_bare = true;
                }
            }
            continue;
        }
        if name_end != end {
            continue;
        }
        let next = b.get(skip_ws(b, end)).copied();
        let declared = (keyword("function ") && matches!(next, Some(b'(' | b'<')))
            || ((keyword("const ") || keyword("let ") || keyword("var "))
                && matches!(next, Some(b'=' | b':')));
        if declared && decorator_body(b, end) {
            ev.decorator = true;
        }
    }
    ev
}

/// C# 贴特性：名字（`b[at..end]`，可带限定名）前是 `[`（`[` 前不能紧跟接收者，`cache[X]` 是下标），
/// 或是 `,` / `:` 且本行以 `[` 开头（`[HttpGet, X]`、`[method: X]`）；名字后是 `]`、`(` 或 `,`。
fn bracket_applied(b: &[u8], at: usize, end: usize) -> bool {
    // C# 11 泛型特性 `[X<int>]`：先跳过配平的泛型实参。名字前后可以有注释。
    let mut after = skip_ws_comments(b, end);
    if b.get(after) == Some(&b'<') {
        match skip_balanced(b, after, b'<', b'>', 200) {
            Some(next) => after = skip_ws_comments(b, next),
            None => return false,
        }
    }
    if !matches!(b.get(after), Some(b']' | b'(' | b',')) {
        return false;
    }
    let p = skip_ws_comments_back(b, before_qualified(b, at));
    if p == 0 {
        return false;
    }
    match b[p - 1] {
        b'[' => attribute_section_open(b, p - 1),
        // `[HttpGet, X]`、`[method: X]`，特性列表可以跨行：往回找到未配对的 `[`（中途遇到未配对的 `(` 是在参数里）。
        b',' | b':' => {
            let mut depth = 0usize;
            let mut k = p - 1;
            let floor = k.saturating_sub(400);
            while k > floor {
                k -= 1;
                match b[k] {
                    // 往回跳过同一行里的字符串（`[HttpGet("{id}"), X]` 里的花括号不算）。
                    q @ (b'"' | b'\'') => {
                        while k > floor && b[k - 1] != b'\n' {
                            k -= 1;
                            if b[k] == q && (k == 0 || b[k - 1] != b'\\') {
                                break;
                            }
                        }
                    }
                    b']' | b')' => depth += 1,
                    b'(' => {
                        if depth == 0 {
                            return false;
                        }
                        depth -= 1;
                    }
                    b'[' => {
                        if depth == 0 {
                            return attribute_section_open(b, k);
                        }
                        depth -= 1;
                    }
                    b';' | b'{' | b'}' => return false,
                    _ => {}
                }
            }
            false
        }
        _ => false,
    }
}

/// 从 `i` 往后跳过空白与注释（`/* … */`、`// …`）。
fn skip_ws_comments(b: &[u8], mut i: usize) -> usize {
    loop {
        i = skip_ws(b, i);
        if i >= b.len() {
            return i;
        }
        match skip_comment(b, i, b.len()) {
            Some(next) => i = next,
            None => return i,
        }
    }
}

/// 从 `k` 往前跳过空白与块注释（`/* … */`）。
fn skip_ws_comments_back(b: &[u8], mut k: usize) -> usize {
    loop {
        while k > 0 && b[k - 1].is_ascii_whitespace() {
            k -= 1;
        }
        if k >= 2 && &b[k - 2..k] == b"*/" {
            if let Some(start) = b[..k - 2].windows(2).rposition(|w| w == b"/*") {
                k = start;
                continue;
            }
        }
        return k;
    }
}

/// `b[k] == '['` 是特性节的开头，而不是下标：前面不能紧跟接收者（标识符、`)`）。
/// 前面是 `]` 时按连续的特性节处理（`[HttpGet][X]`）。
fn attribute_section_open(b: &[u8], k: usize) -> bool {
    let mut m = k;
    while m > 0 && matches!(b[m - 1], b' ' | b'\t') {
        m -= 1;
    }
    !(m > 0 && (is_ident_byte(b[m - 1]) || b[m - 1] == b')'))
}

/// 标记从 `i`（反引号）开始的模板字符串：字面部分不是代码，`${…}` 插值里是代码（其中的字符串、嵌套模板照样处理）。
/// 返回模板结束之后的位置。
fn mask_template(b: &[u8], mask: &mut [bool], i: usize) -> usize {
    let len = b.len();
    mask[i] = false;
    let mut k = i + 1;
    while k < len {
        match b[k] {
            b'\\' => {
                let e = (k + 2).min(len);
                mask[k..e].fill(false);
                k = e;
            }
            b'`' => {
                mask[k] = false;
                return k + 1;
            }
            b'$' if b.get(k + 1) == Some(&b'{') => {
                mask[k..k + 2].fill(false);
                k += 2;
                let mut depth = 1usize;
                while k < len {
                    // 插值里的注释（其中的花括号不算配平）。
                    if let Some(e) = skip_comment(b, k, len) {
                        mask[k..e].fill(false);
                        k = e;
                        continue;
                    }
                    match b[k] {
                        b'{' => depth += 1,
                        b'}' => {
                            depth -= 1;
                            if depth == 0 {
                                mask[k] = false;
                                k += 1;
                                break;
                            }
                        }
                        b'`' => {
                            k = mask_template(b, mask, k);
                            continue;
                        }
                        b'\'' | b'"' => {
                            let e = skip_string(b, k, len);
                            mask[k..e].fill(false);
                            k = e;
                            continue;
                        }
                        _ => {}
                    }
                    k += 1;
                }
            }
            _ => {
                mask[k] = false;
                k += 1;
            }
        }
    }
    len
}

/// 逐字节标记是不是代码（不在字符串、注释里）：C 系语法（Java/Kotlin/C#/TS/JS）的近似词法。
/// 块注释与模板字符串可以跨行（模板的 `${…}` 插值仍是代码）；单/双引号字符串遇换行即止；行首（缩进后）是 `* ` 的行按文档注释处理
/// （chunk 可能从块注释中间切开）。
fn code_mask(b: &[u8]) -> Vec<bool> {
    let mut mask = vec![true; b.len()];
    let mut i = 0;
    let mut line_start = true;
    while i < b.len() {
        let c = b[i];
        if line_start && !c.is_ascii_whitespace() {
            line_start = false;
            if c == b'*'
                && matches!(
                    b.get(i + 1),
                    None | Some(b' ' | b'\t' | b'\n' | b'\r' | b'*')
                )
            {
                let end = b[i..]
                    .iter()
                    .position(|x| *x == b'\n')
                    .map_or(b.len(), |p| i + p);
                mask[i..end].fill(false);
                i = end;
                continue;
            }
        }
        if c == b'`' {
            i = mask_template(b, &mut mask, i);
            continue;
        }
        let end = if matches!(c, b'\'' | b'"') {
            skip_string(b, i, b.len())
        } else if let Some(e) = skip_comment(b, i, b.len()) {
            e
        } else {
            if c == b'\n' {
                line_start = true;
            }
            i += 1;
            continue;
        };
        mask[i..end].fill(false);
        i = end;
    }
    mask
}

/// C# 特性类的基类判定：类名之后（可有泛型参数 `<T>`、主构造函数 `(…)`）同一行的 `:` 后面，**第一个**类型
/// （C# 规定基类写在最前）的末段以 `Attribute` 结尾、不是接口（原文 `I` + 大写字母开头），且其后只能是
/// `,`、`{`、`;`、`<`、`where` 或行尾。由此排除：
/// - `class ProductAttribute : BaseEntity<ProductAttribute>`（实体类，泛型实参不算）、`class SkuAttribute : IAttribute`；
/// - Kotlin `class XAttribute : Attribute()`（基类后紧跟构造调用）；
/// - Python `class XAttribute(Base):`（冒号后换行是类体）。
fn csharp_attribute_base(orig: &[u8], b: &[u8], name_end: usize) -> bool {
    let mut i = skip_ws(b, name_end);
    for (open, close) in [(b'<', b'>'), (b'(', b')')] {
        if b.get(i) == Some(&open) {
            let Some(next) = skip_balanced(b, i, open, close, 400) else {
                return false;
            };
            i = skip_ws(b, next);
        }
    }
    if b.get(i) != Some(&b':') || b.get(i + 1) == Some(&b':') {
        return false;
    }
    let mut j = i + 1;
    while matches!(b.get(j), Some(b' ' | b'\t')) {
        j += 1;
    }
    let start = j;
    while b
        .get(j)
        .is_some_and(|c| is_ident_byte(*c) || matches!(c, b'.' | b':'))
    {
        j += 1;
    }
    let last_start = b[start..j]
        .iter()
        .rposition(|c| matches!(c, b'.' | b':'))
        .map_or(start, |p| start + p + 1);
    let last = &b[last_start..j];
    if !last.ends_with(ATTRIBUTE_SUFFIX.as_bytes()) {
        return false;
    }
    let interface = last.len() > 1
        && orig.get(last_start) == Some(&b'I')
        && orig.get(last_start + 1).is_some_and(u8::is_ascii_uppercase);
    if interface {
        return false;
    }
    let k = skip_ws(b, j);
    match b.get(k) {
        None | Some(b',' | b'{' | b';' | b'<') => true,
        Some(_) => b[k..].starts_with(b"where") && ends_word(b, k + 5),
    }
}

/// TS/JS 装饰器声明体最多看这么多字节（再截到当前声明符结束，见 [`decorator_body`]）。
const DECORATOR_BODY_MAX: usize = 800;
/// 行首（缩进后）是这些词时，上一行深度为 0 的换行就是上一条声明的结束（不写分号的代码风格）。
const STATEMENT_STARTS: [&str; 12] = [
    "export ",
    "import ",
    "function ",
    "async ",
    "const ",
    "let ",
    "var ",
    "class ",
    "interface ",
    "type ",
    "module.exports",
    "@",
];

/// 跳过从 `i`（引号处）开始的字符串字面量，返回结束引号之后的位置；单/双引号字符串遇到换行即止，
/// 模板字符串、C# 原始字符串与逐字字符串可以跨行。
fn skip_string(b: &[u8], i: usize, limit: usize) -> usize {
    let quote = b[i];
    if quote == b'"' {
        // C# 原始字符串 `"""…"""`（引号数 ≥ 3，以同样多的引号结束，可跨行；Python 三引号同理）。
        let n = b[i..limit].iter().take_while(|c| **c == b'"').count();
        if n >= 3 {
            return b[i + n..limit]
                .windows(n)
                .position(|w| w.iter().all(|c| *c == b'"'))
                .map_or(limit, |p| i + n + p + n);
        }
        // C# 逐字字符串 `@"…"` / `$@"…"`：可跨行，`""` 表示一个引号，反斜杠不转义。
        let verbatim =
            i > 0 && (b[i - 1] == b'@' || (b[i - 1] == b'$' && i > 1 && b[i - 2] == b'@'));
        if verbatim {
            let mut k = i + 1;
            while k < limit {
                if b[k] == b'"' {
                    if b.get(k + 1) == Some(&b'"') {
                        k += 2;
                        continue;
                    }
                    return k + 1;
                }
                k += 1;
            }
            return limit;
        }
    }
    let mut k = i + 1;
    while k < limit {
        match b[k] {
            b'\\' => k += 2,
            c if c == quote => return k + 1,
            b'\n' if quote != b'`' => return k,
            _ => k += 1,
        }
    }
    limit
}

/// `i` 处是注释开头（`//`、`/*`，两个字符都在 `limit` 之内）时返回注释结束之后的位置。
fn skip_comment(b: &[u8], i: usize, limit: usize) -> Option<usize> {
    if b[i] != b'/' || i + 1 >= limit {
        return None;
    }
    match b[i + 1] {
        b'/' => Some(
            b[i..limit]
                .iter()
                .position(|c| *c == b'\n')
                .map_or(limit, |p| i + p),
        ),
        b'*' => Some(
            b[i + 2..limit]
                .windows(2)
                .position(|w| w == b"*/")
                .map_or(limit, |p| i + 2 + p + 2),
        ),
        _ => None,
    }
}

/// 装饰器工厂常调用的 API（小写，后面紧跟 `(` 或泛型 `<`，且不是别的对象的成员）：NestJS 的 `SetMetadata`、
/// `createParamDecorator`、`applyDecorators`，Angular 的 `make*Decorator`。
const DECORATOR_CALLS: [&str; 6] = [
    "setmetadata",
    "createparamdecorator",
    "applydecorators",
    "makedecorator",
    "makeparamdecorator",
    "makepropdecorator",
];
/// 必须带限定对象的装饰器 API：NestJS `Reflector.createDecorator`、reflect-metadata `Reflect.defineMetadata`。
const QUALIFIED_DECORATOR_CALLS: [(&str, &str); 2] = [
    ("reflector", "createdecorator"),
    ("reflect", "definemetadata"),
];
/// 装饰器的类型名后缀（小写）：`MethodDecorator`、`ClassDecorator`、NestJS `CustomDecorator`、TS 5 的 `…DecoratorContext`。
const DECORATOR_TYPES: [&str; 6] = [
    "methoddecorator",
    "classdecorator",
    "propertydecorator",
    "parameterdecorator",
    "customdecorator",
    "decoratorcontext",
];

/// 代码里的一个词 `b[s..e]` 是不是装饰器特征。
fn decorator_token(b: &[u8], s: usize, e: usize) -> bool {
    let tok = &b[s..e];
    let call_follows = || matches!(b.get(skip_ws(b, e)), Some(b'(' | b'<'));
    let qualifier = (s > 0 && b[s - 1] == b'.').then(|| {
        let mut k = s - 1;
        while k > 0 && is_ident_byte(b[k - 1]) {
            k -= 1;
        }
        &b[k..s - 1]
    });
    match qualifier {
        None if DECORATOR_CALLS.iter().any(|c| tok == c.as_bytes()) && call_follows() => {
            return true;
        }
        Some(q)
            if QUALIFIED_DECORATOR_CALLS
                .iter()
                .any(|(o, m)| q == o.as_bytes() && tok == m.as_bytes())
                && call_follows() =>
        {
            return true;
        }
        _ => {}
    }
    if DECORATOR_TYPES.iter().any(|t| tok.ends_with(t.as_bytes())) {
        return true;
    }
    // `descriptor: PropertyDescriptor` 这种类型标注；`Object.getOwnPropertyDescriptor(...)` 不算。
    if tok == b"propertydescriptor" || tok == b"typedpropertydescriptor" {
        let mut k = s;
        while k > 0 && b[k - 1].is_ascii_whitespace() {
            k -= 1;
        }
        return k > 0 && b[k - 1] == b':';
    }
    false
}

/// `b[i] == '<'` 是不是泛型参数/实参的开头（而不是小于号）：后面紧跟类型名（字母、`_`、`$`、`{`、`[`），
/// 且前面紧挨着标识符（`Foo<T>`、`fn<T>(`），或前一个非空白字符是 `=`、`(`、`,`、`:`、`|`、`&`、`<`（`= <T, U>(x) =>`）。
/// `1 < 2`、`a < b` 这类比较不算。
fn generic_open(b: &[u8], i: usize) -> bool {
    let type_follows = b
        .get(i + 1)
        .is_some_and(|c| c.is_ascii_alphabetic() || matches!(c, b'_' | b'$' | b'{' | b'['));
    if !type_follows {
        return false;
    }
    if i > 0 && is_ident_byte(b[i - 1]) {
        return true;
    }
    let mut k = i;
    while k > 0 && b[k - 1].is_ascii_whitespace() {
        k -= 1;
    }
    k > 0 && matches!(b[k - 1], b'=' | b'(' | b',' | b':' | b'|' | b'&' | b'<')
}

/// 名称之后（`start`）的 TS/JS 声明里有没有装饰器特征（[`decorator_token`]），最多看 [`DECORATOR_BODY_MAX`] 字节。
/// 按词法扫描：字符串与注释里的内容不算；只看**当前声明符**——到深度 0 的 `;` 或 `,`（下一个声明符）、
/// 深度 0 下闭合了一对 `{}`（函数体/对象字面量结束）、多出来的右括号（外层块结束）、
/// 或深度 0 的换行且下一行以声明关键字开头为止。同一行、同一条声明或缩进块里的下一个声明因此不会被算进来。
fn decorator_body(b: &[u8], start: usize) -> bool {
    let limit = (start + DECORATOR_BODY_MAX).min(b.len());
    let mut depth = 0i32;
    // 泛型参数/实参 `<T, U>` 里的逗号不是声明符分隔（`=>` 的 `>` 不算闭合）。
    let mut angle = 0i32;
    let mut i = start;
    while i < limit {
        let c = b[i];
        if matches!(c, b'\'' | b'"' | b'`') {
            i = skip_string(b, i, limit);
            continue;
        }
        if let Some(next) = skip_comment(b, i, limit) {
            i = next;
            continue;
        }
        if is_ident_byte(c) {
            let tok_start = i;
            while i < limit && is_ident_byte(b[i]) {
                i += 1;
            }
            if decorator_token(b, tok_start, i) {
                return true;
            }
            continue;
        }
        match c {
            b'(' | b'[' | b'{' => depth += 1,
            b')' | b']' => {
                depth -= 1;
                if depth < 0 {
                    return false;
                }
            }
            b'}' => {
                depth -= 1;
                // 闭合了函数体/对象字面量；泛型约束里的 `{}`（`<T extends {}>`）不算。
                if depth < 0 || (depth == 0 && angle == 0) {
                    return false;
                }
            }
            b'<' if generic_open(b, i) => angle += 1,
            b'>' if angle > 0 && b[i - 1] != b'=' => angle -= 1,
            b';' if depth == 0 => return false,
            b',' if depth == 0 && angle == 0 => return false,
            b'\n' if depth == 0 => {
                let next = &b[skip_ws(b, i + 1).min(b.len())..];
                if STATEMENT_STARTS
                    .iter()
                    .any(|w| next.starts_with(w.as_bytes()))
                {
                    return false;
                }
            }
            _ => {}
        }
        i += 1;
    }
    false
}

/// 向前跳过限定名前缀（`Auth.`、`global::System.`）与空白，返回类型引用上下文的结束位置。
fn before_qualified(b: &[u8], at: usize) -> usize {
    let ws_back = |mut k: usize| {
        while k > 0 && b[k - 1].is_ascii_whitespace() {
            k -= 1;
        }
        k
    };
    let mut q = at;
    loop {
        let k = ws_back(q);
        let sep = if k >= 2 && &b[k - 2..k] == b"::" {
            2
        } else if k >= 1 && b[k - 1] == b'.' {
            1
        } else {
            break;
        };
        let id_end = ws_back(k - sep);
        let mut m = id_end;
        while m > 0 && is_ident_byte(b[m - 1]) {
            m -= 1;
        }
        if m == id_end {
            break;
        }
        q = m;
    }
    ws_back(q)
}

/// C# 特性的处理用法：类型引用次数与有没有类型判断。
/// - 类型引用：`typeof(X)`、泛型实参（`GetCustomAttribute<X>()`、`OfType<X>()`、`List<X>`），类名带不带
///   `Attribute` 后缀都认；带后缀的类全名在贴特性之外的任何位置（变量类型、强制转换、`new`、文档引用）也算——
///   C# 只有贴特性时 `[X]` 才能省略后缀，写全名的地方都是在处理特性。
/// - 类型判断：`is X`、`is not X`、`as X`。
///
/// 特性类本身不带后缀（`bare_class`）时，不带后缀的类型引用同样算。
/// 允许限定名（`typeof(Auth.XAttribute)`）与空白。只贴特性的 `[X]`、`[A, X(...)]`、`[method: X]` 与 `@X` 不算。
/// 宁可多认：处理用法只用来决定保留与优先，认漏了才会把处理方当噪声过滤掉。
fn csharp_attribute_usage(lc: &str, bare: &str, bare_class: bool) -> (usize, bool) {
    let b = lc.as_bytes();
    let mut refs = 0;
    let mut type_check = false;
    for (at, _) in lc.match_indices(bare) {
        if !starts_word(b, at) {
            continue;
        }
        let mut end = at + bare.len();
        let mut suffixed = has_attribute_suffix(bare);
        if !suffixed
            && lc[end..].starts_with(ATTRIBUTE_SUFFIX)
            && ends_word(b, end + ATTRIBUTE_SUFFIX.len())
        {
            end += ATTRIBUTE_SUFFIX.len();
            suffixed = true;
        }
        if !ends_word(b, end) {
            continue;
        }
        let p = before_qualified(b, at);
        let before = &lc[..p];
        let close = b.get(skip_ws(b, end)).copied();
        let word_before = |w: &str| before.ends_with(w) && starts_word(b, p - w.len()) && p < at;
        let type_of = before.ends_with("typeof(") && close == Some(b')');
        let generic_arg = (before.ends_with('<') && matches!(close, Some(b'>' | b',')))
            || (before.ends_with(',') && close == Some(b'>'));
        if type_of || generic_arg {
            refs += 1;
        } else if word_before("is") || word_before("as") || word_before("is not") {
            type_check = true;
        } else if suffixed || bare_class {
            // 贴特性（`[X]`、`[A, X]`、`[method: X]`）、`@X`、定义本身不算；继承 `class Y : XAttribute` 等其余位置都算。
            let applied =
                bracket_applied(b, at, end) || before.ends_with('@') || word_before("class");
            if !applied {
                refs += 1;
            }
        }
    }
    (refs, type_check)
}

/// 按 scope 里汇总的注解证据改写查询词：问句没写 `@` 但证据足够（[`AnnotationEvidence::data_driven`]）时按注解处理
/// （弱线索不判定），并记下 C# 特性类 / TS 装饰器定义所在语言，决定按哪种语言的规则认处理用法。返回改写后的副本。
pub(crate) fn mark_defined_annotations(
    needles: &[Needle],
    evidence: &[AnnotationEvidence],
) -> Vec<Needle> {
    needles
        .iter()
        .zip(evidence)
        .map(|(n, ev)| Needle {
            annotation: n.annotation || (ev.data_driven() && !n.weak),
            csharp: ev.csharp || ev.csharp_bare,
            csharp_bare: ev.csharp_bare && !ev.csharp,
            decorator: ev.decorator,
            ..n.clone()
        })
        .collect()
}

/// TS 装饰器的处理用法：贴用（`@X`）、声明（`function X` / `const X`）、`import`/`export` 说明符之外，**代码里**
/// （首字母大写的装饰器名要求原文大小写一致，局部变量 `roles` 不算 `Roles`）
/// （不在字符串、注释里）对 `X` 的任何引用都算——元数据读取 `this.reflection.get(X, …)`、`X.KEY`、
/// 组合 `applyDecorators(X, …)` / `X<T>(…)`、测试里直接调用等。宁宽：认漏了会把处理方当噪声过滤掉。
fn decorator_reference(orig: &str, lc: &str, bare: &str, type_like: bool) -> bool {
    let b = lc.as_bytes();
    let ob = orig.as_bytes();
    let code = std::cell::OnceCell::new();
    let code = || code.get_or_init(|| code_mask(b)).as_slice();
    // 名字 `name`（小写）在代码里有没有贴用、声明、import/export 说明符之外的引用。
    let referenced = |name: &str, case_checked: bool| {
        lc.match_indices(name).any(|(at, _)| {
            let end = at + name.len();
            if !starts_word(b, at) || !ends_word(b, end) || at_sign(b, at).is_some() {
                return false;
            }
            // 装饰器名首字母大写（`Roles`）时，小写开头的 `roles` 是别的变量/参数，不是它。
            if case_checked && type_like && !ob[at].is_ascii_uppercase() {
                return false;
            }
            let before = &lc[..at];
            let declared = ["function ", "const ", "let ", "var ", "class "]
                .iter()
                .any(|kw| before.ends_with(kw) && starts_word(b, at - kw.len()));
            !declared && code()[at] && !in_import_export(b, code(), at)
        })
    };
    if referenced(bare, true) {
        return true;
    }
    // `import { X as Y }`：本文件用别名 `Y` 引用它，看别名在代码里有没有贴用之外的引用。
    lc.match_indices(bare).any(|(at, _)| {
        let end = at + bare.len();
        if !starts_word(b, at)
            || !ends_word(b, end)
            || !code()[at]
            || !in_import_export(b, code(), at)
        {
            return false;
        }
        alias_after(b, end).is_some_and(|(s, e)| referenced(&lc[s..e], false))
    })
}

/// `X` 之后是 `as Y`（import/export 别名）时返回别名的字节范围。
fn alias_after(b: &[u8], end: usize) -> Option<(usize, usize)> {
    let k = skip_ws_comments(b, end);
    if k == end || !b[k.min(b.len())..].starts_with(b"as") || !ends_word(b, k + 2) {
        return None;
    }
    let s = skip_ws_comments(b, k + 2);
    let mut e = s;
    while e < b.len() && is_ident_byte(b[e]) {
        e += 1;
    }
    (e > s).then_some((s, e))
}

/// 名字（可带限定名前缀，`@Auth.Roles`）前面紧挨着 `@`（贴用）时返回 `@` 的位置。
fn at_sign(b: &[u8], at: usize) -> Option<usize> {
    if at > 0 && b[at - 1] == b'@' {
        return Some(at - 1);
    }
    let p = before_qualified(b, at);
    (p < at && p > 0 && b[p - 1] == b'@' && b[p..at].iter().any(|c| matches!(c, b'.' | b':')))
        .then(|| p - 1)
}

/// `at` 处的名字是不是 `import { A, X } from` / `import X from` / `export { X }` 里的说明符（可跨行）：
/// 往回只经过标识符、空白、注释、`,`、`{`、`*`，最先遇到的词是 `import` 或 `export`；
/// 解构绑定 `const { X } = require(...)` 同样算（声明而非引用）。
fn in_import_export(b: &[u8], code: &[bool], at: usize) -> bool {
    let floor = at.saturating_sub(400);
    let mut k = at;
    loop {
        // 说明符之间的空白、分隔符与注释（按词法标记跳过）；碰到字符串（上一条 import 的模块路径）就停。
        loop {
            while k > floor
                && code[k - 1]
                && (b[k - 1].is_ascii_whitespace() || matches!(b[k - 1], b',' | b'{' | b'*'))
            {
                k -= 1;
            }
            if k > floor && !code[k - 1] {
                let mut start = k - 1;
                while start > floor && !code[start - 1] {
                    start -= 1;
                }
                if b[start] == b'/' {
                    k = start;
                    continue;
                }
                return false;
            }
            break;
        }
        let word_end = k;
        while k > floor && is_ident_byte(b[k - 1]) {
            k -= 1;
        }
        if k == word_end {
            return false;
        }
        let word = &b[k..word_end];
        if word == b"import" || word == b"export" {
            return starts_word(b, k);
        }
        // `export default X(...)` / `export default { X }` 是表达式里的运行时引用，不是说明符；
        // 回扫到 `from` 说明已经越过了上一条 import 语句。
        if word == b"default" || word == b"from" {
            return false;
        }
        // `const { X } = require(...)` 这类解构绑定是声明（CommonJS 导入），不是引用。
        if matches!(word, b"const" | b"let" | b"var") {
            return starts_word(b, k);
        }
        if k <= floor {
            return false;
        }
    }
}

/// 某个标识符在一个 chunk 里的命中特征。
#[derive(Debug, Clone)]
pub(crate) struct IdentFeature {
    pub idx: usize,
    /// 出现次数、声明行等「普通」得分，随标识符选择性折扣。
    pub plain: f64,
    /// 处理/定义用法（`@interface X`、`X.class`、`instanceof X`、注解 API）得分，不折扣：
    /// 处理注解的那几个文件就是要找的东西，不管注解本身贴了多少业务代码。
    pub handler: f64,
}

/// 在正文上（ASCII 小写化后比对）验证并提取每个标识符的命中特征；一个都没命中返回空。
pub(crate) fn score_content(content: &str, needles: &[Needle]) -> Vec<IdentFeature> {
    let lc = content.to_ascii_lowercase();
    let lc = lc.as_str();
    let mut out = Vec::new();
    for (idx, n) in needles.iter().enumerate() {
        let b = n.bare.as_str();
        let occ = count_occurrences(lc, b);
        if occ == 0 {
            continue;
        }
        let mut plain = occ.min(5) as f64;
        let mut handler = 0.0;
        if n.annotation && annotation_evidence(content, lc, b).defines() {
            handler += 40.0;
        }
        // 类型引用（Java `X.class`、C# `typeof(XAttribute)`）与类型判断（`instanceof X`、C# `is XAttribute`）。
        let mut refs = 0;
        let mut type_check = false;
        if n.annotation || n.type_like {
            refs += count_occurrences(lc, &format!("{b}.class"));
            type_check |= lc.contains(&format!("instanceof {b}"));
        }
        if n.annotation && n.csharp {
            let (cs_refs, cs_check) = csharp_attribute_usage(lc, b, n.csharp_bare);
            refs += cs_refs;
            type_check |= cs_check;
        }
        if refs > 0 {
            handler += 30.0 + 3.0 * (refs.min(5) - 1) as f64;
        }
        if type_check {
            handler += 25.0;
        }
        let api = ANNOTATION_APIS.iter().any(|api| lc.contains(api))
            || (n.csharp && CSHARP_APIS.iter().any(|api| lc.contains(api)))
            || (n.decorator
                && (DECORATOR_APIS.iter().any(|api| lc.contains(api))
                    || decorator_reference(content, lc, b, n.type_like)));
        if n.annotation && api {
            handler += 20.0;
        }
        // 声明行：同一行既有标识符又有 class/interface/def 等关键字，视为定义处。
        if lc
            .lines()
            .any(|line| line.contains(b) && DECLARATION_WORDS.iter().any(|w| line.contains(w)))
        {
            plain += 10.0;
        }
        out.push(IdentFeature {
            idx,
            plain,
            handler,
        });
    }
    out
}

/// 标识符在 scope 内的选择性权重：命中文件占 scope 的比例越高越像「常见词」（类似 IDF），权重越低。
/// 文件占比 ≤ 2% 或命中文件数 ≤ 10 视为稀有（权重 1）；之后按 `sqrt(2% / 占比)` 衰减，下限 0.2。
/// 低置信线索额外乘 0.5，占比超过 20% 直接丢弃（权重 0）。
pub(crate) fn selectivity_weight(df_files: usize, scope_files: usize, weak: bool) -> f64 {
    if df_files == 0 {
        return 0.0;
    }
    let frac = df_files as f64 / scope_files.max(1) as f64;
    let base = if frac <= 0.02 || df_files <= 10 {
        1.0
    } else {
        (0.02 / frac).sqrt().clamp(0.2, 1.0)
    };
    match (weak, frac > 0.2) {
        (true, true) => 0.0,
        (true, false) => 0.5 * base,
        (false, _) => base,
    }
}

/// 够稀有、可参与最终选择保底。
pub(crate) fn is_selective(weight: f64, weak: bool) -> bool {
    !weak && weight >= 0.75
}

/// 权重大于 0 且有「定义/处理用法」特征的标识符位图。
pub(crate) fn handler_mask(features: &[IdentFeature], weights: &[f64]) -> u32 {
    features
        .iter()
        .filter(|f| f.handler > 0.0 && weights.get(f.idx).copied().unwrap_or(0.0) > 0.0)
        .fold(0, |m, f| m | (1 << f.idx))
}

/// chunk 的最终得分与命中的标识符位图（权重为 0 的标识符视为未命中）；全部无效时返回 `None`。
pub(crate) fn chunk_score(
    features: &[IdentFeature],
    weights: &[f64],
    needles: &[Needle],
    path: &str,
) -> Option<(u32, f64)> {
    let name = path
        .replace('\\', "/")
        .rsplit('/')
        .next()
        .unwrap_or("")
        .to_ascii_lowercase();
    let mut mask = 0u32;
    let mut score = 0.0;
    for f in features {
        let w = weights.get(f.idx).copied().unwrap_or(0.0);
        if w <= 0.0 {
            continue;
        }
        mask |= 1 << f.idx;
        score += 100.0 * w + f.plain * w + f.handler;
        // 文件名/类名包含该标识符（MinioServiceImpl、FeignConfig）：优先。
        if name.contains(needles[f.idx].bare.as_str()) {
            score += 60.0 * w;
        }
    }
    (mask != 0).then_some((mask, score * path_prior(path)))
}

/// 路径先验：文档/测试降权（与检索管线的源码优先先验同方向，这里只用于本通道内部排序）。
pub(crate) fn path_prior(path: &str) -> f64 {
    let p = path.replace('\\', "/").to_ascii_lowercase();
    let name = p.rsplit('/').next().unwrap_or("");
    let slashed = format!("/{p}");
    if slashed.contains("/docs/")
        || [".md", ".rst", ".txt"].iter().any(|ext| p.ends_with(ext))
        || name.starts_with("readme")
    {
        0.5
    } else if slashed.contains("/test/")
        || slashed.contains("/tests/")
        || name.starts_with("test_")
        || name.contains(".test.")
        || name.contains(".spec.")
    {
        0.6
    } else {
        1.0
    }
}

pub(crate) struct Scored {
    pub hit: SearchHit,
    pub mask: u32,
    /// 命中的标识符里，哪些是「定义/处理用法」（`@interface`、`X.class`、`instanceof`、注解 API）。
    pub handler_mask: u32,
    pub score: f64,
}

/// 注解噪声位：注解类标识符只要 scope 里有任一候选 chunk 带它的「定义/处理用法」
/// （`handler_masks` 是各候选 chunk 的 [`handler_mask`]），就返回它的位——只贴了 `@X`、没有定义/处理用法的
/// chunk 对它的命中是噪声（贴注解的业务代码常有几十上百个，交给融合后会把真正的处理类挤出名额）。
/// 没有任何处理用法时（例如问「@Transactional 用在哪些地方」）不算噪声，贴注解的 chunk 就是仅有的证据。
pub(crate) fn annotation_noise_mask(
    needles: &[Needle],
    handler_masks: impl IntoIterator<Item = u32>,
) -> u32 {
    let handled = handler_masks.into_iter().fold(0u32, |m, h| m | h);
    needles
        .iter()
        .enumerate()
        .filter(|(_, n)| n.annotation)
        .fold(0u32, |m, (i, _)| m | (handled & (1 << i)))
}

/// 剥离注解噪声后参与计分的权重：`strip`（噪声位里本 chunk 没有定义/处理用法的那些）的权重置 0，
/// [`chunk_score`] 把它们当作未命中——命中位、基础分、出现分、文件名分都不再计入，剩余命中位按同一套规则重新计分；
/// 一个有效位都不剩的 chunk 得到 `None`，整个丢弃（不进通道输出，也不进保底）。
/// 不能只改命中位图而沿用剥离前的总分：同时贴了 `@X` 又命中 SM4 的业务片段会带着注解的分数挤到只命中 SM4 的片段前面。
pub(crate) fn noise_free_weights(weights: &[f64], strip: u32) -> Cow<'_, [f64]> {
    if strip == 0 {
        return Cow::Borrowed(weights);
    }
    Cow::Owned(
        weights
            .iter()
            .enumerate()
            .map(|(i, &w)| if strip & (1 << i) != 0 { 0.0 } else { w })
            .collect(),
    )
}

/// 通道内选择：
/// 1. 选择性足够的标识符先各保底取一个得分最高的命中（防止命中多的标识符吃掉全部名额）；
/// 2. 其余名额按得分降序补满；每个文件最多 `max_per_path` 条。
///
/// 输出顺序：保底项（按得分降序）在前，补位项在后；`score` 重写为名次递减的 (0, 1]，
/// 供后续 RRF 只取名次。
fn sort_scored(scored: &mut [Scored]) {
    scored.sort_by(|a, b| {
        b.score
            .total_cmp(&a.score)
            .then_with(|| a.hit.path.cmp(&b.hit.path))
            .then_with(|| a.hit.start_line.cmp(&b.hit.start_line))
            .then_with(|| a.hit.blob_name.cmp(&b.hit.blob_name))
    });
}

/// 最终选择阶段的保底候选：对每个选择性足够的标识符，按通道自己的得分排序（处理/定义用法优先）
/// 取前 `per_ident` 个含它的 chunk；同一文件只取 1 个；多标识符按轮次交错（先每个标识符的第 1 个，再第 2 个）。
pub(crate) fn reserve_picks(
    scored: &mut [Scored],
    selective: &[(usize, bool, usize)],
    needles: &[Needle],
) -> Vec<ReserveGroup> {
    /// 每组最多给管线这么多候选（要跳过已入选的，需要多备几个）。
    const CANDIDATES: usize = 6;
    sort_scored(scored);
    selective
        .iter()
        .map(|&(ident, handler_only, target)| {
            let needle = &needles[ident];
            // 注解标识符：只贴了 `@X` 的业务代码在任何模式下都不是保底候选，只取定义/处理用法。
            let need_handler = handler_only || needle.annotation;
            let mut cands: Vec<(bool, bool, &Scored)> = scored
                .iter()
                .filter(|s| {
                    s.mask & (1 << ident) != 0
                        && (!need_handler || s.handler_mask & (1 << ident) != 0)
                })
                .map(|s| {
                    let name = s
                        .hit
                        .path
                        .rsplit(['/', '\\'])
                        .next()
                        .unwrap_or("")
                        .to_ascii_lowercase()
                        .contains(needle.bare.as_str());
                    (name, s.handler_mask & (1 << ident) != 0, s)
                })
                .collect();
            // 排序：文件名/类名含该标识符 > 定义/处理用法 > 通道得分（scored 已按得分降序，稳定排序保留）。
            cands.sort_by_key(|(name, handler, _)| (!*name, !*handler));
            let mut used_paths: HashSet<&str> = HashSet::new();
            let mut hits = Vec::new();
            for (_, _, s) in cands {
                if hits.len() >= CANDIDATES {
                    break;
                }
                if used_paths.insert(s.hit.path.as_str()) {
                    hits.push(s.hit.clone());
                }
            }
            ReserveGroup {
                hits,
                target,
                top_n: handler_only,
            }
        })
        .collect()
}

pub(crate) fn select(
    mut scored: Vec<Scored>,
    reserved_idents: &[usize],
    top_k: usize,
    max_per_path: usize,
) -> Vec<SearchHit> {
    if scored.is_empty() || top_k == 0 {
        return Vec::new();
    }
    scored.sort_by(|a, b| {
        b.score
            .total_cmp(&a.score)
            .then_with(|| a.hit.path.cmp(&b.hit.path))
            .then_with(|| a.hit.start_line.cmp(&b.hit.start_line))
            .then_with(|| a.hit.blob_name.cmp(&b.hit.blob_name))
    });
    let max_per_path = max_per_path.max(1);
    let mut taken = vec![false; scored.len()];
    let mut per_path: HashMap<&str, usize> = HashMap::new();
    let mut reserved: Vec<usize> = Vec::new();
    for &ident in reserved_idents {
        if reserved.len() >= top_k {
            break;
        }
        let pick = scored.iter().enumerate().find(|(idx, s)| {
            !taken[*idx]
                && s.mask & (1 << ident) != 0
                && per_path.get(s.hit.path.as_str()).copied().unwrap_or(0) < max_per_path
        });
        if let Some((idx, s)) = pick {
            taken[idx] = true;
            *per_path.entry(s.hit.path.as_str()).or_insert(0) += 1;
            reserved.push(idx);
        }
    }
    reserved.sort_unstable();
    let mut order = reserved;
    for idx in 0..scored.len() {
        if order.len() >= top_k {
            break;
        }
        if taken[idx] {
            continue;
        }
        let count = per_path.entry(scored[idx].hit.path.as_str()).or_insert(0);
        if *count >= max_per_path {
            continue;
        }
        *count += 1;
        taken[idx] = true;
        order.push(idx);
    }
    let n = order.len() as f64;
    let mut slots: Vec<Option<Scored>> = scored.into_iter().map(Some).collect();
    order
        .into_iter()
        .enumerate()
        .filter_map(|(rank, idx)| {
            slots[idx].take().map(|s| {
                let mut hit = s.hit;
                hit.score = (n - rank as f64) / n;
                hit
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn needles(ids: &[&str]) -> Vec<Needle> {
        parse_needles(
            &ids.iter()
                .map(|s| IdentTerm::strong(*s))
                .collect::<Vec<_>>(),
        )
    }

    fn total(lc: &str, n: &[Needle], path: &str) -> Option<(u32, f64)> {
        let features = score_content(lc, n);
        chunk_score(&features, &vec![1.0; n.len()], n, path)
    }

    #[test]
    fn signature_never_misses_a_substring() {
        let text = "public class JmsfBCryptServiceImpl implements Foo {\n    int x = 1;\n}";
        let sig = signature(text);
        for needle in ["bcrypt", "BCrypt", "ServiceImpl", "implements foo", "jmsfb"] {
            let mask = mask_of(&[needle]).expect("mask");
            // 含空白的 needle 只用无空白窗口，仍必须命中。
            assert!(sig_matches(&sig, &mask), "{needle}");
        }
        let absent = mask_of(&["zzyyxxqq"]).expect("mask");
        assert!(!sig_matches(&sig, &absent));
    }

    #[test]
    fn parse_needles_filters_and_dedups() {
        let n = needles(&["@CestcIgnore", "CestcIgnore", "ab", "SM4", "中文标识"]);
        assert_eq!(n.len(), 2);
        assert!(n[0].annotation && n[0].bare == "cestcignore");
        assert!(!n[1].annotation && n[1].bare == "sm4");
        let weak = parse_needles(&[IdentTerm::weak("Feign")]);
        assert!(weak[0].weak && !weak[0].type_like);
    }

    #[test]
    fn handler_usage_outscores_plain_annotation() {
        let n = needles(&["@CestcIgnore"]);
        let plain = "@cestcignore\n@getmapping(\"/x\")\npublic string x() {}";
        let handler = "if (method.isannotationpresent(cestcignore.class)) { return; }";
        let def = "public @interface cestcignore {}";
        let p = total(plain, &n, "A.java").unwrap().1;
        let h = total(handler, &n, "B.java").unwrap().1;
        let d = total(def, &n, "C.java").unwrap().1;
        assert!(h > p + 40.0, "{h} {p}");
        assert!(d > p, "{d} {p}");
    }

    #[test]
    fn distinct_identifiers_beat_repeats_and_filenames_win() {
        let n = needles(&["SM4", "BCrypt"]);
        let both = total("sm4 and bcrypt", &n, "x.java").unwrap();
        let many = total("sm4 sm4 sm4 sm4 sm4 sm4", &n, "x.java").unwrap();
        assert!(both.1 > many.1);
        assert_eq!(both.0, 0b11);
        assert_eq!(many.0, 0b01);
        assert!(total("nothing here", &n, "x.java").is_none());
        let named = total("bcrypt", &n, "src/JmsfBCryptServiceImpl.java")
            .unwrap()
            .1;
        let other = total("bcrypt", &n, "src/Other.java").unwrap().1;
        assert!(named > other + 50.0);
    }

    #[test]
    fn selectivity_discounts_common_words() {
        // 3386 个文件的 scope：
        assert_eq!(selectivity_weight(5, 3386, false), 1.0);
        assert_eq!(selectivity_weight(22, 3386, false), 1.0); // SM4：0.65%
        let feign = selectivity_weight(133, 3386, false); // 3.9%
        assert!((0.6..0.8).contains(&feign), "{feign}");
        assert!(!is_selective(feign, false));
        assert!(is_selective(1.0, false) && !is_selective(1.0, true));
        // 小仓库里命中 10 个文件以内仍算稀有。
        assert_eq!(selectivity_weight(8, 83, false), 1.0);
        // 弱线索：减半；占比过高直接丢弃；没命中为 0。
        assert!((selectivity_weight(5, 3386, true) - 0.5).abs() < 1e-9);
        assert_eq!(selectivity_weight(1000, 3386, true), 0.0);
        assert_eq!(selectivity_weight(0, 3386, false), 0.0);
        // 权重为 0 的标识符视为未命中。
        let n = needles(&["SM4", "BCrypt"]);
        let features = score_content("sm4 bcrypt", &n);
        let (mask, _) = chunk_score(&features, &[1.0, 0.0], &n, "a.java").unwrap();
        assert_eq!(mask, 0b01);
    }

    fn scored(path: &str, start: u32, mask: u32, score: f64) -> Scored {
        Scored {
            hit: SearchHit {
                blob_name: format!("b-{path}"),
                path: path.to_owned(),
                content: String::new(),
                score: 0.0,
                content_hash: format!("h-{path}-{start}"),
                start_line: start,
                end_line: start + 1,
            },
            mask,
            handler_mask: 0,
            score,
        }
    }

    #[test]
    fn select_reserves_best_hit_per_identifier_and_caps_per_path() {
        // SM4 命中很多且得分高，BCrypt 只有一个低分命中：仍要入选。
        let list = vec![
            scored("a.java", 1, 0b01, 300.0),
            scored("a.java", 10, 0b01, 290.0),
            scored("a.java", 20, 0b01, 280.0),
            scored("b.java", 1, 0b01, 270.0),
            scored("c.java", 1, 0b01, 260.0),
            scored("bcrypt.java", 1, 0b10, 105.0),
        ];
        let out = select(list, &[0, 1], 3, 2);
        let paths: Vec<&str> = out.iter().map(|h| h.path.as_str()).collect();
        assert_eq!(out.len(), 3);
        assert!(paths.contains(&"bcrypt.java"), "{paths:?}");
        // a.java 最多 2 条。
        assert!(paths.iter().filter(|p| **p == "a.java").count() <= 2);
        // 名次分数严格递减且在 (0, 1]。
        assert!(out.windows(2).all(|w| w[0].score > w[1].score));
        assert!(out.iter().all(|h| h.score > 0.0 && h.score <= 1.0));
    }

    /// 走一遍通道里的计分：先按全部候选算注解噪声位，再逐个按剥离后的权重计分。
    fn denoised(chunks: &[(&str, &str)], n: &[Needle]) -> Vec<Option<(u32, f64)>> {
        let weights = vec![1.0; n.len()];
        let features: Vec<Vec<IdentFeature>> = chunks
            .iter()
            .map(|(text, _)| score_content(text, n))
            .collect();
        let noise = annotation_noise_mask(n, features.iter().map(|f| handler_mask(f, &weights)));
        chunks
            .iter()
            .zip(&features)
            .map(|((_, path), f)| {
                let strip = noise & !handler_mask(f, &weights);
                chunk_score(f, &noise_free_weights(&weights, strip), n, path)
            })
            .collect()
    }

    #[test]
    fn annotation_noise_only_dropped_when_handlers_exist() {
        let n = needles(&["@CestcIgnore", "SM4"]);
        let noisy = "@cestcignore\n@getmapping(\"/x\")\npublic string x() {}";
        let handler = "if (method.isannotationpresent(cestcignore.class)) { return; }";
        let both = "@cestcignore\npublic string enc(string x) { return sm4.encrypt(x); }";
        let sm4_only = "public string enc(string x) { return sm4.encrypt(x); }";
        let out = denoised(
            &[
                (noisy, "c0.java"),
                (noisy, "c1.java"),
                (handler, "h.java"),
                (both, "both.java"),
            ],
            &n,
        );
        // 只贴注解的 chunk 整个丢弃；处理类原样计分。
        assert!(out[0].is_none() && out[1].is_none());
        let w = [1.0, 1.0];
        assert_eq!(
            out[2],
            chunk_score(&score_content(handler, &n), &w, &n, "h.java")
        );
        // 贴注解又命中 SM4 的 chunk 保留，只剩 SM4 位，并且按剩余命中位重新计分：
        // 与去掉注解行、只命中 SM4 的同一片段分数完全相同。旧实现只改位图、沿用剥离前的总分
        // （注解的基础分 100 + 出现分 1 仍在，单测里的 both.java 剥离后仍是 220），会压过只命中 SM4 的片段。
        let before = chunk_score(&score_content(both, &n), &w, &n, "both.java").unwrap();
        assert_eq!(before.0, 0b11);
        let after = out[3].unwrap();
        assert_eq!(after.0, 0b10);
        assert_eq!(
            Some(after),
            chunk_score(&score_content(sm4_only, &n), &w, &n, "both.java")
        );
        assert!(
            (before.1 - after.1 - 101.0).abs() < 1e-9,
            "{before:?} {after:?}"
        );

        // 没有任何处理用法：不过滤、不重算，贴注解的 chunk 就是仅有的证据。
        let out = denoised(&[(noisy, "c0.java"), (both, "both.java")], &n);
        assert_eq!(
            out[0],
            chunk_score(&score_content(noisy, &n), &w, &n, "c0.java")
        );
        assert_eq!(out[1], Some(before));
        assert!(out[0].is_some());

        // 文件名含注解名的贴用方（CestcIgnoreDemo.java）剥离后同样不再拿注解的文件名分。
        let named = denoised(
            &[(handler, "h.java"), (both, "web/CestcIgnoreDemo.java")],
            &n,
        );
        assert_eq!(
            named[1],
            chunk_score(
                &score_content(sm4_only, &n),
                &w,
                &n,
                "web/CestcIgnoreDemo.java"
            )
        );
    }

    /// 测试用：原文与小写同时传入（判定接口名要看原文大小写）。
    fn defines(text: &str, bare: &str) -> bool {
        defines_annotation(text, &text.to_ascii_lowercase(), bare)
    }

    #[test]
    fn csharp_attribute_class_is_an_annotation_definition() {
        for text in [
            "public sealed class CestcIgnoreAttribute : Attribute {}",
            "public class CestcIgnoreAttribute : System.Attribute\n{",
            "class CestcIgnoreAttribute: global::System.Attribute { }",
            "public class CestcIgnoreAttribute\n    : ActionFilterAttribute, IAsyncActionFilter\n{",
            "public class CestcIgnoreAttribute<T> : Attribute where T : class {}",
            "public class CestcIgnoreAttribute(string name) : Attribute;",
            // 不带后缀的类名也合法。
            "public class CestcIgnore : Attribute {}",
        ] {
            assert!(defines(text, "cestcignore"), "{text}");
        }
        // 问句写的是全名。
        assert!(defines(
            "class CestcIgnoreAttribute : Attribute {}",
            "cestcignoreattribute"
        ));
        for text in [
            // 实体类：基类不是特性，泛型实参、后面的接口都不算。
            "public class CestcIgnoreAttribute : BaseEntity<CestcIgnoreAttribute> {}",
            "public class CestcIgnoreAttribute : Entity, IAttribute {}",
            "public class CestcIgnoreAttribute : IProductAttribute {}",
            // Kotlin 普通类、Python 类、Java 类。
            "class CestcIgnoreAttribute : Attribute() {}",
            "class CestcIgnoreAttribute(Base):\n    attribute = 1",
            "public class CestcIgnoreAttribute extends Attribute {}",
            // 前缀：CestcIgnoreAttributes / CestcIgnoreXAttribute 不是 CestcIgnore 的定义。
            "class CestcIgnoreAttributes : Attribute {}",
            "class CestcIgnoreXAttribute : Attribute {}",
            "class MyCestcIgnoreAttribute : Attribute {}",
        ] {
            assert!(!defines(text, "cestcignore"), "{text}");
        }
    }

    #[test]
    fn ts_decorator_definition_needs_decorator_traits() {
        for text in [
            "export const Public = () => SetMetadata(IS_PUBLIC_KEY, true);",
            "export const Roles = (...roles: Role[]) => SetMetadata(ROLES_KEY, roles);",
            "export const CurrentUser = createParamDecorator(\n  (data: unknown, ctx: ExecutionContext) => ctx.switchToHttp().getRequest().user,\n);",
            "export const Permission = Reflector.createDecorator<string[]>();",
            "export function Permission(code: string): MethodDecorator {\n  return (target, key, descriptor) => {};\n}",
            "export function Permission(code: string) {\n  return applyDecorators(UseGuards(AuthGuard), SetMetadata('perm', code));\n}",
            "export function Permission(target: any, key: string, descriptor: PropertyDescriptor) {\n  const original = descriptor.value;\n}",
            "export function Permission<T>(value: T, context: ClassMethodDecoratorContext) {}",
            "export const Permission: CustomDecorator<string> = SetMetadata('perm', true);",
            "function Permission(code) {\n  return function (target, key, descriptor) { Reflect.defineMetadata('perm', code, target, key); };\n}",
        ] {
            let bare = if text.contains("Public") {
                "public"
            } else if text.contains("Roles") {
                "roles"
            } else if text.contains("CurrentUser") {
                "currentuser"
            } else {
                "permission"
            };
            assert!(defines(text, bare), "{text}");
        }
        for text in [
            // 普通函数/常量：没有装饰器特征。
            "export function Permission(code: string) {\n  return code.length > 0;\n}",
            "export const Permission = { read: 1, write: 2 };",
            // 特征在下一个顶层声明里，不算到这个名字上。
            "export const Permission = 'perm';\nexport const Public = () => SetMetadata(IS_PUBLIC_KEY, true);",
            "export function Permission() {\n  return 1;\n}\nfunction other(): MethodDecorator { return () => {}; }",
            // `getOwnPropertyDescriptor`、成员调用 `x.setMetadata(` 不是装饰器特征。
            "function Permission(obj) {\n  return Object.getOwnPropertyDescriptor(obj, 'x');\n}",
            "function Permission(meta) {\n  meta.setMetadata('k', 1);\n}",
            // 名称前缀、不是声明。
            "export const PermissionKey = () => SetMetadata('perm', true);",
            "const x = Permission(SetMetadata('perm', true));",
        ] {
            assert!(!defines(text, "permission"), "{text}");
        }
        // 同一行、缩进块（namespace）、不写分号：特征只算到它所在的那条声明上。
        for text in [
            "export const Permission = 'perm'; export const Public = () => SetMetadata('public', true);",
            "namespace A {\n  export const Permission = 'perm'\n  export const Public = () => SetMetadata('public', true)\n}",
            "export const Permission = 'a;(';\nexport const Public = () => SetMetadata('public', true);",
        ] {
            assert!(!defines(text, "permission"), "{text}");
            assert!(defines(text, "public"), "{text}");
        }
        // 一条声明多个声明符：只看当前声明符。
        for text in [
            "export const Permission = { a: 1 }, Public = () => SetMetadata('public', true);",
            "export const Permission = 'perm', Public = () => SetMetadata('public', true);",
            "export const Permission = make(1), Public = () => SetMetadata('public', true);",
        ] {
            assert!(!defines(text, "permission"), "{text}");
        }
        // 多个泛型参数的装饰器工厂。
        assert!(defines(
            "export function Permission<T, U>(x: T, y: U): MethodDecorator {\n  return () => {};\n}",
            "permission"
        ));
        assert!(defines(
            "export const Permission = <T, U>(x: T) => SetMetadata('perm', x);",
            "permission"
        ));
        // 泛型约束里的对象类型 `{}` 不是函数体结束。
        assert!(defines(
            "export function Permission<T extends {}>(value: T) {\n  return SetMetadata('perm', value);\n}",
            "permission"
        ));
        // 比较运算的 `<` 不是泛型：逗号仍是声明符分隔。
        for text in [
            "export const Permission = 1 < 2, Public = () => SetMetadata('public', true);",
            "export const Permission = a < b, Public = () => SetMetadata('public', true);",
        ] {
            assert!(!defines(text, "permission"), "{text}");
        }
        // 声明本身在字符串或注释里（示例文本，含跨行的模板字符串与块注释）不算。
        for text in [
            "const doc = `\nexport function Permission(): MethodDecorator {}\n`;",
            "/**\n * 例：\n export const Permission = () => SetMetadata('perm', true);\n */",
            "const sample = \"function Permission(): MethodDecorator {}\";",
            "// function Permission(): MethodDecorator {}",
            " * export const Permission = () => SetMetadata('perm', true);",
            "/* class PermissionAttribute : Attribute {} */",
        ] {
            assert!(!defines(text, "permission"), "{text}");
        }
        // 字符串与注释里的特征词不算。
        for text in [
            "export const Permission = \"SetMetadata(key, value)\";",
            "export function Permission(code: string) {\n  // returns a MethodDecorator-like value\n  return code;\n}",
            "export function Permission(code: string) {\n  /* descriptor: PropertyDescriptor */\n  return code;\n}",
            "export const Permission = `applyDecorators(${x})`;",
        ] {
            assert!(!defines(text, "permission"), "{text}");
        }
        // 扫描窗口恰好截在 `/` 上、下一个字节是 `*`：不能越界。
        let edge = format!("function Permission({}/* tail */)", "x".repeat(798));
        assert!(!defines(&edge, "permission"));
        let edge = format!("function Permission({}//", "x".repeat(798));
        assert!(!defines(&edge, "permission"));
        // 多行装饰器工厂：特征在函数体深处、中间有空行和注释。
        let factory = "export function Permission(code: string) {\n  // 记录权限码 (见 docs)\n  const k = `perm:${code}`;\n\n  return (target: object, key: string, descriptor: PropertyDescriptor) => {\n    Reflect.defineMetadata(k, true, descriptor.value);\n  };\n}";
        assert!(defines(factory, "permission"));
    }

    fn evidence(texts: &[&str], bare: &str) -> AnnotationEvidence {
        let mut ev = AnnotationEvidence::default();
        for t in texts {
            ev.merge(annotation_evidence(t, &t.to_ascii_lowercase(), bare));
        }
        ev
    }

    /// 数据驱动判定：C# 特性类与 TS 装饰器工厂还要在 scope 里被贴用过；Java/Kotlin 定义本身就够。
    #[test]
    fn data_driven_needs_application_for_csharp_and_ts() {
        // C#：定义 + `[X]` 贴用才算；只有定义不算；不带后缀的特性类不做数据驱动判定。
        let def = "public sealed class CestcIgnoreAttribute : Attribute {}";
        assert!(
            evidence(
                &[def, "[CestcIgnore]\npublic IActionResult A() => Ok();"],
                "cestcignore"
            )
            .data_driven()
        );
        assert!(evidence(&[def, "[HttpGet, CestcIgnore(\"x\")]"], "cestcignore").data_driven());
        assert!(evidence(&[def, "  [method: CestcIgnore]"], "cestcignore").data_driven());
        assert!(evidence(&[def, "[CestcIgnore<int>]"], "cestcignore").data_driven());
        assert!(!evidence(&[def], "cestcignore").data_driven());
        assert!(!evidence(&[def, "var v = cache[CestcIgnore];"], "cestcignore").data_driven());
        let bare = "public class CestcIgnore : Attribute {}";
        let ev = evidence(&[bare, "[CestcIgnore]"], "cestcignore");
        assert!(ev.defines() && !ev.data_driven());
        // TS：定义 + `@X` 贴用。
        let deco = "export const Roles = (...r: string[]) => SetMetadata('roles', r);";
        assert!(evidence(&[deco, "@Roles('admin')\n@Get()\nfind() {}"], "roles").data_driven());
        assert!(evidence(&[deco, "@Auth.Roles('admin')\nfind() {}"], "roles").data_driven());
        assert!(!evidence(&[deco], "roles").data_driven());
        // 词法边界没切准的普通常量（无分号语句、比较、正则）：就算误判成定义，也没人用 `@X` 贴它。
        for text in [
            "export const PermissionKey = 'perm'\nReflect.defineMetadata(PermissionKey, true, target)",
            "export const PermissionKey = a<b, Public = () => SetMetadata('p', true);",
            "export const PermissionKey = /MethodDecorator/;",
        ] {
            let ev = evidence(&[text, "SetMetadata(PermissionKey, 1);"], "permissionkey");
            assert!(!ev.data_driven(), "{text}");
        }
        // 字符串、注释里的贴用示例不算贴用。
        let ts_def = "export const PermissionKey = 'perm'\nReflect.defineMetadata(PermissionKey, true, target)";
        for sample in [
            "const sample = '@PermissionKey';",
            "// 用法：@PermissionKey()",
        ] {
            assert!(
                !evidence(&[ts_def, sample], "permissionkey").data_driven(),
                "{sample}"
            );
        }
        // C# 原始字符串、逐字字符串里的定义与贴用示例不算。
        for sample in [
            "var doc = \"\"\"\n  public class QzThingAttribute : Attribute {}\n  [QzThing]\n  \"\"\";",
            "var doc = @\"\n  public class QzThingAttribute : Attribute {}\n  [QzThing]\n\";",
        ] {
            let ev = evidence(&[sample], "qzthing");
            assert!(!ev.data_driven() && !ev.csharp, "{sample}");
        }
        // Java/Kotlin 不需要贴用证据（与此前行为一致）。
        assert!(evidence(&["public @interface CestcIgnore {}"], "cestcignore").data_driven());
    }

    /// 同一行里大量普通引用：定义判定必须是线性的（只有紧跟声明关键字的命中才做词法分析）。
    #[test]
    fn definition_check_stays_linear_on_long_lines() {
        let line = "useSM4(x); ".repeat(600);
        let lc = line.to_ascii_lowercase();
        let started = std::time::Instant::now();
        for _ in 0..300 {
            assert!(!defines_annotation(&line, &lc, "usesm4"));
        }
        assert!(
            started.elapsed() < std::time::Duration::from_secs(2),
            "{:?}",
            started.elapsed()
        );
        // 大量声明命中时，词法标记也只算一次。
        let decls = "const QzX = 1;\n".repeat(400);
        let lc = decls.to_ascii_lowercase();
        let started = std::time::Instant::now();
        for _ in 0..50 {
            assert!(!defines_annotation(&decls, &lc, "qzx"));
        }
        assert!(
            started.elapsed() < std::time::Duration::from_secs(2),
            "{:?}",
            started.elapsed()
        );
    }

    #[test]
    fn csharp_and_ts_handler_usage_outscores_plain_attribute() {
        let mut n = needles(&["@CestcIgnore"]);
        n[0].csharp = true;
        let plain = "[CestcIgnore]\n[HttpGet(\"x\")]\npublic string X() => \"\";";
        for handler in [
            "if (method.GetCustomAttribute<CestcIgnoreAttribute>() != null) return;",
            "var skip = Attribute.IsDefined(method, typeof(CestcIgnoreAttribute));",
            "if (endpoint?.Metadata.GetMetadata<CestcIgnoreAttribute>() is not null) return;",
            "if (filter is CestcIgnoreAttribute) return;",
        ] {
            let h = total(handler, &n, "B.cs").unwrap().1;
            let p = total(plain, &n, "A.cs").unwrap().1;
            // 只有 `typeof`/`is` 时 +25～30，再加反射 API 时 +45 以上。
            assert!(h >= p + 25.0, "{handler}: {h} {p}");
        }
        let def = "public sealed class CestcIgnoreAttribute : Attribute {}";
        assert!(total(def, &n, "C.cs").unwrap().1 > total(plain, &n, "A.cs").unwrap().1 + 30.0);
        // 只贴特性的 chunk 没有处理用法。
        assert_eq!(score_content(plain, &n)[0].handler, 0.0);
        // 泛型实参里的特性类（`List<CestcIgnoreAttribute>`）也是在处理特性实例，宁可多认。
        assert!(score_content("List<CestcIgnoreAttribute> xs;", &n)[0].handler > 0.0);
        // 不带后缀的特性类、限定名、合法空白。
        for handler in [
            "if (ctx.Filters.OfType<CestcIgnore>().Any()) return;",
            "if (filter is CestcIgnore) return;",
            "var a = filter as CestcIgnoreAttribute;",
            "Attribute.IsDefined(method, typeof(Auth.CestcIgnoreAttribute))",
            "Attribute.IsDefined(method, typeof( CestcIgnoreAttribute ))",
            "x.OfType<global::Auth.CestcIgnoreAttribute>().Any()",
            "GetCustomAttributes<Dictionary<string, CestcIgnoreAttribute>>()",
        ] {
            assert!(score_content(handler, &n)[0].handler > 0.0, "{handler}");
        }
        // 否定模式、强制转换、写全名的变量类型。
        for handler in [
            "if (metadata is not CestcIgnoreAttribute) continue;",
            "var a = (CestcIgnoreAttribute)attr;",
            "CestcIgnoreAttribute attr = Find(method);",
        ] {
            assert!(score_content(handler, &n)[0].handler > 0.0, "{handler}");
        }
        // 只贴特性（含多个特性、带参数、写全名、带目标）不算。
        for usage in [
            "[/* 跳过认证 */ CestcIgnoreAttribute]",
            "[CestcIgnoreAttribute /* 说明 */]",
            "[HttpGet(\"{id}\"), CestcIgnoreAttribute]",
            "[Route('a}b'), CestcIgnoreAttribute]",
            "[CestcIgnoreAttribute<int>]",
            "[HttpGet, CestcIgnore<Foo<int>>(1)]",
            "[HttpGet][CestcIgnoreAttribute]",
            "[\n    HttpGet,\n    CestcIgnoreAttribute\n]",
            "[\n    HttpGet,\n    CestcIgnore(\"x\")\n]",
            "[CestcIgnore, HttpGet]",
            "[HttpGet, CestcIgnore(\"x\")]",
            "[Auth.CestcIgnore]",
            "[CestcIgnoreAttribute]",
            "[HttpGet, CestcIgnoreAttribute]",
            "[method: CestcIgnoreAttribute]",
            "// this method skips CestcIgnoreHelper",
        ] {
            assert_eq!(score_content(usage, &n)[0].handler, 0.0, "{usage}");
        }

        let mut ts = needles(&["@Roles"]);
        ts[0].decorator = true;
        let usage = "@Roles(Role.Admin)\n@Get()\nfindAll() {}";
        for guard in [
            "const roles = this.reflector.getAllAndOverride<Role[]>(ROLES_KEY, [ctx.getHandler()]);",
            "const v = Reflect.getOwnMetadata(Roles, target, key);",
            // Reflector 注入成别的变量名。
            "const v = this.reflection.get(Roles, ctx.getHandler());",
            "const v = this.reflection.get<string[]>(Roles, ctx.getHandler());",
            "const v = this.reflection.get(Auth.Roles, ctx.getHandler());",
            // 在别的工厂里组合调用（前面有空白、换行、逗号）。
            "export function AdminOnly() {\n  return applyDecorators(Roles('admin'), UseGuards(RolesGuard));\n}",
            "export function AdminOnly() { return Roles('admin'); }",
            "return applyDecorators(\n    UseGuards(RolesGuard),\n    Roles('admin'),\n  );",
            // 元数据键、泛型工厂、直接传装饰器值。
            "const v = this.reflection.get<string[]>(Roles.KEY, ctx.getHandler());",
            "return applyDecorators(Roles<string>('admin'), Get('/'));",
            "return applyDecorators(Roles, Get('/'));",
            // 模板字符串插值里的运行时引用。
            "registry[`auth:${Roles.KEY}`] = guard;",
            "const k = `a${`b${Roles.KEY}`}`;",
            "export default Roles('admin');",
            "export default { Roles };",
            // 别名两侧有注释。
            "import { Roles /* 权限 */ as GuardRoles } from './roles';\nreturn applyDecorators(GuardRoles('admin'));",
            // 插值里的注释含花括号。
            "const key = `prefix:${ /* } */ Roles.KEY }`;",
            // 无分号的 import 之后紧跟调用：调用不是说明符。
            "import Roles from './roles'\nRoles('admin')(target, key, descriptor)",
            // import 别名：本文件用别名引用它。
            "import { Roles as RequiredRoles } from './roles.decorator';\nconst v = this.reflection.get(RequiredRoles, h);",
        ] {
            assert!(score_content(guard, &ts)[0].handler > 0.0, "{guard}");
        }
        assert_eq!(score_content(usage, &ts)[0].handler, 0.0);
        for text in [
            "import { Roles } from './roles.decorator';",
            "import {\n  Public,\n  Roles,\n} from '../auth';",
            "export { Roles } from './roles.decorator';",
            "@Roles('admin')\nfindAll() {}",
            "import { Roles } from '../roles/roles.decorator';\n@Roles(RoleEnum.admin)\nfindAll() {}",
            "// 用 @Roles 或 Roles 都行\nconst s = 'Roles';",
            "const doc = `用 Roles 装饰器 ${1 + 2} 即可`;",
            "@Auth.Roles('admin')\nfindAll() {}",
            "import { /* 鉴权 */ Roles } from './roles';\n@Roles('admin')\nfindAll() {}",
            "@Roles('admin')\nfindAll(@Body() roles: string[]) { return roles; }",
            // 别名只用于贴用、纯重导出：没有处理用法。
            "import { Roles as RequiredRoles } from './roles';\n@RequiredRoles('admin')\nfindAll() {}",
            "const { Roles } = require('./roles');\n@Roles('admin')\nfindAll() {}",
            "const doc = `a ${ /* Roles */ 1 } b`;",
            "export { Roles as RequiredRoles } from './roles';",
            // 跨行 import 里夹着行注释。
            "import {\n  // 权限说明\n  Roles,\n} from './roles';\n@Roles('admin')\nfindAll() {}",
        ] {
            assert_eq!(score_content(text, &ts)[0].handler, 0.0, "{text}");
        }
    }

    /// 处理用法按定义所在语言启用：scope 里没有 C# 特性类 / TS 装饰器定义时，Java 外部注解（`@RequestAttribute`）
    /// 的 `import` 不能被当作处理用法，元数据 API 也不认。
    #[test]
    fn language_rules_only_apply_with_definition_in_scope() {
        let java = needles(&["@RequestAttribute"]);
        for text in [
            "import org.springframework.web.bind.annotation.RequestAttribute;",
            "RequestAttribute ann = m.getMetadata();",
            "Object v = reflector.get(RequestAttribute, x);",
        ] {
            assert_eq!(score_content(text, &java)[0].handler, 0.0, "{text}");
        }
        // 不带后缀的 C# 特性类：不带后缀的类型引用也算处理用法，贴特性不算。
        let mut bare = needles(&["@QzSkip"]);
        bare[0].csharp = true;
        bare[0].csharp_bare = true;
        for text in ["var a = (QzSkip)metadata;", "void Process(QzSkip attr) { }"] {
            assert!(score_content(text, &bare)[0].handler > 0.0, "{text}");
        }
        for text in ["[QzSkip]", "[HttpGet, QzSkip(1)]"] {
            assert_eq!(score_content(text, &bare)[0].handler, 0.0, "{text}");
        }
        // 定义本身按定义加分（40），不按类型引用重复计。
        assert_eq!(
            score_content("public class QzSkip : Attribute {}", &bare)[0].handler,
            40.0
        );
        let mut cs = needles(&["@QzSkip"]);
        cs[0].csharp = true;
        // 继承特性类（派生特性里常有重写的处理逻辑）算处理用法。
        assert!(
            score_content("public class CustomSkip : QzSkipAttribute { }", &cs)[0].handler > 0.0
        );
        // 限定名之间有空白的贴特性写法。
        assert_eq!(
            score_content("[Auth . QzSkipAttribute]", &cs)[0].handler,
            0.0
        );
        assert!(score_content("typeof(Auth . QzSkipAttribute)", &cs)[0].handler > 0.0);
    }

    #[test]
    fn annotation_is_data_driven_when_defined_in_scope() {
        assert!(defines("public @interface cestcignore {}", "cestcignore"));
        assert!(defines("annotation class cestcignore", "cestcignore"));
        assert!(!defines("class cestcignore {}", "cestcignore"));
        // 名称末尾必须是标识符边界：TaskLockGuard 的定义不是 TaskLock 的定义。
        assert!(!defines("public @interface tasklockguard {}", "tasklock"));
        assert!(!defines("annotation class tasklock_x", "tasklock"));
        assert!(!defines("@interface tasklock$1", "tasklock"));
        assert!(defines(
            "@interface tasklockguard {} @interface tasklock {}",
            "tasklock"
        ));
        assert!(defines("@interface tasklock", "tasklock"));
        let n = needles(&["CestcIgnore", "SM4"]);
        let jvm = AnnotationEvidence {
            jvm: true,
            ..AnnotationEvidence::default()
        };
        let none = AnnotationEvidence::default();
        let marked = mark_defined_annotations(&n, &[jvm, none]);
        assert!(marked[0].annotation && !marked[1].annotation);
        // 没有定义时保持原样。
        assert!(!mark_defined_annotations(&n, &[none, none])[0].annotation);
    }

    #[test]
    fn path_prior_demotes_docs_and_tests() {
        assert_eq!(path_prior("CLAUDE.md"), 0.5);
        assert_eq!(path_prior("src/test/java/AppTest.java"), 0.6);
        assert_eq!(path_prior("src/main/java/App.java"), 1.0);
    }
}
