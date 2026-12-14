//! 重排输入：把候选片段整理成发给重排模型的文档文本（单条凭据重排器与渠道池共用）。
//!
//! `RERANK_INPUT_MODE` 选择裁剪方式：
//! - `chars`（默认）：即 [`slim_hits`]——总字符预算按水位线均分，超额的候选只保留开头，与改动前逐位一致；
//! - `evidence`：文档总 token 预算（与 [`crate::estimate_tokens`] 同一口径）按水位线均分，单文档再夹在
//!   `[下限, 上限]` 之间。放得下的候选原样发送（与 `chars` 模式的文本相同）；超额的候选保留 `File:`/`Lines:` 头、
//!   片段开头的少量声明行（跳过导入行与文件头的许可证注释），再按查询线索在正文里的命中密度挑选证据窗口
//!   （命中行前后各若干行，预算有余时各窗口继续向两侧扩展），不相邻的片段之间插入一行 `...`；
//!   正文里没有任何线索时按 `RERANK_INPUT_FALLBACK` 取声明头（`head`，跳过导入行，默认）、声明头 + 结尾（`head_tail`）
//!   或原样开头（`prefix`，即 `chars` 模式的取法，只是额度按 token 算）。
//!
//! 两种模式都发送全部候选、每个都能被评分（历史实验：均分预算比顺序截断高约 3.8 / 4.7 分）。
//! 这里只决定发给模型的文本：返回给用户的 `SearchHit` 正文、`content_hash`、分数取整与排序都不经过这里。
//!
//! token 粗估的误差：代码与英文按 3 字符 1 token 计，Qwen 系分词器上代码实际约 3.5–4 字符 1 token（缩进空白合并得更多），
//! 所以估算偏高约 15–30%（宁高勿低）；中文按 1 字 1 token，实际略低。总预算只计文档：重排模型对每个（查询, 文档）对
//! 还要附加查询、指令与模板（每对约 60–120 token），这部分随候选数线性增长，不在预算内。

use std::borrow::Cow;
use std::collections::BTreeMap;

use oce_config::RerankSettings;
use oce_core::SearchHit;
use oce_intent::extract_ident_terms;

use crate::reranker::{document_text, per_document_cap, slim_hits};

/// 送给重排模型的文档怎么裁剪（`RERANK_INPUT_MODE`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RerankInputMode {
    /// 总字符预算按水位线均分，超额的候选只保留开头（默认，与此前一致）。
    #[default]
    Chars,
    /// 总 token 预算按水位线均分，超额的候选保留查询线索附近的证据窗口。
    Evidence,
}

/// `evidence` 模式下候选正文里没有任何查询线索时的裁剪（`RERANK_INPUT_FALLBACK`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum EvidenceFallback {
    /// 声明头：从开头按行取，跳过空行、导入行与文件头的许可证注释（Java 片段不再只剩 package / import），
    /// 最后一行放不下时取它的开头一段（默认）。
    #[default]
    Head,
    /// 声明头约 2/3 + 结尾约 1/3。
    HeadTail,
    /// 原样开头（与 `chars` 模式取法相同，只是额度按 token 算）：用来单独比较「证据窗口」本身的效果。
    Prefix,
}

impl EvidenceFallback {
    fn as_str(self) -> &'static str {
        match self {
            EvidenceFallback::Head => "head",
            EvidenceFallback::HeadTail => "head_tail",
            EvidenceFallback::Prefix => "prefix",
        }
    }
}

/// 重排输入的裁剪参数（`RERANK_INPUT_*`）。`chars` 模式的字符预算仍是各重排器配置里的 `char_budget`。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RerankInputConfig {
    pub mode: RerankInputMode,
    /// `evidence` 模式的文档总 token 预算（粗估）。
    pub token_budget: usize,
    /// 单文档 token 下限：候选数 × 下限超过总预算时下限优先（总量 ≤ 候选数 × 下限），保证每个候选都有可评分的内容。
    pub min_doc_tokens: usize,
    /// 单文档 token 上限：候选少时也不把单篇放大到超过它（下限大于上限时按上限）。
    pub max_doc_tokens: usize,
    /// 证据窗口在命中行前后各保留的行数。
    pub window_lines: usize,
    pub fallback: EvidenceFallback,
}

impl Default for RerankInputConfig {
    fn default() -> Self {
        Self {
            mode: RerankInputMode::Chars,
            token_budget: 8_000,
            min_doc_tokens: 64,
            max_doc_tokens: 512,
            window_lines: 4,
            fallback: EvidenceFallback::Head,
        }
    }
}

/// `evidence` 算法的版本：改了取舍规则就换一个，缓存键随之不同。
const EVIDENCE_VERSION: &str = "evidence-v1";

impl RerankInputConfig {
    /// 取 [`RerankSettings`] 的 `input_*`（加载时已校验取值，这里对未知值按默认处理）。
    pub fn from_settings(settings: &RerankSettings) -> Self {
        Self {
            mode: if settings.input_mode.trim().eq_ignore_ascii_case("evidence") {
                RerankInputMode::Evidence
            } else {
                RerankInputMode::Chars
            },
            token_budget: settings.input_token_budget,
            min_doc_tokens: settings.input_min_doc_tokens,
            max_doc_tokens: settings.input_max_doc_tokens,
            window_lines: settings.input_window_lines,
            fallback: [EvidenceFallback::HeadTail, EvidenceFallback::Prefix]
                .into_iter()
                .find(|f| {
                    settings
                        .input_fallback
                        .trim()
                        .eq_ignore_ascii_case(f.as_str())
                })
                .unwrap_or_default(),
        }
    }

    /// 缓存键里的裁剪标识：同一查询、同一批候选在不同裁剪下送给模型的文本不同，分数不能混用。
    pub(crate) fn cache_tag(&self, char_budget: usize) -> String {
        match self.mode {
            RerankInputMode::Chars => format!("chars:{char_budget}"),
            RerankInputMode::Evidence => format!(
                "{EVIDENCE_VERSION}:{}:{}:{}:{}:{}",
                self.token_budget,
                self.min_doc_tokens,
                self.max_doc_tokens,
                self.window_lines,
                self.fallback.as_str()
            ),
        }
    }
}

/// 按配置生成发给重排模型的文档文本，返回 (文档文本, 对应的原始下标)。
/// 远端 `results[].index` 相对【发送列表】，调用方必须经下标映射回原 hit。
pub(crate) fn rerank_documents(
    query: &str,
    hits: &[SearchHit],
    char_budget: usize,
    input: &RerankInputConfig,
) -> (Vec<String>, Vec<usize>) {
    match input.mode {
        RerankInputMode::Chars => slim_hits(hits, char_budget),
        RerankInputMode::Evidence => {
            let documents = evidence_documents(query, hits, input);
            let keep = (0..documents.len()).collect();
            (documents, keep)
        }
    }
}

/// 文档输入量 `(字符数, token 粗估)`：每篇各自估算后相加（口径同检索分段观测）。
pub(crate) fn documents_cost(documents: &[String]) -> (usize, usize) {
    documents.iter().fold((0, 0), |(chars, tokens), doc| {
        let cost = Cost::of(doc);
        (chars + cost.chars, tokens + cost.tokens())
    })
}

// ---------------------------------------------------------------------------
// 预算
// ---------------------------------------------------------------------------

/// 文本量（字符数、其中中日韩字符数），用来按 `estimate_tokens` 的公式精确估算拼接后的文本。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Cost {
    chars: usize,
    cjk: usize,
}

/// 换行符。
const NEWLINE: Cost = Cost { chars: 1, cjk: 0 };
/// 省略标记：独占一行（另计换行），或贴在被截断的长行两端。
const MARKER: &str = "...";
const MARKER_LINE: Cost = Cost {
    chars: MARKER.len() + 1,
    cjk: 0,
};
const MARKER_INLINE: Cost = Cost {
    chars: MARKER.len(),
    cjk: 0,
};

fn is_cjk(ch: char) -> bool {
    ('\u{4e00}'..='\u{9fff}').contains(&ch) || ('\u{3040}'..='\u{30ff}').contains(&ch)
}

impl Cost {
    fn of(text: &str) -> Self {
        text.chars()
            .fold(Self::default(), |cost, ch| cost.plus(Self::of_char(ch)))
    }

    fn of_char(ch: char) -> Self {
        Self {
            chars: 1,
            cjk: usize::from(is_cjk(ch)),
        }
    }

    fn plus(self, other: Self) -> Self {
        Self {
            chars: self.chars + other.chars,
            cjk: self.cjk + other.cjk,
        }
    }

    /// 与 `estimate_tokens` 同一公式：中日韩字符 1 字 1 token，其余 3 字符 1 token，再加 1。
    fn tokens(self) -> usize {
        self.cjk + (self.chars - self.cjk) / 3 + 1
    }
}

/// 每个候选的 token 额度：先按单文档上限封顶，再按水位线均分总预算；额度不低于下限、也不超过候选本身
/// （放得下的候选原样发送）。候选数 × 下限超过总预算时下限优先，总量 ≤ 候选数 × 下限。
fn allotments(full: &[usize], input: &RerankInputConfig) -> Vec<usize> {
    let max_doc = input.max_doc_tokens.max(1);
    let floor = input.min_doc_tokens.min(max_doc);
    let capped: Vec<usize> = full.iter().map(|&t| t.min(max_doc)).collect();
    let level = per_document_cap(&capped, input.token_budget).max(floor);
    capped.iter().map(|&t| t.min(level)).collect()
}

fn evidence_documents(query: &str, hits: &[SearchHit], input: &RerankInputConfig) -> Vec<String> {
    let texts: Vec<String> = hits.iter().map(document_text).collect();
    let full: Vec<usize> = texts.iter().map(|t| Cost::of(t).tokens()).collect();
    let allot = allotments(&full, input);
    if allot.iter().zip(&full).all(|(a, f)| a >= f) {
        return texts;
    }
    // ASCII 小写与原文逐字节对齐：在小写串里找到的偏移可以直接切原文。
    let lowered: Vec<String> = hits
        .iter()
        .map(|h| h.content.to_ascii_lowercase())
        .collect();
    let terms = QueryTerms::new(query, hits, &lowered);
    texts
        .into_iter()
        .enumerate()
        .map(|(i, text)| {
            if allot[i] >= full[i] {
                text
            } else {
                trim_document(&hits[i], &lowered[i], &terms, allot[i], input)
            }
        })
        .collect()
}

// ---------------------------------------------------------------------------
// 查询线索
// ---------------------------------------------------------------------------

/// 线索种类，决定基础权重与匹配方式。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TermKind {
    /// 代码线索：`extract_ident_terms` 的强线索（驼峰、snake_case、字母数字混写、`@注解`、反引号、限定名及其各段），
    /// 大小写不敏感的子串匹配（与标识符召回通道一致：`SM4` 命中 `SM4Utils`）。
    Code,
    /// 弱线索：中文问句里首字母大写的库名（`Feign`、`Camunda`）。
    Library,
    /// 其余英文词（去掉停用词与扩展名），只认词首处的出现（`user` 命中 `getUserName`，不命中 `superuser`）。
    Word,
    /// 中文二元组（去掉疑问词、虚词与泛化词），匹配注释、字符串与界面文案。
    Cjk,
}

impl TermKind {
    fn base_weight(self) -> f64 {
        match self {
            TermKind::Code => 3.0,
            TermKind::Library => 1.5,
            TermKind::Word => 1.0,
            TermKind::Cjk => 0.5,
        }
    }
}

/// 至多取多少条线索（每行用一个 `u64` 位图记录命中了哪些线索）。
const MAX_TERMS: usize = 64;
const MAX_WORDS: usize = 16;
const MAX_CJK_TERMS: usize = 24;
const MIN_WORD_LEN: usize = 3;
/// 线索出现在「像定义的行」（行尾是 `{` 或 `:`）时的加权：只放得下一个窗口时优先给定义而不是调用处。
const DEFINITION_BONUS: f64 = 1.5;

/// 普通英文词的停用词：疑问词与虚词、提问里的泛化说法、到处都有的关键字、文件扩展名。
const STOPWORDS: &[&str] = &[
    "the",
    "and",
    "for",
    "with",
    "how",
    "does",
    "did",
    "what",
    "where",
    "which",
    "when",
    "who",
    "why",
    "are",
    "was",
    "were",
    "this",
    "that",
    "these",
    "those",
    "from",
    "into",
    "onto",
    "about",
    "there",
    "their",
    "them",
    "they",
    "then",
    "than",
    "have",
    "has",
    "had",
    "can",
    "could",
    "should",
    "would",
    "will",
    "shall",
    "may",
    "might",
    "must",
    "not",
    "but",
    "all",
    "any",
    "each",
    "its",
    "you",
    "your",
    "our",
    "out",
    "over",
    "under",
    "after",
    "before",
    "while",
    "during",
    "within",
    "without",
    "also",
    "only",
    "just",
    "like",
    "via",
    "other",
    "some",
    "such",
    "same",
    "both",
    "between",
    "here",
    "been",
    "being",
    "use",
    "used",
    "uses",
    "using",
    "get",
    "set",
    "make",
    "made",
    "work",
    "works",
    "happen",
    "happens",
    "code",
    "file",
    "files",
    "function",
    "functions",
    "method",
    "methods",
    "class",
    "classes",
    "implement",
    "implements",
    "implemented",
    "implementation",
    "logic",
    "find",
    "show",
    "call",
    "calls",
    "called",
    "define",
    "defined",
    "definition",
    "located",
    "location",
    "handle",
    "handled",
    "handles",
    "handling",
    "return",
    "returns",
    "value",
    "values",
    "type",
    "types",
    "public",
    "private",
    "protected",
    "static",
    "void",
    "new",
    "const",
    "let",
    "var",
    "def",
    "self",
    "import",
    "export",
    "default",
    "true",
    "false",
    "null",
    "none",
    "string",
    "java",
    "py",
    "ts",
    "tsx",
    "js",
    "jsx",
    "vue",
    "json",
    "yaml",
    "yml",
    "xml",
    "toml",
    "sql",
    "html",
    "css",
    "scss",
    "less",
    "cpp",
    "hpp",
    "txt",
    "properties",
    "gradle",
    "lock",
];

/// 不参与中文二元组的虚词与疑问字。
const CJK_STOP_CHARS: &[char] = &[
    '的', '了', '吗', '呢', '么', '哪', '怎', '什', '何', '吧', '啊', '呀', '嘛', '是',
];

/// 提问里的泛化二元组：在代码注释里到处都有，不能当证据。
const CJK_STOP_BIGRAMS: &[&str] = &[
    "如何", "怎样", "在哪", "为何", "实现", "代码", "文件", "方法", "函数", "逻辑", "功能", "定义",
    "位置", "相关", "使用", "支持", "进行", "可以", "需要", "一下", "具体", "主要", "通过", "这个",
    "那个", "这些", "那些", "以及", "还是", "或者", "并且", "时候", "地方", "问题", "处理", "调用",
    "如果", "其中", "一个", "里面", "过程", "流程", "机制", "作用", "有关", "关于", "对应", "负责",
    "用于", "用来", "会被", "被调", "现在",
];

fn is_stopword(word: &str) -> bool {
    STOPWORDS.contains(&word)
}

fn is_han(ch: char) -> bool {
    ('\u{4e00}'..='\u{9fff}').contains(&ch)
}

/// 从查询里取线索（小写），保持出现顺序、去重：代码线索 → 普通英文词 → 中文二元组。
fn extract_terms(query: &str) -> Vec<(String, TermKind)> {
    fn push(out: &mut Vec<(String, TermKind)>, needle: String, kind: TermKind) -> bool {
        if out.len() >= MAX_TERMS || needle.is_empty() || out.iter().any(|(n, _)| *n == needle) {
            return false;
        }
        out.push((needle, kind));
        true
    }
    let mut out: Vec<(String, TermKind)> = Vec::new();
    for term in extract_ident_terms(query) {
        let kind = if term.weak {
            TermKind::Library
        } else {
            TermKind::Code
        };
        let bare = term.text.trim_start_matches('@');
        push(&mut out, bare.to_ascii_lowercase(), kind);
        // 限定名（`UserService.getUserById`）：定义处只出现末段，各段也单独作为线索。
        if bare.contains('.') {
            for segment in bare.split('.') {
                let segment = segment.to_ascii_lowercase();
                if segment.len() >= MIN_WORD_LEN && !is_stopword(&segment) {
                    push(&mut out, segment, kind);
                }
            }
        }
    }
    let mut words = 0;
    for word in query.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_')) {
        if words >= MAX_WORDS {
            break;
        }
        let lower = word.to_ascii_lowercase();
        let usable = lower.len() >= MIN_WORD_LEN
            && lower.bytes().any(|b| b.is_ascii_alphabetic())
            && !is_stopword(&lower);
        if usable && push(&mut out, lower, TermKind::Word) {
            words += 1;
        }
    }
    let chars: Vec<char> = query.chars().collect();
    let mut cjk = 0;
    for pair in chars.windows(2) {
        if cjk >= MAX_CJK_TERMS {
            break;
        }
        if !(is_han(pair[0]) && is_han(pair[1])) || pair.iter().any(|c| CJK_STOP_CHARS.contains(c))
        {
            continue;
        }
        let bigram: String = pair.iter().collect();
        if !CJK_STOP_BIGRAMS.contains(&bigram.as_str()) && push(&mut out, bigram, TermKind::Cjk) {
            cjk += 1;
        }
    }
    out
}

/// `at` 处是不是一个词的开头：前一字节不是 ASCII 字母数字，或是驼峰边界（小写 / 数字后接大写）。
fn word_start(bytes: &[u8], at: usize) -> bool {
    let Some(&prev) = at.checked_sub(1).and_then(|p| bytes.get(p)) else {
        return true;
    };
    let current = bytes.get(at).copied().unwrap_or(0);
    !prev.is_ascii_alphanumeric()
        || ((prev.is_ascii_lowercase() || prev.is_ascii_digit()) && current.is_ascii_uppercase())
}

struct Term {
    needle: String,
    kind: TermKind,
    weight: f64,
}

impl Term {
    /// 从字节偏移 `from` 起的下一个有效出现位置。`lower` 是 `text` 的 ASCII 小写，二者逐字节对齐。
    fn find_from(&self, text: &str, lower: &str, mut from: usize) -> Option<usize> {
        loop {
            let at = from + lower.get(from..)?.find(&self.needle)?;
            if self.kind != TermKind::Word || word_start(text.as_bytes(), at) {
                return Some(at);
            }
            // 普通英文词全是 ASCII：跳过一个字节仍在字符边界上。
            from = at + 1;
        }
    }
}

/// 查询线索及其权重：基础权重 × ln(1 + 候选数 / 含该线索的候选数)——几乎每个候选都有的词（项目名、通用词）
/// 区分不出证据位置，只在少数候选里出现的词权重高。
struct QueryTerms {
    terms: Vec<Term>,
}

/// 一行的命中：线索权重之和（同一线索在一行里只算一次），以及最重线索第一次出现的字节偏移（相对整段正文）。
#[derive(Debug, Clone, Copy, Default)]
struct LineHit {
    score: f64,
    anchor: Option<usize>,
}

impl QueryTerms {
    fn new(query: &str, hits: &[SearchHit], lowered: &[String]) -> Self {
        let count = hits.len() as f64;
        let mut terms: Vec<Term> = extract_terms(query)
            .into_iter()
            .map(|(needle, kind)| Term {
                needle,
                kind,
                weight: 0.0,
            })
            .collect();
        for term in &mut terms {
            let df = hits
                .iter()
                .zip(lowered)
                .filter(|(hit, lower)| term.find_from(&hit.content, lower, 0).is_some())
                .count();
            if df > 0 {
                term.weight = term.kind.base_weight() * (1.0 + count / df as f64).ln();
            }
        }
        terms.retain(|t| t.weight > 0.0);
        Self { terms }
    }

    fn line_hits(&self, content: &str, lower: &str, lines: &[LineSpan]) -> Vec<LineHit> {
        let mut hits = vec![LineHit::default(); lines.len()];
        let mut seen = vec![0u64; lines.len()];
        let mut strongest = vec![0.0f64; lines.len()];
        for (k, term) in self.terms.iter().enumerate() {
            let bit = 1u64 << k;
            let mut from = 0;
            while let Some(at) = term.find_from(content, lower, from) {
                from = at + term.needle.len();
                let line = lines.partition_point(|l| l.start <= at).saturating_sub(1);
                if seen[line] & bit != 0 {
                    continue;
                }
                seen[line] |= bit;
                let mut weight = term.weight;
                if term.kind != TermKind::Cjk && definition_like(lines[line].text(content)) {
                    weight *= DEFINITION_BONUS;
                }
                hits[line].score += weight;
                if weight > strongest[line] {
                    strongest[line] = weight;
                    hits[line].anchor = Some(at);
                }
            }
        }
        hits
    }
}

/// 像定义的行：去掉行尾空白后以 `{` 或 `:`（不是 `::`）结尾——类、方法、函数、配置段的开头。
fn definition_like(line: &str) -> bool {
    let t = line.trim_end();
    t.ends_with('{') || (t.ends_with(':') && !t.ends_with("::"))
}

// ---------------------------------------------------------------------------
// 单文档裁剪
// ---------------------------------------------------------------------------

/// 有命中时，开头声明行最多占正文额度的 1/HEAD_SHARE_DIV。
const HEAD_SHARE_DIV: usize = 4;
/// 证据窗口最多几个；更多的命中靠窗口向两侧扩展覆盖。
const MAX_WINDOWS: usize = 3;

/// 正文里的一行：字节区间不含行尾的 `\r`（CRLF 归一成 `\n`），`cost` 含换行。
struct LineSpan {
    start: usize,
    end: usize,
    cost: Cost,
    blank: bool,
}

impl LineSpan {
    fn text<'a>(&self, content: &'a str) -> &'a str {
        &content[self.start..self.end]
    }
}

fn split_lines(content: &str) -> Vec<LineSpan> {
    let mut lines = Vec::new();
    let mut start = 0;
    for piece in content.split('\n') {
        let text = piece.strip_suffix('\r').unwrap_or(piece);
        lines.push(LineSpan {
            start,
            end: start + text.len(),
            cost: Cost::of(text).plus(NEWLINE),
            blank: text.trim().is_empty(),
        });
        start += piece.len() + 1;
    }
    lines
}

fn header_text(hit: &SearchHit) -> String {
    if hit.path.is_empty() {
        String::new()
    } else {
        format!(
            "File: {}\nLines: {}-{}\n\n",
            hit.path, hit.start_line, hit.end_line
        )
    }
}

/// 导入类的行：声明头里跳过它们（窗口仍可选中命中的导入行）。
fn is_import_line(trimmed: &str) -> bool {
    const PREFIXES: &[&str] = &[
        "import ",
        "import{",
        "package ",
        "using ",
        "#include",
        "#import",
        "use ",
        "extern crate ",
        "require ",
        "require_once",
    ];
    PREFIXES.iter().any(|p| trimmed.starts_with(p))
        || (trimmed.starts_with("from ") && trimmed.contains(" import "))
        || (trimmed.starts_with("export ") && trimmed.contains(" from "))
        || (["const ", "let ", "var "]
            .iter()
            .any(|p| trimmed.starts_with(p))
            && trimmed.contains("require("))
}

/// 片段开头的许可证注释到哪一行为止（不含）：首个非空行是 `/*`（不是 `/**` 文档注释）开头的块注释，
/// 或含 copyright / license 字样的连续 `//`、`#` 注释行。没有则为 0（文档注释与普通注释照常保留）。
fn license_end(content: &str, lines: &[LineSpan]) -> usize {
    let text = |i: usize| lines[i].text(content).trim();
    let Some(first) = (0..lines.len()).find(|&i| !lines[i].blank) else {
        return 0;
    };
    let head = text(first);
    if head.starts_with("/*") && !head.starts_with("/**") {
        return (first..lines.len())
            .find(|&i| text(i).contains("*/"))
            .map_or(0, |i| i + 1);
    }
    let line_comment = |t: &str| {
        t.starts_with("//")
            || (t.starts_with('#') && !t.starts_with("#!") && !t.starts_with("#include"))
    };
    if line_comment(head) {
        let end = (first..lines.len())
            .find(|&i| !lines[i].blank && !line_comment(text(i)))
            .unwrap_or(lines.len());
        let licensed = (first..end).any(|i| {
            let lower = text(i).to_ascii_lowercase();
            lower.contains("copyright") || lower.contains("license")
        });
        if licensed {
            return end;
        }
    }
    0
}

/// 一篇超额文档的取舍：选中哪些行（或某行的一段），以及按上界累计的估算量。
struct Selection<'a> {
    content: &'a str,
    lines: &'a [LineSpan],
    /// `nonblank_before[i]`：第 `i` 行之前的非空行数（长度 = 行数 + 1），判断两段之间是否省略了内容。
    nonblank_before: Vec<usize>,
    /// 选中的行；`Some((起, 止))` 表示只取该行的一段（字节偏移，相对整段正文）。
    chosen: BTreeMap<usize, Option<(usize, usize)>>,
    /// 头 + 已选各段（每段按带换行计）+ 省略标记：拼接后文本的估算上界，保证不超过额度。
    used: Cost,
    header_tokens: usize,
}

impl<'a> Selection<'a> {
    fn new(content: &'a str, lines: &'a [LineSpan], header: Cost) -> Self {
        let mut nonblank_before = Vec::with_capacity(lines.len() + 1);
        let mut count = 0;
        nonblank_before.push(0);
        for line in lines {
            count += usize::from(!line.blank);
            nonblank_before.push(count);
        }
        let mut selection = Self {
            content,
            lines,
            nonblank_before,
            chosen: BTreeMap::new(),
            used: header,
            header_tokens: header.tokens(),
        };
        // 什么都没选时正文就是一行 `...`。
        if selection.omitted(None, None) {
            selection.used = selection.used.plus(MARKER_LINE);
        }
        selection
    }

    /// `a`、`b` 两行之间（不含两端；`None` 为正文开头 / 结尾）是否有被省略的非空行。只隔着空行的两段直接相接。
    fn omitted(&self, a: Option<usize>, b: Option<usize>) -> bool {
        let from = a.map_or(0, |a| a + 1);
        let to = b.unwrap_or(self.lines.len());
        to > from && self.nonblank_before[to] > self.nonblank_before[from]
    }

    /// 选入第 `i` 行后省略标记行数的变化（-1、0 或 +1），以及加上 `piece` 后的估算量。
    fn cost_with(&self, i: usize, piece: Cost) -> Cost {
        let before = self.chosen.range(..i).next_back().map(|(&k, _)| k);
        let after = self.chosen.range(i + 1..).next().map(|(&k, _)| k);
        let delta = isize::from(self.omitted(before, Some(i)))
            + isize::from(self.omitted(Some(i), after))
            - isize::from(self.omitted(before, after));
        let mut cost = self.used.plus(piece);
        // 标记全是 ASCII，只影响字符数；delta 为 -1 时原来那个标记一定已计入 `used`，不会减成负数。
        cost.chars = cost
            .chars
            .saturating_add_signed(delta * MARKER_LINE.chars as isize);
        cost
    }

    /// 整行选入；超过 `limit` 时不选、返回 false。已选的行返回 true（窗口可以越过它们继续扩展）。
    fn add(&mut self, i: usize, limit: usize) -> bool {
        if self.chosen.contains_key(&i) {
            return true;
        }
        let next = self.cost_with(i, self.lines[i].cost);
        if next.tokens() > limit {
            return false;
        }
        self.chosen.insert(i, None);
        self.used = next;
        true
    }

    /// 整行放不下时只取一段：`anchor` 为 `None` 时取开头，否则以该字节偏移为中心向右、向左交替扩展；
    /// 被截掉的一侧贴上 `...`。按字符扩展，不会切开多字节字符。
    fn add_partial(&mut self, i: usize, anchor: Option<usize>, limit: usize) -> bool {
        if self.chosen.contains_key(&i) {
            return true;
        }
        let span = &self.lines[i];
        let text = span.text(self.content);
        let chars: Vec<(usize, char)> = text.char_indices().collect();
        let n = chars.len();
        let byte_at = |idx: usize| chars.get(idx).map_or(text.len(), |&(b, _)| b);
        let base = self.cost_with(i, NEWLINE);
        let total = |lo: usize, hi: usize, slice: Cost| {
            let mut cost = base.plus(slice);
            if lo > 0 {
                cost = cost.plus(MARKER_INLINE);
            }
            if hi < n {
                cost = cost.plus(MARKER_INLINE);
            }
            cost
        };
        let center = anchor.map_or(0, |a| {
            chars.partition_point(|&(b, _)| span.start + b < a).min(n)
        });
        let (mut lo, mut hi) = (center, center);
        let mut slice = Cost::default();
        let (mut right, mut left) = (true, anchor.is_some());
        while right || left {
            if right {
                match chars.get(hi) {
                    Some(&(_, ch))
                        if total(lo, hi + 1, slice.plus(Cost::of_char(ch))).tokens() <= limit =>
                    {
                        slice = slice.plus(Cost::of_char(ch));
                        hi += 1;
                    }
                    _ => right = false,
                }
            }
            if left {
                match lo.checked_sub(1).and_then(|p| chars.get(p)) {
                    Some(&(_, ch))
                        if total(lo - 1, hi, slice.plus(Cost::of_char(ch))).tokens() <= limit =>
                    {
                        slice = slice.plus(Cost::of_char(ch));
                        lo -= 1;
                    }
                    _ => left = false,
                }
            }
        }
        if hi == lo {
            return false;
        }
        self.used = total(lo, hi, slice);
        self.chosen.insert(
            i,
            Some((span.start + byte_at(lo), span.start + byte_at(hi))),
        );
        true
    }

    /// 开头的声明行：跳过空行、导入行与文件头的许可证注释，按顺序选到 `limit`（已选的行越过），
    /// 遇到放不下的行即停，`partial` 时取它的开头一段。返回是否因额度停下（false = 声明行都已选入）。
    fn add_declarations(&mut self, limit: usize, partial: bool) -> bool {
        for i in license_end(self.content, self.lines)..self.lines.len() {
            if self.lines[i].blank || is_import_line(self.lines[i].text(self.content).trim_start())
            {
                continue;
            }
            if !self.add(i, limit) {
                if partial {
                    self.add_partial(i, None, limit);
                }
                return true;
            }
        }
        false
    }

    /// 从开头往下按行选（已选的跳过），放不下即停；`partial` 时把放不下的那一行取开头一段。
    fn fill_from_top(&mut self, limit: usize, partial: bool) {
        for i in 0..self.lines.len() {
            if self.add(i, limit) {
                continue;
            }
            if partial {
                self.add_partial(i, None, limit);
            }
            break;
        }
    }

    /// 从最后一行往上按行选，遇到已选的行或放不下即停。
    fn fill_from_bottom(&mut self, limit: usize) {
        for i in (0..self.lines.len()).rev() {
            if self.chosen.contains_key(&i) || !self.add(i, limit) {
                break;
            }
        }
    }

    /// 证据窗口：每次取「以该命中行为中心、前后各 `radius` 行内尚未覆盖的命中分数之和」最大的命中行
    /// （同分取本行分数高的、再取靠前的），选入中心行与前后各 `radius` 行；至多 [`MAX_WINDOWS`] 个。
    /// 之后各窗口轮流向下、向上各扩一行直到额度用完。
    fn add_evidence(&mut self, hits: &[LineHit], radius: usize, limit: usize) {
        let n = self.lines.len();
        let mut covered = vec![false; n];
        let mut windows: Vec<(usize, usize)> = Vec::new();
        while windows.len() < MAX_WINDOWS {
            let density = |c: usize| -> f64 {
                (c.saturating_sub(radius)..=(c + radius).min(n - 1))
                    .filter(|&j| !covered[j])
                    .map(|j| hits[j].score)
                    .sum()
            };
            let best = (0..n)
                .filter(|&i| hits[i].score > 0.0 && !covered[i])
                .map(|i| (density(i), hits[i].score, i))
                .max_by(|a, b| {
                    a.0.total_cmp(&b.0)
                        .then(a.1.total_cmp(&b.1))
                        .then(b.2.cmp(&a.2))
                });
            let Some((_, _, center)) = best else {
                break;
            };
            if !self.add(center, limit) {
                // 命中行本身就放不下（压缩过的长行）：还没有任何窗口时截取命中处附近的一段。
                if windows.is_empty() && self.add_partial(center, hits[center].anchor, limit) {
                    windows.push((center, center));
                }
                break;
            }
            let (mut lo, mut hi) = (center, center);
            let (mut down, mut up) = (true, true);
            for d in 1..=radius {
                if down {
                    down = center + d < n && self.add(center + d, limit);
                    if down {
                        hi = center + d;
                    }
                }
                if up {
                    up = center >= d && self.add(center - d, limit);
                    if up {
                        lo = center - d;
                    }
                }
                if !down && !up {
                    break;
                }
            }
            covered[lo..=hi].iter_mut().for_each(|c| *c = true);
            windows.push((lo, hi));
        }
        self.grow(&mut windows, limit);
    }

    /// 各窗口轮流向下、向上各扩一行（越过已选的行，即与相邻片段合并），直到两侧都放不下或到头。
    fn grow(&mut self, windows: &mut [(usize, usize)], limit: usize) {
        let n = self.lines.len();
        let mut open = vec![(true, true); windows.len()];
        loop {
            let mut grew = false;
            for (window, (down, up)) in windows.iter_mut().zip(open.iter_mut()) {
                if *down {
                    let mut next = window.1 + 1;
                    while next < n && self.chosen.contains_key(&next) {
                        next += 1;
                    }
                    *down = next < n && self.add(next, limit);
                    if *down {
                        window.1 = next;
                        grew = true;
                    }
                }
                if *up {
                    let mut prev = window.0;
                    while prev > 0 && self.chosen.contains_key(&(prev - 1)) {
                        prev -= 1;
                    }
                    *up = prev > 0 && self.add(prev - 1, limit);
                    if *up {
                        window.0 = prev - 1;
                        grew = true;
                    }
                }
            }
            if !grew {
                break;
            }
        }
    }

    fn render(&self, header: &str) -> String {
        let mut pieces: Vec<Cow<'_, str>> = Vec::with_capacity(self.chosen.len() * 2 + 1);
        let mut previous = None;
        for (&i, part) in &self.chosen {
            if self.omitted(previous, Some(i)) {
                pieces.push(Cow::Borrowed(MARKER));
            }
            let span = &self.lines[i];
            pieces.push(match *part {
                None => Cow::Borrowed(span.text(self.content)),
                Some((start, end)) => Cow::Owned(format!(
                    "{}{}{}",
                    if start > span.start { MARKER } else { "" },
                    &self.content[start..end],
                    if end < span.end { MARKER } else { "" },
                )),
            });
            previous = Some(i);
        }
        if self.omitted(previous, None) {
            pieces.push(Cow::Borrowed(MARKER));
        }
        let mut out =
            String::with_capacity(header.len() + pieces.iter().map(|p| p.len() + 1).sum::<usize>());
        out.push_str(header);
        for (k, piece) in pieces.iter().enumerate() {
            if k > 0 {
                out.push('\n');
            }
            out.push_str(piece);
        }
        out
    }
}

/// 把一篇超额候选裁到 `allot` token 以内（路径与行号头必留；头本身超额时只剩头和一行 `...`）。
///
/// - 正文里有查询线索：开头声明行（≤ 正文额度的 1/4）→ 证据窗口 → 窗口向两侧扩展用完余量；
/// - 没有线索：`head` 取声明头（放不下的那一行取开头一段；声明行都放下了再从开头补导入行等）；
///   `head_tail` 先取声明头约 2/3、再从结尾往上取，余量回到声明头继续；`prefix` 原样从开头按行取。
fn trim_document(
    hit: &SearchHit,
    lower: &str,
    terms: &QueryTerms,
    allot: usize,
    input: &RerankInputConfig,
) -> String {
    let header = header_text(hit);
    let lines = split_lines(&hit.content);
    let line_hits = terms.line_hits(&hit.content, lower, &lines);
    let mut selection = Selection::new(&hit.content, &lines, Cost::of(&header));
    let body = allot.saturating_sub(selection.header_tokens);
    if line_hits.iter().any(|h| h.score > 0.0) {
        selection.add_declarations(selection.header_tokens + body / HEAD_SHARE_DIV, false);
        selection.add_evidence(&line_hits, input.window_lines, allot);
    } else {
        match input.fallback {
            EvidenceFallback::Head => {
                if !selection.add_declarations(allot, true) {
                    selection.fill_from_top(allot, true);
                }
            }
            EvidenceFallback::HeadTail => {
                selection.add_declarations(selection.header_tokens + body * 2 / 3, false);
                selection.fill_from_bottom(allot);
                if !selection.add_declarations(allot, true) {
                    selection.fill_from_top(allot, true);
                }
            }
            EvidenceFallback::Prefix => selection.fill_from_top(allot, true),
        }
    }
    if selection.chosen.is_empty() {
        selection.fill_from_top(allot, true);
    }
    selection.render(&header)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::estimate_tokens;

    fn hit(path: &str, content: &str) -> SearchHit {
        SearchHit {
            blob_name: format!("blob-{path}"),
            path: path.into(),
            content: content.into(),
            score: 0.5,
            content_hash: format!("hash-{path}"),
            start_line: 1,
            end_line: content.lines().count().max(1) as u32,
        }
    }

    fn evidence(max_doc_tokens: usize) -> RerankInputConfig {
        RerankInputConfig {
            mode: RerankInputMode::Evidence,
            max_doc_tokens,
            min_doc_tokens: 16,
            ..RerankInputConfig::default()
        }
    }

    fn tokens(text: &str) -> usize {
        usize::try_from(estimate_tokens(text)).unwrap()
    }

    fn documents(query: &str, hits: &[SearchHit], input: &RerankInputConfig) -> Vec<String> {
        let (docs, keep) = rerank_documents(query, hits, 32_000, input);
        // 每个候选都发送、下标一一对应。
        assert_eq!(keep, (0..hits.len()).collect::<Vec<_>>());
        docs
    }

    /// 前半段是导入、字段与十几个无关方法，`checkPassword` 在类的后半段。
    fn java_service() -> String {
        let mut s = String::from("package com.example.system.service.impl;\n\n");
        for name in [
            "java.util.List",
            "java.util.Map",
            "java.util.concurrent.TimeUnit",
            "org.springframework.beans.factory.annotation.Autowired",
            "org.springframework.stereotype.Service",
            "com.example.common.core.redis.RedisCache",
            "com.example.system.domain.SysUser",
            "com.example.system.mapper.SysUserMapper",
        ] {
            s += &format!("import {name};\n");
        }
        s += "\n/**\n * 用户 业务层处理\n */\n@Service\n";
        s += "public class SysUserServiceImpl implements ISysUserService {\n";
        s += "    @Autowired\n    private SysUserMapper userMapper;\n\n";
        s += "    @Autowired\n    private RedisCache redisCache;\n\n";
        for k in 0..12 {
            s += &format!(
                "    public List<SysUser> selectUserList{k}(SysUser user) {{\n        // 查询第 {k} 类用户\n        return userMapper.selectUserList(user);\n    }}\n\n"
            );
        }
        s += "    public void checkPassword(SysUser user, String password) {\n";
        s += "        Integer retryCount = redisCache.getCacheObject(getCacheKey(user.getUserName()));\n";
        s += "        if (retryCount != null && retryCount >= maxRetryCount) {\n";
        s += "            throw new UserPasswordRetryLimitExceedException(maxRetryCount, lockTime);\n";
        s += "        }\n";
        s += "        if (!matches(user, password)) {\n";
        s += "            redisCache.setCacheObject(getCacheKey(user.getUserName()), retryCount + 1, lockTime, TimeUnit.MINUTES);\n";
        s += "            throw new UserPasswordNotMatchException();\n";
        s += "        }\n";
        s += "    }\n}\n";
        s
    }

    const JAVA_PATH: &str =
        "ruoyi-system/src/main/java/com/example/system/service/impl/SysUserServiceImpl.java";

    #[test]
    fn cost_matches_estimate_tokens() {
        let long = "x".repeat(1000);
        for text in [
            "",
            "abc",
            "fn main() {}\n",
            "用户密码 SM4 加密",
            "カタカナ ひらがな",
            "😀 emoji 与中文混排\r\n",
            long.as_str(),
        ] {
            assert_eq!(Cost::of(text).tokens(), tokens(text), "{text:?}");
        }
    }

    #[test]
    fn chars_mode_is_the_previous_slimming() {
        let hits = vec![
            hit("a.rs", &"x".repeat(10)),
            hit("b.rs", &"y".repeat(100)),
            hit("c.rs", "z"),
        ];
        for budget in [0, 20, 60, 100, 32_000] {
            assert_eq!(
                rerank_documents("q", &hits, budget, &RerankInputConfig::default()),
                slim_hits(&hits, budget),
                "budget {budget}"
            );
        }
    }

    #[test]
    fn settings_map_to_input_config() {
        let defaults = RerankSettings::default();
        assert_eq!(
            RerankInputConfig::from_settings(&defaults),
            RerankInputConfig::default()
        );
        let settings = RerankSettings {
            input_mode: "evidence".into(),
            input_token_budget: 6_000,
            input_min_doc_tokens: 96,
            input_max_doc_tokens: 256,
            input_window_lines: 6,
            input_fallback: "head_tail".into(),
            ..defaults
        };
        assert_eq!(
            RerankInputConfig::from_settings(&settings),
            RerankInputConfig {
                mode: RerankInputMode::Evidence,
                token_budget: 6_000,
                min_doc_tokens: 96,
                max_doc_tokens: 256,
                window_lines: 6,
                fallback: EvidenceFallback::HeadTail,
            }
        );
        let prefix = RerankSettings {
            input_fallback: "prefix".into(),
            ..settings
        };
        assert_eq!(
            RerankInputConfig::from_settings(&prefix).fallback,
            EvidenceFallback::Prefix
        );
    }

    #[test]
    fn cache_tag_distinguishes_mode_and_parameters() {
        let chars = RerankInputConfig::default();
        assert_eq!(chars.cache_tag(32_000), "chars:32000");
        assert_ne!(chars.cache_tag(32_000), chars.cache_tag(24_000));
        let base = evidence(512);
        let variants = [
            RerankInputConfig {
                token_budget: 6_000,
                ..base.clone()
            },
            RerankInputConfig {
                min_doc_tokens: 32,
                ..base.clone()
            },
            RerankInputConfig {
                max_doc_tokens: 256,
                ..base.clone()
            },
            RerankInputConfig {
                window_lines: 2,
                ..base.clone()
            },
            RerankInputConfig {
                fallback: EvidenceFallback::HeadTail,
                ..base.clone()
            },
            RerankInputConfig {
                fallback: EvidenceFallback::Prefix,
                ..base.clone()
            },
        ];
        let tag = base.cache_tag(32_000);
        assert!(tag.starts_with(EVIDENCE_VERSION));
        // evidence 模式不受 chars 预算影响，但任一 evidence 参数都会换键。
        assert_eq!(tag, base.cache_tag(1_000));
        for v in &variants {
            assert_ne!(v.cache_tag(32_000), tag, "{v:?}");
        }
    }

    #[test]
    fn query_terms_cover_identifiers_words_and_chinese() {
        assert_eq!(
            extract_terms("SM4 和 BCrypt 的实现在哪里"),
            [
                ("sm4".to_owned(), TermKind::Code),
                ("bcrypt".to_owned(), TermKind::Code)
            ]
        );
        // 限定名的各段单独作为线索；`@注解` 去掉 `@`。
        let terms = extract_terms("UserService.getUserById 和 @CestcIgnore 在哪里");
        let needles: Vec<&str> = terms.iter().map(|(n, _)| n.as_str()).collect();
        assert!(needles.contains(&"getuserbyid") && needles.contains(&"userservice"));
        assert!(needles.contains(&"cestcignore"), "{needles:?}");
        // 英文问句：停用词与泛化词去掉，其余是普通词。
        assert_eq!(
            extract_terms("How does Flask handle the teardown of app context?"),
            ["flask", "teardown", "app", "context"]
                .map(|w| (w.to_owned(), TermKind::Word))
                .to_vec()
        );
        // 中文二元组：疑问词、虚词、泛化词去掉。
        let terms = extract_terms("用户密码错误次数怎么限制");
        let needles: Vec<&str> = terms.iter().map(|(n, _)| n.as_str()).collect();
        assert_eq!(
            needles,
            [
                "用户", "户密", "密码", "码错", "错误", "误次", "次数", "限制"
            ]
        );
        assert!(extract_terms("如何实现，在哪里？").is_empty());
        // 弱线索（中文问句里的库名）。
        assert_eq!(
            extract_terms("Feign 调用")[0],
            ("feign".to_owned(), TermKind::Library)
        );
    }

    #[test]
    fn word_terms_match_only_at_word_starts() {
        let term = Term {
            needle: "user".into(),
            kind: TermKind::Word,
            weight: 1.0,
        };
        let find = |text: &str| term.find_from(text, &text.to_ascii_lowercase(), 0);
        assert_eq!(find("superuser = getUserName()"), Some(15));
        assert_eq!(find("superuser"), None);
        assert_eq!(find("load_user"), Some(5));
        assert_eq!(find("中文user"), Some(6));
        let code = Term {
            kind: TermKind::Code,
            ..term
        };
        assert_eq!(code.find_from("superuser", "superuser", 0), Some(5));
    }

    #[test]
    fn short_candidates_are_sent_unchanged() {
        let hits = vec![
            hit("a.py", "def f():\n    pass\n"),
            hit("b.py", "x = 1\r\ny = 2\r\n"),
            hit("", "no path"),
        ];
        let docs = documents("f", &hits, &evidence(512));
        let expected: Vec<String> = hits.iter().map(document_text).collect();
        assert_eq!(docs, expected);
        // 有超额的候选时，放得下的候选仍原样发送（含 CRLF）。
        let mut mixed = hits.clone();
        mixed.push(hit(JAVA_PATH, &java_service()));
        let docs = documents("checkPassword", &mixed, &evidence(200));
        assert_eq!(docs[..3], expected[..]);
        assert_ne!(docs[3], document_text(&mixed[3]));
    }

    #[test]
    fn java_method_in_the_second_half_is_kept() {
        let java = java_service();
        let hits = vec![hit(JAVA_PATH, &java)];
        let query = "checkPassword 里密码错误次数超过限制怎么处理";
        let doc = &documents(query, &hits, &evidence(260))[0];
        assert!(tokens(doc) <= 260, "{}", tokens(doc));
        assert!(tokens(doc) >= 200, "预算应基本用满: {}", tokens(doc));
        let header = format!("File: {JAVA_PATH}\nLines: 1-{}\n\n", hits[0].end_line);
        assert!(doc.starts_with(&header), "{doc}");
        // 声明头：跳过 package / import，保留类注释与类声明。
        assert!(doc.contains(" * 用户 业务层处理"), "{doc}");
        assert!(doc.contains("public class SysUserServiceImpl implements ISysUserService {"));
        assert!(!doc.contains("import java.util.List;"), "{doc}");
        // 证据窗口：命中的方法签名与其后的方法体。
        assert!(doc.contains("    public void checkPassword(SysUser user, String password) {"));
        assert!(doc.contains("retryCount >= maxRetryCount"), "{doc}");
        assert!(doc.contains("\n...\n"), "{doc}");
        // 同样的额度下，按开头截断看不到这个方法。
        let (prefix, _) = slim_hits(&hits, doc.chars().count());
        assert!(!prefix[0].contains("checkPassword"));
    }

    #[test]
    fn vue_handler_in_script_beats_long_template() {
        let mut vue = String::from(
            "<template>\n  <div class=\"app-container\">\n    <el-form ref=\"form\" :model=\"form\" :rules=\"rules\" label-width=\"80px\">\n",
        );
        for k in 0..40 {
            vue += &format!(
                "      <el-form-item label=\"字段{k}\" prop=\"field{k}\"><el-input v-model=\"form.field{k}\" placeholder=\"请输入字段{k}\" /></el-form-item>\n"
            );
        }
        vue += "    </el-form>\n    <el-button type=\"primary\" @click=\"handleSubmit\">确 定</el-button>\n  </div>\n</template>\n\n";
        vue += "<script>\nimport { addUser, updateUser } from \"@/api/system/user\";\n\nexport default {\n  name: \"UserForm\",\n";
        vue += "  data() {\n    return { form: {}, rules: {} };\n  },\n  methods: {\n    /** 提交按钮 */\n    handleSubmit() {\n";
        vue += "      this.$refs[\"form\"].validate(valid => {\n        if (valid) {\n          updateUser(this.form).then(() => {\n";
        vue += "            this.$modal.msgSuccess(\"修改成功\");\n          });\n        }\n      });\n    }\n  }\n};\n</script>\n";
        let hits = vec![hit("src/views/system/user/form.vue", &vue)];
        let doc = &documents("handleSubmit 提交时如何校验表单", &hits, &evidence(300))[0];
        assert!(tokens(doc) <= 300);
        assert!(doc.contains("<template>"), "{doc}");
        assert!(doc.contains("    handleSubmit() {"), "{doc}");
        assert!(
            doc.contains("this.$refs[\"form\"].validate(valid => {"),
            "{doc}"
        );
        assert!(!doc.contains("field20"), "模板中段应省略: {doc}");
        let (prefix, _) = slim_hits(&hits, doc.chars().count());
        assert!(!prefix[0].contains("handleSubmit() {"));
    }

    #[test]
    fn multiple_targets_get_separate_windows() {
        let filler = |from: usize, to: usize| -> String {
            (from..to)
                .map(|k| {
                    format!(
                        "    public static int helper{k}(int x) {{\n        return x + {k};\n    }}\n\n"
                    )
                })
                .collect()
        };
        let mut java = String::from("public class PasswordEncoders {\n");
        java += &filler(0, 20);
        java += "    public static String encryptSm4(String plain) {\n        return Sm4Utils.encrypt(KEY, plain);\n    }\n\n";
        java += &filler(20, 40);
        java += "    public static String hashBCrypt(String raw) {\n        return BCrypt.hashpw(raw, BCrypt.gensalt());\n    }\n\n";
        java += &filler(40, 50);
        java += "}\n";
        let hits = vec![hit("PasswordEncoders.java", &java)];
        let doc = &documents("SM4 和 BCrypt 的实现在哪里", &hits, &evidence(240))[0];
        assert!(tokens(doc) <= 240);
        let sm4 = doc.find("encryptSm4(String plain) {").expect(doc);
        let bcrypt = doc.find("hashBCrypt(String raw) {").expect(doc);
        assert!(doc.contains("Sm4Utils.encrypt(KEY, plain);"));
        assert!(doc.contains("BCrypt.hashpw(raw, BCrypt.gensalt());"));
        assert!(
            sm4 < bcrypt && doc[sm4..bcrypt].contains("\n...\n"),
            "{doc}"
        );
        assert!(
            !doc.contains("helper30"),
            "两个窗口之间的无关方法应省略: {doc}"
        );
    }

    #[test]
    fn no_hits_fall_back_to_declarations_prefix_or_head_and_tail() {
        let java = java_service();
        let hits = vec![hit(JAVA_PATH, &java)];
        let query = "消息队列的消费位点怎么提交";
        let header = format!("File: {JAVA_PATH}\nLines: 1-{}\n\n", hits[0].end_line);

        // head（默认）：声明头跳过 package / import 与空行，最后一行放不下时截取其开头。
        let doc = &documents(query, &hits, &evidence(200))[0];
        assert!(tokens(doc) <= 200 && tokens(doc) >= 198, "{}", tokens(doc));
        let body = doc.strip_prefix(&header).expect(doc);
        assert!(
            body.starts_with(
                "...\n/**\n * 用户 业务层处理\n */\n@Service\npublic class SysUserServiceImpl implements ISysUserService {\n    @Autowired\n    private SysUserMapper userMapper;\n    @Autowired\n"
            ),
            "{body}"
        );
        assert!(body.ends_with("\n..."), "{body}");
        assert!(
            !body.contains("import ") && !body.contains("package "),
            "{body}"
        );

        // prefix：原样开头（含 package 与 import），即 chars 模式的取法。
        let prefix = RerankInputConfig {
            fallback: EvidenceFallback::Prefix,
            ..evidence(200)
        };
        let doc = &documents(query, &hits, &prefix)[0];
        assert!(tokens(doc) <= 200 && tokens(doc) >= 198, "{}", tokens(doc));
        let body = doc
            .strip_prefix(&header)
            .and_then(|b| b.strip_suffix("\n..."))
            .expect(doc);
        let body = body.strip_suffix(MARKER).unwrap_or(body);
        assert!(java.starts_with(body), "{body}");
        assert!(
            body.starts_with("package com.example.system.service.impl;\n\nimport java.util.List;")
        );

        // head_tail：声明头 + 结尾。
        let head_tail = RerankInputConfig {
            fallback: EvidenceFallback::HeadTail,
            ..evidence(200)
        };
        let doc = &documents(query, &hits, &head_tail)[0];
        assert!(tokens(doc) <= 200);
        assert!(doc.starts_with(&format!("{header}...\n/**\n")), "{doc}");
        assert!(
            doc.contains("throw new UserPasswordNotMatchException();"),
            "{doc}"
        );
        assert!(doc.ends_with("    }\n}\n"), "{doc}");
        let tail = doc
            .find("throw new UserPasswordNotMatchException();")
            .expect(doc);
        assert!(doc[..tail].contains("\n...\n"));
        assert!(!doc.contains("import "), "{doc}");
    }

    #[test]
    fn crlf_content_is_trimmed_like_lf() {
        let java = java_service();
        let crlf = java.replace('\n', "\r\n");
        let query = "checkPassword 里密码错误次数超过限制怎么处理";
        let lf_doc = &documents(query, &[hit(JAVA_PATH, &java)], &evidence(260))[0];
        let crlf_doc = &documents(query, &[hit(JAVA_PATH, &crlf)], &evidence(260))[0];
        assert!(!crlf_doc.contains('\r'));
        assert_eq!(crlf_doc, lf_doc);
        // 没有线索时同样不留 `\r`。
        let doc = &documents("消费位点", &[hit(JAVA_PATH, &crlf)], &evidence(120))[0];
        assert!(!doc.contains('\r'), "{doc}");
    }

    #[test]
    fn long_lines_are_cut_on_char_boundaries_around_the_hit() {
        let line = format!(
            "{} encryptSm4(data) {}",
            "中文说明😀".repeat(200),
            "テスト😀abc".repeat(200)
        );
        let hits = vec![hit("min.js", &line)];
        let doc = &documents("encryptSm4 在哪里加密", &hits, &evidence(64))[0];
        assert!(tokens(doc) <= 64, "{}", tokens(doc));
        let body = doc.strip_prefix("File: min.js\nLines: 1-1\n\n").expect(doc);
        assert!(body.starts_with(MARKER) && body.ends_with(MARKER), "{body}");
        assert!(body.contains("encryptSm4(data)"), "{body}");
        // 命中在开头 / 结尾：只截另一侧。
        for (text, at_start) in [
            (format!("encryptSm4(data) {}", "中文😀".repeat(300)), true),
            (format!("{} encryptSm4(data)", "中文😀".repeat(300)), false),
        ] {
            let doc = &documents("encryptSm4", &[hit("x.js", &text)], &evidence(48))[0];
            let body = doc.strip_prefix("File: x.js\nLines: 1-1\n\n").expect(doc);
            assert!(body.contains("encryptSm4(data)"), "{body}");
            assert_eq!(body.starts_with(MARKER), !at_start, "{body}");
            assert_eq!(body.ends_with(MARKER), at_start, "{body}");
            assert!(tokens(doc) <= 48);
        }
        // 没有命中的长行：取开头一段。
        let doc = &documents("消费位点", &hits, &evidence(40))[0];
        let body = doc.strip_prefix("File: min.js\nLines: 1-1\n\n").expect(doc);
        assert!(
            body.starts_with("中文说明") && body.ends_with(MARKER),
            "{body}"
        );
        assert!(tokens(doc) <= 40);
    }

    /// 确定性伪随机正文：代码行、中文注释、空行、超长行、CRLF 混排，部分含查询线索。
    fn generated_hits(count: usize, seed: u64) -> Vec<SearchHit> {
        let mut state = seed;
        let mut next = move |m: u64| {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (state >> 33) % m
        };
        (0..count)
            .map(|i| {
                let lines = 1 + next(160);
                let mut content = String::new();
                for _ in 0..lines {
                    let line = match next(10) {
                        0 => String::new(),
                        1 => "    // 校验用户密码与令牌缓存".to_owned(),
                        2 => format!("    if (checkPassword(user, pwd{})) {{", next(100)),
                        3 => "x".repeat(150 + next(300) as usize),
                        4 => "中文😀".repeat(20 + next(80) as usize),
                        5 => "import java.util.List;".to_owned(),
                        _ => format!(
                            "    int value{} = compute(value, {});",
                            next(1000),
                            next(1000)
                        ),
                    };
                    content.push_str(&line);
                    content.push_str(if next(4) == 0 { "\r\n" } else { "\n" });
                }
                hit(&format!("src/gen/file{i:02}.java"), &content)
            })
            .collect()
    }

    #[test]
    fn budget_is_conserved_and_every_candidate_is_sent() {
        let query = "checkPassword 用户密码令牌缓存 token cache";
        for seed in 1..=4u64 {
            let hits = generated_hits(40, seed);
            let full: Vec<usize> = hits.iter().map(|h| tokens(&document_text(h))).collect();
            for (budget, min, max) in [
                (8_000, 64, 512),
                (6_000, 64, 512),
                (4_000, 96, 256),
                (1_000, 16, 512),
                (256, 64, 512),
            ] {
                for fallback in [
                    EvidenceFallback::Head,
                    EvidenceFallback::HeadTail,
                    EvidenceFallback::Prefix,
                ] {
                    let input = RerankInputConfig {
                        mode: RerankInputMode::Evidence,
                        token_budget: budget,
                        min_doc_tokens: min,
                        max_doc_tokens: max,
                        window_lines: 4,
                        fallback,
                    };
                    let allot = allotments(&full, &input);
                    let docs = documents(query, &hits, &input);
                    assert_eq!(docs.len(), hits.len());
                    let sent: Vec<usize> = docs.iter().map(|d| tokens(d)).collect();
                    let total: usize = sent.iter().sum();
                    let floor = min.min(max);
                    if hits.len() * floor <= budget {
                        assert!(total <= budget, "seed {seed} budget {budget}: {total}");
                    } else {
                        // 下限优先：每个超额候选给到下限，总量 ≤ 候选数 × 下限。
                        assert!(total <= hits.len() * floor, "{total}");
                    }
                    for (i, hit) in hits.iter().enumerate() {
                        let max_line = split_lines(&hit.content)
                            .iter()
                            .map(|l| l.cost.tokens())
                            .max()
                            .unwrap_or(0);
                        // CRLF 归一成 LF 后正文可能整篇放得下，省下的 `\r` 不再用于别处。
                        let carriage = hit.content.matches('\r').count() / 3 + 1;
                        assert!(allot[i] >= full[i].min(floor), "额度不低于下限");
                        assert!(allot[i] <= full[i].min(max), "额度不超过上限与原文");
                        assert!(
                            sent[i] <= allot[i],
                            "seed {seed} doc {i}: {} > {}",
                            sent[i],
                            allot[i]
                        );
                        if allot[i] >= full[i] {
                            assert_eq!(docs[i], document_text(hit));
                        } else {
                            assert!(docs[i].starts_with(&header_text(hit)));
                            // 额度基本用满：剩余不超过一行的量（窗口两侧都被长行挡住时）。
                            assert!(
                                sent[i] + max_line + carriage + 4 >= allot[i],
                                "seed {seed} doc {i}: {} / {}",
                                sent[i],
                                allot[i]
                            );
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn floor_wins_when_candidates_times_floor_exceed_the_budget() {
        let full = vec![1_000; 50];
        let input = RerankInputConfig {
            mode: RerankInputMode::Evidence,
            token_budget: 1_000,
            min_doc_tokens: 64,
            max_doc_tokens: 512,
            ..RerankInputConfig::default()
        };
        // 50 × 64 = 3200 > 1000：每篇给到下限 64，而不是均分的 20。
        assert!(allotments(&full, &input).iter().all(|&a| a == 64));
        // 下限大于上限时按上限。
        let inverted = RerankInputConfig {
            min_doc_tokens: 600,
            ..input
        };
        assert!(allotments(&full, &inverted).iter().all(|&a| a == 512));
        // 候选少时单篇也不超过上限；短于下限的候选原样。
        let few = RerankInputConfig {
            token_budget: 8_000,
            ..evidence(512)
        };
        assert_eq!(allotments(&[5_000, 10, 300], &few), [512, 10, 300]);
    }

    #[test]
    fn documents_cost_sums_per_document_estimates() {
        let docs = vec!["abc".to_owned(), "用户 abc".to_owned()];
        assert_eq!(
            documents_cost(&docs),
            (3 + 6, tokens("abc") + tokens("用户 abc"))
        );
    }
}
