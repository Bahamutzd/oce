//! 「标识符出现位置」召回通道的查询词提取。
//!
//! 与 `extract_symbols` 刻意分开：那个函数服务精确召回（只认定义）与端点提升，
//! 对裸 CamelCase 要求问句里有「定义/函数」等动作词；而「出现位置」通道是 grep 式的大小写不敏感子串匹配，
//! 只要查询里出现**明确的代码线索**（`@注解`、驼峰/大小写混排、字母数字混写、snake_case、点号限定名、
//! 反引号内容）就应该触发，不需要动作词。两者互不影响，改这里不会改变现有 exact/端点提升的结果。
//!
//! 误判控制：普通首字母大写单词（`Flask`、`How`）、全大写缩写（`URL`、`API`）、文件名/路径、
//! 版本号、域名都不是线索；没有线索时返回空，通道不运行。

use oce_core::search::IdentTerm;

use crate::patterns::{BACKTICK, FILENAME_TOKEN, NON_SYMBOL_TERMS, PATH_TOKEN, file_extensions};

/// 一次查询最多取的标识符个数（防止长文本把通道拖慢）。
pub const MAX_IDENT_TERMS: usize = 8;
const MIN_LEN: usize = 3;
const MAX_LEN: usize = 80;

/// 看起来像域名而不是代码限定名的末段。
const DOMAIN_SUFFIXES: &[&str] = &[
    "com", "org", "net", "io", "dev", "cn", "ai", "app", "edu", "gov", "co",
];

fn is_ident_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_' || c == '$'
}

fn is_ident_start(c: char) -> bool {
    c.is_ascii_alphabetic() || c == '_' || c == '$'
}

/// 单个词的「代码形状」判定（不含 `@` 与点号）。
fn code_shaped(word: &str) -> bool {
    let core = word.trim_matches(|c| c == '_' || c == '$');
    let letters = core.chars().filter(char::is_ascii_alphabetic).count();
    let has_digit = core.chars().any(|c| c.is_ascii_digit());
    let has_upper = core.chars().any(|c| c.is_ascii_uppercase());
    let has_lower = core.chars().any(|c| c.is_ascii_lowercase());
    if core.chars().count() < MIN_LEN || letters == 0 {
        return false;
    }
    // snake_case / SCREAMING_SNAKE：下划线两侧都有内容。
    if core.contains('_') && core.split('_').filter(|p| !p.is_empty()).count() >= 2 {
        return true;
    }
    // 字母数字混写（SM4、AES256、sha256）：至少两个字母，避免 `3d`、`v2` 这类。
    if has_digit && letters >= 2 {
        return true;
    }
    // 大小写混排，但「首字母大写+其余全小写」的普通单词除外（Flask、How）。
    if has_upper && has_lower {
        let mut chars = core.chars();
        let first_upper = chars.next().is_some_and(|c| c.is_ascii_uppercase());
        let rest_has_upper = chars.any(|c| c.is_ascii_uppercase());
        return !first_upper || rest_has_upper;
    }
    false
}

/// 大小写不敏感去重；`@X` 比 `X` 携带更多信息（注解），强线索比弱线索可靠，出现时升级已有项。
fn push_unique(found: &mut Vec<IdentTerm>, value: String, weak: bool) {
    let bare = value.trim_start_matches('@').to_ascii_lowercase();
    if let Some(existing) = found
        .iter_mut()
        .find(|v| v.text.trim_start_matches('@').to_ascii_lowercase() == bare)
    {
        if value.starts_with('@') {
            existing.text = value;
        }
        existing.weak &= weak;
        return;
    }
    found.push(IdentTerm { text: value, weak });
}

/// 中文问句里的 Latin 单词几乎都是技术名词：首字母大写、其余全小写的单个词（`Feign`、`Camunda`）
/// 可作为低置信线索；英文问句里这类词就是普通句首词/专有名词，不算。
fn weak_library_name(word: &str) -> bool {
    word.len() >= 4
        && word.chars().next().is_some_and(|c| c.is_ascii_uppercase())
        && word.chars().skip(1).all(|c| c.is_ascii_lowercase())
}

fn first_upper(word: &str) -> bool {
    word.chars().next().is_some_and(|c| c.is_ascii_uppercase())
}

/// C# 特性写法 `[X]`、`[X(...)]`（`System.Obsolete` 取末段）：返回特性名。
fn bracket_attribute(value: &str) -> Option<&str> {
    let inner = value.strip_prefix('[')?.strip_suffix(']')?.trim();
    let name_len = inner
        .find(|c: char| !(is_ident_char(c) || c == '.'))
        .unwrap_or(inner.len());
    let (name, rest) = inner.split_at(name_len);
    let rest = rest.trim();
    if !(rest.is_empty() || (rest.starts_with('(') && rest.ends_with(')'))) {
        return None;
    }
    let name = name.rsplit('.').next()?;
    let ok = (MIN_LEN..=MAX_LEN).contains(&name.chars().count())
        && name.chars().next().is_some_and(is_ident_start);
    ok.then_some(name)
}

/// 把反引号、路径、文件名区间替换为等长空格（保持字节偏移）。
fn masked(text: &str) -> String {
    let mut current = text.to_owned();
    for pat in [&*BACKTICK, &*PATH_TOKEN, &*FILENAME_TOKEN] {
        let spans = pat.spans(&current);
        for (s, e) in spans.into_iter().rev() {
            let blank: String = current[s..e]
                .chars()
                .flat_map(|c| {
                    let fill = if c == '\n' { '\n' } else { ' ' };
                    std::iter::repeat_n(fill, c.len_utf8())
                })
                .collect();
            current.replace_range(s..e, &blank);
        }
    }
    current
}

/// 提取「标识符出现位置」通道的查询词；保持出现顺序、大小写不敏感去重，至多 [`MAX_IDENT_TERMS`] 个。
/// 注解保留 `@` 前缀（`@CestcIgnore`），排序阶段据此识别「处理用法」。
pub fn extract_ident_terms(text: &str) -> Vec<IdentTerm> {
    let mut found: Vec<IdentTerm> = Vec::new();
    let has_cjk = text.chars().any(|c| ('\u{4e00}'..='\u{9fff}').contains(&c));

    // 1. 反引号：显式标注，即使是小写单词也算（路径/含空白/连字符的短语除外）。
    for caps in BACKTICK.captures_all(text) {
        let Some(m) = caps.get(1) else { continue };
        let value = m.as_str().trim().trim_end_matches("()");
        // `[CestcIgnore]`：C# 的特性写法，与 `@CestcIgnore` 同义。
        if let Some(name) = bracket_attribute(value) {
            if (first_upper(name) || code_shaped(name)) && !NON_SYMBOL_TERMS.contains(&name) {
                push_unique(&mut found, format!("@{name}"), false);
            }
            continue;
        }
        let suffix = value
            .rsplit_once('.')
            .map(|(_, s)| s.to_ascii_lowercase())
            .unwrap_or_default();
        let len = value.chars().count();
        let plain = (MIN_LEN..=MAX_LEN).contains(&len)
            && value
                .chars()
                .all(|c| is_ident_char(c) || c == '.' || c == '@')
            && value.chars().any(|c| c.is_ascii_alphabetic())
            && !(!suffix.is_empty() && file_extensions().any(|e| e == suffix));
        if plain && !NON_SYMBOL_TERMS.contains(&value) {
            push_unique(&mut found, value.to_owned(), false);
        }
    }

    // 2. 掩掉反引号、路径、文件名后扫描裸词。
    let scan = masked(text);
    let chars: Vec<(usize, char)> = scan.char_indices().collect();
    let byte_at = |idx: usize| chars.get(idx).map_or(scan.len(), |&(b, _)| b);
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i].1;
        let prev_is_ident = i > 0 && is_ident_char(chars[i - 1].1);
        let annotation = c == '@' && !prev_is_ident;
        let word_start = if annotation { i + 1 } else { i };
        if prev_is_ident || word_start >= chars.len() || !is_ident_start(chars[word_start].1) {
            i += 1;
            continue;
        }
        // 读取 `ident(.ident)*`；点号后必须紧跟标识符起始字符。
        let mut j = word_start;
        let mut parts: Vec<(usize, usize)> = Vec::new();
        loop {
            let seg_start = j;
            while j < chars.len() && is_ident_char(chars[j].1) {
                j += 1;
            }
            parts.push((seg_start, j));
            let continues =
                j + 1 < chars.len() && chars[j].1 == '.' && is_ident_start(chars[j + 1].1);
            if !continues {
                break;
            }
            j += 1;
        }
        // `@types/node`：作用域包名，不是注解。
        let followed_by_slash = chars.get(j).is_some_and(|&(_, ch)| ch == '/');
        if !followed_by_slash {
            let words: Vec<&str> = parts
                .iter()
                .map(|&(a, b)| &scan[byte_at(a)..byte_at(b)])
                .collect();
            if annotation {
                // `@Xxx`：显式注解标记；`@param` 之类全小写单词不算。
                let first = words[0];
                if words.len() == 1
                    && (MIN_LEN..=MAX_LEN).contains(&first.chars().count())
                    && (first_upper(first) || code_shaped(first))
                    && !NON_SYMBOL_TERMS.contains(&first)
                {
                    push_unique(&mut found, format!("@{first}"), false);
                }
            } else if words.len() == 1 {
                let w = words[0];
                if w.chars().count() <= MAX_LEN && !NON_SYMBOL_TERMS.contains(&w) {
                    // 裸写的 `[AllowAnonymous]`、`[CestcIgnore(...)]`：C# 特性，按注解处理；
                    // Markdown 链接 `[X](url)` 不算，只认首字母大写的名字（`arr[i]`、`[WIP]` 不算）。
                    // `[` 前紧跟接收者（`cache[CacheKey]`、`f()[Key]`）是下标，不是特性。
                    // 接收者与 `[` 之间可以有空白（`cache [CacheKey]`）。
                    let receiver = chars[..i.saturating_sub(1)]
                        .iter()
                        .rev()
                        .find(|&&(_, ch)| !ch.is_whitespace())
                        .is_some_and(|&(_, ch)| is_ident_char(ch) || matches!(ch, ')' | ']'));
                    let bracketed = i > 0
                        && chars[i - 1].1 == '['
                        && !receiver
                        && match chars.get(j).map(|&(_, ch)| ch) {
                            Some(']') => chars.get(j + 1).is_none_or(|&(_, ch)| ch != '('),
                            Some('(') => true,
                            _ => false,
                        };
                    // 中文问句里的 `[Authorize]`（单个首字母大写词）同样按特性处理。
                    let capitalized_word = w.chars().skip(1).all(|ch| ch.is_ascii_lowercase());
                    let attribute = bracketed
                        && first_upper(w)
                        && (MIN_LEN..=MAX_LEN).contains(&w.chars().count())
                        && (code_shaped(w) || (has_cjk && capitalized_word));
                    if attribute {
                        push_unique(&mut found, format!("@{w}"), false);
                    } else if code_shaped(w) {
                        push_unique(&mut found, w.to_owned(), false);
                    } else if has_cjk && weak_library_name(w) {
                        push_unique(&mut found, w.to_owned(), true);
                    }
                }
            } else {
                let last = words[words.len() - 1].to_ascii_lowercase();
                let file_like = file_extensions().any(|e| e == last)
                    || DOMAIN_SUFFIXES.contains(&last.as_str());
                if !file_like {
                    let shaped: Vec<&str> =
                        words.iter().copied().filter(|w| code_shaped(w)).collect();
                    if shaped.is_empty() {
                        // `os.path.join`：各段都是普通小写词，限定名整体作为字面量。
                        let whole = &scan[byte_at(word_start)..byte_at(j)];
                        if (MIN_LEN..=MAX_LEN).contains(&whole.chars().count())
                            && words.iter().all(|w| w.len() >= 2)
                        {
                            push_unique(&mut found, whole.to_owned(), false);
                        }
                    } else {
                        for w in shaped {
                            if !NON_SYMBOL_TERMS.contains(&w) {
                                push_unique(&mut found, w.to_owned(), false);
                            }
                        }
                    }
                }
            }
        }
        i = j.max(i + 1);
    }
    found.truncate(MAX_IDENT_TERMS);
    found
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 强线索原文；弱线索加 `~` 前缀便于断言。
    fn terms(q: &str) -> Vec<String> {
        extract_ident_terms(q)
            .into_iter()
            .map(|t| {
                if t.weak {
                    format!("~{}", t.text)
                } else {
                    t.text
                }
            })
            .collect()
    }

    #[test]
    fn user_reported_queries() {
        assert_eq!(terms("SM4 和 BCrypt 加密实现"), ["SM4", "BCrypt"]);
        assert_eq!(terms("@CestcIgnore 怎么放行"), ["@CestcIgnore"]);
        assert_eq!(terms("CestcIgnore 怎么放行"), ["CestcIgnore"]);
        assert_eq!(terms("SM4和BCrypt是怎么实现的"), ["SM4", "BCrypt"]);
        assert_eq!(
            terms("用户密码支持哪些加密方式，SM4 和 BCrypt 的实现在哪里"),
            ["SM4", "BCrypt"]
        );
        assert_eq!(
            terms("加了 @CestcIgnore 注解的接口是怎么被识别为免登录放行的"),
            ["@CestcIgnore"]
        );
        assert_eq!(terms("`CestcIgnore` 注解在哪里被引用"), ["CestcIgnore"]);
        assert_eq!(terms("MinIO 文件上传是怎么实现的"), ["MinIO"]);
    }

    #[test]
    fn library_names_in_chinese_queries_are_weak() {
        assert_eq!(
            terms("Feign 调用下游服务时如何透传请求头里的 token"),
            ["~Feign"]
        );
        assert_eq!(
            terms("工作流任务审批通过时在哪里调用 Camunda 完成任务"),
            ["~Camunda"]
        );
        assert_eq!(
            terms("操作审计日志是怎么通过切面记录并写入 Elasticsearch 的"),
            ["~Elasticsearch"]
        );
        assert_eq!(
            terms("定时任务执行器如何根据配置动态注册 Quartz 任务"),
            ["~Quartz"]
        );
        // 英文问句里的普通首字母大写单词不算；已知产品名在黑名单里。
        assert!(terms("How does Feign handle headers").is_empty());
        assert!(terms("Flask 怎么处理 URL 路由").is_empty());
    }

    #[test]
    fn queries_without_code_clues_are_empty() {
        for q in [
            "请求鉴权在哪里实现",
            "数据字典的缓存刷新是怎么实现的",
            "登录密码输错多次后锁定账号的逻辑在哪里",
        ] {
            assert!(terms(q).is_empty(), "{q}");
        }
    }

    #[test]
    fn code_shapes() {
        assert_eq!(terms("getUserById 在哪里调用"), ["getUserById"]);
        assert_eq!(terms("AES256 encryption"), ["AES256"]);
        assert_eq!(terms("how is user_id validated"), ["user_id"]);
        assert_eq!(terms("MAX_RETRY_COUNT 的含义"), ["MAX_RETRY_COUNT"]);
        assert_eq!(terms("explain `session` handling"), ["session"]);
        assert_eq!(terms("`foo()` 做了什么"), ["foo"]);
        assert_eq!(terms("os.path.join 的用法"), ["os.path.join"]);
        assert_eq!(
            terms("UserService.getUserById"),
            ["UserService", "getUserById"]
        );
    }

    #[test]
    fn annotation_upgrades_bare_form() {
        assert_eq!(terms("CestcIgnore 与 @CestcIgnore"), ["@CestcIgnore"]);
        assert_eq!(
            terms("@Transactional 与 @Override 区别"),
            ["@Transactional", "@Override"]
        );
    }

    #[test]
    fn csharp_bracket_attributes_are_annotations() {
        assert_eq!(terms("`[CestcIgnore]` 怎么放行"), ["@CestcIgnore"]);
        assert_eq!(
            terms("`[Authorize(Roles = \"Admin\")]` 怎么校验"),
            ["@Authorize"]
        );
        assert_eq!(terms("`[System.Obsolete]` 标在哪些方法上"), ["@Obsolete"]);
        assert_eq!(
            terms("[AllowAnonymous] 的接口怎么放行"),
            ["@AllowAnonymous"]
        );
        assert_eq!(terms("加了 [CestcIgnore(\"x\")] 的接口"), ["@CestcIgnore"]);
        // Markdown 链接、下标、普通单词不算特性。
        assert_eq!(terms("见 [CestcIgnore](docs/a.md)"), ["CestcIgnore"]);
        assert_eq!(terms("items[maxSize] 越界"), ["maxSize"]);
        assert_eq!(terms("cache[CacheKey] 如何读取缓存"), ["CacheKey"]);
        assert_eq!(terms("load()[CacheKey] 是什么"), ["CacheKey"]);
        assert_eq!(terms("cache [CacheKey] 如何读取缓存"), ["CacheKey"]);
        assert_eq!(terms("load() [CacheKey] 是什么"), ["CacheKey"]);
        assert!(terms("[WIP] fix login").is_empty());
        assert_eq!(terms("[Authorize] 是怎么校验角色的"), ["@Authorize"]);
        // 三个字母的特性名（`[Key]`、`[Log]`）同样认，全大写的 `[WIP]` 不认。
        assert_eq!(terms("[Key] 是怎样确定主键的"), ["@Key"]);
        assert!(terms("[WIP] 登录修复").is_empty());
        // 英文问句里的 `[Feature]` 这类普通单词不算。
        assert!(terms("[Feature] add login page").is_empty());
        assert!(terms("`[1, 2, 3]` 是什么").is_empty());
    }

    #[test]
    fn plain_words_do_not_trigger() {
        for q in [
            "How does Flask handle URL routing via API",
            "Where is the HTTP server started",
            "什么是 JSON 和 XML 的区别",
            "Explain Docker CORS",
            "怎么配置数据库连接",
            "Find the Provider",
            "show me config.yaml and src/main.rs",
            "visit github.com for v1.2.3 docs, e.g. now",
            "email me at a@b.com about Node.js",
            "把 3d 和 4k 的支持加上",
        ] {
            assert!(terms(q).is_empty(), "{q} -> {:?}", terms(q));
        }
    }

    #[test]
    fn existing_extractor_is_untouched() {
        // 新提取器对「没有动作词的裸 CamelCase」也触发，旧提取器仍不触发（互不影响）。
        assert!(!terms("CestcIgnore 怎么放行").is_empty());
        assert!(crate::extract_symbols("CestcIgnore 怎么放行").is_empty());
    }

    #[test]
    fn limit_and_dedup() {
        let q = "FooBar fooBAR BazQux Alpha1 Beta2 Gamma3 Delta4 Eps5 Zeta6 Eta7 Theta8";
        let t = terms(q);
        assert_eq!(t.len(), MAX_IDENT_TERMS);
        assert_eq!(
            t.iter()
                .filter(|s| s.eq_ignore_ascii_case("foobar"))
                .count(),
            1
        );
    }
}
