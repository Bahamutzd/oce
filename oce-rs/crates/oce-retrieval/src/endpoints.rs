//! HTTP 接口提升：问「接口 / API / 路由」时，在重排分数打平的头部里，把真正处理请求的方法
//! （Spring `@XxxMapping`、JAX-RS `@GET` 等注解、带方法体）排到 Feign 等声明式客户端的同名声明前面。
//!
//! 重排模型对「门户 Controller 的创建订单」「后端服务的创建订单」「Feign 客户端里声明的创建订单」常给出
//! 只差千分之几的分数，谁排第一取决于截断位置这类细节。这里只在分数打平时用代码结构定先后，
//! 模型明确拉开差距的候选不动。

use std::sync::LazyLock;

use oce_core::search::SearchHit;
use regex::Regex;

/// 与头部第一名的（源码先验加权后）分数相差不超过这个值的候选视为打平。
/// 重排分数取 3 位小数；0.6B 重排模型对同一意图的几个片段常给 0.99 以上、只差 0.001–0.003。
pub const HANDLER_TIE_WINDOW: f64 = 0.005;

/// 中文标记按子串匹配；英文标记按 ASCII 整词匹配（`api` 不命中 `rapid`，`订单API` 仍算命中）。
const ENDPOINT_MARKERS_ZH: [&str; 6] = ["接口", "路由", "请求地址", "请求路径", "控制器", "端点"];
const ENDPOINT_WORDS: [&str; 10] = [
    "api",
    "apis",
    "endpoint",
    "endpoints",
    "route",
    "routes",
    "url",
    "urls",
    "controller",
    "controllers",
];
/// 明确在问 Java interface 与实现类关系的问题不做提升（「接口」在这里不是 HTTP 接口）。
const INTERFACE_MARKERS_ZH: [&str; 3] = ["实现类", "接口实现", "接口的实现"];
const INTERFACE_WORDS: [&str; 2] = ["interface", "implements"];

/// 方法级映射注解：Spring MVC / WebFlux 注解式 与 JAX-RS（大写的 HTTP 方法名）。
/// 同一个正则也会命中类上的 `@RequestMapping`，由 [`mapped_method_has_body`] 判断后面跟的是不是方法。
static MAPPING: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"@(?:(?:Get|Post|Put|Delete|Patch|Request)Mapping|GET|POST|PUT|DELETE|PATCH)\b")
        .expect("mapping regex")
});

/// 查询是在找 HTTP 接口（而不是 Java interface 的实现关系）。
pub fn asks_for_http_endpoint(query: &str) -> bool {
    if INTERFACE_MARKERS_ZH.iter().any(|m| query.contains(m))
        || has_ascii_word(query, &INTERFACE_WORDS)
    {
        return false;
    }
    ENDPOINT_MARKERS_ZH.iter().any(|m| query.contains(m)) || has_ascii_word(query, &ENDPOINT_WORDS)
}

/// `text` 里（不区分大小写）出现某个词，且前后不紧挨 ASCII 字母、数字或下划线。
fn has_ascii_word(text: &str, words: &[&str]) -> bool {
    let lower = text.to_ascii_lowercase();
    let bytes = lower.as_bytes();
    let is_word = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    words.iter().any(|w| {
        lower.match_indices(w).any(|(i, _)| {
            let before = i.checked_sub(1).map(|j| bytes[j]);
            let after = bytes.get(i + w.len()).copied();
            !before.is_some_and(is_word) && !after.is_some_and(is_word)
        })
    })
}

/// 片段里有映射注解标注、并且带方法体的方法（Java）。Feign / `@HttpExchange` / Retrofit 这类声明式客户端的
/// 方法以 `;` 结尾，没有方法体，不算；类上的 `@RequestMapping` 后面跟的是类声明，也不算。
/// 方法签名被切到下一个片段时判断不了，按不算处理。
pub fn defines_http_handler(path: &str, content: &str) -> bool {
    if !path.to_ascii_lowercase().ends_with(".java") {
        return false;
    }
    MAPPING
        .find_iter(content)
        .any(|m| mapped_method_has_body(&content[m.end()..]) == Some(true))
}

/// 问 HTTP 接口的查询里，把重排后打平的头部（从第一名起、`score × factor` 与第一名相差不超过
/// [`HANDLER_TIE_WINDOW`] 的连续前缀）里定义了处理方法的片段稳定地挪到头部最前面；
/// 头部其余候选的相对顺序、头部以外的顺序都不变。`hits` 须已按 `score × factor` 降序（源码优先排序之后）。
pub fn promote_http_handlers(
    query: &str,
    mut hits: Vec<SearchHit>,
    factor: fn(&str) -> f64,
) -> Vec<SearchHit> {
    let Some(first) = hits.first() else {
        return hits;
    };
    if !asks_for_http_endpoint(query) {
        return hits;
    }
    // 1e-9：取整后的分数相减有浮点误差，0.996 - 0.005 与 0.991 要算作相等。
    let floor = first.score * factor(&first.path) - HANDLER_TIE_WINDOW - 1e-9;
    let head = hits
        .iter()
        .take_while(|h| h.score * factor(&h.path) >= floor)
        .count();
    if head < 2 {
        return hits;
    }
    let rest = hits.split_off(head);
    let (mut ordered, others): (Vec<SearchHit>, Vec<SearchHit>) = hits
        .into_iter()
        .partition(|h| defines_http_handler(&h.path, &h.content));
    ordered.extend(others);
    ordered.extend(rest);
    ordered
}

/// `after` 是映射注解名之后的文本。跳过注解参数与后续注解，看紧接着的声明：
/// 带参数列表并以 `{` 开始方法体返回 `Some(true)`，以 `;` 结束（接口方法声明）返回 `Some(false)`；
/// 不是方法（类声明）或文本在声明结束前就截止了返回 `None`。
fn mapped_method_has_body(after: &str) -> Option<bool> {
    let bytes = after.as_bytes();
    let mut i = skip_trivia(bytes, 0);
    if bytes.get(i) == Some(&b'(') {
        i = skip_balanced(bytes, i)?;
    }
    // 后续注解（`@Operation(...)`、`@PreAuthorize(...)`、`@ResponseBody` 等）。
    loop {
        i = skip_trivia(bytes, i);
        if bytes.get(i) != Some(&b'@') {
            break;
        }
        i += 1;
        while i < bytes.len()
            && (bytes[i].is_ascii_alphanumeric() || matches!(bytes[i], b'_' | b'.'))
        {
            i += 1;
        }
        i = skip_trivia(bytes, i);
        if bytes.get(i) == Some(&b'(') {
            i = skip_balanced(bytes, i)?;
        }
    }
    // 声明本身：在第一个顶层 `{` 或 `;` 处结束；其间出现过参数列表才是方法。
    let mut saw_params = false;
    while i < bytes.len() {
        match bytes[i] {
            b'(' => {
                saw_params = true;
                i = skip_balanced(bytes, i)?;
                continue;
            }
            b'{' => return saw_params.then_some(true),
            b';' => return saw_params.then_some(false),
            b'"' | b'\'' => {
                i = skip_literal(bytes, i)?;
                continue;
            }
            b'/' if matches!(bytes.get(i + 1), Some(b'/') | Some(b'*')) => {
                i = skip_trivia(bytes, i);
                continue;
            }
            _ => {}
        }
        i += 1;
    }
    None
}

/// 跳过空白与注释，返回下一个有效字符的位置。
fn skip_trivia(bytes: &[u8], mut i: usize) -> usize {
    loop {
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if bytes.get(i) == Some(&b'/') && bytes.get(i + 1) == Some(&b'/') {
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
        } else if bytes.get(i) == Some(&b'/') && bytes.get(i + 1) == Some(&b'*') {
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(bytes.len());
        } else {
            return i;
        }
    }
}

/// `bytes[start]` 是 `(`：返回配对的 `)` 之后的位置；括号没闭合（片段在这里截止）返回 `None`。
/// 字符串与字符字面量里的括号不计（`@GetMapping("/a(b)")`、`@Operation(summary = "创建(订单)")`）。
fn skip_balanced(bytes: &[u8], start: usize) -> Option<usize> {
    let mut depth = 0usize;
    let mut i = start;
    while i < bytes.len() {
        match bytes[i] {
            b'(' => depth += 1,
            b')' => {
                depth -= 1;
                if depth == 0 {
                    return Some(i + 1);
                }
            }
            b'"' | b'\'' => {
                i = skip_literal(bytes, i)?;
                continue;
            }
            _ => {}
        }
        i += 1;
    }
    None
}

/// `bytes[start]` 是引号：返回字面量结束之后的位置（处理转义）；没闭合返回 `None`。
fn skip_literal(bytes: &[u8], start: usize) -> Option<usize> {
    let quote = bytes[start];
    let mut i = start + 1;
    while i < bytes.len() {
        match bytes[i] {
            b'\\' => i += 2,
            b if b == quote => return Some(i + 1),
            b'\n' => return Some(i + 1),
            _ => i += 1,
        }
    }
    None
}
