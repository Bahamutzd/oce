//! HTTP 接口提升：问「接口 / API / 路由」时，在重排分数打平的头部里，把真正处理请求的方法
//! （Spring `@XxxMapping`、JAX-RS `@GET` 等注解、带方法体）排到 Feign 等声明式客户端的同名声明前面。
//!
//! 重排模型对「门户 Controller 的创建订单」「后端服务的创建订单」「Feign 客户端里声明的创建订单」常给出
//! 只差千分之几的分数，谁排第一取决于截断位置这类细节。这里只在分数打平时用代码结构定先后，
//! 模型明确拉开差距的候选不动。

use oce_core::search::SearchHit;

/// 与第一名的（源码先验加权后）分数相差不超过这个值的候选视为打平。
/// 重排分数取 3 位小数；0.6B 重排模型对同一意图的几个片段常给 0.99 以上、只差 0.001–0.003。
pub const HANDLER_TIE_WINDOW: f64 = 0.005;

/// 明确指向 HTTP 入口的中文标记（子串匹配）。
const STRONG_MARKERS_ZH: [&str; 5] = ["路由", "请求地址", "请求路径", "控制器", "端点"];
/// 明确指向 HTTP 入口的英文词（ASCII 整词匹配：`api` 不命中 `rapid`，`订单API` 仍算命中）。
const STRONG_WORDS: [&str; 12] = [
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
    "http",
    "rest",
];
/// 「接口」既可能是 HTTP 接口也可能是 Java interface：只有它一个信号时，遇到下面这些说法按 Java interface 处理。
const WEAK_MARKER_ZH: &str = "接口";
const INTERFACE_MARKERS_ZH: [&str; 3] = ["实现类", "接口实现", "接口的实现"];
const INTERFACE_WORDS: [&str; 2] = ["interface", "implements"];

/// 方法级映射注解（取注解名最后一段比较，`@org.springframework...PostMapping` 也算）：
/// Spring MVC / WebFlux 注解式与 JAX-RS（大写的 HTTP 方法名）。类上的 `@RequestMapping` 也会命中，
/// 由 [`mapped_method_has_body`] 判断后面跟的是不是方法。
const MAPPING_ANNOTATIONS: [&str; 11] = [
    "GetMapping",
    "PostMapping",
    "PutMapping",
    "DeleteMapping",
    "PatchMapping",
    "RequestMapping",
    "GET",
    "POST",
    "PUT",
    "DELETE",
    "PATCH",
];
/// 声明里出现这些关键字说明是类型声明（类、接口、枚举、record），不是方法。
const TYPE_KEYWORDS: [&str; 4] = ["class", "interface", "enum", "record"];

/// 明确在找声明式客户端的声明（「Feign 接口声明在哪」）时不提升：客户端标记与声明标记同时出现才算，
/// 只提到 Feign（「Feign 调用的服务端接口在哪」）仍然提升。客户端标记按子串匹配（`OrderFeignClient` 也算）。
const CLIENT_MARKERS: [&str; 4] = ["feign", "httpexchange", "retrofit", "客户端"];
const CLIENT_WORDS: [&str; 2] = ["client", "clients"];
const DECLARATION_MARKERS_ZH: [&str; 3] = ["声明", "定义", "签名"];
const DECLARATION_WORDS: [&str; 8] = [
    "declare",
    "declares",
    "declared",
    "declaration",
    "define",
    "defined",
    "definition",
    "signature",
];

/// 查询是在找 HTTP 接口（而不是 Java interface 的实现关系、也不是声明式客户端本身）。
/// 像路径的 ASCII 片段（含 `/`、`\` 或带扩展名）先换成空格，「`src/api/OrderService.java` 在哪」不因路径里的
/// `api` 触发，「哪个控制器处理/api/orders」里的「控制器」仍然算。
pub fn asks_for_http_endpoint(query: &str) -> bool {
    let text = mask_paths(query);
    let lower = text.to_lowercase();
    let wants_client_declaration = (CLIENT_MARKERS.iter().any(|m| lower.contains(m))
        || has_ascii_word(&text, &CLIENT_WORDS))
        && (DECLARATION_MARKERS_ZH.iter().any(|m| text.contains(m))
            || has_ascii_word(&text, &DECLARATION_WORDS));
    if wants_client_declaration {
        return false;
    }
    if STRONG_MARKERS_ZH.iter().any(|m| text.contains(m)) || has_ascii_word(&text, &STRONG_WORDS) {
        return true;
    }
    text.contains(WEAK_MARKER_ZH)
        && !INTERFACE_MARKERS_ZH.iter().any(|m| text.contains(m))
        && !has_ascii_word(&text, &INTERFACE_WORDS)
}

/// 把连续的 ASCII 非空白片段里像路径的（去掉两端引号、反引号、括号与标点后判断）换成空格；中文与其余内容原样保留。
fn mask_paths(query: &str) -> String {
    let mut out = String::with_capacity(query.len());
    let mut run = String::new();
    let flush = |run: &mut String, out: &mut String| {
        let trimmed = run.trim_matches(|c: char| "`'\"()[]<>{},;:?!".contains(c));
        if looks_like_path(trimmed) {
            out.push(' ');
        } else {
            out.push_str(run);
        }
        run.clear();
    };
    for c in query.chars() {
        if c.is_ascii() && !c.is_ascii_whitespace() {
            run.push(c);
        } else {
            flush(&mut run, &mut out);
            out.push(c);
        }
    }
    flush(&mut run, &mut out);
    out
}

fn looks_like_path(token: &str) -> bool {
    if token.is_empty() {
        return false;
    }
    if token.contains('/') || token.contains('\\') {
        return true;
    }
    // `OrderService.java`、`app.py`：最后一个点之后是 1–5 个 ASCII 字母数字。
    token.rsplit_once('.').is_some_and(|(stem, ext)| {
        !stem.is_empty()
            && (1..=5).contains(&ext.len())
            && ext.bytes().all(|b| b.is_ascii_alphanumeric())
    })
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
/// 方法以 `;` 结尾，没有方法体，不算；类上的 `@RequestMapping` 后面跟的是类型声明，也不算；
/// 注释、字符串里的注解不算；方法签名被切到下一个片段时判断不了，按不算处理。
pub fn defines_http_handler(path: &str, content: &str) -> bool {
    if !path.to_ascii_lowercase().ends_with(".java") {
        return false;
    }
    let bytes = content.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'/' if matches!(bytes.get(i + 1), Some(b'/' | b'*')) => {
                let Some(next) = skip_comment(bytes, i) else {
                    return false;
                };
                i = next;
            }
            b'"' | b'\'' => {
                let Some(next) = skip_literal(bytes, i) else {
                    return false;
                };
                i = next;
            }
            b'@' => {
                let (name, end) = annotation_name(bytes, i + 1);
                let last = name.rsplit('.').next().unwrap_or(name);
                if MAPPING_ANNOTATIONS.contains(&last)
                    && mapped_method_has_body(bytes, end) == Some(true)
                {
                    return true;
                }
                i = end.max(i + 1);
            }
            _ => i += 1,
        }
    }
    false
}

/// 问 HTTP 接口的查询里，把重排后打平的头部（从第一名起、`score × factor` 与第一名相差不超过
/// [`HANDLER_TIE_WINDOW`] 的连续前缀）里定义了处理方法的片段稳定地挪到头部最前面；
/// 头部其余候选的相对顺序、头部以外的顺序都不变。`hits` 须是模型评过分、已按 `score × factor`
/// 降序的候选（源码优先排序的结果）。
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

/// 从 `start` 读标识符（字母、数字、`_`、`$`、`.`），返回 (标识符, 之后的位置)。
fn annotation_name(bytes: &[u8], start: usize) -> (&str, usize) {
    let mut end = start;
    while end < bytes.len()
        && (bytes[end].is_ascii_alphanumeric() || matches!(bytes[end], b'_' | b'$' | b'.'))
    {
        end += 1;
    }
    // 只含 ASCII 字节，切片一定在字符边界上。
    (std::str::from_utf8(&bytes[start..end]).unwrap_or(""), end)
}

/// `start` 是映射注解名之后的位置。跳过注解参数与后续注解，看紧接着的声明：
/// 带参数列表并以 `{` 开始方法体返回 `Some(true)`，以 `;` 结束（接口方法声明）返回 `Some(false)`；
/// 类型声明（类、接口、枚举、record）或文本在声明结束前就截止了返回 `None`。
fn mapped_method_has_body(bytes: &[u8], start: usize) -> Option<bool> {
    let mut i = skip_trivia(bytes, start)?;
    if bytes.get(i) == Some(&b'(') {
        i = skip_balanced(bytes, i)?;
    }
    // 后续注解（`@Operation(...)`、`@PreAuthorize(...)`、`@ResponseBody` 等）。
    loop {
        i = skip_trivia(bytes, i)?;
        if bytes.get(i) != Some(&b'@') {
            break;
        }
        let (_, end) = annotation_name(bytes, i + 1);
        i = skip_trivia(bytes, end)?;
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
            }
            b'{' => return saw_params.then_some(true),
            b';' => return saw_params.then_some(false),
            // 代码状态下出现孤立的 `*/`：片段是从块注释中间切开的，前面的注解其实在注释里，放弃这次匹配。
            b'*' if bytes.get(i + 1) == Some(&b'/') => return None,
            b'"' | b'\'' => i = skip_literal(bytes, i)?,
            b'/' if matches!(bytes.get(i + 1), Some(b'/' | b'*')) => i = skip_comment(bytes, i)?,
            b if b.is_ascii_alphabetic() => {
                let (word, end) = annotation_name(bytes, i);
                // `record` 只是上下文关键字：紧跟 `(` 时是叫 record 的方法。
                let method_named_record = word == "record"
                    && skip_trivia(bytes, end).and_then(|j| bytes.get(j)) == Some(&b'(');
                if TYPE_KEYWORDS.contains(&word) && !method_named_record {
                    return None;
                }
                i = end;
            }
            _ => i += 1,
        }
    }
    None
}

/// 跳过空白与注释，返回下一个有效字符的位置；块注释没闭合返回 `None`。
fn skip_trivia(bytes: &[u8], mut i: usize) -> Option<usize> {
    loop {
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if bytes.get(i) == Some(&b'/') && matches!(bytes.get(i + 1), Some(b'/' | b'*')) {
            i = skip_comment(bytes, i)?;
        } else {
            return Some(i);
        }
    }
}

/// `bytes[start..]` 以 `//` 或 `/*` 开头：返回注释结束之后的位置；块注释没闭合返回 `None`。
fn skip_comment(bytes: &[u8], start: usize) -> Option<usize> {
    if bytes.get(start + 1) == Some(&b'/') {
        let mut i = start + 2;
        while i < bytes.len() && bytes[i] != b'\n' {
            i += 1;
        }
        return Some(i);
    }
    let mut i = start + 2;
    while i + 1 < bytes.len() {
        if bytes[i] == b'*' && bytes[i + 1] == b'/' {
            return Some(i + 2);
        }
        i += 1;
    }
    None
}

/// `bytes[start]` 是 `(`：返回配对的 `)` 之后的位置；括号没闭合（片段在这里截止）返回 `None`。
/// 字符串、字符字面量与注释里的括号不计（`@GetMapping("/a(b)")`、`@PostMapping(/* ( */ "/x")`）。
fn skip_balanced(bytes: &[u8], start: usize) -> Option<usize> {
    let mut depth = 0usize;
    let mut i = start;
    while i < bytes.len() {
        match bytes[i] {
            b'(' => {
                depth += 1;
                i += 1;
            }
            b')' => {
                depth -= 1;
                i += 1;
                if depth == 0 {
                    return Some(i);
                }
            }
            b'"' | b'\'' => i = skip_literal(bytes, i)?,
            b'/' if matches!(bytes.get(i + 1), Some(b'/' | b'*')) => i = skip_comment(bytes, i)?,
            _ => i += 1,
        }
    }
    None
}

/// `bytes[start]` 是引号：返回字面量结束之后的位置（处理转义与 `"""` 文本块）；
/// 没闭合（普通字面量遇到换行或文本结束）返回 `None`。
fn skip_literal(bytes: &[u8], start: usize) -> Option<usize> {
    let quote = bytes[start];
    if quote == b'"' && bytes.get(start + 1) == Some(&b'"') && bytes.get(start + 2) == Some(&b'"') {
        let mut i = start + 3;
        while i + 2 < bytes.len() {
            match bytes[i] {
                b'\\' => i += 2,
                b'"' if bytes[i + 1] == b'"' && bytes[i + 2] == b'"' => return Some(i + 3),
                _ => i += 1,
            }
        }
        return None;
    }
    let mut i = start + 1;
    while i < bytes.len() {
        match bytes[i] {
            b'\\' => i += 2,
            b'\n' => return None,
            b if b == quote => return Some(i + 1),
            _ => i += 1,
        }
    }
    None
}
