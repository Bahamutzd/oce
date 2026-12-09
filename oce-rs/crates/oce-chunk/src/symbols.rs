//! 从 chunk 内容提取标识符（对应 Python `infrastructure/persistence/symbol_extractor.py`）。
//!
//! 多语言正则：ENDPOINT（tauri command、FastAPI/Flask、NestJS 装饰器）与 DEFINITION（函数/类/结构体等）。

use oce_core::symbols::{SymbolKind, SymbolOccurrence};
use once_cell::sync::Lazy;
use regex::Regex;

/// 词边界一律用 ASCII 版 `(?-u:\b)`：Unicode 版 `\b` 会让 regex 的 DFA 在遇到任何非 ASCII 字节（中文注释、
/// 字符串里的 emoji）时放弃，整段退回逐位置回溯的慢路径（剖析里占索引 CPU 近 9%）。标识符本身只含 ASCII，
/// 唯一的行为差别是「标识符后紧跟非 ASCII 字母」这种几乎不存在的写法。
fn compile(patterns: &[&str]) -> Vec<Regex> {
    // 固定模式；某项编译失败只丢弃该项，不 panic。
    patterns.iter().filter_map(|p| Regex::new(p).ok()).collect()
}

static ENDPOINT_PATTERNS: Lazy<Vec<Regex>> = Lazy::new(|| {
    compile(&[
        // Tauri command
        r"(?ms)#\[(?:tauri::command|pytauri::command)[^\]]*\]\s*(?:pub(?:\([^)]*\))?\s+)?(?:async\s+)?fn\s+([A-Za-z_][A-Za-z0-9_]*)(?-u:\b)",
        // Python FastAPI/Flask
        r"(?m)@(?:app|router)\.(?:get|post|put|patch|delete|websocket)\([^\n]*\)\s*(?:async\s+)?def\s+([A-Za-z_][A-Za-z0-9_]*)(?-u:\b)",
        // TypeScript/JavaScript 装饰器（Express/NestJS）
        r"(?m)@(?:Get|Post|Put|Patch|Delete|Controller)\([^\n]*\)\s*(?:async\s+)?(?:function\s+)?([A-Za-z_$][A-Za-z0-9_$]*)(?-u:\b)",
    ])
});

static DEFINITION_PATTERNS: Lazy<Vec<Regex>> = Lazy::new(|| {
    compile(&[
        // Rust
        r"(?m)^\s*(?:pub(?:\([^)]*\))?\s+)?(?:async\s+)?(?:fn|struct|enum|trait|type|const|static)\s+([A-Za-z_][A-Za-z0-9_]*)(?-u:\b)",
        // Python
        r"(?m)^\s*(?:async\s+)?(?:def|class)\s+([A-Za-z_][A-Za-z0-9_]*)(?-u:\b)",
        // TypeScript/JavaScript
        r"(?m)^\s*(?:export\s+)?(?:default\s+)?(?:async\s+)?(?:function|class|interface|type|enum)\s+([A-Za-z_$][A-Za-z0-9_$]*)(?-u:\b)",
        r"(?m)^\s*(?:export\s+)?(?:const|let|var)\s+([A-Za-z_$][A-Za-z0-9_$]*)\s*=",
        // 以下是后加的 Java/Kotlin/Go/C# 模式；只追加在已有模式之后，已有语言的输出不变。
        // Java/C#：带修饰符的类型声明（`public class X`、`internal sealed record X`）。无修饰符的 `class X` 已被上面的模式覆盖。
        r"(?m)^\s*(?:@[A-Za-z_][A-Za-z0-9_.]*(?:\([^)\n]*\))?\s+)*(?:(?:public|protected|private|internal|abstract|final|static|sealed|partial|strictfp|non-sealed|unsafe|readonly)\s+)+(?:class|interface|enum|record(?:\s+struct)?|struct)\s+([A-Za-z_][A-Za-z0-9_]*)(?-u:\b)",
        // Java：`@interface X` 注解定义。
        r"(?m)^\s*(?:(?:public|protected|private|abstract|static)\s+)*@interface\s+([A-Za-z_][A-Za-z0-9_]*)(?-u:\b)",
        // Java 无修饰符的 `record X(`（`record` 不是关键字，要求紧跟括号避免误伤普通词）。
        r"(?m)^\s*record\s+([A-Za-z_][A-Za-z0-9_]*)\s*[(<]",
        // Kotlin：带修饰符的 class/interface/object，以及 `fun`（含扩展函数）。
        r"(?m)^\s*(?:(?:public|private|protected|internal|open|abstract|final|sealed|data|enum|annotation|inner|value|inline|fun)\s+)*(?:class|interface|object)\s+([A-Za-z_][A-Za-z0-9_]*)(?-u:\b)",
        r"(?m)^\s*(?:(?:public|private|protected|internal|open|abstract|final|override|suspend|inline|operator|infix|tailrec|external)\s+)*fun\s+(?:<[^>\n]+>\s+)?(?:[A-Za-z_][A-Za-z0-9_<>?,.\s]*\.)?([A-Za-z_][A-Za-z0-9_]*)\s*\(",
        // Go：函数/方法与 struct、interface 类型。
        r"(?m)^func\s+(?:\([^)\n]*\)\s*)?([A-Za-z_][A-Za-z0-9_]*)\s*[\[(]",
        r"(?m)^type\s+([A-Za-z_][A-Za-z0-9_]*)\s+(?:struct|interface)\b",
    ])
});

/// Java / C# 方法声明：`[修饰符]+ 返回类型 名字(`。捕获 1 = 返回类型，2 = 方法名；
/// 返回类型是 `async` 等 TypeScript 关键字的行不是 JVM/C# 方法（避免把 TS 类里的方法重复记一遍）。
static METHOD_PATTERN: Lazy<Option<Regex>> = Lazy::new(|| {
    Regex::new(
        r"(?m)^[ \t]*(?:@[A-Za-z_][A-Za-z0-9_.]*(?:\([^)\n]*\))?[ \t]+)*(?:(?:public|protected|private|internal|static|final|abstract|synchronized|native|default|virtual|override|sealed|async|readonly|extern|unsafe|new)[ \t]+)+(?:<[^>\n]+>[ \t]+)?([A-Za-z_][A-Za-z0-9_<>\[\],.?]*)[ \t]+([A-Za-z_][A-Za-z0-9_]*)[ \t]*\(",
    )
    .ok()
});

const NOT_A_RETURN_TYPE: &[&str] = &[
    "async",
    "function",
    "get",
    "set",
    "return",
    "new",
    "await",
    "else",
    "throw",
    "case",
    "static",
    "public",
    "private",
    "protected",
    "override",
    "virtual",
    "readonly",
    "abstract",
];
const NOT_A_METHOD_NAME: &[&str] = &[
    "if",
    "for",
    "while",
    "switch",
    "catch",
    "return",
    "synchronized",
    "using",
    "lock",
];

/// 提取 chunk 内的标识符，按 `(identifier, kind)` 去重；已是 endpoint 的名字不再记 definition。
pub fn extract_symbols(content: &str, start_line: u32, end_line: u32) -> Vec<SymbolOccurrence> {
    let mut symbols: Vec<SymbolOccurrence> = Vec::new();
    let has = |symbols: &[SymbolOccurrence], id: &str, kind: SymbolKind| {
        symbols.iter().any(|s| s.kind == kind && s.identifier == id)
    };

    for re in ENDPOINT_PATTERNS.iter() {
        for caps in re.captures_iter(content) {
            let Some(id) = caps.get(1).map(|m| m.as_str()) else {
                continue;
            };
            if id.chars().count() >= 2 && !has(&symbols, id, SymbolKind::Endpoint) {
                symbols.push(SymbolOccurrence {
                    identifier: id.to_string(),
                    kind: SymbolKind::Endpoint,
                    start_line,
                    end_line,
                });
            }
        }
    }
    for re in DEFINITION_PATTERNS.iter() {
        for caps in re.captures_iter(content) {
            let Some(id) = caps.get(1).map(|m| m.as_str()) else {
                continue;
            };
            if id.chars().count() >= 2
                && !has(&symbols, id, SymbolKind::Endpoint)
                && !has(&symbols, id, SymbolKind::Definition)
            {
                symbols.push(SymbolOccurrence {
                    identifier: id.to_string(),
                    kind: SymbolKind::Definition,
                    start_line,
                    end_line,
                });
            }
        }
    }
    if let Some(re) = METHOD_PATTERN.as_ref() {
        for caps in re.captures_iter(content) {
            let (Some(ret), Some(id)) = (
                caps.get(1).map(|m| m.as_str()),
                caps.get(2).map(|m| m.as_str()),
            ) else {
                continue;
            };
            if NOT_A_RETURN_TYPE.contains(&ret)
                || NOT_A_METHOD_NAME.contains(&id)
                || id.chars().count() < 2
                || has(&symbols, id, SymbolKind::Endpoint)
                || has(&symbols, id, SymbolKind::Definition)
            {
                continue;
            }
            symbols.push(SymbolOccurrence {
                identifier: id.to_string(),
                kind: SymbolKind::Definition,
                start_line,
                end_line,
            });
        }
    }
    symbols
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ids(symbols: &[SymbolOccurrence], kind: SymbolKind) -> Vec<&str> {
        symbols
            .iter()
            .filter(|s| s.kind == kind)
            .map(|s| s.identifier.as_str())
            .collect()
    }

    #[test]
    fn tauri_endpoint_不重复记为定义() {
        let src = "#[tauri::command]\npub async fn delete_profile(id: u32) {}\n\nstruct Profile {}\nfn helper() {}\n";
        let s = extract_symbols(src, 3, 9);
        assert_eq!(ids(&s, SymbolKind::Endpoint), vec!["delete_profile"]);
        assert_eq!(ids(&s, SymbolKind::Definition), vec!["Profile", "helper"]);
        assert!(s.iter().all(|x| x.start_line == 3 && x.end_line == 9));
    }

    #[test]
    fn python_fastapi() {
        let src = "@router.get(\"/x\")\nasync def list_x():\n    pass\n\nclass Foo:\n    def bar(self): ...\n";
        let s = extract_symbols(src, 1, 6);
        assert_eq!(ids(&s, SymbolKind::Endpoint), vec!["list_x"]);
        assert_eq!(ids(&s, SymbolKind::Definition), vec!["Foo", "bar"]);
    }

    #[test]
    fn ts_定义与_const() {
        let src = "export interface User {}\nexport const handler = () => {}\nexport default async function main() {}\nlet a = 1\n";
        let s = extract_symbols(src, 1, 4);
        assert_eq!(
            ids(&s, SymbolKind::Definition),
            vec!["User", "main", "handler"]
        );
    }

    #[test]
    fn 含非_ascii_内容照常提取() {
        let src = "// 中文注释 🚀\nfn 处理() {}\npub struct Config {}\nclass Foo:\n    def bar(self): ...\n";
        let s = extract_symbols(src, 1, 5);
        assert_eq!(
            ids(&s, SymbolKind::Definition),
            vec!["Config", "Foo", "bar"]
        );
    }

    #[test]
    fn java_类型与方法() {
        let src = "package a;\n@Component\npublic class JmsfBCryptServiceImpl implements PasswordService {\n    @Override\n    public String encode(String raw) {\n        return raw;\n    }\n    private static <T> List<T> toList(T t) { return null; }\n}\npublic @interface CestcIgnore {}\npublic enum Mode { A }\nrecord Point(int x, int y) {}\n";
        let s = extract_symbols(src, 1, 12);
        let defs = ids(&s, SymbolKind::Definition);
        for expect in [
            "JmsfBCryptServiceImpl",
            "encode",
            "toList",
            "CestcIgnore",
            "Mode",
            "Point",
        ] {
            assert!(defs.contains(&expect), "{expect} 不在 {defs:?}");
        }
        // return/if 之类不是方法名。
        let none = extract_symbols("    if (x) {\n    return foo(1);\n    }\n", 1, 3);
        assert!(none.is_empty(), "{none:?}");
    }

    #[test]
    fn kotlin_go_csharp() {
        let kt = "data class User(val id: Int)\nobject Registry {}\ninternal suspend fun loadUser(id: Int): User = TODO()\nfun String.shout(): String = this\n";
        let found = extract_symbols(kt, 1, 4);
        let defs = ids(&found, SymbolKind::Definition);
        for expect in ["User", "Registry", "loadUser", "shout"] {
            assert!(defs.contains(&expect), "{expect} 不在 {defs:?}");
        }
        let go = "type Server struct {\n}\nfunc (s *Server) Handle(w http.ResponseWriter) {}\nfunc main() {}\ntype Reader interface {\n}\n";
        let found = extract_symbols(go, 1, 6);
        let defs = ids(&found, SymbolKind::Definition);
        for expect in ["Server", "Handle", "main", "Reader"] {
            assert!(defs.contains(&expect), "{expect} 不在 {defs:?}");
        }
        let cs = "public sealed class OrderService : IOrderService\n{\n    public async Task<Order> GetOrderAsync(int id)\n    {\n    }\n    internal static string Format(Order o) { return \"\"; }\n}\npublic record struct Money(decimal V);\n";
        let found = extract_symbols(cs, 1, 8);
        let defs = ids(&found, SymbolKind::Definition);
        for expect in ["OrderService", "GetOrderAsync", "Format", "Money"] {
            assert!(defs.contains(&expect), "{expect} 不在 {defs:?}");
        }
    }

    #[test]
    fn 现有语言的输出不受新增模式影响() {
        // Rust / Python / TypeScript 的典型代码：新增模式不得多记标识符（TS 类方法用 async/public 修饰也不算）。
        let rs = "pub fn run() {}\nimpl Foo {\n    pub async fn go(&self) {}\n}\n";
        assert_eq!(
            ids(&extract_symbols(rs, 1, 4), SymbolKind::Definition),
            vec!["run", "go"]
        );
        let ts = "export class Alpha {\n  public async load(id: string) {}\n  private static make(x: number) {}\n}\n";
        assert_eq!(
            ids(&extract_symbols(ts, 1, 4), SymbolKind::Definition),
            vec!["Alpha"]
        );
        let py = "class Foo:\n    def bar(self): ...\n";
        assert_eq!(
            ids(&extract_symbols(py, 1, 2), SymbolKind::Definition),
            vec!["Foo", "bar"]
        );
    }

    #[test]
    fn nest_装饰器() {
        let s = extract_symbols("@Get('/a')\nasync findAll() {}\n", 1, 2);
        assert_eq!(ids(&s, SymbolKind::Endpoint), vec!["findAll"]);
    }
}
