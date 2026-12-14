//! 从 chunk 内容提取标识符（对应 Python `infrastructure/persistence/symbol_extractor.py`）。
//!
//! 多语言正则：ENDPOINT（tauri command、FastAPI/Flask、NestJS 装饰器）与 DEFINITION（函数/类/结构体等）。
//!
//! 规则按文件语言分组（[`extract_symbols_for_path`]）：早先所有模式对所有语言生效，JS 的 `const|let|var x =`
//! 把 Rust 的 `let ssh = …`、测试里缩进的 `const todo = …` 这类局部变量都记成了定义（openidea 的 `ssh` 有 65 处），
//! Rust 的 `const|static` 模式又把 Java 的 `static final int` 记成 `final`、C 的 `static int` 记成 `int`。
//! 现在：
//! - `let/const/var` 只在 JS/TS（含 Vue/Svelte）里记，且只认顶格（模块顶层）或 `export` 的声明；
//!   Go 只认顶格的包级 `const/var`；Rust 只认带类型标注的 `const/static` 条目；其它语言一律不记变量。
//! - Java/C# 补上无修饰符的方法声明（接口方法、Feign/Mapper 方法）与带空格的泛型返回类型；
//!   C# 类型声明认特性 `[X]` 与 `internal/partial/file` 等修饰符；Kotlin 补 `typealias`。
//! - 端点模式按语言启用（Java 里 `@Controller("x") public class` 曾被记成名为 `public` 的端点）。
//! - 没有专门规则的语言（C/C++、PHP、Markdown 文档里的代码块等）用通用规则：原有的类型/函数模式，去掉变量类。
//! - 「不可能是定义名」的排除表按语言给出（`Rules::reject`）：只排除该语言的模式确实会误捕的词
//!   （JS/TS 的 `class extends Base`、`const enum`，通用规则里 C++ 的 `enum class` 等）。Python 的 `def static():`、
//!   Go 的 `func fn()` 这类合法定义照常提取。
//! - JS/TS 标识符可以含 `$`：模式末尾不再接 ASCII 词边界（`foo$` 后的 `\b` 会让匹配回退成 `foo`），
//!   字符类贪婪匹配本身就取到完整的标识符。
//!
//! 规则有任何改动都要把 [`SYMBOL_RULES_VERSION`] 加一：服务启动时据此从已存的 chunk 正文回填存量符号。

use oce_core::symbols::{SymbolKind, SymbolOccurrence};
use once_cell::sync::Lazy;
use regex::Regex;

use crate::lang::detect_language;

/// 提取规则版本。1 = 早先「所有模式对所有语言生效」的规则；2 = 按语言分组（本模块说明）；
/// 3 = 「不可能是定义名」的排除表按语言限定（Python/Go 等不再误删 `static`、`fn` 之类的合法定义名），
/// JS/TS 标识符结尾支持 `$`；4 = JS/TS 声明模式的关键字与名字之间不再跨行（无分号写法里单独成行的 `type`
/// 不会把下一行的 `const` 记成定义），排除表只对声明模式生效（非严格模式的 `var implements = 3` 照常提取）；
/// 5 = 恢复保留字（`function` / `class` / `interface` / `enum` / `const enum`）后名字换行的合法写法，
/// `const enum` 只由声明模式提取、绑定模式排除 `enum`（换行 / 夹注释时不再把 `enum` 记成变量名）。
/// 只能增大：库里记录的已完成版本与它不同时，服务启动后在后台按新规则重写全部 blob 的符号。
pub const SYMBOL_RULES_VERSION: i64 = 5;

/// 词边界一律用 ASCII 版 `(?-u:\b)`：Unicode 版 `\b` 会让 regex 的 DFA 在遇到任何非 ASCII 字节（中文注释、
/// 字符串里的 emoji）时放弃，整段退回逐位置回溯的慢路径（剖析里占索引 CPU 近 9%）。标识符本身只含 ASCII，
/// 唯一的行为差别是「标识符后紧跟非 ASCII 字母」这种几乎不存在的写法。
fn compile(pattern: &str) -> Option<Regex> {
    // 固定模式；编译失败只丢弃该项，不 panic。
    Regex::new(pattern).ok()
}

/// Java/Kotlin 注解（可带一层不跨行的参数），后接空白。
const ANNOTATION: &str = r"@[A-Za-z_][A-Za-z0-9_.]*(?:\([^)\n]*\))?\s+";
/// Java/C# 返回类型：限定名 + 可选泛型实参（允许空格与嵌套，不跨括号/分号/等号/换行）+ 可空 + 数组。
/// 早先的写法不允许空格，`Map<String, Object> toMap()` 这类返回类型的方法全被漏掉。
const RETURN_TYPE: &str = r"[A-Za-z_][A-Za-z0-9_.]*(?:<[^()\n;=]*>)?\??(?:\[\])*\??";

/// 一条定义/端点模式：捕获组 1 是名字。方法模式另有捕获组（返回类型在 1、名字在 2），见 [`Method`]。
type Pattern = Lazy<Option<Regex>>;

// ---------------------------------------------------------------- 端点

static TAURI_ENDPOINT: Pattern = Lazy::new(|| {
    compile(
        r"(?ms)#\[(?:tauri::command|pytauri::command)[^\]]*\]\s*(?:pub(?:\([^)]*\))?\s+)?(?:async\s+)?fn\s+([A-Za-z_][A-Za-z0-9_]*)(?-u:\b)",
    )
});
/// Python FastAPI/Flask（`pytauri` 命令也可能写在 Python 里，同样由 Tauri 模式覆盖）。
static PY_ENDPOINT: Pattern = Lazy::new(|| {
    compile(
        r"(?m)@(?:app|router)\.(?:get|post|put|patch|delete|websocket)\([^\n]*\)\s*(?:async\s+)?def\s+([A-Za-z_][A-Za-z0-9_]*)(?-u:\b)",
    )
});
/// TypeScript/JavaScript 装饰器（Express/NestJS）。
static NEST_ENDPOINT: Pattern = Lazy::new(|| {
    compile(
        r"(?m)@(?:Get|Post|Put|Patch|Delete|Controller)\([^\n]*\)\s*(?:async\s+)?(?:function\s+)?([A-Za-z_$][A-Za-z0-9_$]*)",
    )
});

// ---------------------------------------------------------------- 定义

/// Rust 条目：`fn/struct/enum/trait/type`，可带 `pub(..)`、`async/const/unsafe/default`、`extern "C"`。
/// 早先 `pub const fn new` 会被 `const` 分支记成名为 `fn` 的定义；`const/static` 现在单独要求类型标注。
static RUST_ITEM: Pattern = Lazy::new(|| {
    compile(
        r#"(?m)^\s*(?:pub(?:\([^)]*\))?\s+)?(?:(?:async|const|unsafe|default)\s+)*(?:extern\s+"[^"\n]*"\s+)?(?:fn|struct|enum|trait|type)\s+([A-Za-z_][A-Za-z0-9_]*)(?-u:\b)"#,
    )
});
/// Rust `const/static` 条目（必带 `: 类型`，与 `const fn`、局部 `let` 区分）。
static RUST_CONST: Pattern = Lazy::new(|| {
    compile(
        r"(?m)^\s*(?:pub(?:\([^)]*\))?\s+)?(?:const|static)\s+(?:mut\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*:",
    )
});
static RUST_MACRO: Pattern =
    Lazy::new(|| compile(r"(?m)^\s*macro_rules!\s*([A-Za-z_][A-Za-z0-9_]*)(?-u:\b)"));

static PY_DEF: Pattern =
    Lazy::new(|| compile(r"(?m)^\s*(?:async\s+)?(?:def|class)\s+([A-Za-z_][A-Za-z0-9_]*)(?-u:\b)"));
/// Python 3.12 `type X = …` 类型别名（早先经 TS 的 `type` 模式记录，分组后单独保留）。
static PY_TYPE_ALIAS: Pattern =
    Lazy::new(|| compile(r"(?m)^\s*type\s+([A-Za-z_][A-Za-z0-9_]*)\s*(?:\[[^\]\n]*\])?\s*="));

/// JS/TS 声明：`function/class/interface/type/enum/namespace`，可带 `export/default/declare/abstract/async`、
/// `const enum`、生成器 `function*`。任意缩进都算（嵌套函数也是定义）。`type` / `namespace` 是上下文关键字，
/// 与名字之间只允许空格 / 制表符（语法上它们与名字之间也不能换行）：无分号的写法
/// `const value =\n  type\nconst next = 2` 里单独成行的 `type` 不能把下一行的 `const` 当成名字。
/// 其余是保留字（`function` / `class` / `interface` / `enum` / `const enum`），名字可以换到下一行
/// （`export default function\nfetchValue() {}` 合法），所以后面用 `\s+`。
static SCRIPT_DECL: Pattern = Lazy::new(|| {
    compile(
        r"(?m)^[ \t]*(?:export[ \t]+)?(?:default[ \t]+)?(?:declare[ \t]+)?(?:abstract[ \t]+)?(?:async[ \t]+)?(?:(?:const[ \t]+enum|function\*?|class|interface|enum)\s+|(?:type|namespace)[ \t]+)([A-Za-z_$][A-Za-z0-9_$]*)",
    )
});
/// JS/TS 模块顶层的 `const/let/var`：只认顶格的行。函数体、`describe(() => { … })` 里的局部变量都有缩进；
/// 切块保留原文缩进，所以按行首判断在 chunk 内同样成立。
static SCRIPT_TOP_BINDING: Pattern = Lazy::new(|| {
    compile(r"(?m)^(?:declare[ \t]+)?(?:const|let|var)[ \t]+([A-Za-z_$][A-Za-z0-9_$]*)")
});
/// `export const/let/var`：任意缩进（`namespace`/`declare module` 里的导出成员）。
static SCRIPT_EXPORT_BINDING: Pattern = Lazy::new(|| {
    compile(
        r"(?m)^[ \t]*export[ \t]+(?:declare[ \t]+)?(?:const|let|var)[ \t]+([A-Za-z_$][A-Za-z0-9_$]*)",
    )
});

/// Java 类型声明：`class/interface/enum/@interface`，可带注解与任意修饰符（含包级可见的无修饰符写法）。
static JAVA_TYPE: Pattern = Lazy::new(|| {
    compile(&format!(
        r"(?m)^\s*(?:{ANNOTATION})*(?:(?:public|protected|private|abstract|final|static|sealed|non-sealed|strictfp)\s+)*(?:class|interface|enum|@interface)\s+([A-Za-z_][A-Za-z0-9_]*)(?-u:\b)"
    ))
});
/// Java `record X(`：`record` 不是保留字，要求名字后紧跟参数列表或泛型，避免误伤普通词。
static JAVA_RECORD: Pattern = Lazy::new(|| {
    compile(&format!(
        r"(?m)^\s*(?:{ANNOTATION})*(?:(?:public|protected|private|abstract|final|static|sealed|non-sealed|strictfp)\s+)*record\s+([A-Za-z_][A-Za-z0-9_]*)[ \t]*[(<]"
    ))
});
/// C# 类型声明：可带特性 `[X]` 与修饰符；`record struct/class`。
static CSHARP_TYPE: Pattern = Lazy::new(|| {
    compile(
        r"(?m)^\s*(?:\[[^\]\n]*\]\s*)*(?:(?:public|protected|private|internal|abstract|static|sealed|partial|unsafe|readonly|ref|new|file)\s+)*(?:class|interface|enum|struct|record(?:\s+(?:struct|class))?)\s+([A-Za-z_][A-Za-z0-9_]*)(?-u:\b)",
    )
});
/// 通用规则里的 JVM/CLR 类型声明：早先对所有语言生效的那条（至少一个修饰符），保持不变。
static MODIFIED_TYPE: Pattern = Lazy::new(|| {
    compile(
        r"(?m)^\s*(?:@[A-Za-z_][A-Za-z0-9_.]*(?:\([^)\n]*\))?\s+)*(?:(?:public|protected|private|internal|abstract|final|static|sealed|partial|strictfp|non-sealed|unsafe|readonly)\s+)+(?:class|interface|enum|record(?:\s+struct)?|struct)\s+([A-Za-z_][A-Za-z0-9_]*)(?-u:\b)",
    )
});
static AT_INTERFACE: Pattern = Lazy::new(|| {
    compile(
        r"(?m)^\s*(?:(?:public|protected|private|abstract|static)\s+)*@interface\s+([A-Za-z_][A-Za-z0-9_]*)(?-u:\b)",
    )
});
static BARE_RECORD: Pattern =
    Lazy::new(|| compile(r"(?m)^\s*record\s+([A-Za-z_][A-Za-z0-9_]*)\s*[(<]"));

/// Kotlin：class/interface/object（含 `data/enum/annotation/sealed/value` 等修饰与注解）。
static KOTLIN_TYPE: Pattern = Lazy::new(|| {
    compile(&format!(
        r"(?m)^\s*(?:{ANNOTATION})*(?:(?:public|private|protected|internal|open|abstract|final|sealed|data|enum|annotation|inner|value|inline|fun|expect|actual)\s+)*(?:class|interface|object)\s+([A-Za-z_][A-Za-z0-9_]*)(?-u:\b)"
    ))
});
static KOTLIN_FUN: Pattern = Lazy::new(|| {
    compile(
        r"(?m)^\s*(?:(?:public|private|protected|internal|open|abstract|final|override|suspend|inline|operator|infix|tailrec|external)\s+)*fun\s+(?:<[^>\n]+>\s+)?(?:[A-Za-z_][A-Za-z0-9_<>?,.\s]*\.)?([A-Za-z_][A-Za-z0-9_]*)\s*\(",
    )
});
static KOTLIN_TYPEALIAS: Pattern = Lazy::new(|| {
    compile(
        r"(?m)^\s*(?:(?:public|private|protected|internal)\s+)?typealias\s+([A-Za-z_][A-Za-z0-9_]*)(?-u:\b)",
    )
});

/// Go：函数/方法（顶格）。
static GO_FUNC: Pattern =
    Lazy::new(|| compile(r"(?m)^func\s+(?:\([^)\n]*\)\s*)?([A-Za-z_][A-Za-z0-9_]*)\s*[\[(]"));
/// Go 类型声明：任何 `type X …`（struct、interface、函数类型、别名）。
static GO_TYPE: Pattern = Lazy::new(|| compile(r"(?m)^\s*type\s+([A-Za-z_][A-Za-z0-9_]*)(?-u:\b)"));
/// Go 包级 `const/var`（gofmt 保证函数体内有缩进，顶格即包级）。
static GO_TOP_VALUE: Pattern =
    Lazy::new(|| compile(r"(?m)^(?:const|var)[ \t]+([A-Za-z_][A-Za-z0-9_]*)(?-u:\b)"));

// ---------------------------------------------------------------- 方法

/// Java / C# 方法声明：`[注解]* [修饰符]+ [<泛型>] 返回类型 名字(`。捕获 1 = 返回类型，2 = 方法名；
/// 返回类型是 `async` 等 TypeScript 关键字的行不是 JVM/C# 方法（避免把 TS 类里的方法重复记一遍）。
static METHOD_PATTERN: Pattern = Lazy::new(|| {
    compile(&format!(
        r"(?m)^[ \t]*(?:@[A-Za-z_][A-Za-z0-9_.]*(?:\([^)\n]*\))?[ \t]+)*(?:(?:public|protected|private|internal|static|final|abstract|synchronized|native|default|virtual|override|sealed|async|readonly|extern|unsafe|new)[ \t]+)+(?:<[^>\n]+>[ \t]+)?({RETURN_TYPE})[ \t]+([A-Za-z_][A-Za-z0-9_]*)[ \t]*\("
    ))
});
/// Java / C# 无修饰符的方法声明（接口方法、Feign/Mapper 方法、包级可见方法）：有缩进的
/// `返回类型 名字(`。语句里「两个词 + 括号」的形状（`return foo(`、`throw new X(`、`yield f(`）由排除表挡掉。
static PLAIN_METHOD: Pattern = Lazy::new(|| {
    compile(&format!(
        r"(?m)^[ \t]+(?:@[A-Za-z_][A-Za-z0-9_.]*(?:\([^)\n]*\))?[ \t]+)*(?:<[^>\n]+>[ \t]+)?({RETURN_TYPE})[ \t]+([A-Za-z_][A-Za-z0-9_]*)[ \t]*\("
    ))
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
    // 以下只可能出现在无修饰符的语句里：
    "assert",
    "yield",
    "do",
    "goto",
    "import",
    "package",
    "delete",
    "typeof",
    "sizeof",
    "nameof",
    "select",
    "where",
    "from",
    "let",
    "var",
    "val",
    "const",
    "using",
    "lock",
    "in",
    "is",
    "as",
    "not",
    "and",
    "or",
    "when",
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
    "new",
    "throw",
    "await",
    "yield",
    "else",
    "case",
    "do",
    "try",
    "finally",
    "foreach",
    "typeof",
    "sizeof",
    "nameof",
    "when",
];
/// 通用规则的排除表：通用规则把各语言的模式混在一起用在语言未知的文件上，这些词在那里确实会被误捕
/// （C++ 的 `enum class Color` / `enum struct` 经 Rust 条目模式记成 `class` / `struct`，`public record class Foo`
/// 经 JVM 类型模式记成 `class`，文档里 JS 的 `class extends Base` 经 Python/JS 模式记成 `extends` 等），整体保留。
/// 有专门规则的语言用各自更窄的表（见 `Rules::reject`）。
const NOT_A_DEFINITION_NAME: &[&str] = &[
    "extends",
    "implements",
    "enum",
    "fn",
    "function",
    "const",
    "let",
    "var",
    "mut",
    "async",
    "class",
    "interface",
    "struct",
    "static",
];

/// JS/TS 的 `SCRIPT_DECL` 模式确实会误捕的词：匿名类表达式 `class extends Base` / TS `class implements I`。
/// 只对这一条声明模式生效（`Rules::pattern_reject`）：变量绑定模式里 `var implements = 3` 在非严格模式下合法，
/// 照常提取；`const enum Color` 由绑定模式自己跳过 `enum`（捕获 `Color`），不再靠排除表。
/// `async`、`static`、`type` 等在 JS 里是合法的绑定名（`const async = require('async')`），不排除。
/// 保留字（`class` / `function` 等）后名字可以换行，所以下一行开头的声明关键字也会被捕获成名字
/// （`const x =\n  class\nconst y = 1`）：它们是保留字，不可能是定义名。
const SCRIPT_DECL_REJECT: &[&str] = &[
    "extends",
    "implements",
    "const",
    "let",
    "var",
    "export",
    "import",
    "function",
    "class",
    "default",
    "return",
];
/// JS/TS 变量绑定模式在 `const enum` 之后换行 / 夹注释时会误捕的保留字 `enum`。
const SCRIPT_BINDING_REJECT: &[&str] = &["enum"];
/// C# 类型声明的关键字：`record struct` / `record class` 的可选部分回退时可能被捕获为名字；C# 标识符不带 `@`
/// 时不可能是这两个关键字，排除没有误伤。
const CSHARP_REJECT: &[&str] = &["class", "struct"];

/// 一种语言的规则：端点模式、定义模式（捕获 1 = 名字）、方法模式（捕获 1 = 返回类型、2 = 名字）。
struct Rules {
    endpoints: &'static [&'static Pattern],
    definitions: &'static [&'static Pattern],
    methods: &'static [&'static Pattern],
    /// 定义模式捕获到这些词时不记（只列该语言的模式确实会误捕的词；只限某个模式的见 `pattern_reject`）。Python、Go、Rust、Java、Kotlin 的模式
    /// 都以声明关键字开头、名字位置不可能是本语言的关键字，排除表为空：`def static():`、`def interface():`、
    /// `func fn()` 都是合法定义。端点与方法模式不看这张表（方法另有返回类型 / 方法名的排除表）。
    reject: &'static [&'static str],
    /// 只对指定的定义模式生效的排除表（按模式的静态地址匹配）：同一语言里有的词只在某个模式的捕获位置不可能是定义名。
    pattern_reject: &'static [(&'static Pattern, &'static [&'static str])],
}

static RUST_RULES: Rules = Rules {
    endpoints: &[&TAURI_ENDPOINT],
    definitions: &[&RUST_ITEM, &RUST_CONST, &RUST_MACRO],
    methods: &[],
    reject: &[],
    pattern_reject: &[],
};
static PYTHON_RULES: Rules = Rules {
    endpoints: &[&TAURI_ENDPOINT, &PY_ENDPOINT],
    definitions: &[&PY_DEF, &PY_TYPE_ALIAS],
    methods: &[],
    reject: &[],
    pattern_reject: &[],
};
static SCRIPT_RULES: Rules = Rules {
    endpoints: &[&NEST_ENDPOINT],
    definitions: &[&SCRIPT_DECL, &SCRIPT_TOP_BINDING, &SCRIPT_EXPORT_BINDING],
    methods: &[],
    reject: &[],
    pattern_reject: &[
        (&SCRIPT_DECL, SCRIPT_DECL_REJECT),
        // `const enum Color`（名字在下一行、或夹着注释时更是如此）会让绑定模式把 `enum` 当成变量名；
        // `enum` 是保留字，不可能是绑定名。`const enum` 本身由 `SCRIPT_DECL` 提取。
        (&SCRIPT_TOP_BINDING, SCRIPT_BINDING_REJECT),
        (&SCRIPT_EXPORT_BINDING, SCRIPT_BINDING_REJECT),
    ],
};
static JAVA_RULES: Rules = Rules {
    endpoints: &[],
    definitions: &[&JAVA_TYPE, &JAVA_RECORD],
    methods: &[&METHOD_PATTERN, &PLAIN_METHOD],
    reject: &[],
    pattern_reject: &[],
};
static KOTLIN_RULES: Rules = Rules {
    endpoints: &[],
    definitions: &[&KOTLIN_TYPE, &KOTLIN_FUN, &KOTLIN_TYPEALIAS],
    methods: &[],
    reject: &[],
    pattern_reject: &[],
};
static CSHARP_RULES: Rules = Rules {
    endpoints: &[],
    definitions: &[&CSHARP_TYPE],
    methods: &[&METHOD_PATTERN, &PLAIN_METHOD],
    reject: CSHARP_REJECT,
    pattern_reject: &[],
};
static GO_RULES: Rules = Rules {
    endpoints: &[],
    definitions: &[&GO_FUNC, &GO_TYPE, &GO_TOP_VALUE],
    methods: &[],
    reject: &[],
    pattern_reject: &[],
};
/// 通用规则（语言未知或没有专门规则）：早先的全部模式，去掉 `let/const/var` 与 Rust 的 `const/static`。
static GENERIC_RULES: Rules = Rules {
    endpoints: &[&TAURI_ENDPOINT, &PY_ENDPOINT, &NEST_ENDPOINT],
    definitions: &[
        &RUST_ITEM,
        &PY_DEF,
        &SCRIPT_DECL,
        &MODIFIED_TYPE,
        &AT_INTERFACE,
        &BARE_RECORD,
        &KOTLIN_TYPE,
        &KOTLIN_FUN,
        &GO_FUNC,
    ],
    methods: &[&METHOD_PATTERN],
    reject: NOT_A_DEFINITION_NAME,
    pattern_reject: &[],
};

/// 已编译成功的模式（编译失败的已在 [`compile`] 里丢弃为 `None`）。
fn compiled(patterns: &'static [&'static Pattern]) -> impl Iterator<Item = &'static Regex> {
    patterns.iter().filter_map(|p| Option::as_ref(&**p))
}

/// 语言标识（[`detect_language`] 的取值）到规则。
fn rules_for(language: Option<&str>) -> &'static Rules {
    match language {
        Some("rust") => &RUST_RULES,
        Some("python") => &PYTHON_RULES,
        Some("javascript" | "jsx" | "typescript" | "tsx" | "vue" | "svelte") => &SCRIPT_RULES,
        Some("java") => &JAVA_RULES,
        Some("kotlin") => &KOTLIN_RULES,
        Some("csharp") => &CSHARP_RULES,
        Some("go") => &GO_RULES,
        _ => &GENERIC_RULES,
    }
}

/// 提取 chunk 内的标识符（语言未知，用通用规则）。
pub fn extract_symbols(content: &str, start_line: u32, end_line: u32) -> Vec<SymbolOccurrence> {
    extract_symbols_for_language(None, content, start_line, end_line)
}

/// 按文件路径推断语言再提取；建索引与存量回填都走这里，保证同一份正文得到同样的结果。
pub fn extract_symbols_for_path(
    path: &str,
    content: &str,
    start_line: u32,
    end_line: u32,
) -> Vec<SymbolOccurrence> {
    extract_symbols_for_language(detect_language(path), content, start_line, end_line)
}

/// 按语言规则提取，按 `(identifier, kind)` 去重；已是 endpoint 的名字不再记 definition。
pub fn extract_symbols_for_language(
    language: Option<&str>,
    content: &str,
    start_line: u32,
    end_line: u32,
) -> Vec<SymbolOccurrence> {
    let rules = rules_for(language);
    let mut symbols: Vec<SymbolOccurrence> = Vec::new();
    let has = |symbols: &[SymbolOccurrence], id: &str, kind: SymbolKind| {
        symbols.iter().any(|s| s.kind == kind && s.identifier == id)
    };
    let push = |symbols: &mut Vec<SymbolOccurrence>, id: &str, kind: SymbolKind| {
        symbols.push(SymbolOccurrence {
            identifier: id.to_string(),
            kind,
            start_line,
            end_line,
        });
    };

    for re in compiled(rules.endpoints) {
        for caps in re.captures_iter(content) {
            let Some(id) = caps.get(1).map(|m| m.as_str()) else {
                continue;
            };
            if id.chars().count() >= 2 && !has(&symbols, id, SymbolKind::Endpoint) {
                push(&mut symbols, id, SymbolKind::Endpoint);
            }
        }
    }
    for pattern in rules.definitions {
        let Some(re) = Option::as_ref(&**pattern) else {
            continue;
        };
        let extra: &[&str] = rules
            .pattern_reject
            .iter()
            .find(|(p, _)| std::ptr::eq(*p, *pattern))
            .map_or(&[], |(_, words)| *words);
        for caps in re.captures_iter(content) {
            let Some(id) = caps.get(1).map(|m| m.as_str()) else {
                continue;
            };
            if id.chars().count() >= 2
                && !rules.reject.contains(&id)
                && !extra.contains(&id)
                && !has(&symbols, id, SymbolKind::Endpoint)
                && !has(&symbols, id, SymbolKind::Definition)
            {
                push(&mut symbols, id, SymbolKind::Definition);
            }
        }
    }
    for re in compiled(rules.methods) {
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
            push(&mut symbols, id, SymbolKind::Definition);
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

    fn defs_of(path: &str, src: &str) -> Vec<String> {
        extract_symbols_for_path(path, src, 1, 1)
            .into_iter()
            .filter(|s| s.kind == SymbolKind::Definition)
            .map(|s| s.identifier)
            .collect()
    }

    fn assert_has(defs: &[String], expect: &[&str]) {
        for e in expect {
            assert!(defs.iter().any(|d| d == e), "{e} 不在 {defs:?}");
        }
    }

    fn assert_lacks(defs: &[String], absent: &[&str]) {
        for a in absent {
            assert!(!defs.iter().any(|d| d == a), "{a} 不应出现在 {defs:?}");
        }
    }

    #[test]
    fn 所有模式都能编译() {
        for rules in [
            &RUST_RULES,
            &PYTHON_RULES,
            &SCRIPT_RULES,
            &JAVA_RULES,
            &KOTLIN_RULES,
            &CSHARP_RULES,
            &GO_RULES,
            &GENERIC_RULES,
        ] {
            for list in [rules.endpoints, rules.definitions, rules.methods] {
                assert_eq!(compiled(list).count(), list.len());
            }
        }
    }

    #[test]
    fn tauri_endpoint_不重复记为定义() {
        let src = "#[tauri::command]\npub async fn delete_profile(id: u32) {}\n\nstruct Profile {}\nfn helper() {}\n";
        let s = extract_symbols_for_path("src/commands.rs", src, 3, 9);
        assert_eq!(ids(&s, SymbolKind::Endpoint), vec!["delete_profile"]);
        assert_eq!(ids(&s, SymbolKind::Definition), vec!["Profile", "helper"]);
        assert!(s.iter().all(|x| x.start_line == 3 && x.end_line == 9));
        // 语言未知时（通用规则）结果相同。
        assert_eq!(extract_symbols(src, 3, 9), s);
    }

    #[test]
    fn python_fastapi() {
        let src = "@router.get(\"/x\")\nasync def list_x():\n    pass\n\nclass Foo:\n    def bar(self): ...\n";
        let s = extract_symbols_for_path("app/api.py", src, 1, 6);
        assert_eq!(ids(&s, SymbolKind::Endpoint), vec!["list_x"]);
        assert_eq!(ids(&s, SymbolKind::Definition), vec!["Foo", "bar"]);
        assert_eq!(extract_symbols(src, 1, 6), s);
        // 局部变量从来不是定义；3.12 的类型别名保留。
        let defs = defs_of(
            "a.py",
            "type Vector = list[float]\ndef connect():\n    ssh = paramiko.SSHClient()\n    let = 1\n",
        );
        assert_eq!(defs, ["connect", "Vector"]);
    }

    #[test]
    fn ts_定义与_const() {
        let src = "export interface User {}\nexport const handler = () => {}\nexport default async function main() {}\nlet a = 1\n";
        let s = extract_symbols_for_path("src/a.ts", src, 1, 4);
        assert_eq!(
            ids(&s, SymbolKind::Definition),
            vec!["User", "main", "handler"]
        );
    }

    #[test]
    fn 脚本语言只记顶层或导出的变量() {
        let src = "import { x } from 'y'\nconst store = createStore()\nlet counter: number = 0\nvar legacy = 1\nexport let exported = 2\nconst enum Color { Red }\nexport const typed: Foo = make()\n\ndescribe('todo', () => {\n  const todo = createTodo()\n  let count = 0\n  var tmp = 1\n})\nfunction run() {\n    const local = 1\n    for (let i = 0; i < 3; i++) {}\n}\nnamespace NS {\n  export const member = 1\n  const hidden = 2\n}\nexport default class extends Base {}\n";
        for path in ["a.ts", "a.tsx", "a.js", "a.jsx", "a.mjs"] {
            let defs = defs_of(path, src);
            assert_has(
                &defs,
                &[
                    "store", "counter", "legacy", "exported", "Color", "typed", "run", "NS",
                    "member",
                ],
            );
            assert_lacks(
                &defs,
                &[
                    "todo",
                    "count",
                    "tmp",
                    "local",
                    "hidden",
                    "enum",
                    "extends",
                    "createTodo",
                ],
            );
        }
    }

    #[test]
    fn vue_与_svelte_的脚本按_js_规则() {
        let vue = "<template>\n  <div class=\"x\">{{ title }}</div>\n</template>\n<script setup lang=\"ts\">\nconst visible = ref(false)\nfunction open() {\n  const inner = 1\n}\n</script>\n";
        let defs = defs_of("src/Dialog.vue", vue);
        assert_eq!(defs, ["open", "visible"]);
        let svelte = "<script>\n  export let name\nlet count = 0\n</script>\n<h1>{name}</h1>\n";
        assert_eq!(defs_of("App.svelte", svelte), ["count", "name"]);
    }

    /// openidea Q03 的形状：Rust 函数里的 `let ssh = …` 不是定义；`const/static/macro_rules` 条目是。
    #[test]
    fn rust_局部变量不再记为定义() {
        let src = "pub const MAX_RETRY: u32 = 3;\nstatic mut COUNTER: usize = 0;\npub(crate) static INSTANCE: OnceCell<Pool> = OnceCell::new();\npub const fn new_pool() -> Pool { Pool }\npub unsafe extern \"C\" fn ffi_entry() {}\nmacro_rules! sftp_try { () => {} }\npub async fn connect(host: &str) -> Result<()> {\n    let ssh = Session::new()?;\n    let mut sftp = ssh.sftp()?;\n    const LOCAL_LIMIT: usize = 8;\n    Ok(())\n}\n";
        let defs = defs_of("src/ssh.rs", src);
        assert_has(
            &defs,
            &[
                "MAX_RETRY",
                "COUNTER",
                "INSTANCE",
                "new_pool",
                "ffi_entry",
                "sftp_try",
                "connect",
                "LOCAL_LIMIT",
            ],
        );
        assert_lacks(&defs, &["ssh", "sftp", "fn"]);
        // 语言未知（通用规则）同样不记 `let`。
        let generic = extract_symbols("let ssh = connect();\n    let sftp = 1;\n", 1, 2);
        assert!(generic.is_empty(), "{generic:?}");
    }

    #[test]
    fn java_类型与方法() {
        let src = "package a;\n@Component\npublic class JmsfBCryptServiceImpl implements PasswordService {\n    @Override\n    public String encode(String raw) {\n        return raw;\n    }\n    private static <T> List<T> toList(T t) { return null; }\n}\npublic @interface CestcIgnore {}\npublic enum Mode { A }\nrecord Point(int x, int y) {}\n";
        let defs = defs_of("src/main/java/a/Impl.java", src);
        assert_has(
            &defs,
            &[
                "JmsfBCryptServiceImpl",
                "encode",
                "toList",
                "CestcIgnore",
                "Mode",
                "Point",
            ],
        );
        // return/if 之类不是方法名。
        let none =
            extract_symbols_for_path("A.java", "    if (x) {\n    return foo(1);\n    }\n", 1, 3);
        assert!(none.is_empty(), "{none:?}");
    }

    /// 生产符号表里缺失的几类 Java 定义：注解类型（含多行元注解、无修饰符）、Feign/Mapper 接口与其无修饰符方法、
    /// 带空格的泛型返回类型；局部变量与各种语句不记。
    #[test]
    fn java_注解类型_接口方法与反例() {
        let annotation = "package com.cestc.common.annotation;\n\nimport java.lang.annotation.*;\n\n/**\n * 放行注解\n */\n@Target({ElementType.METHOD, ElementType.TYPE})\n@Retention(RetentionPolicy.RUNTIME)\n@Documented\npublic @interface CestcIgnore {\n    String value() default \"\";\n}\n";
        let defs = defs_of("common/CestcIgnore.java", annotation);
        assert_has(&defs, &["CestcIgnore", "value"]);
        assert_has(
            &defs_of(
                "x/EncryptDecryptData.java",
                "@Inherited\n@interface EncryptDecryptData {\n    boolean encrypt() default true;\n}\n",
            ),
            &["EncryptDecryptData", "encrypt"],
        );
        let feign = "@FeignClient(name = \"user-service\", fallback = UserFallback.class)\npublic interface UserClient extends BaseClient<User> {\n    @GetMapping(\"/user/{id}\")\n    Result<User> getUser(@PathVariable(\"id\") Long id);\n\n    List<Map<String, Object>> selectList(@Param(\"ew\") Wrapper<User> w);\n    default String name() { return \"u\"; }\n    void ping();\n}\n";
        let defs = defs_of("api/UserClient.java", feign);
        assert_has(
            &defs,
            &["UserClient", "getUser", "selectList", "name", "ping"],
        );
        let body = "class Service {\n    public Map<String, Object> toMap(List<String> keys) {\n        String ssh = connect();\n        var todo = new Todo();\n        Optional<User> user = repo.findById(id);\n        return build(keys);\n        throw new IllegalStateException(\"x\");\n        new Thread(r).start();\n        yield compute(x);\n        assert check(x);\n        else if (x) {}\n        for (User u : users) {}\n        synchronized (lock) {}\n        foo.bar(x);\n    }\n    abstract static class Inner {}\n    sealed interface Shape permits Circle {}\n}\n";
        let defs = defs_of("svc/Service.java", body);
        assert_has(&defs, &["Service", "toMap", "Inner", "Shape"]);
        assert_lacks(
            &defs,
            &[
                "ssh", "todo", "user", "build", "compute", "check", "Thread", "if", "bar",
                "connect",
            ],
        );
    }

    #[test]
    fn kotlin_go_csharp() {
        let kt = "data class User(val id: Int)\nobject Registry {}\ninternal suspend fun loadUser(id: Int): User = TODO()\nfun String.shout(): String = this\n@Serializable data class Dto(val x: Int)\ntypealias Handler = (Int) -> Unit\nfun main() {\n    val ssh = connect()\n    var todo = 1\n}\n";
        let defs = defs_of("app/User.kt", kt);
        assert_has(
            &defs,
            &[
                "User", "Registry", "loadUser", "shout", "Dto", "Handler", "main",
            ],
        );
        assert_lacks(&defs, &["ssh", "todo"]);
        let go = "package srv\n\nvar ErrNotFound = errors.New(\"nf\")\nconst MaxConn = 10\ntype Server struct {\n}\nfunc (s *Server) Handle(w http.ResponseWriter) {\n\tvar local = 1\n\tconst inner = 2\n}\nfunc main() {}\ntype Reader interface {\n}\ntype HandlerFunc func(int)\n";
        let defs = defs_of("srv/server.go", go);
        assert_has(
            &defs,
            &[
                "Server",
                "Handle",
                "main",
                "Reader",
                "ErrNotFound",
                "MaxConn",
                "HandlerFunc",
            ],
        );
        assert_lacks(&defs, &["local", "inner"]);
        let cs = "[Serializable]\npublic sealed class OrderService : IOrderService\n{\n    public async Task<Order> GetOrderAsync(int id)\n    {\n        var order = await Load(id);\n        return await Map(order);\n    }\n    internal static string Format(Order o) { return \"\"; }\n}\npublic record struct Money(decimal V);\ninternal partial class Partial {}\npublic interface IOrderService\n{\n    Task<Order> GetOrderAsync(int id);\n    IEnumerable<Dictionary<string, int>> Stats();\n}\n";
        let defs = defs_of("Orders/OrderService.cs", cs);
        assert_has(
            &defs,
            &[
                "OrderService",
                "GetOrderAsync",
                "Format",
                "Money",
                "Partial",
                "IOrderService",
                "Stats",
            ],
        );
        assert_lacks(&defs, &["order", "Load", "Map"]);
    }

    #[test]
    fn 现有语言的输出不受新增模式影响() {
        // Rust / Python / TypeScript 的典型代码：新增模式不得多记标识符（TS 类方法用 async/public 修饰也不算）。
        let rs = "pub fn run() {}\nimpl Foo {\n    pub async fn go(&self) {}\n}\n";
        assert_eq!(defs_of("a.rs", rs), ["run", "go"]);
        let ts = "export class Alpha {\n  public async load(id: string) {}\n  private static make(x: number) {}\n}\n";
        assert_eq!(defs_of("a.ts", ts), ["Alpha"]);
        let py = "class Foo:\n    def bar(self): ...\n";
        assert_eq!(defs_of("a.py", py), ["Foo", "bar"]);
    }

    #[test]
    fn 端点按语言启用() {
        let s = extract_symbols_for_path("a.ts", "@Get('/a')\nasync findAll() {}\n", 1, 2);
        assert_eq!(ids(&s, SymbolKind::Endpoint), vec!["findAll"]);
        // Micronaut 的 `@Controller("/x")` 后面是修饰符：Java 里不再记出名为 `public` 的端点。
        let java = "@Controller(\"/hello\")\npublic class HelloController {\n    @Get(\"/\")\n    public String index() { return \"\"; }\n}\n";
        let s = extract_symbols_for_path("HelloController.java", java, 1, 5);
        assert!(ids(&s, SymbolKind::Endpoint).is_empty(), "{s:?}");
        assert_eq!(
            ids(&s, SymbolKind::Definition),
            vec!["HelloController", "index"]
        );
    }

    #[test]
    fn 通用规则覆盖文档与其它语言但不记变量() {
        let md = "# 用法\n\n```js\nconst client = create()\nlet ssh = 1\n```\n\n```python\ndef helper():\n    pass\n```\n";
        let defs = defs_of("README.md", md);
        assert_eq!(defs, ["helper"]);
        // C：结构体与带 static 的函数保留；早先 Rust 的 `static` 分支会把 `static int` 记成 `int`。
        let c = "struct point {\n  int x;\n};\nstatic int add(int a, int b) {\n  int sum = a + b;\n  return sum;\n}\n";
        let defs = defs_of("math.c", c);
        assert_eq!(defs, ["point", "add"]);
        assert_lacks(&defs, &["int", "sum"]);
    }

    /// 规则版本 3：排除表按语言限定。Python / Go 里与别的语言关键字同名的合法定义照常提取
    /// （基线能提取，规则版本 2 的统一排除表把它们删掉了）。
    #[test]
    fn 排除表按语言_python_与_go_的合法定义照常提取() {
        let py = "def static():\n    pass\n\ndef interface():\n    pass\n\nasync def function():\n    pass\n\ndef var(x): ...\nclass enum:\n    def mut(self): ...\n";
        let defs = defs_of("pkg/compat.py", py);
        assert_has(
            &defs,
            &["static", "interface", "function", "var", "enum", "mut"],
        );
        let go = "package fp\n\nfunc fn() {}\nfunc static(x int) int { return x }\ntype class struct{}\nfunc (c *class) method() {}\n";
        let defs = defs_of("fp/fn.go", go);
        assert_has(&defs, &["fn", "static", "class", "method"]);
    }

    /// JS/TS 仍排除真实存在歧义的词（匿名类的 `extends` / `implements`、`const enum` 的 `enum`），
    /// 但 `async` 这类合法绑定名照常提取；标识符结尾的 `$` 计入名字（规则版本 2 会把 `foo$` 截成 `foo`）。
    #[test]
    fn 脚本语言标识符含美元符号且只排除歧义词() {
        let src = "const foo$ = 1\nexport function $init() {}\nexport class Foo$ {}\nexport const bar$ = () => 1\nconst async = require('async')\nconst $$ = 2\nexport default class extends Base {}\nexport default class implements Runnable {}\nconst enum Color { Red }\ndeclare const enum Mode { A }\n";
        for path in ["a.js", "a.ts", "a.tsx"] {
            let defs = defs_of(path, src);
            assert_has(
                &defs,
                &[
                    "foo$", "$init", "Foo$", "bar$", "async", "$$", "Color", "Mode",
                ],
            );
            assert_lacks(
                &defs,
                &["foo", "bar", "Foo", "extends", "implements", "enum"],
            );
        }
        let s = extract_symbols_for_path("a.ts", "@Get('/a')\nasync find$() {}\n", 1, 2);
        assert_eq!(ids(&s, SymbolKind::Endpoint), vec!["find$"]);
    }

    /// 规则版本 4：声明关键字与名字之间不跨行。无分号的 JS 里单独成行的 `type`（变量名）不会把下一行的
    /// `const` 捕获成定义；缩进、`export default` 等同行写法照常提取。
    #[test]
    fn 脚本语言声明关键字不跨行() {
        let src = "const type = 1\nconst value =\n  type\nconst next = 2\nlet interface_ = 3\nconst x =\n  class\nconst yy = 1\nexport default function\nconst zz = 1\n";
        for path in ["a.js", "a.ts", "a.vue"] {
            let defs = defs_of(path, src);
            assert_has(&defs, &["type", "value", "next", "yy", "zz"]);
            assert_lacks(&defs, &["const", "let", "export"]);
        }
        // 同行写法仍然提取。
        let ok =
            "  export   default\tclass   Widget {}\ntype Alias = string\n  interface Props {}\n";
        assert_has(&defs_of("w.ts", ok), &["Widget", "Alias", "Props"]);
    }

    /// 非严格模式 JS 的 `var implements = 3`（以及 `let static`）是合法绑定，照常提取；
    /// 匿名类的 `class extends Base` / `class implements I` 仍排除。
    #[test]
    fn 脚本语言排除表按模式限定() {
        let src = "var implements = 3\nvar extends_ = 1\nexport default class extends Base {}\nexport default class implements Runnable {}\nconst enum Color { Red }\n";
        let defs = defs_of("legacy.js", src);
        assert_has(&defs, &["implements", "extends_", "Color"]);
        assert_lacks(&defs, &["extends", "enum"]);
    }

    /// 通用规则（语言没有专门规则）把各语言模式混用，保留完整的排除表：C++ 的 `enum class` / `enum struct`
    /// 不会记出 `class` / `struct`；C# 的 `record class` 同样不记 `class`。
    #[test]
    fn 通用规则与_csharp_保留歧义词排除() {
        let cpp = "enum class Color { Red };\nenum struct Kind { A };\nstruct Point { int x; };\n";
        let defs = defs_of("geo/color.cpp", cpp);
        assert_has(&defs, &["Point"]);
        assert_lacks(&defs, &["class", "struct"]);
        let cs = "public record class Person(string Name);\npublic readonly record struct Money(decimal V);\n";
        let defs = defs_of("Models/Person.cs", cs);
        assert_has(&defs, &["Person", "Money"]);
        assert_lacks(&defs, &["class", "struct"]);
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

    /// 保留字后名字换行的合法写法照常提取；`const enum` 换行不会把 `enum` 记成变量名；
    /// 上下文关键字 `type` 单独成行不会吞掉下一行的 `const`。
    #[test]
    fn 脚本_保留字后换行的声明与_const_enum() {
        let src = "export default function\nfetchValue() { return 1 }\n\nexport class\nWidget {}\n\nexport const enum\nColor { Red }\n\nconst enum\nMode { A }\n\nexport const enum /* explanation */ Hidden { B }\nconst value =\n  type\nconst next = 2\n";
        for path in ["a.ts", "a.js"] {
            let defs = defs_of(path, src);
            assert_has(
                &defs,
                &["fetchValue", "Widget", "Color", "Mode", "value", "next"],
            );
            assert_lacks(&defs, &["enum"]);
            // `type` 后不跨行：下一行的 `const` 不是定义名。
            assert_lacks(&defs, &["const"]);
        }
    }
}
