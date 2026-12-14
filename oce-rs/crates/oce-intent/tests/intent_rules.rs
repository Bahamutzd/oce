//! 移植自 Python `test_intent_rules.py` / `test_query_classifier.py` 的判定样例。

use oce_core::intent::QueryIntent as Q;
use oce_intent::{
    Signals, classify_query_intent, extract_code_identifiers, extract_signals, extract_symbols,
    match_rule, resolve_rules, should_use_path_index, split_independent_clauses,
};

fn intent(q: &str) -> Q {
    resolve_rules(q).intent
}

#[test]
fn rule_table_priority_and_totality() {
    let s = Signals {
        has_symbol: true,
        symbols: vec!["foo_bar".into()],
        has_definition: true,
        has_independent_clauses: true,
        clause_count: 2,
        ..Signals::default()
    };
    assert_eq!(match_rule(&s).intent, Q::Compound);
    let base = Signals {
        has_symbol: true,
        symbols: vec!["foo_bar".into()],
        ..Signals::default()
    };
    let with = |f: fn(&mut Signals)| {
        let mut s = base.clone();
        f(&mut s);
        match_rule(&s).intent
    };
    assert_eq!(
        with(|s| {
            s.has_flow = true;
            s.has_usage = true;
        }),
        Q::CallChain
    );
    assert_eq!(
        with(|s| {
            s.has_usage = true;
            s.has_reference = true;
        }),
        Q::Usage
    );
    assert_eq!(
        with(|s| {
            s.has_reference = true;
            s.has_definition = true;
        }),
        Q::Reference
    );
    assert_eq!(with(|s| s.has_definition = true), Q::Symbol);
    assert_eq!(with(|_| {}), Q::Symbol);
    assert_eq!(
        match_rule(&Signals {
            has_path: true,
            ..Signals::default()
        })
        .intent,
        Q::Path
    );
    assert_eq!(
        match_rule(&Signals {
            has_path: true,
            has_feature: true,
            ..Signals::default()
        })
        .intent,
        Q::Feature
    );
    assert_eq!(
        match_rule(&Signals {
            has_path: true,
            has_overview: true,
            ..Signals::default()
        })
        .intent,
        Q::Overview
    );
    let r = match_rule(&Signals::default());
    assert_eq!(
        (r.reason, r.intent, r.hard),
        ("conservative_default", Q::Feature, false)
    );
}

#[test]
fn label_boundaries() {
    let cases = [
        ("`parse_config` 在哪里定义？", Q::Symbol),
        ("Where is `foo_bar` defined?", Q::Symbol),
        ("Which file defines `build_chunker`?", Q::Symbol),
        ("哪些文件引用了 `parse_config`？", Q::Usage),
        ("In which files is `get_strategy` used?", Q::Usage),
        ("`SearchStore.search` 的调用点都有哪些？", Q::Usage),
        ("Find all callers of `save_order`", Q::Usage),
        ("`build_index` 的参数和返回值是什么？", Q::Reference),
        (
            "How should callers invoke `questions_from_json`?",
            Q::Reference,
        ),
        (
            "How do I call `build_index` and what does it return?",
            Q::Reference,
        ),
        (
            "trace the call chain from the CLI entry to the index writer",
            Q::CallChain,
        ),
        ("从 `api_search` 到 rerank 的完整 flow", Q::CallChain),
        (
            "Trace `save_order` through validation, repository, and database.",
            Q::CallChain,
        ),
        ("config.json 在哪里？", Q::Path),
        ("日志配置 yaml 文件在哪里？", Q::Path),
        ("登录失败重试的业务规则实现在哪里？", Q::Feature),
        (
            "在 src/oce/domain 目录下哪个文件实现了分块逻辑？",
            Q::Feature,
        ),
        ("Explain the retry behavior", Q::Feature),
        ("检索结果的缓存一致性机制是怎么设计的？", Q::Overview),
        ("请求从前端到后端整体怎么交互？", Q::Overview),
        (
            "找出 `parse_config` 的定义，并说明它的调用链路",
            Q::Compound,
        ),
        // test_query_classifier
        ("`invoke_handler` 在 lib.rs 中注册了哪些命令？", Q::Symbol),
        ("`add_provider` 函数在哪个 Rust 文件定义？", Q::Symbol),
        ("`copilot_get_models` 的实现文件是？", Q::Symbol),
        ("前端如何调用后端的 `add_provider` 命令？", Q::CallChain),
        (
            "`auth_start_login` 的完整调用链：前端 → Tauri → Rust",
            Q::CallChain,
        ),
        ("`enable_prompt` 的调用链？", Q::CallChain),
        ("Cargo 依赖配置文件在哪里？", Q::Path),
        ("Node.js 的 package.json 在哪里？", Q::Path),
        ("TypeScript 的配置文件在哪里？", Q::Path),
        ("系统托盘的实现和事件处理在哪里？", Q::Overview),
        ("应用初始化状态管理的实现在哪里？", Q::Overview),
        ("WebDAV 自动同步的调度逻辑在哪里？", Q::Overview),
        ("`tauri::command` 宏在哪些文件中使用？", Q::Usage),
        ("`auth_poll_for_account` 如何被前端使用？", Q::Usage),
        ("`get_providers` 在前端如何使用？", Q::Reference),
        ("`add_provider` 的参数和返回值是什么？", Q::Reference),
    ];
    for (q, expected) in cases {
        assert_eq!(intent(q), expected, "查询: {q}");
    }
    assert!(!should_use_path_index(
        "`invoke_handler` 在 lib.rs 中注册了哪些命令？"
    ));
    assert!(should_use_path_index("Node.js 的 package.json 在哪里？"));
    assert_eq!(classify_query_intent("config.json 在哪里？"), Q::Path);
}

#[test]
fn symbol_extraction_rules() {
    assert!(extract_symbols("src/module_008.yaml 在哪里？").is_empty());
    assert!(extract_symbols("package.json 里有什么？").is_empty());
    assert!(!extract_symbols("README.zh-CN.md 的内容").contains(&"README".to_owned()));
    assert!(extract_symbols("`src/oce/main.py`").is_empty());
    assert!(extract_symbols("`feature-028` 的实现").is_empty());
    assert_eq!(
        extract_symbols("先看 `parse_config` 再看 `build_index`"),
        ["parse_config", "build_index"]
    );
    assert_eq!(
        extract_code_identifiers("`copilot_get_models` 的调用路径是什么？"),
        ["copilot_get_models"]
    );
    assert_eq!(
        extract_code_identifiers("Provider 的前后端类型定义在哪里？"),
        ["Provider"]
    );
    assert!(extract_code_identifiers("如何调用 Tauri 的文件对话框？").is_empty());
    for sym in ["MyClass", "ABHandler", "IOError", "XHandler"] {
        let q = format!("Where is {sym} defined?");
        assert_eq!(extract_symbols(&q), [sym]);
        assert_eq!(intent(&q), Q::Symbol);
    }
    assert!(extract_symbols("Where is 1MyClass defined?").is_empty());
    assert!(extract_symbols("Where is 1parse_config defined?").is_empty());
}

/// 第六轮 openidea Q03 / Q24 的诊断样例：问句里有「实现」这类符号动作词时，全大写缩写（SSH、SFTP、TODO）按驼峰规则
/// 被当作代码标识符，意图判为 Symbol（走内容分支、不走路径分支）；exact 再连同小写变体去查 `ssh`、`sftp`、`todo`。
#[test]
fn uppercase_acronyms_become_exact_identifiers() {
    let q03 = "SSH 连接里 SFTP 文件传输的实现在哪个文件？";
    assert_eq!(extract_symbols(q03), ["SSH", "SFTP"]);
    assert_eq!(intent(q03), Q::Symbol);
    assert!(!should_use_path_index(q03));
    let q24 = "前端 TODO 工具窗口在哪里实现？";
    assert_eq!(extract_symbols(q24), ["TODO"]);
    assert_eq!(intent(q24), Q::Symbol);
    // 同一批里的 Q30 也一样（`Shell` 只有一个大写字母，不算驼峰）。
    assert_eq!(
        extract_symbols("SSH 会话中远程 Shell 的实现在哪里？"),
        ["SSH"]
    );
    // 没有符号动作词时不扫裸驼峰（Q01 的 PAC、HTTP）。
    assert!(extract_symbols("HTTP 客户端里 PAC 代理自动配置脚本是怎么解析的？").is_empty());
}

#[test]
fn symbols_adjacent_to_chinese() {
    let cases = [
        ("parse_config的定义在哪里？", "parse_config", Q::Symbol),
        ("请查看parse_config的定义", "parse_config", Q::Symbol),
        (
            "哪些文件引用了SearchStore.search？",
            "SearchStore.search",
            Q::Usage,
        ),
        ("哪些文件引用了tauri::command？", "tauri::command", Q::Usage),
        ("MyClass的定义在哪里？", "MyClass", Q::Symbol),
        ("请定位Provider的类型定义", "Provider", Q::Symbol),
        ("parse()的参数是什么？", "parse", Q::Reference),
    ];
    for (q, sym, expected) in cases {
        assert!(extract_symbols(q).iter().any(|s| s == sym), "{q}");
        assert_eq!(intent(q), expected, "{q}");
    }
}

#[test]
fn signals_basics() {
    let s = extract_signals("`invoke_handler`");
    assert!(s.has_symbol && !s.has_flow && !s.has_reference);
    assert!(
        extract_signals("").is_empty
            && extract_signals("   ").is_empty
            && extract_signals("?!").is_empty
    );
    assert_eq!(resolve_rules("").reason, "empty_query");
    let snap = serde_json::to_value(extract_signals("`foo_bar` 在哪里定义？")).expect("可序列化");
    assert_eq!(snap["has_symbol"], true);
    let d = resolve_rules("`foo_bar` 在哪里定义？");
    assert_eq!(
        (d.reason.as_str(), d.source),
        ("symbol_definition", "rule_hard")
    );
    assert_eq!(d.rule_intent, Q::Symbol);
    assert!(d.provider_intent.is_none());
}

#[test]
fn conjunction_and_continuations() {
    assert_ne!(intent("架构和事件处理是怎么设计的？"), Q::Compound);
    assert_eq!(
        split_independent_clauses("架构和事件处理是怎么设计的？"),
        ["架构和事件处理是怎么设计的？"]
    );
    assert_ne!(
        intent("When `save_order` is triggered, what does it call next?"),
        Q::Compound
    );

    let compound: &[(&str, &[&str])] = &[
        (
            "Where is `foo_bar` defined and what does it return?",
            &["Where is `foo_bar` defined", "what does it return"],
        ),
        (
            "Where is `foo_bar` defined and what does it call next?",
            &["Where is `foo_bar` defined", "what does it call next"],
        ),
        (
            "Where is `foo_bar` defined and how do I call it and what does it return?",
            &[
                "Where is `foo_bar` defined",
                "how do I call it and what does it return",
            ],
        ),
        (
            "How do I call `foo_bar` and what does it return, and locate config.json?",
            &[
                "How do I call `foo_bar` and what does it return",
                "locate config.json",
            ],
        ),
        (
            "Find config.json and trace `foo_bar` and what does it call next?",
            &[
                "Find config.json",
                "trace `foo_bar` and what does it call next",
            ],
        ),
        (
            "Trace `foo_bar` and what does it call next and locate config.json?",
            &[
                "Trace `foo_bar` and what does it call next",
                "locate config.json",
            ],
        ),
        (
            "说明架构和事件处理，并且定位config.json",
            &["说明架构和事件处理", "定位config.json"],
        ),
        (
            "Where is `foo_bar` defined? Where is config.json?",
            &["Where is `foo_bar` defined", "Where is config.json"],
        ),
        (
            "找出`parse_config`的定义；说明重试逻辑",
            &["找出`parse_config`的定义", "说明重试逻辑"],
        ),
        (
            "Find config.json\nExplain retry behavior",
            &["Find config.json", "Explain retry behavior"],
        ),
        (
            "Where is `foo_bar` defined? How do I call it and what does it return?",
            &[
                "Where is `foo_bar` defined",
                "How do I call it and what does it return",
            ],
        ),
    ];
    for (q, parts) in compound {
        let d = resolve_rules(q);
        assert_eq!(d.intent, Q::Compound, "{q}");
        assert_eq!(d.signals.clause_count, parts.len(), "{q}");
        assert_eq!(split_independent_clauses(q), *parts, "{q}");
    }

    let single = [
        (
            "How do I call `foo_bar` and what does it return?",
            Q::Reference,
        ),
        ("`foo_bar`怎么调用和它的返回值是什么？", Q::Reference),
        ("Trace `foo_bar` and what does it call next?", Q::CallChain),
        ("架构和事件处理是怎么设计的？", Q::Overview),
    ];
    for (q, expected) in single {
        let d = resolve_rules(q);
        assert_eq!(d.intent, expected, "{q}");
        assert_eq!(d.signals.clause_count, 1, "{q}");
        assert_eq!(split_independent_clauses(q), [q], "{q}");
    }
}
