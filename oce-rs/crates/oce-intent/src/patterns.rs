//! 判定模式的唯一定义处（对应 Python `intent/patterns.py`）。
//!
//! 本文件的正则由 Python 原模式机械移植生成。Rust `regex` 不支持环视：Python 里的
//! `` 前置断言与 `` 后置断言改由 [`Pat`] 在匹配后
//! 检查相邻字符实现；检查失败时从该匹配起点的下一个字符继续搜索（与回溯语义等价于
//! 「该起点不成立」，足以覆盖这些标识符类模式）。

use once_cell::sync::Lazy;
use regex::Regex;

fn is_ident_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_' || c == '$'
}

/// 带可选「前后不得紧邻标识符字符」边界检查的正则。
pub struct Pat {
    re: Regex,
    lead: bool,
    trail: bool,
}

impl Pat {
    fn new(pattern: &str, lead: bool, trail: bool) -> Self {
        // 模式均为编译期常量；写错属于程序缺陷，启动即暴露。
        #[allow(clippy::expect_used)]
        let re = Regex::new(pattern).expect("intent 模式必须是合法正则");
        Self { re, lead, trail }
    }

    /// 取自 `pos` 起的首个满足边界条件的匹配。
    pub fn captures_from<'t>(&self, text: &'t str, pos: usize) -> Option<regex::Captures<'t>> {
        let mut at = pos;
        while at <= text.len() {
            let caps = self.re.captures_at(text, at)?;
            let m = caps.get(0)?;
            let (s, e) = (m.start(), m.end());
            let lead_ok = !self.lead || !text[..s].chars().next_back().is_some_and(is_ident_char);
            let trail_ok = !self.trail || !text[e..].chars().next().is_some_and(is_ident_char);
            if lead_ok && trail_ok {
                return Some(caps);
            }
            at = s + text[s..].chars().next().map_or(1, char::len_utf8);
        }
        None
    }

    pub fn is_match(&self, text: &str) -> bool {
        self.captures_from(text, 0).is_some()
    }

    /// 不重叠的全部匹配区间 `(start, end)`。
    pub fn spans(&self, text: &str) -> Vec<(usize, usize)> {
        self.captures_all(text)
            .iter()
            .filter_map(|c| c.get(0).map(|m| (m.start(), m.end())))
            .collect()
    }

    pub fn captures_all<'t>(&self, text: &'t str) -> Vec<regex::Captures<'t>> {
        let mut out = Vec::new();
        let mut pos = 0;
        while let Some(caps) = self.captures_from(text, pos) {
            let Some(m) = caps.get(0) else { break };
            pos = if m.end() > m.start() {
                m.end()
            } else {
                m.end() + text[m.end()..].chars().next().map_or(1, char::len_utf8)
            };
            out.push(caps);
        }
        out
    }

    /// 等价 Python `pattern.match(text, pos)`：必须恰好从 `pos` 开始。
    pub fn match_at(&self, text: &str, pos: usize) -> bool {
        self.captures_from(text, pos)
            .and_then(|c| c.get(0).map(|m| m.start() == pos))
            .unwrap_or(false)
    }
}

pub const FILE_EXTENSIONS: &str = "c|cc|cpp|cs|css|go|h|hpp|html|ini|java|js|json|jsx|lock|md|proto|py|rs|sql|toml|ts|tsx|txt|xml|yaml|yml|conf|env|cfg|rst";

pub fn file_extensions() -> impl Iterator<Item = &'static str> {
    FILE_EXTENSIONS.split('|')
}

pub static BACKTICK: Lazy<Pat> = Lazy::new(|| Pat::new(r####"`([^`]{1,160})`"####, false, false));

pub static QUALIFIED_IDENTIFIER: Lazy<Pat> = Lazy::new(|| {
    Pat::new(
        r####"[A-Za-z_$][A-Za-z0-9_$]*(?:(?:::|\.)[A-Za-z_$][A-Za-z0-9_$]*)+"####,
        true,
        true,
    )
});

pub static SNAKE_IDENTIFIER: Lazy<Pat> =
    Lazy::new(|| Pat::new(r####"[A-Za-z][A-Za-z0-9]*_[A-Za-z0-9_]+"####, true, true));

pub static CAMEL_IDENTIFIER: Lazy<Pat> = Lazy::new(|| {
    Pat::new(
        r####"[A-Z][A-Za-z0-9_$]*(?:[A-Z][A-Za-z0-9_$]+)+"####,
        true,
        true,
    )
});

pub static TYPE_IDENTIFIER: Lazy<Pat> = Lazy::new(|| {
    Pat::new(
        r####"([A-Z][A-Za-z0-9_$]*)\s*(?:的)?(?:前后端)?\s*(?:类型|类|接口|结构体|枚举|定义|(?:type|interface|struct|enum|trait|class)\b)"####,
        true,
        false,
    )
});

pub static FUNCTION_CALL: Lazy<Pat> = Lazy::new(|| {
    Pat::new(
        r####"[A-Za-z_$][A-Za-z0-9_$]{2,}\s*\([^)]*\)"####,
        true,
        false,
    )
});

pub static IDENTIFIER_SHAPE: Lazy<Pat> = Lazy::new(|| {
    Pat::new(
        r####"^[A-Za-z_$][A-Za-z0-9_$]*(?:(?:::|\.)[A-Za-z_$][A-Za-z0-9_$]*)*$"####,
        false,
        false,
    )
});

pub static CAMEL_SYMBOL_CONTEXT: Lazy<Pat> = Lazy::new(|| {
    Pat::new(
        r####"(?i)(?:定义|声明|源码|实现|实现位置|注册|引用位置|被引用|哪些地方|哪些文件|符号|函数|方法|类|接口|类型|调用链|调用路径|触发|调用|使用|\b(?:defined|definition|declared|source|symbol|function|method|class|type|interface|registered|implemented|implementation|where\s+is|where\s+used|which\s+files?|call\s+chain|call\s+path|triggered|invoke|called|used|referenced|usage)\b)"####,
        false,
        false,
    )
});

pub static PATH_TOKEN: Lazy<Pat> = Lazy::new(|| {
    Pat::new(
        r####"(?:[A-Za-z0-9_.-]+[\\/])+[A-Za-z0-9_.-]+(?:\.[A-Za-z0-9]{1,12})?"####,
        true,
        true,
    )
});

// 扩展名按长度降序：去掉后置断言后需靠交替顺序保证 `json` 先于 `js`。
pub static FILENAME_TOKEN: Lazy<Pat> = Lazy::new(|| {
    Pat::new(
        r####"(?i)(?:\.?[A-Za-z0-9][A-Za-z0-9_.-]*\.(?:proto|html|java|json|lock|toml|yaml|conf|cpp|css|hpp|ini|jsx|sql|tsx|txt|xml|yml|env|cfg|rst|cc|cs|go|js|md|py|rs|ts|c|h))"####,
        true,
        true,
    )
});

pub static SPECIAL_FILENAME: Lazy<Pat> = Lazy::new(|| {
    Pat::new(
        r####"(?i)(?:\.env(?:\.[A-Za-z0-9_-]+)?|Dockerfile|Makefile|Procfile)"####,
        true,
        true,
    )
});

pub static FLOW: Lazy<Pat> = Lazy::new(|| {
    Pat::new(
        r####"(?i)(?:(?:前端|客户端|页面)[^。！？!?]{0,20}(?:如何|怎么|怎样)?[^。！？!?]{0,10}调用[^。！？!?]{0,20}(?:后端|服务端|接口)|(?:后端|服务端)[^。！？!?]{0,20}(?:如何|怎么|怎样)?[^。！？!?]{0,10}(?:回调|通知)[^。！？!?]{0,20}(?:前端|客户端)|\bcalled\s+from\s+the\s+(?:frontend|backend|client|server|ui)\b|\bfrom\s+the\s+(?:frontend|client|ui)\b[^.!?]{0,40}\b(?:to|into)\s+the\s+(?:backend|server)\b|调用链|调用图|调用路径|完整链路|完整流程|执行路径|触发链|触发路径|端到端|全链路|调用过程|依次调用|一路执行|执行下去|调用哪些|追踪(?:调用|执行|触发)|从[^。！？!?]{0,40}到[^。！？!?]{0,40}(?:的)?(?:完整\s*)?(?:流程|路径|调用|链路|flow)|(?:完整|整体)\s*(?:flow|流程|链路|路径)|\bcall\s+(?:chain|graph|path)\b|\bexecution\s+(?:path|flow)\b|\btrace\s+(?:the\s+)?(?:call|execution|invocation|chain|path|flow)\b|\btrace\b[^.!?]{0,80}\bthrough\b|\bend[- ]to[- ]end\b|\bentry\s+points?\b|\bwhat\s+does\s+.+\s+call\s+next\b|\bgets?\s+(?:invoked|called)\b[^.!?]{0,60}\breach(?:es|ed)?\b|\btriggered\b[^.!?]{0,60}\bcalls?\b|\bfrom\s+.+\s+(?:through|to)\s+.+\b)"####,
        false,
        false,
    )
});

pub static FLOW_ARROW: Lazy<Pat> =
    Lazy::new(|| Pat::new(r####"(?:->|→|=>|⇒|➡|-->)"####, false, false));

pub static REFERENCE_CONTRACT: Lazy<Pat> = Lazy::new(|| {
    Pat::new(
        r####"(?i)(?:怎么调用|如何调用|怎样调用|怎么使用|如何使用|怎样使用|怎么用|如何用|怎样用|调用示例|使用示例|调用语法|调用方式|传参|入参|形参|参数和返回值|参数及返回值|参数|签名|返回值|返回类型|\bhow\s+(?:do\s+i|to|should\s+i)\s+(?:call|invoke|use)\b|\bhow\s+should\s+\w+(?:\s+\w+)?\s+(?:call|invoke|use)\b|\bcallers?\s+(?:invoke|call|use)\b|\b(?:call|invocation|usage)\s+(?:syntax|example)\b|\bexample\s+call\b|\bcorrect\s+way\s+to\s+call\b|\b(?:arguments?|parameters?|signature|return\s+type|return\s+value)\b|\bwhat\s+does\s+it\s+return\b|\bwhat\s+parameters?\b)"####,
        false,
        false,
    )
});

pub static USAGE_SITE: Lazy<Pat> = Lazy::new(|| {
    Pat::new(
        r####"(?i)(?:哪些文件.{0,12}(?:引用|使用|用到|调用)|哪些地方.{0,12}(?:引用|使用|用到|调用)|哪里.{0,8}(?:引用|使用|用到|调用)了|引用位置|使用位置|调用位置|调用点|引用点|被引用|被使用|被调用|谁(?:引用|使用|调用)|哪些模块.{0,12}(?:引用|使用|调用)|在哪些.{0,12}(?:使用|引用|调用)|\bin\s+which\s+files?\b|\bwhich\s+files?\s+(?:use|uses|reference|references|call|calls|import|imports)\b|\bstatic\s+references?\b|\bwhere\s+is\s+.+\s+(?:used|referenced|called|invoked|imported)\b|\bwhere\s+.+\s+is\s+(?:used|referenced|called)\b|\ball\s+(?:the\s+)?(?:call\s+sites?|references?|usages?|callers?)\b|\bcall\s+sites?\b|\bwho\s+(?:calls|uses|references)\b|\bfind\s+(?:all\s+)?(?:references?|usages?|callers?)\b|如何被[^。！？!?]{0,12}(?:使用|调用|引用)|怎么被[^。！？!?]{0,12}(?:使用|调用|引用)|\bhow\s+is\s+.+\s+used\s+in\b|\bhow\s+is\s+.+\s+used\s+by\b)"####,
        false,
        false,
    )
});

pub static DEFINITION: Lazy<Pat> = Lazy::new(|| {
    Pat::new(
        r####"(?i)(?:定义在哪|在哪里定义|哪里定义|定义|声明|源码|源代码|类定义|方法定义|函数定义|注册点|注册在哪|实现位置|当前内容|\bwhere\s+is\s+.+\s+(?:defined|declared)\b|\bwhere\s+.+\s+is\s+defined\b|\b(?:defined|declaration|declared)\b|\bsource\s+code\b|\b(?:class|method|function)\s+definition\b|\bdefinition\s+of\b|\bwhich\s+file\s+defines\b|\bregistration\s+point\b)"####,
        false,
        false,
    )
});

pub static OVERVIEW: Lazy<Pat> = Lazy::new(|| {
    Pat::new(
        r####"(?i)(?:整体架构|系统架构|整体设计|架构|机制|状态管理|状态流转|调度|数据流|事件处理|跨层|各层|层次|层之间|如何协作|怎么协作|协作|前后端交互|一致性|队列机制|系统级|前后端|前端到后端|后端到前端|整体[^。！？!?]{0,8}交互|怎么交互|如何交互|设计思路|工作原理|\boverall\s+(?:architecture|design|flow|interaction)\b|\barchitecture\b|\bmechanism\b|\bstate\s+(?:flow|management|transition)\b|\bscheduling\b|\bcross[- ]layer\b|\bdata\s+flow\b|\bsystem[- ]level\b|\bhigh[- ]level\b|\bsubsystem\b|\bevent\s+handling\b|\bcache\s+consistency\b|\bdependency\s+injection\b|\blayers?\s+(?:interact|cooperate)\b|\bhow\s+does\s+.+\s+work\b|\bhow\s+is\s+.+\s+maintained\b)"####,
        false,
        false,
    )
});

pub static FEATURE: Lazy<Pat> = Lazy::new(|| {
    Pat::new(
        r####"(?i)(?:功能|业务规则|行为|逻辑|实现逻辑|处理逻辑|功能实现|特性|实现代码|实现在哪里|如何处理|怎么处理|怎样处理|哪里实现|实现了|\bfeature\b|\bbehavior\b|\bbusiness\s+rules?\b|\bimplementation\b|\bimplemented\b|\bhandles?\b|\bhandled\b|\bhandling\b|\blogic\b|\bwhere\s+is\s+the\s+feature\b)"####,
        false,
        false,
    )
});

pub static PATH_REQUEST: Lazy<Pat> = Lazy::new(|| {
    Pat::new(
        r####"(?i)(?:文件路径|文件位置|哪个文件|文件名|目录位置|配置文件位置|配置文件|文档路径|目录|路径|扩展名|文件在哪|(?:yaml|yml|json|toml|ini|conf|env|xml|sql|proto|md|txt|csv)\s*文件|\bwhich\s+(?:file|directory|folder|path)\b|\bfile\s+(?:location|path|name)\b|\bwhere\s+is\s+the\s+file\b|\bfilename\b|\bfilepath\b|\bdirectory\b|\bfolder\b|\bextension\b|\bconfig(?:uration)?\s+file\b|配置在哪|配置的位置|\bconfig(?:uration)?\b[^.!?]{0,20}\b(?:where|location)\b)"####,
        false,
        false,
    )
});

pub static CONNECTOR: Lazy<Pat> = Lazy::new(|| {
    Pat::new(
        r####"(?i)(?:以及|并且|同时|还有|另外|分别|此外|顺便|顺带|并说明|并解释|并分析|和|与|及|\b(?:and|also|then|plus)\b|\bas\s+well\s+as\b|\brespectively\b)"####,
        false,
        false,
    )
});

pub static CLAUSE_BOUNDARY: Lazy<Pat> =
    Lazy::new(|| Pat::new(r####"[?？;；\n]+"####, false, false));

pub static TASK_VERB: Lazy<Pat> = Lazy::new(|| {
    Pat::new(
        r####"(?i)(?:定义|源码|实现|调用|使用|参数|签名|路径|文件|目录|查找|找出|列出|定位|在哪|哪里|哪个|哪些|说明|解释|追踪|逻辑|机制|行为|功能|处理|恢复|备份|注册|删除|分析|如何|怎么|怎样|\b(?:where|how|what|which|who|find|show|list|explain|describe|trace|locate|call|use|implement|implemented|handle|handling|behavior|logic|implementation|feature|rollout|refund|recovery|process|registered)\b)"####,
        false,
        false,
    )
});

pub static NOUN_CONJUNCTION: Lazy<Pat> = Lazy::new(|| {
    Pat::new(
        r####"(?:实现|设计|架构|机制|逻辑|行为|功能|流程|状态)\s*(?:和|与|及|以及)\s*(?:事件处理|状态管理|调度|数据流|实现|设计|架构|机制|逻辑|行为|功能|流程)"####,
        false,
        false,
    )
});

pub static FLOW_CONTINUATION: Lazy<Pat> = Lazy::new(|| {
    Pat::new(
        r####"(?i)(?:\bwhat\s+does\b[^.!?]*\bcall\s+next\b|\bwhat\s+happens?\s+after\b|之后(?:又)?(?:调用|执行)什么|然后(?:又)?(?:调用|执行)什么)"####,
        false,
        false,
    )
});

pub static FLOW_CONTINUATION_CONTEXT: Lazy<Pat> = Lazy::new(|| {
    Pat::new(
        r####"(?i)(?:调用|触发|追踪|执行|\b(?:trace|tracing|trigger(?:ed|s)?|invoked|calls?|calling)\b)"####,
        false,
        false,
    )
});

pub static CONTRACT_CONTINUATION: Lazy<Pat> = Lazy::new(|| {
    Pat::new(
        r####"(?i)(?:\b(?:and|plus)\s+what\s+(?:does\s+it\s+return|it\s+returns|(?:arguments?|parameters?)\s+(?:does|do)\s+it\s+(?:take|accept))\b|\b(?:and|plus)\s+its\s+(?:return|signature|parameters?|arguments?)\b|(?:以及|并|和)(?:它的)?(?:返回值|返回类型|参数|签名)(?:是什么)?)"####,
        false,
        false,
    )
});

pub const NON_SYMBOL_TERMS: &[&str] = &[
    "API",
    "CLI",
    "CORS",
    "CSS",
    "DNS",
    "Docker",
    "Explain",
    "Find",
    "Flask",
    "Give",
    "HTML",
    "HTTP",
    "HTTPS",
    "How",
    "JSON",
    "JWT",
    "JavaScript",
    "List",
    "MCP",
    "Milvus",
    "Node",
    "NodeJS",
    "PostgreSQL",
    "Python",
    "REST",
    "React",
    "Redis",
    "Rust",
    "SDK",
    "SQL",
    "Show",
    "TCP",
    "Tauri",
    "TypeScript",
    "URI",
    "URL",
    "UUID",
    "Vue",
    "WebDAV",
    "What",
    "Where",
    "Which",
    "XML",
    "gRPC",
];
