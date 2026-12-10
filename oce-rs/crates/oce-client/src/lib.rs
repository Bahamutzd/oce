//! OpenContextEngine 客户端（Rust 版），对应 Python 包 `oce_client`。
//!
//! 模块与 Python 版一一对应：`identity`（blob 命名）、`models`、`filesystem`（扫描与读取）、
//! `ignore`（分层忽略规则）、`state`（SQLite 状态库，结构与 Python 版相同）、`http`（OCE API）、
//! `context`（同步规划、上传、checkpoint、检索）、`runtime`（配置解析与懒加载上下文）、
//! `watcher`（文件监听）、`indexer`（MCP 后台索引与就绪屏障）、`mcp_server`、`cli`。

pub mod cli;
pub mod context;
pub mod defaults;
pub mod error;
pub mod filesystem;
pub mod http;
pub mod identity;
pub mod ignore;
pub mod indexer;
pub mod mcp_server;
pub mod models;
pub mod ports;
pub mod runtime;
pub mod state;
pub mod util;
pub mod watcher;

pub use error::{ClientError, ClientResult};

/// 客户端进程的 glibc malloc arena 上限（仅 Linux glibc 生效；用户设置了环境变量 `MALLOC_ARENA_MAX` 时以用户为准）。
/// 实测 2 个 arena 时 MCP 静置匿名内存、连续检索与并发调用风暴后的 RSS 都明显下降，延迟无变化。
pub const MALLOC_ARENA_MAX: usize = 2;

/// 对应 Python `oce_client.__version__`。
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// 构建时的提交号（前 12 位，取不到时为 `unknown`），由 `build.rs` 注入。
pub const COMMIT: &str = env!("OCE_BUILD_COMMIT");

/// `--version` 输出里程序名之后的部分：`0.3.1 (commit 1a2b3c4d5e6f)`。
pub const LONG_VERSION: &str = concat!(
    env!("CARGO_PKG_VERSION"),
    " (commit ",
    env!("OCE_BUILD_COMMIT"),
    ")"
);
