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

/// 对应 Python `oce_client.__version__`。
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
