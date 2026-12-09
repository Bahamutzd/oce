//! 对应 Python `runtime.py`：CLI / MCP 的配置解析（参数 > 环境变量 > 默认值）与懒加载上下文。
//!
//! 骨架（client-core 实现，client-mcp 使用）：下面的公开类型、字段与函数签名是两边的约定，
//! client-core 可以新增字段/方法，但不要改名或改签名。

use std::path::PathBuf;
use std::time::Duration;

use crate::context::WorkspaceContext;
use crate::error::ClientResult;

/// Python `ClientSettings`。
#[derive(Debug, Clone, PartialEq)]
pub struct ClientSettings {
    pub root: PathBuf,
    pub api_url: String,
    pub api_key: String,
    pub state_path: Option<PathBuf>,
    pub runtime_patterns: Vec<String>,
    /// Rust 版新增：同时在途的 batch-upload 请求数（`OCE_UPLOAD_CONCURRENCY`，默认 4；1 = Python 版的串行行为）。
    pub upload_concurrency: usize,
    /// Rust 版新增：单个 HTTP 请求的超时（`OCE_HTTP_TIMEOUT` 秒，默认 300；Python 版固定 60 秒）。
    /// 个人模式服务端在 batch-upload 请求内同步完成嵌入，大批次在限流时可能超过 60 秒。
    pub http_timeout: Duration,
}

/// `ClientSettings::from_environment` 的显式参数（对应 Python 的关键字参数；`None` 表示回落到环境变量/默认值）。
#[derive(Debug, Clone, Default)]
pub struct ClientOverrides {
    pub root: Option<PathBuf>,
    pub api_url: Option<String>,
    pub api_key: Option<String>,
    pub state_path: Option<PathBuf>,
    pub runtime_patterns: Option<Vec<String>>,
    pub upload_concurrency: Option<usize>,
    pub http_timeout: Option<Duration>,
}

impl ClientSettings {
    /// Python `ClientSettings.from_environment(..., require_api_key=...)`。
    pub fn from_environment(overrides: ClientOverrides, require_api_key: bool) -> ClientResult<Self> {
        let _ = (overrides, require_api_key);
        unimplemented!("client-core")
    }
}

/// Python `McpConfiguration.initial_sync` 的取值。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InitialSync {
    Background,
    Blocking,
    Off,
}

/// Python `McpConfiguration`：长驻 MCP 进程的完整配置。
#[derive(Debug, Clone, PartialEq)]
pub struct McpConfiguration {
    pub client: ClientSettings,
    pub workspace_roots: Vec<PathBuf>,
    pub state_dir: Option<PathBuf>,
    pub debounce_ms: u64,
    pub initial_sync: InitialSync,
    pub ready_timeout: Duration,
    /// "debug" / "info" / "warning" / "error" / "critical"。
    pub log_level: String,
}

/// `McpConfiguration::from_environment` 的显式参数（对应 `oce-client-mcp` 的命令行参数）。
#[derive(Debug, Clone, Default)]
pub struct McpOverrides {
    pub workspace_roots: Option<Vec<PathBuf>>,
    pub api_url: Option<String>,
    pub state_path: Option<PathBuf>,
    pub state_dir: Option<PathBuf>,
    pub runtime_patterns: Option<Vec<String>>,
    pub debounce_ms: Option<i64>,
    pub initial_sync: Option<String>,
    pub ready_timeout: Option<f64>,
    pub log_level: Option<String>,
    pub upload_concurrency: Option<usize>,
    pub http_timeout: Option<Duration>,
}

impl McpConfiguration {
    /// Python `McpConfiguration.from_environment`。
    pub fn from_environment(overrides: McpOverrides) -> ClientResult<Self> {
        let _ = overrides;
        unimplemented!("client-core")
    }
}

/// Python `ClientRuntime`：一个 CLI 命令或一个 MCP 工作区共享的懒加载、可关闭上下文。
pub struct ClientRuntime {
    pub settings: ClientSettings,
    context: Option<WorkspaceContext>,
}

impl ClientRuntime {
    pub fn new(settings: ClientSettings) -> Self {
        Self {
            settings,
            context: None,
        }
    }

    /// 首次调用时打开 HTTP 客户端与状态库（工作区不是目录时报 `Configuration` 错误）。
    pub fn context(&mut self) -> ClientResult<&mut WorkspaceContext> {
        let _ = &mut self.context;
        unimplemented!("client-core")
    }

    pub fn close(&mut self) {
        self.context = None;
    }
}

/// Python `iter_runtime_patterns`：按逗号与换行拆分、去空白、去空项。
pub fn iter_runtime_patterns<I, S>(values: I) -> Vec<String>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let _ = values.into_iter().count();
    unimplemented!("client-core")
}
