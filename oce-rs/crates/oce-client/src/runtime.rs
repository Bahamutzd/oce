//! 对应 Python `runtime.py`：CLI / MCP 的配置解析（参数 > 环境变量 > 默认值）与懒加载上下文。
//!
//! 环境变量与默认值（与 Python 版一致，另有 Rust 版新增两项）：
//!
//! | 环境变量 | 默认值 | 说明 |
//! | --- | --- | --- |
//! | `OCE_WORKSPACE` | `.` | 工作区根目录 |
//! | `OCE_API_URL` | `http://127.0.0.1:8986` | OCE 服务地址 |
//! | `OCE_API_KEY` | `sk-opencontextengine` | 数据面密钥（显式设成空串会被拒绝） |
//! | `OCE_STATE_PATH` | `<workspace>/.oce-client/state.sqlite3` | 状态库路径 |
//! | `OCE_IGNORE` | 空 | 运行时忽略规则，逗号或换行分隔 |
//! | `OCE_UPLOAD_CONCURRENCY`（新增） | `2` | 同时在途的 batch-upload 请求数，`1` 即 Python 版的串行上传 |
//! | `OCE_HTTP_TIMEOUT`（新增） | `300` | 单个 HTTP 请求超时（秒），同时是上传后等待 blob 就绪的总时长上限；Python 版固定 60 秒 |
//!
//! MCP 另有 `OCE_WORKSPACES`、`OCE_STATE_DIR`、`OCE_DEBOUNCE_MS`（500）、`OCE_INITIAL_SYNC`（background）、
//! `OCE_READY_TIMEOUT`（3）、`OCE_LOG_LEVEL`（warning）。
//!
//! Rust 版的 MCP 没有配置固定工作区（`--workspace` / `OCE_WORKSPACE(S)`）时不回退到当前目录，而是按需索引
//! 每次调用传入的 `workspace_folder`（代理托管时当前目录不是项目）。相关的新增项：`OCE_WORKSPACE_ROOTS`
//! （按平台路径分隔符分隔，对应 `--workspace-root`，可选的范围限制）与 `OCE_MAX_WORKSPACES`
//! （同时活动的按需工作区上限，默认 8，对应 `--max-workspaces`）。
//!
//! `OCE_MCP_PARALLEL_RETRIEVAL`（对应 `--parallel-retrieval`，默认 `1`）：异步 MCP 工具调用在同一工作区内读读并发
//! （持有工作区名额的调用只在取 checkpoint 快照时短暂加锁，远程请求在锁外，最多 4 个同时在途）；设为 `0` 时检索全程持有
//! 运行时锁、同一工作区串行（与 Python 版相同）。库的同步入口不受它影响，始终串行。
//!
//! `OCE_MCP_REUSE_ANCESTOR`（对应 `--reuse-ancestor`，默认 `1`）：按需索引时，传入的目录位于本客户端已建索引的工作区根之下，
//! 就复用那个上层目录的索引（只检索该子目录下的文件），不再为子目录单独建索引；设为 `0` 时与此前完全相同。
//!
//! 骨架（client-core 实现，client-mcp 使用）：公开类型、字段与函数签名是两边的约定。

use std::path::PathBuf;
use std::time::Duration;

use crate::context::{ContextOptions, WorkspaceContext};
use crate::defaults::{DEFAULT_API_KEY, DEFAULT_API_URL};
use crate::error::{ClientError, ClientResult};
use crate::http::{DEFAULT_HTTP_TIMEOUT, OceHttpClient};
use crate::util::{expand_user, py_splitlines, py_strip, resolve_path};

/// 并发上传默认值：4 个在途请求。
pub const DEFAULT_UPLOAD_CONCURRENCY: usize = 2;

/// 同时保持活动的按需工作区数量默认上限。
pub const DEFAULT_MAX_WORKSPACES: usize = 8;

/// Python `ClientSettings`。
#[derive(Debug, Clone, PartialEq)]
pub struct ClientSettings {
    pub root: PathBuf,
    pub api_url: String,
    pub api_key: String,
    pub state_path: Option<PathBuf>,
    pub runtime_patterns: Vec<String>,
    /// Rust 版新增：同时在途的 batch-upload 请求数（`OCE_UPLOAD_CONCURRENCY`，默认 2；1 = Python 版的串行行为）。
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

/// 环境变量查询函数（测试里用替身，避免修改进程环境）。
pub type EnvLookup<'a> = &'a dyn Fn(&str) -> Option<String>;

fn process_env(name: &str) -> Option<String> {
    std::env::var(name).ok()
}

impl ClientSettings {
    /// Python `ClientSettings.from_environment(..., require_api_key=...)`。
    pub fn from_environment(
        overrides: ClientOverrides,
        require_api_key: bool,
    ) -> ClientResult<Self> {
        Self::from_environment_with(overrides, require_api_key, &process_env)
    }

    /// 同 [`ClientSettings::from_environment`]，环境变量从 `env` 读取。
    pub fn from_environment_with(
        overrides: ClientOverrides,
        require_api_key: bool,
        env: EnvLookup<'_>,
    ) -> ClientResult<Self> {
        let root_raw = match overrides.root {
            Some(root) => root,
            None => PathBuf::from(env("OCE_WORKSPACE").unwrap_or_else(|| ".".to_string())),
        };
        let resolved_root = resolve_path(&expand_user(&root_raw.to_string_lossy()));
        let resolved_url = py_strip(
            &overrides
                .api_url
                .or_else(|| env("OCE_API_URL"))
                .unwrap_or_else(|| DEFAULT_API_URL.to_string()),
        )
        .to_string();
        let resolved_key = overrides
            .api_key
            .or_else(|| env("OCE_API_KEY"))
            .unwrap_or_else(|| DEFAULT_API_KEY.to_string());
        let resolved_state = resolve_path_option(
            overrides
                .state_path
                .map(|path| path.to_string_lossy().into_owned()),
            "OCE_STATE_PATH",
            env,
        );
        if resolved_url.is_empty() {
            return Err(ClientError::Configuration(
                "OCE API URL must not be empty".into(),
            ));
        }
        if require_api_key && resolved_key.is_empty() {
            return Err(ClientError::Configuration(
                "OCE API key is required; set OCE_API_KEY".into(),
            ));
        }
        let runtime_patterns = match overrides.runtime_patterns {
            Some(patterns) => patterns,
            None => iter_runtime_patterns([env("OCE_IGNORE").unwrap_or_default()]),
        };
        let upload_concurrency = match overrides.upload_concurrency {
            Some(value) => value,
            None => {
                resolve_usize_option("OCE_UPLOAD_CONCURRENCY", DEFAULT_UPLOAD_CONCURRENCY, env)?
            }
        };
        if upload_concurrency < 1 {
            return Err(ClientError::Configuration(
                "upload concurrency must be at least 1".into(),
            ));
        }
        let http_timeout = match overrides.http_timeout {
            Some(value) => value,
            None => {
                let seconds = resolve_float_option(
                    None,
                    "OCE_HTTP_TIMEOUT",
                    DEFAULT_HTTP_TIMEOUT.as_secs_f64(),
                    env,
                )?;
                duration_from_seconds(seconds, "OCE_HTTP_TIMEOUT")?
            }
        };
        if http_timeout.is_zero() {
            return Err(ClientError::Configuration(
                "HTTP timeout must be greater than 0".into(),
            ));
        }
        Ok(Self {
            root: resolved_root,
            api_url: resolved_url.trim_end_matches('/').to_string(),
            api_key: resolved_key,
            state_path: resolved_state,
            runtime_patterns,
            upload_concurrency,
            http_timeout,
        })
    }
}

fn duration_from_seconds(seconds: f64, name: &str) -> ClientResult<Duration> {
    if seconds.is_nan() || seconds < 0.0 {
        return Err(ClientError::Configuration(format!(
            "{name} must be a non-negative number"
        )));
    }
    // 极大值（含 inf）按「几乎不超时」处理。
    Ok(Duration::try_from_secs_f64(seconds).unwrap_or(Duration::from_secs(u32::MAX as u64)))
}

/// Python `McpConfiguration.initial_sync` 的取值。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InitialSync {
    Background,
    Blocking,
    Off,
}

impl InitialSync {
    pub fn as_str(self) -> &'static str {
        match self {
            InitialSync::Background => "background",
            InitialSync::Blocking => "blocking",
            InitialSync::Off => "off",
        }
    }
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
    /// Rust 版新增：按需索引的范围限制（`--workspace-root` / `OCE_WORKSPACE_ROOTS`），已解析、去重。
    pub ondemand_roots: Vec<PathBuf>,
    /// Rust 版新增：同时保持活动的按需工作区上限（`--max-workspaces` / `OCE_MAX_WORKSPACES`，默认 8）。
    pub max_workspaces: usize,
    /// Rust 版新增：异步 MCP 工具调用的同一工作区读读并发（`--parallel-retrieval` / `OCE_MCP_PARALLEL_RETRIEVAL`，默认开）。
    pub parallel_retrieval: bool,
    /// Rust 版新增：子目录复用上层目录已建的索引（`--reuse-ancestor` / `OCE_MCP_REUSE_ANCESTOR`，默认开）。
    pub reuse_ancestor: bool,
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
    pub ondemand_roots: Option<Vec<PathBuf>>,
    pub max_workspaces: Option<usize>,
    /// `1/true/yes/on` 或 `0/false/no/off`（不区分大小写）；`None` 时取 `OCE_MCP_PARALLEL_RETRIEVAL`，默认开。
    pub parallel_retrieval: Option<String>,
    /// 取值同上；`None` 时取 `OCE_MCP_REUSE_ANCESTOR`，默认开。
    pub reuse_ancestor: Option<String>,
}

impl McpConfiguration {
    /// Python `McpConfiguration.from_environment`。
    pub fn from_environment(overrides: McpOverrides) -> ClientResult<Self> {
        Self::from_environment_with(overrides, &process_env)
    }

    /// 同 [`McpConfiguration::from_environment`]，环境变量从 `env` 读取。
    pub fn from_environment_with(
        overrides: McpOverrides,
        env: EnvLookup<'_>,
    ) -> ClientResult<Self> {
        let ondemand_roots = resolve_ondemand_roots(overrides.ondemand_roots, env)?;
        let max_workspaces = match overrides.max_workspaces {
            Some(value) => value,
            None => resolve_usize_option("OCE_MAX_WORKSPACES", DEFAULT_MAX_WORKSPACES, env)?,
        };
        if max_workspaces < 1 {
            return Err(ClientError::Configuration(
                "max-workspaces must be at least 1".into(),
            ));
        }
        let roots = resolve_mcp_roots(overrides.workspace_roots, env);
        let resolved_state_dir = resolve_path_option(
            overrides
                .state_dir
                .map(|path| path.to_string_lossy().into_owned()),
            "OCE_STATE_DIR",
            env,
        );
        let client = ClientSettings::from_environment_with(
            ClientOverrides {
                // 零个固定工作区时 `client.root` 只是个占位（按需工作区各自替换），取第一个按需根或默认值。
                root: roots.first().or_else(|| ondemand_roots.first()).cloned(),
                api_url: overrides.api_url,
                api_key: None,
                state_path: overrides.state_path,
                runtime_patterns: overrides.runtime_patterns,
                upload_concurrency: overrides.upload_concurrency,
                http_timeout: overrides.http_timeout,
            },
            true,
            env,
        )?;
        if client.state_path.is_some() && resolved_state_dir.is_some() {
            return Err(ClientError::Configuration(
                "MCP state configuration is ambiguous; choose OCE_STATE_PATH/--state-path \
                 or OCE_STATE_DIR/--state-dir"
                    .into(),
            ));
        }
        if roots.len() > 1 && client.state_path.is_some() && resolved_state_dir.is_none() {
            return Err(ClientError::Configuration(
                "multiple MCP workspaces cannot share OCE_STATE_PATH; use --state-dir \
                 or OCE_STATE_DIR"
                    .into(),
            ));
        }

        let resolved_debounce =
            resolve_int_option(overrides.debounce_ms, "OCE_DEBOUNCE_MS", 500, env)?;
        if resolved_debounce < 0 {
            return Err(ClientError::Configuration(
                "debounce-ms must not be negative".into(),
            ));
        }
        let initial_text = py_strip(
            &overrides
                .initial_sync
                .or_else(|| env("OCE_INITIAL_SYNC"))
                .unwrap_or_else(|| "background".to_string()),
        )
        .to_lowercase();
        let initial_sync = match initial_text.as_str() {
            "background" => InitialSync::Background,
            "blocking" => InitialSync::Blocking,
            "off" => InitialSync::Off,
            _ => {
                return Err(ClientError::Configuration(
                    "initial-sync must be one of: background, blocking, off".into(),
                ));
            }
        };
        let resolved_timeout =
            resolve_float_option(overrides.ready_timeout, "OCE_READY_TIMEOUT", 3.0, env)?;
        if resolved_timeout < 0.0 {
            return Err(ClientError::Configuration(
                "ready-timeout must not be negative".into(),
            ));
        }
        let ready_timeout = duration_from_seconds(resolved_timeout, "ready-timeout")?;
        let log_level = py_strip(
            &overrides
                .log_level
                .or_else(|| env("OCE_LOG_LEVEL"))
                .unwrap_or_else(|| "warning".to_string()),
        )
        .to_lowercase();
        if !["debug", "info", "warning", "error", "critical"].contains(&log_level.as_str()) {
            return Err(ClientError::Configuration(
                "log-level must be one of: debug, info, warning, error, critical".into(),
            ));
        }
        let parallel_retrieval = resolve_switch(
            overrides.parallel_retrieval,
            "OCE_MCP_PARALLEL_RETRIEVAL",
            "parallel-retrieval",
            env,
        )?;
        let reuse_ancestor = resolve_switch(
            overrides.reuse_ancestor,
            "OCE_MCP_REUSE_ANCESTOR",
            "reuse-ancestor",
            env,
        )?;
        Ok(Self {
            client,
            workspace_roots: roots,
            state_dir: resolved_state_dir,
            debounce_ms: resolved_debounce as u64,
            initial_sync,
            ready_timeout,
            log_level,
            ondemand_roots,
            max_workspaces,
            parallel_retrieval,
            reuse_ancestor,
        })
    }
}

/// 默认开的布尔开关：参数优先，其次环境变量；`1/true/yes/on` 或 `0/false/no/off`（不区分大小写，未设置或空串为开）。
fn resolve_switch(
    value: Option<String>,
    name: &str,
    label: &str,
    env: EnvLookup<'_>,
) -> ClientResult<bool> {
    let text = py_strip(&value.or_else(|| env(name)).unwrap_or_default()).to_lowercase();
    match text.as_str() {
        "" | "1" | "true" | "yes" | "on" => Ok(true),
        "0" | "false" | "no" | "off" => Ok(false),
        _ => Err(ClientError::Configuration(format!(
            "{label} must be one of: 1, 0, true, false, yes, no, on, off"
        ))),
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
        if self.context.is_none() {
            if !self.settings.root.is_dir() {
                return Err(ClientError::Configuration(format!(
                    "workspace is not a directory: {}",
                    self.settings.root.display()
                )));
            }
            let api = OceHttpClient::new(
                &self.settings.api_url,
                &self.settings.api_key,
                self.settings.http_timeout,
            );
            let options = ContextOptions {
                state_path: self.settings.state_path.clone(),
                runtime_patterns: self.settings.runtime_patterns.clone(),
                upload_concurrency: self.settings.upload_concurrency,
                // 等待 blob 就绪的总时长与单请求超时共用同一个配置。
                ready_timeout: self.settings.http_timeout,
                ..ContextOptions::default()
            };
            self.context = Some(WorkspaceContext::open(
                &self.settings.root,
                Box::new(api),
                options,
            )?);
        }
        match self.context.as_mut() {
            Some(context) => Ok(context),
            None => Err(ClientError::State("workspace context unavailable".into())),
        }
    }

    /// 已创建的上下文（不会为了取它而打开状态库）。
    pub fn context_if_open(&mut self) -> Option<&mut WorkspaceContext> {
        self.context.as_mut()
    }

    pub fn close(&mut self) {
        if let Some(mut context) = self.context.take() {
            context.close();
        }
    }
}

impl Drop for ClientRuntime {
    fn drop(&mut self) {
        self.close();
    }
}

/// Python `iter_runtime_patterns`：按逗号与换行拆分、去空白、去空项。
pub fn iter_runtime_patterns<I, S>(values: I) -> Vec<String>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut patterns = Vec::new();
    for value in values {
        let normalized = value.as_ref().replace('\r', "\n");
        for comma_group in normalized.split(',') {
            for line in py_splitlines(comma_group) {
                let stripped = py_strip(line);
                if !stripped.is_empty() {
                    patterns.push(stripped.to_string());
                }
            }
        }
    }
    patterns
}

/// Python `_resolve_path_option`：空白字符串视为未设置。
fn resolve_path_option(value: Option<String>, name: &str, env: EnvLookup<'_>) -> Option<PathBuf> {
    let raw = value.or_else(|| env(name))?;
    if py_strip(&raw).is_empty() {
        return None;
    }
    Some(resolve_path(&expand_user(&raw)))
}

/// 解析 `--workspace-root` / `OCE_WORKSPACE_ROOTS`：每个根必须是已存在的目录，且不能是文件系统根；去重。
fn resolve_ondemand_roots(
    values: Option<Vec<PathBuf>>,
    env: EnvLookup<'_>,
) -> ClientResult<Vec<PathBuf>> {
    let raw_values: Vec<String> = match values {
        Some(values) => values
            .into_iter()
            .map(|path| path.to_string_lossy().into_owned())
            .collect(),
        None => match env("OCE_WORKSPACE_ROOTS").filter(|text| !text.is_empty()) {
            Some(configured) => std::env::split_paths(&configured)
                .map(|path| path.to_string_lossy().into_owned())
                .filter(|part| !py_strip(part).is_empty())
                .collect(),
            None => Vec::new(),
        },
    };
    let mut roots: Vec<PathBuf> = Vec::new();
    for value in raw_values {
        let resolved = resolve_path(&expand_user(&value));
        if !resolved.is_dir() {
            return Err(ClientError::Configuration(format!(
                "workspace root is not a directory: {}",
                resolved.display()
            )));
        }
        if resolved.parent().is_none() {
            return Err(ClientError::Configuration(format!(
                "refusing to use the filesystem root as a workspace root: {}",
                resolved.display()
            )));
        }
        if !roots.contains(&resolved) {
            roots.push(resolved);
        }
    }
    Ok(roots)
}

/// 固定工作区：`--workspace` > `OCE_WORKSPACES` > `OCE_WORKSPACE`，解析、去重。都没配置时返回空，
/// 即零配置按需索引；不回退到当前目录（代理托管时当前目录不是项目）。
fn resolve_mcp_roots(values: Option<Vec<PathBuf>>, env: EnvLookup<'_>) -> Vec<PathBuf> {
    let raw_values: Vec<String> = match values {
        Some(values) => values
            .into_iter()
            .map(|path| path.to_string_lossy().into_owned())
            .collect(),
        None => match env("OCE_WORKSPACES").filter(|text| !text.is_empty()) {
            Some(configured) => std::env::split_paths(&configured)
                .map(|path| path.to_string_lossy().into_owned())
                .filter(|part| !part.is_empty())
                .collect(),
            None => match env("OCE_WORKSPACE") {
                Some(single) if !py_strip(&single).is_empty() => vec![single],
                _ => Vec::new(),
            },
        },
    };
    let mut roots: Vec<PathBuf> = Vec::new();
    for value in raw_values {
        let resolved = resolve_path(&expand_user(&value));
        if !roots.contains(&resolved) {
            roots.push(resolved);
        }
    }
    roots
}

fn resolve_int_option(
    value: Option<i64>,
    name: &str,
    default: i64,
    env: EnvLookup<'_>,
) -> ClientResult<i64> {
    if let Some(value) = value {
        return Ok(value);
    }
    match env(name) {
        None => Ok(default),
        Some(raw) => py_strip(&raw)
            .parse::<i64>()
            .map_err(|_| ClientError::Configuration(format!("{name} must be an integer"))),
    }
}

fn resolve_usize_option(name: &str, default: usize, env: EnvLookup<'_>) -> ClientResult<usize> {
    match env(name) {
        None => Ok(default),
        Some(raw) => py_strip(&raw)
            .parse::<usize>()
            .map_err(|_| ClientError::Configuration(format!("{name} must be an integer"))),
    }
}

fn resolve_float_option(
    value: Option<f64>,
    name: &str,
    default: f64,
    env: EnvLookup<'_>,
) -> ClientResult<f64> {
    if let Some(value) = value {
        return Ok(value);
    }
    match env(name) {
        None => Ok(default),
        Some(raw) => py_strip(&raw)
            .parse::<f64>()
            .map_err(|_| ClientError::Configuration(format!("{name} must be a number"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn env_of(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn patterns_split_on_commas_and_newlines() {
        assert_eq!(
            iter_runtime_patterns(["*.generated.py, *.cache", "a\r\nb,,\n  c  "]),
            vec!["*.generated.py", "*.cache", "a", "b", "c"]
        );
        assert!(iter_runtime_patterns([""]).is_empty());
    }

    #[test]
    fn default_service_settings() {
        let dir = tempfile::tempdir().unwrap();
        let env = env_of(&[]);
        let settings = ClientSettings::from_environment_with(
            ClientOverrides {
                root: Some(dir.path().to_path_buf()),
                ..Default::default()
            },
            true,
            &|k| env.get(k).cloned(),
        )
        .unwrap();
        assert_eq!(settings.api_url, DEFAULT_API_URL);
        assert_eq!(settings.api_key, DEFAULT_API_KEY);
        assert_eq!(settings.upload_concurrency, 2);
        assert_eq!(settings.http_timeout, Duration::from_secs(300));
    }

    #[test]
    fn empty_api_key_is_rejected_only_when_required() {
        let env = env_of(&[("OCE_API_KEY", "")]);
        let lookup = |k: &str| env.get(k).cloned();
        let error =
            ClientSettings::from_environment_with(ClientOverrides::default(), true, &lookup)
                .unwrap_err();
        assert!(error.to_string().contains("OCE API key is required"));
        assert!(
            ClientSettings::from_environment_with(ClientOverrides::default(), false, &lookup)
                .is_ok()
        );
    }

    #[test]
    fn environment_values_are_used() {
        let env = env_of(&[
            ("OCE_IGNORE", "*.generated.py, *.cache"),
            ("OCE_API_URL", " http://example.test/// "),
            ("OCE_UPLOAD_CONCURRENCY", "3"),
            ("OCE_HTTP_TIMEOUT", "12.5"),
        ]);
        let settings =
            ClientSettings::from_environment_with(ClientOverrides::default(), true, &|k| {
                env.get(k).cloned()
            })
            .unwrap();
        assert_eq!(settings.runtime_patterns, vec!["*.generated.py", "*.cache"]);
        assert_eq!(settings.api_url, "http://example.test");
        assert_eq!(settings.upload_concurrency, 3);
        assert_eq!(settings.http_timeout, Duration::from_millis(12_500));
    }

    #[test]
    fn invalid_numbers_are_configuration_errors() {
        let env = env_of(&[("OCE_UPLOAD_CONCURRENCY", "many")]);
        let error = ClientSettings::from_environment_with(ClientOverrides::default(), true, &|k| {
            env.get(k).cloned()
        })
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "OCE_UPLOAD_CONCURRENCY must be an integer"
        );
        let env = env_of(&[("OCE_HTTP_TIMEOUT", "0")]);
        assert!(
            ClientSettings::from_environment_with(ClientOverrides::default(), true, &|k| env
                .get(k)
                .cloned())
            .is_err()
        );
    }

    #[test]
    fn mcp_configuration_validation() {
        let dir = tempfile::tempdir().unwrap();
        let a = dir.path().join("a");
        let b = dir.path().join("b");
        std::fs::create_dir_all(&a).unwrap();
        std::fs::create_dir_all(&b).unwrap();
        let env = env_of(&[]);
        let lookup = |k: &str| env.get(k).cloned();
        let config = McpConfiguration::from_environment_with(
            McpOverrides {
                workspace_roots: Some(vec![a.clone(), b.clone(), a.clone()]),
                ..Default::default()
            },
            &lookup,
        )
        .unwrap();
        assert_eq!(config.workspace_roots.len(), 2);
        assert_eq!(config.debounce_ms, 500);
        assert_eq!(config.initial_sync, InitialSync::Background);
        assert_eq!(config.ready_timeout, Duration::from_secs(3));
        assert_eq!(config.log_level, "warning");
        assert!(config.parallel_retrieval, "读读并发默认开");

        let error = McpConfiguration::from_environment_with(
            McpOverrides {
                workspace_roots: Some(vec![a.clone(), b.clone()]),
                state_path: Some(dir.path().join("s.sqlite3")),
                ..Default::default()
            },
            &lookup,
        )
        .unwrap_err();
        assert!(error.to_string().contains("multiple MCP workspaces"));

        let error = McpConfiguration::from_environment_with(
            McpOverrides {
                workspace_roots: Some(vec![a.clone()]),
                initial_sync: Some("sometimes".into()),
                ..Default::default()
            },
            &lookup,
        )
        .unwrap_err();
        assert!(error.to_string().contains("initial-sync must be one of"));
    }

    #[test]
    fn parallel_retrieval_switch_parsing() {
        let dir = tempfile::tempdir().unwrap();
        let parse = |pairs: &[(&str, &str)], flag: Option<&str>| {
            let env = env_of(pairs);
            McpConfiguration::from_environment_with(
                McpOverrides {
                    workspace_roots: Some(vec![dir.path().to_path_buf()]),
                    parallel_retrieval: flag.map(str::to_string),
                    ..Default::default()
                },
                &|k| env.get(k).cloned(),
            )
        };
        assert!(parse(&[], None).unwrap().parallel_retrieval);
        for on in ["", "1", "true", " Yes ", "ON"] {
            assert!(
                parse(&[("OCE_MCP_PARALLEL_RETRIEVAL", on)], None)
                    .unwrap()
                    .parallel_retrieval,
                "{on:?}"
            );
        }
        for off in ["0", "false", "No", " off "] {
            assert!(
                !parse(&[("OCE_MCP_PARALLEL_RETRIEVAL", off)], None)
                    .unwrap()
                    .parallel_retrieval,
                "{off:?}"
            );
        }
        // 命令行参数优先于环境变量。
        assert!(
            !parse(&[("OCE_MCP_PARALLEL_RETRIEVAL", "1")], Some("0"))
                .unwrap()
                .parallel_retrieval
        );
        let error = parse(&[("OCE_MCP_PARALLEL_RETRIEVAL", "maybe")], None).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("parallel-retrieval must be one of")
        );
    }

    #[test]
    fn reuse_ancestor_switch_parsing() {
        let dir = tempfile::tempdir().unwrap();
        let parse = |pairs: &[(&str, &str)], flag: Option<&str>| {
            let env = env_of(pairs);
            McpConfiguration::from_environment_with(
                McpOverrides {
                    workspace_roots: Some(vec![dir.path().to_path_buf()]),
                    reuse_ancestor: flag.map(str::to_string),
                    ..Default::default()
                },
                &|k| env.get(k).cloned(),
            )
        };
        assert!(parse(&[], None).unwrap().reuse_ancestor, "默认开");
        for on in ["", "1", "true", " Yes ", "ON"] {
            assert!(
                parse(&[("OCE_MCP_REUSE_ANCESTOR", on)], None)
                    .unwrap()
                    .reuse_ancestor,
                "{on:?}"
            );
        }
        for off in ["0", "false", "No", " off "] {
            assert!(
                !parse(&[("OCE_MCP_REUSE_ANCESTOR", off)], None)
                    .unwrap()
                    .reuse_ancestor,
                "{off:?}"
            );
        }
        // 命令行参数优先于环境变量；与读读并发开关互不影响。
        let config = parse(
            &[
                ("OCE_MCP_REUSE_ANCESTOR", "1"),
                ("OCE_MCP_PARALLEL_RETRIEVAL", "0"),
            ],
            Some("0"),
        )
        .unwrap();
        assert!(!config.reuse_ancestor);
        assert!(!config.parallel_retrieval);
        let error = parse(&[("OCE_MCP_REUSE_ANCESTOR", "maybe")], None).unwrap_err();
        assert_eq!(
            error.to_string(),
            "reuse-ancestor must be one of: 1, 0, true, false, yes, no, on, off"
        );
    }
}
