//! 对应 Python `mcp_server.py`：`oce-client-mcp` stdio MCP server（官方 Rust SDK `rmcp`）。
//!
//! MCP 线上格式以 Python 版（FastMCP）的实际输出为准（黄金样本固化在本文件的测试里）：
//! - `tools/list`：一个工具 `codebase-retrieval`，inputSchema / outputSchema 与 FastMCP 生成的相同；
//! - `tools/call` 成功：`content` 为缩进 2 的 JSON 文本，同时带 `structuredContent`，`isError: false`；
//! - 失败（参数为空、工作区未配置、未知工具、缺参数）：`isError: true`，文本以
//!   `Error executing tool codebase-retrieval: ` 开头（未知工具为 `Unknown tool: <name>`），不带 `structuredContent`；
//! - 索引状态为 `indexing` / `error` 时仍是成功的调用（`status` 字段区分），与 Python 一致。
//!
//! 工具处理函数里的阻塞工作（等待就绪、检索）都放进 `spawn_blocking`，stdout 只留给 MCP 协议，日志只写 stderr。

use std::collections::HashMap;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use clap::Parser;
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, JsonObject,
    ListToolsResult, PaginatedRequestParams, ServerCapabilities, ServerConfig, Tool,
};
use rmcp::service::{RequestContext, RoleServer};
use rmcp::transport::IntoTransport;
use rmcp::{ErrorData as McpError, ServerHandler, ServiceExt};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::Semaphore;

use crate::error::{ClientError, ClientResult};
use crate::indexer::{
    IndexerBackend, RetrievalPayload, WaitStatus, WorkspaceIndexer, expand_user, resolve_path,
};
use crate::runtime::{
    ClientSettings, DEFAULT_MAX_WORKSPACES, InitialSync, McpConfiguration, McpOverrides,
    iter_runtime_patterns,
};

/// 工具名。
pub const TOOL_NAME: &str = "codebase-retrieval";

/// Python `TOOL_DESCRIPTION` 原文。
pub const TOOL_DESCRIPTION: &str = "This tool is Open Context Engine(oce), Open source codebase context engine. It:
1. Takes in a natural language description of the code you are looking for;
2. Uses a proprietary retrieval/embedding model suite that produces the highest-quality recall of relevant code snippets from across the codebase;
3. Maintains a real-time index of the codebase, so the results are always up-to-date and reflects the current state of the codebase;
4. Can retrieve across different programming languages;
5. Only reflects the current state of the codebase on the disk, and has no information on version control or code history.";

pub const INFORMATION_REQUEST_DESCRIPTION: &str = "A description of the information you need.";
pub const WORKSPACE_FOLDER_DESCRIPTION: &str = "Path to the workspace folder to search. Required when multiple workspace folders are open. Use the folder paths shown in your system prompt.";

/// 配置了按需根时追加到 `workspace_folder` 描述后的说明（根列表由 `, ` 连接）。
pub fn ondemand_description(roots: &[PathBuf], allow_any: bool) -> String {
    let listed: Vec<String> = roots.iter().map(|r| r.display().to_string()).collect();
    let any = format!(
        "可传任意项目根目录（目录内直接包含 {} 等项目标志）",
        PROJECT_MARKERS[..4].join("、")
    );
    let tail = match (listed.is_empty(), allow_any) {
        (false, false) => format!("本服务按需索引以下目录中的项目：{}", listed.join(", ")),
        (false, true) => format!(
            "本服务按需索引以下目录中的项目：{}；此外{any}",
            listed.join(", ")
        ),
        (true, _) => any,
    };
    format!("{WORKSPACE_FOLDER_DESCRIPTION} 必须传当前项目根目录的绝对路径；{tail}")
}

/// 项目标志：`allow_any_workspace` 时，目录内直接包含其中之一（或 `*.sln` / `*.csproj`）才视为项目根。
pub const PROJECT_MARKERS: &[&str] = &[
    ".git",
    ".hg",
    ".svn",
    "pom.xml",
    "build.gradle",
    "build.gradle.kts",
    "settings.gradle",
    "package.json",
    "go.mod",
    "Cargo.toml",
    "pyproject.toml",
    "setup.py",
    "requirements.txt",
    "*.sln",
    "*.csproj",
    "composer.json",
    "Gemfile",
    "CMakeLists.txt",
    "Makefile",
];

/// 目录项名字里是否有项目标志（`windows` 时不区分大小写，与文件系统一致）。
pub fn has_project_marker<I, S>(names: I, windows: bool) -> bool
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    names.into_iter().any(|name| {
        let name = name.as_ref();
        let name = if windows {
            name.to_lowercase()
        } else {
            name.to_string()
        };
        PROJECT_MARKERS
            .iter()
            .any(|marker| match marker.strip_prefix('*') {
                Some(suffix) => name.len() > suffix.len() && name.ends_with(suffix),
                None if windows => name == marker.to_lowercase(),
                None => name == *marker,
            })
    })
}

/// 路径是否是文件系统根：Unix 的 `/`；Windows 的盘符根（`C:\`、`\\?\C:\`）与 UNC 共享根
/// （`\\server\share`、`\\?\UNC\server\share`）。先剥掉锚点前缀再数组件，纯函数。
pub fn is_filesystem_root(path: &str, windows: bool) -> bool {
    if !windows {
        return path_components(path, false).is_empty();
    }
    let text = normcase(path, true);
    let (unc, rest) = if let Some(rest) = text
        .strip_prefix("\\\\?\\unc\\")
        .or_else(|| text.strip_prefix("\\\\.\\unc\\"))
    {
        (true, rest)
    } else if let Some(rest) = text
        .strip_prefix("\\\\?\\")
        .or_else(|| text.strip_prefix("\\\\.\\"))
    {
        (false, rest)
    } else if let Some(rest) = text.strip_prefix("\\\\") {
        (true, rest)
    } else {
        (false, text.as_str())
    };
    let count = rest.split('\\').filter(|part| !part.is_empty()).count();
    // UNC：`server` 与 `share` 两个组件即为共享根；盘符：`c:` 一个组件。
    count <= if unc { 2 } else { 1 }
}

/// `allow_any_workspace` 下被直接拒绝的目录：文件系统根、用户主目录本身、主目录的直接父目录
/// （按 `normcase` 语义比较；纯函数，便于在任意平台上验证 Windows 规则）。返回拒绝原因。
pub fn forbidden_workspace_reason(
    path: &str,
    home: Option<&str>,
    windows: bool,
) -> Option<&'static str> {
    if is_filesystem_root(path, windows) {
        return Some("the filesystem root");
    }
    let parts = path_components(path, windows);
    let home_parts = path_components(home?, windows);
    if home_parts.is_empty() {
        return None;
    }
    if parts == home_parts {
        return Some("the home directory");
    }
    if parts[..] == home_parts[..home_parts.len() - 1] {
        return Some("the parent of the home directory");
    }
    None
}

/// 配置了按需根时的 inputSchema：`workspace_folder` 必填，描述追加按需根说明。
fn ondemand_input_schema(roots: &[PathBuf], allow_any: bool) -> JsonObject {
    json_object(json!({
        "properties": {
            "information_request": {
                "description": INFORMATION_REQUEST_DESCRIPTION,
                "title": "Information Request",
                "type": "string"
            },
            "workspace_folder": {
                "description": ondemand_description(roots, allow_any),
                "title": "Workspace Folder",
                "type": "string"
            }
        },
        "required": ["information_request", "workspace_folder"],
        "title": "codebase_retrievalArguments",
        "type": "object"
    }))
}

/// 工具的 inputSchema，逐项对齐 FastMCP 的输出（含 `title`、`default: null`）。
fn input_schema() -> JsonObject {
    json_object(json!({
        "properties": {
            "information_request": {
                "description": INFORMATION_REQUEST_DESCRIPTION,
                "title": "Information Request",
                "type": "string"
            },
            "workspace_folder": {
                "default": null,
                "description": WORKSPACE_FOLDER_DESCRIPTION,
                "title": "Workspace Folder",
                "type": "string"
            }
        },
        "required": ["information_request"],
        "title": "codebase_retrievalArguments",
        "type": "object"
    }))
}

fn output_schema() -> JsonObject {
    json_object(json!({
        "additionalProperties": true,
        "title": "codebase_retrievalDictOutput",
        "type": "object"
    }))
}

fn json_object(value: Value) -> JsonObject {
    match value {
        Value::Object(map) => map,
        _ => JsonObject::new(),
    }
}

/// `tools/list` 里的唯一工具定义。
pub fn tool_definition() -> Tool {
    Tool::new(TOOL_NAME, TOOL_DESCRIPTION, input_schema())
        .with_raw_output_schema(Arc::new(output_schema()))
}

/// 配置了按需根（`ondemand_roots` 非空）时的工具定义；为空时与 [`tool_definition`] 逐字相同。
pub fn tool_definition_for(ondemand_roots: &[PathBuf]) -> Tool {
    tool_definition_with(ondemand_roots, false)
}

/// 同 [`tool_definition_for`]，另可开启 `allow_any_workspace`（此时 `workspace_folder` 同样必填）。
pub fn tool_definition_with(ondemand_roots: &[PathBuf], allow_any: bool) -> Tool {
    if ondemand_roots.is_empty() && !allow_any {
        return tool_definition();
    }
    Tool::new(
        TOOL_NAME,
        TOOL_DESCRIPTION,
        ondemand_input_schema(ondemand_roots, allow_any),
    )
    .with_raw_output_schema(Arc::new(output_schema()))
}

/// Python `create_server` 的关键字参数。
#[derive(Debug, Clone)]
pub struct ServerOptions {
    /// `None` 时用 `settings.root`。
    pub workspace_roots: Option<Vec<PathBuf>>,
    pub state_dir: Option<PathBuf>,
    pub debounce_ms: u64,
    pub initial_sync: InitialSync,
    pub ready_timeout: Duration,
    pub log_level: String,
    /// Rust 版新增：允许按需索引的上级目录（已解析）；非空且 `workspace_roots` 为空时零个静态工作区启动。
    pub ondemand_roots: Vec<PathBuf>,
    /// Rust 版新增：同时活动的按需工作区上限。
    pub max_workspaces: usize,
    /// Rust 版新增：`workspace_folder` 不在任何根下时，只要是项目根目录也按需索引（`--allow-any-workspace`）。
    pub allow_any_workspace: bool,
    /// 仅供测试：模拟常驻清理线程创建失败（启动应报错）。
    #[doc(hidden)]
    pub simulate_reaper_spawn_failure: bool,
    /// Rust 版新增：用户主目录（`allow_any_workspace` 下拒绝它及其直接父目录）；`None` 时取 HOME / USERPROFILE。
    pub home_dir: Option<PathBuf>,
    /// Rust 版新增：按需工作区默认状态目录（无 `state_dir` 时使用）；`None` 为 `~/.oce/client-state`。
    pub ondemand_state_dir: Option<PathBuf>,
}

impl Default for ServerOptions {
    fn default() -> Self {
        Self {
            workspace_roots: None,
            state_dir: None,
            debounce_ms: 500,
            initial_sync: InitialSync::Background,
            ready_timeout: Duration::from_secs(3),
            log_level: "warning".to_string(),
            ondemand_roots: Vec::new(),
            allow_any_workspace: false,
            simulate_reaper_spawn_failure: false,
            home_dir: None,
            max_workspaces: DEFAULT_MAX_WORKSPACES,
            ondemand_state_dir: None,
        }
    }
}

/// Python `runtime_factory`：为每个工作区创建索引器的运行时、监听与忽略规则部件。
pub type BackendFactory = Arc<dyn Fn(&ClientSettings) -> IndexerBackend + Send + Sync>;

/// 生产用的工厂：真实运行时、监听与忽略规则。
pub fn real_backend_factory() -> BackendFactory {
    Arc::new(IndexerBackend::real)
}

struct Core {
    /// 去重后的工作区根，保持配置顺序（报错信息按此顺序列出）。
    roots: Vec<PathBuf>,
    indexers: HashMap<PathBuf, Arc<WorkspaceIndexer>>,
    ready_timeout: Duration,
    initial_sync: InitialSync,
    /// 每个工作区的工具调用并发闸门：超出的调用在异步侧排队，不占用 blocking 线程。
    gates: HashMap<PathBuf, Arc<Semaphore>>,
    /// 按需索引：允许的上级目录（已解析）。
    ondemand_roots: Vec<PathBuf>,
    allow_any_workspace: bool,
    home_dir: Option<PathBuf>,
    max_workspaces: usize,
    /// 按需工作区状态库所在目录（`--state-dir`，否则 `~/.oce/client-state`）。
    ondemand_state_dir: PathBuf,
    base_settings: ClientSettings,
    backend_factory: BackendFactory,
    debounce_ms: u64,
    ondemand: Arc<Mutex<OnDemand>>,
    /// 常驻清理线程（只在启用按需索引时创建）：淘汰不再创建任何线程。
    reaper: Option<Reaper>,
}

/// 常驻清理线程的句柄：淘汰任务经 `tx` 入队；`shutdown` 设置 `end_deadline` 后丢掉 `tx` 让它收尾退出。
struct Reaper {
    tx: Mutex<Option<std::sync::mpsc::Sender<Victim>>>,
    handle: Mutex<Option<std::thread::JoinHandle<()>>>,
    end_deadline: Arc<Mutex<Option<Instant>>>,
}

/// 按需工作区表。
#[derive(Default)]
struct OnDemand {
    /// 键为 `path_key`（Windows 不区分大小写）。
    entries: HashMap<String, OnDemandEntry>,
    /// 单调递增的使用序号（LRU）。
    tick: u64,
    /// 已 `shutdown`：不再创建新的按需索引器。
    closed: bool,
    /// 已移出表、正在退出的按需工作区：旧同步线程真正结束前保留记录，期间不得为同一工作区新建实例。
    stopping: HashMap<String, StoppingEntry>,
}

struct StoppingEntry {
    signal: Arc<StopSignal>,
    indexer: Arc<WorkspaceIndexer>,
}

/// 「旧实例已完全退出」的信号。
struct StopSignal {
    done: AtomicBool,
    notify: tokio::sync::Notify,
}

impl StopSignal {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            done: AtomicBool::new(false),
            notify: tokio::sync::Notify::new(),
        })
    }

    fn is_done(&self) -> bool {
        self.done.load(Ordering::SeqCst)
    }

    fn finish(&self) {
        self.done.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    /// 异步等待到退出完成或截止时间；返回是否已完成。
    async fn wait_until(&self, deadline: Option<Instant>) -> bool {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.is_done() {
                return true;
            }
            match deadline {
                Some(deadline) => {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero()
                        || tokio::time::timeout(remaining, notified).await.is_err()
                    {
                        return self.is_done();
                    }
                }
                None => notified.await,
            }
        }
    }

    /// 阻塞等待（同步入口用）。
    fn wait_blocking(&self, deadline: Option<Instant>) -> bool {
        while !self.is_done() {
            if deadline.is_some_and(|d| Instant::now() >= d) {
                return false;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        true
    }
}

/// 因超出活动上限被移出表、等待停止的按需索引器。
struct Victim {
    key: String,
    indexer: Arc<WorkspaceIndexer>,
    signal: Arc<StopSignal>,
}

/// 旧实例已完全退出（或放弃等待）：从「正在退出」表里移除记录并发出完成信号。
fn finish_record(ondemand: &Mutex<OnDemand>, victim: &Victim) {
    lock(ondemand).stopping.remove(&victim.key);
    victim.signal.finish();
}

impl Core {
    /// 淘汰：先在调用线程里非阻塞地通知旧索引器停止，再把「等待退出 + 关闭运行时 + 清理记录」交给常驻清理线程。
    /// 不创建线程、不阻塞调用方；`stopping` 记录在清理完成前一直挡着该工作区。
    fn dispatch_evictions(&self, victims: Vec<Victim>) {
        for victim in victims {
            victim.indexer.signal_stop();
            let leftover = match &self.reaper {
                Some(reaper) => match lock(&reaper.tx).as_ref() {
                    Some(tx) => tx.send(victim).err().map(|err| err.0),
                    None => Some(victim),
                },
                None => Some(victim),
            };
            if let Some(victim) = leftover {
                // 清理线程已结束（关闭期间）：就地收尾，不遗留记录；旧实例已收到停止通知。
                tracing::warn!("清理线程已结束，就地收尾被淘汰的工作区 {}", victim.key);
                let _ = victim.indexer.wait_stopped(Some(Instant::now()));
                finish_record(&self.ondemand, &victim);
            }
        }
    }
}

/// 清理线程主体：收下淘汰任务，轮询各旧实例是否已退出（不会被某个长同步挡住别的任务），
/// 退出后关闭运行时、清理记录。发送端关闭后处理完队列退出；超过 `end_deadline` 就放弃等待。
fn reaper_main(
    rx: std::sync::mpsc::Receiver<Victim>,
    ondemand: Arc<Mutex<OnDemand>>,
    end_deadline: Arc<Mutex<Option<Instant>>>,
) {
    use std::sync::mpsc::RecvTimeoutError;
    let mut active: Vec<Victim> = Vec::new();
    let mut closing = false;
    loop {
        if closing {
            std::thread::sleep(Duration::from_millis(10));
        } else {
            let received = if active.is_empty() {
                rx.recv().map_err(|_| RecvTimeoutError::Disconnected)
            } else {
                rx.recv_timeout(Duration::from_millis(10))
            };
            match received {
                Ok(victim) => active.push(victim),
                Err(RecvTimeoutError::Disconnected) => closing = true,
                Err(RecvTimeoutError::Timeout) => {}
            }
            while let Ok(victim) = rx.try_recv() {
                active.push(victim);
            }
        }
        active.retain(|victim| {
            if victim.indexer.wait_stopped(Some(Instant::now())) {
                finish_record(&ondemand, victim);
                false
            } else {
                true
            }
        });
        if closing {
            if active.is_empty() {
                break;
            }
            if lock(&end_deadline).is_some_and(|d| Instant::now() >= d) {
                for victim in active.drain(..) {
                    finish_record(&ondemand, &victim);
                }
                break;
            }
        }
    }
}

/// 工作区解析结果。
enum Resolved {
    Ready(Target),
    /// 该工作区的旧实例仍在退出：等 `signal` 后重新解析。
    Stopping {
        signal: Arc<StopSignal>,
        root: PathBuf,
    },
}

struct OnDemandEntry {
    indexer: Arc<WorkspaceIndexer>,
    gate: Arc<Semaphore>,
    /// 在途调用数（含排队等名额的调用）；非 0 时不会被活动上限淘汰。
    inflight: Arc<AtomicUsize>,
    last_used: u64,
}

/// 在途调用计数的持有者：drop 时减一，并安排一次 LRU 收缩（并发期间暂时超出的上限在此恢复）。
struct InflightGuard {
    inflight: Arc<AtomicUsize>,
    core: Arc<Core>,
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.inflight.fetch_sub(1, Ordering::SeqCst);
        let victims = {
            let mut table = lock(&self.core.ondemand);
            evict_over_limit(&mut table, self.core.max_workspaces, None)
        };
        self.core.dispatch_evictions(victims);
    }
}

/// 活动数超过上限时，把最久未使用且没有在途调用的按需索引器移出表（登记为「正在退出」），
/// `keep` 指定的键不淘汰。全部在用时返回空，允许暂时超出。
fn evict_over_limit(table: &mut OnDemand, max: usize, keep: Option<&str>) -> Vec<Victim> {
    let mut evicted = Vec::new();
    if table.closed {
        return evicted;
    }
    while table.entries.len() > max {
        let victim = table
            .entries
            .iter()
            .filter(|(k, e)| Some(k.as_str()) != keep && e.inflight.load(Ordering::SeqCst) == 0)
            .min_by_key(|(_, e)| e.last_used)
            .map(|(k, _)| k.clone());
        let Some(key) = victim else { break };
        if let Some(entry) = table.entries.remove(&key) {
            let signal = StopSignal::new();
            table.stopping.insert(
                key.clone(),
                StoppingEntry {
                    signal: Arc::clone(&signal),
                    indexer: Arc::clone(&entry.indexer),
                },
            );
            evicted.push(Victim {
                key,
                indexer: entry.indexer,
                signal,
            });
        }
    }
    evicted
}

/// 一次工具调用解析出的目标工作区。
struct Target {
    indexer: Arc<WorkspaceIndexer>,
    gate: Arc<Semaphore>,
    /// 按需工作区的在途计数（静态工作区为 `None`）。
    guard: Option<InflightGuard>,
    /// 因超出活动上限被移出表、等待停止的按需索引器。
    evicted: Vec<Victim>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// 路径按组件拆开后的比较键（`windows` 时按 `os.path.normcase`：小写、`/`→`\`；忽略空组件与 `.`）。
fn path_components(path: &str, windows: bool) -> Vec<String> {
    let text = normcase(path, windows);
    let separator = if windows { '\\' } else { '/' };
    text.split(separator)
        .filter(|part| !part.is_empty() && *part != ".")
        .map(str::to_string)
        .collect()
}

/// 路径的比较键：同一路径（Windows 上不计大小写与斜杠方向、尾部分隔符）得到同一个键。
pub fn path_key(path: &str, windows: bool) -> String {
    path_components(path, windows).join(if windows { "\\" } else { "/" })
}

/// `path` 是否位于 `root` 之下（按路径组件判断，等于 `root` 本身也算）。两者都应是已解析的绝对路径。
pub fn is_within_root(path: &str, root: &str, windows: bool) -> bool {
    let root_parts = path_components(root, windows);
    let path_parts = path_components(path, windows);
    path_parts.len() >= root_parts.len() && path_parts[..root_parts.len()] == root_parts[..]
}

/// 按需工作区默认状态目录：`~/.oce/client-state`（Windows 为 `%USERPROFILE%\.oce\client-state`）。
pub fn default_ondemand_state_dir() -> Option<PathBuf> {
    // 与 `expand_user` 一致：HOME 优先，其次 USERPROFILE；都没有时无法确定，由调用方报错。
    std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE"))?;
    Some(resolve_path(&expand_user(Path::new("~/.oce/client-state"))))
}

/// 同一工作区同时进入 `spawn_blocking` 的工具调用上限。检索本身在运行时锁上串行，
/// 多开线程只会白白等锁；少量并发足以让「等就绪」与「检索」重叠。
pub const MAX_CONCURRENT_CALLS_PER_WORKSPACE: usize = 4;

/// MCP server：持有所有工作区的索引器；`Clone` 只复制句柄。
#[derive(Clone)]
pub struct OceMcpServer {
    core: Arc<Core>,
}

/// Python `create_server`：校验并解析工作区，为每个工作区创建（未启动的）索引器。
pub fn create_server(
    settings: &ClientSettings,
    options: ServerOptions,
    backend_factory: BackendFactory,
) -> ClientResult<OceMcpServer> {
    let mut ondemand_roots: Vec<PathBuf> = Vec::new();
    for root in &options.ondemand_roots {
        let resolved = resolve_path(&expand_user(root));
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
        let key = path_key(&resolved.to_string_lossy(), cfg!(windows));
        if !ondemand_roots
            .iter()
            .any(|r| path_key(&r.to_string_lossy(), cfg!(windows)) == key)
        {
            ondemand_roots.push(resolved);
        }
    }
    let configured: Vec<PathBuf> = match options.workspace_roots {
        Some(roots) if !roots.is_empty() => roots,
        // 配了按需根且没有静态工作区：零个静态工作区，不回退到 settings.root。
        _ if !ondemand_roots.is_empty() || options.allow_any_workspace => Vec::new(),
        _ => vec![settings.root.clone()],
    };
    let mut roots: Vec<PathBuf> = Vec::new();
    for root in &configured {
        let resolved = resolve_path(&expand_user(root));
        let key = path_key(&resolved.to_string_lossy(), cfg!(windows));
        if !roots
            .iter()
            .any(|r| path_key(&r.to_string_lossy(), cfg!(windows)) == key)
        {
            roots.push(resolved);
        }
    }
    let ondemand_state_dir = match (&options.state_dir, &options.ondemand_state_dir) {
        (Some(dir), _) | (None, Some(dir)) => resolve_path(&expand_user(dir)),
        (None, None) if ondemand_roots.is_empty() && !options.allow_any_workspace => PathBuf::new(),
        (None, None) => default_ondemand_state_dir().ok_or_else(|| {
            ClientError::Configuration(
                "cannot determine the home directory for on-demand state files; pass --state-dir"
                    .to_string(),
            )
        })?,
    };
    for root in &roots {
        if !root.is_dir() {
            return Err(ClientError::Configuration(format!(
                "workspace is not a directory: {}",
                root.display()
            )));
        }
    }

    let settings_root = resolve_path(&settings.root);
    let mut indexers = HashMap::new();
    let mut gates = HashMap::new();
    for root in &roots {
        let state_path = if let Some(dir) = &options.state_dir {
            Some(state_path(dir, root))
        } else if *root == settings_root {
            settings.state_path.clone()
        } else {
            None
        };
        let mut root_settings = settings.clone();
        root_settings.root = root.clone();
        root_settings.state_path = state_path;
        let backend = backend_factory(&root_settings);
        gates.insert(
            root.clone(),
            Arc::new(Semaphore::new(MAX_CONCURRENT_CALLS_PER_WORKSPACE)),
        );
        indexers.insert(
            root.clone(),
            Arc::new(WorkspaceIndexer::new(
                root_settings,
                backend,
                options.debounce_ms,
            )),
        );
    }
    // 常驻清理线程：启动时创建（失败则启动报错），之后的淘汰不再创建任何线程。
    let ondemand: Arc<Mutex<OnDemand>> = Arc::default();
    let reaper = if !ondemand_roots.is_empty() || options.allow_any_workspace {
        let (tx, rx) = std::sync::mpsc::channel();
        let end_deadline: Arc<Mutex<Option<Instant>>> = Arc::default();
        let spawned = if options.simulate_reaper_spawn_failure {
            Err(std::io::Error::other("simulated thread spawn failure"))
        } else {
            let ondemand = Arc::clone(&ondemand);
            let end_deadline = Arc::clone(&end_deadline);
            std::thread::Builder::new()
                .name("oce-reaper".to_string())
                .spawn(move || reaper_main(rx, ondemand, end_deadline))
        };
        let handle = spawned.map_err(|err| {
            ClientError::Configuration(format!("cannot start the eviction worker thread: {err}"))
        })?;
        Some(Reaper {
            tx: Mutex::new(Some(tx)),
            handle: Mutex::new(Some(handle)),
            end_deadline,
        })
    } else {
        None
    };
    Ok(OceMcpServer {
        core: Arc::new(Core {
            roots,
            indexers,
            ready_timeout: options.ready_timeout,
            initial_sync: options.initial_sync,
            gates,
            ondemand_roots,
            allow_any_workspace: options.allow_any_workspace,
            home_dir: options
                .home_dir
                .clone()
                .or_else(|| {
                    std::env::var_os("HOME")
                        .or_else(|| std::env::var_os("USERPROFILE"))
                        .map(PathBuf::from)
                })
                .map(|home| resolve_path(&expand_user(&home))),
            max_workspaces: options.max_workspaces.max(1),
            ondemand_state_dir,
            base_settings: settings.clone(),
            backend_factory,
            debounce_ms: options.debounce_ms,
            ondemand,
            reaper,
        }),
    })
}

/// Python `_state_path`：`<state_dir>/<sha256(normcase(resolved root)) 前 16 位>.sqlite3`。
pub fn state_path(state_dir: &Path, root: &Path) -> PathBuf {
    let name = state_file_name(&resolve_path(root).to_string_lossy(), cfg!(windows));
    resolve_path(&expand_user(state_dir)).join(name)
}

/// `state_path` 的文件名部分（纯函数，便于在任意平台上验证 Windows 的取值）。
pub fn state_file_name(resolved_root: &str, windows: bool) -> String {
    let identity = normcase(resolved_root, windows);
    let digest = Sha256::digest(identity.as_bytes());
    let name: String = digest.iter().take(8).map(|b| format!("{b:02x}")).collect();
    format!("{name}.sqlite3")
}

/// Python `os.path.normcase`：Windows 上转小写并把 `/` 换成 `\`，其它平台原样。
pub fn normcase(path: &str, windows: bool) -> String {
    if windows {
        path.replace('/', "\\").to_lowercase()
    } else {
        path.to_string()
    }
}

impl OceMcpServer {
    /// 已配置的工作区根（顺序同配置）。
    pub fn roots(&self) -> &[PathBuf] {
        &self.core.roots
    }

    pub fn indexers(&self) -> &HashMap<PathBuf, Arc<WorkspaceIndexer>> {
        &self.core.indexers
    }

    /// 允许按需索引的上级目录（已解析）。
    pub fn ondemand_roots(&self) -> &[PathBuf] {
        &self.core.ondemand_roots
    }

    /// 正在退出（已移出表、旧同步线程尚未结束）的按需工作区数量；供测试与诊断。
    pub fn stopping_count(&self) -> usize {
        lock(&self.core.ondemand).stopping.len()
    }

    /// 是否开启了 `allow_any_workspace`。
    pub fn allow_any_workspace(&self) -> bool {
        self.core.allow_any_workspace
    }

    /// 当前活动的按需索引器（顺序不定）；供测试与诊断。
    pub fn ondemand_indexers(&self) -> Vec<Arc<WorkspaceIndexer>> {
        lock(&self.core.ondemand)
            .entries
            .values()
            .map(|entry| Arc::clone(&entry.indexer))
            .collect()
    }

    /// Python lifespan 的进入部分：按 `initial_sync` 启动索引；blocking 模式等到全部就绪，失败则报错。
    pub fn startup(&self) -> ClientResult<()> {
        let core = &self.core;
        if core.initial_sync == InitialSync::Off {
            return Ok(());
        }
        for root in &core.roots {
            if let Some(indexer) = core.indexers.get(root) {
                indexer.start(true)?;
            }
        }
        if core.initial_sync == InitialSync::Blocking {
            for root in &core.roots {
                let Some(indexer) = core.indexers.get(root) else {
                    continue;
                };
                if indexer.wait_until_ready(None)? == WaitStatus::Error {
                    let detail = indexer.status().error.unwrap_or_else(|| "None".to_string());
                    return Err(ClientError::Configuration(format!(
                        "initial workspace synchronization failed: {detail}"
                    )));
                }
            }
        }
        Ok(())
    }

    /// Python lifespan 的退出部分：停止全部索引器。
    pub fn shutdown(&self) {
        let core = &self.core;
        // 整体等待沿用 5 秒上限：先对所有索引器（含正在退出的）发停止通知，再统一等到同一个截止时间。
        let deadline = Instant::now() + Duration::from_secs(5);
        let (ondemand, stopping): (Vec<Arc<WorkspaceIndexer>>, Vec<Arc<WorkspaceIndexer>>) = {
            let mut table = lock(&core.ondemand);
            table.closed = true;
            (
                table.entries.drain().map(|(_, e)| e.indexer).collect(),
                table
                    .stopping
                    .values()
                    .map(|e| Arc::clone(&e.indexer))
                    .collect(),
            )
        };
        for indexer in core.indexers.values().chain(&ondemand).chain(&stopping) {
            indexer.signal_stop();
        }
        // 清理线程：设置收尾截止时间、关闭队列，它处理完队列（或到期放弃）后退出。
        if let Some(reaper) = &core.reaper {
            *lock(&reaper.end_deadline) = Some(deadline);
            lock(&reaper.tx).take();
        }
        for indexer in core.indexers.values().chain(&ondemand) {
            indexer.wait_stopped(Some(deadline));
        }
        if let Some(reaper) = &core.reaper {
            let handle = lock(&reaper.handle).take();
            if let Some(handle) = handle {
                let limit = deadline + Duration::from_millis(500);
                while !handle.is_finished() && Instant::now() < limit {
                    std::thread::sleep(Duration::from_millis(5));
                }
                if handle.is_finished() {
                    let _ = handle.join();
                }
            }
        }
    }

    /// 静态工作区中与 `requested` 相同（Windows 不区分大小写）的那个根。
    fn find_static(&self, requested: &Path) -> Option<&PathBuf> {
        let key = path_key(&requested.to_string_lossy(), cfg!(windows));
        self.core
            .roots
            .iter()
            .find(|root| path_key(&root.to_string_lossy(), cfg!(windows)) == key)
    }

    /// 「未配置」错误里的候选列表：未配置按需根时与 Python 版一致（`allowed: ...`）。
    fn describe_roots(&self) -> String {
        let core = &self.core;
        let list = |paths: &[PathBuf]| -> String {
            paths
                .iter()
                .map(|r| r.display().to_string())
                .collect::<Vec<_>>()
                .join(", ")
        };
        if core.ondemand_roots.is_empty() && !core.allow_any_workspace {
            return format!("allowed: {}", list(&core.roots));
        }
        let configured = if core.roots.is_empty() {
            "(none)".to_string()
        } else {
            list(&core.roots)
        };
        format!(
            "configured workspaces: {configured}; allowed roots: {}{}",
            if core.ondemand_roots.is_empty() {
                "(none)".to_string()
            } else {
                list(&core.ondemand_roots)
            },
            if core.allow_any_workspace {
                "; any project root is also allowed (--allow-any-workspace)"
            } else {
                ""
            }
        )
    }

    /// 解析工具调用的目标工作区；按需工作区在此取或创建，并登记在途调用。
    fn resolve_target(&self, workspace_folder: Option<&str>) -> Result<Resolved, String> {
        let core = &self.core;
        let Some(folder) = workspace_folder else {
            if !core.ondemand_roots.is_empty() || core.allow_any_workspace {
                let allowed: Vec<String> = core
                    .ondemand_roots
                    .iter()
                    .map(|r| r.display().to_string())
                    .collect();
                let mut message = format!(
                    "workspace_folder is required: pass the absolute path of the current project root (allowed roots: {})",
                    if allowed.is_empty() {
                        "(none)".to_string()
                    } else {
                        allowed.join(", ")
                    }
                );
                if core.allow_any_workspace {
                    message.push_str("; any other project root is also allowed");
                }
                return Err(message);
            }
            if core.indexers.len() != 1 {
                return Err(
                    "workspace_folder is required when multiple workspaces are configured"
                        .to_string(),
                );
            }
            let root = core
                .roots
                .first()
                .ok_or_else(|| "at least one workspace is required".to_string())?;
            return self.static_target(root);
        };
        if folder.trim().is_empty() {
            return Err("workspace_folder must not be empty".to_string());
        }
        let requested = resolve_path(&expand_user(Path::new(folder)));
        if let Some(root) = self.find_static(&requested) {
            return self.static_target(root);
        }
        if (!core.ondemand_roots.is_empty() || core.allow_any_workspace) && requested.is_dir() {
            // `resolve_path` 已解析符号链接并归一 `..`，这里用真实路径判断是否位于某个根之下。
            let text = requested.to_string_lossy();
            let allowed = core
                .ondemand_roots
                .iter()
                .any(|root| is_within_root(&text, &root.to_string_lossy(), cfg!(windows)));
            if allowed {
                return self.ondemand_target(requested);
            }
            if core.allow_any_workspace {
                self.check_project_root(&requested)?;
                return self.ondemand_target(requested);
            }
        } else if core.allow_any_workspace {
            return Err(format!(
                "workspace_folder is not an existing directory: {}",
                requested.display()
            ));
        }
        Err(format!(
            "workspace_folder is not configured: {}; {}",
            requested.display(),
            self.describe_roots()
        ))
    }

    /// `allow_any_workspace` 下的准入：不是文件系统根 / 主目录 / 主目录的直接父目录，且直接包含项目标志。
    fn check_project_root(&self, requested: &Path) -> Result<(), String> {
        let home = self.core.home_dir.as_ref().map(|h| h.to_string_lossy());
        if let Some(reason) =
            forbidden_workspace_reason(&requested.to_string_lossy(), home.as_deref(), cfg!(windows))
        {
            return Err(format!(
                "workspace_folder is not allowed: {} is {reason}; pass a project root instead",
                requested.display()
            ));
        }
        let names: Vec<String> = std::fs::read_dir(requested)
            .map_err(|err| {
                format!(
                    "cannot read workspace_folder {}: {err}",
                    requested.display()
                )
            })?
            .filter_map(|entry| entry.ok())
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .collect();
        if has_project_marker(&names, cfg!(windows)) {
            Ok(())
        } else {
            Err(format!(
                "not a project root: no {} found in {}",
                PROJECT_MARKERS.join("/"),
                requested.display()
            ))
        }
    }

    fn static_target(&self, root: &PathBuf) -> Result<Resolved, String> {
        let core = &self.core;
        match (core.indexers.get(root), core.gates.get(root)) {
            (Some(indexer), Some(gate)) => Ok(Resolved::Ready(Target {
                indexer: Arc::clone(indexer),
                gate: Arc::clone(gate),
                guard: None,
                evicted: Vec::new(),
            })),
            _ => Err("at least one workspace is required".to_string()),
        }
    }

    fn ondemand_target(&self, requested: PathBuf) -> Result<Resolved, String> {
        let core = &self.core;
        let key = path_key(&requested.to_string_lossy(), cfg!(windows));
        let mut table = lock(&core.ondemand);
        if table.closed {
            return Err("server is shutting down".to_string());
        }
        table.tick += 1;
        let tick = table.tick;
        if let Some(entry) = table.entries.get_mut(&key) {
            entry.last_used = tick;
            entry.inflight.fetch_add(1, Ordering::SeqCst);
            return Ok(Resolved::Ready(Target {
                indexer: Arc::clone(&entry.indexer),
                gate: Arc::clone(&entry.gate),
                guard: Some(InflightGuard {
                    inflight: Arc::clone(&entry.inflight),
                    core: Arc::clone(&self.core),
                }),
                evicted: Vec::new(),
            }));
        }
        // 旧实例还在退出：同一工作区任意时刻至多一个同步实例，等它结束后再新建。
        if let Some(entry) = table.stopping.get(&key) {
            if !entry.signal.is_done() {
                return Ok(Resolved::Stopping {
                    signal: Arc::clone(&entry.signal),
                    root: requested,
                });
            }
            // 信号已完成但记录还在（不应发生）：视为已退出并清掉，避免反复解析成 Stopping。
            table.stopping.remove(&key);
        }
        let mut settings = core.base_settings.clone();
        settings.root = requested.clone();
        settings.state_path = Some(state_path(&core.ondemand_state_dir, &requested));
        let backend = (core.backend_factory)(&settings);
        let indexer = Arc::new(WorkspaceIndexer::new(settings, backend, core.debounce_ms));
        let gate = Arc::new(Semaphore::new(MAX_CONCURRENT_CALLS_PER_WORKSPACE));
        let inflight = Arc::new(AtomicUsize::new(1));
        table.entries.insert(
            key.clone(),
            OnDemandEntry {
                indexer: Arc::clone(&indexer),
                gate: Arc::clone(&gate),
                inflight: Arc::clone(&inflight),
                last_used: tick,
            },
        );
        // 超出活动上限：停掉最久未使用且没有在途调用的按需索引器（状态库保留）；全部在用时允许暂时超出，
        // 之后由在途调用释放时的收缩恢复上限。
        let evicted = evict_over_limit(&mut table, core.max_workspaces, Some(&key));
        Ok(Resolved::Ready(Target {
            indexer,
            gate,
            guard: Some(InflightGuard {
                inflight,
                core: Arc::clone(&self.core),
            }),
            evicted,
        }))
    }

    /// Python `codebase_retrieval` 的同步版本（阻塞，调用方应放进 `spawn_blocking`）。
    /// `Err` 是工具调用失败的消息（不含 `Error executing tool` 前缀）。
    pub fn codebase_retrieval(
        &self,
        information_request: &str,
        workspace_folder: Option<&str>,
    ) -> Result<RetrievalPayload, String> {
        self.codebase_retrieval_until(
            information_request,
            workspace_folder,
            Instant::now().checked_add(self.core.ready_timeout),
        )
    }

    /// 与 [`OceMcpServer::codebase_retrieval`] 相同，但就绪等待共用调用方在请求进入时建立的截止时间
    /// （排队等并发名额的时间已计入 `ready_timeout` 预算）。
    pub fn codebase_retrieval_until(
        &self,
        information_request: &str,
        workspace_folder: Option<&str>,
        deadline: Option<Instant>,
    ) -> Result<RetrievalPayload, String> {
        if information_request.trim().is_empty() {
            return Err("information_request must not be empty".to_string());
        }
        let mut spun = false;
        let target = loop {
            match self.resolve_target(workspace_folder)? {
                Resolved::Ready(target) => break target,
                Resolved::Stopping { signal, root } => {
                    // 预算内等旧实例退出；预算用完返回与未就绪时一致的 indexing 载荷。
                    // 等完一轮后又解析到「正在退出」说明没有进展，不再忙等，直接按预算耗尽处理。
                    if !signal.wait_blocking(deadline) || std::mem::replace(&mut spun, true) {
                        return Ok(RetrievalPayload::indexing(root.display().to_string()));
                    }
                }
            }
        };
        // 与异步入口一样在后台完成淘汰：旧实例的整个同步可能要很久，不能让无关工作区的请求陪着等。
        // `stopping` 记录会阻止被淘汰的工作区在旧实例退出前被重复创建。
        self.core.dispatch_evictions(target.evicted);
        let result = target
            .indexer
            .retrieve_until(information_request, deadline)
            .map_err(|err| err.to_string());
        drop(target.guard);
        result
    }
}

fn tool_error(message: String) -> CallToolResponse {
    CallToolResult::error(vec![ContentBlock::text(message)]).into()
}

/// 把 JSON 值渲染成 Python `repr` 风格（pydantic 的校验错误消息里用到）。
fn py_repr(value: &Value) -> String {
    match value {
        Value::Null => "None".to_string(),
        Value::Bool(true) => "True".to_string(),
        Value::Bool(false) => "False".to_string(),
        Value::Number(n) => n.to_string(),
        Value::String(s) => format!("'{}'", s.replace('\'', "\\'")),
        Value::Array(items) => {
            let parts: Vec<String> = items.iter().map(py_repr).collect();
            format!("[{}]", parts.join(", "))
        }
        Value::Object(map) => {
            let parts: Vec<String> = map
                .iter()
                .map(|(k, v)| format!("'{}': {}", k, py_repr(v)))
                .collect();
            format!("{{{}}}", parts.join(", "))
        }
    }
}

fn py_type(value: &Value) -> &'static str {
    match value {
        Value::Null => "NoneType",
        Value::Bool(_) => "bool",
        Value::Number(n) if n.is_f64() => "float",
        Value::Number(_) => "int",
        Value::String(_) => "str",
        Value::Array(_) => "list",
        Value::Object(_) => "dict",
    }
}

/// 解析 `tools/call` 参数；校验失败时给出与 pydantic 校验错误同形的消息（FastMCP 原样回给客户端）。
fn parse_arguments(arguments: &JsonObject) -> Result<(String, Option<String>), String> {
    let whole = Value::Object(arguments.clone());
    let mut errors: Vec<String> = Vec::new();
    let mut information_request = None;
    match arguments.get("information_request") {
        None => errors.push(format!(
            "information_request\n  Field required [type=missing, input_value={}, input_type=dict]\n    For further information visit https://errors.pydantic.dev/2.14/v/missing",
            py_repr(&whole)
        )),
        Some(Value::String(s)) => information_request = Some(s.clone()),
        Some(other) => errors.push(string_type_error("information_request", other)),
    }
    let mut workspace_folder = None;
    match arguments.get("workspace_folder") {
        None | Some(Value::Null) => {}
        Some(Value::String(s)) => workspace_folder = Some(s.clone()),
        Some(other) => errors.push(string_type_error("workspace_folder", other)),
    }
    match information_request {
        Some(request) if errors.is_empty() => Ok((request, workspace_folder)),
        _ => Err(format!(
            "{} validation error{} for codebase_retrievalArguments\n{}",
            errors.len(),
            if errors.len() == 1 { "" } else { "s" },
            errors.join("\n")
        )),
    }
}

fn string_type_error(field: &str, value: &Value) -> String {
    format!(
        "{field}\n  Input should be a valid string [type=string_type, input_value={}, input_type={}]\n    For further information visit https://errors.pydantic.dev/2.14/v/string_type",
        py_repr(value),
        py_type(value)
    )
}

impl ServerHandler for OceMcpServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build()).with_server_info(
            rmcp::model::Implementation::new("oce-client", crate::VERSION),
        )
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, McpError> {
        Ok(ListToolsResult::with_all_items(vec![tool_definition_with(
            &self.core.ondemand_roots,
            self.core.allow_any_workspace,
        )]))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, McpError> {
        if request.name != TOOL_NAME {
            return Ok(tool_error(format!("Unknown tool: {}", request.name)));
        }
        let prefix = format!("Error executing tool {TOOL_NAME}: ");
        let arguments = request.arguments.unwrap_or_default();
        let (information_request, workspace_folder) = match parse_arguments(&arguments) {
            Ok(parsed) => parsed,
            Err(message) => return Ok(tool_error(format!("{prefix}{message}"))),
        };
        if information_request.trim().is_empty() {
            // 参数错误无需排队（也不能被排队超时的 indexing 载荷掩盖）。
            return Ok(tool_error(format!(
                "{prefix}information_request must not be empty"
            )));
        }
        let server = self.clone();
        // 请求进入时建立截止时间：排队等并发名额与就绪等待共用 `ready_timeout` 这一份预算。
        let deadline = Instant::now().checked_add(server.core.ready_timeout);
        let mut spun = false;
        let target = loop {
            match server.resolve_target(workspace_folder.as_deref()) {
                Ok(Resolved::Ready(target)) => break target,
                Ok(Resolved::Stopping { signal, root }) => {
                    // 旧实例仍在退出：在 ready_timeout 预算内等它结束再新建；用完则返回 indexing。
                    // 等完一轮后又解析到「正在退出」说明没有进展，不再忙等。
                    if !signal.wait_until(deadline).await || std::mem::replace(&mut spun, true) {
                        return structured_result(&RetrievalPayload::indexing(
                            root.display().to_string(),
                        ));
                    }
                }
                Err(message) => return Ok(tool_error(format!("{prefix}{message}"))),
            }
        };
        let Target {
            indexer,
            gate,
            guard,
            evicted,
        } = target;
        server.core.dispatch_evictions(evicted);
        // 先在异步侧排队再进入 blocking 池：并发调用风暴下线程数有界。
        // 调用被取消时 future 被丢弃，名额随之归还。
        let mut early_payload = None;
        let permit = {
            let waited = match deadline {
                Some(deadline) => {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    tokio::time::timeout(remaining, Arc::clone(&gate).acquire_owned())
                        .await
                        .ok()
                }
                None => Some(Arc::clone(&gate).acquire_owned().await),
            };
            match waited {
                Some(acquired) => acquired.ok(),
                None => {
                    // 预算耗尽仍未拿到名额：索引未就绪就按 indexing 返回；已就绪则只是名额被
                    // 其它检索占用，继续排队（与旧版检索在 context 锁上排队的语义一致）。
                    if !indexer.is_ready() {
                        early_payload = Some(indexer.unready_payload(indexer.unready_status()));
                        None
                    } else {
                        gate.acquire_owned().await.ok()
                    }
                }
            }
        };
        let payload = if let Some(payload) = early_payload {
            payload
        } else {
            let outcome = tokio::task::spawn_blocking(move || {
                // 名额与在途计数随阻塞工作结束才归还（即使调用方已取消），保证 blocking 线程数有界，
                // 也保证按需索引器不会在检索进行中被淘汰。
                let _permit = permit;
                let _guard = guard;
                indexer
                    .retrieve_until(&information_request, deadline)
                    .map_err(|err| err.to_string())
            })
            .await;
            match outcome {
                Ok(Ok(payload)) => payload,
                Ok(Err(message)) => return Ok(tool_error(format!("{prefix}{message}"))),
                Err(join_error) => return Ok(tool_error(format!("{prefix}{join_error}"))),
            }
        };
        structured_result(&payload)
    }
}

/// FastMCP 的结果：文本为缩进 2 的 JSON（字段顺序同 Python dict 的插入顺序），并附 structuredContent。
fn structured_result(payload: &RetrievalPayload) -> Result<CallToolResponse, McpError> {
    let text = serde_json::to_string_pretty(payload)
        .map_err(|err| McpError::internal_error(err.to_string(), None))?;
    let structured = serde_json::to_value(payload)
        .map_err(|err| McpError::internal_error(err.to_string(), None))?;
    let mut result = CallToolResult::structured(structured);
    result.content = vec![ContentBlock::text(text)];
    Ok(result.into())
}

/// 在给定传输上运行 server 直到对端关闭或收到终止信号，并负责 lifespan（启动索引、退出时停止全部索引器）。
/// 生产路径用 stdio；测试用内存管道。
pub async fn serve_transport<T, E, A>(server: OceMcpServer, transport: T) -> ClientResult<()>
where
    T: IntoTransport<RoleServer, E, A>,
    E: std::error::Error + Send + Sync + 'static,
{
    let starter = server.clone();
    let started = tokio::task::spawn_blocking(move || starter.startup())
        .await
        .map_err(|err| ClientError::State(err.to_string()))?;
    let result = match started {
        Ok(()) => match server.clone().serve(transport).await {
            Ok(running) => {
                let cancel = running.cancellation_token();
                tokio::select! {
                    _ = running.waiting() => {}
                    _ = termination_signal() => cancel.cancel(),
                }
                Ok(())
            }
            // 对端在 initialize 之前就关闭（例如宿主探测后立即退出）：与 Python 一样安静退出。
            Err(err) => {
                tracing::warn!("MCP 会话未能建立: {err}");
                Ok(())
            }
        },
        Err(err) => Err(err),
    };
    let stopper = server;
    let _ = tokio::task::spawn_blocking(move || stopper.shutdown()).await;
    result
}

async fn termination_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut term) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = term.recv() => {}
                }
            }
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

fn init_logging(log_level: &str) {
    let level = match log_level {
        "debug" => tracing::Level::DEBUG,
        "info" => tracing::Level::INFO,
        "error" | "critical" => tracing::Level::ERROR,
        _ => tracing::Level::WARN,
    };
    // 日志只写 stderr：stdout 是 MCP 协议通道。重复初始化（测试）直接忽略。
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_ansi(false)
        .with_max_level(level)
        .try_init();
}

/// Python `run_mcp_configuration`：按完整配置在 stdio 上运行 server。
pub fn run_mcp_configuration(configuration: McpConfiguration) -> ClientResult<()> {
    init_logging(&configuration.log_level);
    let options = ServerOptions {
        workspace_roots: Some(configuration.workspace_roots.clone()),
        state_dir: configuration.state_dir.clone(),
        debounce_ms: configuration.debounce_ms,
        initial_sync: configuration.initial_sync,
        ready_timeout: configuration.ready_timeout,
        log_level: configuration.log_level.clone(),
        ondemand_roots: configuration.ondemand_roots.clone(),
        allow_any_workspace: configuration.allow_any_workspace,
        simulate_reaper_spawn_failure: false,
        home_dir: None,
        max_workspaces: configuration.max_workspaces,
        ondemand_state_dir: None,
    };
    let server = create_server(&configuration.client, options, real_backend_factory())?;
    // 单线程运行时：阻塞工作（等就绪、检索、启停）全在 spawn_blocking 池里，异步侧只做 JSON-RPC 收发与排队。
    // 实测比多线程运行时少 8 个常驻线程，RSS 持平；工具调用并发另由每工作区的闸门限制。
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(ClientError::Io)?;
    let result = runtime.block_on(serve_transport(server, rmcp::transport::stdio()));
    // tokio 的 stdin 读取不可取消：正常 drop 运行时会等到 stdin 关闭，这里直接后台关闭。
    runtime.shutdown_background();
    result
}

/// `oce-client-mcp` 的命令行（对应 Python `add_mcp_arguments`；未给出的参数回落到环境变量/默认值）。
#[derive(Debug, Parser)]
#[command(
    name = "oce-client-mcp",
    about = "Run the OpenContextEngine MCP server over stdio.",
    disable_version_flag = true
)]
pub struct McpArgs {
    /// allowed workspace folder; repeat for multiple workspaces
    #[arg(long = "workspace", value_name = "PATH", action = clap::ArgAction::Append)]
    pub workspace: Vec<PathBuf>,
    /// OCE API URL (default: OCE_API_URL or the local default)
    #[arg(long = "api-url")]
    pub api_url: Option<String>,
    /// SQLite state file; only valid with one workspace
    #[arg(long = "state-path")]
    pub state_path: Option<PathBuf>,
    /// directory for per-workspace SQLite state (OCE_STATE_DIR)
    #[arg(long = "state-dir")]
    pub state_dir: Option<PathBuf>,
    /// runtime ignore pattern; repeat or comma-separate (OCE_IGNORE)
    #[arg(long = "ignore", value_name = "PATTERN", action = clap::ArgAction::Append)]
    pub ignore: Vec<String>,
    /// filesystem watcher debounce interval
    #[arg(long = "debounce-ms", allow_negative_numbers = true)]
    pub debounce_ms: Option<i64>,
    /// initial workspace synchronization strategy
    #[arg(long = "initial-sync", value_parser = ["background", "blocking", "off"])]
    pub initial_sync: Option<String>,
    /// seconds a retrieval waits for the latest index generation
    #[arg(long = "ready-timeout", allow_negative_numbers = true)]
    pub ready_timeout: Option<f64>,
    /// MCP server log level
    #[arg(long = "log-level", value_parser = ["debug", "info", "warning", "error", "critical"])]
    pub log_level: Option<String>,
    /// (Rust 版新增) concurrent batch-upload requests (OCE_UPLOAD_CONCURRENCY, default 2)
    #[arg(long = "upload-concurrency")]
    pub upload_concurrency: Option<usize>,
    /// (Rust 版新增) per-request HTTP timeout in seconds (OCE_HTTP_TIMEOUT, default 300)
    #[arg(long = "http-timeout")]
    pub http_timeout: Option<f64>,
    /// (Rust 版新增) parent directory under which projects are indexed on demand; repeat for several roots
    /// (OCE_WORKSPACE_ROOTS, platform path separator). For proxies such as MCPHub that cannot pass the project directory:
    /// with it and no --workspace the server starts with zero fixed workspaces and every call must pass an
    /// absolute workspace_folder inside one of the roots. State files go to --state-dir, else ~/.oce/client-state
    #[arg(long = "workspace-root", value_name = "PATH", action = clap::ArgAction::Append)]
    pub workspace_root: Vec<PathBuf>,
    /// (Rust 版新增) also index any project root passed as workspace_folder (a directory that directly contains .git,
    /// pom.xml, package.json, ... ; never the filesystem root, the home directory or its parent); no cwd fallback
    /// (OCE_ALLOW_ANY_WORKSPACE=1, default off)
    #[arg(long = "allow-any-workspace")]
    pub allow_any_workspace: bool,
    /// (Rust 版新增) max on-demand workspaces kept active at once; the least recently used idle one is stopped
    /// (its state file is kept) (OCE_MAX_WORKSPACES, default 8)
    #[arg(long = "max-workspaces")]
    pub max_workspaces: Option<usize>,
}

/// Python `mcp_configuration_from_args` 的第一半：命令行参数 → `McpOverrides`。
pub fn overrides_from_args(args: &McpArgs) -> ClientResult<McpOverrides> {
    let http_timeout = match args.http_timeout {
        None => None,
        Some(seconds) if seconds.is_finite() && seconds > 0.0 => {
            Some(Duration::from_secs_f64(seconds))
        }
        Some(_) => {
            return Err(ClientError::Configuration(
                "http-timeout must be a positive number of seconds".to_string(),
            ));
        }
    };
    Ok(McpOverrides {
        workspace_roots: (!args.workspace.is_empty()).then(|| args.workspace.clone()),
        api_url: args.api_url.clone(),
        state_path: args.state_path.clone(),
        state_dir: args.state_dir.clone(),
        runtime_patterns: (!args.ignore.is_empty()).then(|| iter_runtime_patterns(&args.ignore)),
        debounce_ms: args.debounce_ms,
        initial_sync: args.initial_sync.clone(),
        ready_timeout: args.ready_timeout,
        log_level: args.log_level.clone(),
        upload_concurrency: args.upload_concurrency,
        http_timeout,
        ondemand_roots: (!args.workspace_root.is_empty()).then(|| args.workspace_root.clone()),
        max_workspaces: args.max_workspaces,
        allow_any_workspace: args.allow_any_workspace.then_some(true),
    })
}

/// Python `mcp_configuration_from_args`。
pub fn mcp_configuration_from_args(args: &McpArgs) -> ClientResult<McpConfiguration> {
    McpConfiguration::from_environment(overrides_from_args(args)?)
}

/// Python `main`：返回进程退出码；启动失败时输出 `oce-client-mcp: <消息>` 到 stderr 并返回 1。
pub fn main<I, T>(argv: I) -> i32
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    // argparse 的用法错误退出码为 2、--help 为 0，clap 的 exit() 与之一致。
    let args = match McpArgs::try_parse_from(argv) {
        Ok(args) => args,
        Err(err) => err.exit(),
    };
    let outcome = mcp_configuration_from_args(&args).and_then(run_mcp_configuration);
    match outcome {
        Ok(()) => 0,
        Err(err) => {
            eprintln!("oce-client-mcp: {err}");
            1
        }
    }
}
