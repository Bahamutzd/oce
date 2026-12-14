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
//!
//! 子目录复用祖先索引（`OCE_MCP_REUSE_ANCESTOR`，默认开，只在按需索引时生效）：传入的目录 X 位于本客户端已建索引的
//! 工作区根 R 之下时，不为 X 新建索引，而在 R 的索引里只检索 `rel(X)/` 之下的文件（服务端一条只含这些 blob 的子集链）。
//! 返回给调用方的结果换成「单独为 X 建索引」时的形式：`workspace_folder` 是 X，结果里的路径去掉 `rel(X)/` 前缀。
//! 服务端按「相对路径 + 内容」识别文件，同一份代码在 R 与 X 下的 blob 名不同，所以只能子目录复用祖先，不能反过来。

use std::collections::HashMap;
use std::ffi::OsString;
use std::path::{Component, Path, PathBuf};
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
use crate::http::OceHttpClient;
use crate::ignore::LayeredIgnoreMatcher;
use crate::indexer::{
    IndexerBackend, RetrievalPayload, WaitStatus, WorkspaceIndexer, expand_user, resolve_path,
};
use crate::ports::BlobApi;
use crate::runtime::{
    ClientSettings, DEFAULT_MAX_WORKSPACES, InitialSync, McpConfiguration, McpOverrides,
    iter_runtime_patterns,
};
use crate::state::{META_WORKSPACE_ROOT, SQLiteStateStore};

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

/// 按需索引时追加到 `workspace_folder` 描述后的说明：配置了 `--workspace-root` 时列出这些根（由 `, ` 连接），
/// 否则（零配置）说明任意目录都可以、只有底线目录不行。
pub fn ondemand_description(roots: &[PathBuf]) -> String {
    let tail = if roots.is_empty() {
        "首次使用时自动建立索引；文件系统根、用户主目录及其上一级目录除外".to_string()
    } else {
        let listed: Vec<String> = roots.iter().map(|r| r.display().to_string()).collect();
        format!("本服务按需索引以下目录中的项目：{}", listed.join(", "))
    };
    format!("{WORKSPACE_FOLDER_DESCRIPTION} 必须传当前项目根目录的绝对路径；{tail}")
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

/// 零配置按需索引的底线：文件系统根、用户主目录本身、主目录的直接父目录不能当工作区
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

/// 零配置按需索引的底线检查：被拒绝时返回给模型看的错误信息（含路径与原因），否则 `None`。纯函数。
pub fn refuse_workspace(path: &str, home: Option<&str>, windows: bool) -> Option<String> {
    let reason = forbidden_workspace_reason(path, home, windows)?;
    Some(format!(
        "refusing to index {path} : it is {reason}; a filesystem root, the home directory or its parent \
         cannot be a workspace. Pass the project root directory itself"
    ))
}

/// 按需索引时的 inputSchema：`workspace_folder` 必填，描述追加按需索引说明。
fn ondemand_input_schema(roots: &[PathBuf]) -> JsonObject {
    json_object(json!({
        "properties": {
            "information_request": {
                "description": INFORMATION_REQUEST_DESCRIPTION,
                "title": "Information Request",
                "type": "string"
            },
            "workspace_folder": {
                "description": ondemand_description(roots),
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

/// 按服务配置给出的工具定义：`ondemand` 为 `None`（只有固定工作区）时与 [`tool_definition`] 逐字相同；
/// 按需索引时 `workspace_folder` 必填，`Some` 里是 `--workspace-root` 的根（为空即零配置，任意目录）。
pub fn tool_definition_for(ondemand: Option<&[PathBuf]>) -> Tool {
    let Some(roots) = ondemand else {
        return tool_definition();
    };
    Tool::new(TOOL_NAME, TOOL_DESCRIPTION, ondemand_input_schema(roots))
        .with_raw_output_schema(Arc::new(output_schema()))
}

/// Python `create_server` 的关键字参数。
#[derive(Debug, Clone)]
pub struct ServerOptions {
    /// `None` 时用 `settings.root`；`Some(空)` 为零个固定工作区（零配置按需索引）。
    pub workspace_roots: Option<Vec<PathBuf>>,
    pub state_dir: Option<PathBuf>,
    pub debounce_ms: u64,
    pub initial_sync: InitialSync,
    pub ready_timeout: Duration,
    pub log_level: String,
    /// Rust 版新增：`--workspace-root`，按需索引只接受这些目录之下的路径（已解析）；为空时不限范围。
    pub ondemand_roots: Vec<PathBuf>,
    /// Rust 版新增：同时活动的按需工作区上限。
    pub max_workspaces: usize,
    /// 仅供测试：模拟常驻清理线程创建失败（启动应报错）。
    #[doc(hidden)]
    pub simulate_reaper_spawn_failure: bool,
    /// Rust 版新增：用户主目录（零配置按需索引拒绝它及其直接父目录）；`None` 时取 HOME / USERPROFILE。
    pub home_dir: Option<PathBuf>,
    /// Rust 版新增：按需工作区默认状态目录（无 `state_dir` 时使用）；`None` 为 `~/.oce/client-state`。
    pub ondemand_state_dir: Option<PathBuf>,
    /// Rust 版新增：异步 MCP 工具调用在同一工作区内读读并发（`--parallel-retrieval` /
    /// `OCE_MCP_PARALLEL_RETRIEVAL`，默认开）：持有工作区名额的调用只在取 checkpoint 快照时短暂加锁，远程请求在锁外。
    /// 关闭时与库的同步入口一样在运行时锁内串行检索。
    pub parallel_retrieval: bool,
    /// Rust 版新增：子目录复用祖先索引（`--reuse-ancestor` / `OCE_MCP_REUSE_ANCESTOR`，默认开；只在按需索引时生效）。
    /// 关闭时与此前完全相同：传入的每个目录都单独建索引。
    pub reuse_ancestor: bool,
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
            simulate_reaper_spawn_failure: false,
            home_dir: None,
            max_workspaces: DEFAULT_MAX_WORKSPACES,
            ondemand_state_dir: None,
            parallel_retrieval: true,
            reuse_ancestor: true,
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
    /// 按需索引的范围限制（`--workspace-root`，已解析）；为空时只受底线限制。
    ondemand_roots: Vec<PathBuf>,
    home_dir: Option<PathBuf>,
    max_workspaces: usize,
    /// 按需工作区状态库所在目录（`--state-dir`，否则 `~/.oce/client-state`）。
    ondemand_state_dir: PathBuf,
    base_settings: ClientSettings,
    backend_factory: BackendFactory,
    debounce_ms: u64,
    parallel_retrieval: bool,
    /// 子目录复用祖先索引（只在按需索引时生效）。
    reuse_ancestor: bool,
    /// 祖先候选的核对结论与时间（见 [`AncestorProbe`]），过期后重新核对。
    ancestor_verdicts: Mutex<HashMap<VerdictKey, (bool, Instant)>>,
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
    fn ondemand_enabled(&self) -> bool {
        ondemand_enabled(&self.roots, &self.ondemand_roots)
    }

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

/// 是否按需索引：没有固定工作区（零配置），或配置了 `--workspace-root`。
/// 只有固定工作区时与 Python 版一致，`workspace_folder` 只能是其中之一。
fn ondemand_enabled(roots: &[PathBuf], ondemand_roots: &[PathBuf]) -> bool {
    roots.is_empty() || !ondemand_roots.is_empty()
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
    /// 有一个尚未核对的祖先候选：在阻塞上下文里核对（[`OceMcpServer::probe_ancestor`]）后重新解析。
    Probe(AncestorProbe),
}

/// 祖先核对结论的键：(祖先 R 的路径键, 请求目录 X 的路径键, 是否核对了 R 的状态库与服务端的链)。
/// 活动的 R 只核对忽略规则；同一个 R 之后变成未活动时要重新做完整核对，所以两种结论分开记。
type VerdictKey = (String, String, bool);

/// 一次工具调用最多核对的祖先候选数（每个候选核对后都有结论，正常情况下远到不了这个数）。
const MAX_PROBES_PER_CALL: usize = 32;

/// 核对结论的有效期：过期后重新核对（祖先的规则文件、状态库或服务端的链可能已经变了）。
pub const ANCESTOR_VERDICT_TTL: Duration = Duration::from_secs(60);
/// 核对结论表的条目上限（超出时先清掉过期的，仍超出就整体清空）。
const MAX_ANCESTOR_VERDICTS: usize = 256;
/// 核对祖先状态库时向服务端确认链仍在的请求超时上限（不按 `OCE_HTTP_TIMEOUT` 的 300 秒等）。
const ANCESTOR_PROBE_TIMEOUT: Duration = Duration::from_secs(10);
/// 读祖先状态库 meta 时的忙等上限（祖先可能正被别的进程同步）。
const ANCESTOR_STATE_BUSY_TIMEOUT: Duration = Duration::from_secs(2);

/// 待核对的祖先候选：R 是 X 的真祖先，且是本客户端已建索引的工作区根。
struct AncestorProbe {
    /// 祖先根 R（已解析）。
    root: PathBuf,
    /// 请求的目录 X（已解析）。
    requested: PathBuf,
    /// R 未活动时它在状态目录里的状态库：要核对状态库已完整同步过、记录的根路径一致、服务端的链仍在。
    state_path: Option<PathBuf>,
    verdict_key: VerdictKey,
}

/// 祖先候选的来源。
enum AncestorKind {
    /// 固定工作区（配置里的根）。
    Static(PathBuf),
    /// 活动的按需工作区。
    Active,
    /// 未活动、状态目录里有它的状态库（含正在退出的按需工作区）。
    Stored(PathBuf),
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
        match retire_entry(table, &key) {
            Some(victim) => evicted.push(victim),
            None => break,
        }
    }
    evicted
}

/// 把按需工作区移出表、登记为「正在退出」，返回交给清理线程的停止任务（表里没有该键时为 `None`）。
fn retire_entry(table: &mut OnDemand, key: &str) -> Option<Victim> {
    let entry = table.entries.remove(key)?;
    let signal = StopSignal::new();
    table.stopping.insert(
        key.to_string(),
        StoppingEntry {
            signal: Arc::clone(&signal),
            indexer: Arc::clone(&entry.indexer),
        },
    );
    Some(Victim {
        key: key.to_string(),
        indexer: entry.indexer,
        signal,
    })
}

/// 一次工具调用解析出的目标工作区。
struct Target {
    indexer: Arc<WorkspaceIndexer>,
    gate: Arc<Semaphore>,
    /// 按需工作区的在途计数（静态工作区为 `None`）。
    guard: Option<InflightGuard>,
    /// 因超出活动上限被移出表、等待停止的按需索引器。
    evicted: Vec<Victim>,
    /// 复用祖先索引时只检索的子目录；`None` 为整个工作区。
    subset: Option<SubsetTarget>,
}

/// 复用祖先索引时一次调用的子目录视图。
struct SubsetTarget {
    /// 请求的目录相对祖先根（`indexer` 的根）的 posix 前缀。
    prefix: String,
    /// 调用方请求的目录 X（已解析）：返回的 `workspace_folder` 用它，与单独为 X 建索引时相同。
    folder: PathBuf,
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

/// 复用祖先索引时，把祖先形式的载荷换成「单独为 X 建索引」时的形式：`workspace_folder` 是 X，
/// `formatted_retrieval` 里的文件路径去掉 `rel(X)/` 前缀。`subset` 为 `None`（整个工作区）时原样返回。
fn localize_payload(
    mut payload: RetrievalPayload,
    subset: Option<&SubsetTarget>,
) -> RetrievalPayload {
    let Some(subset) = subset else {
        return payload;
    };
    payload.workspace_folder = subset.folder.display().to_string();
    if let Some(text) = payload.formatted_retrieval.take() {
        payload.formatted_retrieval =
            Some(strip_subset_paths(&text, &subset.prefix, cfg!(windows)));
    }
    payload
}

/// 检索结果文本里各片段的路径去掉子目录前缀 `prefix/`（复用祖先索引时子集只含该目录下的文件，前缀必然一致）。
///
/// 只改路径行：服务端（Rust 与 Python 版相同）的格式是标题行之后若干片段，每段以 `Path: <路径>` 开头、紧跟
/// `Lines: <起>-<止>`，正文每行都以右对齐的行号加制表符开头——所以「以 `Path: ` 开头且下一行以 `Lines: ` 开头」
/// 的行只能是路径行，正文里出现的同样文字不会被改。路径按组件匹配前缀（`windows` 时不分大小写、`\` 也算分隔符），
/// 不匹配的路径原样保留。其余字节（含换行）原样保留。
pub fn strip_subset_paths(text: &str, prefix: &str, windows: bool) -> String {
    const PATH_LINE: &str = "Path: ";
    const LINES_LINE: &str = "Lines: ";
    let lines: Vec<&str> = text.split('\n').collect();
    let mut out = String::with_capacity(text.len());
    for (index, line) in lines.iter().enumerate() {
        if index > 0 {
            out.push('\n');
        }
        let stripped = line
            .strip_prefix(PATH_LINE)
            .filter(|_| {
                lines
                    .get(index + 1)
                    .is_some_and(|next| next.starts_with(LINES_LINE))
            })
            .and_then(|path| strip_path_prefix(path, prefix, windows));
        match stripped {
            Some(rest) => {
                out.push_str(PATH_LINE);
                out.push_str(rest);
            }
            None => out.push_str(line),
        }
    }
    out
}

/// `path` 以前缀 `prefix` 的各级目录开头时返回其余部分（非空）；否则 `None`。
fn strip_path_prefix<'a>(path: &'a str, prefix: &str, windows: bool) -> Option<&'a str> {
    let mut rest = path;
    for part in prefix.split('/').filter(|part| !part.is_empty()) {
        let head = rest.get(..part.len())?;
        let same = if windows {
            head.to_lowercase() == part.to_lowercase()
        } else {
            head == part
        };
        if !same {
            return None;
        }
        let after = &rest[part.len()..];
        rest = match after.strip_prefix('/') {
            Some(next) => next,
            None if windows => after.strip_prefix('\\')?,
            None => return None,
        };
    }
    (!rest.is_empty() && rest.len() < path.len()).then_some(rest)
}

/// `path` 位于祖先 `root` 之下时，返回它相对 `root` 的 posix 前缀（`dtp_web/src`）；等于 `root` 或不在其下时为 `None`。
/// 两者都应是已解析的绝对路径。`windows` 时按 normcase 比较（不分大小写、`/` 与 `\` 等价），并先剥掉
/// `\\?\`、`\\?\UNC\` 前缀；前缀里的各级名字取自 `path`（保留原大小写）。纯函数，便于在任意平台上验证 Windows 规则。
pub fn relative_prefix(path: &str, root: &str, windows: bool) -> Option<String> {
    let path_parts = raw_components(path, windows);
    let root_parts = raw_components(root, windows);
    if path_parts.len() <= root_parts.len() {
        return None;
    }
    let same = |a: &String, b: &String| {
        if windows {
            a.to_lowercase() == b.to_lowercase()
        } else {
            a == b
        }
    };
    if !root_parts
        .iter()
        .zip(&path_parts)
        .all(|(root_part, path_part)| same(root_part, path_part))
    {
        return None;
    }
    Some(path_parts[root_parts.len()..].join("/"))
}

/// 路径的各级名字（保留大小写，忽略空组件与 `.`）。Windows 上先统一分隔符、剥掉 `\\?\` 前缀；
/// UNC 路径的第一级带上 `\\` 标记，不会与同名的盘符下目录混淆。
fn raw_components(path: &str, windows: bool) -> Vec<String> {
    if !windows {
        return path
            .split('/')
            .filter(|part| !part.is_empty() && *part != ".")
            .map(str::to_string)
            .collect();
    }
    let unified = strip_verbatim_prefix(&path.replace('/', "\\"));
    let (unc, rest) = match unified.strip_prefix("\\\\") {
        Some(rest) => (true, rest),
        None => (false, unified.as_str()),
    };
    let mut parts: Vec<String> = rest
        .split('\\')
        .filter(|part| !part.is_empty() && *part != ".")
        .map(str::to_string)
        .collect();
    if unc && let Some(first) = parts.first_mut() {
        first.insert_str(0, "\\\\");
    }
    parts
}

/// 剥掉 Windows 的 verbatim / 设备前缀：`\\?\C:\x` → `C:\x`，`\\?\UNC\server\share` → `\\server\share`
/// （`\\.\` 同理）。`text` 的分隔符应已统一为 `\`。
fn strip_verbatim_prefix(text: &str) -> String {
    for lead in ["\\\\?\\", "\\\\.\\"] {
        if let Some(rest) = text.strip_prefix(lead) {
            if rest
                .get(..4)
                .is_some_and(|head| head.eq_ignore_ascii_case("unc\\"))
            {
                return format!("\\\\{}", &rest[4..]);
            }
            return rest.to_string();
        }
    }
    text.to_string()
}

/// 核对一个祖先候选（阻塞）：`Err` 是不复用的原因（写进日志）。
///
/// - 祖先的忽略规则不能排除请求的目录（被排除的目录不在祖先的索引里，复用只会检索到空结果）；
/// - 未活动的祖先另要：状态库完整同步过（有 checkpoint 与 `synced_generation`）、记录的根路径与当前解析一致、
///   服务端仍有这条链（链被清理时不去整体重建祖先，那样会重新上传整个祖先目录）。第一次核对通过时在它的状态库里
///   记下根路径（[`META_WORKSPACE_ROOT`]）。
fn check_ancestor(probe: &AncestorProbe, settings: &ClientSettings) -> Result<(), String> {
    if let Some(ignored) =
        ignored_by_ancestor(&probe.root, &probe.requested, &settings.runtime_patterns)
    {
        return Err(format!("{ignored} is excluded by its ignore rules"));
    }
    let Some(state_file) = &probe.state_path else {
        return Ok(());
    };
    let store = SQLiteStateStore::open_existing(state_file, ANCESTOR_STATE_BUSY_TIMEOUT)
        .map_err(|err| format!("cannot open its state file {}: {err}", state_file.display()))?;
    let meta = |key: &str| {
        store
            .get_meta(key)
            .map_err(|err| format!("cannot read its state file {}: {err}", state_file.display()))
    };
    let Some(checkpoint) = meta("checkpoint_id")? else {
        return Err("it has never finished a sync (no checkpoint)".to_string());
    };
    if meta("synced_generation")?.is_none() {
        return Err("it has never finished a sync".to_string());
    }
    let windows = cfg!(windows);
    let root_text = probe.root.to_string_lossy().into_owned();
    let recorded = meta(META_WORKSPACE_ROOT)?;
    if let Some(recorded) = &recorded
        && path_key(recorded, windows) != path_key(&root_text, windows)
    {
        return Err(format!("its state file belongs to {recorded}"));
    }
    let api = OceHttpClient::new(
        &settings.api_url,
        &settings.api_key,
        settings.http_timeout.min(ANCESTOR_PROBE_TIMEOUT),
    );
    match api.blob_status(&[], Some(&checkpoint)) {
        Ok(status) if !status.checkpoint_not_found => {}
        Ok(_) => return Err("its checkpoint no longer exists on the server".to_string()),
        Err(err) if err.status_code() == Some(404) => {
            return Err("its checkpoint no longer exists on the server".to_string());
        }
        Err(err) => return Err(format!("cannot verify its checkpoint: {err}")),
    }
    if recorded.is_none()
        && let Err(err) = store.set_meta(META_WORKSPACE_ROOT, Some(&root_text))
    {
        // 记不下身份不影响这次复用：之前建的状态库本来就没有这个键，靠状态文件名（根路径的哈希）对应。
        tracing::debug!("无法在 {} 记录工作区根: {err}", state_file.display());
    }
    Ok(())
}

/// 请求的目录（或它与祖先 `root` 之间的某一级目录）被祖先的忽略规则排除时，返回被排除的那一级（相对 `root`）。
/// 逐级用该目录自己的规则文件判定（运行时规则只在 `root` 一级生效，与祖先扫描时一致），不遍历整棵树；
/// 层与层之间按「任何一级排除就算排除」从严处理——判错的代价只是照原样单独建索引。
fn ignored_by_ancestor(
    root: &Path,
    requested: &Path,
    runtime_patterns: &[String],
) -> Option<String> {
    let relative = requested.strip_prefix(root).ok()?;
    let parts: Vec<String> = relative
        .components()
        .filter_map(|component| match component {
            Component::Normal(name) => Some(name.to_string_lossy().into_owned()),
            _ => None,
        })
        .collect();
    let mut base = root.to_path_buf();
    for start in 0..parts.len() {
        let patterns: &[String] = if start == 0 { runtime_patterns } else { &[] };
        let matcher =
            LayeredIgnoreMatcher::with_options(&base, patterns, ".oceignore", ".gitignore", false);
        for end in start + 1..=parts.len() {
            if matcher.ignores(&parts[start..end].join("/"), true) {
                return Some(parts[..end].join("/"));
            }
        }
        base.push(&parts[start]);
    }
    None
}

/// 按需工作区默认状态目录：`~/.oce/client-state`（Windows 为 `%USERPROFILE%\.oce\client-state`）。
pub fn default_ondemand_state_dir() -> Option<PathBuf> {
    // 与 `expand_user` 一致：HOME 优先，其次 USERPROFILE；都没有时无法确定，由调用方报错。
    std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE"))?;
    Some(resolve_path(&expand_user(Path::new("~/.oce/client-state"))))
}

/// 同一工作区同时进入 `spawn_blocking` 的异步工具调用上限。读读并发开启（默认）时也就是同一工作区同时在途的
/// 远程检索上限：持有名额的调用只在取快照时短暂持有运行时锁，远程请求可以并发；关闭时检索在运行时锁上串行，
/// 多开线程只让「等就绪」与检索重叠。库的同步入口（[`OceMcpServer::codebase_retrieval`]、
/// [`WorkspaceIndexer::retrieve`]）不占名额，始终在运行时锁内串行检索。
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
    let configured: Vec<PathBuf> = options
        .workspace_roots
        .unwrap_or_else(|| vec![settings.root.clone()]);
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
    let indexes_on_demand = ondemand_enabled(&roots, &ondemand_roots);
    let ondemand_state_dir = match (&options.state_dir, &options.ondemand_state_dir) {
        (Some(dir), _) | (None, Some(dir)) => resolve_path(&expand_user(dir)),
        (None, None) if !indexes_on_demand => PathBuf::new(),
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
    let reaper = if indexes_on_demand {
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
            home_dir: options
                .home_dir
                .clone()
                .or_else(crate::util::home_dir)
                .map(|home| resolve_path(&expand_user(&home))),
            max_workspaces: options.max_workspaces.max(1),
            ondemand_state_dir,
            base_settings: settings.clone(),
            backend_factory,
            debounce_ms: options.debounce_ms,
            parallel_retrieval: options.parallel_retrieval,
            reuse_ancestor: options.reuse_ancestor,
            ancestor_verdicts: Mutex::default(),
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

    /// 按需索引的范围限制（`--workspace-root`，已解析）。
    pub fn ondemand_roots(&self) -> &[PathBuf] {
        &self.core.ondemand_roots
    }

    /// 正在退出（已移出表、旧同步线程尚未结束）的按需工作区数量；供测试与诊断。
    pub fn stopping_count(&self) -> usize {
        lock(&self.core.ondemand).stopping.len()
    }

    /// 是否按需索引（没有固定工作区，或配置了 `--workspace-root`）。
    pub fn ondemand_enabled(&self) -> bool {
        self.core.ondemand_enabled()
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

    /// 「未配置」错误里的候选列表：只有固定工作区时与 Python 版一致（`allowed: ...`）。
    fn describe_roots(&self) -> String {
        let core = &self.core;
        let list = |paths: &[PathBuf]| -> String {
            paths
                .iter()
                .map(|r| r.display().to_string())
                .collect::<Vec<_>>()
                .join(", ")
        };
        if core.ondemand_roots.is_empty() {
            return format!("allowed: {}", list(&core.roots));
        }
        let configured = if core.roots.is_empty() {
            "(none)".to_string()
        } else {
            list(&core.roots)
        };
        format!(
            "configured workspaces: {configured}; allowed roots: {}",
            list(&core.ondemand_roots)
        )
    }

    /// 解析工具调用的目标工作区；按需工作区在此取或创建，并登记在途调用。`allow_probe` 为假时不再返回
    /// [`Resolved::Probe`]（没核对过的祖先候选当作不可用，见 [`MAX_PROBES_PER_CALL`]）。
    fn resolve_target(
        &self,
        workspace_folder: Option<&str>,
        allow_probe: bool,
    ) -> Result<Resolved, String> {
        let core = &self.core;
        let Some(folder) = workspace_folder else {
            // 按需索引时不回退到任何目录：代理托管时当前目录不是项目，静默落到它只会检索错项目。
            if core.ondemand_enabled() {
                let mut message = "workspace_folder is required: pass the absolute path of the current project root".to_string();
                if !core.ondemand_roots.is_empty() {
                    let allowed: Vec<String> = core
                        .ondemand_roots
                        .iter()
                        .map(|r| r.display().to_string())
                        .collect();
                    message.push_str(&format!(" (allowed roots: {})", allowed.join(", ")));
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
        if !core.ondemand_enabled() {
            return Err(self.not_configured(&requested));
        }
        if !requested.is_dir() {
            return Err(format!(
                "workspace_folder is not an existing directory: {}",
                requested.display()
            ));
        }
        // `resolve_path` 已解析符号链接并归一 `..`，这里用真实路径判断。
        if let Some(message) = self.ondemand_refusal(&requested) {
            return Err(message);
        }
        if core.reuse_ancestor
            && let Some(resolved) = self.ancestor_target(&requested, allow_probe)?
        {
            return Ok(resolved);
        }
        self.ondemand_target(requested)
    }

    /// 按需索引的准入：零配置时拒绝底线目录（文件系统根、用户主目录及其上一级），配置了 `--workspace-root`
    /// 时只接受这些根之下的目录。返回拒绝时给模型看的消息。
    fn ondemand_refusal(&self, path: &Path) -> Option<String> {
        let core = &self.core;
        let text = path.to_string_lossy();
        if core.ondemand_roots.is_empty() {
            let home = core.home_dir.as_ref().map(|h| h.to_string_lossy());
            refuse_workspace(&text, home.as_deref(), cfg!(windows))
        } else if !core
            .ondemand_roots
            .iter()
            .any(|root| is_within_root(&text, &root.to_string_lossy(), cfg!(windows)))
        {
            Some(self.not_configured(path))
        } else {
            None
        }
    }

    fn not_configured(&self, requested: &Path) -> String {
        format!(
            "workspace_folder is not configured: {}; {}",
            requested.display(),
            self.describe_roots()
        )
    }

    fn static_target(&self, root: &PathBuf) -> Result<Resolved, String> {
        let core = &self.core;
        match (core.indexers.get(root), core.gates.get(root)) {
            (Some(indexer), Some(gate)) => Ok(Resolved::Ready(Target {
                indexer: Arc::clone(indexer),
                gate: Arc::clone(gate),
                guard: None,
                evicted: Vec::new(),
                subset: None,
            })),
            _ => Err("at least one workspace is required".to_string()),
        }
    }

    fn ondemand_target(&self, requested: PathBuf) -> Result<Resolved, String> {
        let key = path_key(&requested.to_string_lossy(), cfg!(windows));
        let mut table = lock(&self.core.ondemand);
        if table.closed {
            return Err("server is shutting down".to_string());
        }
        if let Some(resolved) = self.existing_ondemand(&mut table, &key, &requested) {
            return Ok(resolved);
        }
        let indexer = self.new_ondemand_indexer(&requested);
        Ok(self.insert_ondemand(&mut table, key, indexer))
    }

    /// 表里已有的按需工作区：活动的登记一次在途调用并返回目标；旧实例仍在退出时返回 `Stopping`；都没有为 `None`。
    /// 调用方持有按需表锁。
    fn existing_ondemand(&self, table: &mut OnDemand, key: &str, root: &Path) -> Option<Resolved> {
        table.tick += 1;
        let tick = table.tick;
        if let Some(entry) = table.entries.get_mut(key) {
            entry.last_used = tick;
            entry.inflight.fetch_add(1, Ordering::SeqCst);
            return Some(Resolved::Ready(Target {
                indexer: Arc::clone(&entry.indexer),
                gate: Arc::clone(&entry.gate),
                guard: Some(InflightGuard {
                    inflight: Arc::clone(&entry.inflight),
                    core: Arc::clone(&self.core),
                }),
                evicted: Vec::new(),
                subset: None,
            }));
        }
        // 旧实例还在退出：同一工作区任意时刻至多一个同步实例，等它结束后再新建。
        if let Some(entry) = table.stopping.get(key) {
            if !entry.signal.is_done() {
                return Some(Resolved::Stopping {
                    signal: Arc::clone(&entry.signal),
                    root: root.to_path_buf(),
                });
            }
            // 信号已完成但记录还在（不应发生）：视为已退出并清掉，避免反复解析成 Stopping。
            table.stopping.remove(key);
        }
        None
    }

    /// 为按需工作区 `root` 创建（未启动的）索引器，状态库放在按需状态目录。
    fn new_ondemand_indexer(&self, root: &Path) -> Arc<WorkspaceIndexer> {
        let core = &self.core;
        let mut settings = core.base_settings.clone();
        settings.root = root.to_path_buf();
        settings.state_path = Some(state_path(&core.ondemand_state_dir, root));
        let backend = (core.backend_factory)(&settings);
        Arc::new(WorkspaceIndexer::new(settings, backend, core.debounce_ms))
    }

    /// 登记新建的按需索引器（带一次在途调用），并按活动上限淘汰。调用方持有按需表锁，且刚调用过
    /// [`OceMcpServer::existing_ondemand`]（使用序号已推进）。
    fn insert_ondemand(
        &self,
        table: &mut OnDemand,
        key: String,
        indexer: Arc<WorkspaceIndexer>,
    ) -> Resolved {
        let gate = Arc::new(Semaphore::new(MAX_CONCURRENT_CALLS_PER_WORKSPACE));
        let inflight = Arc::new(AtomicUsize::new(1));
        table.entries.insert(
            key.clone(),
            OnDemandEntry {
                indexer: Arc::clone(&indexer),
                gate: Arc::clone(&gate),
                inflight: Arc::clone(&inflight),
                last_used: table.tick,
            },
        );
        // 超出活动上限：停掉最久未使用且没有在途调用的按需索引器（状态库保留）；全部在用时允许暂时超出，
        // 之后由在途调用释放时的收缩恢复上限。
        let evicted = evict_over_limit(table, self.core.max_workspaces, Some(&key));
        Resolved::Ready(Target {
            indexer,
            gate,
            guard: Some(InflightGuard {
                inflight,
                core: Arc::clone(&self.core),
            }),
            evicted,
            subset: None,
        })
    }

    /// 子目录复用祖先索引：在 `requested`（X）的各级真祖先里由近到远找本客户端已建索引的工作区根 R——固定工作区、
    /// 活动的按需工作区、或状态目录里有状态库的目录——核对通过就绑定到 R 的子集检索；都不行时返回 `None`，
    /// 由调用方照原样为 X 单独建索引。没核对过（或结论已过期）的候选先返回 [`Resolved::Probe`]：核对要读文件、
    /// 访问服务端，不能在异步侧做。
    fn ancestor_target(
        &self,
        requested: &Path,
        allow_probe: bool,
    ) -> Result<Option<Resolved>, String> {
        let windows = cfg!(windows);
        let requested_text = requested.to_string_lossy();
        let requested_key = path_key(&requested_text, windows);
        for ancestor in requested.ancestors().skip(1) {
            let ancestor_text = ancestor.to_string_lossy();
            let Some(prefix) = relative_prefix(&requested_text, &ancestor_text, windows) else {
                continue;
            };
            let key = path_key(&ancestor_text, windows);
            let Some(kind) = self.ancestor_kind(ancestor, &key) else {
                continue;
            };
            let state_file = match &kind {
                AncestorKind::Stored(path) => Some(path.clone()),
                AncestorKind::Static(_) | AncestorKind::Active => None,
            };
            let verdict_key = (key.clone(), requested_key.clone(), state_file.is_some());
            match self.cached_verdict(&verdict_key) {
                Some(true) => {}
                Some(false) => continue,
                None if !allow_probe => continue,
                None => {
                    return Ok(Some(Resolved::Probe(AncestorProbe {
                        root: ancestor.to_path_buf(),
                        requested: requested.to_path_buf(),
                        state_path: state_file,
                        verdict_key,
                    })));
                }
            }
            if let Some(resolved) = self.bind_ancestor(kind, ancestor, key, prefix, requested)? {
                return Ok(Some(resolved));
            }
        }
        Ok(None)
    }

    /// `ancestor` 是否是本客户端已建索引的工作区根（且其运行时支持子集检索）。
    fn ancestor_kind(&self, ancestor: &Path, key: &str) -> Option<AncestorKind> {
        let core = &self.core;
        let windows = cfg!(windows);
        if let Some(root) = core
            .roots
            .iter()
            .find(|root| path_key(&root.to_string_lossy(), windows) == key)
        {
            let supported = core
                .indexers
                .get(root)
                .is_some_and(|indexer| indexer.supports_subsets());
            return supported.then(|| AncestorKind::Static(root.clone()));
        }
        if let Some(entry) = lock(&core.ondemand).entries.get(key) {
            return entry
                .indexer
                .supports_subsets()
                .then_some(AncestorKind::Active);
        }
        // 未活动：它本身必须能当按需工作区（不会因为子目录被检索就去索引主目录之类的目录），
        // 且状态目录里有它的状态库。
        if self.ondemand_refusal(ancestor).is_some() {
            return None;
        }
        let path = state_path(&core.ondemand_state_dir, ancestor);
        path.is_file().then_some(AncestorKind::Stored(path))
    }

    /// 绑定到祖先 `ancestor` 的子集检索（未活动的祖先在此激活，同步仍以祖先为单位）；X 自己活动着的按需索引器
    /// 空闲时停掉（状态库保留不删，只是不再使用）。祖先的运行时不支持子集检索时返回 `None`。
    fn bind_ancestor(
        &self,
        kind: AncestorKind,
        ancestor: &Path,
        key: String,
        prefix: String,
        requested: &Path,
    ) -> Result<Option<Resolved>, String> {
        let core = &self.core;
        let requested_key = path_key(&requested.to_string_lossy(), cfg!(windows));
        let resolved = match kind {
            AncestorKind::Static(root) => self.static_target(&root)?,
            AncestorKind::Active | AncestorKind::Stored(_) => {
                let mut table = lock(&core.ondemand);
                if table.closed {
                    return Err("server is shutting down".to_string());
                }
                match self.existing_ondemand(&mut table, &key, ancestor) {
                    Some(resolved) => resolved,
                    None => {
                        let indexer = self.new_ondemand_indexer(ancestor);
                        if !indexer.supports_subsets() {
                            return Ok(None);
                        }
                        self.insert_ondemand(&mut table, key, indexer)
                    }
                }
            }
        };
        let mut target = match resolved {
            Resolved::Ready(target) => target,
            // 祖先的旧实例还在退出：等它结束后重新解析（届时再绑定）；超时返回的 indexing 载荷报 X 自己的目录。
            Resolved::Stopping { signal, .. } => {
                return Ok(Some(Resolved::Stopping {
                    signal,
                    root: requested.to_path_buf(),
                }));
            }
            other @ Resolved::Probe(_) => return Ok(Some(other)),
        };
        target.subset = Some(SubsetTarget {
            prefix,
            folder: requested.to_path_buf(),
        });
        let mut table = lock(&core.ondemand);
        let idle = !table.closed
            && table
                .entries
                .get(&requested_key)
                .is_some_and(|entry| entry.inflight.load(Ordering::SeqCst) == 0);
        if idle && let Some(victim) = retire_entry(&mut table, &requested_key) {
            tracing::info!(
                "{} 改用祖先 {} 的索引，停止它单独的按需索引（状态库保留）",
                victim.indexer.root().display(),
                target.indexer.root().display()
            );
            target.evicted.push(victim);
        }
        Ok(Some(Resolved::Ready(target)))
    }

    fn cached_verdict(&self, key: &VerdictKey) -> Option<bool> {
        let verdicts = lock(&self.core.ancestor_verdicts);
        verdicts
            .get(key)
            .filter(|(_, at)| at.elapsed() < ANCESTOR_VERDICT_TTL)
            .map(|(ok, _)| *ok)
    }

    fn record_verdict(&self, key: VerdictKey, ok: bool) {
        let mut verdicts = lock(&self.core.ancestor_verdicts);
        if verdicts.len() >= MAX_ANCESTOR_VERDICTS {
            verdicts.retain(|_, (_, at)| at.elapsed() < ANCESTOR_VERDICT_TTL);
            if verdicts.len() >= MAX_ANCESTOR_VERDICTS {
                verdicts.clear();
            }
        }
        verdicts.insert(key, (ok, Instant::now()));
    }

    /// 核对一个祖先候选并记下结论（阻塞：读规则文件与状态库、访问服务端；在 `spawn_blocking` 里调用）。
    fn probe_ancestor(&self, probe: &AncestorProbe) {
        let verdict = check_ancestor(probe, &self.core.base_settings);
        match &verdict {
            Ok(()) => {
                tracing::info!(
                    "{} 复用祖先 {} 的索引，检索范围限定为该子目录",
                    probe.requested.display(),
                    probe.root.display()
                );
                let own = state_path(&self.core.ondemand_state_dir, &probe.requested);
                if own.is_file() {
                    tracing::info!(
                        "{} 以前单独建过索引（状态库 {}）：改用祖先的索引，该状态库保留但不再使用",
                        probe.requested.display(),
                        own.display()
                    );
                }
            }
            Err(reason) => tracing::info!(
                "不复用祖先 {} 的索引（{reason}），{} 照常单独建索引",
                probe.root.display(),
                probe.requested.display()
            ),
        }
        if verdict.is_ok() && probe.state_path.is_some() {
            // 完整核对已包含忽略规则这一项：祖先随后被激活时不必再核对一次。
            let (root, requested, _) = probe.verdict_key.clone();
            self.record_verdict((root, requested, false), true);
        }
        self.record_verdict(probe.verdict_key.clone(), verdict.is_ok());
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
        let mut probes = 0;
        let target = loop {
            match self.resolve_target(workspace_folder, probes < MAX_PROBES_PER_CALL)? {
                Resolved::Ready(target) => break target,
                Resolved::Stopping { signal, root } => {
                    // 预算内等旧实例退出；预算用完返回与未就绪时一致的 indexing 载荷。
                    // 等完一轮后又解析到「正在退出」说明没有进展，不再忙等，直接按预算耗尽处理。
                    if !signal.wait_blocking(deadline) || std::mem::replace(&mut spun, true) {
                        return Ok(RetrievalPayload::indexing(root.display().to_string()));
                    }
                }
                Resolved::Probe(probe) => {
                    probes += 1;
                    self.probe_ancestor(&probe);
                }
            }
        };
        // 与异步入口一样在后台完成淘汰：旧实例的整个同步可能要很久，不能让无关工作区的请求陪着等。
        // `stopping` 记录会阻止被淘汰的工作区在旧实例退出前被重复创建。
        self.core.dispatch_evictions(target.evicted);
        let result = match target.subset.as_ref() {
            Some(subset) => target
                .indexer
                .retrieve_subset_until(information_request, &subset.prefix, deadline)
                .map(|payload| localize_payload(payload, Some(subset))),
            None => target.indexer.retrieve_until(information_request, deadline),
        }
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
        let core = &self.core;
        let ondemand = core
            .ondemand_enabled()
            .then_some(core.ondemand_roots.as_slice());
        Ok(ListToolsResult::with_all_items(vec![tool_definition_for(
            ondemand,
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
        let parallel = server.core.parallel_retrieval;
        // 请求进入时建立截止时间：排队等并发名额与就绪等待共用 `ready_timeout` 这一份预算。
        let deadline = Instant::now().checked_add(server.core.ready_timeout);
        let mut spun = false;
        let mut probes = 0;
        let target = loop {
            match server.resolve_target(workspace_folder.as_deref(), probes < MAX_PROBES_PER_CALL) {
                Ok(Resolved::Ready(target)) => break target,
                Ok(Resolved::Probe(probe)) => {
                    // 核对要读文件、访问服务端：放进 blocking 池。核对线程意外失败时记为不可用，避免反复核对。
                    probes += 1;
                    let prober = server.clone();
                    let key = probe.verdict_key.clone();
                    if tokio::task::spawn_blocking(move || prober.probe_ancestor(&probe))
                        .await
                        .is_err()
                    {
                        server.record_verdict(key, false);
                    }
                }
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
            subset,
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
                        let payload = indexer.unready_payload(indexer.unready_status());
                        early_payload = Some(localize_payload(payload, subset.as_ref()));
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
                // 已持有本工作区名额：读读并发开启时按快照在锁外检索（同时在途不超过名额数）。
                let outcome = match (subset.as_ref(), parallel) {
                    (Some(subset), true) => indexer.retrieve_subset_snapshot_until(
                        &information_request,
                        &subset.prefix,
                        deadline,
                    ),
                    (Some(subset), false) => indexer.retrieve_subset_until(
                        &information_request,
                        &subset.prefix,
                        deadline,
                    ),
                    (None, true) => indexer.retrieve_snapshot_until(&information_request, deadline),
                    (None, false) => indexer.retrieve_until(&information_request, deadline),
                };
                outcome
                    .map(|payload| localize_payload(payload, subset.as_ref()))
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

/// 完整配置对应的 [`create_server`] 参数（生产入口与测试共用）：固定工作区为空即零配置按需索引。
pub fn server_options(configuration: &McpConfiguration) -> ServerOptions {
    ServerOptions {
        workspace_roots: Some(configuration.workspace_roots.clone()),
        state_dir: configuration.state_dir.clone(),
        debounce_ms: configuration.debounce_ms,
        initial_sync: configuration.initial_sync,
        ready_timeout: configuration.ready_timeout,
        log_level: configuration.log_level.clone(),
        ondemand_roots: configuration.ondemand_roots.clone(),
        max_workspaces: configuration.max_workspaces,
        parallel_retrieval: configuration.parallel_retrieval,
        reuse_ancestor: configuration.reuse_ancestor,
        ..ServerOptions::default()
    }
}

/// Python `run_mcp_configuration`：按完整配置在 stdio 上运行 server。
pub fn run_mcp_configuration(configuration: McpConfiguration) -> ClientResult<()> {
    init_logging(&configuration.log_level);
    let options = server_options(&configuration);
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
    version = crate::LONG_VERSION,
    about = "Run the OpenContextEngine MCP server over stdio."
)]
pub struct McpArgs {
    /// allowed workspace folder; repeat for multiple workspaces. Without it (and without OCE_WORKSPACE/OCE_WORKSPACES)
    /// every call must pass workspace_folder, and that directory is indexed on demand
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
    /// (Rust 版新增) optional: only index on demand directories under this path (the path itself included);
    /// repeat for several roots (OCE_WORKSPACE_ROOTS, platform path separator). On-demand state files go to
    /// --state-dir, else ~/.oce/client-state
    #[arg(long = "workspace-root", value_name = "PATH", action = clap::ArgAction::Append)]
    pub workspace_root: Vec<PathBuf>,
    /// (no longer needed) accepted for compatibility and ignored: without --workspace any directory
    /// passed as workspace_folder is indexed on demand
    #[arg(long = "allow-any-workspace")]
    pub allow_any_workspace: bool,
    /// (Rust 版新增) max on-demand workspaces kept active at once; the least recently used idle one is stopped
    /// (its state file is kept) (OCE_MAX_WORKSPACES, default 8)
    #[arg(long = "max-workspaces")]
    pub max_workspaces: Option<usize>,
    /// (Rust 版新增) concurrent MCP tool calls in the same workspace: take a checkpoint snapshot under the lock and
    /// send the request outside it (up to 4 in flight); 0 retrieves under the workspace lock one at a time
    /// (OCE_MCP_PARALLEL_RETRIEVAL, default 1)
    #[arg(
        long = "parallel-retrieval",
        value_parser = ["1", "0", "true", "false", "yes", "no", "on", "off"]
    )]
    pub parallel_retrieval: Option<String>,
    /// (Rust 版新增) when workspace_folder lies inside a directory this client has already indexed, search that
    /// index restricted to the subdirectory instead of indexing the subdirectory again; 0 indexes every folder on its
    /// own as before (OCE_MCP_REUSE_ANCESTOR, default 1)
    #[arg(
        long = "reuse-ancestor",
        value_parser = ["1", "0", "true", "false", "yes", "no", "on", "off"]
    )]
    pub reuse_ancestor: Option<String>,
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
        parallel_retrieval: args.parallel_retrieval.clone(),
        reuse_ancestor: args.reuse_ancestor.clone(),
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
