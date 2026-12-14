//! 对应 Python `indexer.py`：一个工作区的后台同步线程与「就绪屏障」。
//!
//! 与 Python 版的语义完全一致：generation 计数（`requested_generation` / `synced_generation`）、
//! `full_pending` / `pending_paths` 两种待办、增量失败后的 `recovery_required` 恢复（下一次变更改走全量）、
//! 规则文件（`.gitignore` / `.oceignore`）变更时作废缓存的忽略规则并全量重扫。
//!
//! 为了可测试，运行时、文件监听、忽略规则三者都经 trait/工厂注入（对应 Python 的 `runtime_factory`）：
//! 生产实现见 [`IndexerBackend::real`]，测试用替身。

use std::collections::HashSet;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, Weak};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use serde::Serialize;

use crate::context::{CommittedCheckpoint, RetrievalLease, RetrievalScope};
use crate::error::{ClientError, ClientResult};
use crate::ignore::LayeredIgnoreMatcher;
use crate::models::RetrievalResult;
use crate::runtime::{ClientRuntime, ClientSettings};
use crate::util::state_file_paths;
use crate::watcher::{ChangeBatch, ChangeCallback, WatchHandle};

/// 索引器对运行时的全部需求（Python 版对 `ClientRuntime.context()` 的三种调用）。
/// 实现者自行决定何时懒加载上下文；`ClientRuntime` 的实现见下。
pub trait IndexerRuntime: Send {
    /// 全量对账后同步（Python `context.sync()`）。
    fn sync(&mut self) -> ClientResult<()>;
    /// 只对账变更路径（Python `context.sync_paths(paths)`）。
    fn sync_paths(&mut self, paths: &HashSet<PathBuf>) -> ClientResult<()>;
    /// Python `context.retrieve(query)`。
    fn retrieve(&mut self, query: &str) -> ClientResult<RetrievalResult>;
    /// 规则文件（`.gitignore`/`.oceignore`）已变更：作废运行时内部缓存的忽略规则，
    /// 下一次全量同步按新规则扫描（默认什么都不做，供不缓存规则的替身使用）。
    fn invalidate_matcher(&mut self) {}
    /// Python `runtime.close()`。
    fn close(&mut self);
    /// 在运行时锁内取检索租约（一致快照），远程检索随后在锁外进行，同一工作区的检索可以并发。
    /// 默认 `None`：不支持租约（替身运行时），索引器退回在运行时锁内调用 [`IndexerRuntime::retrieve`]。
    fn retrieval_lease(&mut self) -> ClientResult<Option<RetrievalLease>> {
        Ok(None)
    }
    /// 租约检索得到 404 后的恢复（见 [`crate::context::WorkspaceContext::retrieve_after_lost`]）；默认同 `retrieve`。
    fn retrieve_after_lost(
        &mut self,
        query: &str,
        lost_checkpoint_id: &str,
    ) -> ClientResult<RetrievalResult> {
        let _ = lost_checkpoint_id;
        self.retrieve(query)
    }
    /// 快速重开：状态库里已提交、服务端确认仍存在的 checkpoint（见
    /// [`crate::context::WorkspaceContext::committed_checkpoint`]）；默认 `None`（照常等首次同步）。
    fn committed_checkpoint(&mut self) -> ClientResult<Option<CommittedCheckpoint>> {
        Ok(None)
    }
}

impl IndexerRuntime for ClientRuntime {
    fn sync(&mut self) -> ClientResult<()> {
        self.context()?.sync().map(|_| ())
    }

    fn sync_paths(&mut self, paths: &HashSet<PathBuf>) -> ClientResult<()> {
        // 排序后交给上下文，保证同一批变更的处理顺序稳定。
        let mut changed: Vec<PathBuf> = paths.iter().cloned().collect();
        changed.sort();
        self.context()?.sync_paths(&changed).map(|_| ())
    }

    fn retrieve(&mut self, query: &str) -> ClientResult<RetrievalResult> {
        self.context()?.retrieve(query, RetrievalScope::Workspace)
    }

    fn invalidate_matcher(&mut self) {
        // 上下文还没创建时没有缓存可作废（首次创建会按最新规则构造）。
        if let Some(context) = self.context_if_open() {
            context.refresh_matcher();
        }
    }

    fn close(&mut self) {
        ClientRuntime::close(self);
    }

    fn retrieval_lease(&mut self) -> ClientResult<Option<RetrievalLease>> {
        self.context()?
            .retrieval_lease(RetrievalScope::Workspace)
            .map(Some)
    }

    fn retrieve_after_lost(
        &mut self,
        query: &str,
        lost_checkpoint_id: &str,
    ) -> ClientResult<RetrievalResult> {
        self.context()?
            .retrieve_after_lost(query, RetrievalScope::Workspace, lost_checkpoint_id)
    }

    fn committed_checkpoint(&mut self) -> ClientResult<Option<CommittedCheckpoint>> {
        self.context()?.committed_checkpoint()
    }
}

/// 文件监听句柄的最小控制面（`WatchHandle` 的 `stop`/`join`）。
pub trait WatchControl: Send {
    fn stop(&self);
    fn join(&mut self, timeout: Option<Duration>);
    /// 监听线程是否已结束（非阻塞检查）。默认视为已结束（没有独立线程的实现）。
    fn is_finished(&self) -> bool {
        true
    }
}

impl WatchControl for WatchHandle {
    fn stop(&self) {
        WatchHandle::stop(self);
    }

    fn join(&mut self, timeout: Option<Duration>) {
        WatchHandle::join(self, timeout);
    }

    fn is_finished(&self) -> bool {
        WatchHandle::is_finished(self)
    }
}

/// 忽略规则判定（`LayeredIgnoreMatcher::ignores`）。
pub trait IgnoreMatcher: Send + Sync {
    fn ignores(&self, path: &str, is_dir: bool) -> bool;
}

impl IgnoreMatcher for LayeredIgnoreMatcher {
    fn ignores(&self, path: &str, is_dir: bool) -> bool {
        LayeredIgnoreMatcher::ignores(self, path, is_dir)
    }
}

/// 创建文件监听：参数为 (工作区根, 变更回调, 防抖毫秒)。
pub type WatchFactory =
    Arc<dyn Fn(&Path, ChangeCallback, u64) -> ClientResult<Box<dyn WatchControl>> + Send + Sync>;
/// 创建忽略规则判定器：参数为 (工作区根, 运行时规则)。构造要遍历目录树，索引器会缓存结果。
pub type MatcherFactory = Arc<dyn Fn(&Path, &[String]) -> Arc<dyn IgnoreMatcher> + Send + Sync>;

/// 一个索引器依赖的三个外部部件。
pub struct IndexerBackend {
    pub runtime: Box<dyn IndexerRuntime>,
    pub watch_factory: WatchFactory,
    pub matcher_factory: MatcherFactory,
}

impl IndexerBackend {
    /// 生产实现：真实的 `ClientRuntime`、`WatchHandle` 与 `LayeredIgnoreMatcher`。
    pub fn real(settings: &ClientSettings) -> Self {
        Self::with_runtime(Box::new(ClientRuntime::new(settings.clone())))
    }

    /// 换掉运行时、其余用生产实现（对应 Python `runtime_factory` 注入）。
    pub fn with_runtime(runtime: Box<dyn IndexerRuntime>) -> Self {
        Self {
            runtime,
            watch_factory: Arc::new(|root, callback, debounce_ms| {
                let handle = WatchHandle::new(root, callback, debounce_ms)?;
                Ok(Box::new(handle) as Box<dyn WatchControl>)
            }),
            matcher_factory: Arc::new(|root, patterns| {
                Arc::new(LayeredIgnoreMatcher::new(root, patterns)) as Arc<dyn IgnoreMatcher>
            }),
        }
    }
}

/// 索引状态（Python `_state` 的四个字符串取值）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexState {
    Idle,
    Indexing,
    Ready,
    Error,
}

impl IndexState {
    pub fn as_str(self) -> &'static str {
        match self {
            IndexState::Idle => "idle",
            IndexState::Indexing => "indexing",
            IndexState::Ready => "ready",
            IndexState::Error => "error",
        }
    }
}

/// `wait_until_ready` 的结果（Python 返回 "ready" / "indexing" / "error"）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitStatus {
    Ready,
    Indexing,
    Error,
}

impl WaitStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            WaitStatus::Ready => "ready",
            WaitStatus::Indexing => "indexing",
            WaitStatus::Error => "error",
        }
    }
}

/// Python `retrieve` 返回的 dict；字段顺序与 Python 的插入顺序一致（序列化文本需要稳定顺序）。
/// `status` 为 ready 时带 `formatted_retrieval`/`elapsed_ms`，error 时带 `error`，indexing 时带 `message`。
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct RetrievalPayload {
    pub status: String,
    pub workspace_folder: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub formatted_retrieval: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub elapsed_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

/// 快速重开时用上次提交的 checkpoint 检索（首次全量对账尚未完成）的结果附带的提示，沿用 indexing 提示的写法。
pub const REOPEN_SYNCING_MESSAGE: &str =
    "Workspace indexing is still in progress; results may not include the latest changes.";

impl RetrievalPayload {
    /// 工作区暂时无法服务（例如旧实例仍在退出）时的 indexing 载荷，与未就绪时 `retrieve` 的载荷一致。
    pub fn indexing(workspace_folder: String) -> Self {
        let mut payload = Self::base(WaitStatus::Indexing.as_str(), workspace_folder);
        payload.message =
            Some("Workspace indexing is still in progress; retry shortly.".to_string());
        payload
    }

    fn base(status: &str, workspace_folder: String) -> Self {
        Self {
            status: status.to_string(),
            workspace_folder,
            formatted_retrieval: None,
            elapsed_ms: None,
            error: None,
            message: None,
        }
    }
}

/// Python `status()` 返回的 dict。
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct IndexerStatus {
    pub status: String,
    pub workspace_folder: String,
    pub requested_generation: u64,
    pub synced_generation: u64,
    pub error: Option<String>,
}

/// `pending_paths` 的上限：超出后改为全量重扫（按每条约 150 字节估算，约 3 MB）。
pub const MAX_PENDING_PATHS: usize = 20_000;

struct State {
    stop: bool,
    started: bool,
    initialized: bool,
    recovery_required: bool,
    full_pending: bool,
    /// 规则文件变更后尚未作废运行时的忽略规则缓存。
    rules_changed: bool,
    pending_paths: HashSet<PathBuf>,
    requested_generation: u64,
    synced_generation: u64,
    state: IndexState,
    last_error: Option<String>,
    watch: Option<Box<dyn WatchControl>>,
    worker: Option<JoinHandle<()>>,
    /// 运行时已关闭（只关闭一次）。
    runtime_closed: bool,
    /// 首次 `wait_stopped` 的时刻（监听线程宽限期的起点）。
    stop_wait_started: Option<Instant>,
    /// 快速重开：首次全量同步成功之前可直接检索的已提交 checkpoint（只在开关打开时由同步线程发布）。
    reopen: Option<Arc<CommittedCheckpoint>>,
    /// 已探测过可否快速重开（每个实例只在首次全量同步前探测一次）。
    reopen_probed: bool,
}

impl State {
    fn new() -> Self {
        Self {
            reopen: None,
            reopen_probed: false,
            stop: false,
            started: false,
            initialized: false,
            recovery_required: false,
            full_pending: false,
            rules_changed: false,
            pending_paths: HashSet::new(),
            requested_generation: 0,
            synced_generation: 0,
            state: IndexState::Idle,
            last_error: None,
            watch: None,
            worker: None,
            runtime_closed: false,
            stop_wait_started: None,
        }
    }

    fn request_full(&mut self) {
        self.requested_generation += 1;
        self.full_pending = true;
        self.state = IndexState::Indexing;
        self.last_error = None;
    }

    fn has_pending(&self) -> bool {
        self.full_pending || !self.pending_paths.is_empty()
    }

    fn ready(&self) -> bool {
        self.initialized
            && self.state == IndexState::Ready
            && !self.has_pending()
            && self.synced_generation >= self.requested_generation
    }

    /// 未就绪但可以按快速重开检索：首次全量同步尚未成功、已发布了已提交的 checkpoint。
    fn reopened(&self) -> Option<Arc<CommittedCheckpoint>> {
        if self.initialized || self.stop {
            return None;
        }
        self.reopen.clone()
    }
}

/// 检索前的等待结果。
enum Readiness {
    Ready,
    /// 快速重开：按上次提交的 checkpoint 检索。
    Reopen(Arc<CommittedCheckpoint>),
    Unready(WaitStatus),
}

struct Shared {
    settings: ClientSettings,
    debounce_ms: u64,
    root: PathBuf,
    /// 状态库及其辅助文件（可能位于工作区内）：它们的变化不是工作区变更。
    state_files: Vec<PathBuf>,
    /// 对应 Python `_condition`（锁 + 条件变量）。
    state: Mutex<State>,
    cond: Condvar,
    /// 对应 Python `_context_lock` + `_runtime`：同步与检索互斥使用运行时。检索只在取租约时短暂持有它，
    /// 远程请求在锁外进行（不支持租约的运行时仍在锁内检索）。
    /// 加锁顺序：先 runtime 后 state；持有 state 时绝不去拿 runtime，避免死锁；持有检索租约时不去拿 runtime。
    runtime: Mutex<Box<dyn IndexerRuntime>>,
    /// 快速重开（`OCE_MCP_FAST_REOPEN`）：首次全量同步完成前，用状态库里已提交且服务端仍有的 checkpoint 先检索。
    fast_reopen: bool,
    /// 缓存的忽略规则：构造要遍历目录树收集 .gitignore，watcher 每条事件都重建会在
    /// 十万级目录的仓库上造成明显卡顿。
    matcher: Mutex<Option<Arc<dyn IgnoreMatcher>>>,
    matcher_factory: MatcherFactory,
    watch_factory: WatchFactory,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    // 持锁线程 panic 只会让状态落后，不会破坏不变量；继续使用比级联 panic 更稳。
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

fn is_rule_file(name: Option<&std::ffi::OsStr>) -> bool {
    matches!(
        name.and_then(|n| n.to_str()),
        Some(".gitignore" | ".oceignore")
    )
}

/// 停止时等监听线程退出的宽限期：同步线程已结束后，监听线程超过它仍未退出就不再等。
pub const WATCH_STOP_GRACE: Duration = Duration::from_secs(2);

/// Python `WorkspaceIndexer`：拥有一个工作区的后台同步与就绪屏障。
pub struct WorkspaceIndexer {
    shared: Arc<Shared>,
}

impl WorkspaceIndexer {
    pub fn new(settings: ClientSettings, backend: IndexerBackend, debounce_ms: u64) -> Self {
        Self::with_fast_reopen(settings, backend, debounce_ms, false)
    }

    /// 同 [`WorkspaceIndexer::new`]；`fast_reopen` 为真时，首次全量同步完成前若状态库里有已提交、服务端确认仍存在的
    /// checkpoint，检索直接用它（结果带 [`REOPEN_SYNCING_MESSAGE`]），不再等全量对账；否则与关闭时完全相同。
    pub fn with_fast_reopen(
        settings: ClientSettings,
        backend: IndexerBackend,
        debounce_ms: u64,
        fast_reopen: bool,
    ) -> Self {
        let root = resolve_path(&settings.root);
        let state_files = settings
            .state_path
            .as_deref()
            .map(state_file_paths)
            .unwrap_or_default();
        Self {
            shared: Arc::new(Shared {
                settings,
                debounce_ms,
                root,
                state_files,
                state: Mutex::new(State::new()),
                cond: Condvar::new(),
                runtime: Mutex::new(backend.runtime),
                fast_reopen,
                matcher: Mutex::new(None),
                matcher_factory: backend.matcher_factory,
                watch_factory: backend.watch_factory,
            }),
        }
    }

    pub fn settings(&self) -> &ClientSettings {
        &self.shared.settings
    }

    /// 已解析（绝对、去符号链接）的工作区根。
    pub fn root(&self) -> &Path {
        &self.shared.root
    }

    pub fn start(&self, initial_sync: bool) -> ClientResult<()> {
        let shared = &self.shared;
        let mut st = lock(&shared.state);
        if st.started {
            if initial_sync
                && !st.initialized
                && matches!(st.state, IndexState::Idle | IndexState::Error)
                && !st.full_pending
            {
                st.request_full();
                shared.cond.notify_all();
            }
            return Ok(());
        }
        // 先建监听：失败时索引器保持未启动，调用方可重试（Python 在失败时已置 started，会留下半启动状态）。
        let weak: Weak<Shared> = Arc::downgrade(shared);
        let callback: ChangeCallback = Box::new(move |batch| {
            if let Some(shared) = weak.upgrade() {
                shared.notify_batch(batch);
            }
        });
        let watch = (shared.watch_factory)(&shared.root, callback, shared.debounce_ms)?;
        let name = shared
            .root
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        let worker_shared = Arc::clone(shared);
        let worker = std::thread::Builder::new()
            .name(format!("oce-indexer-{name}"))
            .spawn(move || worker_shared.run())
            .map_err(ClientError::Io);
        let worker = match worker {
            Ok(worker) => worker,
            Err(err) => {
                watch.stop();
                return Err(err);
            }
        };
        st.started = true;
        st.watch = Some(watch);
        st.worker = Some(worker);
        if initial_sync {
            st.request_full();
            shared.cond.notify_all();
        }
        Ok(())
    }

    /// 停止并等待（最多 5 秒）：[`WorkspaceIndexer::signal_stop`] 之后 [`WorkspaceIndexer::wait_stopped`]。
    pub fn stop(&self) {
        self.signal_stop();
        self.wait_stopped(Some(Instant::now() + Duration::from_secs(5)));
    }

    /// 非阻塞地发出停止通知：置停止标志、唤醒工作线程、通知监听停止；不等待任何线程退出，可重复调用。
    pub fn signal_stop(&self) {
        let shared = &self.shared;
        let watch = {
            let mut st = lock(&shared.state);
            if !st.started {
                return;
            }
            st.stop = true;
            shared.cond.notify_all();
            st.watch.take()
        };
        // 监听的停止通知放在状态锁之外（监听回调会取这把锁）；句柄放回去，留给 `wait_stopped` 汇合线程。
        if let Some(watch) = watch {
            watch.stop();
            lock(&shared.state).watch = Some(watch);
        }
    }

    /// 等同步线程真正结束并关闭运行时，直到 `deadline`（`None` 为不设限）；返回是否已完全退出。
    /// 全程只做非阻塞检查加短睡眠轮询，不做固定时长的等待：截止时间已到时一次检查就返回。
    /// 未退出的监听与工作线程句柄都保留到下一轮再查，所以返回 `false` 后可以再次调用继续等待；
    /// 运行时只会关闭一次。监听线程最多等 [`WATCH_STOP_GRACE`]（自首次等待起），超过就不再等它。
    /// 应先调用 [`WorkspaceIndexer::signal_stop`]。
    pub fn wait_stopped(&self, deadline: Option<Instant>) -> bool {
        let shared = &self.shared;
        let first_wait = {
            let mut st = lock(&shared.state);
            *st.stop_wait_started.get_or_insert_with(Instant::now)
        };
        loop {
            // 监听线程：已结束才汇合（不会阻塞）；没结束就放回去下一轮再查。
            let watch = lock(&shared.state).watch.take();
            let watch_done = match watch {
                None => true,
                Some(mut watch) => {
                    watch.stop();
                    if watch.is_finished() {
                        watch.join(Some(Duration::ZERO));
                        true
                    } else {
                        lock(&shared.state).watch = Some(watch);
                        false
                    }
                }
            };
            let worker_done = lock(&shared.state)
                .worker
                .as_ref()
                .is_none_or(|worker| worker.is_finished());
            // 监听线程卡在耗时回调里时，同步线程结束后宽限一段时间就放弃等它（句柄随实例丢弃）。
            if worker_done && (watch_done || first_wait.elapsed() >= WATCH_STOP_GRACE) {
                let worker = lock(&shared.state).worker.take();
                if let Some(worker) = worker {
                    let _ = worker.join();
                }
                let mut st = lock(&shared.state);
                st.watch = None;
                // 快照持有上下文的引用：随实例停止一起放掉（在途检索自己的租约不受影响）。
                st.reopen = None;
                if !st.runtime_closed {
                    st.runtime_closed = true;
                    drop(st);
                    lock(&shared.runtime).close();
                }
                return true;
            }
            // 工作线程还卡在同步里：此时不能关闭运行时（它被工作线程占用）。
            if deadline.is_some_and(|d| Instant::now() >= d) {
                return false;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    pub fn request_full_sync(&self) {
        let mut st = lock(&self.shared.state);
        st.request_full();
        self.shared.cond.notify_all();
    }

    /// watcher 回调入口（也可由测试直接调用）。
    pub fn notify_changes(&self, paths: HashSet<PathBuf>) {
        self.shared.notify_changes(paths);
    }

    /// watcher 回调入口（带「全量重扫」信号的批次）。
    pub fn notify_batch(&self, batch: ChangeBatch) {
        self.shared.notify_batch(batch);
    }

    pub fn wait_until_ready(&self, timeout: Option<Duration>) -> ClientResult<WaitStatus> {
        self.shared.wait_until_ready(timeout)
    }

    /// 索引已完成当前全部变更（就绪屏障已达成）。
    pub fn is_ready(&self) -> bool {
        lock(&self.shared.state).ready()
    }

    /// 现在就能检索：已就绪，或可以按快速重开检索（开关关闭时与 [`WorkspaceIndexer::is_ready`] 相同）。
    pub fn can_retrieve(&self) -> bool {
        let st = lock(&self.shared.state);
        st.ready() || st.reopened().is_some()
    }

    /// 未就绪时 `retrieve` 返回的载荷：错误态带 `error`，其余为 `indexing` + 提示信息。
    /// 供 MCP 层在排队超时时返回与 `retrieve` 完全相同的载荷。
    pub fn unready_payload(&self, status: WaitStatus) -> RetrievalPayload {
        let st = lock(&self.shared.state);
        let mut payload =
            RetrievalPayload::base(status.as_str(), self.shared.root.display().to_string());
        if status == WaitStatus::Error {
            payload.error = Some(
                st.last_error
                    .clone()
                    .unwrap_or_else(|| "workspace synchronization failed".to_string()),
            );
        } else {
            payload.message =
                Some("Workspace indexing is still in progress; retry shortly.".to_string());
        }
        payload
    }

    /// 当前状态对应的未就绪等待结果（错误态且无待处理变更为 `Error`，否则 `Indexing`）。
    pub fn unready_status(&self) -> WaitStatus {
        let st = lock(&self.shared.state);
        if st.state == IndexState::Error && !st.has_pending() {
            WaitStatus::Error
        } else {
            WaitStatus::Indexing
        }
    }

    pub fn retrieve(&self, query: &str, timeout: Duration) -> ClientResult<RetrievalPayload> {
        self.retrieve_until(query, Instant::now().checked_add(timeout))
    }

    /// 与 [`WorkspaceIndexer::retrieve`] 相同，但就绪等待共用调用方给定的截止时间（`None` 表示不设限）。
    /// 截止时间已过时，已就绪的索引仍会直接检索；未就绪则立即返回 indexing/error 载荷。
    pub fn retrieve_until(
        &self,
        query: &str,
        deadline: Option<Instant>,
    ) -> ClientResult<RetrievalPayload> {
        let shared = &self.shared;
        self.start(true)?;
        {
            let mut st = lock(&shared.state);
            if st.state == IndexState::Error && !st.has_pending() {
                st.request_full();
                shared.cond.notify_all();
            }
        }
        let root = shared.root.display().to_string();
        let started = Instant::now();
        loop {
            let remaining = deadline.map(|d| d.saturating_duration_since(Instant::now()));
            let committed = match shared.wait_for_retrieval(remaining)? {
                Readiness::Unready(status) => return Ok(self.unready_payload(status)),
                Readiness::Ready => None,
                Readiness::Reopen(committed) => Some(committed),
            };
            if let Some(committed) = committed {
                // 快速重开：不拿运行时锁（后台全量同步可能正占着它），直接按已提交的 checkpoint 检索。
                let lease = committed.lease();
                let waited = started.elapsed();
                match lease.retrieve(query) {
                    Err(err) if err.status_code() == Some(404) => {
                        // 服务端已没有这条链（被回收或同步已重建）：放弃快速重开，照常等同步完成。
                        drop(lease);
                        shared.drop_reopen(&committed);
                        continue;
                    }
                    outcome => {
                        log_timing(&root, waited, &outcome, true);
                        let mut payload = retrieval_payload(root, outcome);
                        if payload.status == "ready" {
                            payload.message = Some(REOPEN_SYNCING_MESSAGE.to_string());
                        }
                        return Ok(payload);
                    }
                }
            }

            let mut runtime = lock(&shared.runtime);
            if !lock(&shared.state).ready() {
                // 拿到运行时锁之前又有新变更：重新等待。
                continue;
            }
            let lease = match runtime.retrieval_lease() {
                Ok(Some(lease)) => lease,
                // 不支持租约的运行时：沿用在运行时锁内检索。
                Ok(None) => return Ok(retrieval_payload(root, runtime.retrieve(query))),
                Err(err) => return Ok(retrieval_payload(root, Err(err))),
            };
            // 快照已取得：放开运行时锁再发远程请求，同一工作区的其它检索与同步线程不必等这次请求。
            drop(runtime);
            let waited = started.elapsed();
            let outcome = match lease.retrieve(query) {
                Err(err) if err.status_code() == Some(404) => {
                    match lease.checkpoint_id().map(str::to_string) {
                        Some(lost) => {
                            // 先注销租约：恢复要重建链，持有租约会与同步互相等待。
                            drop(lease);
                            let mut runtime = lock(&shared.runtime);
                            if lock(&shared.state).runtime_closed {
                                // 请求在途期间实例已停止：不为已停止的实例重新打开上下文去重建。
                                Err(err)
                            } else {
                                runtime.retrieve_after_lost(query, &lost)
                            }
                        }
                        None => Err(err),
                    }
                }
                outcome => outcome,
            };
            log_timing(&root, waited, &outcome, false);
            return Ok(retrieval_payload(root, outcome));
        }
    }

    /// 当前逐路径记录的待处理路径数（有界，不超过 [`MAX_PENDING_PATHS`]；供测试与诊断）。
    pub fn pending_path_count(&self) -> usize {
        lock(&self.shared.state).pending_paths.len()
    }

    pub fn status(&self) -> IndexerStatus {
        let st = lock(&self.shared.state);
        IndexerStatus {
            status: st.state.as_str().to_string(),
            workspace_folder: self.shared.root.display().to_string(),
            requested_generation: st.requested_generation,
            synced_generation: st.synced_generation,
            error: st.last_error.clone(),
        }
    }
}

impl Shared {
    fn ignore_matcher(&self) -> Arc<dyn IgnoreMatcher> {
        let mut cached = lock(&self.matcher);
        if let Some(matcher) = cached.as_ref() {
            return Arc::clone(matcher);
        }
        let matcher = (self.matcher_factory)(&self.root, &self.settings.runtime_patterns);
        *cached = Some(Arc::clone(&matcher));
        matcher
    }

    fn notify_changes(&self, paths: HashSet<PathBuf>) {
        self.notify_batch(ChangeBatch {
            paths,
            rescan: false,
        });
    }

    fn notify_batch(&self, batch: ChangeBatch) {
        let ChangeBatch { paths, rescan } = batch;
        let matcher = self.ignore_matcher();
        let mut relevant: HashSet<PathBuf> = HashSet::new();
        for path in paths {
            let resolved = resolve_path(&path);
            if self.state_files.contains(&resolved) {
                continue;
            }
            let relative = match resolved.strip_prefix(&self.root) {
                Ok(rel) => posix_relative(rel),
                Err(_) => continue,
            };
            if is_rule_file(resolved.file_name()) {
                // 规则文件本身变了：旧规则作废，且必须全量重扫受影响范围
                *lock(&self.matcher) = None;
                relevant.insert(resolved);
            } else if !matcher.ignores(&relative, resolved.is_dir()) {
                relevant.insert(resolved);
            }
        }
        if rescan {
            // 重扫信号与路径无关（不经 resolve_path），规则视图按「可能已被合并掉规则文件变更」作废。
            *lock(&self.matcher) = None;
        } else if relevant.is_empty() {
            return;
        }
        let mut st = lock(&self.state);
        if st.stop {
            return;
        }
        st.requested_generation += 1;
        let rules_changed = rescan || relevant.iter().any(|p| is_rule_file(p.file_name()));
        if rules_changed {
            st.rules_changed = true;
        }
        if !st.initialized || st.recovery_required || rules_changed {
            st.full_pending = true;
            // 全量重扫会覆盖这些路径，逐路径记录没有价值（requested_generation 屏障仍照常推进）。
            st.pending_paths.clear();
        } else if !st.full_pending {
            st.pending_paths.extend(relevant);
            if st.pending_paths.len() > MAX_PENDING_PATHS {
                // 超预算：放弃逐路径记录，改为全量重扫，并按「规则可能已被合并掉的变更」作废规则视图。
                st.pending_paths = HashSet::new();
                st.full_pending = true;
                st.rules_changed = true;
                *lock(&self.matcher) = None;
            }
        }
        st.state = IndexState::Indexing;
        st.last_error = None;
        self.cond.notify_all();
    }

    fn next_batch(&self) -> Option<(bool, bool, HashSet<PathBuf>, u64)> {
        let mut st = lock(&self.state);
        loop {
            if st.stop {
                return None;
            }
            if st.has_pending() {
                break;
            }
            st = self.cond.wait(st).unwrap_or_else(|e| e.into_inner());
        }
        let full = st.full_pending;
        let rules_changed = std::mem::take(&mut st.rules_changed);
        let paths = std::mem::take(&mut st.pending_paths);
        let generation = st.requested_generation;
        st.full_pending = false;
        st.state = IndexState::Indexing;
        Some((full, rules_changed, paths, generation))
    }

    /// 快速重开：首次全量同步之前探测一次状态库里已提交的 checkpoint 能否直接用于检索，能用就发布给检索线程。
    /// 探测只是打开状态库加一次空名单 blob-status，检索线程最多等它 ready_timeout；探测失败（含网络错误）
    /// 只是不发布，照常同步。
    fn probe_reopen(&self) {
        if !self.fast_reopen {
            return;
        }
        {
            let mut st = lock(&self.state);
            if st.initialized || st.stop || std::mem::replace(&mut st.reopen_probed, true) {
                return;
            }
        }
        let probed = {
            let mut runtime = lock(&self.runtime);
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                runtime.committed_checkpoint()
            }))
            .unwrap_or_else(|_| Err(ClientError::State("checkpoint probe panicked".to_string())))
        };
        match probed {
            Ok(Some(committed)) => {
                let mut st = lock(&self.state);
                if !st.initialized && !st.stop {
                    st.reopen = Some(Arc::new(committed));
                    self.cond.notify_all();
                }
            }
            Ok(None) => {}
            Err(err) => {
                tracing::debug!(workspace = %self.root.display(), "快速重开探测失败，照常等同步: {err}");
            }
        }
    }

    /// 放弃已发布的快速重开 checkpoint（服务端已没有这条链）；已被换掉时不动。
    fn drop_reopen(&self, committed: &Arc<CommittedCheckpoint>) {
        let mut st = lock(&self.state);
        if st
            .reopen
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, committed))
        {
            st.reopen = None;
        }
    }

    fn run(&self) {
        while let Some((full, rules_changed, paths, generation)) = self.next_batch() {
            if full {
                self.probe_reopen();
            }
            let outcome = {
                let mut runtime = lock(&self.runtime);
                if rules_changed {
                    // 规则文件变了：运行时内部的忽略规则缓存也要作废，否则全量扫描仍按旧规则判定。
                    runtime.invalidate_matcher();
                }
                // 运行时 panic 也按失败处理，否则工作线程退出后状态永远停在 indexing。
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    if full {
                        runtime.sync()
                    } else if !paths.is_empty() {
                        runtime.sync_paths(&paths)
                    } else {
                        Ok(())
                    }
                }))
                .unwrap_or_else(|_| Err(ClientError::State("workspace sync panicked".to_string())))
            };
            let mut st = lock(&self.state);
            match outcome {
                Err(err) => {
                    st.recovery_required = true;
                    if st.has_pending() {
                        st.full_pending = true;
                        st.pending_paths.clear();
                    }
                    st.state = IndexState::Error;
                    st.last_error = Some(err.to_string());
                }
                Ok(()) => {
                    st.initialized = true;
                    // 首次全量同步已成功：之后的检索照常等就绪，不再用重开时的旧 checkpoint。
                    st.reopen = None;
                    st.recovery_required = false;
                    st.synced_generation = st.synced_generation.max(generation);
                    st.last_error = None;
                    st.state = if st.has_pending() {
                        IndexState::Indexing
                    } else {
                        IndexState::Ready
                    };
                }
            }
            self.cond.notify_all();
        }
    }

    fn wait_until_ready(&self, timeout: Option<Duration>) -> ClientResult<WaitStatus> {
        Ok(match self.wait_until(timeout, false)? {
            Readiness::Unready(status) => status,
            Readiness::Ready | Readiness::Reopen(_) => WaitStatus::Ready,
        })
    }

    /// 检索前的等待：与 `wait_until_ready` 相同，另外在首次全量同步完成前若已发布快速重开的 checkpoint，
    /// 立即返回它（开关关闭时从不发布，结果与 `wait_until_ready` 相同）。
    fn wait_for_retrieval(&self, timeout: Option<Duration>) -> ClientResult<Readiness> {
        self.wait_until(timeout, true)
    }

    fn wait_until(&self, timeout: Option<Duration>, allow_reopen: bool) -> ClientResult<Readiness> {
        let deadline = timeout.and_then(|t| Instant::now().checked_add(t));
        let mut st = lock(&self.state);
        if !st.started {
            return Err(ClientError::State(
                "workspace indexer has not been started".to_string(),
            ));
        }
        if !st.initialized
            && matches!(st.state, IndexState::Idle | IndexState::Error)
            && !st.full_pending
        {
            st.request_full();
            self.cond.notify_all();
        }
        while !st.ready() {
            // 快速重开优先于错误态：首次全量同步失败时仍可用旧 checkpoint 检索（调用方已重新请求全量同步）。
            if allow_reopen && let Some(committed) = st.reopened() {
                return Ok(Readiness::Reopen(committed));
            }
            if st.state == IndexState::Error && !st.has_pending() {
                return Ok(Readiness::Unready(WaitStatus::Error));
            }
            match deadline {
                None => {
                    st = self.cond.wait(st).unwrap_or_else(|e| e.into_inner());
                }
                Some(deadline) => {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        return Ok(Readiness::Unready(WaitStatus::Indexing));
                    }
                    st = self
                        .cond
                        .wait_timeout(st, remaining)
                        .unwrap_or_else(|e| e.into_inner())
                        .0;
                }
            }
        }
        Ok(Readiness::Ready)
    }
}

/// 检索结果 → 载荷（与 Python `retrieve` 返回的 dict 相同：成功为 ready，失败为 error）。
fn retrieval_payload(root: String, outcome: ClientResult<RetrievalResult>) -> RetrievalPayload {
    match outcome {
        Ok(result) => {
            let mut payload = RetrievalPayload::base("ready", root);
            payload.formatted_retrieval = Some(result.formatted_retrieval);
            payload.elapsed_ms = Some(result.elapsed_ms);
            payload
        }
        Err(err) => {
            let mut payload = RetrievalPayload::base("error", root);
            payload.error = Some(err.to_string());
            payload
        }
    }
}

/// 诊断日志：载荷里的 `elapsed_ms` 只算远程请求本身，这里另记从进入检索到发出请求的等待（就绪等待与取快照）。
fn log_timing(
    root: &str,
    waited: Duration,
    outcome: &ClientResult<RetrievalResult>,
    reopened: bool,
) {
    if let Ok(result) = outcome {
        tracing::debug!(
            workspace = root,
            wait_ms = waited.as_millis() as u64,
            request_ms = result.elapsed_ms,
            reopened,
            "检索完成"
        );
    }
}

fn posix_relative(relative: &Path) -> String {
    let parts: Vec<String> = relative
        .components()
        .filter_map(|c| match c {
            Component::Normal(s) => Some(s.to_string_lossy().into_owned()),
            _ => None,
        })
        .collect();
    if parts.is_empty() {
        ".".to_string()
    } else {
        parts.join("/")
    }
}

/// 展开开头的 `~`（Python `Path.expanduser`）。
pub fn expand_user(path: &Path) -> PathBuf {
    let text = path.to_string_lossy();
    if text == "~" || text.starts_with("~/") || text.starts_with("~\\") {
        let home = std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE"));
        if let Some(home) = home {
            let rest = text[1..].trim_start_matches(['/', '\\']);
            let home = PathBuf::from(home);
            return if rest.is_empty() {
                home
            } else {
                home.join(rest)
            };
        }
    }
    path.to_path_buf()
}

/// Python `Path.resolve()`（非 strict）：绝对化、解析符号链接；路径不存在时解析最长的已存在前缀，
/// 其余部分原样（词法归一）接在后面。Windows 上去掉 `\\?\` 前缀，与 Python 的输出一致。
pub fn resolve_path(path: &Path) -> PathBuf {
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        match std::env::current_dir() {
            Ok(cwd) => cwd.join(path),
            Err(_) => path.to_path_buf(),
        }
    };
    strip_verbatim(resolve_absolute(&absolute))
}

fn resolve_absolute(path: &Path) -> PathBuf {
    if let Ok(real) = std::fs::canonicalize(path) {
        return real;
    }
    // 词法归一 `.`/`..` 后再找最长已存在前缀。
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::ParentDir => {
                normalized.pop();
            }
            Component::CurDir => {}
            other => normalized.push(other.as_os_str()),
        }
    }
    let mut tail: Vec<std::ffi::OsString> = Vec::new();
    let mut head = normalized.clone();
    loop {
        if let Ok(real) = std::fs::canonicalize(&head) {
            let mut out = real;
            for part in tail.iter().rev() {
                out.push(part);
            }
            return out;
        }
        match (head.file_name().map(|n| n.to_os_string()), head.parent()) {
            (Some(name), Some(parent)) => {
                tail.push(name);
                head = parent.to_path_buf();
            }
            _ => return normalized,
        }
    }
}

fn strip_verbatim(path: PathBuf) -> PathBuf {
    let text = path.to_string_lossy();
    if let Some(rest) = text.strip_prefix(r"\\?\UNC\") {
        return PathBuf::from(format!(r"\\{rest}"));
    }
    if let Some(rest) = text.strip_prefix(r"\\?\") {
        // 只处理盘符形式（\\?\C:\...）；其它形式保持原样。
        let bytes = rest.as_bytes();
        if bytes.len() >= 2 && bytes[1] == b':' && bytes[0].is_ascii_alphabetic() {
            return PathBuf::from(rest);
        }
    }
    path
}
