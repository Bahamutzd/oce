//! 对应 Python `context.py`：工作区清单对账、同步规划、上传、checkpoint 与检索。
//!
//! 与 Python 版相比的改进（外部行为不变）：
//! - 对账时先用 `mtime_ns + size` 判断未变文件，只有变化的文件才读取，读文件与 sha256 在多个线程里并行；
//!   文件内容不写进状态库、也不在内存里常驻，上传时按需读取。
//! - 上传按批次并发（`upload_concurrency`，1 = Python 的串行）；批次切分规则相同（每批 ≤1000 个、≤2 MiB），
//!   任何一批失败就不再发新批次，等在途批次结束后报错。
//! - 上传后等待就绪按退避间隔轮询（0.25 s 起、上限 2 s），总时长上限为 `ready_timeout`（默认等于 HTTP 超时）。
//!
//! `WorkspaceContext` 内部是 `Arc` 共享的核心 + 一把操作锁：监听线程与调用线程可以同时持有它，但各操作互斥执行。
//!
//! 检索另有租约入口（[`WorkspaceContext::retrieval_lease`]）：只在操作锁内取一致的 checkpoint 快照，
//! 远程检索在锁外进行，同一工作区的多个检索可以同时在途；同步推进同一条 checkpoint 链时等在途检索结束（见 `ChainGate`）。
//!
//! 子目录复用祖先索引（MCP 的 `OCE_MCP_REUSE_ANCESTOR`）：租约还能按 [`SubsetChain`] 检索——服务端另建一条只含
//! 某个子目录下已提交 blob 的 checkpoint 链，祖先的链推进后按差集跟进；blob 都已就绪，不会触发嵌入。

use std::collections::{BTreeSet, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use serde_json::json;

use crate::error::{ClientError, ClientResult};
use crate::filesystem::{LocalFileSource, ScannedFile};
use crate::identity::Sha256BlobIdentity;
use crate::ignore::LayeredIgnoreMatcher;
use crate::models::{
    BlobDelta, BlobUpload, CheckpointResult, FileRecord, FileStatus, RetrievalResult, SourceKind,
    SyncResult, UploadPlan, WorkspaceSnapshot,
};
use crate::ports::BlobApi;
use crate::state::{FileWrite, ReconcileRow, SQLiteStateStore, UpsertRef};
use crate::util::{
    as_posix, mtime_ns, py_list_repr, py_tuple_repr, resolve_path, state_file_paths,
};
use crate::watcher::{ChangeBatch, ChangeCallback, WatchHandle};

/// Python `retrieve(scope=...)` 的取值。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RetrievalScope {
    #[default]
    Workspace,
    WorkingSet,
}

impl RetrievalScope {
    pub fn parse(value: &str) -> ClientResult<Self> {
        match value {
            "workspace" => Ok(RetrievalScope::Workspace),
            "working_set" => Ok(RetrievalScope::WorkingSet),
            other => Err(ClientError::Value(format!("unknown scope: {other}"))),
        }
    }
}

/// `WorkspaceContext::open` 的可选参数（对应 Python 构造函数的关键字参数，外加 Rust 版新增项）。
#[derive(Debug, Clone)]
pub struct ContextOptions {
    /// 状态库位置；缺省为 `<root>/.oce-client/state.sqlite3`。
    pub state_path: Option<PathBuf>,
    pub runtime_patterns: Vec<String>,
    pub file_source: LocalFileSource,
    /// 同时在途的 batch-upload 请求数（1 = 串行）。
    pub upload_concurrency: usize,
    /// 上传后等待 blob 就绪的总时长上限（Python：20 次 × 0.25 s）。
    pub ready_timeout: Duration,
    /// 就绪轮询的起始间隔（每轮翻倍直到 `ready_poll_max`）。
    pub ready_poll_initial: Duration,
    pub ready_poll_max: Duration,
    /// 单次 find-missing / blob-status 请求的名字数上限。
    pub max_find_missing: usize,
    pub max_upload_blobs: usize,
    pub max_upload_bytes: usize,
}

impl Default for ContextOptions {
    fn default() -> Self {
        Self {
            state_path: None,
            runtime_patterns: Vec::new(),
            file_source: LocalFileSource::new(),
            upload_concurrency: 2,
            ready_timeout: crate::http::DEFAULT_HTTP_TIMEOUT,
            ready_poll_initial: Duration::from_millis(250),
            ready_poll_max: Duration::from_secs(2),
            max_find_missing: 1000,
            max_upload_blobs: 1000,
            max_upload_bytes: 2 * 1024 * 1024,
        }
    }
}

/// `remove_file` 留下的、尚未提交的删除墓碑：状态为 deleted、`source = explicit`，
/// 且 generation 晚于已同步的 generation（提交之后墓碑即失效，与已提交的删除行被清掉一致）。
fn is_pending_removal(record: &FileRecord, synced_generation: i64) -> bool {
    record.status == FileStatus::Deleted
        && record.source == "explicit"
        && record.generation > synced_generation
}

/// `is_pending_removal` 的紧凑行版本（全量对账用）。
fn is_pending_removal_row(row: &ReconcileRow, synced_generation: i64) -> bool {
    row.status == FileStatus::Deleted
        && row.source == SourceKind::Explicit
        && row.generation > synced_generation
}

/// 对账时读文件并哈希的 worker 数：不超过 `HASH_WORKERS_MAX`、不超过 CPU 数、不超过待读文件数；
/// 待读文件少于 `HASH_SERIAL_BELOW` 时直接在当前线程串行做（省掉建线程的开销）。
///
/// 测试机（8 核）openidea 8960 文件、全新状态库的对账耗时：1/2/4/8 个 worker 约 3.4/2.4/1.9/1.6 s，
/// 峰值 RSS 约 15.7/18.7/20.7/22.7 MB；CPU 时间基本相同。取 8（更快，多 2 MB 瞬时内存，对账后即还给系统）。
/// 单文件增量对账时串行与并行无可测差别，小批量走串行只是省去建线程。
const HASH_WORKERS_MAX: usize = 8;
const HASH_SERIAL_BELOW: usize = 4;
/// checkpoint 缺失成员的「补传 → 重新核验」最多循环这么多轮（每轮至多 5000 个成员），超过则报错、本地 checkpoint 失效。
const MAX_REPAIR_ROUNDS: usize = 64;

fn hash_worker_count(files: usize) -> usize {
    if files < HASH_SERIAL_BELOW {
        return 1;
    }
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(2)
        .clamp(1, HASH_WORKERS_MAX)
        .min(files.max(1))
}

/// 同步（对账时的并行读文件与哈希）之后把空闲堆内存还给操作系统：
/// glibc 不会主动归还各线程 arena 里已释放的块，长驻的 MCP 进程会因此一直背着峰值内存。
/// 仅 Linux glibc 下生效，其它平台是空操作。
fn release_idle_heap() {
    oce_alloc::trim_now();
}

/// 参与对账的一个待读取文件的哈希结果。
struct HashedFile {
    blob_name: String,
    size: i64,
    mtime_ns: i64,
}

/// `push_blobs` 的结果。
enum Pushed {
    Done {
        uploaded: Vec<String>,
        checkpoint_id: String,
    },
    /// 增量 checkpoint 请求得到 404：服务端已没有这条链。
    ChainLost { uploaded: Vec<String> },
}

/// 待上传的一个 blob（只带元数据；内容在上传该批次时才读取）。
struct UploadItem {
    name: String,
    path: String,
}

/// 检索（读）与推进 checkpoint 链（写）之间的读写闸门，写优先。
///
/// 服务端解析 checkpoint 只取链 ID、按链的当前成员检索（不按 token 里的版本读历史快照），所以检索请求在途时
/// 不能推进同一条链，否则检索范围会在请求中途变化；读与读之间互不影响。写方只包住增量 `checkpoint-blobs`
/// 请求：对账、上传、等就绪都不改变链，可以与在途检索并行；新建链（重建）不影响旧链，也不需要它。
/// 写优先：有写方在等时新的读者排在它后面，连续的检索不会把同步饿死。
#[derive(Default)]
struct ChainGate {
    state: Mutex<GateState>,
    cond: Condvar,
}

#[derive(Default)]
struct GateState {
    readers: usize,
    writers_waiting: usize,
    writing: bool,
}

impl ChainGate {
    fn lock_state(&self) -> MutexGuard<'_, GateState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn acquire_read(&self) {
        let mut state = self.lock_state();
        while state.writing || state.writers_waiting > 0 {
            state = self.cond.wait(state).unwrap_or_else(|e| e.into_inner());
        }
        state.readers += 1;
    }

    fn release_read(&self) {
        let mut state = self.lock_state();
        state.readers = state.readers.saturating_sub(1);
        if state.readers == 0 {
            self.cond.notify_all();
        }
    }

    fn write(&self) -> ChainWriteGuard<'_> {
        let mut state = self.lock_state();
        state.writers_waiting += 1;
        while state.writing || state.readers > 0 {
            state = self.cond.wait(state).unwrap_or_else(|e| e.into_inner());
        }
        state.writers_waiting -= 1;
        state.writing = true;
        ChainWriteGuard { gate: self }
    }
}

struct ChainWriteGuard<'a> {
    gate: &'a ChainGate,
}

impl Drop for ChainWriteGuard<'_> {
    fn drop(&mut self) {
        self.gate.lock_state().writing = false;
        self.gate.cond.notify_all();
    }
}

/// 一次检索的只读租约：在操作锁内取得的一致快照（已提交的 checkpoint，或没有 checkpoint 时的工作集名单）。
///
/// 发出检索请求不再需要任何锁，同一工作区的多个租约可以同时在途；租约存活期间本工作区的同步不会推进
/// 这条 checkpoint 链（drop 时注销）。快照只在没有同步进行、`synced_generation == generation` 时取得，
/// 不会用到对账或重建到一半的状态。
pub struct RetrievalLease {
    core: Arc<Core>,
    checkpoint_id: Option<String>,
    /// 没有 checkpoint 时按名单检索的工作集（与 [`WorkspaceContext::retrieve`] 发出的名单相同）。
    added_blobs: Vec<String>,
    generation: i64,
}

impl RetrievalLease {
    /// 快照里的 checkpoint；`None` 表示按名单检索。
    pub fn checkpoint_id(&self) -> Option<&str> {
        self.checkpoint_id.as_deref()
    }

    /// 快照对应的已同步 generation。
    pub fn generation(&self) -> i64 {
        self.generation
    }

    /// 按快照发出检索请求（请求体与 [`WorkspaceContext::retrieve`] 的相同）。服务端已没有这条链时返回 404 错误，
    /// 由调用方释放租约后经 [`WorkspaceContext::retrieve_after_lost`] 恢复（持有租约去重建会与同步互相等待）。
    pub fn retrieve(&self, query: &str) -> ClientResult<RetrievalResult> {
        self.core
            .api
            .retrieve(query, self.checkpoint_id.as_deref(), &self.added_blobs, &[])
    }
}

/// 祖先工作区里一个子目录的检索子集链：服务端的一条 checkpoint 链，成员是祖先工作区里路径位于 `prefix/` 之下的
/// 已提交 blob（与祖先的链共用同一批 blob，建链与推进都不触发嵌入）。只保存在内存里：进程重启后第一次检索重新建链，
/// 旧链留给服务端的清理任务。
#[derive(Debug, Clone)]
pub struct SubsetChain {
    /// 相对祖先根的 posix 前缀（不带首尾 `/`）。
    prefix: String,
    /// 前缀比较不区分大小写（Windows）。
    case_insensitive: bool,
    /// 子集链当前的 checkpoint；`None` 表示还没建链（或服务端已没有这条链）。
    checkpoint_id: Option<String>,
    /// 子集链当前的成员（已排序去重），推进时据此算差集。
    members: Vec<String>,
    /// 这些成员对应的祖先 checkpoint：与租约快照里的相同就不必再读状态库。
    base_checkpoint_id: Option<String>,
}

impl SubsetChain {
    pub fn new(prefix: &str, case_insensitive: bool) -> Self {
        Self {
            prefix: prefix.trim_matches('/').to_string(),
            case_insensitive,
            checkpoint_id: None,
            members: Vec::new(),
            base_checkpoint_id: None,
        }
    }

    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    /// 子集链当前的 checkpoint（还没建链时为 `None`）。
    pub fn checkpoint_id(&self) -> Option<&str> {
        self.checkpoint_id.as_deref()
    }

    /// 子集链当前的成员数。
    pub fn len(&self) -> usize {
        self.members.len()
    }

    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    /// 忘掉服务端的链（链已不存在）：下次检索整条重建。
    pub fn reset(&mut self) {
        self.checkpoint_id = None;
        self.members = Vec::new();
        self.base_checkpoint_id = None;
    }
}

fn lock_subset(subset: &Mutex<SubsetChain>) -> MutexGuard<'_, SubsetChain> {
    subset.lock().unwrap_or_else(|e| e.into_inner())
}

/// 两个已排序去重的名单之差：`(新增, 删除)`。
fn sorted_difference(old: &[String], new: &[String]) -> (Vec<String>, Vec<String>) {
    let (mut added, mut deleted) = (Vec::new(), Vec::new());
    let (mut i, mut j) = (0, 0);
    while i < old.len() || j < new.len() {
        match (old.get(i), new.get(j)) {
            (Some(a), Some(b)) if a == b => {
                i += 1;
                j += 1;
            }
            (Some(a), Some(b)) if a < b => {
                deleted.push(a.clone());
                i += 1;
            }
            (Some(_), Some(b)) | (None, Some(b)) => {
                added.push(b.clone());
                j += 1;
            }
            (Some(a), None) => {
                deleted.push(a.clone());
                i += 1;
            }
            (None, None) => break,
        }
    }
    (added, deleted)
}

impl RetrievalLease {
    /// 按子集链检索（祖先工作区复用，见 [`SubsetChain`]）：先让子集链跟上快照里的祖先 checkpoint，再只带子集链的
    /// checkpoint 发检索请求。子集链在服务端不见了（清理或重置）时重建一次再检索。
    ///
    /// 祖先自己的链在服务端也没了（重建子集链前会先确认）时返回 [`ClientError::CheckpointResetRequired`]：
    /// 调用方释放租约后经 [`WorkspaceContext::recover_lost_checkpoint`] 重建祖先，再重新取租约检索——
    /// 不能拿状态库里的名字去建一条成员在服务端并不存在的链，那样检索只会静默地什么都找不到。
    pub fn retrieve_subset(
        &self,
        query: &str,
        subset: &Mutex<SubsetChain>,
    ) -> ClientResult<RetrievalResult> {
        let mut rebuilt = false;
        loop {
            // 子集链的更新在它自己的锁内串行：同一子目录的并发检索只有一个去推进，其余复用结果。
            let token = {
                let mut chain = lock_subset(subset);
                match self.sync_subset(&mut chain) {
                    Err(error) if error.status_code() == Some(404) && !rebuilt => {
                        rebuilt = true;
                        chain.reset();
                        continue;
                    }
                    other => other?,
                }
            };
            match self
                .core
                .api
                .retrieve(query, Some(token.as_str()), &[], &[])
            {
                Err(error) if error.status_code() == Some(404) && !rebuilt => {
                    rebuilt = true;
                    let mut chain = lock_subset(subset);
                    // 别的检索可能已经重建过：只丢弃这次失败的那条链。
                    if chain.checkpoint_id() == Some(token.as_str()) {
                        chain.reset();
                    }
                }
                other => return other,
            }
        }
    }

    /// 让子集链跟上租约快照里的祖先 checkpoint，返回子集链的 checkpoint。推进得到 404 时原样返回错误（由调用方重建）。
    fn sync_subset(&self, subset: &mut SubsetChain) -> ClientResult<String> {
        let Some(base) = self.checkpoint_id.as_deref() else {
            // 同步成功后总有 checkpoint；没有时不能退回整个祖先的名单检索（范围会超出子目录）。
            return Err(ClientError::State(
                "ancestor workspace has no checkpoint".into(),
            ));
        };
        if let Some(token) = subset.checkpoint_id.as_deref()
            && subset.base_checkpoint_id.as_deref() == Some(base)
        {
            return Ok(token.to_string());
        }
        // 租约存活期间祖先的链不会被推进（`ChainGate`），已提交名与快照里的 checkpoint 一致。
        let names = self
            .core
            .state
            .committed_blob_names_under(&subset.prefix, subset.case_insensitive)?;
        let token = match subset.checkpoint_id.as_deref() {
            Some(token) => {
                let (added, deleted) = sorted_difference(&subset.members, &names);
                if added.is_empty() && deleted.is_empty() {
                    token.to_string()
                } else {
                    match self
                        .core
                        .api
                        .checkpoint(Some(token), &added, &deleted)
                        .and_then(|result| self.core.settle_checkpoint(result, false))
                    {
                        Ok((checkpoint_id, _)) => checkpoint_id,
                        Err(error) => {
                            // 推进失败时提交结果不确定（超时、连接断开、5xx：服务端可能已经推进了链，只是响应丢了）。
                            // 本地若仍记着旧成员与旧 token，祖先之后回到旧名单时差集为空、继续用这个 token，
                            // 服务端解析 token 不看版本，实际检索的却是已推进的成员。所以出错就让本地子集失效，
                            // 下次按完整名单新建链（旧链留给服务端清理）；404 本来也由调用方重置，统一处理。
                            subset.reset();
                            return Err(error);
                        }
                    }
                }
            }
            None => {
                // 新建前确认祖先的链还在：服务端被重置时状态库里的名字在服务端并不存在。
                if self.core.checkpoint_missing(base)? {
                    return Err(ClientError::CheckpointResetRequired(
                        "ancestor checkpoint no longer exists on the server".into(),
                    ));
                }
                let result = self.core.api.checkpoint(None, &names, &[])?;
                // 新链还没记进 `subset`：补传失败时下次本来就会重建。
                self.core.settle_checkpoint(result, false)?.0
            }
        };
        subset.checkpoint_id = Some(token.clone());
        subset.members = names;
        subset.base_checkpoint_id = Some(base.to_string());
        Ok(token)
    }
}

impl Drop for RetrievalLease {
    fn drop(&mut self) {
        self.core.chain_gate.release_read();
    }
}

struct Core {
    root: PathBuf,
    api: Box<dyn BlobApi>,
    state: SQLiteStateStore,
    identity: Sha256BlobIdentity,
    file_source: LocalFileSource,
    runtime_patterns: Vec<String>,
    matcher: Mutex<Option<Arc<LayeredIgnoreMatcher>>>,
    /// 状态库及其辅助文件（可能位于工作区内）：不参与扫描，也不触发监听。
    state_files: Vec<PathBuf>,
    options: ContextOptions,
    /// 序列化所有读写工作区状态的操作（监听线程与调用线程共用同一个上下文）。
    op_lock: Mutex<()>,
    /// 在途检索租约与推进 checkpoint 链之间的读写闸门（加锁顺序：op_lock 在前）。
    chain_gate: ChainGate,
}

/// Python `WorkspaceContext`。
pub struct WorkspaceContext {
    core: Arc<Core>,
    watch: Option<WatchHandle>,
}

impl WorkspaceContext {
    /// Python `WorkspaceContext.open`：工作区必须是目录；状态库缺省放在 `<root>/.oce-client/state.sqlite3`。
    pub fn open(root: &Path, api: Box<dyn BlobApi>, options: ContextOptions) -> ClientResult<Self> {
        let root_path = resolve_path(root);
        if !root_path.is_dir() {
            return Err(ClientError::Io(std::io::Error::new(
                std::io::ErrorKind::NotADirectory,
                root_path.display().to_string(),
            )));
        }
        let db_path = match &options.state_path {
            Some(path) => path.clone(),
            None => root_path.join(".oce-client").join("state.sqlite3"),
        };
        let state = SQLiteStateStore::new(db_path)?;
        Self::new(root_path, api, state, options)
    }

    /// Python 构造函数：使用调用方准备好的状态库。
    pub fn new(
        root: PathBuf,
        api: Box<dyn BlobApi>,
        state: SQLiteStateStore,
        options: ContextOptions,
    ) -> ClientResult<Self> {
        if options.max_find_missing < 1
            || options.max_upload_blobs < 1
            || options.max_upload_bytes < 1
        {
            return Err(ClientError::Value(
                "sync batch limits must be positive".into(),
            ));
        }
        let state_files = state_file_paths(&state.path);
        let core = Core {
            root: resolve_path(&root),
            api,
            state,
            identity: Sha256BlobIdentity,
            file_source: options.file_source.clone(),
            runtime_patterns: options.runtime_patterns.clone(),
            matcher: Mutex::new(None),
            state_files,
            options,
            op_lock: Mutex::new(()),
            chain_gate: ChainGate::default(),
        };
        Ok(Self {
            core: Arc::new(core),
            watch: None,
        })
    }

    pub fn root(&self) -> &Path {
        &self.core.root
    }

    /// 状态库（测试与诊断用，例如查看 outbox）。
    pub fn state(&self) -> &SQLiteStateStore {
        &self.core.state
    }

    /// Python `close`：停止监听并关闭 API 客户端（状态库随上下文释放）。
    pub fn close(&mut self) {
        if let Some(mut watch) = self.watch.take() {
            watch.stop();
            watch.join(Some(Duration::from_secs(2)));
        }
        self.core.api.close();
    }

    /// 丢弃缓存的忽略规则（`.gitignore` / `.oceignore` 变更后调用）。
    pub fn refresh_matcher(&self) {
        self.core.refresh_matcher();
    }

    /// Python `observe_file`：暂存编辑器里尚未保存的内容（`source='explicit'`）。
    pub fn observe_file(&mut self, path: &str, content: &str) -> ClientResult<()> {
        let _guard = self.core.lock_ops();
        self.core.observe_file(path, content)
    }

    /// Python `remove_file`：标记文件已删除。
    pub fn remove_file(&mut self, path: &str) -> ClientResult<()> {
        let _guard = self.core.lock_ops();
        self.core.remove_file(path)
    }

    /// Python `reconcile`：全量扫描工作区并更新状态库。
    pub fn reconcile(&mut self) -> ClientResult<WorkspaceSnapshot> {
        let _guard = self.core.lock_ops();
        self.core.reconcile()
    }

    /// Python `reconcile_paths`：只对账给定的变更路径（绝对路径或相对工作区根的路径）。
    pub fn reconcile_paths(
        &mut self,
        changed_paths: &[PathBuf],
    ) -> ClientResult<WorkspaceSnapshot> {
        let _guard = self.core.lock_ops();
        self.core.reconcile_paths(changed_paths)
    }

    pub fn snapshot(&self) -> ClientResult<WorkspaceSnapshot> {
        self.core.state.load_snapshot()
    }

    pub fn plan_sync(&self) -> ClientResult<UploadPlan> {
        self.core.plan_sync()
    }

    /// 全量对账后同步（Python `sync`）。
    pub fn sync(&mut self) -> ClientResult<SyncResult> {
        let _guard = self.core.lock_ops();
        self.core.sync()
    }

    /// 监听回调的同步入口：`rescan` 为真（事件溢出）时忽略路径，作废规则视图并全量对账后同步。
    pub fn sync_changes(
        &mut self,
        changed_paths: &[PathBuf],
        rescan: bool,
    ) -> ClientResult<SyncResult> {
        self.core.sync_changes(changed_paths, rescan)
    }

    /// 只对账给定的变更路径后同步（Python `sync_paths`；路径为绝对路径或相对工作区根的路径）。
    pub fn sync_paths(&mut self, changed_paths: &[PathBuf]) -> ClientResult<SyncResult> {
        self.core.sync_paths(changed_paths)
    }

    /// Python `retrieve(query, scope=...)`：状态未同步时先同步。
    pub fn retrieve(
        &mut self,
        query: &str,
        scope: RetrievalScope,
    ) -> ClientResult<RetrievalResult> {
        let _guard = self.core.lock_ops();
        self.core.retrieve(query, scope)
    }

    /// 检索租约：前置条件与 [`WorkspaceContext::retrieve`] 相同（未同步时先同步），在操作锁内取快照并登记读者后
    /// 立即释放操作锁；远程检索由 [`RetrievalLease::retrieve`] 在锁外发出，同一工作区的多个租约可同时在途。
    pub fn retrieval_lease(&mut self, scope: RetrievalScope) -> ClientResult<RetrievalLease> {
        let _guard = self.core.lock_ops();
        Core::retrieval_lease(&self.core, scope)
    }

    /// 租约检索得到 404（服务端已没有 `lost_checkpoint_id` 这条链）后的恢复，请求序列与 [`WorkspaceContext::retrieve`]
    /// 遇到 404 时相同：本地仍是这条链时清掉 token、整体重建后再检索一次（之后再 404 就报错）；已被别的检索或同步
    /// 换成新链时直接按新链检索。多个检索同时遇到 404 时只有第一个重建，其余复用结果。调用前必须先释放租约。
    pub fn retrieve_after_lost(
        &mut self,
        query: &str,
        scope: RetrievalScope,
        lost_checkpoint_id: &str,
    ) -> ClientResult<RetrievalResult> {
        let _guard = self.core.lock_ops();
        self.core
            .retrieve_after_lost(query, scope, lost_checkpoint_id)
    }

    /// 祖先的链在服务端已不存在（子集检索时发现）后的恢复：本地仍是这条链时清掉 token 并整体重建，
    /// 已被别的检索或同步换成新链时什么都不做。与 [`WorkspaceContext::retrieve_after_lost`] 相同，只是不检索。
    /// 调用前必须先释放租约（重建要等在途租约结束）。
    pub fn recover_lost_checkpoint(&mut self, lost_checkpoint_id: &str) -> ClientResult<()> {
        let _guard = self.core.lock_ops();
        if self.core.state.get_meta("checkpoint_id")?.as_deref() == Some(lost_checkpoint_id) {
            self.core.state.set_meta("checkpoint_id", None)?;
            self.core.sync()?;
        }
        Ok(())
    }

    /// Python `start_watching`：启动后台监听，文件变化后在监听线程里按变更路径同步。
    /// 重复调用返回同一个句柄；同步失败只在 stderr 报告，监听继续（Python 版会因此静默退出监听线程）。
    pub fn start_watching(&mut self, debounce_ms: u64) -> ClientResult<&mut WatchHandle> {
        if self.watch.is_none() {
            let core = Arc::clone(&self.core);
            let callback: ChangeCallback = Box::new(move |batch: ChangeBatch| {
                let list: Vec<PathBuf> = batch.paths.into_iter().collect();
                if let Err(error) = core.sync_changes(&list, batch.rescan) {
                    eprintln!("oce-client: sync after file change failed: {error}");
                }
            });
            self.watch = Some(WatchHandle::with_excluded(
                &self.core.root,
                callback,
                debounce_ms,
                self.core.state_files.clone(),
            )?);
        }
        match self.watch.as_mut() {
            Some(handle) => Ok(handle),
            None => Err(ClientError::State("watcher was not started".into())),
        }
    }
}

impl Drop for WorkspaceContext {
    fn drop(&mut self) {
        self.close();
    }
}

impl Core {
    fn lock_ops(&self) -> MutexGuard<'_, ()> {
        self.op_lock.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn matcher(&self) -> Arc<LayeredIgnoreMatcher> {
        // 规则文件在进程内基本不变，构造要遍历目录树，因此缓存复用；规则文件本身被改动时显式失效。
        let mut guard = self.matcher.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = guard.as_ref() {
            return Arc::clone(existing);
        }
        let built = Arc::new(LayeredIgnoreMatcher::new(
            &self.root,
            &self.runtime_patterns,
        ));
        *guard = Some(Arc::clone(&built));
        built
    }

    /// 已同步到的 generation（从未同步为 0）。
    fn synced_generation(&self) -> ClientResult<i64> {
        Ok(self
            .state
            .get_meta("synced_generation")?
            .and_then(|value| value.parse().ok())
            .unwrap_or(0))
    }

    fn refresh_matcher(&self) {
        *self.matcher.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }

    /// Python `_normalize_path`：绝对路径必须在工作区内；相对路径折叠 `.`/重复斜杠，不允许 `..` 越界。
    fn normalize_path(&self, path: &str) -> ClientResult<String> {
        let candidate = Path::new(path);
        // Windows 上 `/x`、`\x` 有根但无盘符，`is_absolute()` 为假；按绝对路径处理（解析到当前盘符），
        // 否则会被当成工作区相对路径静默接受。Unix 上 has_root 与 is_absolute 等价。
        let mut normalized = if candidate.is_absolute() || candidate.has_root() {
            let resolved = resolve_path(candidate);
            match resolved.strip_prefix(&self.root) {
                Ok(relative) => as_posix(relative),
                Err(_) => {
                    return Err(ClientError::Value(format!(
                        "path is outside workspace: {path}"
                    )));
                }
            }
        } else {
            let unified = if cfg!(windows) {
                path.replace('\\', "/")
            } else {
                path.to_string()
            };
            unified
                .split('/')
                .filter(|part| !part.is_empty() && *part != ".")
                .collect::<Vec<_>>()
                .join("/")
        };
        while let Some(rest) = normalized.strip_prefix("./") {
            normalized = rest.to_string();
        }
        if normalized.is_empty()
            || normalized == "."
            || normalized == ".."
            || normalized.starts_with("../")
        {
            return Err(ClientError::Value(format!(
                "invalid workspace-relative path: {path}"
            )));
        }
        Ok(normalized)
    }

    fn observe_file(&self, path: &str, content: &str) -> ClientResult<()> {
        let normalized = self.normalize_path(path)?;
        if self.matcher().ignores(&normalized, false) {
            return Err(ClientError::Value(format!("path is ignored: {normalized}")));
        }
        if content.len() as u64 > self.file_source.max_file_size {
            return Err(ClientError::FileAdmission(format!(
                "file exceeds {} bytes",
                self.file_source.max_file_size
            )));
        }
        if content.contains('\0') {
            return Err(ClientError::FileAdmission(
                "binary content is not supported".into(),
            ));
        }
        let generation = self.state.current_generation()? + 1;
        let record = FileRecord {
            blob_name: Some(self.identity.calculate(&normalized, content)?),
            path: normalized,
            status: FileStatus::Present,
            content: Some(content.to_string()),
            size: content.len() as i64,
            mtime_ns: None,
            source: "explicit".to_string(),
            generation,
            committed_blob_name: None,
        };
        self.state.upsert_file(&record, None)?;
        self.state
            .set_meta("generation", Some(&generation.to_string()))
    }

    fn remove_file(&self, path: &str) -> ClientResult<()> {
        let normalized = self.normalize_path(path)?;
        let generation = self.state.current_generation()? + 1;
        self.state.mark_deleted_paths(&[normalized], generation)?;
        self.state
            .set_meta("generation", Some(&generation.to_string()))
    }

    /// 读取并哈希一批文件（多线程，借用扫描结果，不克隆）；读取失败或不合格的文件对应位置为 `None`。
    fn hash_files(&self, files: &[&ScannedFile]) -> Vec<Option<HashedFile>> {
        let hash_one = |file: &ScannedFile| -> Option<HashedFile> {
            // 扫描时已知大小：按它预留缓冲，省掉一次 fstat 与扩容（仍最多读 max_file_size+1 识别变大的文件）。
            let bytes = self
                .file_source
                .read_bytes_hint(&file.path, file.size)
                .ok()?;
            let blob_name = self.identity.calculate_bytes(&file.relative, &bytes).ok()?;
            // Python 读完后重新 stat，记录读取之后的 size/mtime。
            let metadata = std::fs::metadata(&file.path).ok()?;
            Some(HashedFile {
                blob_name,
                size: metadata.len() as i64,
                mtime_ns: mtime_ns(&metadata),
            })
        };
        let workers = hash_worker_count(files.len());
        if workers <= 1 {
            return files.iter().map(|file| hash_one(file)).collect();
        }
        let next = AtomicUsize::new(0);
        let mut results: Vec<Option<HashedFile>> = Vec::new();
        results.resize_with(files.len(), || None);
        let collected: Vec<Vec<(usize, Option<HashedFile>)>> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..workers)
                .map(|_| {
                    scope.spawn(|| {
                        let mut local = Vec::new();
                        loop {
                            let index = next.fetch_add(1, Ordering::Relaxed);
                            if index >= files.len() {
                                break;
                            }
                            local.push((index, hash_one(files[index])));
                        }
                        local
                    })
                })
                .collect();
            handles
                .into_iter()
                .map(|handle| handle.join().unwrap_or_default())
                .collect()
        });
        for (index, value) in collected.into_iter().flatten() {
            results[index] = value;
        }
        results
    }

    fn reconcile(&self) -> ClientResult<WorkspaceSnapshot> {
        self.reconcile_inner()?;
        self.state.load_snapshot()
    }

    /// 全量对账。内部只用紧凑行（见 `ReconcileRow`）与借用的扫描结果：
    /// 库里的行按 path 排序，用二分查找匹配扫描到的文件；「已知路径」用与行对齐的位图表示，
    /// 不再克隆 `ScannedFile`，也不再建立拥有路径字符串的集合。写入顺序、SQL 与最终内容与改动前相同。
    fn reconcile_inner(&self) -> ClientResult<()> {
        let generation = self.state.current_generation()? + 1;
        let rows = self.state.load_reconcile_rows()?;
        let explicit = self.state.load_explicit_present()?;
        let synced = self.synced_generation()?;
        let matcher = self.matcher();
        let mut scanned = self.file_source.iter_files(&self.root, &matcher);
        scanned.retain(|file| !self.state_files.contains(&file.path));

        let find_row = |relative: &str| {
            rows.binary_search_by(|row| row.path.as_str().cmp(relative))
                .ok()
        };
        let find_explicit = |relative: &str| {
            explicit
                .binary_search_by(|record| record.path.as_str().cmp(relative))
                .ok()
        };
        // 与 `rows` 对齐：该行对应的路径是否「已知」（扫描到且被保留/读回，或是未被扫描到的暂存记录）。
        let mut known = vec![false; rows.len()];
        let mut touched: Vec<usize> = Vec::new();
        let mut to_read: Vec<&ScannedFile> = Vec::new();
        let mut to_read_row: Vec<Option<usize>> = Vec::new();
        for (scan_index, file) in scanned.iter().enumerate() {
            let row_index = find_row(&file.relative);
            let row = row_index.map(|index| &rows[index]);
            if let (Some(index), Some(row)) = (row_index, row)
                && is_pending_removal_row(row, synced)
            {
                // `remove_file` 之后、提交之前：磁盘上仍存在的文件不能被读回。
                known[index] = true;
                continue;
            }
            let unchanged = row.is_some_and(|row| {
                row.source == SourceKind::Filesystem
                    && row.status == FileStatus::Present
                    && row.has_blob
                    && row.mtime_ns == Some(file.mtime_ns)
                    && row.size == file.size as i64
            });
            if unchanged {
                if let Some(index) = row_index {
                    known[index] = true;
                }
                touched.push(scan_index);
            } else {
                to_read.push(file);
                to_read_row.push(row_index);
            }
        }

        let hashed = self.hash_files(&to_read);
        // 读回的结果：`New` 是磁盘上的新内容，`Overlay` 是保留编辑器里的暂存内容（下标指向 `explicit`）。
        enum Outcome {
            New {
                read_index: usize,
                hashed: HashedFile,
            },
            Overlay(usize),
        }
        let mut outcomes: Vec<Outcome> = Vec::with_capacity(to_read.len());
        for (read_index, hashed) in hashed.into_iter().enumerate() {
            // 读取失败或不合格（超限、二进制、非 UTF-8）的文件视为不存在，后面会被标记删除；
            // Python 版在这里 `continue` 且保留旧记录，会让已变成二进制的文件继续按旧内容被索引。
            let Some(hashed) = hashed else { continue };
            if let Some(index) = to_read_row[read_index] {
                known[index] = true;
            }
            if let Some(explicit_index) = find_explicit(&to_read[read_index].relative)
                && explicit[explicit_index].blob_name.as_deref() != Some(hashed.blob_name.as_str())
            {
                // 编辑器里的未保存内容与磁盘不同：保留暂存内容。
                outcomes.push(Outcome::Overlay(explicit_index));
                continue;
            }
            outcomes.push(Outcome::New { read_index, hashed });
        }
        // 未被扫描到的暂存记录也要保留。
        let scanned_names: HashSet<&str> = if explicit.is_empty() {
            HashSet::new()
        } else {
            scanned.iter().map(|file| file.relative.as_str()).collect()
        };
        let unscanned_explicit: Vec<usize> = (0..explicit.len())
            .filter(|&index| !scanned_names.contains(explicit[index].path.as_str()))
            .collect();

        let writes = touched
            .iter()
            .map(|&scan_index| FileWrite::Touch(scanned[scan_index].relative.as_str()))
            .chain(outcomes.iter().map(|outcome| match outcome {
                Outcome::New { read_index, hashed } => FileWrite::Upsert(UpsertRef {
                    path: to_read[*read_index].relative.as_str(),
                    blob_name: Some(hashed.blob_name.as_str()),
                    status: FileStatus::Present,
                    content: None,
                    size: hashed.size,
                    mtime_ns: Some(hashed.mtime_ns),
                    source: "filesystem",
                }),
                Outcome::Overlay(index) => {
                    FileWrite::Upsert(UpsertRef::from_record(&explicit[*index]))
                }
            }))
            .chain(
                unscanned_explicit
                    .iter()
                    .map(|&index| FileWrite::Upsert(UpsertRef::from_record(&explicit[index]))),
            );
        self.state
            .apply_writes(writes, &[] as &[&str], generation)?;
        let missing_paths: Vec<&str> = rows
            .iter()
            .zip(&known)
            .filter(|(row, known)| {
                !**known
                    && !(row.source == SourceKind::Explicit && row.status == FileStatus::Present)
            })
            .map(|(row, _)| row.path.as_str())
            .collect();
        self.state.mark_missing_paths(&missing_paths, generation)
    }

    fn reconcile_paths(&self, changed_paths: &[PathBuf]) -> ClientResult<WorkspaceSnapshot> {
        self.reconcile_paths_inner(changed_paths)?;
        self.state.load_snapshot()
    }

    /// 只对账给定的路径，不返回快照：用 `path = ?` 与主键前缀范围读取受影响的记录，不读全表。
    fn reconcile_paths_inner(&self, changed_paths: &[PathBuf]) -> ClientResult<()> {
        self.reconcile_changes_inner(changed_paths, false)
    }

    /// 与 [`Core::reconcile_paths_inner`] 相同；`rescan` 为真（监听溢出）时不看路径，直接作废规则视图并全量对账。
    fn reconcile_changes_inner(&self, changed_paths: &[PathBuf], rescan: bool) -> ClientResult<()> {
        if rescan {
            self.refresh_matcher();
            return self.reconcile_inner();
        }
        let mut resolved_paths: BTreeSet<PathBuf> = BTreeSet::new();
        for path in changed_paths {
            let candidate = if path.is_absolute() {
                path.clone()
            } else {
                self.root.join(path)
            };
            resolved_paths.insert(resolve_path(&candidate));
        }
        if resolved_paths.is_empty() {
            return Ok(());
        }
        let is_rule_file = |path: &Path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name == ".gitignore" || name == ".oceignore")
        };
        if resolved_paths.iter().any(|path| is_rule_file(path)) {
            // 规则文件改写要重建缓存的忽略规则。
            self.refresh_matcher();
        }
        if resolved_paths
            .iter()
            .any(|path| is_rule_file(path) || path.is_dir())
        {
            // 规则文件或目录变更会影响整棵树，走全量 reconcile。
            return self.reconcile_inner();
        }

        let generation = self.state.current_generation()? + 1;
        let synced = self.synced_generation()?;
        let matcher = self.matcher();
        let mut records: Vec<FileRecord> = Vec::new();
        let mut deleted: BTreeSet<String> = BTreeSet::new();
        for source_path in &resolved_paths {
            let Ok(relative_path) = source_path.strip_prefix(&self.root) else {
                continue;
            };
            if self.state_files.contains(source_path) {
                continue;
            }
            let relative = as_posix(relative_path);
            let existing = self.state.load_record(&relative)?;
            // 受影响的已跟踪路径：路径本身加上它作为目录时的全部子路径。
            let mut tracked: Vec<(String, SourceKind)> = Vec::new();
            if let Some(record) = &existing {
                tracked.push((record.path.clone(), SourceKind::parse(&record.source)));
            }
            tracked.extend(
                self.state
                    .load_prefix_sources(relative.trim_end_matches('/'))?,
            );
            if existing
                .as_ref()
                .is_some_and(|record| is_pending_removal(record, synced))
            {
                continue;
            }
            if !source_path.is_file() || matcher.ignores(&relative, false) {
                deleted.extend(
                    tracked
                        .iter()
                        .filter(|(_, source)| *source != SourceKind::Explicit)
                        .map(|(path, _)| path.clone()),
                );
                continue;
            }
            let read_result = std::fs::metadata(source_path)
                .map_err(ClientError::from)
                .and_then(|metadata| {
                    if metadata.len() > self.file_source.max_file_size {
                        return Ok(None);
                    }
                    let bytes = self
                        .file_source
                        .read_bytes_hint(source_path, metadata.len())?;
                    let metadata = std::fs::metadata(source_path)?;
                    Ok(Some((bytes, metadata)))
                });
            let (bytes, metadata) = match read_result {
                Ok(Some(pair)) => pair,
                Ok(None) | Err(_) => {
                    deleted.extend(tracked.iter().map(|(path, _)| path.clone()));
                    continue;
                }
            };
            let blob_name = self.identity.calculate_bytes(&relative, &bytes)?;
            if let Some(existing) = existing
                && existing.source == "explicit"
                && existing.status == FileStatus::Present
                && existing.blob_name.as_deref() != Some(blob_name.as_str())
            {
                records.push(existing);
                continue;
            }
            records.push(FileRecord {
                path: relative.clone(),
                blob_name: Some(blob_name),
                status: FileStatus::Present,
                content: None,
                size: metadata.len() as i64,
                mtime_ns: Some(mtime_ns(&metadata)),
                source: "filesystem".to_string(),
                generation,
                committed_blob_name: None,
            });
            deleted.remove(&relative);
        }
        let deleted: Vec<String> = deleted.into_iter().collect();
        self.state
            .apply_file_changes(&records, &deleted, generation)
    }

    fn plan_sync(&self) -> ClientResult<UploadPlan> {
        let sets = self.state.plan_sets()?;
        Ok(UploadPlan {
            uploads: Vec::new(),
            delta: BlobDelta {
                checkpoint_id: self.state.get_meta("checkpoint_id")?,
                added_blobs: sets.added_blobs,
                deleted_blobs: sets.deleted_blobs,
            },
            skipped_paths: sets.skipped_paths,
        })
    }

    /// 上传后轮询 blob 就绪：退避间隔（起始 `ready_poll_initial`，上限 `ready_poll_max`），
    /// 总时长不超过 `ready_timeout`；blob-status 按 `max_find_missing` 分批查询。
    fn wait_ready(&self, names: &[String], checkpoint_id: Option<&str>) -> ClientResult<()> {
        if names.is_empty() {
            return Ok(());
        }
        let started = Instant::now();
        let mut delay = self.options.ready_poll_initial;
        let mut pending: BTreeSet<String> = names.iter().cloned().collect();
        loop {
            let list: Vec<String> = pending.iter().cloned().collect();
            let mut still_pending: BTreeSet<String> = BTreeSet::new();
            for chunk in list.chunks(self.options.max_find_missing) {
                let status = self.api.blob_status(chunk, checkpoint_id)?;
                if status.checkpoint_not_found {
                    return Err(ClientError::CheckpointResetRequired(
                        "server checkpoint no longer exists".into(),
                    ));
                }
                if !status.unknown_blob_names.is_empty() {
                    return Err(ClientError::Api {
                        status_code: 404,
                        detail: format!(
                            "unknown blobs: {}",
                            py_tuple_repr(&status.unknown_blob_names)
                        ),
                    });
                }
                still_pending.extend(status.nonindexed_blob_names);
            }
            pending = still_pending;
            if pending.is_empty() {
                return Ok(());
            }
            let elapsed = started.elapsed();
            if elapsed >= self.options.ready_timeout {
                let sorted: Vec<&String> = pending.iter().collect();
                return Err(ClientError::Timeout(format!(
                    "blobs did not become ready: {}",
                    py_list_repr(&sorted)
                )));
            }
            std::thread::sleep(delay.min(self.options.ready_timeout - elapsed));
            delay = (delay * 2).min(self.options.ready_poll_max);
        }
    }

    fn sync(&self) -> ClientResult<SyncResult> {
        let result = self.reconcile_inner().and_then(|()| self.sync_reconciled());
        release_idle_heap();
        result
    }

    fn sync_paths(&self, changed_paths: &[PathBuf]) -> ClientResult<SyncResult> {
        self.sync_changes(changed_paths, false)
    }

    /// 监听回调用：`rescan` 为真表示事件溢出，需全量重扫（与路径无关）。
    fn sync_changes(&self, changed_paths: &[PathBuf], rescan: bool) -> ClientResult<SyncResult> {
        let _guard = self.lock_ops();
        let result = self
            .reconcile_changes_inner(changed_paths, rescan)
            .and_then(|()| self.sync_reconciled());
        release_idle_heap();
        result
    }

    fn sync_reconciled(&self) -> ClientResult<SyncResult> {
        let plan = self.plan_sync()?;
        let payload = json!({
            "delta": {
                "checkpoint_id": plan.delta.checkpoint_id.clone().unwrap_or_default(),
                "added_blobs": plan.delta.added_blobs,
                "deleted_blobs": plan.delta.deleted_blobs,
            },
            "uploads": [],
        });
        // 新一轮同步是对之前失败尝试的持久化重试：当前清单是权威，从新计划重试是幂等的。
        self.state.supersede_pending()?;
        let operation_id = self.state.add_outbox("sync", &payload)?;
        let outcome = (|| -> ClientResult<SyncResult> {
            let result = self.upload_and_commit(&plan)?;
            self.state.update_outbox(operation_id, "complete", None)?;
            Ok(result)
        })();
        if let Err(error) = &outcome {
            // 记录失败本身不能掩盖原始错误。
            let _ = self
                .state
                .update_outbox(operation_id, "failed", Some(&error.to_string()));
        }
        outcome
    }

    /// 服务端是否已经没有这条 checkpoint 链（GC 或数据被重置）：用空名单的 blob-status 探测，
    /// 服务端对不存在/非法的 checkpoint 只置 `checkpoint_not_found`，不报错。
    fn checkpoint_missing(&self, checkpoint_id: &str) -> ClientResult<bool> {
        match self.api.blob_status(&[], Some(checkpoint_id)) {
            Ok(status) => Ok(status.checkpoint_not_found),
            Err(error) if error.status_code() == Some(404) => Ok(true),
            Err(error) => Err(error),
        }
    }

    fn upload_and_commit(&self, plan: &UploadPlan) -> ClientResult<SyncResult> {
        // 没有 checkpoint（首次同步或被清掉）时整体重建；有 checkpoint 但本轮没有任何变化时，
        // 也要确认服务端那条链还在，否则客户端会一直拿着失效的 token。
        let mut rebuild = plan.delta.checkpoint_id.is_none();
        if let Some(id) = plan.delta.checkpoint_id.as_deref()
            && plan.delta.added_blobs.is_empty()
            && plan.delta.deleted_blobs.is_empty()
            && self.checkpoint_missing(id)?
        {
            rebuild = true;
        }
        let mut uploaded: BTreeSet<String> = BTreeSet::new();
        let mut pushed = self.push_blobs(plan, rebuild)?;
        if let Pushed::ChainLost { uploaded: names } = pushed {
            // 增量 checkpoint 请求得到 404：服务端丢了这条链，对全部当前 blob 重新检查/上传/等就绪后重建。
            uploaded.extend(names);
            pushed = self.push_blobs(plan, true)?;
        }
        let Pushed::Done {
            uploaded: names,
            checkpoint_id,
        } = pushed
        else {
            return Err(ClientError::State("checkpoint rebuild failed".into()));
        };
        uploaded.extend(names);

        let deleted_set: BTreeSet<&str> = plan
            .delta
            .deleted_blobs
            .iter()
            .map(String::as_str)
            .collect();
        let deleted_paths = self.state.committed_deleted_paths(&deleted_set)?;
        let generation = self.state.current_generation()?;
        self.state
            .commit_sync(checkpoint_id.as_str(), &deleted_paths, generation)?;
        Ok(SyncResult {
            uploaded_blob_names: uploaded.into_iter().collect(),
            checkpoint_id: Some(checkpoint_id),
            added_blobs: plan.delta.added_blobs.clone(),
            deleted_blobs: plan.delta.deleted_blobs.clone(),
        })
    }

    /// 检查缺失 → 上传 → 等就绪 → 建/推进 checkpoint。`rebuild` 为真时对全部当前 blob 操作并新建链；
    /// 否则只处理增量，增量 checkpoint 请求得到 404 时返回 [`Pushed::ChainLost`]（由调用方改为重建）。
    fn push_blobs(&self, plan: &UploadPlan, rebuild: bool) -> ClientResult<Pushed> {
        // 全量重建时才需要完整的当前名单（已排序去重）；增量只处理计划里的 added。
        let current_names: Vec<String> = if rebuild {
            self.state.present_blob_names(true)?
        } else {
            Vec::new()
        };
        if rebuild && plan.delta.checkpoint_id.is_some() {
            // 旧链已失效：先丢掉本地 token，重建失败时下次同步也会走完整重建。
            self.state.set_meta("checkpoint_id", None)?;
        }
        let names_to_check: &[String] = if rebuild {
            &current_names
        } else {
            &plan.delta.added_blobs
        };
        let mut to_upload: BTreeSet<String> = BTreeSet::new();
        for chunk in names_to_check.chunks(self.options.max_find_missing) {
            let missing = self.api.find_missing(chunk)?;
            to_upload.extend(missing.unknown_blob_names);
            to_upload.extend(missing.nonindexed_blob_names);
        }

        let batches = self.plan_upload_batches(&to_upload, true)?;
        let mut uploaded: Vec<String> = self.upload_batches(&batches)?.into_iter().collect();
        let to_upload_sorted: Vec<String> = to_upload.iter().cloned().collect();
        self.wait_ready(&to_upload_sorted, None)?;

        // 增量推进已有链：先让本地 token 失效（持久化）再发请求。推进的结果可能不确定（响应超时 / 断开 / 解析失败）、
        // 或推进后补传 / 本地提交失败、进程崩溃：服务端已是新名单，本地若仍记着旧名单与旧 token，之后文件改回旧状态时
        // 差集为空、继续用旧 token，而服务端不看 token 版本，实际检索的是已推进的新名单。token 在这里清掉，
        // 由 `commit_sync` 在推进与补传全部成功后于同一事务里写入新 token；之前任何一步失败（含进程崩溃）token 都已为空，
        // 下次同步按全量名单重建链。清除失败（写锁 / 磁盘错误）直接返回错误、不发推进请求。
        let committed = if rebuild {
            self.api.checkpoint(None, &current_names, &[])?
        } else {
            match plan.delta.checkpoint_id.as_deref() {
                Some(id)
                    if !plan.delta.added_blobs.is_empty()
                        || !plan.delta.deleted_blobs.is_empty() =>
                {
                    // 推进已有链：等在途检索租约结束，推进期间新的租约排队（见 `ChainGate`）。
                    let _writer = self.chain_gate.write();
                    self.state.set_meta("checkpoint_id", None)?;
                    match self.api.checkpoint(
                        Some(id),
                        &plan.delta.added_blobs,
                        &plan.delta.deleted_blobs,
                    ) {
                        Ok(result) => result,
                        Err(error) if error.status_code() == Some(404) => {
                            return Ok(Pushed::ChainLost { uploaded });
                        }
                        Err(error) => return Err(error),
                    }
                }
                Some(id) => CheckpointResult {
                    new_checkpoint_id: id.to_string(),
                    ..CheckpointResult::default()
                },
                None => {
                    let names = self.state.present_blob_names(true)?;
                    self.api.checkpoint(None, &names, &[])?
                }
            }
        };
        // 链里登记了、服务端却没有（或没就绪）的成员（查缺之后、checkpoint 之前被服务端清理掉，或被重新登记却没嵌入成功）：
        // 补传本地还有的文件、等就绪，再发 checkpoint 重新核验，直到本次全部成员都就绪才算完成。
        let (checkpoint_id, repaired) = self.settle_checkpoint(committed, true)?;
        uploaded.extend(repaired);
        uploaded.sort_unstable();
        uploaded.dedup();
        Ok(Pushed::Done {
            uploaded,
            checkpoint_id,
        })
    }

    /// 处理 checkpoint 响应里的缺失成员（服务端没有、或状态不是 ready）并循环核验：补传本地还有记录的文件、等就绪，
    /// 再对同一条链发一次不带变更的 checkpoint 取下一批（响应只列前 5000 个，`missing_has_more` 表示还有），
    /// 直到响应里没有缺失成员且没有更多为止。本地已没有记录的名字跳过（下一次同步会按删除处理）；
    /// 但它们占满一页且还有更多时，把它们从链里删掉，保证分页向前推进。返回最终的 checkpoint 与补传过的名字。
    /// `gate`：每次推进是否取 `ChainGate` 写闸。超过 [`MAX_REPAIR_ROUNDS`] 轮仍不收敛时报错（调用方让本地 checkpoint 失效、下次重建）。
    fn settle_checkpoint(
        &self,
        first: CheckpointResult,
        gate: bool,
    ) -> ClientResult<(String, BTreeSet<String>)> {
        let mut repaired_all: BTreeSet<String> = BTreeSet::new();
        let mut current = first;
        // 子集链（不取写闸）按租约快照里的已提交名单建链：快照里应存在、当前状态库却已无法提供的成员不能当作可忽略。
        let strict_local = !gate;
        let mut rounds = 0;
        loop {
            // 先判断最新响应是否已完成，再判断轮数：最后一轮补完时不能误报不收敛。
            if current.missing_blob_names.is_empty() && !current.missing_has_more {
                return Ok((current.new_checkpoint_id, repaired_all));
            }
            if rounds >= MAX_REPAIR_ROUNDS {
                return Err(ClientError::State(
                    "checkpoint missing members did not converge".into(),
                ));
            }
            rounds += 1;
            let missing: BTreeSet<String> = current.missing_blob_names.iter().cloned().collect();
            let local = self.state.present_blob_entries(&missing)?;
            let unrepairable: Vec<String> = missing
                .iter()
                .filter(|n| !local.contains_key(n.as_str()))
                .cloned()
                .collect();
            let repairable = missing.len() - unrepairable.len();
            if strict_local && !unrepairable.is_empty() {
                return Err(ClientError::State(format!(
                    "subset checkpoint member {} is missing on the server and no longer available locally",
                    unrepairable[0]
                )));
            }
            if repairable == 0 && !current.missing_has_more {
                // 剩下的都是本地没有记录的名字：保持原有行为（跳过）。
                return Ok((current.new_checkpoint_id, repaired_all));
            }
            if repairable > 0 {
                let batches = self.plan_upload_batches(&missing, false)?;
                let repaired = self.upload_batches(&batches)?;
                let repaired_sorted: Vec<String> = repaired.iter().cloned().collect();
                self.wait_ready(&repaired_sorted, None)?;
                repaired_all.extend(repaired);
            }
            let deleted: &[String] = if repairable == 0 { &unrepairable } else { &[] };
            // 推进已有链期间等在途检索租约结束（见 `ChainGate`）；子集链在检索租约（读）内推进、不能再取写闸。
            let _writer = gate.then(|| self.chain_gate.write());
            current = self
                .api
                .checkpoint(Some(&current.new_checkpoint_id), &[], deleted)?;
        }
    }

    /// 按 Python 的规则把要上传的 blob 切批（≤max_upload_blobs 个、≤max_upload_bytes 字节），
    /// 体积用状态库里的 size（文本字节数）估算，切批阶段不读文件。`strict` 时本地没有记录的名字报错，
    /// 否则跳过。
    fn plan_upload_batches(
        &self,
        names: &BTreeSet<String>,
        strict: bool,
    ) -> ClientResult<Vec<Vec<UploadItem>>> {
        let mut entries = self.state.present_blob_entries(names)?;
        let mut batches: Vec<Vec<UploadItem>> = Vec::new();
        let mut batch: Vec<UploadItem> = Vec::new();
        let mut batch_bytes = 0usize;
        for name in names {
            let Some((path, size)) = entries.remove(name.as_str()) else {
                if !strict {
                    continue;
                }
                return Err(ClientError::BlobCompatibility(format!(
                    "missing local record for blob {name}"
                )));
            };
            let upload_bytes = path.len() + size.max(0) as usize;
            if !batch.is_empty()
                && (batch.len() >= self.options.max_upload_blobs
                    || batch_bytes + upload_bytes > self.options.max_upload_bytes)
            {
                batches.push(std::mem::take(&mut batch));
                batch_bytes = 0;
            }
            batch.push(UploadItem {
                name: name.clone(),
                path,
            });
            batch_bytes += upload_bytes;
        }
        if !batch.is_empty() {
            batches.push(batch);
        }
        Ok(batches)
    }

    /// 依次/并发上传各批次，返回服务端确认的 blob 名集合。
    /// 并发时任何一批失败就不再取新批次，等在途批次结束后返回编号最小的那个错误。
    fn upload_batches(&self, batches: &[Vec<UploadItem>]) -> ClientResult<BTreeSet<String>> {
        let mut uploaded: BTreeSet<String> = BTreeSet::new();
        let concurrency = self.options.upload_concurrency.max(1).min(batches.len());
        if concurrency <= 1 {
            for items in batches {
                uploaded.extend(self.upload_one_batch(items)?);
            }
            return Ok(uploaded);
        }
        let next = AtomicUsize::new(0);
        let failed = AtomicBool::new(false);
        let outcomes: Mutex<Vec<(usize, ClientResult<Vec<String>>)>> = Mutex::new(Vec::new());
        std::thread::scope(|scope| {
            for _ in 0..concurrency {
                scope.spawn(|| {
                    loop {
                        if failed.load(Ordering::SeqCst) {
                            break;
                        }
                        let index = next.fetch_add(1, Ordering::SeqCst);
                        if index >= batches.len() {
                            break;
                        }
                        let outcome = self.upload_one_batch(&batches[index]);
                        if outcome.is_err() {
                            failed.store(true, Ordering::SeqCst);
                        }
                        outcomes
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .push((index, outcome));
                    }
                });
            }
        });
        let mut outcomes = outcomes.into_inner().unwrap_or_else(|e| e.into_inner());
        outcomes.sort_by_key(|(index, _)| *index);
        for (_, outcome) in outcomes {
            uploaded.extend(outcome?);
        }
        Ok(uploaded)
    }

    fn upload_one_batch(&self, items: &[UploadItem]) -> ClientResult<Vec<String>> {
        let mut uploads: Vec<BlobUpload> = Vec::with_capacity(items.len());
        for item in items {
            // 优先用状态库里暂存的内容（explicit 记录，或 Python 版留下的内容），否则按需读文件。
            let content = match self.state.load_file_content(&item.path)? {
                Some(content) => content,
                None => self.file_source.read(&self.root.join(&item.path))?,
            };
            let actual = self.identity.calculate(&item.path, &content)?;
            if actual != item.name {
                return Err(ClientError::BlobCompatibility(format!(
                    "file changed during sync: {}",
                    item.path
                )));
            }
            uploads.push(BlobUpload {
                path: item.path.clone(),
                content,
                blob_name: item.name.clone(),
            });
        }
        // 批次所有权交给发送路径：它序列化完请求体后就释放文件原文，再去等 HTTP 响应。
        let result = self.api.batch_upload_owned(uploads)?;
        let expected: BTreeSet<&str> = items.iter().map(|item| item.name.as_str()).collect();
        let received: BTreeSet<&str> = result.blob_names.iter().map(String::as_str).collect();
        if received != expected {
            let received_list: Vec<&str> = received.iter().copied().collect();
            let expected_list: Vec<&str> = expected.iter().copied().collect();
            return Err(ClientError::BlobCompatibility(format!(
                "batch-upload returned {}; expected {}",
                py_list_repr(&received_list),
                py_list_repr(&expected_list),
            )));
        }
        Ok(received.into_iter().map(str::to_string).collect())
    }

    /// 检索前置条件：未同步（或本地有未提交的变更）时先同步。调用方持有操作锁。
    fn sync_if_unsynced(&self) -> ClientResult<()> {
        let synced = self.state.get_meta("synced_generation")?;
        let generation = self.state.get_meta("generation")?;
        // Python 只比较两个值是否相等，从未同步过的新工作区（两者都缺省）会被当作已同步；
        // 这里把「从未同步」也视为需要先同步。
        if synced.is_none() || synced != generation {
            self.sync()?;
        }
        Ok(())
    }

    /// 调用方持有操作锁：同步线程拿不到操作锁，不会有写方在等闸门，登记读者不会阻塞。
    fn retrieval_lease(core: &Arc<Self>, _scope: RetrievalScope) -> ClientResult<RetrievalLease> {
        core.sync_if_unsynced()?;
        // 与 `retrieve` 读取相同的 meta 与名单，保证两条路径发出的请求体逐字相同。
        let checkpoint_id = core.state.get_meta("checkpoint_id")?;
        let added_blobs = if checkpoint_id.is_none() {
            core.state.present_blob_names(false)?
        } else {
            Vec::new()
        };
        let generation = core.synced_generation()?;
        core.chain_gate.acquire_read();
        Ok(RetrievalLease {
            core: Arc::clone(core),
            checkpoint_id,
            added_blobs,
            generation,
        })
    }

    fn retrieve_after_lost(
        &self,
        query: &str,
        scope: RetrievalScope,
        lost_checkpoint_id: &str,
    ) -> ClientResult<RetrievalResult> {
        if self.state.get_meta("checkpoint_id")?.as_deref() != Some(lost_checkpoint_id) {
            return self.retrieve(query, scope);
        }
        self.state.set_meta("checkpoint_id", None)?;
        self.sync()?;
        self.retrieve_synced(query, true)
    }

    fn retrieve(&self, query: &str, _scope: RetrievalScope) -> ClientResult<RetrievalResult> {
        self.sync_if_unsynced()?;
        self.retrieve_synced(query, false)
    }

    /// 按当前 checkpoint（或名单）检索；`retried` 为假时 404 会清掉 token、重建后再试一次。
    fn retrieve_synced(&self, query: &str, mut retried: bool) -> ClientResult<RetrievalResult> {
        loop {
            // 只读 meta：已有 checkpoint 时检索请求不带名单，完全不需要读 `files` 表。
            let checkpoint_id = self.state.get_meta("checkpoint_id")?;
            let names: Vec<String> = if checkpoint_id.is_none() {
                self.state.present_blob_names(false)?
            } else {
                Vec::new()
            };
            let added: &[String] = &names;
            match self
                .api
                .retrieve(query, checkpoint_id.as_deref(), added, &[])
            {
                // 服务端不认这条 checkpoint（链被 GC 或数据被重置）：清掉本地 token，
                // 整体重建后只重试一次（Python 版会一直拿着失效 token 报错）。
                Err(error)
                    if !retried && checkpoint_id.is_some() && error.status_code() == Some(404) =>
                {
                    retried = true;
                    self.state.set_meta("checkpoint_id", None)?;
                    self.sync()?;
                }
                other => return other,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn sorted_difference_splits_added_and_deleted() {
        let (added, deleted) =
            sorted_difference(&names(&["a", "c", "e"]), &names(&["b", "c", "f"]));
        assert_eq!(added, names(&["b", "f"]));
        assert_eq!(deleted, names(&["a", "e"]));
        let (added, deleted) = sorted_difference(&[], &names(&["x"]));
        assert_eq!((added, deleted), (names(&["x"]), Vec::new()));
        let (added, deleted) = sorted_difference(&names(&["x", "y"]), &[]);
        assert_eq!((added, deleted), (Vec::new(), names(&["x", "y"])));
        let same = names(&["a", "b"]);
        assert_eq!(sorted_difference(&same, &same), (Vec::new(), Vec::new()));
    }

    #[test]
    fn subset_chain_normalizes_prefix_and_resets() {
        let mut chain = SubsetChain::new("/dtp_web/src/", false);
        assert_eq!(chain.prefix(), "dtp_web/src");
        assert!(chain.checkpoint_id().is_none() && chain.is_empty());
        chain.checkpoint_id = Some("c:1".into());
        chain.members = names(&["n"]);
        chain.base_checkpoint_id = Some("r:1".into());
        assert_eq!(chain.len(), 1);
        chain.reset();
        assert!(chain.checkpoint_id().is_none() && chain.is_empty());
        assert!(chain.base_checkpoint_id.is_none());
    }
}
