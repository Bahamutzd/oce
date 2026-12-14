//! 快速重开（S13，`--fast-reopen` / `OCE_MCP_FAST_REOPEN`）：重新打开已有索引的工作区时，
//! 首次全量对账完成前用状态库里上次提交、服务端确认仍存在的 checkpoint 先检索。
//!
//! 场景：第一阶段同步一次（状态库里有 checkpoint `cp-1`），离线新增一个文件，第二阶段新建 MCP server
//! 重新打开同一工作区；服务端 batch-upload 慢（1.5 s），后台增量同步要等它。
//! - 开关打开：首次检索不等同步，用 `cp-1` 检索并附带提示；同步完成后照常用新 checkpoint、无提示；
//! - 开关关闭：首次检索等同步完成，请求序列与改动前相同（没有额外的探测请求）；
//! - 回退：服务端已回收 `cp-1`、检索时才发现 404、或状态库里没有 checkpoint，都照常等同步。

mod common;

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::MockServer;
use oce_client::context::{ContextOptions, WorkspaceContext};
use oce_client::http::OceHttpClient;
use oce_client::identity::Sha256BlobIdentity;
use oce_client::indexer::{
    IgnoreMatcher, IndexerBackend, MatcherFactory, REOPEN_SYNCING_MESSAGE, RetrievalPayload,
    WaitStatus, WatchControl, WatchFactory,
};
use oce_client::mcp_server::{BackendFactory, OceMcpServer, ServerOptions, create_server};
use oce_client::runtime::{ClientRuntime, ClientSettings, InitialSync};
use oce_client::watcher::ChangeCallback;
use serde_json::{Value, json};

const UPLOAD_DELAY: Duration = Duration::from_millis(1500);

#[derive(Default)]
struct ServerState {
    known: BTreeSet<String>,
    next: u64,
    /// 已被回收的 checkpoint：blob-status 报 `checkpoint_not_found`，推进与检索都返回 404。
    gone: BTreeSet<String>,
    /// 只在检索时返回 404 的 checkpoint（探测时仍报存在）。
    retrieve_gone: BTreeSet<String>,
    upload_delay: Duration,
    log: Vec<String>,
}

struct Server {
    mock: MockServer,
    state: Arc<Mutex<ServerState>>,
}

impl Server {
    fn start() -> Self {
        let state: Arc<Mutex<ServerState>> = Arc::default();
        let shared = Arc::clone(&state);
        let mock = MockServer::start(move |request| {
            let body: Value = serde_json::from_str(&request.body).unwrap_or(Value::Null);
            let checkpoint = body["blobs"]["checkpoint_id"]
                .as_str()
                .unwrap_or_default()
                .to_string();
            let not_found = || {
                (
                    404,
                    json!({"detail": "checkpoint chain not found (server state lost)"}).to_string(),
                )
            };
            match request.path.as_str() {
                "/find-missing" => {
                    let mut st = shared.lock().unwrap();
                    st.log.push("find-missing".to_string());
                    let unknown: Vec<&Value> = body["mem_object_names"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .filter(|name| !st.known.contains(name.as_str().unwrap()))
                        .collect();
                    (
                        200,
                        json!({"unknown_memory_names": unknown, "nonindexed_blob_names": []})
                            .to_string(),
                    )
                }
                "/batch-upload" => {
                    let delay = {
                        let mut st = shared.lock().unwrap();
                        st.log.push("batch-upload".to_string());
                        st.upload_delay
                    };
                    std::thread::sleep(delay);
                    let names: Vec<String> = body["blobs"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|blob| {
                            Sha256BlobIdentity
                                .calculate(
                                    blob["path"].as_str().unwrap(),
                                    blob["content"].as_str().unwrap(),
                                )
                                .unwrap()
                        })
                        .collect();
                    shared.lock().unwrap().known.extend(names.iter().cloned());
                    (200, json!({"blob_names": names}).to_string())
                }
                "/agents/blob-status" => {
                    let mut st = shared.lock().unwrap();
                    let names = body["blobs"]["added_blobs"].as_array().unwrap();
                    st.log
                        .push(format!("blob-status:{checkpoint}:{}", names.len()));
                    let unknown: Vec<&Value> = names
                        .iter()
                        .filter(|name| !st.known.contains(name.as_str().unwrap()))
                        .collect();
                    let missing = !checkpoint.is_empty() && st.gone.contains(&checkpoint);
                    (
                        200,
                        json!({"unknown_blob_names": unknown, "nonindexed_blob_names": [],
                            "checkpoint_not_found": missing})
                        .to_string(),
                    )
                }
                "/checkpoint-blobs" => {
                    let mut st = shared.lock().unwrap();
                    st.log.push(format!("checkpoint:{checkpoint}"));
                    if !checkpoint.is_empty() && st.gone.contains(&checkpoint) {
                        return not_found();
                    }
                    st.next += 1;
                    (
                        200,
                        json!({"new_checkpoint_id": format!("cp-{}", st.next)}).to_string(),
                    )
                }
                "/agents/codebase-retrieval" => {
                    let mut st = shared.lock().unwrap();
                    st.log.push(format!("retrieve:{checkpoint}"));
                    if st.gone.contains(&checkpoint) || st.retrieve_gone.contains(&checkpoint) {
                        return not_found();
                    }
                    let answer = format!(
                        "{}@{checkpoint}",
                        body["information_request"].as_str().unwrap()
                    );
                    (200, json!({"formatted_retrieval": answer}).to_string())
                }
                _ => (404, "{}".to_string()),
            }
        });
        Self { mock, state }
    }

    fn with<T>(&self, update: impl FnOnce(&mut ServerState) -> T) -> T {
        update(&mut self.state.lock().unwrap())
    }

    fn take_log(&self) -> Vec<String> {
        std::mem::take(&mut self.state.lock().unwrap().log)
    }
}

struct NoWatch;

impl WatchControl for NoWatch {
    fn stop(&self) {}
    fn join(&mut self, _timeout: Option<Duration>) {}
}

struct AllowAll;

impl IgnoreMatcher for AllowAll {
    fn ignores(&self, _: &str, _: bool) -> bool {
        false
    }
}

struct Workspace {
    root: tempfile::TempDir,
    state: tempfile::TempDir,
}

impl Workspace {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        fs::write(root.path().join("a.py"), "print('a')\n").unwrap();
        Self {
            root,
            state: tempfile::tempdir().unwrap(),
        }
    }

    fn state_path(&self) -> std::path::PathBuf {
        self.state.path().join("state.sqlite3")
    }

    fn settings(&self, server: &Server) -> ClientSettings {
        ClientSettings {
            root: self.root.path().to_path_buf(),
            api_url: server.mock.url.clone(),
            api_key: "k".to_string(),
            state_path: Some(self.state_path()),
            runtime_patterns: Vec::new(),
            upload_concurrency: 1,
            http_timeout: Duration::from_secs(30),
        }
    }

    /// 第一阶段：同步一次（状态库里留下 `cp-1`），然后离线新增一个文件。
    fn index_then_modify_offline(&self, server: &Server) {
        let api = OceHttpClient::new(&server.mock.url, "k", Duration::from_secs(30));
        let options = ContextOptions {
            state_path: Some(self.state_path()),
            ..ContextOptions::default()
        };
        let mut context = WorkspaceContext::open(self.root.path(), Box::new(api), options).unwrap();
        let result = context.sync().unwrap();
        assert_eq!(result.checkpoint_id.as_deref(), Some("cp-1"));
        drop(context);
        fs::write(self.root.path().join("b.py"), "print('b')\n").unwrap();
        server.take_log();
    }

    /// 第二阶段：重新打开工作区的 MCP server（首次检索才启动索引）。
    fn reopen(&self, server: &Server, fast_reopen: bool) -> OceMcpServer {
        let factory: BackendFactory = Arc::new(|settings: &ClientSettings| IndexerBackend {
            runtime: Box::new(ClientRuntime::new(settings.clone())),
            watch_factory: Arc::new(|_: &Path, _: ChangeCallback, _: u64| {
                Ok(Box::new(NoWatch) as Box<dyn WatchControl>)
            }) as WatchFactory,
            matcher_factory: Arc::new(|_: &Path, _: &[String]| {
                Arc::new(AllowAll) as Arc<dyn IgnoreMatcher>
            }) as MatcherFactory,
        });
        let options = ServerOptions {
            initial_sync: InitialSync::Off,
            ready_timeout: Duration::from_secs(10),
            fast_reopen,
            ..ServerOptions::default()
        };
        create_server(&self.settings(server), options, factory).unwrap()
    }
}

fn retrieve(server: &OceMcpServer, query: &str) -> (RetrievalPayload, Duration) {
    let started = Instant::now();
    let payload = server.codebase_retrieval(query, None).unwrap();
    (payload, started.elapsed())
}

fn wait_ready(server: &OceMcpServer) {
    let indexer = server.indexers().values().next().unwrap();
    let status = indexer
        .wait_until_ready(Some(Duration::from_secs(10)))
        .unwrap();
    assert_eq!(status, WaitStatus::Ready, "{:?}", indexer.status());
}

fn position(log: &[String], entry: &str) -> usize {
    log.iter()
        .position(|item| item == entry)
        .unwrap_or_else(|| panic!("请求序列里没有 {entry}：{log:?}"))
}

#[test]
fn fast_reopen_answers_from_committed_checkpoint_while_syncing() {
    let server = Server::start();
    let workspace = Workspace::new();
    workspace.index_then_modify_offline(&server);
    server.with(|st| st.upload_delay = UPLOAD_DELAY);

    let mcp = workspace.reopen(&server, true);
    let (first, elapsed) = retrieve(&mcp, "q1");
    assert_eq!(first.status, "ready", "{first:?}");
    assert_eq!(first.formatted_retrieval.as_deref(), Some("q1@cp-1"));
    assert_eq!(first.message.as_deref(), Some(REOPEN_SYNCING_MESSAGE));
    assert!(elapsed < UPLOAD_DELAY, "首次检索等了后台同步：{elapsed:?}");
    // 序列化后 message 排在 elapsed_ms 之后（只多一个字段，已有字段不变）。
    let text = serde_json::to_string(&first).unwrap();
    assert!(
        text.ends_with(&format!("\"message\":\"{REOPEN_SYNCING_MESSAGE}\"}}")),
        "{text}"
    );

    wait_ready(&mcp);
    let (second, _) = retrieve(&mcp, "q2");
    assert_eq!(second.formatted_retrieval.as_deref(), Some("q2@cp-2"));
    assert_eq!(second.message, None);
    mcp.shutdown();

    let log = server.take_log();
    // 先探测（空名单 blob-status），检索在推进链之前就已发出。
    assert_eq!(log[0], "blob-status:cp-1:0", "{log:?}");
    assert!(position(&log, "retrieve:cp-1") < position(&log, "checkpoint:cp-1"));
}

#[test]
fn switch_off_waits_for_sync_with_unchanged_request_sequence() {
    let server = Server::start();
    let workspace = Workspace::new();
    workspace.index_then_modify_offline(&server);
    server.with(|st| st.upload_delay = UPLOAD_DELAY);

    let mcp = workspace.reopen(&server, false);
    let (first, elapsed) = retrieve(&mcp, "q1");
    assert_eq!(first.status, "ready", "{first:?}");
    assert_eq!(first.formatted_retrieval.as_deref(), Some("q1@cp-2"));
    assert_eq!(first.message, None);
    assert!(elapsed >= UPLOAD_DELAY, "首次检索没有等同步：{elapsed:?}");
    mcp.shutdown();

    // 增量同步（查缺失 → 上传 → 等就绪 → 推进链）后检索，没有额外的探测请求。
    assert_eq!(
        server.take_log(),
        vec![
            "find-missing",
            "batch-upload",
            "blob-status::1",
            "checkpoint:cp-1",
            "retrieve:cp-2",
        ]
    );
}

#[test]
fn fast_reopen_falls_back_when_server_collected_the_checkpoint() {
    let server = Server::start();
    let workspace = Workspace::new();
    workspace.index_then_modify_offline(&server);
    server.with(|st| {
        st.upload_delay = UPLOAD_DELAY;
        st.gone.insert("cp-1".to_string());
    });

    let mcp = workspace.reopen(&server, true);
    let (first, elapsed) = retrieve(&mcp, "q1");
    assert_eq!(first.formatted_retrieval.as_deref(), Some("q1@cp-2"));
    assert_eq!(first.message, None);
    assert!(elapsed >= UPLOAD_DELAY);
    mcp.shutdown();

    let log = server.take_log();
    assert_eq!(log[0], "blob-status:cp-1:0", "{log:?}");
    assert!(!log.contains(&"retrieve:cp-1".to_string()), "{log:?}");
}

#[test]
fn fast_reopen_falls_back_when_retrieval_finds_the_chain_lost() {
    let server = Server::start();
    let workspace = Workspace::new();
    workspace.index_then_modify_offline(&server);
    server.with(|st| {
        st.upload_delay = UPLOAD_DELAY;
        st.retrieve_gone.insert("cp-1".to_string());
    });

    let mcp = workspace.reopen(&server, true);
    let (first, elapsed) = retrieve(&mcp, "q1");
    assert_eq!(first.formatted_retrieval.as_deref(), Some("q1@cp-2"));
    assert_eq!(first.message, None);
    assert!(elapsed >= UPLOAD_DELAY);
    mcp.shutdown();

    let log = server.take_log();
    assert!(position(&log, "retrieve:cp-1") < position(&log, "retrieve:cp-2"));
}

#[test]
fn fast_reopen_without_committed_checkpoint_behaves_like_first_index() {
    let server = Server::start();
    let workspace = Workspace::new();
    let mcp = workspace.reopen(&server, true);
    let (first, _) = retrieve(&mcp, "q1");
    assert_eq!(first.formatted_retrieval.as_deref(), Some("q1@cp-1"));
    assert_eq!(first.message, None);
    mcp.shutdown();
    // 状态库里没有 checkpoint：不发探测请求，直接首次建索引。
    let log = server.take_log();
    assert_eq!(log[0], "find-missing", "{log:?}");
}
