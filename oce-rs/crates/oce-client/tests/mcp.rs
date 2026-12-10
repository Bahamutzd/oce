//! 移植 Python `tests/test_mcp.py`，并加入协议级黄金样本测试。
//!
//! 运行时、文件监听、忽略规则都用替身，测试不会走到 client-core 的实现。
//! 黄金样本取自 Python 版 `oce-client-mcp`（mcp 1.30.0 / FastMCP）的真实 stdio 输出。

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use clap::Parser;
use oce_client::error::{ClientError, ClientResult};
use oce_client::indexer::{
    IgnoreMatcher, IndexerBackend, IndexerRuntime, MatcherFactory, WaitStatus, WatchControl,
    WatchFactory, resolve_path,
};
use oce_client::mcp_server::{
    BackendFactory, McpArgs, OceMcpServer, ServerOptions, TOOL_DESCRIPTION, create_server,
    forbidden_workspace_reason, is_within_root, normcase, overrides_from_args, path_key,
    refuse_workspace, serve_transport, server_options, state_file_name, state_path,
    tool_definition, tool_definition_for,
};
use oce_client::models::RetrievalResult;
use oce_client::runtime::{ClientSettings, InitialSync, McpConfiguration, McpOverrides};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

type Calls = Arc<Mutex<Vec<String>>>;
type SeenStates = Arc<Mutex<Vec<(PathBuf, Option<PathBuf>)>>>;

fn count(calls: &Calls, item: &str) -> usize {
    calls.lock().unwrap().iter().filter(|c| *c == item).count()
}

/// 可手动放行的闸门（Python 的 `threading.Event`）。
#[derive(Clone, Default)]
struct Gate(Arc<(Mutex<bool>, Condvar)>);

impl Gate {
    fn set(&self) {
        *self.0.0.lock().unwrap() = true;
        self.0.1.notify_all();
    }

    fn is_set(&self) -> bool {
        *self.0.0.lock().unwrap()
    }

    fn wait(&self, timeout: Duration) {
        let (lock, cond) = &*self.0;
        let guard = lock.lock().unwrap();
        let _ = cond
            .wait_timeout_while(guard, timeout, |open| !*open)
            .unwrap();
    }
}

struct FakeRuntime {
    root: PathBuf,
    calls: Calls,
    sync_gate: Option<Gate>,
    /// 卡在闸门里的最长时间。
    gate_wait: Duration,
    /// 第一次 `sync_paths` 失败（Python `FailingOnceContext`）。
    fail_sync_paths_once: bool,
    failed: bool,
    /// 每次 `sync` 都失败，用于 blocking 初始同步的失败路径。
    fail_sync: Option<String>,
}

impl FakeRuntime {
    fn log(&self, entry: String) {
        self.calls.lock().unwrap().push(entry);
    }
}

impl IndexerRuntime for FakeRuntime {
    fn sync(&mut self) -> ClientResult<()> {
        self.log(format!("context:{}", self.root.display()));
        self.log("sync".to_string());
        if let Some(gate) = &self.sync_gate {
            gate.wait(self.gate_wait);
        }
        match &self.fail_sync {
            Some(message) => Err(ClientError::Transport(message.clone())),
            None => Ok(()),
        }
    }

    fn sync_paths(&mut self, paths: &HashSet<PathBuf>) -> ClientResult<()> {
        self.log(format!("context:{}", self.root.display()));
        self.log(format!("sync_paths:{}", paths.len()));
        if self.fail_sync_paths_once && !self.failed {
            self.failed = true;
            return Err(ClientError::Transport(
                "incremental sync failed".to_string(),
            ));
        }
        Ok(())
    }

    fn retrieve(&mut self, query: &str) -> ClientResult<RetrievalResult> {
        self.log(format!("context:{}", self.root.display()));
        self.log(format!("retrieve:{query}"));
        Ok(RetrievalResult {
            formatted_retrieval: "retrieved context".to_string(),
            elapsed_ms: 7,
        })
    }

    fn close(&mut self) {
        self.log(format!("close:{}", self.root.display()));
    }
}

struct NoopWatch;

/// 监听回调被卡住的监听器：`gate` 放行前一直「未结束」，`join` 像真实实现一样最多等给定时长。
struct BlockedWatch {
    gate: Gate,
}

impl WatchControl for BlockedWatch {
    fn stop(&self) {}

    fn join(&mut self, timeout: Option<Duration>) {
        if let Some(limit) = timeout {
            self.gate.wait(limit);
        }
    }

    fn is_finished(&self) -> bool {
        self.gate.is_set()
    }
}

impl WatchControl for NoopWatch {
    fn stop(&self) {}
    fn join(&mut self, _timeout: Option<Duration>) {}
}

struct StubMatcher {
    ignored: Vec<String>,
}

impl IgnoreMatcher for StubMatcher {
    fn ignores(&self, path: &str, _is_dir: bool) -> bool {
        self.ignored.iter().any(|p| p == path)
    }
}

#[derive(Clone, Default)]
struct Fixture {
    calls: Calls,
    gate: Option<Gate>,
    /// 闸门最长等待；`None` 为 5 秒。
    gate_wait: Option<Duration>,
    fail_sync_paths_once: bool,
    fail_sync: Option<String>,
    ignored: Vec<String>,
    /// 名为 `a` 的工作区的监听器被卡住，直到该闸门放行。
    blocked_watch_a: Option<Gate>,
    matcher_builds: Arc<AtomicUsize>,
}

impl Fixture {
    fn factory(&self) -> BackendFactory {
        let fixture = self.clone();
        Arc::new(move |settings: &ClientSettings| {
            let blocked = fixture.blocked_watch_a.clone();
            let watch_factory: WatchFactory = Arc::new(move |root, _, _| {
                let is_a = root.file_name().is_some_and(|name| name == "a");
                Ok(match &blocked {
                    Some(gate) if is_a => Box::new(BlockedWatch { gate: gate.clone() }),
                    _ => Box::new(NoopWatch) as Box<dyn WatchControl>,
                })
            });
            let ignored = fixture.ignored.clone();
            let builds = Arc::clone(&fixture.matcher_builds);
            let matcher_factory: MatcherFactory = Arc::new(move |_, _| {
                builds.fetch_add(1, Ordering::SeqCst);
                Arc::new(StubMatcher {
                    ignored: ignored.clone(),
                }) as Arc<dyn IgnoreMatcher>
            });
            IndexerBackend {
                runtime: Box::new(FakeRuntime {
                    root: settings.root.clone(),
                    calls: Arc::clone(&fixture.calls),
                    sync_gate: fixture.gate.clone(),
                    gate_wait: fixture.gate_wait.unwrap_or(Duration::from_secs(5)),
                    fail_sync_paths_once: fixture.fail_sync_paths_once,
                    failed: false,
                    fail_sync: fixture.fail_sync.clone(),
                }),
                watch_factory,
                matcher_factory,
            }
        })
    }
}

fn settings(root: &Path) -> ClientSettings {
    ClientSettings {
        root: root.to_path_buf(),
        api_url: "http://oce.test".to_string(),
        api_key: "test-key".to_string(),
        state_path: None,
        runtime_patterns: Vec::new(),
        upload_concurrency: 4,
        http_timeout: Duration::from_secs(300),
    }
}

fn options(ready_timeout: Duration) -> ServerOptions {
    ServerOptions {
        initial_sync: InitialSync::Off,
        ready_timeout,
        ..ServerOptions::default()
    }
}

fn server_for(root: &Path, fixture: &Fixture, ready_timeout: Duration) -> OceMcpServer {
    create_server(&settings(root), options(ready_timeout), fixture.factory()).unwrap()
}

fn resolved(path: &Path) -> PathBuf {
    resolve_path(path)
}

// ---------------------------------------------------------------------------------------------
// 移植：test_mcp.py 的核心用例
// ---------------------------------------------------------------------------------------------

#[test]
fn mcp_exposes_only_codebase_retrieval_and_indexes_in_background() {
    let tmp = tempfile::tempdir().unwrap();
    let fixture = Fixture::default();
    let server = server_for(tmp.path(), &fixture, Duration::from_secs(1));
    let root = resolved(tmp.path());

    let tool = tool_definition();
    assert_eq!(tool.name, "codebase-retrieval");
    let schema = Value::Object((*tool.input_schema).clone());
    assert_eq!(schema["required"], json!(["information_request"]));
    assert_eq!(
        schema["properties"]["information_request"]["description"],
        "A description of the information you need."
    );
    assert!(
        schema["properties"]["workspace_folder"]["description"]
            .as_str()
            .unwrap()
            .starts_with("Path to the workspace folder")
    );

    let payload = server.codebase_retrieval("find x", None).unwrap();
    assert_eq!(
        serde_json::to_value(&payload).unwrap(),
        json!({
            "status": "ready",
            "workspace_folder": root.display().to_string(),
            "formatted_retrieval": "retrieved context",
            "elapsed_ms": 7
        })
    );
    {
        let calls = fixture.calls.lock().unwrap();
        assert_eq!(
            calls[..2],
            [format!("context:{}", root.display()), "sync".to_string()]
        );
        assert_eq!(
            calls[calls.len() - 2..],
            [
                format!("context:{}", root.display()),
                "retrieve:find x".to_string()
            ]
        );
    }

    let indexer = &server.indexers()[&root];
    indexer.notify_changes(HashSet::from([tmp.path().join("changed.py")]));
    assert_eq!(
        indexer
            .wait_until_ready(Some(Duration::from_secs(1)))
            .unwrap(),
        WaitStatus::Ready
    );
    assert_eq!(count(&fixture.calls, "sync_paths:1"), 1);
    assert_eq!(count(&fixture.calls, "sync"), 1);
    server.shutdown();
}

#[test]
fn mcp_returns_indexing_when_initial_sync_exceeds_timeout() {
    let tmp = tempfile::tempdir().unwrap();
    let gate = Gate::default();
    let fixture = Fixture {
        gate: Some(gate.clone()),
        ..Fixture::default()
    };
    let server = server_for(tmp.path(), &fixture, Duration::from_millis(10));
    let root = resolved(tmp.path());

    let payload = server.codebase_retrieval("find x", None).unwrap();
    assert_eq!(payload.status, "indexing");
    assert!(payload.formatted_retrieval.is_none());
    assert_eq!(
        payload.message.as_deref(),
        Some("Workspace indexing is still in progress; retry shortly.")
    );
    gate.set();
    assert_eq!(
        server.indexers()[&root]
            .wait_until_ready(Some(Duration::from_secs(5)))
            .unwrap(),
        WaitStatus::Ready
    );
    // 放行后再检索：超时仍是 10ms，但已就绪，无需再等。
    let payload = server.codebase_retrieval("find x", None).unwrap();
    assert_eq!(payload.status, "ready");
    gate.set();
    server.shutdown();
}

#[test]
fn mcp_recovers_with_full_sync_after_incremental_failure() {
    let tmp = tempfile::tempdir().unwrap();
    let fixture = Fixture {
        fail_sync_paths_once: true,
        ..Fixture::default()
    };
    let server = server_for(tmp.path(), &fixture, Duration::from_secs(1));
    let root = resolved(tmp.path());

    let first = server.codebase_retrieval("find x", None).unwrap();
    assert_eq!(first.status, "ready");

    let indexer = &server.indexers()[&root];
    indexer.notify_changes(HashSet::from([tmp.path().join("first.py")]));
    assert_eq!(
        indexer
            .wait_until_ready(Some(Duration::from_secs(1)))
            .unwrap(),
        WaitStatus::Error
    );
    assert_eq!(indexer.status().status, "error");
    assert_eq!(
        indexer.status().error.as_deref(),
        Some("incremental sync failed")
    );

    indexer.notify_changes(HashSet::from([tmp.path().join("second.py")]));
    assert_eq!(
        indexer
            .wait_until_ready(Some(Duration::from_secs(1)))
            .unwrap(),
        WaitStatus::Ready
    );
    assert_eq!(count(&fixture.calls, "sync"), 2);
    assert_eq!(count(&fixture.calls, "sync_paths:1"), 1);
    server.shutdown();
}

#[test]
fn mcp_does_not_queue_ignored_file_changes() {
    let tmp = tempfile::tempdir().unwrap();
    let fixture = Fixture {
        ignored: vec!["ignored.py".to_string()],
        ..Fixture::default()
    };
    let server = server_for(tmp.path(), &fixture, Duration::from_secs(1));
    let root = resolved(tmp.path());

    assert_eq!(
        server.codebase_retrieval("find x", None).unwrap().status,
        "ready"
    );
    let indexer = &server.indexers()[&root];
    let before = indexer.status().requested_generation;
    indexer.notify_changes(HashSet::from([tmp.path().join("ignored.py")]));
    assert_eq!(indexer.status().requested_generation, before);
    let calls = fixture.calls.lock().unwrap();
    assert!(!calls.iter().any(|c| c.starts_with("sync_paths:")));
    drop(calls);
    server.shutdown();
}

#[test]
fn mcp_ignores_changes_outside_workspace() {
    let tmp = tempfile::tempdir().unwrap();
    let other = tempfile::tempdir().unwrap();
    let fixture = Fixture::default();
    let server = server_for(tmp.path(), &fixture, Duration::from_secs(1));
    let root = resolved(tmp.path());
    assert_eq!(
        server.codebase_retrieval("find x", None).unwrap().status,
        "ready"
    );
    let indexer = &server.indexers()[&root];
    let before = indexer.status().requested_generation;
    indexer.notify_changes(HashSet::from([other.path().join("a.py")]));
    assert_eq!(indexer.status().requested_generation, before);
    server.shutdown();
}

#[test]
fn rule_file_change_invalidates_matcher_and_forces_full_resync() {
    let tmp = tempfile::tempdir().unwrap();
    let fixture = Fixture::default();
    let server = server_for(tmp.path(), &fixture, Duration::from_secs(1));
    let root = resolved(tmp.path());
    assert_eq!(
        server.codebase_retrieval("find x", None).unwrap().status,
        "ready"
    );
    let indexer = &server.indexers()[&root];

    // 普通文件变更：只构造一次匹配器（缓存），走增量。
    indexer.notify_changes(HashSet::from([tmp.path().join("a.py")]));
    assert_eq!(
        indexer
            .wait_until_ready(Some(Duration::from_secs(1)))
            .unwrap(),
        WaitStatus::Ready
    );
    indexer.notify_changes(HashSet::from([tmp.path().join("b.py")]));
    assert_eq!(
        indexer
            .wait_until_ready(Some(Duration::from_secs(1)))
            .unwrap(),
        WaitStatus::Ready
    );
    assert_eq!(fixture.matcher_builds.load(Ordering::SeqCst), 1);
    assert_eq!(count(&fixture.calls, "sync_paths:1"), 2);
    assert_eq!(count(&fixture.calls, "sync"), 1);

    // 规则文件变更：全量重扫，且缓存作废（下一次变更重建匹配器）。
    indexer.notify_changes(HashSet::from([tmp.path().join(".gitignore")]));
    assert_eq!(
        indexer
            .wait_until_ready(Some(Duration::from_secs(1)))
            .unwrap(),
        WaitStatus::Ready
    );
    assert_eq!(count(&fixture.calls, "sync"), 2);
    assert_eq!(count(&fixture.calls, "sync_paths:1"), 2);
    indexer.notify_changes(HashSet::from([tmp.path().join("c.py")]));
    assert_eq!(
        indexer
            .wait_until_ready(Some(Duration::from_secs(1)))
            .unwrap(),
        WaitStatus::Ready
    );
    assert_eq!(fixture.matcher_builds.load(Ordering::SeqCst), 2);
    server.shutdown();
}

#[test]
fn mcp_enforces_configured_workspace_allowlist() {
    let tmp = tempfile::tempdir().unwrap();
    let workspace = tmp.path().join("workspace");
    let outside = tmp.path().join("outside");
    std::fs::create_dir_all(&workspace).unwrap();
    std::fs::create_dir_all(&outside).unwrap();
    let fixture = Fixture::default();
    let mut opts = options(Duration::from_secs(1));
    opts.workspace_roots = Some(vec![tmp.path().to_path_buf(), workspace.clone()]);
    let server = create_server(&settings(tmp.path()), opts, fixture.factory()).unwrap();

    let err = server.codebase_retrieval("find x", None).unwrap_err();
    assert!(err.contains("workspace_folder is required"), "{err}");
    let err = server
        .codebase_retrieval("find x", Some(outside.to_str().unwrap()))
        .unwrap_err();
    assert!(err.contains("workspace_folder is not configured"), "{err}");
    assert!(err.contains("allowed: "), "{err}");
    let err = server.codebase_retrieval("find x", Some("  ")).unwrap_err();
    assert_eq!(err, "workspace_folder must not be empty");
    let err = server.codebase_retrieval("  ", None).unwrap_err();
    assert_eq!(err, "information_request must not be empty");

    let payload = server
        .codebase_retrieval("find x", Some(workspace.to_str().unwrap()))
        .unwrap();
    assert_eq!(payload.status, "ready");
    assert_eq!(
        payload.workspace_folder,
        resolved(&workspace).display().to_string()
    );
    server.shutdown();
}

#[test]
fn workspace_must_be_a_directory_and_duplicates_collapse() {
    let tmp = tempfile::tempdir().unwrap();
    let missing = tmp.path().join("missing");
    let mut opts = options(Duration::from_secs(1));
    opts.workspace_roots = Some(vec![missing.clone()]);
    let err = create_server(&settings(tmp.path()), opts, Fixture::default().factory())
        .err()
        .unwrap();
    assert_eq!(
        err.to_string(),
        format!(
            "workspace is not a directory: {}",
            resolved(&missing).display()
        )
    );

    let mut opts = options(Duration::from_secs(1));
    opts.workspace_roots = Some(vec![tmp.path().to_path_buf(), tmp.path().join(".")]);
    let server = create_server(&settings(tmp.path()), opts, Fixture::default().factory()).unwrap();
    assert_eq!(server.roots().len(), 1);
    // 单工作区时 workspace_folder 可省略。
    assert_eq!(
        server.codebase_retrieval("x", None).unwrap().status,
        "ready"
    );
    server.shutdown();
}

// ---------------------------------------------------------------------------------------------
// lifespan：initial_sync 三种模式与退出时停止
// ---------------------------------------------------------------------------------------------

#[test]
fn initial_sync_off_does_not_start_indexers() {
    let tmp = tempfile::tempdir().unwrap();
    let fixture = Fixture::default();
    let server = server_for(tmp.path(), &fixture, Duration::from_secs(1));
    server.startup().unwrap();
    assert!(fixture.calls.lock().unwrap().is_empty());
    server.shutdown();
    // 未启动的索引器在 stop 时只关闭运行时。
    assert_eq!(
        count(
            &fixture.calls,
            &format!("close:{}", resolved(tmp.path()).display())
        ),
        1
    );
}

#[test]
fn initial_sync_background_starts_without_waiting() {
    let tmp = tempfile::tempdir().unwrap();
    let gate = Gate::default();
    let fixture = Fixture {
        gate: Some(gate.clone()),
        ..Fixture::default()
    };
    let mut opts = options(Duration::from_secs(1));
    opts.initial_sync = InitialSync::Background;
    let server = create_server(&settings(tmp.path()), opts, fixture.factory()).unwrap();
    // 同步卡在闸门上，startup 仍然立即返回。
    server.startup().unwrap();
    let root = resolved(tmp.path());
    assert_eq!(server.indexers()[&root].status().status, "indexing");
    gate.set();
    assert_eq!(
        server.indexers()[&root]
            .wait_until_ready(Some(Duration::from_secs(5)))
            .unwrap(),
        WaitStatus::Ready
    );
    server.shutdown();
    assert_eq!(
        count(&fixture.calls, &format!("close:{}", root.display())),
        1
    );
}

#[test]
fn initial_sync_blocking_waits_for_every_workspace() {
    let tmp = tempfile::tempdir().unwrap();
    let a = tmp.path().join("a");
    let b = tmp.path().join("b");
    std::fs::create_dir_all(&a).unwrap();
    std::fs::create_dir_all(&b).unwrap();
    let fixture = Fixture::default();
    let mut opts = options(Duration::from_secs(1));
    opts.initial_sync = InitialSync::Blocking;
    opts.workspace_roots = Some(vec![a.clone(), b.clone()]);
    let server = create_server(&settings(tmp.path()), opts, fixture.factory()).unwrap();
    server.startup().unwrap();
    for root in server.roots() {
        assert_eq!(server.indexers()[root].status().status, "ready");
    }
    server.shutdown();
}

#[test]
fn initial_sync_blocking_failure_is_a_configuration_error() {
    let tmp = tempfile::tempdir().unwrap();
    let fixture = Fixture {
        fail_sync: Some("boom".to_string()),
        ..Fixture::default()
    };
    let mut opts = options(Duration::from_secs(1));
    opts.initial_sync = InitialSync::Blocking;
    let server = create_server(&settings(tmp.path()), opts, fixture.factory()).unwrap();
    let err = server.startup().unwrap_err();
    assert!(matches!(err, ClientError::Configuration(_)));
    assert_eq!(
        err.to_string(),
        "initial workspace synchronization failed: boom"
    );
    server.shutdown();
}

#[test]
fn error_status_retries_full_sync_on_next_retrieve() {
    let tmp = tempfile::tempdir().unwrap();
    let fixture = Fixture {
        fail_sync: Some("offline".to_string()),
        ..Fixture::default()
    };
    let server = server_for(tmp.path(), &fixture, Duration::from_secs(1));
    let payload = server.codebase_retrieval("find x", None).unwrap();
    assert_eq!(payload.status, "error");
    assert_eq!(payload.error.as_deref(), Some("offline"));
    // 再次检索会重新请求全量同步。首次检索里 wait_until_ready 可能因竞态多重试一次
    // （Python 版同样如此），所以只断言次数增加。
    let before = count(&fixture.calls, "sync");
    let payload = server.codebase_retrieval("find x", None).unwrap();
    assert_eq!(payload.status, "error");
    assert!(count(&fixture.calls, "sync") > before);
    server.shutdown();
}

// ---------------------------------------------------------------------------------------------
// 状态文件名与配置
// ---------------------------------------------------------------------------------------------

#[test]
fn state_dir_gives_each_workspace_a_hashed_state_file() {
    // 值由 Python `_state_path` 计算：sha256(normcase(str(root)))[:16]
    assert_eq!(
        state_file_name("/oce-test-nonexistent/Work Space", false),
        "a121e5097dc76c88.sqlite3"
    );
    // Windows：normcase 转小写并把 / 换成 \
    assert_eq!(normcase("C:/Users/Me/Proj", true), "c:\\users\\me\\proj");
    assert_eq!(
        state_file_name("C:/Users/Me/Proj", true),
        "c798652c0c5c2beb.sqlite3"
    );
    assert_eq!(
        state_file_name("C:\\Users\\Me\\Proj", true),
        "c798652c0c5c2beb.sqlite3"
    );

    let dir = tempfile::tempdir().unwrap();
    let path = state_path(dir.path(), Path::new("/oce-test-nonexistent/Work Space"));
    if cfg!(not(windows)) {
        assert_eq!(path, resolved(dir.path()).join("a121e5097dc76c88.sqlite3"));
    }
}

#[test]
fn state_paths_follow_state_dir_then_primary_settings() {
    let tmp = tempfile::tempdir().unwrap();
    let a = tmp.path().join("a");
    let b = tmp.path().join("b");
    std::fs::create_dir_all(&a).unwrap();
    std::fs::create_dir_all(&b).unwrap();
    let seen: SeenStates = Arc::default();
    let record = {
        let seen = Arc::clone(&seen);
        let fixture = Fixture::default();
        let inner = fixture.factory();
        let factory: BackendFactory = Arc::new(move |s: &ClientSettings| {
            seen.lock()
                .unwrap()
                .push((s.root.clone(), s.state_path.clone()));
            inner(s)
        });
        factory
    };

    // 无 state_dir：只有与 settings.root 相同的工作区沿用 settings.state_path，其它为 None。
    let mut base = settings(&a);
    base.state_path = Some(tmp.path().join("one.sqlite3"));
    let mut opts = options(Duration::from_secs(1));
    opts.workspace_roots = Some(vec![a.clone(), b.clone()]);
    create_server(&base, opts, Arc::clone(&record)).unwrap();
    {
        let mut seen = seen.lock().unwrap();
        assert_eq!(
            *seen,
            vec![
                (resolved(&a), Some(tmp.path().join("one.sqlite3"))),
                (resolved(&b), None)
            ]
        );
        seen.clear();
    }

    // 有 state_dir：每个工作区一个哈希命名的状态文件（settings.state_path 被忽略）。
    let states = tmp.path().join("states");
    let mut opts = options(Duration::from_secs(1));
    opts.workspace_roots = Some(vec![a.clone(), b.clone()]);
    opts.state_dir = Some(states.clone());
    create_server(&base, opts, record).unwrap();
    let seen = seen.lock().unwrap();
    assert_eq!(seen[0].1, Some(state_path(&states, &resolved(&a))));
    assert_eq!(seen[1].1, Some(state_path(&states, &resolved(&b))));
    assert_ne!(seen[0].1, seen[1].1);
}

#[test]
fn cli_arguments_map_to_overrides() {
    let args = McpArgs::try_parse_from([
        "oce-client-mcp",
        "--workspace",
        "/a",
        "--workspace",
        "/b",
        "--api-url",
        "http://cli.test",
        "--state-dir",
        "/states",
        "--debounce-ms",
        "250",
        "--initial-sync",
        "off",
        "--ready-timeout",
        "1.25",
        "--log-level",
        "error",
        "--upload-concurrency",
        "8",
        "--http-timeout",
        "12.5",
    ])
    .unwrap();
    let overrides = overrides_from_args(&args).unwrap();
    assert_eq!(
        overrides.workspace_roots,
        Some(vec![PathBuf::from("/a"), PathBuf::from("/b")])
    );
    assert_eq!(overrides.api_url.as_deref(), Some("http://cli.test"));
    assert_eq!(overrides.state_dir, Some(PathBuf::from("/states")));
    assert_eq!(overrides.state_path, None);
    assert_eq!(overrides.debounce_ms, Some(250));
    assert_eq!(overrides.initial_sync.as_deref(), Some("off"));
    assert_eq!(overrides.ready_timeout, Some(1.25));
    assert_eq!(overrides.log_level.as_deref(), Some("error"));
    assert_eq!(overrides.upload_concurrency, Some(8));
    assert_eq!(overrides.http_timeout, Some(Duration::from_secs_f64(12.5)));
    assert!(overrides.runtime_patterns.is_none());

    // 什么都不给：全部回落到环境变量/默认值（None）。
    let bare = McpArgs::try_parse_from(["oce-client-mcp"]).unwrap();
    let overrides = overrides_from_args(&bare).unwrap();
    assert!(overrides.workspace_roots.is_none());
    assert!(overrides.debounce_ms.is_none());
    assert!(overrides.http_timeout.is_none());
}

#[test]
fn cli_rejects_invalid_choices_like_argparse() {
    for bad in [["--initial-sync", "sometimes"], ["--log-level", "loud"]] {
        assert!(McpArgs::try_parse_from(["oce-client-mcp", bad[0], bad[1]]).is_err());
    }
    // 负数交给配置层报 "debounce-ms must not be negative"，命令行层不拦截。
    let args = McpArgs::try_parse_from(["oce-client-mcp", "--debounce-ms", "-5"]).unwrap();
    assert_eq!(args.debounce_ms, Some(-5));
    let args = McpArgs::try_parse_from(["oce-client-mcp", "--http-timeout", "0"]).unwrap();
    assert!(overrides_from_args(&args).is_err());
}

// ---------------------------------------------------------------------------------------------
// 协议级黄金样本（内存管道 + 原始 JSON-RPC）
// ---------------------------------------------------------------------------------------------

/// Python 版 `tools/list` 的 `result.tools`（逐字取自 mcp 1.30.0 的输出）。
fn golden_tools() -> Value {
    json!([{
        "name": "codebase-retrieval",
        "description": TOOL_DESCRIPTION,
        "inputSchema": {
            "properties": {
                "information_request": {
                    "description": "A description of the information you need.",
                    "title": "Information Request",
                    "type": "string"
                },
                "workspace_folder": {
                    "default": null,
                    "description": "Path to the workspace folder to search. Required when multiple workspace folders are open. Use the folder paths shown in your system prompt.",
                    "title": "Workspace Folder",
                    "type": "string"
                }
            },
            "required": ["information_request"],
            "title": "codebase_retrievalArguments",
            "type": "object"
        },
        "outputSchema": {
            "additionalProperties": true,
            "title": "codebase_retrievalDictOutput",
            "type": "object"
        }
    }])
}

#[test]
fn golden_description_matches_python_text() {
    let expected = "This tool is Open Context Engine(oce), Open source codebase context engine. It:\n1. Takes in a natural language description of the code you are looking for;\n2. Uses a proprietary retrieval/embedding model suite that produces the highest-quality recall of relevant code snippets from across the codebase;\n3. Maintains a real-time index of the codebase, so the results are always up-to-date and reflects the current state of the codebase;\n4. Can retrieve across different programming languages;\n5. Only reflects the current state of the codebase on the disk, and has no information on version control or code history.";
    assert_eq!(TOOL_DESCRIPTION, expected);
}

/// 起一个内存管道上的 server，发送请求并收集 `expect` 条带 id 的响应（按 id 索引）。
async fn session(server: OceMcpServer, calls: Vec<Value>) -> std::collections::HashMap<i64, Value> {
    let (client_io, server_io) = tokio::io::duplex(1 << 16);
    let handle = tokio::spawn(serve_transport(server, server_io));
    let (read_half, mut write_half) = tokio::io::split(client_io);
    let mut requests = vec![
        json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{
            "protocolVersion":"2025-03-26","capabilities":{},
            "clientInfo":{"name":"oce-client-test","version":"1"}}}),
        json!({"jsonrpc":"2.0","method":"notifications/initialized","params":{}}),
        json!({"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}),
    ];
    let expect = 2 + calls.len();
    for (i, call) in calls.into_iter().enumerate() {
        requests
            .push(json!({"jsonrpc":"2.0","id":10 + i as i64,"method":"tools/call","params":call}));
    }
    let mut payload = String::new();
    for request in &requests {
        payload.push_str(&request.to_string());
        payload.push('\n');
    }
    write_half.write_all(payload.as_bytes()).await.unwrap();
    write_half.flush().await.unwrap();

    let mut responses = std::collections::HashMap::new();
    let mut lines = BufReader::new(read_half).lines();
    while responses.len() < expect {
        let line = tokio::time::timeout(Duration::from_secs(10), lines.next_line())
            .await
            .expect("等待响应超时")
            .unwrap()
            .expect("server 提前关闭");
        let value: Value = serde_json::from_str(&line).unwrap();
        if let Some(id) = value.get("id").and_then(Value::as_i64) {
            responses.insert(id, value);
        }
    }
    // 关闭客户端写端：server 应当干净退出并停止全部索引器。
    drop(write_half);
    drop(lines);
    tokio::time::timeout(Duration::from_secs(10), handle)
        .await
        .expect("server 未在 EOF 后退出")
        .unwrap()
        .unwrap();
    responses
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stdio_initialize_list_tools_and_call_match_python_golden() {
    let tmp = tempfile::tempdir().unwrap();
    let fixture = Fixture::default();
    let server = server_for(tmp.path(), &fixture, Duration::from_secs(2));
    let root = resolved(tmp.path()).display().to_string();

    let responses = session(
        server,
        vec![
            json!({"name":"codebase-retrieval","arguments":{"information_request":"find x"}}),
            json!({"name":"codebase-retrieval","arguments":{"information_request":"  "}}),
            json!({"name":"codebase-retrieval","arguments":{"information_request":"x","workspace_folder":"/nonexistent"}}),
            json!({"name":"codebase-retrieval","arguments":{"information_request":"x","workspace_folder":" "}}),
            json!({"name":"codebase-retrieval","arguments":{}}),
            json!({"name":"nope","arguments":{}}),
        ],
    )
    .await;

    // initialize：serverInfo.name 与协商出的协议版本和 Python 一致。
    let init = &responses[&1]["result"];
    assert_eq!(init["serverInfo"]["name"], "oce-client");
    assert_eq!(init["protocolVersion"], "2025-03-26");
    assert!(init["capabilities"]["tools"].is_object());

    // tools/list：逐项对齐。
    assert_eq!(responses[&2]["result"]["tools"], golden_tools());

    // tools/call 成功：文本为缩进 2 的 JSON，同时带 structuredContent，isError=false。
    let ok = &responses[&10]["result"];
    let expected_text = format!(
        "{{\n  \"status\": \"ready\",\n  \"workspace_folder\": {},\n  \"formatted_retrieval\": \"retrieved context\",\n  \"elapsed_ms\": 7\n}}",
        serde_json::to_string(&root).unwrap()
    );
    assert_eq!(
        ok["content"],
        json!([{"type": "text", "text": expected_text}])
    );
    assert_eq!(
        ok["structuredContent"],
        json!({"status":"ready","workspace_folder":root,"formatted_retrieval":"retrieved context","elapsed_ms":7})
    );
    assert_eq!(ok["isError"], false);

    // 失败形式：isError=true，文本带固定前缀，不带 structuredContent。
    let failure = |id: i64, text: &str| {
        let result = &responses[&id]["result"];
        assert_eq!(result["isError"], true, "id {id}");
        assert_eq!(
            result["content"],
            json!([{"type": "text", "text": text}]),
            "id {id}"
        );
        assert!(result.get("structuredContent").is_none(), "id {id}");
    };
    failure(
        11,
        "Error executing tool codebase-retrieval: information_request must not be empty",
    );
    failure(
        12,
        &format!(
            "Error executing tool codebase-retrieval: workspace_folder is not configured: {}; allowed: {root}",
            oce_client::util::resolve_path(std::path::Path::new("/nonexistent")).display()
        ),
    );
    failure(
        13,
        "Error executing tool codebase-retrieval: workspace_folder must not be empty",
    );
    failure(
        14,
        "Error executing tool codebase-retrieval: 1 validation error for codebase_retrievalArguments\ninformation_request\n  Field required [type=missing, input_value={}, input_type=dict]\n    For further information visit https://errors.pydantic.dev/2.14/v/missing",
    );
    failure(15, "Unknown tool: nope");
    // 退出时停止了索引器（关闭运行时）。
    assert_eq!(count(&fixture.calls, &format!("close:{root}")), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stdio_multiple_workspaces_require_workspace_folder() {
    let tmp = tempfile::tempdir().unwrap();
    let a = tmp.path().join("a");
    let b = tmp.path().join("b");
    std::fs::create_dir_all(&a).unwrap();
    std::fs::create_dir_all(&b).unwrap();
    let fixture = Fixture::default();
    let mut opts = options(Duration::from_secs(2));
    opts.workspace_roots = Some(vec![a.clone(), b.clone()]);
    let server = create_server(&settings(tmp.path()), opts, fixture.factory()).unwrap();
    let responses = session(
        server,
        vec![
            json!({"name":"codebase-retrieval","arguments":{"information_request":"x"}}),
            json!({"name":"codebase-retrieval","arguments":{"information_request":"x","workspace_folder":b.to_str().unwrap()}}),
        ],
    )
    .await;
    let missing = &responses[&10]["result"];
    assert_eq!(missing["isError"], true);
    assert_eq!(
        missing["content"][0]["text"],
        "Error executing tool codebase-retrieval: workspace_folder is required when multiple workspaces are configured"
    );
    let ok = &responses[&11]["result"];
    assert_eq!(ok["isError"], false);
    assert_eq!(
        ok["structuredContent"]["workspace_folder"],
        resolved(&b).display().to_string()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stdio_indexing_status_is_a_successful_call() {
    let tmp = tempfile::tempdir().unwrap();
    let gate = Gate::default();
    let fixture = Fixture {
        gate: Some(gate.clone()),
        ..Fixture::default()
    };
    let server = server_for(tmp.path(), &fixture, Duration::from_millis(20));
    // 响应返回后很快放行同步，避免退出时 stop() 等满 5 秒。
    let release = gate.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        release.set();
    });
    let responses = session(
        server,
        vec![json!({"name":"codebase-retrieval","arguments":{"information_request":"x"}})],
    )
    .await;
    let result = &responses[&10]["result"];
    assert_eq!(result["isError"], false);
    assert_eq!(result["structuredContent"]["status"], "indexing");
    assert_eq!(
        result["structuredContent"]["message"],
        "Workspace indexing is still in progress; retry shortly."
    );
    assert!(
        result["structuredContent"]
            .get("formatted_retrieval")
            .is_none()
    );
}

// ---------------------------------------------------------------------------------------------
// 按需索引（Rust 版新增）：--workspace-root / --max-workspaces
// ---------------------------------------------------------------------------------------------

/// 记录每次创建索引器时的 (根, 状态库路径) 的工厂包装。
fn recording_factory(fixture: &Fixture, seen: &SeenStates) -> BackendFactory {
    let inner = fixture.factory();
    let seen = Arc::clone(seen);
    Arc::new(move |s: &ClientSettings| {
        seen.lock()
            .unwrap()
            .push((s.root.clone(), s.state_path.clone()));
        inner(s)
    })
}

struct Projects {
    _tmp: tempfile::TempDir,
    /// 允许的根。
    work: PathBuf,
    states: PathBuf,
}

fn projects(names: &[&str]) -> Projects {
    let tmp = tempfile::tempdir().unwrap();
    let work = tmp.path().join("work");
    std::fs::create_dir_all(&work).unwrap();
    for name in names {
        std::fs::create_dir_all(work.join(name)).unwrap();
    }
    let states = tmp.path().join("states");
    Projects {
        _tmp: tmp,
        work,
        states,
    }
}

fn ondemand_server(
    p: &Projects,
    fixture: &Fixture,
    seen: &SeenStates,
    max: usize,
    static_roots: Vec<PathBuf>,
    ready_timeout: Duration,
) -> OceMcpServer {
    let mut opts = options(ready_timeout);
    opts.ondemand_roots = vec![p.work.clone()];
    opts.max_workspaces = max;
    opts.ondemand_state_dir = Some(p.states.clone());
    opts.workspace_roots = Some(static_roots);
    create_server(&settings(&p.work), opts, recording_factory(fixture, seen)).unwrap()
}

fn ask(server: &OceMcpServer, folder: &Path) -> Result<String, String> {
    server
        .codebase_retrieval("find x", Some(folder.to_str().unwrap()))
        .map(|payload| payload.status)
}

/// 等后台淘汰（停止旧索引器）全部完成。
fn settle(server: &OceMcpServer) {
    let started = std::time::Instant::now();
    while server.stopping_count() > 0 {
        assert!(started.elapsed() < Duration::from_secs(10), "淘汰没有完成");
        std::thread::sleep(Duration::from_millis(2));
    }
}

fn closes(fixture: &Fixture, dir: &Path) -> usize {
    count(
        &fixture.calls,
        &format!("close:{}", resolved(dir).display()),
    )
}

#[test]
fn ondemand_creates_and_reuses_indexers_with_state_dir_names() {
    let p = projects(&["a", "b"]);
    let fixture = Fixture::default();
    let seen: SeenStates = Arc::default();
    let server = ondemand_server(&p, &fixture, &seen, 8, vec![], Duration::from_secs(2));
    assert!(server.roots().is_empty());
    assert!(server.indexers().is_empty());

    let a = p.work.join("a");
    assert_eq!(ask(&server, &a).unwrap(), "ready");
    assert_eq!(ask(&server, &a).unwrap(), "ready");
    // 同一目录的不同写法（尾部 `.`）复用同一个索引器。
    assert_eq!(ask(&server, &a.join(".")).unwrap(), "ready");
    assert_eq!(seen.lock().unwrap().len(), 1);
    assert_eq!(count(&fixture.calls, "sync"), 1);
    assert_eq!(ask(&server, &p.work.join("b")).unwrap(), "ready");
    assert_eq!(seen.lock().unwrap().len(), 2);
    assert_eq!(server.ondemand_indexers().len(), 2);

    // 状态库沿用 `state_path` 的哈希命名，放在配置的目录下。
    let seen_now = seen.lock().unwrap().clone();
    assert_eq!(seen_now[0].0, resolved(&a));
    assert_eq!(seen_now[0].1, Some(state_path(&p.states, &resolved(&a))));

    // 根目录本身也允许。
    assert_eq!(ask(&server, &p.work).unwrap(), "ready");
    server.shutdown();
    assert_eq!(closes(&fixture, &a), 1);
    assert_eq!(server.ondemand_indexers().len(), 0);
}

#[test]
fn ondemand_rejects_paths_outside_roots_dotdot_and_symlinks() {
    let p = projects(&["a"]);
    let outside = p.work.parent().unwrap().join("outside");
    std::fs::create_dir_all(&outside).unwrap();
    // 名字以根开头但不是子目录：按组件判断，不能被前缀欺骗。
    let sibling = p.work.parent().unwrap().join("work-evil");
    std::fs::create_dir_all(&sibling).unwrap();
    let fixture = Fixture::default();
    let seen: SeenStates = Arc::default();
    let server = ondemand_server(&p, &fixture, &seen, 8, vec![], Duration::from_secs(1));

    for bad in [
        outside.clone(),
        sibling.clone(),
        p.work.join("a").join("..").join("..").join("outside"),
        p.work.parent().unwrap().to_path_buf(),
    ] {
        let err = ask(&server, &bad).unwrap_err();
        assert!(err.contains("workspace_folder is not configured"), "{err}");
        assert!(err.contains("allowed roots:"), "{err}");
        assert!(
            err.contains(&resolved(&p.work).display().to_string()),
            "{err}"
        );
    }
    // 不存在的目录与普通文件。
    assert!(ask(&server, &p.work.join("missing")).is_err());
    std::fs::write(p.work.join("file.txt"), "x").unwrap();
    assert!(ask(&server, &p.work.join("file.txt")).is_err());

    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&outside, p.work.join("evil")).unwrap();
        let err = ask(&server, &p.work.join("evil")).unwrap_err();
        assert!(err.contains("not configured"), "{err}");
        // 链接下的子路径同样被拒。
        std::fs::create_dir_all(outside.join("sub")).unwrap();
        assert!(ask(&server, &p.work.join("evil").join("sub")).is_err());
        // 链接指向根内目录则允许，且与真实路径共用一个索引器。
        std::os::unix::fs::symlink(p.work.join("a"), p.work.join("alias")).unwrap();
        assert_eq!(ask(&server, &p.work.join("alias")).unwrap(), "ready");
        assert_eq!(ask(&server, &p.work.join("a")).unwrap(), "ready");
        assert_eq!(server.ondemand_indexers().len(), 1);
    }
    assert!(
        seen.lock()
            .unwrap()
            .iter()
            .all(|(root, _)| root.starts_with(resolved(&p.work)))
    );
    server.shutdown();
}

#[test]
fn ondemand_requires_workspace_folder_but_legacy_behavior_is_unchanged() {
    let p = projects(&["a"]);
    let fixture = Fixture::default();
    let seen: SeenStates = Arc::default();

    // 只配了根：省略 workspace_folder 报错，列出允许的根。
    let server = ondemand_server(&p, &fixture, &seen, 8, vec![], Duration::from_secs(1));
    let err = server.codebase_retrieval("find x", None).unwrap_err();
    assert!(
        err.starts_with(
            "workspace_folder is required: pass the absolute path of the current project root (allowed roots: "
        ),
        "{err}"
    );
    assert!(err.contains(&resolved(&p.work).display().to_string()));

    // 静态单工作区 + 根：省略也报错（不得静默落到静态工作区）。
    let fixed = p.work.join("a");
    let both = ondemand_server(
        &p,
        &fixture,
        &seen,
        8,
        vec![fixed.clone()],
        Duration::from_secs(1),
    );
    assert!(both.codebase_retrieval("find x", None).is_err());
    // 静态工作区仍可显式指定；静态与按需共存。
    assert_eq!(ask(&both, &fixed).unwrap(), "ready");
    assert_eq!(both.ondemand_indexers().len(), 0);
    let other = p.work.join("b");
    std::fs::create_dir_all(&other).unwrap();
    assert_eq!(ask(&both, &other).unwrap(), "ready");
    assert_eq!(both.ondemand_indexers().len(), 1);
    assert_eq!(both.indexers().len(), 1);
    both.shutdown();
    server.shutdown();

    // 未配置根：单静态工作区省略仍可用，行为不变。
    let legacy = server_for(&fixed, &fixture, Duration::from_secs(1));
    assert_eq!(
        legacy.codebase_retrieval("find x", None).unwrap().status,
        "ready"
    );
    let err = legacy
        .codebase_retrieval("find x", Some(p.work.to_str().unwrap()))
        .unwrap_err();
    assert!(err.contains("allowed: "), "{err}");
    assert!(legacy.ondemand_roots().is_empty());
    legacy.shutdown();
}

#[test]
fn ondemand_explicit_state_dir_takes_priority() {
    let p = projects(&["a"]);
    let fixture = Fixture::default();
    let seen: SeenStates = Arc::default();
    let mut opts = options(Duration::from_secs(1));
    opts.workspace_roots = Some(Vec::new());
    opts.ondemand_roots = vec![p.work.clone()];
    opts.state_dir = Some(p.states.clone());
    let server =
        create_server(&settings(&p.work), opts, recording_factory(&fixture, &seen)).unwrap();
    ask(&server, &p.work.join("a")).unwrap();
    assert_eq!(
        seen.lock().unwrap()[0].1,
        Some(state_path(&p.states, &resolved(&p.work.join("a"))))
    );
    server.shutdown();
}

#[test]
fn ondemand_lru_stops_least_recently_used_idle_indexer_and_keeps_state() {
    let p = projects(&["a", "b", "c"]);
    let fixture = Fixture::default();
    let seen: SeenStates = Arc::default();
    let server = ondemand_server(&p, &fixture, &seen, 2, vec![], Duration::from_secs(2));
    let (a, b, c) = (p.work.join("a"), p.work.join("b"), p.work.join("c"));

    ask(&server, &a).unwrap();
    ask(&server, &b).unwrap();
    ask(&server, &a).unwrap(); // a 比 b 新
    assert_eq!(server.ondemand_indexers().len(), 2);
    ask(&server, &c).unwrap(); // 超出上限：停掉最久未用的 b
    settle(&server);
    assert_eq!(
        (
            closes(&fixture, &a),
            closes(&fixture, &b),
            closes(&fixture, &c)
        ),
        (0, 1, 0)
    );
    assert_eq!(server.ondemand_indexers().len(), 2);

    // 再次激活 b：复用同一个状态库（之后只做增量同步）；此时最久未用的是 a。
    let syncs_before = count(&fixture.calls, "sync");
    ask(&server, &b).unwrap();
    assert_eq!(count(&fixture.calls, "sync"), syncs_before + 1);
    settle(&server);
    assert_eq!(
        (
            closes(&fixture, &a),
            closes(&fixture, &b),
            closes(&fixture, &c)
        ),
        (1, 1, 0)
    );
    {
        let seen = seen.lock().unwrap();
        let states_of_b: Vec<_> = seen
            .iter()
            .filter(|(root, _)| *root == resolved(&b))
            .map(|(_, state)| state.clone())
            .collect();
        assert_eq!(states_of_b.len(), 2);
        assert_eq!(states_of_b[0], states_of_b[1]);
        assert!(states_of_b[0].is_some());
    }
    // 仍在表里的索引器被复用，不会重复同步。
    let syncs = count(&fixture.calls, "sync");
    ask(&server, &c).unwrap();
    ask(&server, &b).unwrap();
    assert_eq!(count(&fixture.calls, "sync"), syncs);
    server.shutdown();
    assert_eq!(
        (
            closes(&fixture, &a),
            closes(&fixture, &b),
            closes(&fixture, &c)
        ),
        (1, 2, 1)
    );
}

#[test]
fn ondemand_lru_never_stops_indexers_with_calls_in_flight() {
    let p = projects(&["a", "b", "c"]);
    let gate = Gate::default();
    let fixture = Fixture {
        gate: Some(gate.clone()),
        ..Fixture::default()
    };
    let seen: SeenStates = Arc::default();
    let server = Arc::new(ondemand_server(
        &p,
        &fixture,
        &seen,
        2,
        vec![],
        Duration::from_millis(200),
    ));
    let (a, b, c) = (p.work.join("a"), p.work.join("b"), p.work.join("c"));
    // a 的调用不设截止时间，卡在初始同步里（在途）。
    let in_flight = {
        let server = Arc::clone(&server);
        let a = a.clone();
        std::thread::spawn(move || {
            server
                .codebase_retrieval_until("find x", Some(a.to_str().unwrap()), None)
                .map(|payload| payload.status)
        })
    };
    while count(&fixture.calls, "sync") < 1 {
        std::thread::sleep(Duration::from_millis(5));
    }
    // b 在 200 ms 后返回 indexing（调用结束，不在途）；创建 c 时只能淘汰 b，a 在途不能停。
    assert_eq!(ask(&server, &b).unwrap(), "indexing");
    let releaser = {
        let gate = gate.clone();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(300));
            gate.set();
        })
    };
    ask(&server, &c).unwrap(); // 同一个闸门卡住了 c 的同步，返回 indexing 也无妨
    let mut roots: Vec<PathBuf> = server
        .ondemand_indexers()
        .iter()
        .map(|i| i.root().to_path_buf())
        .collect();
    roots.sort();
    let mut expected = vec![resolved(&a), resolved(&c)];
    expected.sort();
    assert_eq!(roots, expected);
    releaser.join().unwrap();
    assert_eq!(in_flight.join().unwrap().unwrap(), "ready");
    settle(&server);
    assert_eq!(closes(&fixture, &b), 1);
    assert_eq!(closes(&fixture, &a), 0);
    server.shutdown();
}

#[test]
fn ondemand_allows_exceeding_limit_when_everything_is_in_use() {
    let p = projects(&["a", "b"]);
    let gate = Gate::default();
    let fixture = Fixture {
        gate: Some(gate.clone()),
        ..Fixture::default()
    };
    let seen: SeenStates = Arc::default();
    let server = Arc::new(ondemand_server(
        &p,
        &fixture,
        &seen,
        1,
        vec![],
        Duration::from_secs(5),
    ));
    let handles: Vec<_> = ["a", "b"]
        .iter()
        .map(|name| {
            let server = Arc::clone(&server);
            let dir = p.work.join(name);
            std::thread::spawn(move || {
                server
                    .codebase_retrieval_until("find x", Some(dir.to_str().unwrap()), None)
                    .map(|payload| payload.status)
            })
        })
        .collect();
    while server.ondemand_indexers().len() < 2 {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(server.ondemand_indexers().len(), 2);
    gate.set();
    for handle in handles {
        assert_eq!(handle.join().unwrap().unwrap(), "ready");
    }
    // 在途调用释放后安排一次 LRU 收缩，恢复上限（停止在后台线程里做）。
    let started = std::time::Instant::now();
    while server.ondemand_indexers().len() > 1 {
        assert!(started.elapsed() < Duration::from_secs(5), "上限没有恢复");
        std::thread::sleep(Duration::from_millis(5));
    }
    server.shutdown();
}

#[test]
fn tools_list_schema_requires_workspace_folder_only_when_indexing_on_demand() {
    // 只有固定工作区：逐字等同黄金样本。
    assert_eq!(
        serde_json::to_value(tool_definition_for(None)).unwrap(),
        serde_json::to_value(tool_definition()).unwrap()
    );
    let roots = vec![PathBuf::from("/srv/work"), PathBuf::from("/srv/other")];
    let tool = serde_json::to_value(tool_definition_for(Some(&roots))).unwrap();
    let schema = &tool["inputSchema"];
    assert_eq!(
        schema["required"],
        json!(["information_request", "workspace_folder"])
    );
    let description = schema["properties"]["workspace_folder"]["description"]
        .as_str()
        .unwrap();
    assert!(
        description.starts_with("Path to the workspace folder to search."),
        "{description}"
    );
    assert!(description.contains("必须传当前项目根目录的绝对路径"));
    assert!(description.ends_with("本服务按需索引以下目录中的项目：/srv/work, /srv/other"));
    assert!(
        schema["properties"]["workspace_folder"]
            .get("default")
            .is_none()
    );
    assert_eq!(tool["description"], TOOL_DESCRIPTION);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stdio_ondemand_tools_list_and_calls() {
    let p = projects(&["a"]);
    let fixture = Fixture::default();
    let seen: SeenStates = Arc::default();
    let server = ondemand_server(&p, &fixture, &seen, 8, vec![], Duration::from_secs(2));
    let a = p.work.join("a");
    let responses = session(
        server,
        vec![
            json!({"name":"codebase-retrieval","arguments":{"information_request":"x"}}),
            json!({"name":"codebase-retrieval","arguments":{"information_request":"x","workspace_folder":a.to_str().unwrap()}}),
            json!({"name":"codebase-retrieval","arguments":{"information_request":"x","workspace_folder":p.states.to_str().unwrap()}}),
        ],
    )
    .await;
    let tool = &responses[&2]["result"]["tools"][0];
    assert_eq!(
        tool["inputSchema"]["required"],
        json!(["information_request", "workspace_folder"])
    );
    let missing = &responses[&10]["result"];
    assert_eq!(missing["isError"], true);
    assert!(
        missing["content"][0]["text"]
            .as_str()
            .unwrap()
            .starts_with("Error executing tool codebase-retrieval: workspace_folder is required: pass the absolute path")
    );
    let ok = &responses[&11]["result"];
    assert_eq!(ok["isError"], false);
    assert_eq!(
        ok["structuredContent"]["workspace_folder"],
        resolved(&a).display().to_string()
    );
    assert_eq!(responses[&12]["result"]["isError"], true);
    // 退出时按需索引器也被停止。
    assert_eq!(closes(&fixture, &a), 1);
}

#[test]
fn windows_path_comparison_follows_normcase() {
    // Windows：不区分大小写、`/` 与 `\` 等价、尾部分隔符无关。
    assert_eq!(
        path_key("D:/WorkCode/Proj/", true),
        path_key("d:\\workcode\\proj", true)
    );
    assert_eq!(path_key("D:\\WorkCode\\Proj", true), "d:\\workcode\\proj");
    assert!(is_within_root(
        "D:\\WORKCODE\\Proj\\sub",
        "d:/workcode",
        true
    ));
    assert!(is_within_root("d:\\workcode", "D:\\WorkCode\\", true));
    assert!(!is_within_root(
        "D:\\workcode-evil\\x",
        "D:\\workcode",
        true
    ));
    assert!(!is_within_root("E:\\workcode\\x", "D:\\workcode", true));
    assert!(!is_within_root("D:\\", "D:\\workcode", true));
    // Unix：区分大小写，`\` 不是分隔符。
    assert_ne!(path_key("/Work/Proj", false), path_key("/work/proj", false));
    assert!(!is_within_root("/Work/Proj", "/work", false));
    assert!(is_within_root("/work/Proj/x", "/work", false));
    assert!(is_within_root("/work", "/work/", false));
    assert!(!is_within_root("/workspace", "/work", false));
    assert!(!is_within_root("/a\\b", "/a/b", false));
}

fn config_from(
    overrides: McpOverrides,
    env: &[(&str, String)],
) -> oce_client::error::ClientResult<McpConfiguration> {
    let env: std::collections::HashMap<String, String> = env
        .iter()
        .map(|(k, v)| (k.to_string(), v.clone()))
        .collect();
    McpConfiguration::from_environment_with(overrides, &|k| env.get(k).cloned())
}

#[test]
fn ondemand_configuration_parsing() {
    let tmp = tempfile::tempdir().unwrap();
    let a = tmp.path().join("a");
    let b = tmp.path().join("b");
    std::fs::create_dir_all(&a).unwrap();
    std::fs::create_dir_all(&b).unwrap();

    // 默认值：未配置根，最大 8 个。
    let plain = config_from(
        McpOverrides {
            workspace_roots: Some(vec![a.clone()]),
            ..Default::default()
        },
        &[],
    )
    .unwrap();
    assert!(plain.ondemand_roots.is_empty());
    assert_eq!(plain.max_workspaces, 8);

    // 只配根：零个静态工作区，不做 cwd 回退。
    let only_roots = config_from(
        McpOverrides {
            ondemand_roots: Some(vec![a.clone(), b.clone(), a.clone()]),
            ..Default::default()
        },
        &[],
    )
    .unwrap();
    assert!(only_roots.workspace_roots.is_empty());
    assert_eq!(only_roots.ondemand_roots, vec![resolved(&a), resolved(&b)]);

    // 环境变量（平台路径分隔符）与参数优先级；OCE_MAX_WORKSPACES。
    let joined = std::env::join_paths([&a, &b])
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let from_env = config_from(
        McpOverrides::default(),
        &[
            ("OCE_WORKSPACE_ROOTS", joined.clone()),
            ("OCE_MAX_WORKSPACES", "3".to_string()),
            ("OCE_WORKSPACE", a.to_string_lossy().into_owned()),
        ],
    )
    .unwrap();
    assert_eq!(from_env.ondemand_roots, vec![resolved(&a), resolved(&b)]);
    assert_eq!(from_env.max_workspaces, 3);
    // 静态工作区与根可同时配置。
    assert_eq!(from_env.workspace_roots, vec![resolved(&a)]);
    let overridden = config_from(
        McpOverrides {
            ondemand_roots: Some(vec![b.clone()]),
            max_workspaces: Some(5),
            ..Default::default()
        },
        &[
            ("OCE_WORKSPACE_ROOTS", joined),
            ("OCE_MAX_WORKSPACES", "3".to_string()),
        ],
    )
    .unwrap();
    assert_eq!(overridden.ondemand_roots, vec![resolved(&b)]);
    assert_eq!(overridden.max_workspaces, 5);

    // 非法值：不存在、文件、文件系统根、上限为 0 / 非数字。
    let err = config_from(
        McpOverrides {
            ondemand_roots: Some(vec![tmp.path().join("missing")]),
            ..Default::default()
        },
        &[],
    )
    .unwrap_err();
    assert!(
        err.to_string()
            .contains("workspace root is not a directory"),
        "{err}"
    );
    std::fs::write(tmp.path().join("f"), "x").unwrap();
    assert!(
        config_from(
            McpOverrides {
                ondemand_roots: Some(vec![tmp.path().join("f")]),
                ..Default::default()
            },
            &[]
        )
        .is_err()
    );
    let fs_root = if cfg!(windows) {
        PathBuf::from("C:\\")
    } else {
        PathBuf::from("/")
    };
    let err = config_from(
        McpOverrides {
            ondemand_roots: Some(vec![fs_root.clone()]),
            ..Default::default()
        },
        &[],
    )
    .unwrap_err();
    assert!(err.to_string().contains("filesystem root"), "{err}");
    let err = config_from(
        McpOverrides::default(),
        &[(
            "OCE_WORKSPACE_ROOTS",
            fs_root.to_string_lossy().into_owned(),
        )],
    )
    .unwrap_err();
    assert!(err.to_string().contains("filesystem root"), "{err}");
    for bad in ["0", "many"] {
        assert!(
            config_from(
                McpOverrides {
                    ondemand_roots: Some(vec![a.clone()]),
                    ..Default::default()
                },
                &[("OCE_MAX_WORKSPACES", bad.to_string())]
            )
            .is_err()
        );
    }
    // create_server 也拒绝文件系统根。
    let mut opts = options(Duration::from_secs(1));
    opts.ondemand_roots = vec![fs_root];
    assert!(create_server(&settings(&a), opts, Fixture::default().factory()).is_err());
}

#[test]
fn cli_arguments_map_ondemand_options() {
    let args = McpArgs::try_parse_from([
        "oce-client-mcp",
        "--workspace-root",
        "/w1",
        "--workspace-root",
        "/w2",
        "--max-workspaces",
        "4",
    ])
    .unwrap();
    let overrides = overrides_from_args(&args).unwrap();
    assert_eq!(
        overrides.ondemand_roots,
        Some(vec![PathBuf::from("/w1"), PathBuf::from("/w2")])
    );
    assert_eq!(overrides.max_workspaces, Some(4));
    let bare = overrides_from_args(&McpArgs::try_parse_from(["oce-client-mcp"]).unwrap()).unwrap();
    assert!(bare.ondemand_roots.is_none());
    assert!(bare.max_workspaces.is_none());
}

#[test]
fn ondemand_request_during_stop_waits_instead_of_creating_second_instance() {
    let p = projects(&["a", "b"]);
    let gate = Gate::default();
    let fixture = Fixture {
        gate: Some(gate.clone()),
        ..Fixture::default()
    };
    let seen: SeenStates = Arc::default();
    let server = Arc::new(ondemand_server(
        &p,
        &fixture,
        &seen,
        1,
        vec![],
        Duration::from_millis(200),
    ));
    let (a, b) = (p.work.join("a"), p.work.join("b"));
    let created = |dir: &Path| {
        seen.lock()
            .unwrap()
            .iter()
            .filter(|(root, _)| *root == resolved(dir))
            .count()
    };
    // a 的初始同步卡在闸门里：调用因 ready_timeout 返回 indexing，后台同步仍在跑。
    assert_eq!(ask(&server, &a).unwrap(), "indexing");
    // 访问 b 会把 a 淘汰出表；停止要等 a 的同步线程真正结束（卡在闸门里），所以放到另一个线程。
    let evictor = {
        let server = Arc::clone(&server);
        let b = b.clone();
        std::thread::spawn(move || ask(&server, &b))
    };
    loop {
        let active = server.ondemand_indexers();
        if !active.is_empty() && active.iter().all(|i| i.root() != resolved(&a)) {
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    // a 还在退出：再次访问 a 不得新建实例，预算用完返回 indexing。
    assert_eq!(ask(&server, &a).unwrap(), "indexing");
    assert_eq!(created(&a), 1);
    // 旧同步结束后才允许新建。
    gate.set();
    evictor.join().unwrap().unwrap();
    assert_eq!(ask(&server, &a).unwrap(), "ready");
    assert_eq!(created(&a), 2);
    server.shutdown();
}

// ---------------------------------------------------------------------------------------------
// 零配置按需索引：没有固定工作区时，传入的任意已存在目录都按需索引，只保留底线
// ---------------------------------------------------------------------------------------------

struct GuardEnv {
    _tmp: tempfile::TempDir,
    home: PathBuf,
    users: PathBuf,
    states: PathBuf,
    base: PathBuf,
}

/// `<tmp>/users/me` 当主目录；其余目录由各用例创建。
fn guard_env() -> GuardEnv {
    let tmp = tempfile::tempdir().unwrap();
    let base = resolved(tmp.path());
    let users = base.join("users");
    let home = users.join("me");
    std::fs::create_dir_all(&home).unwrap();
    GuardEnv {
        states: base.join("states"),
        _tmp: tmp,
        home,
        users,
        base,
    }
}

/// 与生产入口相同的装配：命令行参数 → 配置（环境变量为空）→ `server_options` → `create_server`；
/// 只把主目录与按需状态目录换成临时目录。
fn server_from_args(env: &GuardEnv, factory: BackendFactory, args: &[&str]) -> OceMcpServer {
    let argv = std::iter::once("oce-client-mcp").chain(args.iter().copied());
    let parsed = McpArgs::try_parse_from(argv).unwrap();
    let config = config_from(overrides_from_args(&parsed).unwrap(), &[]).unwrap();
    let mut opts = server_options(&config);
    opts.home_dir = Some(env.home.clone());
    opts.ondemand_state_dir = Some(env.states.clone());
    create_server(&config.client, opts, factory).unwrap()
}

#[test]
fn zero_config_starts_without_fixed_workspaces_and_requires_workspace_folder() {
    let env = guard_env();
    let fixture = Fixture::default();
    let server = server_from_args(&env, fixture.factory(), &[]);
    // 不带任何参数：零个固定工作区、不回退到当前目录，按需索引且不限范围。
    assert!(server.roots().is_empty());
    assert!(server.indexers().is_empty());
    assert!(server.ondemand_enabled());
    assert!(server.ondemand_roots().is_empty());
    assert_eq!(
        server.codebase_retrieval("find x", None).unwrap_err(),
        "workspace_folder is required: pass the absolute path of the current project root"
    );
    assert!(fixture.calls.lock().unwrap().is_empty());
    server.shutdown();

    // 配了固定工作区（环境变量）时仍是固定工作区，行为不变。
    let fixed = env.base.join("fixed");
    std::fs::create_dir_all(&fixed).unwrap();
    let config = config_from(
        McpOverrides::default(),
        &[("OCE_WORKSPACES", fixed.to_string_lossy().into_owned())],
    )
    .unwrap();
    assert_eq!(config.workspace_roots, vec![resolved(&fixed)]);
}

#[test]
fn zero_config_indexes_any_existing_directory_without_project_files() {
    let env = guard_env();
    let fixture = Fixture::default();
    let seen: SeenStates = Arc::default();
    let server = server_from_args(&env, recording_factory(&fixture, &seen), &[]);
    // 空目录：没有 .git、pom.xml 等任何项目文件。
    let plain = env.base.join("plain");
    std::fs::create_dir_all(&plain).unwrap();
    assert_eq!(ask(&server, &plain).unwrap(), "ready");
    // 同一目录的不同写法复用同一个索引器。
    assert_eq!(ask(&server, &plain.join(".")).unwrap(), "ready");
    let nested = plain.join("sub").join("deeper");
    std::fs::create_dir_all(&nested).unwrap();
    assert_eq!(ask(&server, &nested).unwrap(), "ready");
    // 主目录之下的目录照常可用。
    let in_home = env.home.join("work");
    std::fs::create_dir_all(&in_home).unwrap();
    assert_eq!(ask(&server, &in_home).unwrap(), "ready");
    assert_eq!(server.ondemand_indexers().len(), 3);
    assert_eq!(count(&fixture.calls, "sync"), 3);
    // 状态库放在按需状态目录下，沿用固定工作区的哈希命名。
    assert_eq!(
        seen.lock().unwrap()[0],
        (
            resolved(&plain),
            Some(state_path(&env.states, &resolved(&plain)))
        )
    );
    server.shutdown();
    assert_eq!(closes(&fixture, &plain), 1);
}

#[test]
fn zero_config_returns_indexing_until_initial_sync_finishes() {
    let env = guard_env();
    let gate = Gate::default();
    let fixture = Fixture {
        gate: Some(gate.clone()),
        ..Fixture::default()
    };
    let server = server_from_args(&env, fixture.factory(), &["--ready-timeout", "0.05"]);
    let project = env.base.join("project");
    std::fs::create_dir_all(&project).unwrap();
    // 首次使用：后台初始同步，就绪前返回 indexing。
    assert_eq!(ask(&server, &project).unwrap(), "indexing");
    gate.set();
    let indexer = server.ondemand_indexers().remove(0);
    assert_eq!(
        indexer
            .wait_until_ready(Some(Duration::from_secs(5)))
            .unwrap(),
        WaitStatus::Ready
    );
    assert_eq!(ask(&server, &project).unwrap(), "ready");
    // 之后的变更走增量同步。
    indexer.notify_changes(HashSet::from([project.join("a.py")]));
    assert_eq!(
        indexer
            .wait_until_ready(Some(Duration::from_secs(5)))
            .unwrap(),
        WaitStatus::Ready
    );
    assert_eq!(count(&fixture.calls, "sync"), 1);
    assert_eq!(count(&fixture.calls, "sync_paths:1"), 1);
    server.shutdown();
}

#[test]
fn zero_config_refuses_filesystem_root_home_and_its_parent() {
    let env = guard_env();
    let fixture = Fixture::default();
    let server = server_from_args(&env, fixture.factory(), &[]);
    // 文件系统根取临时目录所在的根（Windows 上是它的盘符根），各平台上都存在。
    let fs_root = env.base.ancestors().last().unwrap().to_path_buf();
    for (dir, reason) in [
        (&env.home, "the home directory"),
        (&env.users, "the parent of the home directory"),
        (&fs_root, "the filesystem root"),
    ] {
        let err = ask(&server, dir).unwrap_err();
        let expected = format!(
            "refusing to index {} : it is {reason}; ",
            resolved(dir).display()
        );
        assert!(err.starts_with(&expected), "{err}");
        assert!(
            err.ends_with("Pass the project root directory itself"),
            "{err}"
        );
    }
    // 不存在的路径与普通文件。
    let missing = env.base.join("missing");
    assert_eq!(
        ask(&server, &missing).unwrap_err(),
        format!(
            "workspace_folder is not an existing directory: {}",
            resolved(&missing).display()
        )
    );
    std::fs::write(env.base.join("f.txt"), "x").unwrap();
    let err = ask(&server, &env.base.join("f.txt")).unwrap_err();
    assert!(err.contains("not an existing directory"), "{err}");
    // 被拒绝的路径不会创建索引器。
    assert!(server.ondemand_indexers().is_empty());
    assert!(fixture.calls.lock().unwrap().is_empty());
    server.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stdio_zero_config_lists_required_folder_and_indexes_on_demand() {
    let env = guard_env();
    let fixture = Fixture::default();
    let server = server_from_args(&env, fixture.factory(), &[]);
    let plain = env.base.join("plain");
    std::fs::create_dir_all(&plain).unwrap();
    let responses = session(
        server,
        vec![
            json!({"name":"codebase-retrieval","arguments":{"information_request":"x"}}),
            json!({"name":"codebase-retrieval","arguments":{"information_request":"x","workspace_folder":plain.to_str().unwrap()}}),
            json!({"name":"codebase-retrieval","arguments":{"information_request":"x","workspace_folder":env.home.to_str().unwrap()}}),
        ],
    )
    .await;
    let schema = &responses[&2]["result"]["tools"][0]["inputSchema"];
    assert_eq!(
        schema["required"],
        json!(["information_request", "workspace_folder"])
    );
    let description = schema["properties"]["workspace_folder"]["description"]
        .as_str()
        .unwrap();
    assert!(
        description.contains("必须传当前项目根目录的绝对路径"),
        "{description}"
    );
    let missing = &responses[&10]["result"];
    assert_eq!(missing["isError"], true);
    assert_eq!(
        missing["content"][0]["text"],
        "Error executing tool codebase-retrieval: workspace_folder is required: pass the absolute path of the current project root"
    );
    let ok = &responses[&11]["result"];
    assert_eq!(ok["isError"], false);
    assert_eq!(
        ok["structuredContent"]["workspace_folder"],
        resolved(&plain).display().to_string()
    );
    let refused = &responses[&12]["result"];
    assert_eq!(refused["isError"], true);
    assert!(
        refused["content"][0]["text"]
            .as_str()
            .unwrap()
            .starts_with("Error executing tool codebase-retrieval: refusing to index "),
        "{refused}"
    );
    // 退出时按需索引器也被停止。
    assert_eq!(closes(&fixture, &plain), 1);
}

#[test]
fn zero_config_schema_requires_workspace_folder() {
    let tool = serde_json::to_value(tool_definition_for(Some(&[]))).unwrap();
    let schema = &tool["inputSchema"];
    assert_eq!(
        schema["required"],
        json!(["information_request", "workspace_folder"])
    );
    assert!(
        schema["properties"]["workspace_folder"]
            .get("default")
            .is_none()
    );
    let description = schema["properties"]["workspace_folder"]["description"]
        .as_str()
        .unwrap();
    assert!(
        description.starts_with("Path to the workspace folder to search."),
        "{description}"
    );
    assert!(
        description.contains("必须传当前项目根目录的绝对路径"),
        "{description}"
    );
    assert!(
        description.ends_with("文件系统根、用户主目录及其上一级目录除外"),
        "{description}"
    );
    assert_eq!(tool["description"], TOOL_DESCRIPTION);
}

#[test]
fn workspace_root_limits_ondemand_scope_without_extra_rules() {
    let env = guard_env();
    let fixture = Fixture::default();
    // 根就是主目录：根本身与根下任意目录（无项目文件）都允许，不叠加底线。
    let server = server_from_args(
        &env,
        fixture.factory(),
        &["--workspace-root", env.home.to_str().unwrap()],
    );
    assert!(server.roots().is_empty());
    assert_eq!(server.ondemand_roots(), [resolved(&env.home)]);
    assert_eq!(ask(&server, &env.home).unwrap(), "ready");
    let inside = env.home.join("plain");
    std::fs::create_dir_all(&inside).unwrap();
    assert_eq!(ask(&server, &inside).unwrap(), "ready");
    // 根外的目录（含主目录的父目录）被拒，列出允许的根。
    let outside = env.base.join("outside");
    std::fs::create_dir_all(&outside).unwrap();
    for dir in [&outside, &env.users] {
        let err = ask(&server, dir).unwrap_err();
        assert!(
            err.starts_with("workspace_folder is not configured"),
            "{err}"
        );
        assert!(err.contains("allowed roots: "), "{err}");
    }
    let err = server.codebase_retrieval("find x", None).unwrap_err();
    assert!(err.contains(" (allowed roots: "), "{err}");
    server.shutdown();
}

#[test]
fn allow_any_workspace_is_accepted_but_no_longer_needed() {
    // 旧配置照常启动：开关与环境变量（含非法值）都不报错，结果与零配置相同。
    let args = McpArgs::try_parse_from(["oce-client-mcp", "--allow-any-workspace"]).unwrap();
    let config = config_from(
        overrides_from_args(&args).unwrap(),
        &[("OCE_ALLOW_ANY_WORKSPACE", "maybe".to_string())],
    )
    .unwrap();
    assert!(config.workspace_roots.is_empty());
    assert!(config.ondemand_roots.is_empty());

    let env = guard_env();
    let fixture = Fixture::default();
    let server = server_from_args(&env, fixture.factory(), &["--allow-any-workspace"]);
    let plain = env.base.join("plain");
    std::fs::create_dir_all(&plain).unwrap();
    assert_eq!(ask(&server, &plain).unwrap(), "ready");
    server.shutdown();

    // 与固定工作区同用时不再放宽范围：只接受固定工作区（与 Python 版一致）。
    let fixed = env.base.join("fixed");
    std::fs::create_dir_all(&fixed).unwrap();
    let both = server_from_args(
        &env,
        fixture.factory(),
        &[
            "--allow-any-workspace",
            "--workspace",
            fixed.to_str().unwrap(),
        ],
    );
    assert!(!both.ondemand_enabled());
    assert_eq!(
        both.codebase_retrieval("find x", None).unwrap().status,
        "ready"
    );
    let err = ask(&both, &plain).unwrap_err();
    assert!(err.contains("allowed: "), "{err}");
    both.shutdown();
}

#[test]
fn workspace_guard_path_rules_follow_normcase() {
    let home = Some("C:\\Users\\Me");
    // Windows：不区分大小写与斜杠方向。
    assert_eq!(
        forbidden_workspace_reason("c:/users/ME/", home, true),
        Some("the home directory")
    );
    assert_eq!(
        forbidden_workspace_reason("C:\\USERS", home, true),
        Some("the parent of the home directory")
    );
    assert_eq!(
        forbidden_workspace_reason("D:\\", home, true),
        Some("the filesystem root")
    );
    assert_eq!(
        forbidden_workspace_reason("C:\\Users\\Me\\proj", home, true),
        None
    );
    assert_eq!(
        forbidden_workspace_reason("C:\\Users\\Other", home, true),
        None
    );
    assert_eq!(forbidden_workspace_reason("C:\\Users2", home, true), None);
    // Unix：区分大小写。
    assert_eq!(
        forbidden_workspace_reason("/home/me", Some("/home/me"), false),
        Some("the home directory")
    );
    assert_eq!(
        forbidden_workspace_reason("/home", Some("/home/me"), false),
        Some("the parent of the home directory")
    );
    assert_eq!(
        forbidden_workspace_reason("/Home/me", Some("/home/me"), false),
        None
    );
    assert_eq!(
        forbidden_workspace_reason("/", None, false),
        Some("the filesystem root")
    );
    assert_eq!(forbidden_workspace_reason("/srv/p", None, false), None);
}

#[test]
fn workspace_guard_messages_name_the_path_and_reason() {
    let home = Some("C:\\Users\\Me");
    assert_eq!(
        refuse_workspace("D:\\", home, true).unwrap(),
        "refusing to index D:\\ : it is the filesystem root; a filesystem root, the home directory or its parent cannot be a workspace. Pass the project root directory itself"
    );
    for (path, reason) in [
        ("c:/users/me", "the home directory"),
        ("C:\\Users", "the parent of the home directory"),
        ("\\\\server\\share", "the filesystem root"),
        ("\\\\?\\C:\\", "the filesystem root"),
    ] {
        let message = refuse_workspace(path, home, true).unwrap();
        assert!(
            message.starts_with(&format!("refusing to index {path} : it is {reason}; ")),
            "{message}"
        );
    }
    for path in [
        "C:\\Users\\Me\\proj",
        "D:\\workcode\\empty",
        "\\\\server\\share\\p",
    ] {
        assert_eq!(refuse_workspace(path, home, true), None, "{path}");
    }
    let home = Some("/home/me");
    assert!(
        refuse_workspace("/", home, false)
            .unwrap()
            .starts_with("refusing to index / : it is the filesystem root; ")
    );
    assert!(
        refuse_workspace("/home/me", home, false)
            .unwrap()
            .contains("/home/me : it is the home directory; ")
    );
    assert!(
        refuse_workspace("/home", home, false)
            .unwrap()
            .contains("/home : it is the parent of the home directory; ")
    );
    assert_eq!(refuse_workspace("/srv/anything", home, false), None);
}

#[test]
fn workspace_guard_rejects_windows_unc_and_drive_roots() {
    let home = Some("C:\\Users\\Me");
    for root in [
        "\\\\server\\share",
        "\\\\server\\share\\",
        "\\\\SERVER\\Share\\",
        "//server/share/",
        "\\\\?\\UNC\\server\\share\\",
        "\\\\?\\unc\\server\\share",
        "\\\\?\\C:\\",
        "\\\\?\\c:",
        "C:\\",
        "c:/",
    ] {
        assert_eq!(
            forbidden_workspace_reason(root, home, true),
            Some("the filesystem root"),
            "{root}"
        );
    }
    // 共享下的子目录、盘符下的子目录不是根。
    for dir in [
        "\\\\server\\share\\proj",
        "\\\\?\\UNC\\server\\share\\proj",
        "\\\\?\\C:\\proj",
        "C:\\proj",
    ] {
        assert_eq!(forbidden_workspace_reason(dir, home, true), None, "{dir}");
    }
    // Unix 上 `\\server\share` 只是普通文件名，不当作根。
    assert_eq!(
        forbidden_workspace_reason("/srv/\\\\server\\share", None, false),
        None
    );
}

#[test]
fn sync_entry_does_not_wait_for_unrelated_evicted_workspace() {
    let p = projects(&["a", "b"]);
    let gate = Gate::default();
    let fixture = Fixture {
        gate: Some(gate.clone()),
        ..Fixture::default()
    };
    let seen: SeenStates = Arc::default();
    let server = ondemand_server(&p, &fixture, &seen, 1, vec![], Duration::from_millis(200));
    // a 的同步卡在闸门里（最长 5 秒），调用返回 indexing。
    assert_eq!(ask(&server, &p.work.join("a")).unwrap(), "indexing");
    // 访问 b 淘汰 a：b 不得等 a 的整个同步结束（淘汰在后台完成）。
    let started = std::time::Instant::now();
    assert_eq!(ask(&server, &p.work.join("b")).unwrap(), "indexing");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "b 被无关的 a 拖住了 {:?}",
        started.elapsed()
    );
    // 淘汰完成前 a 的记录保留，请求 a 不会新建第二个实例。
    let created_a = seen
        .lock()
        .unwrap()
        .iter()
        .filter(|(root, _)| *root == resolved(&p.work.join("a")))
        .count();
    assert_eq!(ask(&server, &p.work.join("a")).unwrap(), "indexing");
    assert_eq!(created_a, 1);
    gate.set();
    server.shutdown();
}

#[test]
fn eviction_completes_in_the_background_even_when_idle() {
    let p = projects(&["a", "b"]);
    let fixture = Fixture::default();
    let seen: SeenStates = Arc::default();
    let server = ondemand_server(&p, &fixture, &seen, 1, vec![], Duration::from_secs(2));
    ask(&server, &p.work.join("a")).unwrap();
    ask(&server, &p.work.join("b")).unwrap();
    // 之后没有任何请求：常驻清理线程也要把 a 停掉并清掉记录。
    settle(&server);
    assert_eq!(closes(&fixture, &p.work.join("a")), 1);
    assert_eq!(server.ondemand_indexers().len(), 1);
    server.shutdown();
}

#[test]
fn shutdown_is_bounded_even_with_long_running_syncs() {
    let p = projects(&["a", "b", "c"]);
    let gate = Gate::default();
    let fixture = Fixture {
        gate: Some(gate.clone()),
        gate_wait: Some(Duration::from_secs(30)),
        ..Fixture::default()
    };
    let seen: SeenStates = Arc::default();
    let server = ondemand_server(&p, &fixture, &seen, 1, vec![], Duration::from_millis(100));
    // a 被淘汰后还卡在长同步里（交给清理线程），b 在表里同样卡着。
    assert_eq!(ask(&server, &p.work.join("a")).unwrap(), "indexing");
    assert_eq!(ask(&server, &p.work.join("b")).unwrap(), "indexing");
    assert_eq!(server.stopping_count(), 1);
    let started = std::time::Instant::now();
    server.shutdown();
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_secs(8),
        "shutdown 耗时 {elapsed:?}"
    );
    assert!(
        elapsed >= Duration::from_secs(4),
        "shutdown 没有等到上限 {elapsed:?}"
    );
    assert_eq!(server.stopping_count(), 0);
    gate.set();
}

#[test]
fn shutdown_concurrent_with_evictions_leaves_nothing_behind() {
    let p = projects(&["a", "b", "c"]);
    let fixture = Fixture::default();
    let seen: SeenStates = Arc::default();
    let server = Arc::new(ondemand_server(
        &p,
        &fixture,
        &seen,
        1,
        vec![],
        Duration::from_millis(300),
    ));
    let workers: Vec<_> = (0..4)
        .map(|i| {
            let server = Arc::clone(&server);
            let dirs: Vec<PathBuf> = ["a", "b", "c"].iter().map(|n| p.work.join(n)).collect();
            std::thread::spawn(move || {
                for round in 0..40 {
                    let _ = ask(&server, &dirs[(round + i) % 3]);
                }
            })
        })
        .collect();
    std::thread::sleep(Duration::from_millis(30));
    server.shutdown();
    for worker in workers {
        worker.join().unwrap();
    }
    assert_eq!(server.stopping_count(), 0);
    assert!(server.ondemand_indexers().is_empty());
}

#[test]
fn reaper_spawn_failure_is_a_startup_error() {
    let p = projects(&["a"]);
    let mut opts = options(Duration::from_secs(1));
    opts.ondemand_roots = vec![p.work.clone()];
    opts.ondemand_state_dir = Some(p.states.clone());
    opts.simulate_reaper_spawn_failure = true;
    let err = create_server(&settings(&p.work), opts, Fixture::default().factory())
        .err()
        .expect("启动应当失败");
    assert!(
        err.to_string()
            .contains("cannot start the eviction worker thread"),
        "{err}"
    );
    // 零配置同样需要清理线程。
    let mut opts = options(Duration::from_secs(1));
    opts.workspace_roots = Some(Vec::new());
    opts.ondemand_state_dir = Some(p.states.clone());
    opts.simulate_reaper_spawn_failure = true;
    assert!(create_server(&settings(&p.work), opts, Fixture::default().factory()).is_err());
    // 只有固定工作区时不按需索引，不需要清理线程，不受影响。
    let mut opts = options(Duration::from_secs(1));
    opts.simulate_reaper_spawn_failure = true;
    assert!(create_server(&settings(&p.work), opts, Fixture::default().factory()).is_ok());
}

#[test]
fn blocked_watcher_of_one_evicted_workspace_does_not_delay_cleanup_of_another() {
    let p = projects(&["a", "b", "c"]);
    let watch_gate = Gate::default();
    let fixture = Fixture {
        blocked_watch_a: Some(watch_gate.clone()),
        ..Fixture::default()
    };
    let seen: SeenStates = Arc::default();
    let server = ondemand_server(&p, &fixture, &seen, 1, vec![], Duration::from_secs(2));
    let (a, b, c) = (p.work.join("a"), p.work.join("b"), p.work.join("c"));
    ask(&server, &a).unwrap();
    ask(&server, &b).unwrap(); // 淘汰 a：它的监听回调还卡着
    ask(&server, &c).unwrap(); // 淘汰 b：b 的同步与监听都已空闲
    // b 的清理不能被 a 的监听器拖住（预算远小于监听器的 2 秒等待）。
    let started = std::time::Instant::now();
    while closes(&fixture, &b) == 0 {
        assert!(
            started.elapsed() < Duration::from_millis(1000),
            "b 的清理被 a 的监听器拖住了"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(closes(&fixture, &a), 0);
    // a 的监听器放行后，a 也完成清理。
    watch_gate.set();
    let started = std::time::Instant::now();
    while server.stopping_count() > 0 {
        assert!(started.elapsed() < Duration::from_secs(5));
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(closes(&fixture, &a), 1);
    server.shutdown();
}
