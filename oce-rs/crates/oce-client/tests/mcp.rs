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
    normcase, overrides_from_args, serve_transport, state_file_name, state_path, tool_definition,
};
use oce_client::models::RetrievalResult;
use oce_client::runtime::{ClientSettings, InitialSync};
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
            gate.wait(Duration::from_secs(5));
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
    fail_sync_paths_once: bool,
    fail_sync: Option<String>,
    ignored: Vec<String>,
    matcher_builds: Arc<AtomicUsize>,
}

impl Fixture {
    fn factory(&self) -> BackendFactory {
        let fixture = self.clone();
        Arc::new(move |settings: &ClientSettings| {
            let watch_factory: WatchFactory =
                Arc::new(|_, _, _| Ok(Box::new(NoopWatch) as Box<dyn WatchControl>));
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
