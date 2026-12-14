//! 同一工作区的检索并发（S12）：检索在锁内取一致快照（租约）后在锁外发远程请求，
//! 同步只在推进 checkpoint 链时与在途检索互斥。
//!
//! - 上下文层：用记录调用的内存替身服务端，验证租约期间链不被推进（对账、上传照常进行）、
//!   检索与同步交错时每次检索拿到的 checkpoint 与 generation 来自同一次提交、404 恢复只重建一次且请求序列不变；
//! - MCP 层：真实运行时 + 本地 HTTP mock（检索慢响应），读读并发开启（默认）时 4 个并发工具调用同时在途、
//!   总耗时接近单个；关闭（`OCE_MCP_PARALLEL_RETRIEVAL=0`）时串行、峰值 1；库的同步入口不占名额、始终串行，
//!   与异步工具调用在受限的 blocking 线程池上混跑不会互相等死。

mod common;

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::MockServer;
use oce_client::context::{ContextOptions, RetrievalScope, WorkspaceContext};
use oce_client::error::{ClientError, ClientResult};
use oce_client::identity::Sha256BlobIdentity;
use oce_client::indexer::{
    IgnoreMatcher, IndexerBackend, MatcherFactory, WatchControl, WatchFactory,
};
use oce_client::mcp_server::{
    BackendFactory, OceMcpServer, ServerOptions, create_server, serve_transport,
};
use oce_client::models::{
    BlobStatusResult, BlobUpload, CheckpointResult, MissingResult, RetrievalResult, UploadResult,
};
use oce_client::ports::BlobApi;
use oce_client::runtime::{ClientRuntime, ClientSettings, InitialSync};
use oce_client::watcher::ChangeCallback;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

// ---------------------------------------------------------------------------------------------
// 上下文层：内存替身服务端
// ---------------------------------------------------------------------------------------------

#[derive(Default)]
struct SeqState {
    known: BTreeSet<String>,
    /// 当前链的版本；`None` 表示服务端没有链（初始或被重置）。token 为 `chain:<版本>`。
    version: Option<u64>,
    next_version: u64,
    in_flight_retrievals: usize,
    /// 推进链时仍有检索在途、或检索途中链被推进的次数（读写互斥被破坏）。
    violations: usize,
    /// 带着服务端已不认识的 checkpoint 发来的检索次数。
    stale_retrievals: usize,
    /// 检索请求带的 checkpoint（`None` 表示按名单检索）。
    retrievals: Vec<Option<String>>,
    /// 增量推进（`checkpoint(Some(..))`）次数。
    advances: usize,
    /// 新建链（`checkpoint(None)`）次数。
    creates: usize,
    uploads: usize,
    /// 全部调用的简要记录（比较请求序列用）。
    log: Vec<String>,
}

/// 内存替身：链版本单调递增（与真实服务端一样 token 带版本），检索有固定延迟，并检测读写互斥。
#[derive(Clone)]
struct SeqApi {
    state: Arc<Mutex<SeqState>>,
    retrieve_delay: Duration,
}

impl SeqApi {
    fn new(retrieve_delay: Duration) -> Self {
        Self {
            state: Arc::default(),
            retrieve_delay,
        }
    }

    fn snapshot<T>(&self, read: impl FnOnce(&SeqState) -> T) -> T {
        read(&self.state.lock().unwrap())
    }

    /// 模拟服务端数据被重置/GC：blob 与链全部丢失。
    fn wipe(&self) {
        let mut state = self.state.lock().unwrap();
        state.known.clear();
        state.version = None;
    }

    fn token(version: u64) -> String {
        format!("chain:{version}")
    }

    fn current_token(state: &SeqState) -> Option<String> {
        state.version.map(Self::token)
    }
}

impl BlobApi for SeqApi {
    fn find_missing(&self, names: &[String]) -> ClientResult<MissingResult> {
        let mut state = self.state.lock().unwrap();
        state.log.push(format!("find_missing:{}", names.len()));
        Ok(MissingResult {
            unknown_blob_names: names
                .iter()
                .filter(|name| !state.known.contains(*name))
                .cloned()
                .collect(),
            nonindexed_blob_names: Vec::new(),
        })
    }

    fn batch_upload(&self, blobs: &[BlobUpload]) -> ClientResult<UploadResult> {
        let mut state = self.state.lock().unwrap();
        state.uploads += 1;
        state.log.push(format!("batch_upload:{}", blobs.len()));
        let names: Vec<String> = blobs.iter().map(|blob| blob.blob_name.clone()).collect();
        state.known.extend(names.iter().cloned());
        Ok(UploadResult { blob_names: names })
    }

    fn blob_status(
        &self,
        names: &[String],
        checkpoint_id: Option<&str>,
    ) -> ClientResult<BlobStatusResult> {
        let mut state = self.state.lock().unwrap();
        state.log.push(format!(
            "blob_status:{}:{}",
            names.len(),
            checkpoint_id.unwrap_or("-")
        ));
        let current = Self::current_token(&state);
        Ok(BlobStatusResult {
            unknown_blob_names: names
                .iter()
                .filter(|name| !state.known.contains(*name))
                .cloned()
                .collect(),
            nonindexed_blob_names: Vec::new(),
            checkpoint_not_found: checkpoint_id.is_some_and(|id| current.as_deref() != Some(id)),
        })
    }

    fn checkpoint(
        &self,
        checkpoint_id: Option<&str>,
        added: &[String],
        deleted: &[String],
    ) -> ClientResult<CheckpointResult> {
        let mut state = self.state.lock().unwrap();
        state.log.push(format!(
            "checkpoint:{}:+{}:-{}",
            checkpoint_id.unwrap_or("-"),
            added.len(),
            deleted.len()
        ));
        match checkpoint_id {
            Some(id) => {
                if state.in_flight_retrievals > 0 {
                    state.violations += 1;
                }
                if Self::current_token(&state).as_deref() != Some(id) {
                    return Err(ClientError::Api {
                        status_code: 404,
                        detail: "checkpoint chain not found (server state lost)".into(),
                    });
                }
                state.advances += 1;
            }
            None => state.creates += 1,
        }
        state.next_version += 1;
        let version = state.next_version;
        state.version = Some(version);
        Ok(CheckpointResult {
            new_checkpoint_id: Self::token(version),
            ..CheckpointResult::default()
        })
    }

    fn retrieve(
        &self,
        query: &str,
        checkpoint_id: Option<&str>,
        added: &[String],
        _deleted: &[String],
    ) -> ClientResult<RetrievalResult> {
        let started_version = {
            let mut state = self.state.lock().unwrap();
            state.retrievals.push(checkpoint_id.map(str::to_string));
            state.log.push(format!(
                "retrieve:{}:{}",
                checkpoint_id.unwrap_or("-"),
                added.len()
            ));
            if checkpoint_id.is_some() && checkpoint_id != Self::current_token(&state).as_deref() {
                state.stale_retrievals += 1;
                return Err(ClientError::Api {
                    status_code: 404,
                    detail: "checkpoint chain not found (server state lost)".into(),
                });
            }
            state.in_flight_retrievals += 1;
            state.version
        };
        std::thread::sleep(self.retrieve_delay);
        let mut state = self.state.lock().unwrap();
        state.in_flight_retrievals -= 1;
        if state.version != started_version {
            state.violations += 1;
        }
        Ok(RetrievalResult {
            formatted_retrieval: format!("{query}@{}", checkpoint_id.unwrap_or("-")),
            elapsed_ms: 0,
        })
    }
}

fn options() -> ContextOptions {
    ContextOptions {
        ready_timeout: Duration::ZERO,
        ..ContextOptions::default()
    }
}

fn open(root: &Path, api: &SeqApi) -> WorkspaceContext {
    WorkspaceContext::open(root, Box::new(api.clone()), options()).unwrap()
}

fn wait_for(what: &str, mut done: impl FnMut() -> bool) {
    let limit = Instant::now() + Duration::from_secs(10);
    while !done() {
        assert!(Instant::now() < limit, "等待超时：{what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn lease_blocks_chain_advance_but_not_reconcile_or_upload() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("a.py"), "a").unwrap();
    let api = SeqApi::new(Duration::ZERO);
    let context = Arc::new(Mutex::new(open(dir.path(), &api)));
    let first = context.lock().unwrap().sync().unwrap();
    assert_eq!(first.checkpoint_id.as_deref(), Some("chain:1"));

    let lease = context
        .lock()
        .unwrap()
        .retrieval_lease(RetrievalScope::Workspace)
        .unwrap();
    assert_eq!(lease.checkpoint_id(), Some("chain:1"));
    let leased_generation = lease.generation();

    fs::write(dir.path().join("b.py"), "bb").unwrap();
    let syncer = {
        let context = Arc::clone(&context);
        std::thread::spawn(move || context.lock().unwrap().sync())
    };
    // 对账与上传不改变链，在租约存活时照常进行；只有推进链要等租约结束。
    wait_for("新文件上传", || api.snapshot(|s| s.uploads) == 2);
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(api.snapshot(|s| s.advances), 0, "租约存活期间链被推进了");
    assert!(!syncer.is_finished());

    // 租约仍按快照检索：服务端链未变，不会 404。
    let result = lease.retrieve("q").unwrap();
    assert_eq!(result.formatted_retrieval, "q@chain:1");
    drop(lease);

    let second = syncer.join().unwrap().unwrap();
    assert_eq!(second.checkpoint_id.as_deref(), Some("chain:2"));
    assert_eq!(api.snapshot(|s| s.advances), 1);
    assert_eq!(api.snapshot(|s| s.violations), 0);

    let next = context
        .lock()
        .unwrap()
        .retrieval_lease(RetrievalScope::Workspace)
        .unwrap();
    assert_eq!(next.checkpoint_id(), Some("chain:2"));
    assert!(next.generation() > leased_generation);
}

#[test]
fn concurrent_leases_and_syncs_keep_snapshots_consistent() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("a.py"), "a").unwrap();
    let api = SeqApi::new(Duration::from_millis(15));
    let context = Arc::new(Mutex::new(open(dir.path(), &api)));
    context.lock().unwrap().sync().unwrap();

    let observed: Arc<Mutex<Vec<(i64, String)>>> = Arc::default();
    let peak = Arc::new(AtomicUsize::new(0));
    let active = Arc::new(AtomicUsize::new(0));
    let readers: Vec<_> = (0..4)
        .map(|reader| {
            let context = Arc::clone(&context);
            let observed = Arc::clone(&observed);
            let peak = Arc::clone(&peak);
            let active = Arc::clone(&active);
            std::thread::spawn(move || {
                for round in 0..20 {
                    // 只在取快照时持有上下文（对应索引器的运行时锁），远程请求在锁外。
                    let lease = context
                        .lock()
                        .unwrap()
                        .retrieval_lease(RetrievalScope::Workspace)
                        .unwrap();
                    let now = active.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(now, Ordering::SeqCst);
                    let checkpoint = lease
                        .checkpoint_id()
                        .expect("同步过的工作区检索必须带 checkpoint")
                        .to_string();
                    let result = lease.retrieve(&format!("r{reader}-{round}")).unwrap();
                    assert_eq!(
                        result.formatted_retrieval,
                        format!("r{reader}-{round}@{checkpoint}")
                    );
                    active.fetch_sub(1, Ordering::SeqCst);
                    observed
                        .lock()
                        .unwrap()
                        .push((lease.generation(), checkpoint));
                }
            })
        })
        .collect();
    let writer = {
        let context = Arc::clone(&context);
        let root = dir.path().to_path_buf();
        std::thread::spawn(move || {
            for round in 0..10 {
                // 每轮长度不同，避免同尺寸改写落在同一 mtime 粒度内被当作未变。
                fs::write(root.join("a.py"), "x".repeat(round + 2)).unwrap();
                context.lock().unwrap().sync().unwrap();
                std::thread::sleep(Duration::from_millis(10));
            }
        })
    };
    for reader in readers {
        reader.join().unwrap();
    }
    writer.join().unwrap();

    assert_eq!(api.snapshot(|s| s.violations), 0, "推进链与在途检索重叠");
    assert_eq!(
        api.snapshot(|s| s.stale_retrievals),
        0,
        "检索用了已被推进的 checkpoint"
    );
    assert!(api.snapshot(|s| s.retrievals.iter().all(Option::is_some)));
    assert_eq!(api.snapshot(|s| s.advances), 10);
    assert!(peak.load(Ordering::SeqCst) >= 2, "读者之间没有并发");
    // 同一 generation 只对应一个 checkpoint，且 generation 越大链版本越新：快照来自同一次提交。
    let mut pairs: Vec<(i64, u64)> = observed
        .lock()
        .unwrap()
        .iter()
        .map(|(generation, token)| {
            let version = token.trim_start_matches("chain:").parse().unwrap();
            (*generation, version)
        })
        .collect();
    pairs.sort();
    pairs.dedup();
    for window in pairs.windows(2) {
        let ((g1, v1), (g2, v2)) = (window[0], window[1]);
        assert!(
            g1 < g2 && v1 < v2,
            "generation 与 checkpoint 不一致：{pairs:?}"
        );
    }
}

/// 服务端丢了链之后，旧路径（`retrieve`）与租约路径（租约 404 → `retrieve_after_lost`）发出的请求序列相同；
/// 多个租约同时遇到 404 时只重建一次。
#[test]
fn lost_checkpoint_recovery_matches_legacy_sequence_and_rebuilds_once() {
    let run = |use_lease: bool| -> (Vec<String>, SeqApi) {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("a.py"), "a").unwrap();
        fs::write(dir.path().join("b.py"), "bb").unwrap();
        let api = SeqApi::new(Duration::ZERO);
        let mut context = open(dir.path(), &api);
        context.sync().unwrap();
        let before = api.snapshot(|s| s.log.len());
        api.wipe();
        let result = if use_lease {
            let lease = context.retrieval_lease(RetrievalScope::Workspace).unwrap();
            let lost = lease.checkpoint_id().unwrap().to_string();
            let error = lease.retrieve("q").unwrap_err();
            assert_eq!(error.status_code(), Some(404));
            drop(lease);
            context
                .retrieve_after_lost("q", RetrievalScope::Workspace, &lost)
                .unwrap()
        } else {
            context.retrieve("q", RetrievalScope::Workspace).unwrap()
        };
        assert_eq!(result.formatted_retrieval, "q@chain:2");
        let log = api.snapshot(|s| s.log[before..].to_vec());
        (log, api)
    };
    let (legacy, _) = run(false);
    let (leased, _) = run(true);
    assert_eq!(legacy, leased);
    assert!(legacy.iter().any(|entry| entry == "checkpoint:-:+2:-0"));

    // 两个租约同时 404：第一个恢复时重建，第二个发现本地已换成新链，直接检索。
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("a.py"), "a").unwrap();
    let api = SeqApi::new(Duration::ZERO);
    let mut context = open(dir.path(), &api);
    context.sync().unwrap();
    let first = context.retrieval_lease(RetrievalScope::Workspace).unwrap();
    let second = context.retrieval_lease(RetrievalScope::Workspace).unwrap();
    api.wipe();
    assert_eq!(first.retrieve("q1").unwrap_err().status_code(), Some(404));
    assert_eq!(second.retrieve("q2").unwrap_err().status_code(), Some(404));
    drop((first, second));
    let creates = api.snapshot(|s| s.creates);
    let one = context
        .retrieve_after_lost("q1", RetrievalScope::Workspace, "chain:1")
        .unwrap();
    let two = context
        .retrieve_after_lost("q2", RetrievalScope::Workspace, "chain:1")
        .unwrap();
    assert_eq!(one.formatted_retrieval, "q1@chain:2");
    assert_eq!(two.formatted_retrieval, "q2@chain:2");
    assert_eq!(api.snapshot(|s| s.creates), creates + 1, "只应重建一次");
}

// ---------------------------------------------------------------------------------------------
// MCP 层：真实运行时 + 本地 HTTP mock，检索慢响应
// ---------------------------------------------------------------------------------------------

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

/// 同步端点即时返回、检索端点固定延迟的 mock；记录检索的最大并发在途数。
fn slow_retrieval_server(
    delay: Duration,
    in_flight: Arc<AtomicUsize>,
    peak: Arc<AtomicUsize>,
) -> MockServer {
    MockServer::start(move |request| match request.path.as_str() {
        "/find-missing" => {
            let body: Value = serde_json::from_str(&request.body).unwrap();
            (
                200,
                json!({"unknown_memory_names": body["mem_object_names"], "nonindexed_blob_names": []})
                    .to_string(),
            )
        }
        "/batch-upload" => {
            let body: Value = serde_json::from_str(&request.body).unwrap();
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
            (200, json!({"blob_names": names}).to_string())
        }
        "/agents/blob-status" => (
            200,
            json!({"unknown_blob_names": [], "nonindexed_blob_names": []}).to_string(),
        ),
        "/checkpoint-blobs" => (200, json!({"new_checkpoint_id": "cp:1"}).to_string()),
        "/agents/codebase-retrieval" => {
            let now = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            peak.fetch_max(now, Ordering::SeqCst);
            std::thread::sleep(delay);
            in_flight.fetch_sub(1, Ordering::SeqCst);
            let body: Value = serde_json::from_str(&request.body).unwrap();
            let answer = format!(
                "{}@{}",
                body["information_request"].as_str().unwrap(),
                body["blobs"]["checkpoint_id"].as_str().unwrap()
            );
            (200, json!({"formatted_retrieval": answer}).to_string())
        }
        _ => (404, "{}".to_string()),
    })
}

/// 一个文件的工作区 + 慢检索 mock 上的 MCP server（启动时阻塞完成初始同步，计时只包含检索）。
struct SlowRetrievalSetup {
    server: MockServer,
    in_flight: Arc<AtomicUsize>,
    peak: Arc<AtomicUsize>,
    _workspace: tempfile::TempDir,
    _state: tempfile::TempDir,
    mcp: OceMcpServer,
}

fn slow_retrieval_mcp(delay: Duration, parallel_retrieval: bool) -> SlowRetrievalSetup {
    let in_flight = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let server = slow_retrieval_server(delay, Arc::clone(&in_flight), Arc::clone(&peak));
    let workspace = tempfile::tempdir().unwrap();
    fs::write(workspace.path().join("main.py"), "print('hi')\n").unwrap();
    let state = tempfile::tempdir().unwrap();
    let settings = ClientSettings {
        root: workspace.path().to_path_buf(),
        api_url: server.url.clone(),
        api_key: "k".to_string(),
        state_path: Some(state.path().join("state.sqlite3")),
        runtime_patterns: Vec::new(),
        upload_concurrency: 1,
        http_timeout: Duration::from_secs(30),
    };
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
        initial_sync: InitialSync::Blocking,
        ready_timeout: Duration::from_secs(10),
        parallel_retrieval,
        ..ServerOptions::default()
    };
    let mcp = create_server(&settings, options, factory).unwrap();
    SlowRetrievalSetup {
        server,
        in_flight,
        peak,
        _workspace: workspace,
        _state: state,
        mcp,
    }
}

/// 经 MCP 协议同时发出 `calls` 个检索工具调用，返回最后一个完成的耗时（并校验每个结果）。
async fn concurrent_mcp_calls(mcp: OceMcpServer, calls: usize) -> Duration {
    concurrent_mcp_calls_with(mcp, calls, async {}).await.0
}

/// 同 [`concurrent_mcp_calls`]，发出调用后与收集响应同时执行 `alongside`，两者都结束后才关闭 server。
async fn concurrent_mcp_calls_with<F: std::future::Future>(
    mcp: OceMcpServer,
    calls: usize,
    alongside: F,
) -> (Duration, F::Output) {
    let (client_io, server_io) = tokio::io::duplex(1 << 20);
    let handle = tokio::spawn(serve_transport(mcp, server_io));
    let (read_half, mut write_half) = tokio::io::split(client_io);
    let mut lines = BufReader::new(read_half).lines();
    let init = json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{
        "protocolVersion":"2025-03-26","capabilities":{},
        "clientInfo":{"name":"t","version":"1"}}});
    let initialized = json!({"jsonrpc":"2.0","method":"notifications/initialized","params":{}});
    write_half
        .write_all(format!("{init}\n{initialized}\n").as_bytes())
        .await
        .unwrap();
    let first = tokio::time::timeout(Duration::from_secs(30), lines.next_line())
        .await
        .expect("initialize 超时")
        .unwrap()
        .expect("initialize 响应");
    assert!(first.contains("\"id\":1"), "{first}");

    let mut payload = String::new();
    for i in 0..calls {
        payload.push_str(
            &json!({"jsonrpc":"2.0","id":100 + i,"method":"tools/call",
                "params":{"name":"codebase-retrieval",
                    "arguments":{"information_request":format!("q{i}")}}})
            .to_string(),
        );
        payload.push('\n');
    }
    let started = Instant::now();
    write_half.write_all(payload.as_bytes()).await.unwrap();
    write_half.flush().await.unwrap();
    let collect = async {
        let mut answers: Vec<(i64, String)> = Vec::new();
        while answers.len() < calls {
            let line = tokio::time::timeout(Duration::from_secs(30), lines.next_line())
                .await
                .expect("等待响应超时")
                .unwrap()
                .expect("server 提前关闭");
            let value: Value = serde_json::from_str(&line).unwrap();
            let Some(id) = value.get("id").and_then(Value::as_i64) else {
                continue;
            };
            let structured = &value["result"]["structuredContent"];
            assert_eq!(structured["status"], "ready", "{value}");
            assert!(structured.get("message").is_none(), "{value}");
            answers.push((
                id,
                structured["formatted_retrieval"]
                    .as_str()
                    .unwrap()
                    .to_string(),
            ));
        }
        (answers, started.elapsed())
    };
    let ((mut answers, last_done), extra) = tokio::join!(collect, alongside);
    drop(write_half);
    drop(lines);
    tokio::time::timeout(Duration::from_secs(10), handle)
        .await
        .expect("server 未在 EOF 后退出")
        .unwrap()
        .unwrap();

    answers.sort();
    for (index, (id, answer)) in answers.iter().enumerate() {
        assert_eq!(*id, 100 + index as i64);
        assert_eq!(answer, &format!("q{index}@cp:1"));
    }
    (last_done, extra)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn four_concurrent_mcp_retrievals_overlap_instead_of_queueing() {
    const DELAY: Duration = Duration::from_millis(500);
    const CALLS: usize = 4;
    // 默认配置即读读并发开启。
    assert!(ServerOptions::default().parallel_retrieval);
    let setup = slow_retrieval_mcp(DELAY, true);
    let last_done = concurrent_mcp_calls(setup.mcp.clone(), CALLS).await;
    // 4 个检索同时在途（每工作区 4 个名额）；串行时最后一个要等 4 × 500 ms。
    assert_eq!(setup.peak.load(Ordering::SeqCst), CALLS, "检索没有同时在途");
    assert!(
        last_done < DELAY * 3,
        "最后一个检索 {last_done:?} 完成，接近串行的 {:?}",
        DELAY * CALLS as u32
    );
    drop(setup.server);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn parallel_retrieval_off_keeps_retrievals_serial() {
    const DELAY: Duration = Duration::from_millis(300);
    const CALLS: usize = 4;
    let setup = slow_retrieval_mcp(DELAY, false);
    let last_done = concurrent_mcp_calls(setup.mcp.clone(), CALLS).await;
    // 关闭时检索全程持有运行时锁：同一时刻只有一个在途，最后一个要等约 4 × 300 ms。
    assert_eq!(setup.peak.load(Ordering::SeqCst), 1, "关闭后检索仍并发");
    assert!(
        last_done >= DELAY * (CALLS as u32 - 1),
        "最后一个检索 {last_done:?} 完成，不像串行"
    );
    assert_eq!(setup.in_flight.load(Ordering::SeqCst), 0);
    drop(setup.server);
}

#[test]
fn blocking_entries_stay_serial_and_take_no_slots() {
    const DELAY: Duration = Duration::from_millis(200);
    let setup = slow_retrieval_mcp(DELAY, true);
    let indexer = setup.mcp.indexers().values().next().cloned().unwrap();
    // 库的同步入口（`codebase_retrieval()` 与公开的 `WorkspaceIndexer::retrieve()`）与 3e12dd8 相同：
    // 在运行时锁内检索，多个线程同时调用也是串行，峰值 1。
    let workers: Vec<_> = (0..6)
        .map(|i| {
            let mcp = setup.mcp.clone();
            let indexer = Arc::clone(&indexer);
            std::thread::spawn(move || {
                let query = format!("q{i}");
                let payload = if i % 2 == 0 {
                    mcp.codebase_retrieval(&query, None).unwrap()
                } else {
                    indexer.retrieve(&query, Duration::from_secs(10)).unwrap()
                };
                assert_eq!(payload.status, "ready", "{payload:?}");
                assert_eq!(
                    payload.formatted_retrieval.as_deref(),
                    Some(format!("q{i}@cp:1").as_str())
                );
            })
        })
        .collect();
    for worker in workers {
        worker.join().unwrap();
    }
    assert_eq!(setup.peak.load(Ordering::SeqCst), 1, "同步入口不该并发");
    assert_eq!(setup.in_flight.load(Ordering::SeqCst), 0);
    setup.mcp.shutdown();
    drop(setup.server);
}

#[test]
fn blocking_and_async_entries_mixed_on_a_small_blocking_pool_do_not_deadlock() {
    const DELAY: Duration = Duration::from_millis(200);
    let setup = slow_retrieval_mcp(DELAY, true);
    // 只有 2 个 blocking 线程：同步调用方按文档放进 spawn_blocking，与 4 个异步工具调用（持有名额后才进 blocking 池）
    // 混跑。同步入口不占名额，不会出现「同步占线程等名额、异步占名额等线程」的循环等待。
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let mcp = setup.mcp.clone();
    // block_on 里的任何 panic（含内部 30 秒超时的 expect）都先接住：必须先有界关闭 runtime 再把失败抛出，
    // 否则 runtime 析构会无限等待卡住的 blocking 任务，测试会挂起而不是失败。
    let finished = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        runtime.block_on(async move {
            tokio::time::timeout(Duration::from_secs(60), async move {
                let sync_mcp = mcp.clone();
                let alongside = async move {
                    let calls: Vec<_> = (0..4)
                        .map(|i| {
                            let mcp = sync_mcp.clone();
                            tokio::task::spawn_blocking(move || {
                                mcp.codebase_retrieval(&format!("q{i}"), None).unwrap()
                            })
                        })
                        .collect();
                    let mut payloads = Vec::new();
                    for call in calls {
                        payloads.push(call.await.unwrap());
                    }
                    payloads
                };
                concurrent_mcp_calls_with(mcp, 4, alongside).await
            })
            .await
        })
    }));
    runtime.shutdown_timeout(Duration::from_secs(5));
    let finished = match finished {
        Ok(finished) => finished,
        Err(panic) => std::panic::resume_unwind(panic),
    };
    let (_, payloads) = finished.expect("同步与异步入口混跑卡住");
    for (i, payload) in payloads.iter().enumerate() {
        assert_eq!(payload.status, "ready", "{payload:?}");
        assert_eq!(
            payload.formatted_retrieval.as_deref(),
            Some(format!("q{i}@cp:1").as_str())
        );
    }
    drop(setup.server);
}
