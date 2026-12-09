//! 并发工具调用风暴：进入 `spawn_blocking` 的线程数有界，且每个调用的结果都正确。
//! 独立成一个测试二进制，使 `/proc/self/status` 的线程数不受其它测试干扰。

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use oce_client::error::ClientResult;
use oce_client::indexer::{
    IgnoreMatcher, IndexerBackend, IndexerRuntime, MatcherFactory, WatchControl, WatchFactory,
};
use oce_client::mcp_server::{
    BackendFactory, MAX_CONCURRENT_CALLS_PER_WORKSPACE, ServerOptions, create_server,
    serve_transport,
};
use oce_client::models::RetrievalResult;
use oce_client::runtime::{ClientSettings, InitialSync};
use oce_client::watcher::ChangeCallback;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

#[derive(Clone, Default)]
struct Gate(Arc<(Mutex<bool>, Condvar)>);

impl Gate {
    fn open(&self) {
        *self.0.0.lock().unwrap() = true;
        self.0.1.notify_all();
    }
    fn wait(&self) {
        let (lock, cond) = &*self.0;
        let _ = cond
            .wait_timeout_while(lock.lock().unwrap(), Duration::from_secs(10), |o| !*o)
            .unwrap();
    }
}

struct Runtime(Gate);

impl IndexerRuntime for Runtime {
    fn sync(&mut self) -> ClientResult<()> {
        self.0.wait();
        Ok(())
    }
    fn sync_paths(&mut self, _: &HashSet<PathBuf>) -> ClientResult<()> {
        Ok(())
    }
    fn retrieve(&mut self, query: &str) -> ClientResult<RetrievalResult> {
        Ok(RetrievalResult {
            formatted_retrieval: format!("answer:{query}"),
            elapsed_ms: 1,
        })
    }
    fn close(&mut self) {}
}

struct NoWatch;
impl WatchControl for NoWatch {
    fn stop(&self) {}
    fn join(&mut self, _: Option<Duration>) {}
}
struct AllowAll;
impl IgnoreMatcher for AllowAll {
    fn ignores(&self, _: &str, _: bool) -> bool {
        false
    }
}

fn thread_count() -> usize {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find_map(|l| l.strip_prefix("Threads:").map(|v| v.trim().parse().ok()))
                .flatten()
        })
        .unwrap_or(0)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn concurrent_call_storm_has_bounded_threads_and_correct_results() {
    const CALLS: usize = 200;
    let tmp = tempfile::tempdir().unwrap();
    let gate = Gate::default();
    let runtime_gate = gate.clone();
    let factory: BackendFactory = Arc::new(move |_: &ClientSettings| IndexerBackend {
        runtime: Box::new(Runtime(runtime_gate.clone())),
        watch_factory: Arc::new(|_: &Path, _: ChangeCallback, _: u64| {
            Ok(Box::new(NoWatch) as Box<dyn WatchControl>)
        }) as WatchFactory,
        matcher_factory: Arc::new(|_: &Path, _: &[String]| {
            Arc::new(AllowAll) as Arc<dyn IgnoreMatcher>
        }) as MatcherFactory,
    });
    let settings = ClientSettings {
        root: tmp.path().to_path_buf(),
        api_url: "http://127.0.0.1:1".to_string(),
        api_key: "k".to_string(),
        state_path: None,
        runtime_patterns: Vec::new(),
        upload_concurrency: 1,
        http_timeout: Duration::from_secs(1),
    };
    let options = ServerOptions {
        initial_sync: InitialSync::Background,
        ready_timeout: Duration::from_secs(5),
        ..ServerOptions::default()
    };
    let server = create_server(&settings, options, factory).unwrap();

    let (client_io, server_io) = tokio::io::duplex(1 << 20);
    let handle = tokio::spawn(serve_transport(server, server_io));
    let (read_half, mut write_half) = tokio::io::split(client_io);
    let mut payload = String::new();
    payload.push_str(
        &json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{
        "protocolVersion":"2025-03-26","capabilities":{},
        "clientInfo":{"name":"t","version":"1"}}})
        .to_string(),
    );
    payload.push('\n');
    payload.push_str(
        &json!({"jsonrpc":"2.0","method":"notifications/initialized","params":{}}).to_string(),
    );
    payload.push('\n');
    let baseline = thread_count();
    for i in 0..CALLS {
        payload.push_str(&json!({"jsonrpc":"2.0","id":100 + i,"method":"tools/call",
            "params":{"name":"codebase-retrieval","arguments":{"information_request":format!("q{i}")}}})
            .to_string());
        payload.push('\n');
    }
    write_half.write_all(payload.as_bytes()).await.unwrap();
    write_half.flush().await.unwrap();

    // 索引被卡住期间，所有调用都在等就绪：采样线程数峰值。
    let mut peak = baseline;
    for _ in 0..8 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        peak = peak.max(thread_count());
    }
    gate.open();

    let mut results: std::collections::HashMap<i64, Value> = std::collections::HashMap::new();
    let mut lines = BufReader::new(read_half).lines();
    while results.len() < CALLS + 1 {
        let line = tokio::time::timeout(Duration::from_secs(20), lines.next_line())
            .await
            .expect("等待响应超时")
            .unwrap()
            .expect("server 提前关闭");
        let value: Value = serde_json::from_str(&line).unwrap();
        if let Some(id) = value.get("id").and_then(Value::as_i64) {
            peak = peak.max(thread_count());
            results.insert(id, value);
        }
    }
    for i in 0..CALLS {
        let result = &results[&(100 + i as i64)]["result"];
        assert_eq!(result["isError"], false, "{result}");
        assert_eq!(result["structuredContent"]["status"], "ready", "{result}");
        assert_eq!(
            result["structuredContent"]["formatted_retrieval"],
            format!("answer:q{i}")
        );
    }
    // 线程数增量 <= 并发名额 + 索引线程 + 余量（rmcp 内部任务不额外建线程）；无闸门时会随调用数线性增长到 CALLS 量级。
    let allowed = baseline + MAX_CONCURRENT_CALLS_PER_WORKSPACE + 8;
    assert!(
        peak <= allowed,
        "线程数峰值 {peak} 超过上限 {allowed}（基线 {baseline}）"
    );
    drop(write_half);
    drop(lines);
    tokio::time::timeout(Duration::from_secs(10), handle)
        .await
        .expect("server 未在 EOF 后退出")
        .unwrap()
        .unwrap();
}
