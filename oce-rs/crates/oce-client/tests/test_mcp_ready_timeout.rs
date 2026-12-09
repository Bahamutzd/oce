//! `ready_timeout` 是整个调用的预算：排队等并发名额与就绪等待共用同一个截止时间。
//! - 索引未就绪时，并发调用数超过名额也必须都在约 `ready_timeout` 内返回 `indexing`；
//! - 索引已就绪时，名额被其它检索占用不得错误地返回 `indexing`，而是继续排队后返回检索结果。

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use oce_client::error::ClientResult;
use oce_client::indexer::{
    IgnoreMatcher, IndexerBackend, IndexerRuntime, MatcherFactory, WatchControl, WatchFactory,
};
use oce_client::mcp_server::{BackendFactory, ServerOptions, create_server, serve_transport};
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

struct Runtime {
    gate: Gate,
    retrieve_delay: Duration,
}

impl IndexerRuntime for Runtime {
    fn sync(&mut self) -> ClientResult<()> {
        self.gate.wait();
        Ok(())
    }
    fn sync_paths(&mut self, _: &HashSet<PathBuf>) -> ClientResult<()> {
        Ok(())
    }
    fn retrieve(&mut self, query: &str) -> ClientResult<RetrievalResult> {
        std::thread::sleep(self.retrieve_delay);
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

const CALLS: usize = 12;

/// 并发发出 `CALLS` 个调用，返回每个调用的结构化结果与自发出起的耗时。
async fn run_calls(
    gate: &Gate,
    open_first: bool,
    retrieve_delay: Duration,
    ready_timeout: Duration,
) -> Vec<(Value, Duration)> {
    let tmp = tempfile::tempdir().unwrap();
    let runtime_gate = gate.clone();
    let factory: BackendFactory = Arc::new(move |_: &ClientSettings| IndexerBackend {
        runtime: Box::new(Runtime {
            gate: runtime_gate.clone(),
            retrieve_delay,
        }),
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
        ready_timeout,
        ..ServerOptions::default()
    };
    let server = create_server(&settings, options, factory).unwrap();
    let (client_io, server_io) = tokio::io::duplex(1 << 20);
    let handle = tokio::spawn(serve_transport(server, server_io));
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
    let first = lines.next_line().await.unwrap().expect("initialize 响应");
    assert!(first.contains("\"id\":1"), "{first}");
    if open_first {
        gate.open();
        // 等后台首次同步完成（索引就绪）后再发调用。
        tokio::time::sleep(Duration::from_millis(300)).await;
    }

    let mut payload = String::new();
    for i in 0..CALLS {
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

    let mut results: HashMap<i64, (Value, Duration)> = HashMap::new();
    while results.len() < CALLS {
        let line = tokio::time::timeout(Duration::from_secs(30), lines.next_line())
            .await
            .expect("等待响应超时")
            .unwrap()
            .expect("server 提前关闭");
        let value: Value = serde_json::from_str(&line).unwrap();
        if let Some(id) = value.get("id").and_then(Value::as_i64) {
            results.insert(id, (value, started.elapsed()));
        }
    }
    gate.open();
    drop(write_half);
    drop(lines);
    tokio::time::timeout(Duration::from_secs(10), handle)
        .await
        .expect("server 未在 EOF 后退出")
        .unwrap()
        .unwrap();
    let mut ordered: Vec<(i64, (Value, Duration))> = results.into_iter().collect();
    ordered.sort_by_key(|(id, _)| *id);
    ordered.into_iter().map(|(_, value)| value).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unready_index_returns_indexing_within_budget_even_beyond_permit_limit() {
    let gate = Gate::default();
    let results = run_calls(&gate, false, Duration::ZERO, Duration::from_millis(200)).await;
    let mut slowest = Duration::ZERO;
    for (value, elapsed) in &results {
        let result = &value["result"];
        assert_eq!(result["isError"], false, "{result}");
        let structured = &result["structuredContent"];
        assert_eq!(structured["status"], "indexing", "{result}");
        assert_eq!(
            structured["message"],
            "Workspace indexing is still in progress; retry shortly."
        );
        assert!(structured.get("formatted_retrieval").is_none());
        slowest = slowest.max(*elapsed);
    }
    // 预算 0.2 s；给调度留余量，但必须明显小于「按名额分批后延」的 0.4 s 以上。
    assert!(
        slowest < Duration::from_millis(380),
        "最慢的调用 {slowest:?} 超出 ready_timeout 预算"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ready_index_keeps_queueing_for_permits_and_returns_results() {
    let gate = Gate::default();
    // 每次检索 100 ms、串行：12 个调用总计远超 ready_timeout，但索引已就绪，不得返回 indexing。
    let results = run_calls(
        &gate,
        true,
        Duration::from_millis(100),
        Duration::from_millis(200),
    )
    .await;
    for (i, (value, _)) in results.iter().enumerate() {
        let result = &value["result"];
        assert_eq!(result["isError"], false, "{result}");
        let structured = &result["structuredContent"];
        assert_eq!(structured["status"], "ready", "{result}");
        assert_eq!(structured["formatted_retrieval"], format!("answer:q{i}"));
    }
}
