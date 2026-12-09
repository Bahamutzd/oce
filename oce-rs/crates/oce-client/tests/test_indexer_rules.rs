//! 规则文件（`.gitignore`/`.oceignore`）变更后，索引器的全量同步必须按新规则扫描：
//! 用真实的 `ClientRuntime`（HTTP 走本地 mock 服务）验证，而不是替身运行时。
//! Python 版没有这个缺陷的对应面（它每次都新建 matcher），这是 Rust 版缓存 matcher 带来的问题。

mod common;

use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use common::MockServer;
use oce_client::error::ClientResult;
use oce_client::identity::Sha256BlobIdentity;
use oce_client::indexer::{
    IndexerBackend, IndexerRuntime, WaitStatus, WatchControl, WatchFactory, WorkspaceIndexer,
};
use oce_client::runtime::{ClientRuntime, ClientSettings};
use oce_client::watcher::ChangeCallback;
use serde_json::{Value, json};

struct NoWatch;

impl WatchControl for NoWatch {
    fn stop(&self) {}
    fn join(&mut self, _timeout: Option<Duration>) {}
}

fn no_watch(_: &Path, _: ChangeCallback, _: u64) -> ClientResult<Box<dyn WatchControl>> {
    Ok(Box::new(NoWatch))
}

fn mock_server() -> MockServer {
    MockServer::start(|request| match request.path.as_str() {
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
                .map(|b| {
                    Sha256BlobIdentity
                        .calculate(b["path"].as_str().unwrap(), b["content"].as_str().unwrap())
                        .unwrap()
                })
                .collect();
            (200, json!({"blob_names": names}).to_string())
        }
        "/agents/blob-status" => (
            200,
            json!({"unknown_blob_names": [], "nonindexed_blob_names": []}).to_string(),
        ),
        "/checkpoint-blobs" => (200, json!({"new_checkpoint_id": "cp"}).to_string()),
        _ => (404, "{}".to_string()),
    })
}

fn blob(path: &str, content: &str) -> String {
    Sha256BlobIdentity.calculate(path, content).unwrap()
}

/// 最近一次 checkpoint-blobs 请求的 (added, deleted)。
fn last_checkpoint(server: &MockServer) -> (Vec<String>, Vec<String>) {
    let recorded = server.recorded();
    let request = recorded
        .iter()
        .rev()
        .find(|r| r.path == "/checkpoint-blobs")
        .expect("checkpoint request");
    let body: Value = serde_json::from_str(&request.body).unwrap();
    let list = |key: &str| -> Vec<String> {
        body["blobs"][key]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_string())
            .collect()
    };
    (list("added_blobs"), list("deleted_blobs"))
}

fn wait_ready(indexer: &WorkspaceIndexer) {
    let status = indexer
        .wait_until_ready(Some(Duration::from_secs(30)))
        .unwrap();
    assert_eq!(status, WaitStatus::Ready, "{:?}", indexer.status());
}

#[test]
fn rule_file_change_applies_new_rules_to_full_sync() {
    let server = mock_server();
    let dir = tempfile::tempdir().unwrap();
    let root = oce_client::util::resolve_path(dir.path());
    fs::write(root.join(".gitignore"), "b.py\n").unwrap();
    fs::write(root.join("a.py"), "aaa").unwrap();
    fs::write(root.join("b.py"), "bbb").unwrap();

    let settings = ClientSettings {
        root: root.clone(),
        api_url: server.url.clone(),
        api_key: "k".to_string(),
        state_path: Some(root.join(".oce-client").join("state.sqlite3")),
        runtime_patterns: Vec::new(),
        upload_concurrency: 2,
        http_timeout: Duration::from_secs(30),
    };
    let runtime: Box<dyn IndexerRuntime> = Box::new(ClientRuntime::new(settings.clone()));
    let mut backend = IndexerBackend::with_runtime(runtime);
    // 不启动真实监听：变更通知由测试显式发出，保证确定性。
    backend.watch_factory = Arc::new(no_watch) as WatchFactory;
    let indexer = WorkspaceIndexer::new(settings, backend, 50);
    indexer.start(true).unwrap();
    wait_ready(&indexer);
    let (added, _) = last_checkpoint(&server);
    assert!(added.contains(&blob("a.py", "aaa")));
    assert!(!added.contains(&blob("b.py", "bbb")), "b.py 被旧规则忽略");

    // 改规则：a.py 被忽略，b.py 取消忽略。
    fs::write(root.join(".gitignore"), "a.py\n").unwrap();
    let changed: HashSet<PathBuf> = [root.join(".gitignore")].into_iter().collect();
    indexer.notify_changes(changed);
    wait_ready(&indexer);
    let (added, deleted) = last_checkpoint(&server);
    assert!(
        added.contains(&blob("b.py", "bbb")),
        "取消忽略的文件应被上传: {added:?}"
    );
    assert!(
        deleted.contains(&blob("a.py", "aaa")),
        "新规则忽略的文件应从 checkpoint 删除: {deleted:?}"
    );
    indexer.stop();
}

/// `IndexerRuntime::invalidate_matcher` 在上下文尚未创建时是安全的空操作。
#[test]
fn invalidate_matcher_without_context_is_noop() {
    let dir = tempfile::tempdir().unwrap();
    let settings = ClientSettings {
        root: dir.path().to_path_buf(),
        api_url: "http://127.0.0.1:1".to_string(),
        api_key: "k".to_string(),
        state_path: None,
        runtime_patterns: Vec::new(),
        upload_concurrency: 2,
        http_timeout: Duration::from_secs(1),
    };
    let mut runtime = ClientRuntime::new(settings);
    IndexerRuntime::invalidate_matcher(&mut runtime);
}
