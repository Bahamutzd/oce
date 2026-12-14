//! 移植自 Python `tests/test_core.py`，并补充 Rust 版新增能力（并发上传、就绪退避等）的测试。

mod common;

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{FakeApi, MockServer};
use oce_client::context::{ContextOptions, RetrievalScope, WorkspaceContext};
use oce_client::error::ClientError;
use oce_client::filesystem::LocalFileSource;
use oce_client::http::OceHttpClient;
use oce_client::models::{BlobUpload, FileStatus};
use oce_client::ports::BlobApi;
use serde_json::json;

fn options() -> ContextOptions {
    ContextOptions {
        // 等价于 Python 测试里的 ready_poll_attempts=1：只轮询一次。
        ready_timeout: Duration::ZERO,
        ..ContextOptions::default()
    }
}

fn open(root: &Path, api: &FakeApi, options: ContextOptions) -> WorkspaceContext {
    WorkspaceContext::open(root, Box::new(api.clone()), options).unwrap()
}

#[test]
fn sync_add_modify_delete_and_restore() {
    let dir = tempfile::tempdir().unwrap();
    fs::create_dir_all(dir.path().join("src")).unwrap();
    fs::write(dir.path().join("src/main.py"), "one").unwrap();
    let api = FakeApi::default();
    let mut context = open(dir.path(), &api, options());
    let first = context.sync().unwrap();
    assert_eq!(first.checkpoint_id.as_deref(), Some("chain:1"));
    let old_name = first.added_blobs[0].clone();
    // 改成长度不同的内容：同尺寸改写可能落在同一 mtime 粒度内，会被「未改动」快速路径跳过
    // （该路径按 (size, mtime_ns) 判定），与本次要验证的变更检测无关，故刻意避开。
    fs::write(dir.path().join("src/main.py"), "two-two").unwrap();
    let second = context.sync().unwrap();
    assert!(second.deleted_blobs.contains(&old_name));
    assert_eq!(second.added_blobs.len(), 1);
    fs::remove_file(dir.path().join("src/main.py")).unwrap();
    let third = context.sync().unwrap();
    assert!(third.deleted_blobs.contains(&second.added_blobs[0]));
}

#[test]
fn incremental_sync_does_not_reread_unchanged_files() {
    let dir = tempfile::tempdir().unwrap();
    let root = oce_client::util::resolve_path(dir.path());
    let first_path = root.join("first.py");
    let second_path = root.join("second.py");
    fs::write(&first_path, "one").unwrap();
    fs::write(&second_path, "two").unwrap();
    let log: Arc<Mutex<Vec<PathBuf>>> = Arc::new(Mutex::new(Vec::new()));
    let api = FakeApi::default();
    let mut opts = options();
    opts.file_source = LocalFileSource::new().with_read_log(Arc::clone(&log));
    {
        let mut context = open(&root, &api, opts.clone());
        context.sync().unwrap();
        // 对账读 2 个文件；上传阶段按需再读一次（Rust 版不把内容暂存进状态库）。
        let after_first = log.lock().unwrap().len();
        assert!(after_first >= 2);
        assert!(
            context
                .snapshot()
                .unwrap()
                .files
                .values()
                .all(|record| record.content.is_none())
        );

        context.sync().unwrap();
        assert_eq!(log.lock().unwrap().len(), after_first);

        fs::write(&first_path, "one changed").unwrap();
        let before = log.lock().unwrap().len();
        let second_reads = |log: &Arc<Mutex<Vec<PathBuf>>>| {
            log.lock()
                .unwrap()
                .iter()
                .filter(|p| **p == second_path)
                .count()
        };
        let second_before = second_reads(&log);
        context.sync_paths(&[PathBuf::from("first.py")]).unwrap();
        assert_eq!(log.lock().unwrap()[before], first_path);
        assert_eq!(second_reads(&log), second_before);
    }

    // 重启后（状态库已持久化）不应该再读任何文件。
    log.lock().unwrap().clear();
    let mut restarted = open(&root, &api, opts);
    restarted.sync().unwrap();
    assert!(log.lock().unwrap().is_empty());
}

#[test]
fn upload_failure_does_not_advance_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("a.py"), "x").unwrap();
    let api = FakeApi::default();
    let mut context = open(dir.path(), &api, options());
    api.state.lock().unwrap().fail_upload = true;
    assert!(context.sync().is_err());
    assert!(context.snapshot().unwrap().checkpoint_id.is_none());
    let pending = context.state().pending_outbox().unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].status, "failed");
    assert_eq!(pending[0].last_error.as_deref(), Some("upload failed"));
}

#[test]
fn service_hash_mismatch_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("a.py"), "x").unwrap();
    let api = FakeApi::default();
    api.state.lock().unwrap().bogus_upload_result = true;
    let mut context = open(dir.path(), &api, options());
    let error = context.sync().unwrap_err();
    assert!(
        matches!(error, ClientError::BlobCompatibility(_)),
        "{error}"
    );
    assert!(error.to_string().starts_with("batch-upload returned ['000"));
}

#[test]
fn explicit_overlay_survives_disk_reconcile() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("a.py"), "disk").unwrap();
    let api = FakeApi::default();
    let mut context = open(dir.path(), &api, options());
    context.observe_file("a.py", "unsaved").unwrap();
    context.reconcile().unwrap();
    let record = context.snapshot().unwrap().files["a.py"].clone();
    assert_eq!(record.source, "explicit");
    assert_eq!(record.content.as_deref(), Some("unsaved"));
    context.remove_file("a.py").unwrap();
    assert_eq!(
        context.snapshot().unwrap().files["a.py"].status,
        FileStatus::Deleted
    );
}

#[test]
fn explicit_content_is_uploaded_instead_of_disk() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("a.py"), "disk").unwrap();
    let api = FakeApi::default();
    let mut context = open(dir.path(), &api, options());
    context.observe_file("a.py", "unsaved").unwrap();
    context.sync().unwrap();
    let state = api.state.lock().unwrap();
    assert_eq!(state.upload_calls.len(), 1);
    assert_eq!(state.upload_calls[0][0].content, "unsaved");
}

#[test]
fn observe_validates_paths_and_content() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join(".gitignore"), "*.log\n").unwrap();
    let api = FakeApi::default();
    let mut context = open(dir.path(), &api, options());
    let message = |result: Result<(), ClientError>| result.unwrap_err().to_string();
    assert_eq!(
        message(context.observe_file("app.log", "x")),
        "path is ignored: app.log"
    );
    assert_eq!(
        message(context.observe_file("../x.py", "x")),
        "invalid workspace-relative path: ../x.py"
    );
    assert!(
        message(context.observe_file("/definitely/elsewhere.py", "x"))
            .starts_with("path is outside workspace")
    );
    assert_eq!(
        message(context.observe_file("a.py", "a\0b")),
        "binary content is not supported"
    );
    assert_eq!(
        message(context.observe_file("a.py", &"x".repeat(1_048_577))),
        "file exceeds 1048576 bytes"
    );
    // ./ 前缀与重复斜杠会被规整。
    context.observe_file("./src//a.py", "x").unwrap();
    assert!(context.snapshot().unwrap().files.contains_key("src/a.py"));
}

#[test]
fn checkpoint_chain_loss_rebuilds_from_scratch() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("a.py"), "x").unwrap();
    let api = FakeApi::default();
    let mut context = open(dir.path(), &api, options());
    context.sync().unwrap();
    // 服务端丢了链：下一次增量 checkpoint 返回 404，客户端应从零重建当前工作区。
    {
        let mut state = api.state.lock().unwrap();
        state.checkpoint_id = None;
    }
    fs::write(dir.path().join("b.py"), "y").unwrap();
    let result = context.sync().unwrap();
    assert_eq!(result.checkpoint_id.as_deref(), Some("chain:1"));
    let state = api.state.lock().unwrap();
    let last = state.checkpoint_calls.last().unwrap();
    assert_eq!(last.0, None);
    assert_eq!(last.1.len(), 2);
}

#[test]
fn retrieve_syncs_first_and_uses_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("a.py"), "x").unwrap();
    let api = FakeApi::default();
    let mut context = open(dir.path(), &api, options());
    let result = context.retrieve("q", RetrievalScope::Workspace).unwrap();
    assert_eq!(result.formatted_retrieval, "q:chain:1");
    // 已同步后不再重复同步。
    let calls_before = api.state.lock().unwrap().checkpoint_calls.len();
    context.retrieve("q", RetrievalScope::WorkingSet).unwrap();
    assert_eq!(
        api.state.lock().unwrap().checkpoint_calls.len(),
        calls_before
    );
}

#[test]
fn upload_batches_respect_count_and_byte_limits() {
    let dir = tempfile::tempdir().unwrap();
    for index in 0..7 {
        fs::write(dir.path().join(format!("f{index}.py")), "x".repeat(10)).unwrap();
    }
    let api = FakeApi::default();
    let mut opts = options();
    opts.max_upload_blobs = 3;
    opts.upload_concurrency = 1;
    let mut context = open(dir.path(), &api, opts.clone());
    context.sync().unwrap();
    let sizes: Vec<usize> = api
        .state
        .lock()
        .unwrap()
        .upload_calls
        .iter()
        .map(Vec::len)
        .collect();
    assert_eq!(sizes, vec![3, 3, 1]);

    // 按字节切：每个 blob = 路径(5) + 内容(10) = 15 字节，上限 40 → 每批最多 2 个。
    let dir2 = tempfile::tempdir().unwrap();
    for index in 0..5 {
        fs::write(dir2.path().join(format!("f{index}.p")), "x".repeat(10)).unwrap();
    }
    let api2 = FakeApi::default();
    let mut opts2 = options();
    opts2.max_upload_bytes = 40;
    opts2.upload_concurrency = 1;
    let mut context2 = open(dir2.path(), &api2, opts2);
    context2.sync().unwrap();
    let sizes: Vec<usize> = api2
        .state
        .lock()
        .unwrap()
        .upload_calls
        .iter()
        .map(Vec::len)
        .collect();
    assert_eq!(sizes, vec![2, 2, 1]);
}

#[test]
fn concurrent_upload_uploads_everything_in_parallel() {
    let dir = tempfile::tempdir().unwrap();
    for index in 0..24 {
        fs::write(
            dir.path().join(format!("f{index:02}.py")),
            format!("v{index}"),
        )
        .unwrap();
    }
    let api = FakeApi::default();
    api.state.lock().unwrap().upload_delay = Some(Duration::from_millis(60));
    let mut opts = options();
    opts.max_upload_blobs = 2;
    opts.upload_concurrency = 4;
    let mut context = open(dir.path(), &api, opts);
    let result = context.sync().unwrap();
    assert_eq!(result.uploaded_blob_names.len(), 24);
    let state = api.state.lock().unwrap();
    assert_eq!(state.upload_calls.len(), 12);
    assert!(
        state.batch_max_in_flight > 1,
        "并发度应大于 1，实际 {}",
        state.batch_max_in_flight
    );
    assert!(state.batch_max_in_flight <= 4);
}

#[test]
fn failed_batch_stops_new_batches_and_marks_outbox_failed() {
    let dir = tempfile::tempdir().unwrap();
    for index in 0..30 {
        fs::write(
            dir.path().join(format!("f{index:02}.py")),
            format!("v{index}"),
        )
        .unwrap();
    }
    let api = FakeApi::default();
    {
        let mut state = api.state.lock().unwrap();
        state.fail_upload_on_call = Some(1);
        state.upload_delay = Some(Duration::from_millis(40));
    }
    let mut opts = options();
    opts.max_upload_blobs = 1;
    opts.upload_concurrency = 3;
    let mut context = open(dir.path(), &api, opts);
    let error = context.sync().unwrap_err();
    assert_eq!(error.to_string(), "upload failed");
    let state = api.state.lock().unwrap();
    // 30 个批次里失败之后只应有少量在途批次完成，绝不会把剩下的都发出去。
    assert!(
        state.upload_counter < 10,
        "已发批次数 {}",
        state.upload_counter
    );
    drop(state);
    assert!(context.snapshot().unwrap().checkpoint_id.is_none());
    assert_eq!(
        context.state().pending_outbox().unwrap()[0].status,
        "failed"
    );
    // 重试可以完成（已上传的批次不会重复上传）。
    {
        let mut state = api.state.lock().unwrap();
        state.fail_upload_on_call = None;
        state.upload_delay = None;
    }
    let result = context.sync().unwrap();
    assert_eq!(result.checkpoint_id.as_deref(), Some("chain:1"));
    assert!(
        context
            .state()
            .pending_outbox()
            .unwrap()
            .iter()
            .all(|r| r.status == "superseded")
    );
}

#[test]
fn wait_ready_polls_with_backoff_until_indexed() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("a.py"), "x").unwrap();
    let api = FakeApi::default();
    api.state.lock().unwrap().nonindexed_polls = 3;
    let mut opts = options();
    opts.ready_timeout = Duration::from_secs(10);
    opts.ready_poll_initial = Duration::from_millis(5);
    opts.ready_poll_max = Duration::from_millis(20);
    let mut context = open(dir.path(), &api, opts);
    context.sync().unwrap();
    assert_eq!(api.state.lock().unwrap().status_calls.len(), 4);
}

#[test]
fn wait_ready_times_out_with_python_message() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("a.py"), "x").unwrap();
    let api = FakeApi::default();
    api.state.lock().unwrap().nonindexed_polls = usize::MAX;
    let mut opts = options();
    opts.ready_timeout = Duration::from_millis(60);
    opts.ready_poll_initial = Duration::from_millis(5);
    opts.ready_poll_max = Duration::from_millis(10);
    let mut context = open(dir.path(), &api, opts);
    let error = context.sync().unwrap_err();
    assert!(matches!(error, ClientError::Timeout(_)));
    assert!(
        error
            .to_string()
            .starts_with("blobs did not become ready: ['")
    );
    assert!(context.snapshot().unwrap().checkpoint_id.is_none());
}

#[test]
fn blob_status_is_queried_in_chunks_of_max_find_missing() {
    let dir = tempfile::tempdir().unwrap();
    for index in 0..25 {
        fs::write(
            dir.path().join(format!("f{index:02}.py")),
            format!("v{index}"),
        )
        .unwrap();
    }
    let api = FakeApi::default();
    let mut opts = options();
    opts.max_find_missing = 10;
    let mut context = open(dir.path(), &api, opts);
    context.sync().unwrap();
    assert_eq!(api.state.lock().unwrap().status_calls, vec![10, 10, 5]);
}

#[test]
fn admission_failures_remove_previously_indexed_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a.py");
    fs::write(&path, "text").unwrap();
    let api = FakeApi::default();
    let mut context = open(dir.path(), &api, options());
    context.sync().unwrap();
    // 文件变成二进制：不应继续按旧内容被索引。
    fs::write(&path, b"bi\0nary").unwrap();
    let result = context.sync().unwrap();
    assert_eq!(result.deleted_blobs.len(), 1);
    assert!(result.added_blobs.is_empty());
}

#[test]
fn reconcile_paths_handles_deleted_directory_and_rule_files() {
    let dir = tempfile::tempdir().unwrap();
    let root = oce_client::util::resolve_path(dir.path());
    fs::create_dir_all(root.join("pkg")).unwrap();
    fs::write(root.join("pkg/a.py"), "a").unwrap();
    fs::write(root.join("keep.py"), "k").unwrap();
    let api = FakeApi::default();
    let mut context = open(&root, &api, options());
    context.sync().unwrap();
    fs::remove_dir_all(root.join("pkg")).unwrap();
    let snapshot = context.reconcile_paths(&[root.join("pkg")]).unwrap();
    assert_eq!(snapshot.files["pkg/a.py"].status, FileStatus::Deleted);
    assert_eq!(snapshot.files["keep.py"].status, FileStatus::Present);

    // 新写入的 .gitignore 改写规则后，被忽略的已索引文件会被标记删除。
    fs::write(root.join(".gitignore"), "keep.py\n").unwrap();
    let snapshot = context.reconcile_paths(&[root.join(".gitignore")]).unwrap();
    assert_eq!(snapshot.files["keep.py"].status, FileStatus::Deleted);
}

#[test]
fn state_store_is_shared_with_python_layout() {
    // 旧版（Python）把磁盘文件内容暂存在 files.content 里：Rust 版读到时照常使用，并在提交后清空。
    let dir = tempfile::tempdir().unwrap();
    let root = oce_client::util::resolve_path(dir.path());
    fs::write(root.join("a.py"), "disk text").unwrap();
    let api = FakeApi::default();
    {
        let mut context = open(&root, &api, options());
        context.sync().unwrap();
    }
    let db = root.join(".oce-client/state.sqlite3");
    let conn = rusqlite::Connection::open(&db).unwrap();
    let tables: Vec<String> = conn
        .prepare("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(tables, vec!["files", "meta", "outbox_operations"]);
    let keys: Vec<String> = conn
        .prepare("SELECT key FROM meta ORDER BY key")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(
        keys,
        vec!["checkpoint_id", "generation", "synced_generation"]
    );
    let status: String = conn
        .query_row("SELECT status FROM outbox_operations", [], |row| row.get(0))
        .unwrap();
    assert_eq!(status, "complete");
    drop(conn);
}

// ---------------------------------------------------------------------------------------------
// HTTP 适配器（对应 Python test_http_adapter_uses_oce_payloads，外加错误文本与解析）
// ---------------------------------------------------------------------------------------------

#[test]
fn http_adapter_uses_oce_payloads() {
    let server = MockServer::start(|request| {
        if request.path == "/batch-upload" {
            (200, json!({"blob_names": ["a".repeat(64)]}).to_string())
        } else {
            (
                200,
                json!({"unknown_memory_names": [], "nonindexed_blob_names": []}).to_string(),
            )
        }
    });
    let api = OceHttpClient::new(&server.url, "secret", Duration::from_secs(10));
    let result = api
        .batch_upload(&[BlobUpload {
            path: "a.py".into(),
            content: "x".into(),
            blob_name: "a".repeat(64),
        }])
        .unwrap();
    assert_eq!(result.blob_names, vec!["a".repeat(64)]);
    let recorded = server.recorded();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].path, "/batch-upload");
    let body: serde_json::Value = serde_json::from_str(&recorded[0].body).unwrap();
    assert_eq!(body, json!({"blobs": [{"path": "a.py", "content": "x"}]}));
    assert_eq!(recorded[0].headers["authorization"], "Bearer secret");
    assert!(recorded[0].headers["user-agent"].starts_with("oce-client/"));
    assert_eq!(recorded[0].headers["content-type"], "application/json");
}

#[test]
fn http_adapter_request_bodies_and_responses() {
    let server = MockServer::start(|request| {
        match request.path.as_str() {
        "/find-missing" => (
            200,
            json!({"unknown_memory_names": ["u1"], "nonindexed_blob_names": ["n1"]}).to_string(),
        ),
        "/agents/blob-status" => (
            200,
            json!({"unknown_blob_names": [], "nonindexed_blob_names": ["n2"], "checkpoint_not_found": true})
                .to_string(),
        ),
        "/checkpoint-blobs" => (200, json!({"new_checkpoint_id": "cp-9"}).to_string()),
        "/agents/codebase-retrieval" => {
            (200, json!({"formatted_retrieval": "结果 ✓"}).to_string())
        }
        _ => (404, json!({"detail": "nope"}).to_string()),
    }
    });
    let api = OceHttpClient::new(&format!("{}/", server.url), "k", Duration::from_secs(10));
    let missing = api.find_missing(&["a".into(), "b".into()]).unwrap();
    assert_eq!(missing.unknown_blob_names, vec!["u1"]);
    assert_eq!(missing.nonindexed_blob_names, vec!["n1"]);
    let status = api.blob_status(&["a".into()], None).unwrap();
    assert!(status.checkpoint_not_found);
    assert_eq!(status.nonindexed_blob_names, vec!["n2"]);
    let checkpoint = api
        .checkpoint(Some("cp-1"), &["x".into()], &["y".into()])
        .unwrap();
    assert_eq!(checkpoint.new_checkpoint_id, "cp-9");
    let retrieved = api.retrieve("how?", None, &["z".into()], &[]).unwrap();
    assert_eq!(retrieved.formatted_retrieval, "结果 ✓");

    let bodies: Vec<serde_json::Value> = server
        .recorded()
        .iter()
        .map(|r| serde_json::from_str(&r.body).unwrap())
        .collect();
    assert_eq!(bodies[0], json!({"mem_object_names": ["a", "b"]}));
    assert_eq!(
        bodies[1],
        json!({"blobs": {"checkpoint_id": "", "added_blobs": ["a"], "deleted_blobs": []}})
    );
    assert_eq!(
        bodies[2],
        json!({"blobs": {"checkpoint_id": "cp-1", "added_blobs": ["x"], "deleted_blobs": ["y"]}})
    );
    assert_eq!(
        bodies[3],
        json!({
            "information_request": "how?",
            "blobs": {"checkpoint_id": "", "added_blobs": ["z"], "deleted_blobs": []},
            "chat_history": [],
        })
    );
}

#[test]
fn http_adapter_error_texts_match_python() {
    let server = MockServer::start(|request| match request.path.as_str() {
        "/find-missing" => (401, json!({"detail": "bad key"}).to_string()),
        "/batch-upload" => (
            422,
            json!({"detail": [{"loc": ["body"], "msg": "x"}]}).to_string(),
        ),
        "/checkpoint-blobs" => (500, "plain text failure".to_string()),
        "/agents/blob-status" => (400, json!({"other": 1}).to_string()),
        _ => (200, "[1, 2]".to_string()),
    });
    let api = OceHttpClient::new(&server.url, "k", Duration::from_secs(10));
    let error = api.find_missing(&[]).unwrap_err();
    assert_eq!(error.to_string(), "OCE API request failed (401): bad key");
    assert_eq!(error.status_code(), Some(401));
    let error = api.batch_upload(&[]).unwrap_err();
    assert_eq!(
        error.to_string(),
        "OCE API request failed (422): [{'loc': ['body'], 'msg': 'x'}]"
    );
    let error = api.checkpoint(None, &[], &[]).unwrap_err();
    assert_eq!(
        error.to_string(),
        "OCE API request failed (500): plain text failure"
    );
    let error = api.blob_status(&[], None).unwrap_err();
    assert_eq!(
        error.to_string(),
        "OCE API request failed (400): {\"other\":1}"
    );
    let error = api.retrieve("q", None, &[], &[]).unwrap_err();
    assert_eq!(
        error.to_string(),
        "OCE API request failed (200): response must be a JSON object"
    );
}

#[test]
fn http_adapter_reports_transport_errors() {
    // 端口未监听：返回 Transport 错误而不是 panic。
    let api = OceHttpClient::new("http://127.0.0.1:1", "k", Duration::from_secs(2));
    let error = api.find_missing(&[]).unwrap_err();
    assert!(matches!(error, ClientError::Transport(_)), "{error}");
}

#[test]
fn full_sync_against_http_mock() {
    let server = MockServer::start(|request| match request.path.as_str() {
        "/find-missing" => {
            let body: serde_json::Value = serde_json::from_str(&request.body).unwrap();
            (
                200,
                json!({"unknown_memory_names": body["mem_object_names"], "nonindexed_blob_names": []})
                    .to_string(),
            )
        }
        "/batch-upload" => {
            let body: serde_json::Value = serde_json::from_str(&request.body).unwrap();
            let names: Vec<String> = body["blobs"]
                .as_array()
                .unwrap()
                .iter()
                .map(|b| {
                    oce_client::identity::Sha256BlobIdentity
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
        "/checkpoint-blobs" => (200, json!({"new_checkpoint_id": "cp-1"}).to_string()),
        _ => (404, "{}".to_string()),
    });
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("中文.py"), "你好\r\n").unwrap();
    fs::write(dir.path().join("empty.txt"), "").unwrap();
    let api = OceHttpClient::new(&server.url, "k", Duration::from_secs(10));
    let mut context =
        WorkspaceContext::open(dir.path(), Box::new(api), ContextOptions::default()).unwrap();
    let result = context.sync().unwrap();
    assert_eq!(result.checkpoint_id.as_deref(), Some("cp-1"));
    assert_eq!(result.uploaded_blob_names.len(), 2);
    let paths: Vec<String> = server.recorded().iter().map(|r| r.path.clone()).collect();
    assert_eq!(
        paths,
        vec![
            "/find-missing",
            "/batch-upload",
            "/agents/blob-status",
            "/checkpoint-blobs"
        ]
    );
}

// ---------------------------------------------------------------------------------------------
// 服务端被重置/GC 后的恢复（Python 版同样存在：旧 checkpoint 404 后只重建链、不重传 blob；
// 无变化时永不验证 checkpoint；检索遇到失效 checkpoint 一直报错）
// ---------------------------------------------------------------------------------------------

fn write_two_files(root: &Path) {
    fs::write(root.join("a.py"), "aaa").unwrap();
    fs::write(root.join("b.py"), "bbb-bbb").unwrap();
}

fn current_blob_names(context: &WorkspaceContext) -> std::collections::BTreeSet<String> {
    context
        .snapshot()
        .unwrap()
        .files
        .values()
        .filter_map(|record| record.blob_name.clone())
        .collect()
}

#[test]
fn changed_sync_after_server_reset_reuploads_all_blobs() {
    let dir = tempfile::tempdir().unwrap();
    write_two_files(dir.path());
    let api = FakeApi::default();
    let mut context = open(dir.path(), &api, options());
    context.sync().unwrap();
    api.wipe();
    // 服务端已丢失全部数据；本地只有一个新文件有变化，但已同步的文件也必须补传。
    fs::write(dir.path().join("c.py"), "ccc-ccc-ccc").unwrap();
    let result = context.sync().unwrap();
    let names = current_blob_names(&context);
    assert_eq!(names.len(), 3);
    let state = api.state.lock().unwrap();
    assert_eq!(state.known, names, "全部当前 blob 都应重新上传");
    assert_eq!(state.checkpoint_members, names);
    assert_eq!(result.checkpoint_id.as_deref(), Some("chain-e1:1"));
    assert_eq!(result.uploaded_blob_names.len(), 3);
}

/// 查缺之后、checkpoint 之前服务端清理掉了一个已存在的 blob：checkpoint 响应列出它（`missing_blob_names`），
/// 客户端补传本地文件、等就绪，链不必重建；补传的名字计入本次上传。
#[test]
fn checkpoint_missing_blobs_are_reuploaded() {
    let dir = tempfile::tempdir().unwrap();
    write_two_files(dir.path());
    let api = FakeApi::default();
    let mut context = open(dir.path(), &api, options());
    let first = context.sync().unwrap();
    let names = current_blob_names(&context);
    let lost = names.iter().next().unwrap().clone();
    {
        let mut state = api.state.lock().unwrap();
        // 服务端清理掉了它（链里仍登记着）。
        state.known.remove(&lost);
        state.report_missing = true;
    }
    fs::write(dir.path().join("c.py"), "ccc-ccc-ccc").unwrap();
    let uploads_before = api.state.lock().unwrap().upload_calls.len();
    let result = context.sync().unwrap();
    assert_eq!(
        result.checkpoint_id.as_deref(),
        Some("chain:2"),
        "推进原链，不重建"
    );
    assert_ne!(result.checkpoint_id, first.checkpoint_id);
    assert!(
        result.uploaded_blob_names.contains(&lost),
        "缺失的 blob 被补传"
    );
    assert_eq!(result.uploaded_blob_names.len(), 2, "新文件 + 补传");
    let state = api.state.lock().unwrap();
    assert_eq!(state.upload_calls.len(), uploads_before + 2);
    let all = current_blob_names(&context);
    assert_eq!(state.known, all, "服务端重新拥有全部 blob");
    assert_eq!(state.checkpoint_members, all);
}

#[test]
fn unchanged_sync_detects_lost_checkpoint_and_rebuilds() {
    let dir = tempfile::tempdir().unwrap();
    write_two_files(dir.path());
    let api = FakeApi::default();
    let mut context = open(dir.path(), &api, options());
    assert_eq!(
        context.sync().unwrap().checkpoint_id.as_deref(),
        Some("chain:1")
    );
    // 无文件变化的同步：checkpoint 仍在时不上传、不新建链。
    let calls_before = api.state.lock().unwrap().checkpoint_calls.len();
    let steady = context.sync().unwrap();
    assert_eq!(steady.checkpoint_id.as_deref(), Some("chain:1"));
    assert!(steady.uploaded_blob_names.is_empty());
    assert_eq!(
        api.state.lock().unwrap().checkpoint_calls.len(),
        calls_before
    );

    api.wipe();
    let rebuilt = context.sync().unwrap();
    assert_eq!(rebuilt.checkpoint_id.as_deref(), Some("chain-e1:1"));
    let names = current_blob_names(&context);
    let state = api.state.lock().unwrap();
    assert_eq!(state.known, names);
    assert_eq!(state.checkpoint_members, names);
    drop(state);
    assert_eq!(
        context.snapshot().unwrap().checkpoint_id.as_deref(),
        Some("chain-e1:1")
    );
}

#[test]
fn retrieve_with_lost_checkpoint_resyncs_and_retries_once() {
    let dir = tempfile::tempdir().unwrap();
    write_two_files(dir.path());
    let api = FakeApi::default();
    let mut context = open(dir.path(), &api, options());
    context.sync().unwrap();
    api.wipe();
    let result = context.retrieve("q", RetrievalScope::Workspace).unwrap();
    assert_eq!(result.formatted_retrieval, "q:chain-e1:1");
    let names = current_blob_names(&context);
    assert_eq!(api.state.lock().unwrap().known, names);
    let calls = api.state.lock().unwrap().retrieve_calls.clone();
    assert_eq!(
        calls,
        vec![Some("chain:1".to_string()), Some("chain-e1:1".to_string())]
    );
}

// ---------------------------------------------------------------------------------------------
// remove_file 的显式删除必须保留到同步落盘为止（Python 版同样存在：墓碑记为 filesystem，对账会把仍在磁盘上的文件读回）
// ---------------------------------------------------------------------------------------------

#[test]
fn explicit_remove_survives_reconcile_until_synced() {
    let dir = tempfile::tempdir().unwrap();
    write_two_files(dir.path());
    let api = FakeApi::default();
    let mut context = open(dir.path(), &api, options());
    let first = context.sync().unwrap();
    assert_eq!(first.added_blobs.len(), 2);
    let a_blob = context.snapshot().unwrap().files["a.py"]
        .blob_name
        .clone()
        .unwrap();

    context.remove_file("a.py").unwrap();
    // 同步完成之前的任意次对账都不能把磁盘上仍存在的 a.py 读回。
    context.reconcile().unwrap();
    context.reconcile_paths(&[dir.path().join("a.py")]).unwrap();
    assert_eq!(
        context.snapshot().unwrap().files["a.py"].status,
        FileStatus::Deleted
    );
    // 同步失败（checkpoint 报错）后重试，删除依然保留。
    api.state.lock().unwrap().fail_checkpoint = true;
    assert!(context.sync().is_err());
    api.state.lock().unwrap().fail_checkpoint = false;
    let second = context.sync().unwrap();
    assert_eq!(second.deleted_blobs, vec![a_blob.clone()]);
    assert!(second.added_blobs.is_empty());
    let members = api.state.lock().unwrap().checkpoint_members.clone();
    assert!(!members.contains(&a_blob));
    assert_eq!(members.len(), 1);
}

// ---------------------------------------------------------------------------------------------
// 状态库放在工作区内：不能被扫描，也不能触发「监听 -> 同步 -> 写库 -> 再监听」的循环
// （Python 版同样存在：只排除 .git 与 .oce-client 目录）
// ---------------------------------------------------------------------------------------------

#[test]
fn state_files_inside_workspace_are_never_scanned() {
    let dir = tempfile::tempdir().unwrap();
    let root = oce_client::util::resolve_path(dir.path());
    fs::write(root.join("a.py"), "aaa").unwrap();
    let state_path = root.join("state").join("state.sqlite3");
    let log: Arc<Mutex<Vec<PathBuf>>> = Arc::new(Mutex::new(Vec::new()));
    let options = ContextOptions {
        state_path: Some(state_path.clone()),
        file_source: LocalFileSource::new().with_read_log(Arc::clone(&log)),
        ..options()
    };
    let api = FakeApi::default();
    let mut context = open(&root, &api, options);
    // 辅助文件在真实运行时会随 WAL 出现；这里手工造出来确认也被排除。
    fs::write(root.join("state/state.sqlite3-journal"), "j").unwrap();
    context.sync().unwrap();
    context
        .reconcile_paths(&[state_path.clone(), root.join("state/state.sqlite3-journal")])
        .unwrap();
    let read: Vec<PathBuf> = log.lock().unwrap().clone();
    assert!(
        read.iter()
            .all(|path| !path.starts_with(root.join("state"))),
        "状态库及其辅助文件不应被读取: {read:?}"
    );
    let files = context.snapshot().unwrap().files;
    assert_eq!(files.keys().collect::<Vec<_>>(), vec!["a.py"]);
}

fn outbox_count(state_path: &Path) -> i64 {
    let conn = rusqlite::Connection::open(state_path).unwrap();
    conn.query_row("SELECT COUNT(*) FROM outbox_operations", [], |row| {
        row.get(0)
    })
    .unwrap()
}

#[test]
fn watcher_does_not_loop_on_state_database_inside_workspace() {
    let dir = tempfile::tempdir().unwrap();
    let root = oce_client::util::resolve_path(dir.path());
    fs::write(root.join("a.py"), "aaa").unwrap();
    let state_path = root.join("state").join("state.sqlite3");
    let options = ContextOptions {
        state_path: Some(state_path.clone()),
        ..options()
    };
    let api = FakeApi::default();
    let mut context = open(&root, &api, options);
    context.sync().unwrap();
    context.start_watching(50).unwrap();
    fs::write(root.join("b.py"), "bbb-bbb").unwrap();
    // 等监听触发的那次同步完成。
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while std::time::Instant::now() < deadline {
        if api.state.lock().unwrap().known.len() >= 2 {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(api.state.lock().unwrap().known.len(), 2);
    std::thread::sleep(Duration::from_millis(1000));
    let first = outbox_count(&state_path);
    std::thread::sleep(Duration::from_millis(1500));
    let second = outbox_count(&state_path);
    assert_eq!(first, second, "写状态库不应再触发同步");
    assert!(second <= 4, "同步次数应当有界: {second}");
}

#[test]
fn every_sync_releases_idle_heap() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("a.py"), "aaa").unwrap();
    let api = FakeApi::default();
    let mut context = open(dir.path(), &api, options());
    let before = oce_alloc::trim_count();
    context.sync().unwrap();
    let after_full = oce_alloc::trim_count();
    assert!(after_full > before, "全量同步后应整理一次堆");
    fs::write(dir.path().join("b.py"), "bbb").unwrap();
    context.sync_paths(&[dir.path().join("b.py")]).unwrap();
    assert!(
        oce_alloc::trim_count() > after_full,
        "增量同步后应整理一次堆"
    );
}

#[cfg(unix)]
#[test]
fn rescan_signal_works_when_gitignore_is_symlink_outside_workspace() {
    // 回归：监听溢出的「全量重扫」信号不能依赖 `<root>/.gitignore` 路径本身——
    // 它是指向工作区外的符号链接时，路径解析后会被当成普通的工作区外路径而丢弃。
    let outer = tempfile::tempdir().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let root = oce_client::util::resolve_path(dir.path());
    fs::write(outer.path().join("shared.ignore"), "*.log\n").unwrap();
    std::os::unix::fs::symlink(outer.path().join("shared.ignore"), root.join(".gitignore"))
        .unwrap();
    fs::write(root.join("a.py"), "a").unwrap();
    let api = FakeApi::default();
    let mut context = open(&root, &api, options());
    context.sync().unwrap();
    fs::write(root.join("new.py"), "new").unwrap();
    context.sync_changes(&[], true).unwrap();
    let snapshot = context.snapshot().unwrap();
    assert!(
        snapshot
            .files
            .get("new.py")
            .is_some_and(|r| r.status == FileStatus::Present),
        "溢出重扫后新增文件必须被跟踪"
    );
}

/// 缺失成员超过一次响应上限（`missing_has_more`）：客户端补传并等就绪后再发 checkpoint 取下一批，
/// 直到全部就绪才提交本地同步结果。
#[test]
fn checkpoint_missing_members_are_paged_until_all_ready() {
    let dir = tempfile::tempdir().unwrap();
    for i in 0..6 {
        fs::write(
            dir.path().join(format!("f{i}.py")),
            format!("content-{i}-{i}"),
        )
        .unwrap();
    }
    let api = FakeApi::default();
    let mut context = open(dir.path(), &api, options());
    context.sync().unwrap();
    let names: Vec<String> = current_blob_names(&context).into_iter().collect();
    {
        let mut state = api.state.lock().unwrap();
        for n in &names[..4] {
            state.known.remove(n);
        }
        state.report_missing = true;
        state.report_limit = Some(2);
    }
    fs::write(dir.path().join("new.py"), "brand-new-content").unwrap();
    let calls_before = api.state.lock().unwrap().checkpoint_calls.len();
    let result = context.sync().unwrap();
    let all = current_blob_names(&context);
    let state = api.state.lock().unwrap();
    assert_eq!(state.known, all, "4 个缺失成员分两批全部补传");
    assert!(
        state.checkpoint_calls.len() >= calls_before + 3,
        "推进 + 至少两次重新核验: {}",
        state.checkpoint_calls.len()
    );
    assert!(result.uploaded_blob_names.len() >= 5);
    drop(state);
    assert_eq!(
        context.snapshot().unwrap().checkpoint_id,
        result.checkpoint_id
    );
}

/// 增量推进的响应丢失（服务端已推进、客户端收到传输错误）：本地 token 在发请求之前就已持久失效，
/// 文件改回旧状态之后也不会沿用旧 token，下次同步按全量名单重建链。
#[test]
fn lost_advance_response_never_reuses_old_token() {
    let dir = tempfile::tempdir().unwrap();
    write_two_files(dir.path());
    let api = FakeApi::default();
    let mut context = open(dir.path(), &api, options());
    context.sync().unwrap();
    assert!(context.snapshot().unwrap().checkpoint_id.is_some());
    api.state.lock().unwrap().lose_next_checkpoint_response = true;
    fs::write(dir.path().join("c.py"), "ccc-ccc-ccc").unwrap();
    assert!(context.sync().is_err(), "响应丢失");
    assert_eq!(
        context.snapshot().unwrap().checkpoint_id,
        None,
        "推进前已持久失效"
    );
    // 文件改回旧状态：差集为空，也必须按全量名单重建，让服务端名单回到只含旧文件。
    fs::remove_file(dir.path().join("c.py")).unwrap();
    let calls_before = api.state.lock().unwrap().checkpoint_calls.len();
    let result = context.sync().unwrap();
    assert!(result.checkpoint_id.is_some());
    let state = api.state.lock().unwrap();
    assert!(state.checkpoint_calls[calls_before].0.is_none(), "重建新链");
    assert_eq!(state.checkpoint_members, current_blob_names(&context));
}

/// 增量推进成功后补传失败：本地 checkpoint 持久失效，之后文件改回旧状态也不会沿用旧 token（服务端已是新名单），
/// 下次同步按全量名单重建链。
#[test]
fn failed_repair_after_advance_invalidates_local_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    write_two_files(dir.path());
    let api = FakeApi::default();
    let mut context = open(dir.path(), &api, options());
    context.sync().unwrap();
    let names = current_blob_names(&context);
    let lost = names.iter().next().unwrap().clone();
    {
        let mut state = api.state.lock().unwrap();
        state.known.remove(&lost);
        state.report_missing = true;
        // 新文件 c.py 的上传是下一次调用，补传 `lost` 是再下一次：让补传失败。
        state.fail_upload_on_call = Some(state.upload_counter + 1);
    }
    fs::write(dir.path().join("c.py"), "ccc-ccc-ccc").unwrap();
    assert!(context.sync().is_err(), "补传失败");
    assert_eq!(
        context.snapshot().unwrap().checkpoint_id,
        None,
        "本地 checkpoint 已失效"
    );
    // 文件改回旧状态：差集为空也不能沿用旧 token。
    fs::remove_file(dir.path().join("c.py")).unwrap();
    {
        let mut state = api.state.lock().unwrap();
        state.fail_upload_on_call = None;
        state.report_missing = false;
    }
    let calls_before = api.state.lock().unwrap().checkpoint_calls.len();
    let result = context.sync().unwrap();
    assert!(result.checkpoint_id.is_some());
    let state = api.state.lock().unwrap();
    let rebuild = &state.checkpoint_calls[calls_before];
    assert!(rebuild.0.is_none(), "按全量名单新建链: {rebuild:?}");
    let current = current_blob_names(&context);
    assert!(state.checkpoint_members.is_superset(&current));
    assert!(
        state.known.is_superset(&current),
        "缺失的 blob 在重建时重新上传"
    );
}
