//! 客户端优化轮（copt）新增：HTTP 请求体逐字节不变、响应宽松解析不变、检索快路径不读 `files` 表。

mod common;

use std::fs;
use std::time::Duration;

use common::{FakeApi, MockServer};
use oce_client::context::{ContextOptions, RetrievalScope, WorkspaceContext};
use oce_client::http::OceHttpClient;
use oce_client::models::BlobUpload;
use oce_client::ports::BlobApi;
use serde_json::json;

fn sample_blobs() -> Vec<BlobUpload> {
    vec![
        BlobUpload {
            path: "src/带 空格/a.py".into(),
            content: "print(\"hi\")\\n\tline2\r\n\u{1}控制符 ✓ 😀 </script> \u{2028}\n".into(),
            blob_name: "a".repeat(64),
        },
        BlobUpload {
            path: "b\"q.py".into(),
            content: String::new(),
            blob_name: "b".repeat(64),
        },
    ]
}

/// 优化前的编码方式：结构体字段顺序 path、content，`serde_json::to_string`。
fn legacy_batch_body(blobs: &[BlobUpload]) -> String {
    let items: Vec<String> = blobs
        .iter()
        .map(|blob| {
            format!(
                "{{\"path\":{},\"content\":{}}}",
                serde_json::to_string(&blob.path).unwrap(),
                serde_json::to_string(&blob.content).unwrap()
            )
        })
        .collect();
    format!("{{\"blobs\":[{}]}}", items.join(","))
}

#[test]
fn batch_upload_body_is_byte_identical_for_borrowed_and_owned_paths() {
    let blobs = sample_blobs();
    let names: Vec<String> = blobs.iter().map(|b| b.blob_name.clone()).collect();
    let server = MockServer::start(move |_| (200, json!({ "blob_names": names }).to_string()));
    let api = OceHttpClient::new(&server.url, "k", Duration::from_secs(10));
    let borrowed = api.batch_upload(&blobs).unwrap();
    let owned = api.batch_upload_owned(blobs.clone()).unwrap();
    assert_eq!(borrowed.blob_names, owned.blob_names);
    let recorded = server.recorded();
    let expected = legacy_batch_body(&blobs);
    assert_eq!(recorded.len(), 2);
    assert_eq!(recorded[0].body, expected);
    assert_eq!(recorded[1].body, expected);
    // 空批次也不变。
    api.batch_upload_owned(Vec::new()).unwrap();
    assert_eq!(server.recorded()[2].body, "{\"blobs\":[]}");
}

#[test]
fn small_request_bodies_are_byte_identical_to_json_macro_encoding() {
    let server = MockServer::start(|_| (200, "{}".to_string()));
    let api = OceHttpClient::new(&server.url, "k", Duration::from_secs(10));
    let names = vec!["a\"b".to_string(), "中文".to_string()];
    let _ = api.find_missing(&names);
    let _ = api.blob_status(&names, Some("cp-1"));
    let _ = api.blob_status(&[], None);
    let _ = api.checkpoint(None, &names, &["x".to_string()]);
    let _ = api.checkpoint(Some("cp"), &[], &[]);
    let _ = api.retrieve("怎么 \"做\"?", None, &names, &[]);
    let _ = api.retrieve("q", Some("cp-2"), &[], &[]);
    let bodies: Vec<String> = server.recorded().into_iter().map(|r| r.body).collect();
    let blobs = |cp: &str, added: &[String], deleted: &[String]| json!({"checkpoint_id": cp, "added_blobs": added, "deleted_blobs": deleted});
    let expected: Vec<String> = vec![
        json!({"mem_object_names": names}).to_string(),
        json!({"blobs": blobs("cp-1", &names, &[])}).to_string(),
        json!({"blobs": blobs("", &[], &[])}).to_string(),
        json!({"blobs": blobs("", &names, &["x".to_string()])}).to_string(),
        json!({"blobs": blobs("cp", &[], &[])}).to_string(),
        json!({
            "information_request": "怎么 \"做\"?",
            "blobs": blobs("", &names, &[]),
            "chat_history": [],
        })
        .to_string(),
        json!({
            "information_request": "q",
            "blobs": blobs("cp-2", &[], &[]),
            "chat_history": [],
        })
        .to_string(),
    ];
    assert_eq!(bodies, expected);
}

#[test]
fn responses_keep_python_style_lenient_parsing() {
    let server = MockServer::start(|request| {
        match request.path.as_str() {
        "/find-missing" => (
            200,
            json!({"unknown_memory_names": ["u", 7, null, true, ["x"]], "nonindexed_blob_names": "oops"})
                .to_string(),
        ),
        "/agents/blob-status" => (
            200,
            json!({"unknown_blob_names": [1.5], "checkpoint_not_found": "yes"}).to_string(),
        ),
        "/checkpoint-blobs" => (200, json!({"new_checkpoint_id": 42}).to_string()),
        "/agents/codebase-retrieval" => (200, json!({"formatted_retrieval": null}).to_string()),
        "/batch-upload" => (200, json!({"blob_names": ["n", 3]}).to_string()),
        _ => (404, "{}".to_string()),
    }
    });
    let api = OceHttpClient::new(&server.url, "k", Duration::from_secs(10));
    let missing = api.find_missing(&[]).unwrap();
    assert_eq!(
        missing.unknown_blob_names,
        vec!["u", "7", "None", "True", "['x']"]
    );
    assert!(missing.nonindexed_blob_names.is_empty());
    let status = api.blob_status(&[], None).unwrap();
    assert_eq!(status.unknown_blob_names, vec!["1.5"]);
    assert!(status.checkpoint_not_found);
    assert_eq!(
        api.checkpoint(None, &[], &[]).unwrap().new_checkpoint_id,
        "42"
    );
    assert_eq!(
        api.retrieve("q", None, &[], &[])
            .unwrap()
            .formatted_retrieval,
        "None"
    );
    assert_eq!(
        api.batch_upload_owned(Vec::new()).unwrap().blob_names,
        vec!["n", "3"]
    );
}

#[test]
fn retrieve_with_valid_checkpoint_does_not_read_files_table() {
    let dir = tempfile::tempdir().unwrap();
    let root = oce_client::util::resolve_path(dir.path());
    fs::write(root.join("a.py"), "a").unwrap();
    fs::write(root.join("b.py"), "bb").unwrap();
    let api = FakeApi::default();
    let options = ContextOptions {
        ready_timeout: Duration::ZERO,
        ..ContextOptions::default()
    };
    let mut context = WorkspaceContext::open(&root, Box::new(api.clone()), options).unwrap();
    context.sync().unwrap();
    // 把 files 表藏起来：检索只允许读 meta。若快路径读了 files，这里会报 no such table。
    let conn = rusqlite::Connection::open(root.join(".oce-client/state.sqlite3")).unwrap();
    conn.execute_batch("ALTER TABLE files RENAME TO files_hidden")
        .unwrap();
    let result = context.retrieve("q", RetrievalScope::Workspace).unwrap();
    assert_eq!(result.formatted_retrieval, "q:chain:1");
    conn.execute_batch("ALTER TABLE files_hidden RENAME TO files")
        .unwrap();
    assert_eq!(context.snapshot().unwrap().files.len(), 2);
}
