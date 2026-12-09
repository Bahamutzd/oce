//! blob 命名与服务端 `oce_app::retrieval_service::compute_blob_name`、Python 客户端一致。
//!
//! `fixtures/blob_cases.json` 的期望值由 Python `Sha256BlobIdentity` 生成；同一批用例也在测试机上对服务端
//! `compute_blob_name` 跑过（客户端不依赖服务端 crate，避免把整个服务端编进客户端的测试）。

mod common;

use std::fs;

use common::FakeApi;
use oce_client::context::{ContextOptions, WorkspaceContext};
use oce_client::identity::Sha256BlobIdentity;
use serde_json::Value;

#[test]
fn identity_matches_python_and_server_vectors() {
    let cases: Vec<Value> = serde_json::from_str(include_str!("fixtures/blob_cases.json")).unwrap();
    assert!(cases.len() >= 8);
    for case in cases {
        let path = case[0].as_str().unwrap();
        let content = case[1].as_str().unwrap();
        let expected = case[2].as_str().unwrap();
        assert_eq!(
            Sha256BlobIdentity.calculate(path, content).unwrap(),
            expected,
            "{path:?}"
        );
        assert_eq!(
            Sha256BlobIdentity
                .calculate_bytes(path, content.as_bytes())
                .unwrap(),
            expected
        );
    }
}

#[test]
fn synced_files_use_raw_bytes_including_crlf_and_empty_content() {
    let cases: Vec<Value> = serde_json::from_str(include_str!("fixtures/blob_cases.json")).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut expected: Vec<String> = Vec::new();
    for case in &cases {
        let path = case[0].as_str().unwrap();
        // 文件系统里放不下的名字（空白开头的路径等）在这批用例里没有；`.hidden` 之类照常写入。
        let full = dir.path().join(path);
        fs::create_dir_all(full.parent().unwrap()).unwrap();
        fs::write(&full, case[1].as_str().unwrap().as_bytes()).unwrap();
        expected.push(case[2].as_str().unwrap().to_string());
    }
    expected.sort();
    let api = FakeApi::default();
    let mut context = WorkspaceContext::open(
        dir.path(),
        Box::new(api.clone()),
        ContextOptions {
            ready_timeout: std::time::Duration::ZERO,
            ..ContextOptions::default()
        },
    )
    .unwrap();
    let result = context.sync().unwrap();
    assert_eq!(result.added_blobs, expected);
    // 上传的内容与磁盘字节完全一致（CRLF 不被改写）。
    let state = api.state.lock().unwrap();
    let crlf = state.upload_calls[0]
        .iter()
        .find(|blob| blob.path == "crlf.txt")
        .unwrap();
    assert_eq!(crlf.content, "line1\r\nline2\r\n");
}
