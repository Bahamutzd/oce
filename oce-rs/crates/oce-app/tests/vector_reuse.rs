//! 增量建索引复用向量（`EMBED_REUSE_VECTORS`）与向量库去重复正文（`OCE_VECTOR_DEDUP_CONTENT`）的端到端测试：
//! SQLite 临时文件库 + 嵌入式向量库 + 确定性假模型（记录每次送来的嵌入输入），真实装配。
//!
//! 对照组关闭两个开关（送模型的输入与旧版完全一致、正文留在向量库）。同一组上传序列下逐项检查：
//! 复用组只把「之前从没嵌入过」的输入送模型；两组写入的原始向量逐位相同；检索输出完全相同。

use std::collections::{BTreeSet, HashSet};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::post;
use axum::{Json, Router};
use oce_app::{BlobUpload, BuildOptions, Container};
use oce_config::Settings;
use oce_fake_model::{
    ChatRequest, EmbeddingInput, EmbeddingRequest, RerankRequest, chat_response,
    embeddings_response, rerank_response,
};
use oce_vector::EmbeddedVectorStore;
use serde_json::{Value, json};

const DIM: usize = 64;
const PATH: &str = "app/service.py";

// ---------------------------------------------------------------- 记录输入的模型替身

#[derive(Clone, Default)]
struct Recorder {
    inputs: Arc<Mutex<Vec<String>>>,
}

impl Recorder {
    /// 取走上次以来送来的全部嵌入输入（含查询嵌入；上传期间没有查询）。
    fn take(&self) -> Vec<String> {
        std::mem::take(&mut *self.inputs.lock().unwrap())
    }
}

async fn embeddings(
    State(rec): State<Recorder>,
    Json(req): Json<EmbeddingRequest>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let texts = match &req.input {
        EmbeddingInput::One(text) => vec![text.clone()],
        EmbeddingInput::Many(texts) => texts.clone(),
    };
    rec.inputs.lock().unwrap().extend(texts);
    embeddings_response(req, DIM).map(Json).map_err(|m| {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": {"message": m}})),
        )
    })
}

async fn spawn_model() -> (String, Recorder) {
    let rec = Recorder::default();
    let app = Router::new()
        .route("/v1/embeddings", post(embeddings))
        .route(
            "/v1/rerank",
            post(|Json(req): Json<RerankRequest>| async move { Json(rerank_response(req)) }),
        )
        .route(
            "/v1/chat/completions",
            post(|Json(req): Json<ChatRequest>| async move { Json(chat_response(req)) }),
        )
        .with_state(rec.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{addr}"), rec)
}

// ---------------------------------------------------------------- 装配

fn settings_for(dir: &Path, model_base: &str) -> Settings {
    let mut s = Settings::defaults();
    s.database.url = format!("sqlite+aiosqlite:///{}", dir.join("oce.db").display());
    s.milvus.endpoint = vectors_db(dir).to_string_lossy().into_owned();
    s.milvus.dense_dim = DIM;
    s.embedding.dimensions = DIM;
    s.embedding.endpoint = format!("{model_base}/v1/embeddings");
    s.embedding.api_key = Some("sk-test".into());
    s.rerank.endpoint = format!("{model_base}/v1/rerank");
    s.worker.enabled = false;
    s.monitoring.enabled = false;
    s.retrieval.intent_provider_enabled = false;
    s
}

fn vectors_db(dir: &Path) -> PathBuf {
    dir.join("oce_vectors.db")
}

async fn build(dir: &Path, model_base: &str, tweak: impl FnOnce(&mut Settings)) -> Container {
    let mut settings = settings_for(dir, model_base);
    tweak(&mut settings);
    settings.validate().unwrap();
    Container::build_with(settings, Some(dir.to_path_buf()), BuildOptions::default())
        .await
        .unwrap()
}

// ---------------------------------------------------------------- 语料

/// 一个约 1000 个非空白字符的函数：比 AST 切块窗口（1500）的一半大，每个函数自成一个 chunk。
fn function(name: &str, variant: usize) -> String {
    let mut body = String::new();
    for j in 0..18 {
        body.push_str(&format!(
            "    total_{j} = compute_{name}(value_{j}, factor={variant}) + offset_{j}\n"
        ));
    }
    format!(
        "def {name}(value):\n    \"\"\"Docstring for {name}.\"\"\"\n{body}    return total_0\n\n\n"
    )
}

const NAMES: [&str; 6] = ["alpha", "bravo", "charlie", "delta", "echo", "foxtrot"];

/// 各函数取给定变体拼成文件；`header` 插在文件头（行号整体后移）。
fn file(variants: [usize; 6], header: bool) -> String {
    let mut out = String::new();
    if header {
        out.push_str("# Copyright (c) example\n# All rights reserved\n\n");
    }
    for (name, variant) in NAMES.iter().zip(variants) {
        out.push_str(&function(name, variant));
    }
    out
}

fn upload(content: String) -> BlobUpload {
    BlobUpload {
        path: PATH.into(),
        content,
    }
}

fn is_chunk_text(text: &str) -> bool {
    text.starts_with("File: ")
}

/// 一组检索的格式化输出（覆盖不同函数的查询）。
async fn retrieve_all(c: &Container, blobs: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    for query in [
        "compute_charlie factor",
        "alpha docstring",
        "foxtrot total offset",
    ] {
        let r = c
            .retrieval
            .retrieve(query, None, blobs.to_vec(), vec![])
            .await
            .unwrap();
        out.push(r.formatted_retrieval);
    }
    out
}

/// (主键, 原始向量字节)。
type RawRows = Vec<(String, Vec<u8>)>;

/// 一个 blob 在向量库里的行：chunk 表与路径表。
fn raw_vectors(dir: &Path, blob: &str) -> (RawRows, RawRows) {
    let read = |table| {
        EmbeddedVectorStore::read_raw_rows(&vectors_db(dir), table, blob)
            .unwrap()
            .into_iter()
            .map(|(id, vector, _)| (id, vector))
            .collect()
    };
    (read("chunks"), read("paths"))
}

/// 复用组只把之前没嵌入过的输入送模型（同一轮里重复的也只送一次），路径不变时路径向量直接复用；
/// 两组写入的原始向量逐位相同、检索输出完全相同；复用组的向量库不存正文。
#[tokio::test]
async fn reuse_embeds_only_new_inputs_and_matches_full_reembed_bitwise() {
    let (on_dir, off_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let ((on_base, on_rec), (off_base, off_rec)) = (spawn_model().await, spawn_model().await);
    let on = build(on_dir.path(), &on_base, |_| {}).await;
    let off = build(off_dir.path(), &off_base, |s| {
        s.embedding.reuse_vectors = false;
        s.memory.vector_dedup_content = false;
    })
    .await;

    let v1 = file([0; 6], false);
    // 单方法修改：只改 charlie。
    let v2 = file([0, 0, 1, 0, 0, 0], false);
    // 插入文件头：行号整体后移，chunk_id 都变了，但除首个 chunk 外嵌入文本不变。
    let v3 = file([0, 0, 1, 0, 0, 0], true);
    // 同一次上传两个版本：foxtrot 的新变体两边逐字相同（同轮去重），echo 各不相同。
    let v4a = file([0, 0, 1, 0, 2, 4], true);
    let v4b = file([0, 0, 1, 0, 3, 4], true);
    let steps: Vec<(&str, Vec<String>)> = vec![
        ("v1 首次", vec![v1]),
        ("v2 单方法修改", vec![v2]),
        ("v3 插入文件头", vec![v3]),
        ("v4 同轮两个版本", vec![v4a, v4b]),
    ];

    let mut seen_on: HashSet<String> = HashSet::new();
    for (step, contents) in steps {
        let uploads: Vec<BlobUpload> = contents.into_iter().map(upload).collect();
        let names_on = on
            .retrieval
            .batch_upload(uploads.clone(), None)
            .await
            .unwrap()
            .blob_names;
        let names_off = off
            .retrieval
            .batch_upload(uploads, None)
            .await
            .unwrap()
            .blob_names;
        assert_eq!(names_on, names_off);
        let (sent_on, sent_off) = (on_rec.take(), off_rec.take());

        // 复用组：没有重复输入，且恰好是对照组这一步的输入里之前没嵌入过的那些。
        let unique_on: BTreeSet<&String> = sent_on.iter().collect();
        assert_eq!(unique_on.len(), sent_on.len(), "{step}：复用组有重复输入");
        let expected: BTreeSet<&String> =
            sent_off.iter().filter(|t| !seen_on.contains(*t)).collect();
        assert_eq!(unique_on, expected, "{step}：复用组送模型的输入");
        let chunk_on = sent_on.iter().filter(|t| is_chunk_text(t)).count();
        let path_on = sent_on.len() - chunk_on;
        let chunk_off = sent_off.iter().filter(|t| is_chunk_text(t)).count();
        match step {
            "v1 首次" => {
                assert_eq!(sent_on.len(), sent_off.len());
                assert!(
                    chunk_on >= NAMES.len(),
                    "每个函数至少一个 chunk：{chunk_on}"
                );
                assert_eq!(path_on, 1);
            }
            "v4 同轮两个版本" => {
                // echo 两个新变体 + foxtrot 新变体（两个 blob 共用一次）。
                assert_eq!(chunk_on, 3, "{sent_on:?}");
                assert_eq!(path_on, 0, "路径不变：路径向量复用");
                assert!(chunk_off >= 2 * NAMES.len());
            }
            _ => {
                assert_eq!(chunk_on, 1, "{step}：只重嵌一个 chunk：{sent_on:?}");
                assert_eq!(path_on, 0, "{step}：路径不变，路径向量复用");
                assert!(chunk_off >= NAMES.len());
            }
        }
        seen_on.extend(sent_on);

        for name in &names_on {
            let (chunks_on, paths_on) = raw_vectors(on_dir.path(), name);
            let (chunks_off, paths_off) = raw_vectors(off_dir.path(), name);
            assert!(!chunks_on.is_empty());
            assert_eq!(chunks_on, chunks_off, "{step}：chunk 向量逐位相同");
            assert_eq!(paths_on.len(), 1);
            assert_eq!(paths_on, paths_off, "{step}：路径向量逐位相同");
            let stored_on =
                EmbeddedVectorStore::read_raw_rows(&vectors_db(on_dir.path()), "chunks", name)
                    .unwrap();
            assert!(
                stored_on.iter().all(|(_, _, c)| c.is_empty()),
                "复用组向量库不存正文"
            );
            let stored_off =
                EmbeddedVectorStore::read_raw_rows(&vectors_db(off_dir.path()), "chunks", name)
                    .unwrap();
            assert!(stored_off.iter().all(|(_, _, c)| !c.is_empty()));
        }
        assert_eq!(
            retrieve_all(&on, &names_on).await,
            retrieve_all(&off, &names_off).await,
            "{step}：检索输出完全相同"
        );
        // 检索的查询嵌入不计入下一步的上传输入。
        on_rec.take();
        off_rec.take();
    }

    let reuse = on
        .admin
        .storage_report()
        .await
        .unwrap()
        .vector
        .unwrap()
        .embed_reuse
        .unwrap();
    assert!(
        reuse.chunk_reused >= 3 * (NAMES.len() as i64 - 1),
        "{reuse:?}"
    );
    assert_eq!(reuse.chunk_deduped, 1, "{reuse:?}");
    assert_eq!(reuse.path_reused, 4, "{reuse:?}");
    assert_eq!(
        reuse.saved_embeddings,
        reuse.chunk_reused + reuse.chunk_deduped + reuse.path_reused + reuse.path_deduped
    );
    assert_eq!(
        reuse.chunk_embedded + reuse.path_embedded,
        seen_on.len() as i64
    );
    let off_reuse = off
        .admin
        .storage_report()
        .await
        .unwrap()
        .vector
        .unwrap()
        .embed_reuse
        .unwrap();
    assert_eq!(off_reuse.chunk_lookups + off_reuse.path_lookups, 0);
    assert_eq!(off_reuse.saved_embeddings, 0);
    let content = on
        .admin
        .storage_report()
        .await
        .unwrap()
        .vector
        .unwrap()
        .content
        .unwrap();
    assert_eq!(content.target, "meta_db");
    assert_eq!(content.read_from, "meta_db");
    on.shutdown().await;
    off.shutdown().await;
}

/// 嵌入配置变了（模型、切段窗口、维度）就不复用：同一个数据目录换配置重启后，新版本的全部输入都重新嵌入；
/// 换回原配置后，按原配置记下的指纹照常复用。
#[tokio::test]
async fn embedding_config_change_disables_reuse() {
    let dir = tempfile::tempdir().unwrap();
    let (base, rec) = spawn_model().await;
    let upload_one = |c: Container, content: String| async move {
        c.retrieval
            .batch_upload(vec![upload(content)], None)
            .await
            .unwrap();
        c.shutdown().await;
    };
    let counts = |sent: Vec<String>| {
        let chunks = sent.iter().filter(|t| is_chunk_text(t)).count();
        (chunks, sent.len() - chunks)
    };

    upload_one(build(dir.path(), &base, |_| {}).await, file([0; 6], false)).await;
    let (all_chunks, paths) = counts(rec.take());
    assert!(all_chunks >= NAMES.len());
    assert_eq!(paths, 1);

    // 换模型：同一路径、只改一个函数，也要全部重新嵌入（含路径向量）。
    upload_one(
        build(dir.path(), &base, |s| {
            s.embedding.model = "fake-embed-other".into()
        })
        .await,
        file([1, 0, 0, 0, 0, 0], false),
    )
    .await;
    assert_eq!(counts(rec.take()), (all_chunks, 1), "换模型");

    // 换切段窗口。
    upload_one(
        build(dir.path(), &base, |s| s.embedding.max_input_chars = 6_000).await,
        file([2, 0, 0, 0, 0, 0], false),
    )
    .await;
    assert_eq!(counts(rec.take()), (all_chunks, 1), "换切段窗口");

    // 换维度（向量库里旧维度的行在加载时就被跳过）。
    upload_one(
        build(dir.path(), &base, |s| {
            s.milvus.dense_dim = 32;
            s.embedding.dimensions = 32;
        })
        .await,
        file([3, 0, 0, 0, 0, 0], false),
    )
    .await;
    assert_eq!(counts(rec.take()), (all_chunks, 1), "换维度");

    // 换回原配置：只有改动的函数要嵌入，路径向量复用。
    upload_one(
        build(dir.path(), &base, |_| {}).await,
        file([4, 0, 0, 0, 0, 0], false),
    )
    .await;
    assert_eq!(counts(rec.take()), (1, 0), "换回原配置");
}

/// 上传一个文件，返回 blob 名。
async fn upload_one_at(c: &Container, path: &str, content: &str) -> String {
    c.retrieval
        .batch_upload(
            vec![BlobUpload {
                path: path.into(),
                content: content.into(),
            }],
            None,
        )
        .await
        .unwrap()
        .blob_names
        .remove(0)
}

/// 跨前缀复用（`EMBED_REUSE_ACROSS_PREFIX`）：先以下层项目 S 为根建索引（`src/service.py`），再以包含它的
/// 上层目录 X 建索引（`dtp_web/src/service.py`，blob 名不同）。开关开时 X 里这个文件的片段不再嵌入（复用 S 的向量，
/// 逐位相同）、路径向量照常嵌入新路径；前缀不是整段目录（`xsrc/service.py`）不复用；开关关时与以前一致（全部嵌入）。
#[tokio::test]
async fn prefix_reuse_shares_chunk_vectors_but_not_path_vectors() {
    let content = file([0; 6], false);
    let counts = |sent: Vec<String>| {
        let chunks = sent.iter().filter(|t| is_chunk_text(t)).count();
        (chunks, sent.len() - chunks)
    };
    for enabled in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let (base, rec) = spawn_model().await;
        let c = build(dir.path(), &base, |s| {
            s.embedding.reuse_across_prefix = enabled;
        })
        .await;
        let s_name = upload_one_at(&c, "src/service.py", &content).await;
        let (chunks, paths) = counts(rec.take());
        assert!(chunks >= NAMES.len());
        assert_eq!(paths, 1);

        let x_name = upload_one_at(&c, "dtp_web/src/service.py", &content).await;
        let sent = counts(rec.take());
        let vector_set = |name: &str| {
            let mut v: Vec<Vec<u8>> = raw_vectors(dir.path(), name)
                .0
                .into_iter()
                .map(|(_, vector)| vector)
                .collect();
            v.sort();
            v
        };
        if enabled {
            assert_eq!(sent, (0, 1), "片段复用下层项目的向量，路径向量照常嵌入");
            assert_eq!(
                vector_set(&x_name),
                vector_set(&s_name),
                "复用的向量逐位相同"
            );
        } else {
            assert_eq!(sent, (chunks, 1), "开关关：全部嵌入");
        }
        let (_, x_paths) = raw_vectors(dir.path(), &x_name);
        assert_eq!(x_paths.len(), 1);
        let hits = c
            .retrieval
            .retrieve("compute_charlie factor", None, vec![x_name], vec![])
            .await
            .unwrap();
        assert!(
            hits.formatted_retrieval
                .contains("Path: dtp_web/src/service.py"),
            "{}",
            hits.formatted_retrieval
        );
        rec.take();

        // 前缀不是整段目录：`xsrc/service.py` 去掉前导目录只得到 `service.py`，不会命中 `src/service.py`。
        upload_one_at(&c, "xsrc/service.py", &content).await;
        assert_eq!(counts(rec.take()), (chunks, 1), "非整段目录前缀不复用");

        let reuse = c
            .admin
            .storage_report()
            .await
            .unwrap()
            .vector
            .unwrap()
            .embed_reuse
            .unwrap();
        let expected = if enabled { chunks as i64 } else { 0 };
        assert_eq!(reuse.chunk_prefix_reused, expected, "{reuse:?}");
        assert_eq!(reuse.chunk_reused, 0, "{reuse:?}");
        assert_eq!(
            reuse.saved_embeddings,
            reuse.chunk_reused
                + reuse.chunk_deduped
                + reuse.chunk_prefix_reused
                + reuse.path_reused
                + reuse.path_deduped
        );
        c.shutdown().await;
    }
}
