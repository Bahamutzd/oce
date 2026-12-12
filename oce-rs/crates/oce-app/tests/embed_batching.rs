//! 逻辑批（`IndexingService::with_embed_batch_size`）与渠道真实 HTTP 请求的关系：
//! 逻辑批只决定每次 `embed_documents` 交给渠道池多少条，真实请求仍按渠道 `max_batch_size` 再拆，
//! 任何逻辑批大小都不会让单个 HTTP 请求超过渠道上限；写入的向量与逻辑批大小无关。
//!
//! 模型端用确定性的 `oce-fake-model`（同一文本恒得同一向量），渠道池是生产用的 `ChannelPoolEmbedder`。

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axum::extract::State;
use axum::routing::post;
use axum::{Json, Router};
use oce_app::{IndexingService, IngestItem};
use oce_core::chunk::{Chunk, sha256_hex};
use oce_core::ports::{
    Chunker, PathDoc, PathSearchStore, UnitOfWorkFactory, VectorIndex, VectorItem,
};
use oce_core::{OceResult, PathSearchResult};
use oce_fake_model::{EmbeddingInput, EmbeddingRequest, embeddings_response};
use oce_providers::{ChannelPoolEmbedder, EmbedChannelConfig, EmbedPoolConfig};
use oce_store::SqlUnitOfWorkFactory;
use serde_json::Value;

const DIM: usize = 8;
/// 与生产 moark 免费档一致：单请求最多 25 条。
const CHANNEL_MAX_BATCH: usize = 25;
const LINES: usize = 300;
const PATH: &str = "big.py";

/// 每行一个 chunk，行内容形如 `L00042`，content hash 互不相同。
struct PerLine;

impl Chunker for PerLine {
    fn chunk(&self, content: &str, _path: &str) -> Vec<Chunk> {
        content
            .lines()
            .enumerate()
            .filter_map(|(i, line)| {
                let n = u32::try_from(i + 1).ok()?;
                Chunk::new("", line, n, n, None).ok()
            })
            .collect()
    }
}

#[derive(Default)]
struct RecordingIndex {
    rows: Mutex<Vec<VectorItem>>,
}

#[async_trait]
impl VectorIndex for RecordingIndex {
    async fn upsert(&self, items: &[VectorItem]) -> OceResult<()> {
        self.rows.lock().unwrap().extend(items.iter().cloned());
        Ok(())
    }
    async fn delete(&self, _blob_names: &[String]) -> OceResult<()> {
        Ok(())
    }
}

/// 只计数的路径库。
#[derive(Default)]
struct CountingPaths {
    inserted: Mutex<usize>,
}

#[async_trait]
impl PathSearchStore for CountingPaths {
    async fn search_paths(
        &self,
        _query_vector: &[f32],
        _allowed_blob_names: Option<&[String]>,
        _top_k: usize,
    ) -> OceResult<Vec<PathSearchResult>> {
        Ok(Vec::new())
    }
    async fn insert(&self, path_docs: &[PathDoc]) -> OceResult<usize> {
        *self.inserted.lock().unwrap() += path_docs.len();
        Ok(path_docs.len())
    }
    async fn delete_by_blob_names(&self, _blob_names: &[String]) -> OceResult<()> {
        Ok(())
    }
}

/// 记录每个真实 HTTP 请求的条数。
#[derive(Clone, Default)]
struct Recorder {
    sizes: Arc<Mutex<Vec<usize>>>,
}

async fn embeddings(State(rec): State<Recorder>, Json(req): Json<EmbeddingRequest>) -> Json<Value> {
    let n = match &req.input {
        EmbeddingInput::One(_) => 1,
        EmbeddingInput::Many(texts) => texts.len(),
    };
    rec.sizes.lock().unwrap().push(n);
    Json(embeddings_response(req, DIM).unwrap())
}

async fn spawn_model() -> (String, Recorder) {
    let rec = Recorder::default();
    let app = Router::new()
        .route("/v1/embeddings", post(embeddings))
        .with_state(rec.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{addr}"), rec)
}

/// 两个同优先级渠道（对应生产的两个 moark 密钥），各自单请求最多 25 条、并发 4。
fn pool(base: &str) -> Arc<ChannelPoolEmbedder> {
    let channels = [1, 3]
        .into_iter()
        .map(|id| EmbedChannelConfig {
            credential_id: id,
            group_id: 1,
            name: format!("moark{id}"),
            priority: 1,
            query_priority: None,
            purpose: String::new(),
            endpoint: format!("{base}/v1/embeddings"),
            api_key: "k".into(),
            model: "fake".into(),
            timeout_seconds: 10.0,
            max_batch_size: CHANNEL_MAX_BATCH,
            max_batch_chars: 32_000,
            max_concurrency: 4,
            rpm: None,
            tpm: None,
            tpm_burst_tokens: 0,
            tpm_optimistic_start: false,
            proxy: None,
        })
        .collect();
    Arc::new(
        ChannelPoolEmbedder::new(
            EmbedPoolConfig {
                model: "fake".into(),
                dimensions: DIM,
                max_input_chars: 8_000,
                input_overlap_chars: 400,
                query_instruction: String::new(),
                query_input_type: String::new(),
                document_input_type: String::new(),
                channels,
            },
            None,
        )
        .unwrap(),
    )
}

/// 用给定逻辑批大小把 `LINES` 行的文件嵌入一遍，返回按 chunk_id 排序的 (chunk_id, 向量位模式)。
async fn run(base: &str, batch_size: usize) -> Vec<(String, Vec<u32>)> {
    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite+aiosqlite:///{}",
        dir.path().join("oce.db").display()
    );
    let pool_db = oce_db::connect_and_migrate(&url, 4, 0).await.unwrap();
    let factory: Arc<dyn UnitOfWorkFactory> = Arc::new(SqlUnitOfWorkFactory::new(pool_db));
    let index = Arc::new(RecordingIndex::default());
    let svc = IndexingService::new(
        factory,
        Arc::new(PerLine),
        pool(base),
        index.clone(),
        None,
        true,
    )
    .with_embed_concurrency(4)
    .with_embed_batch_size(batch_size);
    let content: String = (0..LINES).map(|i| format!("L{i:05}\n")).collect();
    let item = IngestItem {
        blob_name: sha256_hex(format!("{PATH}{content}").as_bytes()),
        path: PATH.into(),
        content,
    };
    let pending = svc.ingest(std::slice::from_ref(&item)).await.unwrap();
    assert_eq!(svc.embed_pending(&pending, true).await.unwrap(), LINES);
    let mut rows: Vec<(String, Vec<u32>)> = index
        .rows
        .lock()
        .unwrap()
        .iter()
        .map(|r| {
            (
                r.chunk_id.clone(),
                r.dense_vector.iter().map(|v| v.to_bits()).collect(),
            )
        })
        .collect();
    rows.sort();
    rows
}

/// 每个逻辑批在渠道池内部独立按 25 条拆分：请求数 = Σ ceil(逻辑批条数 / 25)。
fn expected_requests(total: usize, batch_size: usize) -> usize {
    (0..total)
        .step_by(batch_size)
        .map(|start| (total - start).min(batch_size).div_ceil(CHANNEL_MAX_BATCH))
        .sum()
}

#[tokio::test]
async fn logical_batch_never_exceeds_channel_max_and_keeps_vectors() {
    let (base, rec) = spawn_model().await;
    let mut baseline: Option<Vec<(String, Vec<u32>)>> = None;
    for batch_size in [24, 25, 26, 63, 64, 65, 75, 100, 1024] {
        rec.sizes.lock().unwrap().clear();
        let rows = run(&base, batch_size).await;
        let sizes = std::mem::take(&mut *rec.sizes.lock().unwrap());
        assert!(
            sizes.iter().all(|&n| (1..=CHANNEL_MAX_BATCH).contains(&n)),
            "逻辑批 {batch_size}：有请求超过渠道上限 {sizes:?}"
        );
        assert_eq!(sizes.iter().sum::<usize>(), LINES, "逻辑批 {batch_size}");
        assert_eq!(
            sizes.len(),
            expected_requests(LINES, batch_size),
            "逻辑批 {batch_size}：请求数 {sizes:?}"
        );
        assert_eq!(rows.len(), LINES);
        match &baseline {
            None => baseline = Some(rows),
            Some(expected) => assert_eq!(&rows, expected, "逻辑批 {batch_size} 改变了写入的向量"),
        }
    }
    // 碎片的量级：300 条短 chunk，逻辑批 64 要 14 个请求（64 = 25+25+14），100 只要 12 个（理想值）。
    assert_eq!(expected_requests(LINES, 64), 14);
    assert_eq!(expected_requests(LINES, 100), 12);
}

/// 建索引时路径文档的嵌入请求在渠道观测里记为「建索引路径」，正文记为「建索引正文」。
#[tokio::test]
async fn path_embeddings_are_reported_as_index_path_traffic() {
    let (base, rec) = spawn_model().await;
    let embedder = pool(&base);
    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite+aiosqlite:///{}",
        dir.path().join("oce.db").display()
    );
    let pool_db = oce_db::connect_and_migrate(&url, 4, 0).await.unwrap();
    let paths = Arc::new(CountingPaths::default());
    let svc = IndexingService::new(
        Arc::new(SqlUnitOfWorkFactory::new(pool_db)),
        Arc::new(PerLine),
        embedder.clone(),
        Arc::new(RecordingIndex::default()),
        Some(paths.clone()),
        true,
    );
    let items: Vec<IngestItem> = (0..3)
        .map(|i| {
            let path = format!("src/mod_{i}.py");
            let content = format!("L{i}\n");
            IngestItem {
                blob_name: sha256_hex(format!("{path}{content}").as_bytes()),
                path,
                content,
            }
        })
        .collect();
    let pending = svc.ingest(&items).await.unwrap();
    svc.embed_pending(&pending, true).await.unwrap();
    assert_eq!(*paths.inserted.lock().unwrap(), 3);

    let reports = embedder.channel_runtime();
    let sum = |f: &dyn Fn(&oce_providers::TrafficBreakdown) -> u64| -> u64 {
        reports.iter().map(|r| f(&r.observation.traffic)).sum()
    };
    // 3 条正文 chunk 一个请求、3 条路径文档一个请求（各自不满 25 条）。
    assert_eq!(sum(&|t| t.index_content.requests), 1);
    assert_eq!(sum(&|t| t.index_path.requests), 1);
    assert_eq!(sum(&|t| t.query.requests), 0);
    assert!(sum(&|t| t.index_path.tokens) > 0);
    assert_eq!(rec.sizes.lock().unwrap().len(), 2);
}
