//! 嵌入流水线（`IndexingService::embed_pending`）的结果等价与有界乱序完成测试：
//! 用确定性 embedder 与记录型向量库，逐项比较写入的向量、chunk 状态。

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use oce_app::{IndexingService, IngestItem};
use oce_core::blob::BlobStatus;
use oce_core::chunk::{Chunk, LocatedChunk, sha256_hex};
use oce_core::ports::{Chunker, Embedder, UnitOfWorkFactory, VectorIndex, VectorItem};
use oce_core::{OceError, OceResult};
use oce_store::SqlUnitOfWorkFactory;

const PATH: &str = "big.py";

/// 每行一个 chunk，行内容形如 `L00042`，保证 content hash 互不相同。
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

/// 由嵌入文本确定的向量：同一文本恒得同一向量，不同文本几乎必然不同。
fn vector_of(text: &str) -> Vec<f32> {
    let h = sha256_hex(text.as_bytes());
    (0..4)
        .map(|i| {
            let v = u32::from_str_radix(&h[i * 8..i * 8 + 8], 16).unwrap_or(0);
            (v % 100_000) as f32 / 1000.0
        })
        .collect()
}

/// 记录型向量库：保存每次 upsert 的全部行。
#[derive(Default)]
struct RecordingIndex {
    rows: Mutex<Vec<VectorItem>>,
    upserted_rows: AtomicUsize,
}

#[async_trait]
impl VectorIndex for RecordingIndex {
    async fn upsert(&self, items: &[VectorItem]) -> OceResult<()> {
        self.rows.lock().unwrap().extend(items.iter().cloned());
        self.upserted_rows.fetch_add(items.len(), Ordering::SeqCst);
        Ok(())
    }
    async fn delete(&self, _blob_names: &[String]) -> OceResult<()> {
        Ok(())
    }
}

/// 可注入「含某标记的批慢 / 失败」的确定性 embedder，同时记录在途行数的峰值。
struct ScriptedEmbedder {
    index: Arc<RecordingIndex>,
    slow_marker: Option<&'static str>,
    slow_delay: Duration,
    fail_marker: Option<&'static str>,
    started_rows: AtomicUsize,
    calls: AtomicUsize,
    /// 嵌入起步但尚未被向量库写入的行数峰值。
    max_outstanding: AtomicUsize,
    /// 慢批完成时，向量库已写入的行数（用来证明后批没有被队头阻塞）。
    upserted_when_slow_done: AtomicUsize,
}

impl ScriptedEmbedder {
    fn new(index: Arc<RecordingIndex>) -> Self {
        Self {
            index,
            slow_marker: None,
            slow_delay: Duration::ZERO,
            fail_marker: None,
            started_rows: AtomicUsize::new(0),
            calls: AtomicUsize::new(0),
            max_outstanding: AtomicUsize::new(0),
            upserted_when_slow_done: AtomicUsize::new(usize::MAX),
        }
    }
}

#[async_trait]
impl Embedder for ScriptedEmbedder {
    async fn embed_documents(&self, texts: &[String]) -> OceResult<Vec<Vec<f32>>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let started = self.started_rows.fetch_add(texts.len(), Ordering::SeqCst) + texts.len();
        let outstanding = started.saturating_sub(self.index.upserted_rows.load(Ordering::SeqCst));
        self.max_outstanding
            .fetch_max(outstanding, Ordering::SeqCst);
        let has = |m: Option<&str>| m.is_some_and(|m| texts.iter().any(|t| t.contains(m)));
        if has(self.slow_marker) {
            tokio::time::sleep(self.slow_delay).await;
            self.upserted_when_slow_done.store(
                self.index.upserted_rows.load(Ordering::SeqCst),
                Ordering::SeqCst,
            );
        } else {
            tokio::task::yield_now().await;
        }
        if has(self.fail_marker) {
            return Err(OceError::infra("boom"));
        }
        Ok(texts.iter().map(|t| vector_of(t)).collect())
    }
    async fn embed_query(&self, text: &str) -> OceResult<Vec<f32>> {
        Ok(vector_of(text))
    }
}

async fn sqlite_factory(tag: &str) -> (Arc<dyn UnitOfWorkFactory>, PathBuf) {
    let path = std::env::temp_dir().join(format!("oce-app-pipe-{tag}-{}.db", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let url = format!("sqlite+aiosqlite:///{}", path.display());
    let pool = oce_db::connect_and_migrate(&url, 4, 0).await.unwrap();
    (Arc::new(SqlUnitOfWorkFactory::new(pool)), path)
}

fn lines(n: usize) -> String {
    (0..n).map(|i| format!("L{i:05}\n")).collect()
}

fn service(
    factory: &Arc<dyn UnitOfWorkFactory>,
    embedder: Arc<ScriptedEmbedder>,
    index: Arc<RecordingIndex>,
    concurrency: usize,
) -> IndexingService {
    IndexingService::new(
        factory.clone(),
        Arc::new(PerLine),
        embedder,
        index,
        None,
        true,
    )
    .with_embed_concurrency(concurrency)
}

async fn ingest_big(svc: &IndexingService, n_lines: usize) -> String {
    let content = lines(n_lines);
    let it = IngestItem {
        blob_name: sha256_hex(format!("{PATH}{content}").as_bytes()),
        path: PATH.into(),
        content,
    };
    svc.ingest(std::slice::from_ref(&it)).await.unwrap();
    it.blob_name
}

async fn blob_status(factory: &Arc<dyn UnitOfWorkFactory>, name: &str) -> BlobStatus {
    let uow = factory.begin().await.unwrap();
    uow.blobs().get(name).await.unwrap().unwrap().status
}

type Row = (Vec<f32>, String, u32);

/// 独立算出的期望：chunk_id -> (向量, 正文, 行号)，与流水线实现无关。
fn expected_rows(blob_name: &str, n_lines: usize) -> BTreeMap<String, Row> {
    (0..n_lines)
        .map(|i| {
            let content = format!("L{i:05}");
            let n = u32::try_from(i + 1).unwrap();
            let chunk = Chunk::new("", &content, n, n, None).unwrap();
            let located = LocatedChunk {
                blob_name: blob_name.into(),
                content_hash: chunk.content_hash,
                path: PATH.into(),
                content: content.clone(),
                start_line: n,
                end_line: n,
                scope: None,
            };
            (
                located.chunk_id(),
                (vector_of(&located.embedding_text()), content, n),
            )
        })
        .collect()
}

fn collect_rows(index: &RecordingIndex, blob_name: &str) -> BTreeMap<String, Row> {
    let rows = index.rows.lock().unwrap();
    let mut seen = BTreeMap::new();
    for r in rows.iter() {
        assert_eq!(r.blob_name, blob_name);
        assert_eq!(r.path, PATH);
        assert_eq!(r.start_line, r.end_line);
        let row = (r.dense_vector.clone(), r.content.clone(), r.start_line);
        assert!(
            seen.insert(r.chunk_id.clone(), row).is_none(),
            "同一 chunk 不应重复写入"
        );
    }
    seen
}

/// 结果等价：写入向量库的每一行（chunk_id、向量、正文、blob、路径、行号）与独立算出的期望逐项相同，
/// 没有重复也没有遗漏；blob 最终 ready。
#[tokio::test]
async fn written_vectors_match_deterministic_expectation() {
    let (factory, path) = sqlite_factory("equal").await;
    let index = Arc::new(RecordingIndex::default());
    let embedder = Arc::new(ScriptedEmbedder::new(index.clone()));
    let svc = service(&factory, embedder, index.clone(), 4);
    let n = 64 * 9 + 17;
    let name = ingest_big(&svc, n).await;
    let embedded = svc
        .embed_pending(std::slice::from_ref(&name), true)
        .await
        .unwrap();
    assert_eq!(embedded, n);
    assert_eq!(blob_status(&factory, &name).await, BlobStatus::Ready);
    assert_eq!(
        collect_rows(&index, &name),
        expected_rows(&name, n),
        "向量必须与各自的 chunk 配对"
    );
    let _ = std::fs::remove_file(path);
}
