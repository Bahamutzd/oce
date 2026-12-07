//! 索引批量化与流水线测试：批量 ingest / 批量切块写入 / 嵌入批次并发与顺序 / 并发索引不回退状态。

use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use oce_app::{IndexingService, IngestItem};
use oce_core::blob::BlobStatus;
use oce_core::chunk::{Chunk, sha256_hex};
use oce_core::ports::{Chunker, Embedder, UnitOfWorkFactory, VectorIndex, VectorItem};
use oce_core::{OceError, OceResult};
use oce_store::SqlUnitOfWorkFactory;

/// 每个文件按行切成每 2 行一块；空白内容返回空。
struct TwoLineChunker;

impl Chunker for TwoLineChunker {
    fn chunk(&self, content: &str, _path: &str) -> Vec<Chunk> {
        let lines: Vec<&str> = content.lines().collect();
        lines
            .chunks(2)
            .enumerate()
            .filter(|(_, group)| group.iter().any(|l| !l.trim().is_empty()))
            .filter_map(|(i, group)| {
                let start = u32::try_from(i * 2 + 1).ok()?;
                let end = start + u32::try_from(group.len()).ok()? - 1;
                Chunk::new("", group.join("\n"), start, end, None).ok()
            })
            .collect()
    }
}

#[derive(Default)]
struct RecordingIndex {
    items: Mutex<Vec<VectorItem>>,
    upserts: AtomicUsize,
}

#[async_trait]
impl VectorIndex for RecordingIndex {
    async fn upsert(&self, items: &[VectorItem]) -> OceResult<()> {
        self.upserts.fetch_add(1, Ordering::SeqCst);
        if let Ok(mut all) = self.items.lock() {
            all.extend_from_slice(items);
        }
        Ok(())
    }
    async fn delete(&self, _blob_names: &[String]) -> OceResult<()> {
        Ok(())
    }
}

/// 向量的第一维记录文本长度，便于校验「向量与 chunk 对得上、批次顺序没乱」。
struct LenEmbedder {
    delay: Duration,
    fail: bool,
    calls: AtomicUsize,
}

#[async_trait]
impl Embedder for LenEmbedder {
    async fn embed_documents(&self, texts: &[String]) -> OceResult<Vec<Vec<f32>>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(self.delay).await;
        if self.fail {
            return Err(OceError::infra("boom"));
        }
        Ok(texts.iter().map(|t| vec![t.len() as f32, 1.0]).collect())
    }
    async fn embed_query(&self, _text: &str) -> OceResult<Vec<f32>> {
        Ok(vec![1.0, 1.0])
    }
}

async fn factory(tag: &str) -> (Arc<dyn UnitOfWorkFactory>, PathBuf) {
    let path = std::env::temp_dir().join(format!("oce-app-batch-{tag}-{}.db", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let url = format!("sqlite+aiosqlite:///{}", path.display());
    let pool = oce_db::connect_and_migrate(&url, 4, 0).await.unwrap();
    (Arc::new(SqlUnitOfWorkFactory::new(pool)), path)
}

fn service(
    factory: &Arc<dyn UnitOfWorkFactory>,
    embedder: Arc<LenEmbedder>,
    index: Arc<RecordingIndex>,
    concurrency: usize,
) -> IndexingService {
    IndexingService::new(
        factory.clone(),
        Arc::new(TwoLineChunker),
        embedder,
        index,
        None,
        true,
    )
    .with_embed_concurrency(concurrency)
}

fn item(path: &str, content: &str) -> IngestItem {
    IngestItem {
        blob_name: sha256_hex(format!("{path}\0{content}").as_bytes()),
        path: path.into(),
        content: content.into(),
    }
}

fn source(i: usize, lines: usize) -> String {
    (0..lines)
        .map(|l| format!("line {i}-{l}"))
        .collect::<Vec<_>>()
        .join("\n")
}

async fn statuses(f: &Arc<dyn UnitOfWorkFactory>, names: &[String]) -> Vec<BlobStatus> {
    let uow = f.begin().await.unwrap();
    let got = uow.blobs().get_many(names).await.unwrap();
    names.iter().map(|n| got[n].status).collect()
}

/// 整批索引：普通文件、空文件、二进制/忽略路径、重复条目混在一起，结果全部正确。
#[tokio::test]
async fn batch_ingest_and_embed_writes_everything_once() {
    let (f, path) = factory("mixed").await;
    let index = Arc::new(RecordingIndex::default());
    let embedder = Arc::new(LenEmbedder {
        delay: Duration::ZERO,
        fail: false,
        calls: AtomicUsize::new(0),
    });
    let svc = service(&f, embedder, index.clone(), 3);

    let mut items: Vec<IngestItem> = (0..30)
        .map(|i| item(&format!("src/f{i}.py"), &source(i, 5)))
        .collect();
    items.push(item("empty.py", ""));
    items.push(item("bin.dat", "ab\0cd"));
    items.push(items[0].clone()); // 同批重复条目
    let pending = svc.ingest(&items).await.unwrap();
    assert_eq!(pending.len(), 31, "30 个文件 + 空文件为 pending，二进制直接 ready，重复去重");

    svc.embed_pending(&pending, true).await.unwrap();
    let all: Vec<String> = items.iter().map(|i| i.blob_name.clone()).collect();
    assert!(
        statuses(&f, &all)
            .await
            .iter()
            .all(|s| *s == BlobStatus::Ready)
    );

    // 每个文件 5 行 -> 3 个 chunk，共 90 个向量条目；每个条目的向量与其文本长度一致。
    let stored = index.items.lock().unwrap().clone();
    assert_eq!(stored.len(), 90);
    for it in &stored {
        assert_eq!(it.dense_vector[0] as usize, 8 + it.path.len() + it.content.len());
    }

    // staging 已清空；符号/关联随 blob 存在。
    let uow = f.begin().await.unwrap();
    assert!(
        uow.blobs()
            .get_staging_many(&all)
            .await
            .unwrap()
            .is_empty()
    );
    let b0 = uow.blobs().get(&items[0].blob_name).await.unwrap().unwrap();
    assert_eq!(b0.chunks.len(), 3);
    drop(uow);

    // 已就绪 blob 再次上传：不回到 pending，也不重复嵌入。
    let again = svc.ingest(&items).await.unwrap();
    assert!(again.is_empty());
    assert_eq!(index.items.lock().unwrap().len(), 90);
    let _ = std::fs::remove_file(path);
}

/// 嵌入批次并发：10 个批次、每批 100ms，并发 5 时应明显快于串行，且 upsert 内容完整。
#[tokio::test]
async fn embedding_batches_run_concurrently_and_complete() {
    let (f, path) = factory("pipe").await;
    let index = Arc::new(RecordingIndex::default());
    let embedder = Arc::new(LenEmbedder {
        delay: Duration::from_millis(100),
        fail: false,
        calls: AtomicUsize::new(0),
    });
    let svc = service(&f, embedder.clone(), index.clone(), 5);
    // 64 个 chunk 一批；128 个文件 * 5 个 chunk = 640 -> 10 批。
    let items: Vec<IngestItem> = (0..128)
        .map(|i| item(&format!("d/f{i}.py"), &source(i, 10)))
        .collect();
    let pending = svc.ingest(&items).await.unwrap();
    let started = Instant::now();
    let embedded = svc.embed_pending(&pending, true).await.unwrap();
    let elapsed = started.elapsed();
    assert_eq!(embedded, 640);
    assert_eq!(index.items.lock().unwrap().len(), 640);
    assert_eq!(embedder.calls.load(Ordering::SeqCst), 10);
    assert!(
        elapsed < Duration::from_millis(900),
        "10 批 * 100ms 串行需 1s，并发 5 应约 200ms+，实际 {elapsed:?}"
    );
    // 合并写入：upsert 次数不超过批次数。
    assert!(index.upserts.load(Ordering::SeqCst) <= 10);
    let _ = std::fs::remove_file(path);
}

/// 嵌入失败：整批置 error 且返回错误，不留半成品 ready。
#[tokio::test]
async fn embedding_failure_marks_batch_error() {
    let (f, path) = factory("fail").await;
    let index = Arc::new(RecordingIndex::default());
    let embedder = Arc::new(LenEmbedder {
        delay: Duration::ZERO,
        fail: true,
        calls: AtomicUsize::new(0),
    });
    let svc = service(&f, embedder, index, 2);
    let items: Vec<IngestItem> = (0..5)
        .map(|i| item(&format!("e{i}.py"), &source(i, 4)))
        .collect();
    let pending = svc.ingest(&items).await.unwrap();
    assert!(svc.embed_pending(&pending, true).await.is_err());
    assert!(
        statuses(&f, &pending)
            .await
            .iter()
            .all(|s| *s == BlobStatus::Error)
    );
    let _ = std::fs::remove_file(path);
}

/// 并发上传同一批文件（多个服务实例同时 ingest + embed）：最终全部 ready，没有被回退成 pending。
#[tokio::test]
async fn concurrent_ingest_and_embed_never_regress_status() {
    let (f, path) = factory("conc").await;
    let index = Arc::new(RecordingIndex::default());
    let items: Vec<IngestItem> = (0..40)
        .map(|i| item(&format!("c/f{i}.py"), &source(i, 6)))
        .collect();
    let mut tasks = Vec::new();
    for round in 0..4 {
        let embedder = Arc::new(LenEmbedder {
            delay: Duration::from_millis(5),
            fail: false,
            calls: AtomicUsize::new(0),
        });
        let svc = service(&f, embedder, index.clone(), 2);
        let items = items.clone();
        tasks.push(tokio::spawn(async move {
            for _ in 0..3 {
                let pending = svc.ingest(&items).await.unwrap();
                svc.embed_pending(&pending, true).await.unwrap();
                tokio::time::sleep(Duration::from_millis(round)).await;
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    let all: Vec<String> = items.iter().map(|i| i.blob_name.clone()).collect();
    assert!(
        statuses(&f, &all)
            .await
            .iter()
            .all(|s| *s == BlobStatus::Ready)
    );
    let uow = f.begin().await.unwrap();
    for name in &all {
        let b = uow.blobs().get(name).await.unwrap().unwrap();
        assert_eq!(b.chunks.len(), 3, "关联不能被重复写成倍数");
    }
    let _ = std::fs::remove_file(path);
}
