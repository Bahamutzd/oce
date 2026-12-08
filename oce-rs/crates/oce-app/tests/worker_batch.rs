//! worker 微批测试：一批 blob 一次嵌入，但 ack / 重试 / 置 error 仍然逐 blob 生效。

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use oce_app::{EmbedWorker, IndexingService, IngestItem};
use oce_core::blob::BlobStatus;
use oce_core::chunk::{Chunk, sha256_hex};
use oce_core::ports::{Chunker, Embedder, Queue, UnitOfWorkFactory, VectorIndex, VectorItem};
use oce_core::{OceError, OceResult};
use oce_queue::InMemoryQueue;
use oce_store::SqlUnitOfWorkFactory;

struct OneChunk;

impl Chunker for OneChunk {
    fn chunk(&self, content: &str, _path: &str) -> Vec<Chunk> {
        let lines = u32::try_from(content.lines().count().max(1)).unwrap_or(1);
        Chunk::new("", content, 1, lines, None)
            .into_iter()
            .collect()
    }
}

struct NoopIndex;

#[async_trait]
impl VectorIndex for NoopIndex {
    async fn upsert(&self, _items: &[VectorItem]) -> OceResult<()> {
        Ok(())
    }
    async fn delete(&self, _blob_names: &[String]) -> OceResult<()> {
        Ok(())
    }
}

/// 输入里含 `BADMARK` 的调用整次失败（模拟单个坏文件拖垮整批嵌入）；记录单次调用的最大文本数。
#[derive(Default)]
struct PoisonEmbedder {
    calls: AtomicUsize,
    max_texts: AtomicUsize,
}

#[async_trait]
impl Embedder for PoisonEmbedder {
    async fn embed_documents(&self, texts: &[String]) -> OceResult<Vec<Vec<f32>>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.max_texts.fetch_max(texts.len(), Ordering::SeqCst);
        if texts.iter().any(|t| t.contains("BADMARK")) {
            return Err(OceError::infra("boom"));
        }
        Ok(texts.iter().map(|_| vec![0.1, 0.2, 0.3, 0.4]).collect())
    }
    async fn embed_query(&self, _text: &str) -> OceResult<Vec<f32>> {
        Ok(vec![0.1, 0.2, 0.3, 0.4])
    }
}

async fn sqlite_factory(tag: &str) -> (Arc<dyn UnitOfWorkFactory>, PathBuf) {
    let path = std::env::temp_dir().join(format!("oce-app-wb-{tag}-{}.db", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let url = format!("sqlite+aiosqlite:///{}", path.display());
    let pool = oce_db::connect_and_migrate(&url, 4, 0).await.unwrap();
    (Arc::new(SqlUnitOfWorkFactory::new(pool)), path)
}

fn item(i: usize, bad: bool) -> IngestItem {
    let content = format!(
        "def f{i}():\n    return {i}\n{}",
        if bad { "BADMARK" } else { "" }
    );
    let path = format!("m{i}.py");
    IngestItem {
        blob_name: sha256_hex(format!("{path}{content}").as_bytes()),
        path,
        content,
    }
}

async fn status_of(factory: &Arc<dyn UnitOfWorkFactory>, name: &str) -> (BlobStatus, i32) {
    let uow = factory.begin().await.unwrap();
    let blob = uow.blobs().get(name).await.unwrap().unwrap();
    (blob.status, blob.retry_count)
}

async fn wait_until_drained(queue: &Arc<InMemoryQueue>) {
    for _ in 0..200 {
        if queue.inflight_set().await.unwrap().is_empty() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("队列在限定时间内未排空");
}

fn setup(
    factory: &Arc<dyn UnitOfWorkFactory>,
    embedder: &Arc<PoisonEmbedder>,
    max_retries: i32,
) -> (Arc<IndexingService>, Arc<InMemoryQueue>, Arc<EmbedWorker>) {
    let svc = Arc::new(IndexingService::new(
        factory.clone(),
        Arc::new(OneChunk),
        embedder.clone(),
        Arc::new(NoopIndex),
        None,
        true,
    ));
    let queue = Arc::new(InMemoryQueue::new());
    let worker = Arc::new(EmbedWorker::new(
        queue.clone() as Arc<dyn Queue>,
        svc.clone(),
        1,
        max_retries,
    ));
    (svc, queue, worker)
}

#[tokio::test]
async fn micro_batch_isolates_bad_blob_and_counts_per_blob() {
    let (factory, path) = sqlite_factory("poison").await;
    let embedder = Arc::new(PoisonEmbedder::default());
    let (svc, queue, worker) = setup(&factory, &embedder, 2);

    let items: Vec<IngestItem> = (0..5).map(|i| item(i, i == 2)).collect();
    svc.ingest(&items).await.unwrap();
    // 先入队再启动，保证第一次出队就能看到整批。
    for it in &items {
        queue.enqueue(&it.blob_name).await.unwrap();
    }
    worker.start().await.unwrap();
    wait_until_drained(&queue).await;
    worker.stop().await;

    for (i, it) in items.iter().enumerate() {
        let (status, retries) = status_of(&factory, &it.blob_name).await;
        if i == 2 {
            // max_retries=2：坏文件只在自己身上累计 2 次后置 error。
            assert_eq!((status, retries), (BlobStatus::Error, 2));
        } else {
            assert_eq!((status, retries), (BlobStatus::Ready, 0), "blob {i}");
        }
    }
    assert!(
        embedder.max_texts.load(Ordering::SeqCst) >= 5,
        "应出现过一次多 blob 的批量嵌入调用"
    );
    assert!(queue.inflight_set().await.unwrap().is_empty());
    let _ = std::fs::remove_file(path);
}

#[tokio::test]
async fn micro_batch_embeds_clean_batch_in_one_call_and_acks_all() {
    let (factory, path) = sqlite_factory("clean").await;
    let embedder = Arc::new(PoisonEmbedder::default());
    let (svc, queue, worker) = setup(&factory, &embedder, 3);
    let items: Vec<IngestItem> = (0..6).map(|i| item(i, false)).collect();
    svc.ingest(&items).await.unwrap();
    for it in &items {
        queue.enqueue(&it.blob_name).await.unwrap();
    }
    worker.start().await.unwrap();
    wait_until_drained(&queue).await;
    worker.stop().await;
    for it in &items {
        assert_eq!(
            status_of(&factory, &it.blob_name).await,
            (BlobStatus::Ready, 0)
        );
    }
    assert!(embedder.max_texts.load(Ordering::SeqCst) >= 6);
    assert_eq!(queue.size().await.unwrap(), 0);
    let _ = std::fs::remove_file(path);
}
