//! 索引并发收尾与 worker 重启测试：用 SQLite 文件库 + 可控 embedder 复现竞态。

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
use tokio::sync::{Notify, Semaphore};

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

/// 可控 embedder：进入时通知 `entered`；`gated` 时等 `gate` 放行；按 `fail` 成功或失败。
struct GatedEmbedder {
    fail: bool,
    delay: Duration,
    gated: bool,
    entered: Notify,
    gate: Semaphore,
    calls: AtomicUsize,
}

impl GatedEmbedder {
    fn new(fail: bool, gated: bool, delay: Duration) -> Arc<Self> {
        Arc::new(Self {
            fail,
            delay,
            gated,
            entered: Notify::new(),
            gate: Semaphore::new(0),
            calls: AtomicUsize::new(0),
        })
    }
}

#[async_trait]
impl Embedder for GatedEmbedder {
    async fn embed_documents(&self, texts: &[String]) -> OceResult<Vec<Vec<f32>>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.entered.notify_one();
        if self.gated {
            let _ = self.gate.acquire().await.map(|p| p.forget());
        }
        tokio::time::sleep(self.delay).await;
        if self.fail {
            return Err(OceError::infra("boom"));
        }
        Ok(texts.iter().map(|_| vec![0.1, 0.2, 0.3, 0.4]).collect())
    }
    async fn embed_query(&self, _text: &str) -> OceResult<Vec<f32>> {
        Ok(vec![0.1, 0.2, 0.3, 0.4])
    }
}

async fn sqlite_factory(tag: &str) -> (Arc<dyn UnitOfWorkFactory>, PathBuf) {
    let path = std::env::temp_dir().join(format!("oce-app-conc-{tag}-{}.db", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let url = format!("sqlite+aiosqlite:///{}", path.display());
    let pool = oce_db::connect_and_migrate(&url, 4, 0).await.unwrap();
    (Arc::new(SqlUnitOfWorkFactory::new(pool)), path)
}

fn service(factory: &Arc<dyn UnitOfWorkFactory>, embedder: Arc<GatedEmbedder>) -> IndexingService {
    IndexingService::new(
        factory.clone(),
        Arc::new(OneChunk),
        embedder,
        Arc::new(NoopIndex),
        None,
        true,
    )
}

fn item(content: &str) -> IngestItem {
    IngestItem {
        blob_name: sha256_hex(format!("a.py{content}").as_bytes()),
        path: "a.py".into(),
        content: content.into(),
    }
}

async fn status_of(factory: &Arc<dyn UnitOfWorkFactory>, name: &str) -> (BlobStatus, i32) {
    let uow = factory.begin().await.unwrap();
    let blob = uow.blobs().get(name).await.unwrap().unwrap();
    (blob.status, blob.retry_count)
}

/// 两个「实例」（各自独立的进程内占用表，模拟多实例）并发处理同一 blob：
/// 失败的一方较晚收尾，不能把对方已提交的 ready 改回 error。
#[tokio::test]
async fn late_failure_does_not_override_ready_from_other_instance() {
    let (factory, path) = sqlite_factory("late-fail").await;
    let failing = GatedEmbedder::new(true, true, Duration::ZERO);
    let ok = GatedEmbedder::new(false, false, Duration::ZERO);
    let svc_fail = Arc::new(service(&factory, failing.clone()));
    let svc_ok = service(&factory, ok);

    let it = item("def f():\n    return 1\n");
    svc_ok.ingest(std::slice::from_ref(&it)).await.unwrap();
    let names = vec![it.blob_name.clone()];

    // 失败方先进入嵌入阶段并卡住。
    let names2 = names.clone();
    let svc = svc_fail.clone();
    let late = tokio::spawn(async move { svc.embed_pending(&names2, true).await });
    failing.entered.notified().await;

    // 成功方完整跑完，blob 变 ready。
    svc_ok.embed_pending(&names, true).await.unwrap();
    assert_eq!(
        status_of(&factory, &it.blob_name).await.0,
        BlobStatus::Ready
    );

    // 放行失败方：它返回错误，但不得改动 ready。
    failing.gate.add_permits(1);
    assert!(late.await.unwrap().is_err());
    assert_eq!(
        status_of(&factory, &it.blob_name).await.0,
        BlobStatus::Ready
    );
    let _ = std::fs::remove_file(path);
}

/// 同一服务内多个并发任务处理同一 blob：只有一个真正嵌入，其余等待后复查。
#[tokio::test]
async fn same_process_concurrent_embed_pending_is_deduplicated() {
    let (factory, path) = sqlite_factory("dedup").await;
    let embedder = GatedEmbedder::new(false, false, Duration::from_millis(200));
    let svc = Arc::new(service(&factory, embedder.clone()));
    let it = item("def g():\n    return 2\n");
    svc.ingest(std::slice::from_ref(&it)).await.unwrap();
    let names = vec![it.blob_name.clone()];

    let mut tasks = Vec::new();
    for _ in 0..3 {
        let (svc, names) = (svc.clone(), names.clone());
        tasks.push(tokio::spawn(async move {
            svc.embed_pending(&names, true).await
        }));
    }
    let mut embedded = 0;
    for t in tasks {
        embedded += t.await.unwrap().unwrap();
    }
    assert_eq!(embedded, 1, "只应嵌入一次");
    assert_eq!(embedder.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        status_of(&factory, &it.blob_name).await.0,
        BlobStatus::Ready
    );
    let _ = std::fs::remove_file(path);
}

/// worker 失败收尾同样用条件更新：blob 已被别处置 ready 时不改 retry_count/状态。
#[tokio::test]
async fn worker_failure_does_not_touch_blob_already_ready() {
    let (factory, path) = sqlite_factory("worker-late").await;
    let failing = GatedEmbedder::new(true, true, Duration::ZERO);
    let ok = GatedEmbedder::new(false, false, Duration::ZERO);
    let svc_fail = Arc::new(service(&factory, failing.clone()));
    let svc_ok = service(&factory, ok);
    let queue = Arc::new(InMemoryQueue::new());
    let worker = Arc::new(EmbedWorker::new(
        queue.clone() as Arc<dyn Queue>,
        svc_fail,
        1,
        1,
    ));

    let it = item("def h():\n    return 3\n");
    svc_ok.ingest(std::slice::from_ref(&it)).await.unwrap();
    let names = vec![it.blob_name.clone()];

    worker.start().await.unwrap();
    queue.enqueue(&it.blob_name).await.unwrap();
    failing.entered.notified().await;
    svc_ok.embed_pending(&names, false).await.unwrap();
    failing.gate.add_permits(1);
    // 等 worker 走完失败收尾（嵌入失败 -> handle_failure）。
    tokio::time::sleep(Duration::from_millis(500)).await;
    worker.stop().await;

    // max_retries=1：旧实现会在此把 ready 覆盖为 error。
    assert_eq!(
        status_of(&factory, &it.blob_name).await,
        (BlobStatus::Ready, 0)
    );
    let _ = std::fs::remove_file(path);
}

/// start → stop → start 之后 worker 仍能消费（停止信号必须被复位）。
#[tokio::test]
async fn worker_keeps_consuming_after_restart() {
    let (factory, path) = sqlite_factory("restart").await;
    let embedder = GatedEmbedder::new(false, false, Duration::ZERO);
    let svc = Arc::new(service(&factory, embedder));
    let queue = Arc::new(InMemoryQueue::new());
    let worker = Arc::new(EmbedWorker::new(
        queue.clone() as Arc<dyn Queue>,
        svc.clone(),
        1,
        3,
    ));

    worker.start().await.unwrap();
    worker.stop().await;
    assert!(!worker.is_running());
    worker.start().await.unwrap();
    assert!(worker.is_running());

    let it = item("def k():\n    return 4\n");
    svc.ingest(std::slice::from_ref(&it)).await.unwrap();
    queue.enqueue(&it.blob_name).await.unwrap();
    let mut ready = false;
    for _ in 0..100 {
        if status_of(&factory, &it.blob_name).await.0 == BlobStatus::Ready {
            ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    worker.stop().await;
    assert!(ready, "重启后的 worker 应继续消费队列");
    let _ = std::fs::remove_file(path);
}
