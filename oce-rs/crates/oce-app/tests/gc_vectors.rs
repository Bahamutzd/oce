//! GC 删向量的代次保护（审阅 P1-4）：元数据提交删除之后、删向量之前，同名 blob 被重新上传并嵌入时，
//! 迟到的向量删除不能清掉新一代向量；正在嵌入的 blob 要等嵌入写完再复核。SQLite 临时文件库。

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use oce_app::{IndexingService, IngestItem};
use oce_core::OceResult;
use oce_core::chunk::{Chunk, sha256_hex};
use oce_core::ports::{Chunker, Embedder, UnitOfWorkFactory, VectorIndex, VectorItem};
use oce_store::SqlUnitOfWorkFactory;
use tokio::sync::{Notify, Semaphore};

struct OneChunk;

impl Chunker for OneChunk {
    fn chunk(&self, content: &str, _path: &str) -> Vec<Chunk> {
        Chunk::new("", content, 1, 1, None).into_iter().collect()
    }
}

/// 记录每个 blob 当前是否有向量：upsert 加入、delete 移除。
#[derive(Default)]
struct RecordingIndex {
    live: Mutex<BTreeSet<String>>,
}

impl RecordingIndex {
    fn has(&self, name: &str) -> bool {
        self.live.lock().unwrap().contains(name)
    }
}

#[async_trait]
impl VectorIndex for RecordingIndex {
    async fn upsert(&self, items: &[VectorItem]) -> OceResult<()> {
        let mut live = self.live.lock().unwrap();
        for item in items {
            live.insert(item.blob_name.clone());
        }
        Ok(())
    }
    async fn delete(&self, blob_names: &[String]) -> OceResult<()> {
        let mut live = self.live.lock().unwrap();
        for name in blob_names {
            live.remove(name);
        }
        Ok(())
    }
}

/// `gated` 时每次嵌入先通知 `entered`、再等 `gate` 放行。
struct GatedEmbedder {
    gated: bool,
    entered: Notify,
    gate: Semaphore,
}

impl GatedEmbedder {
    fn new(gated: bool) -> Arc<Self> {
        Arc::new(Self {
            gated,
            entered: Notify::new(),
            gate: Semaphore::new(0),
        })
    }
}

#[async_trait]
impl Embedder for GatedEmbedder {
    async fn embed_documents(&self, texts: &[String]) -> OceResult<Vec<Vec<f32>>> {
        if self.gated {
            self.entered.notify_one();
            let _ = self.gate.acquire().await.map(|p| p.forget());
        }
        Ok(texts.iter().map(|_| vec![0.1, 0.2, 0.3, 0.4]).collect())
    }
    async fn embed_query(&self, _text: &str) -> OceResult<Vec<f32>> {
        Ok(vec![0.1, 0.2, 0.3, 0.4])
    }
}

async fn setup(
    tag: &str,
    embedder: Arc<GatedEmbedder>,
) -> (
    tempfile::TempDir,
    Arc<dyn UnitOfWorkFactory>,
    Arc<IndexingService>,
    Arc<RecordingIndex>,
) {
    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite+aiosqlite:///{}",
        dir.path().join(format!("{tag}.db")).display()
    );
    let pool = oce_db::connect_and_migrate(&url, 4, 0).await.unwrap();
    let factory: Arc<dyn UnitOfWorkFactory> = Arc::new(SqlUnitOfWorkFactory::new(pool));
    let index = Arc::new(RecordingIndex::default());
    let svc = Arc::new(IndexingService::new(
        factory.clone(),
        Arc::new(OneChunk),
        embedder,
        index.clone(),
        None,
        true,
    ));
    (dir, factory, svc, index)
}

fn item() -> IngestItem {
    let content = "def handler():\n    return 1\n".to_owned();
    IngestItem {
        blob_name: sha256_hex(format!("src/a.py{content}").as_bytes()),
        path: "src/a.py".into(),
        content,
    }
}

/// 模拟 GC 已提交的元数据删除。
async fn delete_meta(factory: &Arc<dyn UnitOfWorkFactory>, name: &str) {
    let uow = factory.begin().await.unwrap();
    uow.blobs().delete_many(&[name.to_owned()]).await.unwrap();
    uow.commit().await.unwrap();
}

/// GC 删掉元数据后、删向量之前，同名文件被重新上传并嵌入完：迟到的向量删除复核到 blob 又在库里，不删新向量。
/// 再次被清理（元数据又删掉）时才删。
#[tokio::test]
async fn late_vector_delete_keeps_reuploaded_generation() {
    let (_dir, factory, svc, index) = setup("reupload", GatedEmbedder::new(false)).await;
    let x = item();
    let name = x.blob_name.clone();
    svc.ingest(std::slice::from_ref(&x)).await.unwrap();
    svc.embed_pending(std::slice::from_ref(&name), true)
        .await
        .unwrap();
    assert!(index.has(&name));

    delete_meta(&factory, &name).await;
    // 重新上传、重新嵌入：新一代向量写入。
    svc.ingest(std::slice::from_ref(&x)).await.unwrap();
    svc.embed_pending(std::slice::from_ref(&name), true)
        .await
        .unwrap();
    assert!(index.has(&name));

    let deleted = svc
        .delete_vectors_if_gone(std::slice::from_ref(&name))
        .await
        .unwrap();
    assert!(deleted.is_empty(), "重新上传的 blob 不删向量");
    assert!(index.has(&name), "新一代向量保留");

    delete_meta(&factory, &name).await;
    let deleted = svc
        .delete_vectors_if_gone(std::slice::from_ref(&name))
        .await
        .unwrap();
    assert_eq!(deleted, vec![name.clone()]);
    assert!(!index.has(&name));
}

/// 正在嵌入的 blob：GC 删向量要等这次嵌入把向量写完再复核，不会出现「先删、后被嵌入写回」的孤儿向量。
#[tokio::test]
async fn vector_delete_waits_for_inflight_embedding() {
    let embedder = GatedEmbedder::new(true);
    let (_dir, factory, svc, index) = setup("inflight", embedder.clone()).await;
    let x = item();
    let name = x.blob_name.clone();
    svc.ingest(std::slice::from_ref(&x)).await.unwrap();
    let embedding = {
        let svc = svc.clone();
        let name = name.clone();
        tokio::spawn(async move { svc.embed_pending(&[name], true).await })
    };
    embedder.entered.notified().await;
    // 嵌入进行中，GC 删掉了元数据。
    delete_meta(&factory, &name).await;
    let deleting = {
        let svc = svc.clone();
        let name = name.clone();
        tokio::spawn(async move { svc.delete_vectors_if_gone(&[name]).await })
    };
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!deleting.is_finished(), "嵌入占着这个 blob 时删向量要等");
    embedder.gate.add_permits(1);
    embedding.await.unwrap().unwrap();
    let deleted = deleting.await.unwrap().unwrap();
    assert_eq!(deleted, vec![name.clone()]);
    assert!(!index.has(&name), "嵌入写回的向量随后被删掉，不留孤儿");
}
