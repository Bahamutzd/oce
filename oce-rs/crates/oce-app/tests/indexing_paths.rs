//! 路径向量的写入与清理：过滤规则升级后旧 blob 的向量残留、没有有效 chunk 的 blob 不写路径向量。
//! 用 SQLite 文件库 + 记录型向量库 / 路径库，逐项检查写入与删除了哪些 blob。

use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use oce_app::{IndexingService, IngestItem};
use oce_core::blob::{Blob, BlobStatus};
use oce_core::chunk::{Chunk, sha256_hex};
use oce_core::ports::{
    Chunker, Embedder, PathDoc, PathSearchStore, UnitOfWorkFactory, VectorIndex, VectorItem,
};
use oce_core::{OceError, OceResult, PathSearchResult};
use oce_store::SqlUnitOfWorkFactory;

/// 每个非空白行一个 chunk：只有空白的文件没有有效 chunk。
struct PerLine;

impl Chunker for PerLine {
    fn chunk(&self, content: &str, _path: &str) -> Vec<Chunk> {
        content
            .lines()
            .enumerate()
            .filter(|(_, line)| !line.trim().is_empty())
            .filter_map(|(i, line)| {
                let n = u32::try_from(i + 1).ok()?;
                Chunk::new("", line, n, n, None).ok()
            })
            .collect()
    }
}

/// 接下来 `n` 次删除失败（模拟向量库 / 路径库删除出错）。
fn take_failure(n: &Mutex<usize>) -> OceResult<()> {
    let mut left = n.lock().unwrap();
    if *left > 0 {
        *left -= 1;
        return Err(OceError::Infrastructure("delete failed".into()));
    }
    Ok(())
}

#[derive(Default)]
struct RecordingIndex {
    upserted: Mutex<Vec<String>>,
    deleted: Mutex<Vec<String>>,
    fail_deletes: Mutex<usize>,
}

#[async_trait]
impl VectorIndex for RecordingIndex {
    async fn upsert(&self, items: &[VectorItem]) -> OceResult<()> {
        let mut upserted = self.upserted.lock().unwrap();
        upserted.extend(items.iter().map(|i| i.blob_name.clone()));
        Ok(())
    }
    async fn delete(&self, blob_names: &[String]) -> OceResult<()> {
        take_failure(&self.fail_deletes)?;
        self.deleted.lock().unwrap().extend_from_slice(blob_names);
        Ok(())
    }
}

#[derive(Default)]
struct RecordingPaths {
    inserted: Mutex<Vec<String>>,
    deleted: Mutex<Vec<String>>,
    fail_deletes: Mutex<usize>,
}

#[async_trait]
impl PathSearchStore for RecordingPaths {
    async fn search_paths(
        &self,
        _query_vector: &[f32],
        _allowed_blob_names: Option<&[String]>,
        _top_k: usize,
    ) -> OceResult<Vec<PathSearchResult>> {
        Ok(Vec::new())
    }
    async fn insert(&self, path_docs: &[PathDoc]) -> OceResult<usize> {
        let mut inserted = self.inserted.lock().unwrap();
        inserted.extend(path_docs.iter().map(|d| d.blob_name.clone()));
        Ok(path_docs.len())
    }
    async fn delete_by_blob_names(&self, blob_names: &[String]) -> OceResult<()> {
        take_failure(&self.fail_deletes)?;
        self.deleted.lock().unwrap().extend_from_slice(blob_names);
        Ok(())
    }
}

/// 记录每次文档嵌入调用的文本。
#[derive(Default)]
struct RecordingEmbedder {
    calls: Mutex<Vec<Vec<String>>>,
}

#[async_trait]
impl Embedder for RecordingEmbedder {
    async fn embed_documents(&self, texts: &[String]) -> OceResult<Vec<Vec<f32>>> {
        self.calls.lock().unwrap().push(texts.to_vec());
        Ok(texts.iter().map(|_| vec![0.1, 0.2, 0.3, 0.4]).collect())
    }
    async fn embed_query(&self, _text: &str) -> OceResult<Vec<f32>> {
        Ok(vec![0.1, 0.2, 0.3, 0.4])
    }
}

struct Env {
    factory: Arc<dyn UnitOfWorkFactory>,
    index: Arc<RecordingIndex>,
    paths: Arc<RecordingPaths>,
    embedder: Arc<RecordingEmbedder>,
    svc: IndexingService,
    db: PathBuf,
}

impl Env {
    async fn new(tag: &str) -> Self {
        Self::with_path_index(tag, true).await
    }

    /// `path_index = false`：路径索引关闭（不写路径向量），路径库只交给 `with_path_cleanup` 用于删除，
    /// 与容器装配一致。
    async fn with_path_index(tag: &str, path_index: bool) -> Self {
        let db =
            std::env::temp_dir().join(format!("oce-app-paths-{tag}-{}.db", std::process::id()));
        let _ = std::fs::remove_file(&db);
        let url = format!("sqlite+aiosqlite:///{}", db.display());
        let pool = oce_db::connect_and_migrate(&url, 4, 0).await.unwrap();
        let factory: Arc<dyn UnitOfWorkFactory> = Arc::new(SqlUnitOfWorkFactory::new(pool));
        let index = Arc::new(RecordingIndex::default());
        let paths = Arc::new(RecordingPaths::default());
        let embedder = Arc::new(RecordingEmbedder::default());
        let svc = IndexingService::new(
            factory.clone(),
            Arc::new(PerLine),
            embedder.clone(),
            index.clone(),
            path_index.then(|| paths.clone() as Arc<dyn PathSearchStore>),
            true,
        )
        .with_path_cleanup(paths.clone());
        Self {
            factory,
            index,
            paths,
            embedder,
            svc,
            db,
        }
    }

    /// 入库并把返回的 pending 全部嵌入。
    async fn index_items(&self, items: &[IngestItem]) {
        let pending = self.svc.ingest(items).await.unwrap();
        self.svc.embed_pending(&pending, true).await.unwrap();
    }

    async fn blob(&self, name: &str) -> Blob {
        let uow = self.factory.begin().await.unwrap();
        uow.blobs().get(name).await.unwrap().unwrap()
    }

    /// 文档嵌入的总条数（正文 chunk + 路径文档）。
    fn embedded_texts(&self) -> usize {
        self.embedder
            .calls
            .lock()
            .unwrap()
            .iter()
            .map(Vec::len)
            .sum()
    }
}

impl Drop for Env {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.db);
    }
}

fn item(name_seed: &str, path: &str, content: &str) -> IngestItem {
    IngestItem {
        blob_name: sha256_hex(name_seed.as_bytes()),
        path: path.into(),
        content: content.into(),
    }
}

/// 旧版本当正文索引过的 blob（有 chunk、chunk 向量、路径向量），升级后被判为忽略：
/// 与 GC 一样同时删 chunk 向量与路径向量。测试里换成被忽略的路径来模拟「规则升级后重新判定」。
#[tokio::test]
async fn reclassified_ignored_blob_drops_chunk_and_path_vectors() {
    let env = Env::new("reclass-chunks").await;
    let old = item("a", "src/a.js", "let a = 1\n");
    env.index_items(std::slice::from_ref(&old)).await;
    let name = old.blob_name.clone();
    assert!(!env.embedder.calls.lock().unwrap().is_empty());
    assert_eq!(*env.paths.inserted.lock().unwrap(), vec![name.clone()]);
    assert!(env.index.upserted.lock().unwrap().contains(&name));
    assert!(!env.blob(&name).await.chunks.is_empty());

    let now_ignored = item("a", "node_modules/a.js", "let a = 1\n");
    let pending = env.svc.ingest(&[now_ignored]).await.unwrap();
    assert!(pending.is_empty());
    assert_eq!(*env.index.deleted.lock().unwrap(), vec![name.clone()]);
    assert_eq!(*env.paths.deleted.lock().unwrap(), vec![name.clone()]);
    let blob = env.blob(&name).await;
    assert_eq!(
        (blob.status, blob.file_type.as_str()),
        (BlobStatus::Ready, "ignored")
    );
    assert!(blob.chunks.is_empty());
}

/// 只有路径向量、没有 chunk 的旧 blob（例如旧版本给空文件写过路径向量）同样要删路径向量；
/// 原来只看「有没有 chunk」，这类残留会一直留在路径库里。
#[tokio::test]
async fn reclassified_ignored_blob_without_chunks_drops_path_vector() {
    let env = Env::new("reclass-path-only").await;
    let name = sha256_hex(b"empty");
    {
        let uow = env.factory.begin().await.unwrap();
        let mut blob = Blob::new(&name, "src/empty.js").unwrap();
        blob.status = BlobStatus::Ready;
        uow.blobs().save_many(&[blob]).await.unwrap();
        uow.commit().await.unwrap();
    }
    env.paths
        .insert(&[PathDoc {
            path_id: format!("path_{name}"),
            blob_name: name.clone(),
            path: "src/empty.js".into(),
            path_document: "src empty js".into(),
            path_vector: vec![0.1, 0.2, 0.3, 0.4],
        }])
        .await
        .unwrap();

    let pending = env
        .svc
        .ingest(&[item("empty", "node_modules/empty.js", "")])
        .await
        .unwrap();
    assert!(pending.is_empty());
    assert_eq!(*env.paths.deleted.lock().unwrap(), vec![name.clone()]);
    assert_eq!(*env.index.deleted.lock().unwrap(), vec![name.clone()]);
    assert_eq!(env.blob(&name).await.file_type, "ignored");
}

/// 本来就被忽略的 blob 重复上传：从未写过向量，不触发任何删除。
#[tokio::test]
async fn reuploading_already_ignored_blob_deletes_nothing() {
    let env = Env::new("reupload-ignored").await;
    let ignored = item("dep", "node_modules/dep/index.js", "module.exports = 1\n");
    assert!(
        env.svc
            .ingest(std::slice::from_ref(&ignored))
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        env.svc
            .ingest(std::slice::from_ref(&ignored))
            .await
            .unwrap()
            .is_empty()
    );
    assert!(env.index.deleted.lock().unwrap().is_empty());
    assert!(env.paths.deleted.lock().unwrap().is_empty());
    assert_eq!(env.blob(&ignored.blob_name).await.file_type, "ignored");
}

/// 没有任何有效 chunk 的 blob（空文件、纯空白）不再算路径向量：路径命中靠首个 chunk 回填成结果，
/// 这类 blob 永远产生不了检索结果，只会占路径 top-k。有 chunk 的 blob 照常写路径向量，三者都 ready。
#[tokio::test]
async fn blobs_without_chunks_get_no_path_vector() {
    let env = Env::new("no-chunk-path").await;
    let code = item("code", "src/a.py", "x = 1\n");
    let empty = item("empty", "src/empty.py", "");
    let blank = item("blank", "src/blank.py", "\n   \n\t\n");
    env.index_items(&[code.clone(), empty.clone(), blank.clone()])
        .await;
    for it in [&code, &empty, &blank] {
        let blob = env.blob(&it.blob_name).await;
        assert_eq!(blob.status, BlobStatus::Ready, "{}", it.path);
    }
    assert!(env.blob(&empty.blob_name).await.chunks.is_empty());
    assert!(env.blob(&blank.blob_name).await.chunks.is_empty());
    assert_eq!(
        *env.paths.inserted.lock().unwrap(),
        vec![code.blob_name.clone()]
    );
    // 一条正文 chunk + 一条路径文档；原来还要多嵌入两条无效的路径文档。
    assert_eq!(env.embedded_texts(), 2);
}

/// 一组里全是没有有效 chunk 的 blob：不发任何嵌入请求，也不写路径向量，blob 照常 ready。
#[tokio::test]
async fn group_of_only_chunkless_blobs_makes_no_embedding_call() {
    let env = Env::new("only-chunkless").await;
    let empty = item("empty", "src/empty.py", "");
    let blank = item("blank", "src/blank.py", "  \n");
    env.index_items(&[empty.clone(), blank.clone()]).await;
    for it in [&empty, &blank] {
        assert_eq!(env.blob(&it.blob_name).await.status, BlobStatus::Ready);
    }
    assert_eq!(env.embedded_texts(), 0);
    assert!(env.paths.inserted.lock().unwrap().is_empty());
}

/// 重分类时向量删除失败：元数据保持旧的正文 blob（仍有 chunk），上传报错；客户端重传同一 blob 时再次判定、
/// 重试清理，成功后才变成 ignored。原先先提交 ignored 再删向量，删除失败后 blob 已是「无 chunk 的 ignored」，
/// 重传不会再清理，残留向量永远留下。chunk 向量与路径向量删除失败都按这个规则处理。
#[tokio::test]
async fn failed_reclassification_cleanup_is_retried_on_reupload() {
    for fail_paths in [true, false] {
        let env = Env::new(if fail_paths {
            "reclass-retry-paths"
        } else {
            "reclass-retry-chunks"
        })
        .await;
        let old = item("a", "src/a.js", "let a = 1\n");
        env.index_items(std::slice::from_ref(&old)).await;
        let name = old.blob_name.clone();
        let chunks = env.blob(&name).await.chunks;
        assert!(!chunks.is_empty());

        if fail_paths {
            *env.paths.fail_deletes.lock().unwrap() = 1;
        } else {
            *env.index.fail_deletes.lock().unwrap() = 1;
        }
        let now_ignored = item("a", "node_modules/a.js", "let a = 1\n");
        assert!(
            env.svc
                .ingest(std::slice::from_ref(&now_ignored))
                .await
                .is_err(),
            "fail_paths={fail_paths}"
        );
        let blob = env.blob(&name).await;
        assert_eq!(blob.file_type, "text", "清理失败时元数据不变");
        assert_eq!(blob.chunks, chunks);

        // 重传：再次判定为待清理，清理成功后才提交 ignored。
        let pending = env
            .svc
            .ingest(std::slice::from_ref(&now_ignored))
            .await
            .unwrap();
        assert!(pending.is_empty());
        assert!(env.index.deleted.lock().unwrap().contains(&name));
        assert!(env.paths.deleted.lock().unwrap().contains(&name));
        let blob = env.blob(&name).await;
        assert_eq!(
            (blob.status, blob.file_type.as_str()),
            (BlobStatus::Ready, "ignored")
        );
        assert!(blob.chunks.is_empty());

        // 之后再重传已是 ignored 的 blob：不再触发任何删除。
        let deletes = (
            env.index.deleted.lock().unwrap().len(),
            env.paths.deleted.lock().unwrap().len(),
        );
        env.svc
            .ingest(std::slice::from_ref(&now_ignored))
            .await
            .unwrap();
        assert_eq!(
            (
                env.index.deleted.lock().unwrap().len(),
                env.paths.deleted.lock().unwrap().len(),
            ),
            deletes
        );
    }
}

/// 路径索引关闭（不写路径向量）时，重分类与 GC 照样删路径向量：开启期间写过的路径向量不能因为关闭而留下，
/// 否则重新开启后它们会占路径召回的 top-k。
#[tokio::test]
async fn path_vectors_are_deleted_even_when_path_index_is_disabled() {
    let env = Env::with_path_index("paths-disabled", false).await;
    let old = item("a", "src/a.js", "let a = 1\n");
    let gone = item("b", "src/b.js", "let b = 2\n");
    env.index_items(&[old.clone(), gone.clone()]).await;
    assert!(
        env.paths.inserted.lock().unwrap().is_empty(),
        "关闭时不写路径向量"
    );
    // 模拟开启期间写过的路径向量。
    for it in [&old, &gone] {
        env.paths
            .insert(&[PathDoc {
                path_id: format!("path_{}", it.blob_name),
                blob_name: it.blob_name.clone(),
                path: it.path.clone(),
                path_document: it.path.clone(),
                path_vector: vec![0.1, 0.2, 0.3, 0.4],
            }])
            .await
            .unwrap();
    }

    let now_ignored = item("a", "node_modules/a.js", "let a = 1\n");
    env.svc.ingest(&[now_ignored]).await.unwrap();
    assert_eq!(
        *env.paths.deleted.lock().unwrap(),
        vec![old.blob_name.clone()]
    );
    assert_eq!(env.blob(&old.blob_name).await.file_type, "ignored");

    env.svc
        .delete_blobs(std::slice::from_ref(&gone.blob_name))
        .await
        .unwrap();
    assert_eq!(
        *env.paths.deleted.lock().unwrap(),
        vec![old.blob_name.clone(), gone.blob_name.clone()]
    );
}
