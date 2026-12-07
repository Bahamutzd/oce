//! 索引写路径（对应 Python `domain/services/indexing.py::IndexingPipeline` 与
//! `commands/ingest.py` 的 Ingest/EmbedPending/DeleteBlobs 三个处理器）。
//!
//! 与 Python 的结构差异：Python 的 `embed_pending` 在一个 UoW（事务）里完成切块、嵌入、写回，
//! 嵌入的网络调用期间一直占着数据库连接（SQLite 下还占着写锁）。这里拆成多个短事务：
//! 读取 → 切块（事务外、`spawn_blocking`）→ 写回 chunk → 嵌入（事务外）→ 标记 ready，
//! 任何网络调用期间都不持有连接。代价是阶段之间没有原子性，但每一步都是幂等的
//! （chunk 内容寻址、向量 upsert、`mark_ready` 重复执行无副作用）。

use std::collections::{BTreeSet, HashSet};
use std::sync::{Arc, Mutex};

use oce_chunk::{
    build_path_document, detect_language, extract_symbols, is_binary_source,
    is_ignored_source_path, is_indexable_path,
};
use oce_core::blob::{Blob, BlobStatus};
use oce_core::chunk::{Chunk, LocatedChunk};
use oce_core::ports::{
    Chunker, Embedder, PathDoc, PathSearchStore, UnitOfWorkFactory, VectorIndex, VectorItem,
};
use oce_core::symbols::SymbolOccurrence;
use oce_core::{OceError, OceResult};
use tokio::sync::Notify;
use tracing::{Instrument, info, info_span, warn};

/// 一批送去嵌入的 chunk 数（与 Python `embed_batch_size` 一致）。
const EMBED_BATCH_SIZE: usize = 64;

/// 上传内容：`(blob_name, path, content)`。
#[derive(Debug, Clone)]
pub struct IngestItem {
    pub blob_name: String,
    pub path: String,
    pub content: String,
}

pub struct IndexingService {
    uow_factory: Arc<dyn UnitOfWorkFactory>,
    chunker: Arc<dyn Chunker>,
    embedder: Arc<dyn Embedder>,
    vector_index: Arc<dyn VectorIndex>,
    /// `None` = 启动时路径索引关闭（不写路径向量）。
    path_store: Option<Arc<dyn PathSearchStore>>,
    /// `EMBED_ENABLED`：关闭时只切块，blob 保持 pending。
    embed_enabled: bool,
    /// 正在 `embed_pending` 中的 blob 占用表：同一进程内同一 blob 不并发嵌入，避免重复工作。
    /// 跨进程（多实例）的正确性由条件状态更新（`mark_status_if`）兜底。
    in_flight: Arc<InFlight>,
}

/// 进程内 blob 占用表。
#[derive(Default)]
struct InFlight {
    names: Mutex<HashSet<String>>,
    released: Notify,
}

/// 占用凭证：drop 时释放占用并唤醒等待者（含错误返回、future 被取消的路径）。
struct ClaimGuard {
    table: Arc<InFlight>,
    names: Vec<String>,
}

impl Drop for ClaimGuard {
    fn drop(&mut self) {
        // 没占到任何 blob 的凭证不能通知，否则等待者会被自己的空凭证唤醒而空转。
        if self.names.is_empty() {
            return;
        }
        if let Ok(mut set) = self.table.names.lock() {
            for name in &self.names {
                set.remove(name);
            }
        }
        self.table.released.notify_waiters();
    }
}

impl InFlight {
    /// 占用其中尚未被占用的 blob，返回 (凭证, 被别人占着的名字)。
    fn claim(self: &Arc<Self>, names: &[String]) -> (ClaimGuard, Vec<String>) {
        let mut mine = Vec::new();
        let mut others = Vec::new();
        if let Ok(mut set) = self.names.lock() {
            for name in names {
                if mine.contains(name) || others.contains(name) {
                    continue;
                }
                if set.insert(name.clone()) {
                    mine.push(name.clone());
                } else {
                    others.push(name.clone());
                }
            }
        }
        (
            ClaimGuard {
                table: Arc::clone(self),
                names: mine,
            },
            others,
        )
    }

    fn any_in_flight(&self, names: &[String]) -> bool {
        self.names
            .lock()
            .map(|set| names.iter().any(|n| set.contains(n)))
            .unwrap_or(false)
    }
}

impl IndexingService {
    pub fn new(
        uow_factory: Arc<dyn UnitOfWorkFactory>,
        chunker: Arc<dyn Chunker>,
        embedder: Arc<dyn Embedder>,
        vector_index: Arc<dyn VectorIndex>,
        path_store: Option<Arc<dyn PathSearchStore>>,
        embed_enabled: bool,
    ) -> Self {
        Self {
            uow_factory,
            chunker,
            embedder,
            vector_index,
            path_store,
            embed_enabled,
            in_flight: Arc::new(InFlight::default()),
        }
    }

    pub fn uow_factory(&self) -> &Arc<dyn UnitOfWorkFactory> {
        &self.uow_factory
    }

    /// 轻量入库：只写元数据与 staging 原文，切块与嵌入留给 `embed_pending`。
    /// 返回需要后续嵌入（入队）的 pending blob 名（去重、保持首次出现顺序）。
    pub async fn ingest(&self, items: &[IngestItem]) -> OceResult<Vec<String>> {
        if items.is_empty() {
            return Ok(Vec::new());
        }
        self.ingest_inner(items)
            .instrument(info_span!("idx.ingest"))
            .await
    }

    async fn ingest_inner(&self, items: &[IngestItem]) -> OceResult<Vec<String>> {
        let mut pending: Vec<String> = Vec::new();
        let mut stale_vectors: Vec<String> = Vec::new();
        let uow = self.uow_factory.begin().await?;
        for item in items {
            let existing = uow.blobs().get(&item.blob_name).await?;
            let is_binary = is_binary_source(&item.content);
            if is_binary || is_ignored_source_path(&item.path) {
                // 过滤规则升级后，旧版本留下的 chunk 与向量要一并清掉。
                if existing.as_ref().is_some_and(|b| !b.chunks.is_empty()) {
                    stale_vectors.push(item.blob_name.clone());
                    uow.blobs().delete(&item.blob_name).await?;
                }
                let mut blob = Blob::new(&item.blob_name, &item.path)?;
                blob.status = BlobStatus::Ready;
                blob.content_size = byte_len(&item.content);
                blob.language = detect_language(&item.path).map(str::to_owned);
                blob.file_type = if is_binary { "binary" } else { "ignored" }.to_owned();
                uow.blobs().save(&blob).await?;
                continue;
            }
            if let Some(mut existing) = existing
                && matches!(existing.status, BlobStatus::Pending | BlobStatus::Ready)
            {
                existing.touch();
                uow.blobs().save(&existing).await?;
                if existing.is_pending() && !pending.contains(&item.blob_name) {
                    pending.push(item.blob_name.clone());
                }
                continue;
            }
            let mut blob = Blob::new(&item.blob_name, &item.path)?;
            blob.content_size = byte_len(&item.content);
            blob.language = detect_language(&item.path).map(str::to_owned);
            blob.file_type = "text".to_owned();
            uow.blobs().save(&blob).await?;
            uow.blobs()
                .save_staging(&item.blob_name, &item.content)
                .await?;
            if !pending.contains(&item.blob_name) {
                pending.push(item.blob_name.clone());
            }
        }
        uow.commit().await?;
        if !stale_vectors.is_empty() {
            self.vector_index.delete(&stale_vectors).await?;
        }
        Ok(pending)
    }

    /// 处理 pending blob：切块（如需）→ 向量化 → 写回 → 置 ready。返回嵌入的 chunk 数。
    ///
    /// `mark_failures=true`（同步模式）：嵌入失败时把本批 blob 置 error 后返回错误，
    /// 但 `ServiceNotReady`（凭据未就绪，可恢复）不置 error，blob 保持 pending 等客户端重试。
    /// `mark_failures=false`（worker）：只返回错误，由 worker 按 `max_retries` 计数。
    ///
    /// 同一进程内同一 blob 只允许一个任务在处理：被占用的 blob 等对方结束后再复查
    /// （对方成功则已不是 pending，什么都不做；对方失败则由本任务接手）。
    pub async fn embed_pending(
        &self,
        blob_names: &[String],
        mark_failures: bool,
    ) -> OceResult<usize> {
        let mut remaining: Vec<String> = blob_names.to_vec();
        let mut total = 0usize;
        while !remaining.is_empty() {
            // 先登记 notified 再检查占用，避免错过释放通知。
            let notified = self.in_flight.released.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let (guard, others) = self.in_flight.claim(&remaining);
            if !guard.names.is_empty() {
                total += self.embed_claimed(&guard.names, mark_failures).await?;
            }
            drop(guard);
            if others.is_empty() {
                break;
            }
            if self.in_flight.any_in_flight(&others) {
                notified.await;
            }
            remaining = others;
        }
        Ok(total)
    }

    async fn embed_claimed(&self, blob_names: &[String], mark_failures: bool) -> OceResult<usize> {
        if blob_names.is_empty() {
            return Ok(0);
        }
        // 阶段 1：切块。结果里 `ready` 是无需嵌入直接就绪的 blob，`pending` 是带 chunk 待嵌入的。
        let (mut pending, mut ready) = self.chunk_pending(blob_names).await?;
        if pending.is_empty() && ready.is_empty() {
            return Ok(0);
        }
        // 嵌入关闭：切块已落库，但没有向量，绝不置 ready（READY 必须意味着可被检索）。
        // 保留 staging，待开关恢复后重新入队即可无损补嵌；路径索引同样依赖 embedder，跳过。
        if !self.embed_enabled {
            return Ok(0);
        }
        let pending_names: Vec<String> = pending.iter().map(|b| b.blob_name.clone()).collect();

        // 阶段 2：嵌入（事务外）。
        let embedded = match self.embed_chunks(&pending_names).await {
            Ok(embedded) => embedded,
            Err(error) => {
                if mark_failures && !matches!(error, OceError::ServiceNotReady(_)) {
                    self.mark_failed(&mut pending, &error).await;
                }
                return Err(error);
            }
        };

        // 阶段 3：标记 embedded / ready 并清理 staging。
        async {
        let uow = self.uow_factory.begin().await?;
        let hashes: Vec<String> = embedded
            .iter()
            .map(|c| c.content_hash.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        uow.chunks().mark_embedded(&hashes).await?;
        // 条件更新：只把仍为 pending 的置 ready，不用阶段 1 的旧快照整体覆盖
        // （否则会冲掉另一任务/实例已提交的状态）。
        uow.blobs()
            .mark_status_if(&pending_names, BlobStatus::Pending, BlobStatus::Ready, None)
            .await?;
        for blob in &mut pending {
            blob.mark_ready();
            uow.blobs().delete_staging(&blob.blob_name).await?;
        }
        uow.commit().await?;
        OceResult::Ok(())
        }
        .instrument(info_span!("idx.mark_ready"))
        .await?;
        ready.extend(pending);

        // 路径索引写入失败不影响主索引，仅记日志。
        self.index_paths(&ready)
            .instrument(info_span!("idx.paths"))
            .await;
        Ok(embedded.len())
    }

    /// 阶段 1：读 pending blob，必要时从 staging 取原文切块并落库。
    async fn chunk_pending(&self, blob_names: &[String]) -> OceResult<(Vec<Blob>, Vec<Blob>)> {
        // 读：blob + 需要切块的 staging 原文。
        let (blobs, contents) = async {
            let uow = self.uow_factory.begin().await?;
            let blobs = uow.blobs().find_pending(Some(blob_names)).await?;
            let mut contents: Vec<Option<String>> = Vec::with_capacity(blobs.len());
            for blob in &blobs {
                if blob.chunks.is_empty() {
                    contents.push(uow.blobs().get_staging(&blob.blob_name).await?);
                } else {
                    contents.push(None);
                }
            }
            OceResult::Ok((blobs, contents))
        }
        .instrument(info_span!("idx.chunk_read"))
        .await?;
        if blobs.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }

        // 切块是同步 CPU 计算（tree-sitter 等），放到阻塞线程池。
        let mut chunked: Vec<Option<Vec<Chunk>>> = Vec::with_capacity(blobs.len());
        for (blob, content) in blobs.iter().zip(&contents) {
            let Some(content) = content else {
                chunked.push(None);
                continue;
            };
            let chunker = self.chunker.clone();
            let (content, path) = (content.clone(), blob.path.clone());
            let chunks = tokio::task::spawn_blocking(move || {
                let _guard = info_span!("idx.chunk_cpu").entered();
                chunker.chunk(&content, &path)
            })
            .await
                .map_err(|e| OceError::infra(format!("chunking task failed: {e}")))?;
            chunked.push(Some(chunks));
        }

        // 写：chunk、blob_chunks、符号、状态。
        self.write_chunked(blobs, chunked)
            .instrument(info_span!("idx.chunk_write"))
            .await
    }

    async fn write_chunked(
        &self,
        blobs: Vec<Blob>,
        chunked: Vec<Option<Vec<Chunk>>>,
    ) -> OceResult<(Vec<Blob>, Vec<Blob>)> {
        let uow = self.uow_factory.begin().await?;
        let mut pending = Vec::new();
        let mut ready = Vec::new();
        for (mut blob, chunks) in blobs.into_iter().zip(chunked) {
            if !blob.chunks.is_empty() {
                pending.push(blob);
                continue;
            }
            let Some(chunks) = chunks else {
                if blob.content_size == 0 {
                    // 空文件没有 staging 内容，无需切块，直接 ready。
                    uow.blobs()
                        .mark_status_if(
                            std::slice::from_ref(&blob.blob_name),
                            BlobStatus::Pending,
                            BlobStatus::Ready,
                            None,
                        )
                        .await?;
                    blob.mark_ready();
                    ready.push(blob);
                } else {
                    // 条件更新：staging 可能刚被另一实例处理完并清掉，此时 blob 已是 ready，不能覆盖。
                    uow.blobs()
                        .mark_status_if(
                            std::slice::from_ref(&blob.blob_name),
                            BlobStatus::Pending,
                            BlobStatus::Error,
                            Some("staging content not found"),
                        )
                        .await?;
                }
                continue;
            };
            if chunks.is_empty() {
                // 无有效内容，直接 ready。
                uow.blobs()
                    .mark_status_if(
                        std::slice::from_ref(&blob.blob_name),
                        BlobStatus::Pending,
                        BlobStatus::Ready,
                        None,
                    )
                    .await?;
                blob.mark_ready();
                uow.blobs().delete_staging(&blob.blob_name).await?;
                ready.push(blob);
                continue;
            }
            uow.chunks().save_many(&chunks).await?;
            let mut symbols: Vec<(String, SymbolOccurrence)> = Vec::new();
            for chunk in &chunks {
                blob.add_chunk(chunk.to_ref());
                symbols.extend(
                    extract_symbols(&chunk.content, chunk.start_line, chunk.end_line)
                        .into_iter()
                        .map(|s| (chunk.content_hash.clone(), s)),
                );
            }
            uow.blobs().save(&blob).await?;
            // `save_symbols` 按 blob 整体覆盖，因此一个 blob 只能调用一次。
            uow.blobs().save_symbols(&blob.blob_name, &symbols).await?;
            pending.push(blob);
        }
        uow.commit().await?;
        Ok((pending, ready))
    }

    /// 阶段 2：嵌入 pending blob 的全部 chunk 并写入向量库，返回已嵌入的 chunk。
    async fn embed_chunks(&self, blob_names: &[String]) -> OceResult<Vec<LocatedChunk>> {
        let located = async {
            let uow = self.uow_factory.begin().await?;
            uow.chunks()
                .find_pending_for_blobs(blob_names, None)
                .await
        }
        .instrument(info_span!("idx.embed_read"))
        .await?;
        for batch in located.chunks(EMBED_BATCH_SIZE) {
            let texts: Vec<String> = batch.iter().map(LocatedChunk::embedding_text).collect();
            let vectors = self
                .embedder
                .embed_documents(&texts)
                .instrument(info_span!("idx.embed"))
                .await?;
            if vectors.len() != batch.len() {
                return Err(OceError::infra(format!(
                    "Embedding count mismatch: expected {}, got {}",
                    batch.len(),
                    vectors.len()
                )));
            }
            let items: Vec<VectorItem> = batch
                .iter()
                .zip(vectors)
                .map(|(chunk, vector)| VectorItem {
                    chunk_id: chunk.chunk_id(),
                    content_hash: chunk.content_hash.clone(),
                    content: chunk.content.clone(),
                    blob_name: chunk.blob_name.clone(),
                    path: chunk.path.clone(),
                    start_line: chunk.start_line,
                    end_line: chunk.end_line,
                    dense_vector: vector,
                })
                .collect();
            self.vector_index
                .upsert(&items)
                .instrument(info_span!("idx.upsert"))
                .await?;
        }
        Ok(located)
    }

    async fn mark_failed(&self, blobs: &mut [Blob], error: &OceError) {
        let result: OceResult<()> = async {
            let uow = self.uow_factory.begin().await?;
            let names: Vec<String> = blobs.iter().map(|b| b.blob_name.clone()).collect();
            // 条件更新：已被另一任务置 ready 的 blob 不能被较晚的失败改回 error。
            uow.blobs()
                .mark_status_if(
                    &names,
                    BlobStatus::Pending,
                    BlobStatus::Error,
                    Some(&error.to_string()),
                )
                .await?;
            for blob in blobs.iter_mut() {
                blob.mark_error(error.to_string());
            }
            uow.commit().await
        }
        .await;
        if let Err(e) = result {
            warn!("failed to mark blobs as error: {e}");
        }
    }

    /// 把 ready blob 的路径写入路径索引（文件名查询专用通道）。
    async fn index_paths(&self, blobs: &[Blob]) {
        let Some(path_store) = &self.path_store else {
            return;
        };
        let indexable: Vec<&Blob> = blobs
            .iter()
            .filter(|b| is_indexable_path(&b.path))
            .collect();
        if indexable.is_empty() {
            return;
        }
        let documents: Vec<String> = indexable
            .iter()
            .map(|b| build_path_document(&b.path))
            .collect();
        let result: OceResult<usize> = async {
            let vectors = self.embedder.embed_documents(&documents).await?;
            if vectors.len() != indexable.len() {
                return Err(OceError::infra("path embedding count mismatch"));
            }
            let docs: Vec<PathDoc> = indexable
                .iter()
                .zip(documents)
                .zip(vectors)
                .map(|((blob, document), vector)| PathDoc {
                    path_id: format!("path_{}", blob.blob_name),
                    blob_name: blob.blob_name.clone(),
                    path: blob.path.clone(),
                    path_document: document,
                    path_vector: vector,
                })
                .collect();
            path_store.insert(&docs).await
        }
        .await;
        match result {
            Ok(inserted) => info!(
                "path index write: {} blobs ({inserted} inserted)",
                indexable.len()
            ),
            Err(e) => warn!("path index write failed for {} blobs: {e}", indexable.len()),
        }
    }

    /// 删除 blob 及其向量与路径索引（GC 用）。
    pub async fn delete_blobs(&self, blob_names: &[String]) -> OceResult<()> {
        if blob_names.is_empty() {
            return Ok(());
        }
        let uow = self.uow_factory.begin().await?;
        uow.blobs().delete_many(blob_names).await?;
        uow.commit().await?;
        self.vector_index.delete(blob_names).await?;
        if let Some(path_store) = &self.path_store
            && let Err(e) = path_store.delete_by_blob_names(blob_names).await
        {
            // 路径索引删除失败不阻塞主流程。
            warn!(
                "path index delete failed for {} blobs: {e}",
                blob_names.len()
            );
        }
        Ok(())
    }
}

fn byte_len(content: &str) -> i64 {
    i64::try_from(content.len()).unwrap_or(i64::MAX)
}
