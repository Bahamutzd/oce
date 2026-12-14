//! 索引写路径（对应 Python `domain/services/indexing.py::IndexingPipeline` 与
//! `commands/ingest.py` 的 Ingest/EmbedPending/DeleteBlobs 三个处理器）。
//!
//! 与 Python 的结构差异：Python 的 `embed_pending` 在一个 UoW（事务）里完成切块、嵌入、写回，
//! 嵌入的网络调用期间一直占着数据库连接（SQLite 下还占着写锁）。这里拆成多个短事务：
//! 读取 → 切块（事务外、`spawn_blocking`）→ 写回 chunk → 嵌入（事务外）→ 标记 ready，
//! 任何网络调用期间都不持有连接。代价是阶段之间没有原子性，但每一步都是幂等的
//! （chunk 内容寻址、向量 upsert、`mark_ready` 重复执行无副作用）。

use std::collections::hash_map::Entry;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex};

use oce_chunk::{
    ChunkedContent, build_path_document, chunk_batch_parallel, detect_language, is_binary_source,
    is_ignored_source_path, is_indexable_path,
};
use oce_core::blob::{Blob, BlobStatus};
use oce_core::chunk::{EmbedKey, LocatedChunk, embed_key};
use oce_core::ports::{
    ChunkedBlobWrite, Chunker, Embedder, PathDoc, PathSearchStore, UnitOfWorkFactory, VectorIndex,
    VectorItem,
};
use oce_core::reports::EmbedReuseStat;
use oce_core::{OceError, OceResult};
use oce_providers::{EmbedTraffic, with_embed_traffic};
use tokio::sync::{Notify, mpsc};
use tracing::{Instrument, debug, info, info_span, warn};

/// 一批送去嵌入的 chunk 数的默认值（与 Python `embed_batch_size` 一致）。
/// 装配层按 `embedding.chunk_batch_size` 用 [`IndexingService::with_embed_batch_size`] 覆盖。
const DEFAULT_EMBED_BATCH_SIZE: usize = 64;

/// 嵌入批次并发数的默认值（真实网络 embedder 下嵌入第 N+1 批与写入第 N 批重叠）。
/// 装配层应按 `embedding.max_concurrency` 用 [`IndexingService::with_embed_concurrency`] 覆盖。
const DEFAULT_EMBED_CONCURRENCY: usize = 4;

/// 写向量库时合并相邻批次的行数上限：流水线里已就绪的多批合成一次 upsert（一个事务），
/// 摊薄向量库每次写入的固定开销。
const UPSERT_COALESCE_ROWS: usize = 512;

/// 增量复用向量的默认值（与配置 `EMBED_REUSE_VECTORS` 的默认值一致）。
const DEFAULT_REUSE_VECTORS: bool = true;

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
    /// 只用于删除的路径向量存储（[`Self::with_path_cleanup`]）：路径索引关闭时也要清掉删除 / 重分类 blob
    /// 的路径向量（开启期间写过的、或关闭前留下的），否则之后重新开启时会带着残留。
    path_cleanup: Option<Arc<dyn PathSearchStore>>,
    /// `EMBED_ENABLED`：关闭时只切块，blob 保持 pending。
    embed_enabled: bool,
    /// 同时在途的嵌入批次数。
    embed_concurrency: usize,
    /// 每次 `embed_documents` 的 chunk 数（逻辑批；真实 HTTP 条数由渠道再拆）。
    embed_batch_size: usize,
    /// 增量复用向量（`EMBED_REUSE_VECTORS`）：嵌入输入与向量库里已有行逐字相同（同一嵌入配置）的
    /// chunk 出现位置 / 路径直接复用原始向量，同一轮里相同的输入只嵌入一次。见 [`Self::with_vector_reuse`]。
    reuse_vectors: bool,
    /// 跨前缀复用 chunk 向量（`EMBED_REUSE_ACROSS_PREFIX`，见 [`Self::with_prefix_reuse`]）。
    reuse_across_prefix: bool,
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
            path_cleanup: None,
            embed_enabled,
            embed_concurrency: DEFAULT_EMBED_CONCURRENCY,
            embed_batch_size: DEFAULT_EMBED_BATCH_SIZE,
            reuse_vectors: DEFAULT_REUSE_VECTORS,
            reuse_across_prefix: false,
            in_flight: Arc::new(InFlight::default()),
        }
    }

    /// 设置嵌入批次并发上限（取 `embedding.max_concurrency`），至少 1。
    #[must_use]
    pub fn with_embed_concurrency(mut self, concurrency: usize) -> Self {
        self.embed_concurrency = concurrency.max(1);
        self
    }

    /// 设置每次 `embed_documents` 的 chunk 数（取 `embedding.chunk_batch_size`），至少 1。
    /// 只决定逻辑批的切分：每条 chunk 的嵌入文本与写入内容不变，真实 HTTP 请求的条数仍受渠道
    /// `max_batch_size` / `max_batch_chars` 约束。
    #[must_use]
    pub fn with_embed_batch_size(mut self, batch_size: usize) -> Self {
        self.embed_batch_size = batch_size.max(1);
        self
    }

    /// 增量复用向量的开关（取 `embedding.reuse_vectors`）。
    ///
    /// 开启时，嵌入前按「嵌入输入指纹」（[`oce_core::chunk::EmbedKey`]：嵌入器的配置指纹 + 完整嵌入文本，
    /// 含 `File:` / `Scope:` 头）查向量库：已有的直接把原始向量写成新 blob 自己的行（chunk_id、行号、scope、
    /// GC 都不变），同一轮里指纹相同的位置只嵌入一次、共用结果，只把真正变了的输入送模型。指纹不同（换了路径、
    /// 作用域、模型、维度、input_type、切段参数）就不会命中，所以不改变结果；嵌入器给不出指纹时不查。
    /// 关闭时不查也不去重，送模型的输入与旧版完全一致；新写的行照样记下指纹（之后打开开关可复用）。
    #[must_use]
    pub fn with_vector_reuse(mut self, enabled: bool) -> Self {
        self.reuse_vectors = enabled;
        self
    }

    /// 跨前缀复用 chunk 向量的开关（取 `embedding.reuse_across_prefix`，默认关闭；只在增量复用开启时生效）。
    ///
    /// 场景：下层项目 S 已建好索引（路径相对 S，如 `src/a.vue`），之后为包含它的上层目录 X 建索引（同一文件的路径
    /// 是 `dtp_web/src/a.vue`，blob 名不同）。精确指纹没命中的 chunk，依次（先长后短）把自己的路径去掉整段前导目录
    /// 当作旧路径，算出「只换 `File:` 行」的指纹去查：命中就复用那条向量。新行记的是产出该向量的输入（旧路径）的指纹，
    /// 精确复用因此仍只在逐字相同的输入之间发生。路径向量不跨前缀复用（照常嵌入新路径）。
    #[must_use]
    pub fn with_prefix_reuse(mut self, enabled: bool) -> Self {
        self.reuse_across_prefix = enabled;
        self
    }

    /// 删除路径向量用的存储，与路径索引是否启用无关（关闭时不写路径向量，但删除 blob、过滤规则升级后
    /// 重新判为忽略的 blob 照样要删它的路径向量）。不设置时用 `path_store`。
    #[must_use]
    pub fn with_path_cleanup(mut self, store: Arc<dyn PathSearchStore>) -> Self {
        self.path_cleanup = Some(store);
        self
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

    /// 一次读、一次写：`get_many` 读全部已存在 blob，新 blob / 特殊 blob 用多行 upsert，
    /// staging 多行插入，已存在的 blob 只做一条批量 `UPDATE last_seen`
    /// （不再用读到的旧快照整体覆盖，避免冲掉并发任务已提交的状态）。
    ///
    /// 过滤规则升级后被重新判为忽略 / 二进制的旧 blob：先在同一个事务里提交「无 chunk 的 ignored/binary」
    /// 元数据，提交之后再删它的 chunk 向量与路径向量。顺序不能反过来：先删向量、后提交元数据的话，
    /// 两步之间 blob 仍是 pending，并发的嵌入 worker 可以把向量写回来，已过滤的正文重新进入检索结果。
    /// 已知限制：提交之后向量删除失败（或请求在此期间被取消）不会重试，残留向量要靠之后的 GC 或重建清理
    /// （chunk 向量删除失败返回错误，路径向量删除失败只记日志）。
    async fn ingest_inner(&self, items: &[IngestItem]) -> OceResult<Vec<String>> {
        let mut pending: Vec<String> = Vec::new();
        let mut stale_vectors: Vec<String> = Vec::new();
        let mut to_save: Vec<Blob> = Vec::new();
        let mut staging: Vec<(String, String)> = Vec::new();
        let mut touch: Vec<String> = Vec::new();
        // 同一批里重复出现的 blob（同名即同内容）只处理第一次。
        let mut seen: HashSet<&str> = HashSet::new();
        let unique: Vec<&IngestItem> = items
            .iter()
            .filter(|i| seen.insert(i.blob_name.as_str()))
            .collect();
        let names: Vec<String> = unique.iter().map(|i| i.blob_name.clone()).collect();

        let uow = self.uow_factory.begin().await?;
        let existing = uow.blobs().get_many(&names).await?;
        for item in unique {
            let existing = existing.get(&item.blob_name);
            let is_binary = is_binary_source(&item.content);
            if is_binary || is_ignored_source_path(&item.path) {
                // 过滤规则升级后，旧版本按正文处理过的 blob 留下的 chunk、chunk 向量与路径向量要一并清掉
                // （没有 chunk 的旧 blob 也可能写过路径向量）。
                if existing.is_some_and(may_have_index_data) {
                    stale_vectors.push(item.blob_name.clone());
                }
                let mut blob = Blob::new(&item.blob_name, &item.path)?;
                blob.status = BlobStatus::Ready;
                blob.content_size = byte_len(&item.content);
                blob.language = detect_language(&item.path).map(str::to_owned);
                blob.file_type = if is_binary { "binary" } else { "ignored" }.to_owned();
                to_save.push(blob);
                continue;
            }
            if let Some(existing) = existing
                && matches!(existing.status, BlobStatus::Pending | BlobStatus::Ready)
            {
                touch.push(item.blob_name.clone());
                if existing.is_pending() {
                    pending.push(item.blob_name.clone());
                }
                continue;
            }
            let mut blob = Blob::new(&item.blob_name, &item.path)?;
            blob.content_size = byte_len(&item.content);
            blob.language = detect_language(&item.path).map(str::to_owned);
            blob.file_type = "text".to_owned();
            to_save.push(blob);
            staging.push((item.blob_name.clone(), item.content.clone()));
            pending.push(item.blob_name.clone());
        }
        if !stale_vectors.is_empty() {
            uow.blobs().delete_many(&stale_vectors).await?;
        }
        uow.blobs().save_many(&to_save).await?;
        uow.blobs().save_staging_many(&staging).await?;
        uow.blobs().touch_last_seen(&touch).await?;
        uow.commit().await?;
        if !stale_vectors.is_empty() {
            self.delete_vectors(&stale_vectors).await?;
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
                let embedded = self.embed_claimed(&guard.names, mark_failures).await;
                // 切块/嵌入/写库一批下来有大量临时分配，提醒后台任务择机把空闲堆内存还给系统。
                oce_alloc::note_heap_churn();
                total += embedded?;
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
        // 阶段 1：切块。结果里 `ready` 是没有有效 chunk、已直接置 ready 的 blob（不嵌入正文也不算路径向量），
        // `pending` 是带 chunk 待嵌入的。
        let (mut pending, ready) = self.chunk_pending(blob_names).await?;
        if pending.is_empty() && ready.is_empty() {
            return Ok(0);
        }
        // 嵌入关闭：切块已落库，但没有向量，绝不置 ready（READY 必须意味着可被检索）。
        // 保留 staging，待开关恢复后重新入队即可无损补嵌；路径索引同样依赖 embedder，跳过。
        if !self.embed_enabled {
            return Ok(0);
        }
        let pending_names: Vec<String> = pending.iter().map(|b| b.blob_name.clone()).collect();

        // 阶段 2：嵌入（事务外）。路径向量的嵌入与主嵌入并行（都是网络等待），
        // 但路径只在 blob 置 ready 之后才写入，保持「路径索引里的都是 ready blob」。
        // 只给带 chunk 的 blob 算路径向量：路径命中要靠首个 chunk 回填成结果（`ChunkLookup::first_chunks`
        // 依赖 blob_chunks），其余召回通道也都基于 chunk。`ready` 里的 blob 没有任何有效 chunk
        // （空文件、纯空白、切不出块），路径命中了也产生不了结果，只会白占路径 top-k 的名额和嵌入请求。
        let path_blobs: Vec<&Blob> = pending.iter().collect();
        let (embedded, path_docs) = tokio::join!(
            self.embed_chunks(&pending_names),
            self.embed_paths(&path_blobs)
                .instrument(info_span!("idx.paths_embed")),
        );
        let embedded = match embedded {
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
            uow.chunks().mark_embedded(&embedded.content_hashes).await?;
            // 条件更新：只把仍为 pending 的置 ready，不用阶段 1 的旧快照整体覆盖
            // （否则会冲掉另一任务/实例已提交的状态）。
            uow.blobs()
                .mark_status_if(&pending_names, BlobStatus::Pending, BlobStatus::Ready, None)
                .await?;
            for blob in &mut pending {
                blob.mark_ready();
            }
            uow.blobs().delete_staging_many(&pending_names).await?;
            uow.commit().await?;
            OceResult::Ok(())
        }
        .instrument(info_span!("idx.mark_ready"))
        .await?;

        // 路径索引写入失败不影响主索引，仅记日志。
        self.write_paths(path_docs)
            .instrument(info_span!("idx.paths"))
            .await;
        Ok(embedded.count)
    }

    /// 阶段 1：读 pending blob，必要时从 staging 取原文切块并落库。
    async fn chunk_pending(&self, blob_names: &[String]) -> OceResult<(Vec<Blob>, Vec<Blob>)> {
        // 读：blob + 需要切块的 staging 原文（一次批量读取）。
        let (blobs, mut contents) = async {
            // 纯读取：只读事务（保持 blobs 与 staging 两次读取的快照一致），不占 SQLite 写锁。
            let uow = self.uow_factory.begin_read().await?;
            let blobs = uow.blobs().find_pending(Some(blob_names)).await?;
            let need: Vec<String> = blobs
                .iter()
                .filter(|b| b.chunks.is_empty())
                .map(|b| b.blob_name.clone())
                .collect();
            let contents = uow.blobs().get_staging_many(&need).await?;
            uow.rollback().await?;
            OceResult::Ok((blobs, contents))
        }
        .instrument(info_span!("idx.chunk_read"))
        .await?;
        if blobs.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }

        // 切块 + 符号提取是同步 CPU 计算（tree-sitter / regex）：整批放进一个阻塞任务，
        // 内部用专用 rayon 池按文件并行，不占 async 线程。
        let jobs: Vec<Option<(String, String)>> = blobs
            .iter()
            .map(|b| {
                contents
                    .remove(&b.blob_name)
                    .map(|content| (content, b.path.clone()))
            })
            .collect();
        let chunker = self.chunker.clone();
        let chunked: Vec<Option<ChunkedContent>> = tokio::task::spawn_blocking(move || {
            let _guard = info_span!("idx.chunk_cpu").entered();
            let present: Vec<(&str, &str)> = jobs
                .iter()
                .flatten()
                .map(|(content, path)| (content.as_str(), path.as_str()))
                .collect();
            let mut results = chunk_batch_parallel(chunker.as_ref(), &present).into_iter();
            jobs.iter()
                .map(|job| job.as_ref().and_then(|_| results.next()))
                .collect()
        })
        .await
        .map_err(|e| OceError::infra(format!("chunking task failed: {e}")))?;

        // 写：chunk、blob_chunks、符号、状态（整批多行语句）。
        self.write_chunked(blobs, chunked)
            .instrument(info_span!("idx.chunk_write"))
            .await
    }

    async fn write_chunked(
        &self,
        blobs: Vec<Blob>,
        chunked: Vec<Option<ChunkedContent>>,
    ) -> OceResult<(Vec<Blob>, Vec<Blob>)> {
        let mut pending = Vec::new();
        let mut ready = Vec::new();
        let mut all_chunks = Vec::new();
        let mut writes: Vec<ChunkedBlobWrite> = Vec::new();
        let mut mark_ready_names: Vec<String> = Vec::new();
        let mut drop_staging_names: Vec<String> = Vec::new();
        let mut mark_error_names: Vec<String> = Vec::new();
        for (mut blob, content) in blobs.into_iter().zip(chunked) {
            if !blob.chunks.is_empty() {
                pending.push(blob);
                continue;
            }
            let Some(content) = content else {
                if blob.content_size == 0 {
                    // 空文件没有 staging 内容，无需切块，直接 ready。
                    mark_ready_names.push(blob.blob_name.clone());
                    blob.mark_ready();
                    ready.push(blob);
                } else {
                    // staging 可能刚被另一实例处理完并清掉，此时 blob 已是 ready，靠条件更新不覆盖。
                    mark_error_names.push(blob.blob_name.clone());
                }
                continue;
            };
            if content.chunks.is_empty() {
                // 无有效内容，直接 ready。
                mark_ready_names.push(blob.blob_name.clone());
                drop_staging_names.push(blob.blob_name.clone());
                blob.mark_ready();
                ready.push(blob);
                continue;
            }
            for chunk in &content.chunks {
                blob.add_chunk(chunk.to_ref());
            }
            writes.push(ChunkedBlobWrite {
                blob_name: blob.blob_name.clone(),
                chunks: blob.chunks.clone(),
                symbols: content.symbols,
            });
            all_chunks.extend(content.chunks);
            pending.push(blob);
        }

        let uow = self
            .uow_factory
            .begin()
            .instrument(info_span!("idx.cw_begin"))
            .await?;
        uow.chunks()
            .save_many(&all_chunks)
            .instrument(info_span!("idx.cw_chunks"))
            .await?;
        // 只写关联与符号，不整体覆盖 blob 行：status 只经下面的条件更新改变。
        uow.blobs()
            .save_chunk_links(&writes)
            .instrument(info_span!("idx.cw_links"))
            .await?;
        uow.blobs()
            .mark_status_if(
                &mark_ready_names,
                BlobStatus::Pending,
                BlobStatus::Ready,
                None,
            )
            .await?;
        uow.blobs()
            .mark_status_if(
                &mark_error_names,
                BlobStatus::Pending,
                BlobStatus::Error,
                Some("staging content not found"),
            )
            .await?;
        uow.blobs().delete_staging_many(&drop_staging_names).await?;
        uow.commit().instrument(info_span!("idx.cw_commit")).await?;
        Ok((pending, ready))
    }

    /// 阶段 2：嵌入 pending blob 的全部 chunk 并写入向量库，返回已嵌入的 chunk。
    ///
    /// 先按嵌入输入指纹复用已有向量（[`Self::with_vector_reuse`]），复用的条目不等模型、先行写入；
    /// 其余进两级流水线：嵌入批次在后台任务里并发（上限 `embed_concurrency`，**按完成顺序**交付），
    /// 通过有界 channel 交给本任务写向量库：某个早批遇到 429/慢请求时，后面已完成的批不会被它挡住，
    /// 可先行写入（upsert 幂等，chunk 内容寻址，写入顺序不影响结果）。已就绪的批次合并成一次 upsert。
    /// 全部批次成功并写完之后才返回，调用方据此统一标 ready；任一批失败/取消则整体返回错误，
    /// blob 不会被置 ready（已写入的向量属于尚未 ready 的 blob，检索范围不会包含它们）。
    async fn embed_chunks(&self, blob_names: &[String]) -> OceResult<EmbeddedChunks> {
        let located = async {
            let uow = self.uow_factory.begin_read().await?;
            let located = uow
                .chunks()
                .find_pending_for_blobs(blob_names, None)
                .await?;
            uow.rollback().await?;
            OceResult::Ok(located)
        }
        .instrument(info_span!("idx.embed_read"))
        .await?;
        if located.is_empty() {
            return Ok(EmbeddedChunks::default());
        }

        // 调用方只需要完成数量与去重后的 content hash，先取出，之后 located 的所有权整体交给流水线。
        let total = located.len();
        let content_hashes: Vec<String> = located
            .iter()
            .map(|c| c.content_hash.as_str())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .map(str::to_owned)
            .collect();
        let ChunkPlan {
            reused,
            units,
            fingerprint,
            mut stat,
        } = self
            .plan_chunks(located)
            .instrument(info_span!("idx.reuse"))
            .await;
        stat.chunk_embedded = count(units.len());
        let concurrency = self.embed_concurrency;
        let batch_size = self.embed_batch_size;
        let embedder = self.embedder.clone();
        let (tx, mut rx) = mpsc::channel::<EmbeddedBatch>(concurrency);
        // 句柄 drop（含本函数提前返回/被取消）时中止后台嵌入，避免泄漏任务。
        let producer = AbortOnDrop(tokio::spawn(async move {
            use futures::StreamExt;
            // 按批移动 chunk 所有权（不复制正文）；嵌入文本只在批进入在途窗口时才生成，
            // 嵌入返回后立即释放，整组不再预生成。
            let mut remaining = units.into_iter();
            let batches = std::iter::from_fn(move || {
                let batch: Vec<EmbedUnit> = remaining.by_ref().take(batch_size).collect();
                (!batch.is_empty()).then_some(batch)
            });
            let mut stream = futures::stream::iter(batches.enumerate())
                .map(|(batch_no, units)| {
                    let embedder = embedder.clone();
                    async move {
                        let texts: Vec<String> =
                            units.iter().map(|u| u.chunk.embedding_text()).collect();
                        let vectors = embedder
                            .embed_documents_fingerprinted(&texts)
                            .instrument(info_span!("idx.embed"))
                            .await;
                        EmbeddedBatch {
                            batch_no,
                            units,
                            vectors,
                        }
                    }
                })
                .buffer_unordered(concurrency);
            while let Some(batch) = stream.next().await {
                let failed = batch.vectors.is_err();
                if tx.send(batch).await.is_err() || failed {
                    break;
                }
            }
        }));

        // 复用的向量不用等模型：与在途嵌入并行，先写。
        let mut offset = reused.len();
        for part in reused.chunks(UPSERT_COALESCE_ROWS) {
            self.vector_index
                .upsert(part)
                .instrument(info_span!("idx.upsert"))
                .await?;
        }
        drop(reused);

        let mut items: Vec<VectorItem> = Vec::new();
        let mut finished = false;
        while !finished {
            // 至少取一批（等待嵌入）；随后把已经就绪的批次一并合并。
            let mut received = 0usize;
            while items.len() < UPSERT_COALESCE_ROWS {
                let next = if received == 0 {
                    rx.recv().await
                } else {
                    match rx.try_recv() {
                        Ok(batch) => Some(batch),
                        Err(mpsc::error::TryRecvError::Empty) => break,
                        Err(mpsc::error::TryRecvError::Disconnected) => None,
                    }
                };
                let Some(batch) = next else {
                    finished = true;
                    break;
                };
                let (vectors, batch_fingerprint) = batch.vectors?;
                if vectors.len() != batch.units.len() {
                    return Err(OceError::infra(format!(
                        "Embedding count mismatch in batch {}: expected {}, got {}",
                        batch.batch_no,
                        batch.units.len(),
                        vectors.len()
                    )));
                }
                offset += batch.units.iter().map(EmbedUnit::len).sum::<usize>();
                received += 1;
                // 指纹以实际产出向量的配置为准：与计划时相同就用算好的，不同（嵌入期间重载了凭据）就重算。
                let same_config = batch_fingerprint == fingerprint;
                for (unit, vector) in batch.units.into_iter().zip(vectors) {
                    let key = match (&batch_fingerprint, same_config) {
                        (_, true) => unit.key,
                        (Some(fp), false) => Some(unit.chunk.embed_key(fp)),
                        (None, false) => None,
                    };
                    // 消费 chunk 所有权：字符串字段直接移动进写入项，不再克隆正文。
                    for copy in unit.copies {
                        items.push(vector_item(copy, vector.clone(), key));
                    }
                    items.push(vector_item(unit.chunk, vector, key));
                }
            }
            if !items.is_empty() {
                self.vector_index
                    .upsert(&items)
                    .instrument(info_span!("idx.upsert"))
                    .await?;
                items.clear();
            }
        }
        drop(producer);
        if offset != total {
            return Err(OceError::infra(format!(
                "Embedding pipeline ended early: {offset}/{total} chunks"
            )));
        }
        self.vector_index.record_embed_reuse(&stat);
        Ok(EmbeddedChunks {
            count: total,
            content_hashes,
        })
    }

    /// 复用开启时返回嵌入器的配置指纹；拿不到（未就绪等）就不复用，嵌入本身会照常报告错误。
    async fn reuse_fingerprint(&self) -> Option<String> {
        if !self.reuse_vectors {
            return None;
        }
        match self.embedder.document_fingerprint().await {
            Ok(fingerprint) => fingerprint,
            Err(error) => {
                debug!("嵌入器指纹不可用，本轮不复用向量: {error}");
                None
            }
        }
    }

    /// 拆分嵌入计划：按嵌入输入指纹查向量库，已有的直接复用；其余按指纹在本轮内去重，每个不同的输入
    /// 只送模型一次。复用关闭、嵌入器给不出指纹或查询失败时全部送模型（与旧行为相同）。
    async fn plan_chunks(&self, located: Vec<LocatedChunk>) -> ChunkPlan {
        let Some(fingerprint) = self.reuse_fingerprint().await else {
            return ChunkPlan {
                reused: Vec::new(),
                units: located.into_iter().map(EmbedUnit::single).collect(),
                fingerprint: None,
                stat: EmbedReuseStat::default(),
            };
        };
        let keys: Vec<EmbedKey> = located.iter().map(|c| c.embed_key(&fingerprint)).collect();
        let mut stat = EmbedReuseStat {
            chunk_lookups: count(keys.len()),
            ..Default::default()
        };
        let found = match self.vector_index.vectors_by_embed_keys(&keys).await {
            Ok(found) => found,
            Err(error) => {
                warn!(
                    "按嵌入指纹查已有向量失败，本轮全部重新嵌入（{} 个 chunk）: {error}",
                    keys.len()
                );
                HashMap::new()
            }
        };
        let mut prefixed = if self.reuse_across_prefix {
            self.lookup_across_prefix(&located, &keys, &found, &fingerprint)
                .await
        } else {
            HashMap::new()
        };
        let mut reused = Vec::new();
        let mut units: Vec<EmbedUnit> = Vec::new();
        let mut first: HashMap<EmbedKey, usize> = HashMap::new();
        for (i, (chunk, key)) in located.into_iter().zip(keys).enumerate() {
            if let Some(vector) = found.get(&key) {
                reused.push(vector_item(chunk, vector.clone(), Some(key)));
                continue;
            }
            if let Some((old_key, vector)) = prefixed.remove(&i) {
                // 新行记产出该向量的输入（下层路径）的指纹：精确复用只在逐字相同的输入之间发生。
                reused.push(vector_item(chunk, vector, Some(old_key)));
                stat.chunk_prefix_reused += 1;
                continue;
            }
            match first.entry(key) {
                Entry::Occupied(slot) => units[*slot.get()].copies.push(chunk),
                Entry::Vacant(slot) => {
                    slot.insert(units.len());
                    units.push(EmbedUnit {
                        chunk,
                        key: Some(key),
                        copies: Vec::new(),
                    });
                }
            }
        }
        stat.chunk_reused = count(reused.len()) - stat.chunk_prefix_reused;
        stat.chunk_deduped = count(units.iter().map(|u| u.copies.len()).sum());
        ChunkPlan {
            reused,
            units,
            fingerprint: Some(fingerprint),
            stat,
        }
    }

    /// 跨前缀查找：精确指纹没命中的 chunk，把路径依次去掉整段前导目录作为下层项目里的旧路径，按「只换 `File:` 行」
    /// 的指纹查向量库。返回 located 下标 → (命中的旧指纹, 向量)，同一 chunk 有多个候选命中时取最长的旧路径。
    /// 查询失败只记日志（照常嵌入）。
    async fn lookup_across_prefix(
        &self,
        located: &[LocatedChunk],
        keys: &[EmbedKey],
        found: &HashMap<EmbedKey, Vec<f32>>,
        fingerprint: &str,
    ) -> HashMap<usize, (EmbedKey, Vec<f32>)> {
        let candidates: Vec<(usize, EmbedKey)> = located
            .iter()
            .zip(keys)
            .enumerate()
            .filter(|(_, (_, key))| !found.contains_key(*key))
            .flat_map(|(i, (chunk, _))| {
                prefix_stripped_paths(&chunk.path)
                    .map(move |old| (i, chunk.embed_key_at(fingerprint, old)))
            })
            .collect();
        let mut out = HashMap::new();
        if candidates.is_empty() {
            return out;
        }
        let lookup: Vec<EmbedKey> = candidates.iter().map(|(_, key)| *key).collect();
        match self.vector_index.vectors_by_embed_keys(&lookup).await {
            Ok(hits) => {
                // 候选按旧路径从长到短排列，先到先得即取最长的。
                for (i, key) in candidates {
                    if let Some(vector) = hits.get(&key) {
                        out.entry(i).or_insert_with(|| (key, vector.clone()));
                    }
                }
            }
            Err(error) => warn!("跨前缀查已有向量失败，本轮照常嵌入: {error}"),
        }
        out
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

    /// 为可索引路径算嵌入（文件名查询专用通道）。失败只记日志，返回 `None`。
    ///
    /// 路径文档只取决于路径：文件内容变了（新 blob）而路径没变时，按嵌入输入指纹直接复用已有的路径向量
    /// （[`Self::with_vector_reuse`]），同一轮里同一路径的多个版本也只嵌入一次。
    async fn embed_paths(&self, blobs: &[&Blob]) -> Option<Vec<PathDoc>> {
        let path_store = self.path_store.as_ref()?;
        let indexable: Vec<&Blob> = blobs
            .iter()
            .copied()
            .filter(|b| is_indexable_path(&b.path))
            .collect();
        if indexable.is_empty() {
            return None;
        }
        let documents: Vec<String> = indexable
            .iter()
            .map(|b| build_path_document(&b.path))
            .collect();
        let fingerprint = self.reuse_fingerprint().await;
        let mut stat = EmbedReuseStat::default();
        let mut keys: Vec<Option<EmbedKey>> = match &fingerprint {
            Some(fp) => documents.iter().map(|d| Some(embed_key(fp, d))).collect(),
            None => vec![None; documents.len()],
        };
        let mut vectors: Vec<Option<Vec<f32>>> = vec![None; documents.len()];
        // 要送模型的文档（首次出现的下标）与同轮重复的 (下标, 共用的 todo 序号)。
        let mut todo: Vec<usize> = Vec::new();
        let mut copies: Vec<(usize, usize)> = Vec::new();
        if fingerprint.is_some() {
            let lookup: Vec<EmbedKey> = keys.iter().flatten().copied().collect();
            stat.path_lookups = count(lookup.len());
            let found = match path_store.path_vectors_by_embed_keys(&lookup).await {
                Ok(found) => found,
                Err(error) => {
                    warn!("按嵌入指纹查已有路径向量失败，本轮全部重新嵌入: {error}");
                    HashMap::new()
                }
            };
            let mut first: HashMap<EmbedKey, usize> = HashMap::new();
            for (i, key) in keys.iter().enumerate() {
                let Some(key) = key else { continue };
                if let Some(vector) = found.get(key) {
                    vectors[i] = Some(vector.clone());
                    stat.path_reused += 1;
                    continue;
                }
                match first.entry(*key) {
                    Entry::Occupied(slot) => {
                        copies.push((i, *slot.get()));
                        stat.path_deduped += 1;
                    }
                    Entry::Vacant(slot) => {
                        slot.insert(todo.len());
                        todo.push(i);
                    }
                }
            }
        } else {
            todo = (0..documents.len()).collect();
        }
        if !todo.is_empty() {
            let texts: Vec<String> = todo.iter().map(|&i| documents[i].clone()).collect();
            // 路径文档单独记为「建索引路径」流量，渠道观测里与正文分开统计（只影响观测，不影响调度）。
            let embedded = with_embed_traffic(
                EmbedTraffic::IndexPath,
                self.embedder.embed_documents_fingerprinted(&texts),
            )
            .await;
            let (embedded, embedded_fingerprint) = match embedded {
                Ok((v, fp)) if v.len() == texts.len() => (v, fp),
                Ok(_) => {
                    warn!(
                        "path embedding count mismatch for {} blobs",
                        indexable.len()
                    );
                    return None;
                }
                Err(e) => {
                    warn!("path embedding failed for {} blobs: {e}", indexable.len());
                    return None;
                }
            };
            // 新嵌入的行按实际产出向量的配置记指纹（与计划时不同就重算，给不出就不记）。
            if embedded_fingerprint != fingerprint {
                for &i in &todo {
                    keys[i] = embedded_fingerprint
                        .as_deref()
                        .map(|fp| embed_key(fp, &documents[i]));
                }
            }
            for (&i, vector) in todo.iter().zip(embedded) {
                vectors[i] = Some(vector);
            }
            for &(i, source) in &copies {
                let source = todo[source];
                vectors[i] = vectors[source].clone();
                keys[i] = keys[source];
            }
            stat.path_embedded = count(todo.len());
        }
        self.vector_index.record_embed_reuse(&stat);
        Some(
            indexable
                .iter()
                .zip(documents)
                .zip(vectors.into_iter().zip(keys))
                .filter_map(|((blob, document), (vector, key))| {
                    Some(PathDoc {
                        path_id: format!("path_{}", blob.blob_name),
                        blob_name: blob.blob_name.clone(),
                        path: blob.path.clone(),
                        path_document: document,
                        path_vector: vector?,
                        embed_key: key,
                    })
                })
                .collect(),
        )
    }

    /// 写路径索引（在 blob 置 ready 之后）。失败不影响主索引，仅记日志。
    async fn write_paths(&self, docs: Option<Vec<PathDoc>>) {
        let (Some(path_store), Some(docs)) = (&self.path_store, docs) else {
            return;
        };
        match path_store.insert(&docs).await {
            Ok(inserted) => info!(
                "path index write: {} blobs ({inserted} inserted)",
                docs.len()
            ),
            Err(e) => warn!("path index write failed for {} blobs: {e}", docs.len()),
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
        self.delete_vectors(blob_names).await
    }

    /// GC 删向量：元数据库已提交删除这些 blob 之后调用。按 blob 占用进程内的嵌入闸（与 `embed_pending`
    /// 写向量互斥：正在嵌入的 blob 等它写完），占住之后复核元数据库里确实已没有这个 blob，才删它的 chunk 向量
    /// 与路径向量。期间被重新上传（重新登记进元数据库）的 blob 跳过：它的新一代向量要么已经写好、要么要等
    /// 本次占用结束才写，迟到的删除不会清掉它们。返回实际删了向量的名字。
    ///
    /// 只覆盖本进程内的嵌入（个人模式与单实例服务模式）；多实例共享向量库时，别的进程的嵌入不经这个闸。
    pub async fn delete_vectors_if_gone(
        &self,
        blob_names: &[String],
    ) -> OceResult<Vec<String>> {
        let mut remaining: Vec<String> = blob_names.to_vec();
        let mut deleted: Vec<String> = Vec::new();
        while !remaining.is_empty() {
            let notified = self.in_flight.released.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let (guard, others) = self.in_flight.claim(&remaining);
            if !guard.names.is_empty() {
                let present = {
                    let uow = self.uow_factory.begin_read().await?;
                    let present = uow.blobs().exists_many(&guard.names).await?;
                    uow.rollback().await?;
                    present
                };
                let gone: Vec<String> = guard
                    .names
                    .iter()
                    .filter(|name| !present.get(*name).copied().unwrap_or(false))
                    .cloned()
                    .collect();
                if !gone.is_empty() {
                    self.delete_vectors(&gone).await?;
                    deleted.extend(gone);
                }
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
        Ok(deleted)
    }

    /// 删除 blob 的 chunk 向量与路径向量（GC 与过滤规则升级共用，两处删的范围必须一致）。
    /// 路径向量不论路径索引此刻是否启用都删（见 [`Self::with_path_cleanup`]）。
    pub(crate) async fn delete_vectors(&self, blob_names: &[String]) -> OceResult<()> {
        self.vector_index.delete(blob_names).await?;
        if let Some(paths) = self.path_cleanup.as_ref().or(self.path_store.as_ref())
            && let Err(e) = paths.delete_by_blob_names(blob_names).await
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

/// 已有 blob 是否可能留有索引数据（chunk、chunk 向量或路径向量）：带 chunk，或曾按正文处理过。
/// 本来就判为忽略 / 二进制的 blob 从未写过向量，重复上传时不必再删。
fn may_have_index_data(blob: &Blob) -> bool {
    !blob.chunks.is_empty() || !matches!(blob.file_type.as_str(), "ignored" | "binary")
}

/// 嵌入阶段的产出：只保留标记状态所需的信息（正文已在写入向量库时移动走）。
#[derive(Default)]
struct EmbeddedChunks {
    count: usize,
    /// 去重并排序后的 content hash。
    content_hashes: Vec<String>,
}

/// 一批嵌入结果：送嵌入的单元与其向量随任务一起返回，向量与单元的对应关系不依赖到达顺序。
/// 在途批（`embed_concurrency`）、channel 容量（同值）与写入侧合并上限（`UPSERT_COALESCE_ROWS`）
/// 共同给出「已完成未写入」的上界，没有无界的重排缓冲。
struct EmbeddedBatch {
    /// 批号，仅用于错误信息；配对靠 `units` 与 `vectors` 同属一个结果，不靠到达顺序。
    batch_no: usize,
    units: Vec<EmbedUnit>,
    /// 向量与产出它们的嵌入配置指纹（同一个委托给出，见 `Embedder::embed_documents_fingerprinted`）。
    vectors: OceResult<(Vec<Vec<f32>>, Option<String>)>,
}

/// 一条送模型的嵌入输入：`chunk` 的嵌入文本送去嵌入，`copies` 是同一轮里嵌入输入逐字相同（指纹相同）的
/// 其它出现位置，共用这一次的结果。`key` 是按计划时的配置指纹算好的嵌入输入指纹。
struct EmbedUnit {
    chunk: LocatedChunk,
    key: Option<EmbedKey>,
    copies: Vec<LocatedChunk>,
}

impl EmbedUnit {
    fn single(chunk: LocatedChunk) -> Self {
        Self {
            chunk,
            key: None,
            copies: Vec::new(),
        }
    }

    /// 本单元覆盖的出现位置数。
    fn len(&self) -> usize {
        1 + self.copies.len()
    }
}

/// chunk 嵌入计划：哪些直接复用已有向量，哪些要送模型。
struct ChunkPlan {
    /// 复用已有向量、可以直接写入的条目。
    reused: Vec<VectorItem>,
    units: Vec<EmbedUnit>,
    /// 计划时的嵌入配置指纹（复用关闭或嵌入器给不出时为 `None`）。
    fingerprint: Option<String>,
    stat: EmbedReuseStat,
}

/// 出现位置 + 向量 → 向量库写入项（移动 chunk 的字符串，不复制正文）。
fn vector_item(chunk: LocatedChunk, vector: Vec<f32>, key: Option<EmbedKey>) -> VectorItem {
    VectorItem {
        chunk_id: chunk.chunk_id(),
        content_hash: chunk.content_hash,
        content: chunk.content,
        blob_name: chunk.blob_name,
        path: chunk.path,
        start_line: chunk.start_line,
        end_line: chunk.end_line,
        dense_vector: vector,
        embed_key: key,
    }
}

fn count(n: usize) -> i64 {
    i64::try_from(n).unwrap_or(i64::MAX)
}

/// 路径去掉整段前导目录后的各个后缀，从长到短：`a/b/c.vue` → `b/c.vue`、`c.vue`。
/// 只在 `/` 处切，`xsrc/a.vue` 不会得到 `src/a.vue`。
fn prefix_stripped_paths(path: &str) -> impl Iterator<Item = &str> {
    path.match_indices('/')
        .map(move |(i, _)| &path[i + 1..])
        .filter(|rest| !rest.is_empty())
}

/// 句柄 drop 时中止后台任务。
struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

fn byte_len(content: &str) -> i64 {
    i64::try_from(content.len()).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    use super::prefix_stripped_paths;

    #[test]
    fn prefix_stripped_paths_cut_only_at_whole_directories() {
        let all = |p| prefix_stripped_paths(p).collect::<Vec<_>>();
        assert_eq!(all("dtp_web/src/a.vue"), ["src/a.vue", "a.vue"]);
        assert_eq!(all("xsrc/a.vue"), ["a.vue"]);
        assert!(all("a.vue").is_empty());
        assert!(all("dir/").is_empty());
    }
}
