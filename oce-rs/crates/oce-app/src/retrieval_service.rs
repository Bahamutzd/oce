//! 数据面服务：实现 [`RetrievalApi`]（对应 Python `application/service.py::RetrievalApplication`
//! 与 `commands/checkpoint.py`、`queries/status.py`、`queries/search.py`）。

use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use futures::future::BoxFuture;
use futures::stream::{FuturesUnordered, StreamExt};
use oce_core::blob::BlobStatus;
use oce_core::chain::Chain;
use oce_core::metrics::MetricsSink;
use oce_core::ports::{ChunkLookup, Queue, UnitOfWorkFactory};
use oce_core::usage::collect_usage;
use oce_core::{OceError, OceResult};
use oce_retrieval::format_retrieval_with_notice;
use sha2::{Digest, Sha256};
use tracing::warn;

use crate::api::{
    BatchUploadResult, BlobStatusResult, BlobUpload, CheckpointResult, FindMissingResult,
    RetrievalApi, RetrieveResult,
};
use crate::gc::ChainUsageRecorder;
use crate::indexing::{IndexingService, IngestItem};
use crate::runtime::RetrievalRuntime;

/// 同步嵌入时每组 blob 数（对应 Python `EmbedPendingCommandHandler(blob_batch_size=32)`）。
const SYNC_EMBED_BLOB_BATCH: usize = 32;
/// 查缺命中（返回「已存在」）的 ready blob，`last_seen` 早于这么久才刷新：GC 对最近刷新过的 blob 有
/// `GC_RECENT_GRACE_HOURS`（默认 6 小时）的宽限，查缺到 checkpoint 之间的窗口因此受保护；
/// 一小时内刷新过的不再写，绝大多数查缺请求只多一条只读查询、不开写事务。
const SEEN_REFRESH_AFTER_SECS: i64 = 3600;
/// 检索带 `added_blobs` 时刷新 `last_seen` 的节流表最多记多少份名单（超出清空重记，最坏多核对一次）。
const ADDED_SEEN_ENTRIES: usize = 256;
/// 后台刷新任务忙时最多排队多少份名单（满了本次不记节流，之后的检索再排）。
const ADDED_SEEN_PENDING: usize = 32;
/// checkpoint 响应里最多列出多少个缺失成员（客户端补传后，下一次 checkpoint 会列出其余的）。
const MISSING_MEMBERS_LIMIT: i64 = 5000;
// 超出上限时响应带 `missing_has_more`，客户端补传并等就绪后再发一次 checkpoint 取下一批。

/// 与 ACE 客户端一致的内容地址：`sha256(path + content)` 小写 hex。
pub fn compute_blob_name(path: &str, content: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(path.as_bytes());
    hasher.update(content.as_bytes());
    hex::encode(hasher.finalize())
}

/// 名单缓存最多保留的份数（客户端通常反复发同一份整仓名单，少量几份足够）。
const ADDED_CACHE_ENTRIES: usize = 4;
/// 名单缓存里原始名单 + 排序去重名单合计的名字数上界；超过则不缓存，内存约
/// `2 * 上界 * (64 + 24 + 分配开销)`，即不到 20 MB。
const ADDED_CACHE_MAX_NAMES: usize = 65_536;
/// 只缓存每个名字都不超过此字节数的名单（blob 名是 64 位 hex）：请求不限制字符串长度，
/// 不设上限的话超长名字会被复制并长期常驻；超出时绕过缓存，走原路径，结果不变。
const ADDED_CACHE_MAX_NAME_BYTES: usize = 64;

/// 一份 `added_blobs` 原始名单及其排序去重结果。命中靠逐项比较原始名单（不依赖哈希），
/// 所以不存在碰撞导致返回错误范围的可能；名单只是名字的纯函数，不依赖存储状态，无需失效。
struct AddedScope {
    raw: Vec<String>,
    sorted: Arc<[String]>,
}

/// 检索名单 `last_seen` 刷新的状态：名单按排序去重后的内容散列标识。
#[derive(Default)]
struct AddedSeen {
    /// 名单 -> 上次核对的时刻：同一份名单一小时内只核对一次。
    checked: HashMap<u64, Instant>,
    /// 后台任务忙时排队的名单（有界，先进先出）。
    pending: Vec<(u64, Arc<[String]>)>,
    /// 后台任务在跑：同一时刻只有一个，它跑完手上的就接着取队列。
    running: bool,
}

impl AddedSeen {
    fn mark_checked(&mut self, key: u64, now: Instant) {
        if self.checked.len() >= ADDED_SEEN_ENTRIES {
            self.checked.clear();
        }
        self.checked.insert(key, now);
    }
}

/// 最近使用的几份整仓名单（队首最新）。
#[derive(Default)]
struct AddedScopeCache {
    entries: Mutex<Vec<Arc<AddedScope>>>,
}

impl AddedScopeCache {
    /// 命中返回共享的排序去重名单；未命中返回 `None`。
    fn get(&self, added: &[String]) -> Option<Arc<[String]>> {
        let mut entries = self.entries.lock().unwrap_or_else(|p| p.into_inner());
        let pos = entries.iter().position(|e| e.raw == added)?;
        // 前移到队首，保持最近使用在前。
        entries[..=pos].rotate_right(1);
        Some(entries[0].sorted.clone())
    }

    fn insert(&self, added: &[String], sorted: Arc<[String]>) {
        if added.len() > ADDED_CACHE_MAX_NAMES / 2
            || added.iter().any(|n| n.len() > ADDED_CACHE_MAX_NAME_BYTES)
        {
            return;
        }
        let entry = Arc::new(AddedScope {
            raw: added.to_vec(),
            sorted,
        });
        let mut entries = self.entries.lock().unwrap_or_else(|p| p.into_inner());
        entries.insert(0, entry);
        let mut total = 0;
        let mut keep = 0;
        for e in entries.iter() {
            total += e.raw.len() + e.sorted.len();
            if keep >= ADDED_CACHE_ENTRIES || (keep > 0 && total > ADDED_CACHE_MAX_NAMES) {
                break;
            }
            keep += 1;
        }
        entries.truncate(keep);
    }
}

pub struct RetrievalService {
    uow_factory: Arc<dyn UnitOfWorkFactory>,
    /// 只读查询（状态、链成员）走事务外连接：SQLite 工作单元以 `BEGIN IMMEDIATE` 开启，
    /// 读路径若用工作单元会和后台索引抢写锁，索引期间检索尾延迟被拉长。
    lookup: Arc<dyn ChunkLookup>,
    indexing: Arc<IndexingService>,
    runtime: Arc<RetrievalRuntime>,
    /// 有队列 = 有后台 worker，上传只入队；否则同步嵌入。
    queue: Option<Arc<dyn Queue>>,
    sink: Arc<dyn MetricsSink>,
    /// 监控开启且 `retrieval_audit_enabled`。
    audit_enabled: bool,
    store_query_text: bool,
    /// 同步嵌入同时在途的 blob 组数（`embedding.sync_group_concurrency`）。
    sync_group_concurrency: usize,
    added_cache: AddedScopeCache,
    /// 检索带 `added_blobs` 时后台核对 `last_seen` 的节流与排队状态（见 [`Self::refresh_added_seen`]）。
    added_seen: Arc<Mutex<AddedSeen>>,
    /// 检索按 checkpoint 使用链时刷新 `last_used_at`（GC 据此不把只检索、不同步的链判为过期）。
    /// 与 GC 共用：还没写进库的使用记录 GC 同样当作在用。
    chain_usage: Arc<ChainUsageRecorder>,
}

/// `RetrievalService` 的装配依赖。
pub(crate) struct RetrievalServiceDeps {
    pub uow_factory: Arc<dyn UnitOfWorkFactory>,
    pub lookup: Arc<dyn ChunkLookup>,
    pub indexing: Arc<IndexingService>,
    pub runtime: Arc<RetrievalRuntime>,
    pub queue: Option<Arc<dyn Queue>>,
    pub sink: Arc<dyn MetricsSink>,
    pub audit_enabled: bool,
    pub store_query_text: bool,
    pub sync_group_concurrency: usize,
    pub chain_usage: Arc<ChainUsageRecorder>,
}

impl RetrievalService {
    pub(crate) fn new(deps: RetrievalServiceDeps) -> Self {
        let RetrievalServiceDeps {
            uow_factory,
            lookup,
            indexing,
            runtime,
            queue,
            sink,
            audit_enabled,
            store_query_text,
            sync_group_concurrency,
            chain_usage,
        } = deps;
        Self {
            chain_usage,
            uow_factory,
            lookup,
            indexing,
            runtime,
            queue,
            sink,
            audit_enabled,
            store_query_text,
            sync_group_concurrency,
            added_cache: AddedScopeCache::default(),
            added_seen: Arc::new(Mutex::new(AddedSeen::default())),
        }
    }

    /// 同步模式下把 pending blob 嵌入完。分组避免一次装载过多原文；最多 `sync_group_concurrency` 组在途，
    /// 任一组完成立即补下一组（滚动补位）：一组的切块与写库和其它组的嵌入网络等待重叠，
    /// 慢组也不会让其它槽位空等到它结束。组内嵌入并发已受 max_concurrency 约束，组数不宜开大，
    /// 避免对上游模型服务的总并发成倍增加。
    ///
    /// 首个错误立即返回：其余在途组随 `running` 一起被丢弃（与原来成对 `try_join!` 的语义一致），
    /// 之后不再取新组；被丢弃的组走不到置 ready 那一步，blob 保持 pending。
    async fn embed_sync(&self, names: &[String]) -> OceResult<()> {
        // 在途组统一装成 boxed future 再放进 FuturesUnordered：不用 stream 组合子的闭包，
        // 避免 async_trait 下的高阶生命周期推断失败。
        let limit = self.sync_group_concurrency.max(1);
        let mut groups = names.chunks(SYNC_EMBED_BLOB_BATCH);
        let mut running: FuturesUnordered<BoxFuture<'_, OceResult<usize>>> =
            FuturesUnordered::new();
        loop {
            while running.len() < limit {
                let Some(group) = groups.next() else {
                    break;
                };
                running.push(Box::pin(self.indexing.embed_pending(group, true)));
            }
            match running.next().await {
                Some(result) => {
                    result?;
                }
                None => return Ok(()),
            }
        }
    }

    /// 推进或新建 checkpoint 链，返回新 token 与链里登记了、blobs 表里却没有的成员（见
    /// [`CheckpointResult::missing_blob_names`]）。缺失成员在同一事务里、`touch_members` 之后查：
    /// 查缺之后被清理掉的 blob 在这里现形，客户端据此补传，链本身照常推进（成员允许先声明后上传）。
    async fn apply_checkpoint(
        &self,
        checkpoint_id: Option<&str>,
        added: &[String],
        deleted: &[String],
    ) -> OceResult<(String, Vec<String>, bool)> {
        let uow = self.uow_factory.begin().await?;
        let (chain_id, version) = match checkpoint_id.filter(|c| !c.is_empty()) {
            None => {
                let removed: BTreeSet<&String> = deleted.iter().collect();
                let members: Vec<String> = added
                    .iter()
                    .filter(|name| !removed.contains(name))
                    .cloned()
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect();
                let chain = uow.chains().create(&members).await?;
                (chain.chain_id, chain.version)
            }
            Some(token) => {
                let (chain_id, _) = Chain::parse_checkpoint_token(token)
                    .ok_or_else(|| OceError::InvalidCheckpointToken(token.to_owned()))?;
                let version = uow
                    .chains()
                    .apply_checkpoint(&chain_id, added, deleted)
                    .await?
                    .ok_or_else(|| {
                        OceError::NeedsReset(
                            "checkpoint chain not found (server state lost)".into(),
                        )
                    })?;
                (chain_id, version)
            }
        };
        uow.chains().touch_members(&chain_id).await?;
        // 多取一个判断是否还有更多：超出上限的部分由客户端补传后再发 checkpoint 取下一批。
        let mut missing = uow
            .chains()
            .missing_members(&chain_id, MISSING_MEMBERS_LIMIT + 1)
            .await?;
        let has_more = missing.len() as i64 > MISSING_MEMBERS_LIMIT;
        missing.truncate(MISSING_MEMBERS_LIMIT as usize);
        uow.commit().await?;
        Ok((format!("{chain_id}:{version}"), missing, has_more))
    }

    /// 查缺命中（返回「已存在」）的 ready blob 刷新 `last_seen`：客户端据此不再上传它们，接着要等别的文件
    /// 嵌入完才提交 checkpoint，这段时间里 GC 的宽限（只删 `last_seen` 早于本轮开始减宽限的 blob）保护它们。
    /// 先用只读查询筛出一小时内没刷新过的，没有就不开写事务；刷新失败只记日志（checkpoint 的缺失成员是第二道保护）。
    async fn refresh_found(&self, blob_names: &[String], missing: &FindMissingResult) {
        if blob_names.is_empty() {
            return;
        }
        let absent: HashSet<&str> = missing
            .unknown
            .iter()
            .chain(&missing.nonindexed)
            .map(String::as_str)
            .collect();
        let found: Vec<String> = blob_names
            .iter()
            .filter(|n| !absent.contains(n.as_str()))
            .cloned()
            .collect();
        if found.is_empty() {
            return;
        }
        if let Err(error) =
            touch_stale_seen(self.lookup.as_ref(), self.uow_factory.as_ref(), &found).await
        {
            warn!(%error, "查缺命中后刷新 blob last_seen 失败（不影响查缺结果）");
        }
    }

    /// 检索直接用 `added_blobs` 声明的文件不在任何链里，`last_seen` 只在上传时写过：只靠 `added_blobs`
    /// 检索、从不建 checkpoint 的客户端，文件会在 `GC_ORPHAN_TTL_DAYS` 后被自动清理，之后检索静默缺结果
    /// （没有 checkpoint 的补传提示）。这里在后台把其中已就绪、一小时内没刷新过的刷新一次。
    ///
    /// `targets` 是排序去重后的 `added − deleted`（被排除的文件不保活；名单换序不算新名单）。同一份名单一小时内
    /// 只核对一次；后台只有一个任务，忙时名单进有界队列，它跑完手上的接着取；失败放开节流位，下一次检索再试。
    /// 极小的窗口：刷新还没落库时恰好跑完的自动清理仍可能删掉刚过期的文件。
    fn refresh_added_seen(&self, targets: Arc<[String]>) {
        if targets.is_empty() {
            return;
        }
        let key = {
            let mut hasher = DefaultHasher::new();
            targets.hash(&mut hasher);
            hasher.finish()
        };
        let now = Instant::now();
        let every = Duration::from_secs(SEEN_REFRESH_AFTER_SECS.unsigned_abs());
        {
            let mut state = self.added_seen.lock().unwrap_or_else(|p| p.into_inner());
            if state
                .checked
                .get(&key)
                .is_some_and(|at| now.saturating_duration_since(*at) < every)
                || state.pending.iter().any(|(k, _)| *k == key)
            {
                return;
            }
            if state.running {
                if state.pending.len() < ADDED_SEEN_PENDING {
                    state.pending.push((key, targets));
                }
                return;
            }
            state.running = true;
            state.mark_checked(key, now);
        }
        let (lookup, uow_factory) = (self.lookup.clone(), self.uow_factory.clone());
        let state = self.added_seen.clone();
        tokio::spawn(async move {
            /// 任务因 panic 结束时放开「在跑」，免得之后的刷新永远排不上。
            struct Release(Arc<Mutex<AddedSeen>>);
            impl Drop for Release {
                fn drop(&mut self) {
                    if std::thread::panicking() {
                        let mut state = self.0.lock().unwrap_or_else(|p| p.into_inner());
                        state.running = false;
                        state.pending.clear();
                    }
                }
            }
            let _release = Release(state.clone());
            let mut next = Some((key, targets));
            while let Some((key, names)) = next {
                let result = touch_stale_seen(lookup.as_ref(), uow_factory.as_ref(), &names).await;
                if let Err(error) = &result {
                    warn!(%error, "刷新检索名单里 blob 的 last_seen 失败（下一次检索再试，不影响检索结果）");
                }
                next = {
                    let mut guard = state.lock().unwrap_or_else(|p| p.into_inner());
                    if result.is_err() {
                        guard.checked.remove(&key);
                    }
                    // 先进先出：持续有新名单进来时，先排队的也轮得到。
                    let next = (!guard.pending.is_empty()).then(|| guard.pending.remove(0));
                    match &next {
                        Some((k, _)) => guard.mark_checked(*k, Instant::now()),
                        None => guard.running = false,
                    }
                    next
                };
            }
        });
    }

    /// `(checkpoint 成员 ∪ added) − deleted`，返回已排序去重的工作集。全库检索已禁用：必须声明
    /// checkpoint 或 added，deleted 只是减法，不构成声明。checkpoint 无效直接报错，避免范围静默变窄。
    /// 只有 checkpoint 时直接返回缓存里的成员（零拷贝）；否则按有序合并构造一次，不再经 `BTreeSet`。
    async fn resolve_scope(
        &self,
        checkpoint_id: Option<&str>,
        added: &[String],
        deleted: &[String],
    ) -> OceResult<Arc<[String]>> {
        let members: Option<Arc<[String]>> = match checkpoint_id.filter(|c| !c.is_empty()) {
            Some(token) => {
                let (chain_id, _) = Chain::parse_checkpoint_token(token)
                    .ok_or_else(|| OceError::InvalidCheckpointToken(token.to_owned()))?;
                let members = self.chain_members_or_reset(&chain_id).await?;
                self.chain_usage.note(&chain_id);
                Some(members)
            }
            None if added.is_empty() => {
                return Err(OceError::ScopeRequired(
                    "retrieval requires checkpoint_id or added_blobs".into(),
                ));
            }
            None => None,
        };
        if added.is_empty() && deleted.is_empty() {
            if let Some(members) = members {
                return Ok(members);
            }
        }
        // 只有 added（无 checkpoint、无 deleted）：同一份名单的重复请求直接复用排序去重结果。
        if members.is_none() && deleted.is_empty() {
            if let Some(hit) = self.added_cache.get(added) {
                return Ok(hit);
            }
            let sorted: Arc<[String]> = merge_scope(&[], added, &[]).into();
            self.added_cache.insert(added, sorted.clone());
            return Ok(sorted);
        }
        let base: &[String] = members.as_deref().unwrap_or(&[]);
        Ok(merge_scope(base, added, deleted).into())
    }

    async fn chain_members_or_reset(&self, chain_id: &str) -> OceResult<Arc<[String]>> {
        self.lookup
            .chain_members_shared(chain_id)
            .await?
            .ok_or_else(|| {
                OceError::NeedsReset("checkpoint chain not found (server state lost)".into())
            })
    }

    async fn classify(&self, blob_names: &[String]) -> OceResult<FindMissingResult> {
        if blob_names.is_empty() {
            return Ok(FindMissingResult::default());
        }
        let statuses = self.lookup.blob_statuses(blob_names).await?;
        let mut unknown = Vec::new();
        let mut nonindexed = Vec::new();
        for name in blob_names {
            match statuses.get(name) {
                None => unknown.push(name.clone()),
                Some(BlobStatus::Ready) => {}
                Some(_) => nonindexed.push(name.clone()),
            }
        }
        Ok(FindMissingResult {
            unknown,
            nonindexed,
        })
    }

    async fn retrieve_inner(
        &self,
        information_request: &str,
        checkpoint_id: Option<&str>,
        added: &[String],
        deleted: &[String],
    ) -> OceResult<RetrieveResultInner> {
        // 同步模式：先把 added 里仍 pending 的 blob 嵌入完。先用只读查询筛出 pending，
        // 绝大多数检索的工作集早已就绪，不必进入会开写事务的嵌入流程。
        if !added.is_empty() && self.queue.is_none() {
            let pending = self.lookup.pending_among(added).await?;
            if !pending.is_empty() {
                self.embed_sync(&pending).await?;
            }
        }
        let scope = self.resolve_scope(checkpoint_id, added, deleted).await?;
        if !added.is_empty() {
            // 没有 checkpoint 时工作集就是排序去重后的 added − deleted，直接复用。
            let targets: Arc<[String]> = if checkpoint_id.is_some_and(|c| !c.is_empty()) {
                merge_scope(&[], added, deleted).into()
            } else {
                scope.clone()
            };
            self.refresh_added_seen(targets);
        }
        // 取一次栈快照：热改换栈不影响本次请求。
        let stack = self.runtime.stack();
        let outcome = stack
            .pipeline
            .search_presorted(information_request, &scope)
            .await?;
        if self.audit_enabled {
            let query = self.store_query_text.then_some(information_request);
            self.sink.record_retrieval(outcome.audit.to_metric(
                "retrieval",
                Some(scope.len()),
                query,
            ));
        }
        Ok(RetrieveResultInner {
            formatted: format_retrieval_with_notice(
                &outcome.hits,
                outcome.audit.ident_pending.is_some(),
            ),
        })
    }
}

/// 把 `names` 里已就绪、`last_seen` 早于一小时前的 blob 刷新为现在（GC 据此判定它们仍在用）。
/// 先只读筛选，没有要刷新的就不开写事务。
async fn touch_stale_seen(
    lookup: &dyn ChunkLookup,
    uow_factory: &dyn UnitOfWorkFactory,
    names: &[String],
) -> OceResult<()> {
    let before = chrono::Utc::now() - chrono::Duration::seconds(SEEN_REFRESH_AFTER_SECS);
    let stale = lookup.ready_seen_before(names, before).await?;
    if stale.is_empty() {
        return Ok(());
    }
    let uow = uow_factory.begin().await?;
    uow.blobs().touch_last_seen(&stale).await?;
    uow.commit().await
}

/// `(base ∪ added) − deleted`；`base` 必须已排序去重，结果同样有序去重。
fn merge_scope(base: &[String], added: &[String], deleted: &[String]) -> Vec<String> {
    let mut extra: Vec<&str> = added.iter().map(String::as_str).collect();
    extra.sort_unstable();
    extra.dedup();
    let removed: HashSet<&str> = deleted.iter().map(String::as_str).collect();
    let mut out: Vec<String> = Vec::with_capacity(base.len() + extra.len());
    let (mut i, mut j) = (0, 0);
    while i < base.len() || j < extra.len() {
        let next: &str = match (base.get(i), extra.get(j)) {
            (Some(m), Some(e)) => match m.as_str().cmp(e) {
                std::cmp::Ordering::Less => {
                    i += 1;
                    m.as_str()
                }
                std::cmp::Ordering::Greater => {
                    j += 1;
                    e
                }
                std::cmp::Ordering::Equal => {
                    i += 1;
                    j += 1;
                    e
                }
            },
            (Some(m), None) => {
                i += 1;
                m.as_str()
            }
            (None, Some(e)) => {
                j += 1;
                e
            }
            (None, None) => break,
        };
        if !removed.contains(next) {
            out.push(next.to_owned());
        }
    }
    out
}

struct RetrieveResultInner {
    formatted: String,
}

#[async_trait]
impl RetrievalApi for RetrievalService {
    async fn find_missing(&self, mem_object_names: Vec<String>) -> OceResult<FindMissingResult> {
        let result = self.classify(&mem_object_names).await?;
        self.refresh_found(&mem_object_names, &result).await;
        Ok(result)
    }

    async fn batch_upload(
        &self,
        blobs: Vec<BlobUpload>,
        checkpoint_id: Option<String>,
    ) -> OceResult<BatchUploadResult> {
        let items: Vec<IngestItem> = blobs
            .into_iter()
            .map(|b| IngestItem {
                blob_name: compute_blob_name(&b.path, &b.content),
                path: b.path,
                content: b.content,
            })
            .collect();
        let names: Vec<String> = items.iter().map(|i| i.blob_name.clone()).collect();
        let pending = self.indexing.ingest(&items).await?;
        // 正文已落 staging，同步嵌入会从库里重读；这里立即释放上传正文，不让它撑过嵌入阶段。
        drop(items);
        match &self.queue {
            Some(queue) => {
                for name in &pending {
                    queue.enqueue(name).await?;
                }
            }
            None => self.embed_sync(&pending).await?,
        }
        // 可选：把本次 blob 直接登记进已有 checkpoint 链（只推进已有链，不会隐式创建）。
        if let Some(token) = checkpoint_id.filter(|c| !c.is_empty()) {
            self.apply_checkpoint(Some(&token), &names, &[]).await?;
        }
        Ok(BatchUploadResult { blob_names: names })
    }

    async fn retrieve(
        &self,
        information_request: &str,
        checkpoint_id: Option<String>,
        added_blobs: Vec<String>,
        deleted_blobs: Vec<String>,
    ) -> OceResult<RetrieveResult> {
        let started = Instant::now();
        let (result, total_tokens) = collect_usage(self.retrieve_inner(
            information_request,
            checkpoint_id.as_deref(),
            &added_blobs,
            &deleted_blobs,
        ))
        .await;
        let inner = result?;
        Ok(RetrieveResult {
            formatted_retrieval: inner.formatted,
            elapsed_ms: i64::try_from(started.elapsed().as_millis()).unwrap_or(i64::MAX),
            total_tokens: i64::try_from(total_tokens).unwrap_or(i64::MAX),
        })
    }

    async fn checkpoint(
        &self,
        checkpoint_id: Option<String>,
        added_blobs: Vec<String>,
        deleted_blobs: Vec<String>,
    ) -> OceResult<CheckpointResult> {
        let (new_checkpoint_id, missing_blob_names, missing_has_more) = self
            .apply_checkpoint(checkpoint_id.as_deref(), &added_blobs, &deleted_blobs)
            .await?;
        Ok(CheckpointResult {
            new_checkpoint_id,
            missing_blob_names,
            missing_has_more,
        })
    }

    async fn blob_status(
        &self,
        blob_names: Vec<String>,
        checkpoint_id: Option<String>,
    ) -> OceResult<BlobStatusResult> {
        let missing = self.classify(&blob_names).await?;
        let mut checkpoint_not_found = false;
        if let Some(token) = checkpoint_id.filter(|c| !c.is_empty()) {
            checkpoint_not_found = match Chain::parse_checkpoint_token(&token) {
                None => true,
                Some((chain_id, _)) => self.lookup.chain_members_shared(&chain_id).await?.is_none(),
            };
        }
        Ok(BlobStatusResult {
            unknown: missing.unknown,
            nonindexed: missing.nonindexed,
            checkpoint_not_found,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn v(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).to_owned()).collect()
    }

    #[test]
    fn merge_scope_matches_set_semantics() {
        let base = v(&["a", "c", "e"]);
        let added = v(&["d", "b", "c", "b", "z"]);
        let deleted = v(&["e", "z", "nope"]);
        let expected: BTreeSet<String> = base
            .iter()
            .chain(&added)
            .filter(|n| !deleted.contains(n))
            .cloned()
            .collect();
        let merged = merge_scope(&base, &added, &deleted);
        assert_eq!(merged, expected.into_iter().collect::<Vec<_>>());
        assert_eq!(merged, v(&["a", "b", "c", "d"]));
        assert!(merge_scope(&[], &[], &[]).is_empty());
        assert_eq!(merge_scope(&[], &v(&["y", "x"]), &[]), v(&["x", "y"]));
    }

    #[test]
    fn added_scope_cache_hits_only_identical_lists() {
        let cache = AddedScopeCache::default();
        let list = v(&["b", "a", "b", "c"]);
        assert!(cache.get(&list).is_none());
        let sorted: Arc<[String]> = merge_scope(&[], &list, &[]).into();
        cache.insert(&list, sorted.clone());
        let hit = cache.get(&list).expect("同一份名单应命中");
        assert!(Arc::ptr_eq(&hit, &sorted));
        assert_eq!(&*hit, v(&["a", "b", "c"]).as_slice());
        // 顺序、重复、内容任何不同都不能命中。
        assert!(cache.get(&v(&["a", "b", "b", "c"])).is_none());
        assert!(cache.get(&v(&["b", "a", "b"])).is_none());
        assert!(cache.get(&v(&["b", "a", "b", "d"])).is_none());
    }

    #[test]
    fn added_scope_cache_is_bounded() {
        let cache = AddedScopeCache::default();
        for i in 0..(ADDED_CACHE_ENTRIES + 3) {
            let list = vec![format!("n{i}")];
            cache.insert(&list, merge_scope(&[], &list, &[]).into());
        }
        assert_eq!(cache.entries.lock().unwrap().len(), ADDED_CACHE_ENTRIES);
        // 超大名单不缓存，也不挤掉已有条目。
        let huge: Vec<String> = (0..=ADDED_CACHE_MAX_NAMES / 2)
            .map(|i| i.to_string())
            .collect();
        cache.insert(&huge, merge_scope(&[], &huge, &[]).into());
        assert_eq!(cache.entries.lock().unwrap().len(), ADDED_CACHE_ENTRIES);
        assert!(cache.get(&huge).is_none());
    }

    #[test]
    fn added_scope_cache_skips_overlong_names() {
        let cache = AddedScopeCache::default();
        let mut list = v(&["a", "b"]);
        list.push("x".repeat(ADDED_CACHE_MAX_NAME_BYTES + 1));
        cache.insert(&list, merge_scope(&[], &list, &[]).into());
        assert!(cache.entries.lock().unwrap().is_empty());
        assert!(cache.get(&list).is_none());
        // 恰好 64 字节仍可缓存。
        let ok = vec!["y".repeat(ADDED_CACHE_MAX_NAME_BYTES)];
        cache.insert(&ok, merge_scope(&[], &ok, &[]).into());
        assert!(cache.get(&ok).is_some());
    }
}
