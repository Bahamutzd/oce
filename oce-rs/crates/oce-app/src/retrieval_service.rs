//! 数据面服务：实现 [`RetrievalApi`]（对应 Python `application/service.py::RetrievalApplication`
//! 与 `commands/checkpoint.py`、`queries/status.py`、`queries/search.py`）。

use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use oce_core::blob::BlobStatus;
use oce_core::chain::Chain;
use oce_core::metrics::MetricsSink;
use oce_core::ports::{ChunkLookup, Queue, UnitOfWorkFactory};
use oce_core::usage::collect_usage;
use oce_core::{OceError, OceResult};
use oce_retrieval::format_retrieval;
use sha2::{Digest, Sha256};

use crate::api::{
    BatchUploadResult, BlobStatusResult, BlobUpload, CheckpointResult, FindMissingResult,
    RetrievalApi, RetrieveResult,
};
use crate::indexing::{IndexingService, IngestItem};
use crate::runtime::RetrievalRuntime;

/// 同步嵌入时每组 blob 数（对应 Python `EmbedPendingCommandHandler(blob_batch_size=32)`）。
const SYNC_EMBED_BLOB_BATCH: usize = 32;

/// 与 ACE 客户端一致的内容地址：`sha256(path + content)` 小写 hex。
pub fn compute_blob_name(path: &str, content: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(path.as_bytes());
    hasher.update(content.as_bytes());
    hex::encode(hasher.finalize())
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
        } = deps;
        Self {
            uow_factory,
            lookup,
            indexing,
            runtime,
            queue,
            sink,
            audit_enabled,
            store_query_text,
        }
    }

    /// 同步模式下把 pending blob 嵌入完。分组避免一次装载过多原文；每两组并发，
    /// 让一组的切块与写库和另一组的嵌入网络等待重叠（组内嵌入并发已受 max_concurrency 约束，
    /// 只开两组，避免对上游模型服务的总并发翻倍以上）。
    async fn embed_sync(&self, names: &[String]) -> OceResult<()> {
        // 两两成对并发；不用 stream 组合子的闭包，避免 async_trait 下的高阶生命周期推断失败。
        let mut groups = names.chunks(SYNC_EMBED_BLOB_BATCH);
        while let Some(first) = groups.next() {
            match groups.next() {
                Some(second) => {
                    futures::try_join!(
                        self.indexing.embed_pending(first, true),
                        self.indexing.embed_pending(second, true)
                    )?;
                }
                None => {
                    self.indexing.embed_pending(first, true).await?;
                }
            }
        }
        Ok(())
    }

    /// 推进或新建 checkpoint 链，返回新 token。
    async fn apply_checkpoint(
        &self,
        checkpoint_id: Option<&str>,
        added: &[String],
        deleted: &[String],
    ) -> OceResult<String> {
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
        uow.commit().await?;
        Ok(format!("{chain_id}:{version}"))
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
                Some(self.chain_members_or_reset(&chain_id).await?)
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
            formatted: format_retrieval(&outcome.hits),
        })
    }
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
        self.classify(&mem_object_names).await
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
        let new_checkpoint_id = self
            .apply_checkpoint(checkpoint_id.as_deref(), &added_blobs, &deleted_blobs)
            .await?;
        Ok(CheckpointResult { new_checkpoint_id })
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
}
