//! 数据面服务：实现 [`RetrievalApi`]（对应 Python `application/service.py::RetrievalApplication`
//! 与 `commands/checkpoint.py`、`queries/status.py`、`queries/search.py`）。

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use oce_core::blob::Blob;
use oce_core::chain::Chain;
use oce_core::metrics::MetricsSink;
use oce_core::ports::{Queue, UnitOfWorkFactory};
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
    indexing: Arc<IndexingService>,
    runtime: Arc<RetrievalRuntime>,
    /// 有队列 = 有后台 worker，上传只入队；否则同步嵌入。
    queue: Option<Arc<dyn Queue>>,
    sink: Arc<dyn MetricsSink>,
    /// 监控开启且 `retrieval_audit_enabled`。
    audit_enabled: bool,
    store_query_text: bool,
}

impl RetrievalService {
    pub(crate) fn new(
        uow_factory: Arc<dyn UnitOfWorkFactory>,
        indexing: Arc<IndexingService>,
        runtime: Arc<RetrievalRuntime>,
        queue: Option<Arc<dyn Queue>>,
        sink: Arc<dyn MetricsSink>,
        audit_enabled: bool,
        store_query_text: bool,
    ) -> Self {
        Self {
            uow_factory,
            indexing,
            runtime,
            queue,
            sink,
            audit_enabled,
            store_query_text,
        }
    }

    /// 同步模式下把 pending blob 嵌入完（分组，避免一次占用过多连接/请求）。
    async fn embed_sync(&self, names: &[String]) -> OceResult<()> {
        for group in names.chunks(SYNC_EMBED_BLOB_BATCH) {
            self.indexing.embed_pending(group, true).await?;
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

    /// `(checkpoint 成员 ∪ added) − deleted`。全库检索已禁用：必须声明 checkpoint 或 added，
    /// deleted 只是减法，不构成声明。checkpoint 无效直接报错，避免范围静默变窄。
    async fn resolve_scope(
        &self,
        checkpoint_id: Option<&str>,
        added: &[String],
        deleted: &[String],
    ) -> OceResult<Vec<String>> {
        let mut scope: BTreeSet<String> = BTreeSet::new();
        match checkpoint_id.filter(|c| !c.is_empty()) {
            Some(token) => {
                let (chain_id, _) = Chain::parse_checkpoint_token(token)
                    .ok_or_else(|| OceError::InvalidCheckpointToken(token.to_owned()))?;
                let members = self.chain_members_or_reset(&chain_id).await?;
                scope.extend(members);
            }
            None if added.is_empty() => {
                return Err(OceError::ScopeRequired(
                    "retrieval requires checkpoint_id or added_blobs".into(),
                ));
            }
            None => {}
        }
        scope.extend(added.iter().cloned());
        for name in deleted {
            scope.remove(name);
        }
        Ok(scope.into_iter().collect())
    }

    async fn chain_members_or_reset(&self, chain_id: &str) -> OceResult<BTreeSet<String>> {
        let uow = self.uow_factory.begin().await?;
        if !uow.chains().exists(chain_id).await? {
            return Err(OceError::NeedsReset(
                "checkpoint chain not found (server state lost)".into(),
            ));
        }
        uow.chains().get_members(chain_id).await
    }

    async fn classify(&self, blob_names: &[String]) -> OceResult<FindMissingResult> {
        if blob_names.is_empty() {
            return Ok(FindMissingResult::default());
        }
        let uow = self.uow_factory.begin().await?;
        let exists = uow.blobs().exists_many(blob_names).await?;
        let (known, unknown): (Vec<&String>, Vec<&String>) = blob_names
            .iter()
            .partition(|n| exists.get(*n).copied().unwrap_or(false));
        let known: Vec<String> = known.into_iter().cloned().collect();
        let blobs = uow.blobs().get_many(&known).await?;
        let nonindexed = known
            .into_iter()
            .filter(|n| blobs.get(n).is_none_or(|b: &Blob| !b.is_ready()))
            .collect();
        Ok(FindMissingResult {
            unknown: unknown.into_iter().cloned().collect(),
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
        // 同步模式：先把 added 里仍 pending 的 blob 嵌入完（已 ready 的不会被重复处理）。
        if !added.is_empty() && self.queue.is_none() {
            self.embed_sync(added).await?;
        }
        let scope = self.resolve_scope(checkpoint_id, added, deleted).await?;
        // 取一次栈快照：热改换栈不影响本次请求。
        let stack = self.runtime.stack();
        let outcome = stack.pipeline.search(information_request, &scope).await?;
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
        match &self.queue {
            Some(queue) => {
                for name in &pending {
                    queue.enqueue(name).await?;
                }
            }
            None => self.embed_sync(&names).await?,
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
                Some((chain_id, _)) => {
                    let uow = self.uow_factory.begin().await?;
                    !uow.chains().exists(&chain_id).await?
                }
            };
        }
        Ok(BlobStatusResult {
            unknown: missing.unknown,
            nonindexed: missing.nonindexed,
            checkpoint_not_found,
        })
    }
}
