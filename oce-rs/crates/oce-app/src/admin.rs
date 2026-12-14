//! 运维面服务：实现 [`AdminApi`]（对应 Python `application/credential_admin.py`、
//! `commands/{gc,queue_admin,requeue,credentials,reconfigure}.py`、`queries/{queue,reports,stats}.py`）。

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use oce_core::credentials::{
    CredentialAdminStore, CredentialCreate, CredentialPatch, CredentialRecord,
    ModelGroupAdminStore, ModelGroupCreate, ModelGroupPatch, ModelGroupRecord,
};
use oce_core::ports::{Queue, VectorIndex};
use oce_core::reports::{
    ApiCallsReport, DataFileStat, IndexInventoryReport, MonitoringStats, ReportsReader,
    ResourcesReport, RetrievalQueryDetail, RetrievalReport, StorageReport, TokensReport,
    VectorStoreStat,
};
use oce_core::{OceError, OceResult};
use serde_json::{Map, Value};

use crate::api::{
    AdminApi, ChainListResult, ChannelRuntimeReport, DeleteChainsResult, GcResult, GcStatus,
    QueueStatus, ReloadResult, RequeueStaleResult, ResetMode, ResetQueueResult,
    RetrievalConfigResult,
};
use crate::gc::IndexGc;
use crate::ident_warmup::{IdentWarmup, IdentWarmupStatus};
use crate::indexing::IndexingService;
use crate::model_groups::{EmbedDefaults, ModelGroupService};
use crate::runtime::RetrievalRuntime;
use crate::symbol_backfill::{SymbolBackfill, SymbolBackfillStatus};
use crate::worker::EmbedWorker;

/// 热改闸门环境变量：`oce bench serve` 注入 "allow" 才放行；正常 `oce serve` 永不设置。
pub const HOT_CONFIG_ENV: &str = "OCE_BENCH_HOT_CONFIG";

const HOT_CONFIG_DISABLED: &str =
    "hot retrieval config disabled; start with OCE_BENCH_HOT_CONFIG=allow";

/// 热改闸门取值方式。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum HotConfigGate {
    /// 每次请求时读环境变量（去空白小写 == "allow"）。
    #[default]
    Env,
    /// 固定开/关（测试注入；避免在多线程测试里改进程环境变量）。
    Fixed(bool),
}

impl HotConfigGate {
    fn allowed(self) -> bool {
        match self {
            Self::Env => {
                std::env::var(HOT_CONFIG_ENV).is_ok_and(|v| v.trim().to_lowercase() == "allow")
            }
            Self::Fixed(value) => value,
        }
    }
}

pub struct AdminService {
    credentials: Arc<dyn CredentialAdminStore>,
    model_groups: ModelGroupService,
    indexing: Arc<IndexingService>,
    runtime: Arc<RetrievalRuntime>,
    reports: Arc<dyn ReportsReader>,
    vector_index: Arc<dyn VectorIndex>,
    queue: Option<Arc<dyn Queue>>,
    worker: Option<Arc<EmbedWorker>>,
    gc: Arc<IndexGc>,
    data_dir: Option<PathBuf>,
    /// 嵌入式向量库文件路径（统计文件体积用）；远程 Milvus 时为 `None`。
    vector_file: Option<PathBuf>,
    hot_gate: HotConfigGate,
    symbol_backfill: Arc<SymbolBackfill>,
    ident_warmup: Option<Arc<IdentWarmup>>,
}

pub(crate) struct AdminDeps {
    pub credentials: Arc<dyn CredentialAdminStore>,
    pub groups: Arc<dyn ModelGroupAdminStore>,
    /// 向量库稠密维度（`milvus.dense_dim`）：嵌入分组启用时必须一致。
    pub dense_dim: i64,
    /// `Settings.embedding` 的字符预算默认值：分组/渠道缺省时的回落，校验与运行时一致。
    pub embed_defaults: EmbedDefaults,
    pub indexing: Arc<IndexingService>,
    pub runtime: Arc<RetrievalRuntime>,
    pub reports: Arc<dyn ReportsReader>,
    pub vector_index: Arc<dyn VectorIndex>,
    pub queue: Option<Arc<dyn Queue>>,
    pub worker: Option<Arc<EmbedWorker>>,
    /// 索引清理（与自动清理任务共用，保证会删数据的清理同一时刻只有一个）。
    pub gc: Arc<IndexGc>,
    pub data_dir: Option<PathBuf>,
    pub vector_file: Option<PathBuf>,
    pub hot_gate: HotConfigGate,
    pub symbol_backfill: Arc<SymbolBackfill>,
    pub ident_warmup: Option<Arc<IdentWarmup>>,
}

impl AdminService {
    pub(crate) fn new(deps: AdminDeps) -> Self {
        Self {
            model_groups: ModelGroupService::new(
                deps.groups,
                deps.credentials.clone(),
                deps.dense_dim,
                deps.embed_defaults,
            ),
            credentials: deps.credentials,
            indexing: deps.indexing,
            runtime: deps.runtime,
            reports: deps.reports,
            vector_index: deps.vector_index,
            queue: deps.queue,
            worker: deps.worker,
            gc: deps.gc,
            data_dir: deps.data_dir,
            vector_file: deps.vector_file,
            hot_gate: deps.hot_gate,
            symbol_backfill: deps.symbol_backfill,
            ident_warmup: deps.ident_warmup,
        }
    }

    fn require_hot_config(&self) -> OceResult<()> {
        if self.hot_gate.allowed() {
            Ok(())
        } else {
            Err(OceError::Conflict(HOT_CONFIG_DISABLED.to_owned()))
        }
    }

    async fn pending_names(&self) -> OceResult<BTreeSet<String>> {
        let uow = self.indexing.uow_factory().begin().await?;
        Ok(uow
            .blobs()
            .list_pending_names()
            .await?
            .into_iter()
            .collect())
    }
}

fn not_found() -> OceError {
    OceError::NotFound("credential not found".to_owned())
}

fn count(n: usize) -> i64 {
    i64::try_from(n).unwrap_or(i64::MAX)
}

/// 文件大小；目录递归累加。读不到的条目按 0 计。
fn entry_size_bytes(path: &Path) -> i64 {
    let Ok(meta) = std::fs::symlink_metadata(path) else {
        return 0;
    };
    if meta.is_dir() {
        let Ok(entries) = std::fs::read_dir(path) else {
            return 0;
        };
        return entries.flatten().map(|e| entry_size_bytes(&e.path())).sum();
    }
    i64::try_from(meta.len()).unwrap_or(i64::MAX)
}

/// 个人模式数据目录的一级条目与体积，按体积降序；任何 IO 错误都降级为空，绝不让报表失败。
fn scan_data_dir(root: &Path) -> Option<(Vec<DataFileStat>, i64)> {
    if !root.is_dir() {
        return None;
    }
    let mut files: Vec<DataFileStat> = std::fs::read_dir(root)
        .ok()?
        .flatten()
        .map(|entry| DataFileStat {
            name: entry.file_name().to_string_lossy().into_owned(),
            bytes: entry_size_bytes(&entry.path()),
        })
        .collect();
    files.sort_by(|a, b| b.bytes.cmp(&a.bytes).then_with(|| a.name.cmp(&b.name)));
    let total = files.iter().map(|f| f.bytes).sum();
    Some((files, total))
}

#[async_trait]
impl AdminApi for AdminService {
    async fn list_credentials(&self) -> OceResult<Vec<CredentialRecord>> {
        self.credentials.list().await
    }

    async fn create_credential(&self, data: CredentialCreate) -> OceResult<CredentialRecord> {
        self.model_groups.check_create(&data).await?;
        self.credentials.create(data).await
    }

    async fn update_credential(
        &self,
        credential_id: i64,
        changes: CredentialPatch,
    ) -> OceResult<CredentialRecord> {
        self.model_groups
            .check_patch(credential_id, &changes)
            .await?;
        self.credentials
            .update(credential_id, changes)
            .await?
            .ok_or_else(not_found)
    }

    async fn delete_credential(&self, credential_id: i64) -> OceResult<()> {
        if self.credentials.delete(credential_id).await? {
            Ok(())
        } else {
            Err(not_found())
        }
    }

    async fn duplicate_credential(
        &self,
        credential_id: i64,
        changes: CredentialPatch,
    ) -> OceResult<CredentialRecord> {
        self.model_groups
            .check_patch(credential_id, &changes)
            .await?;
        self.credentials
            .duplicate(credential_id, changes)
            .await?
            .ok_or_else(not_found)
    }

    async fn reload_credentials(&self) -> OceResult<ReloadResult> {
        self.runtime.reload_credentials().await
    }

    async fn list_model_groups(&self) -> OceResult<Vec<ModelGroupRecord>> {
        self.model_groups.list().await
    }

    async fn create_model_group(&self, data: ModelGroupCreate) -> OceResult<ModelGroupRecord> {
        self.model_groups.create(data).await
    }

    async fn update_model_group(
        &self,
        group_id: i64,
        changes: ModelGroupPatch,
    ) -> OceResult<ModelGroupRecord> {
        self.model_groups.update(group_id, changes).await
    }

    async fn delete_model_group(&self, group_id: i64) -> OceResult<()> {
        self.model_groups.delete(group_id).await
    }

    async fn activate_model_group(&self, group_id: i64) -> OceResult<ModelGroupRecord> {
        self.model_groups.activate(group_id).await
    }

    async fn model_group_runtime(&self) -> OceResult<Vec<ChannelRuntimeReport>> {
        Ok(self.runtime.channel_runtime())
    }

    async fn queue_status(&self) -> OceResult<QueueStatus> {
        let Some(queue) = &self.queue else {
            return Ok(QueueStatus::default());
        };
        let db_pending = self.pending_names().await?.len();
        Ok(QueueStatus {
            enabled: true,
            main_size: count(queue.size().await?),
            inflight: count(queue.inflight_set().await?.len()),
            db_pending: count(db_pending),
        })
    }

    /// 队列是 DB 待办的投影而非权威：sync 以 DB pending 为准剔除无效项并补投漏投项，
    /// purge 先清空再按 DB 全量重投。
    async fn reset_queue(&self, mode: ResetMode, requeue: bool) -> OceResult<ResetQueueResult> {
        if self.worker.as_ref().is_some_and(|w| w.is_running()) {
            return Err(OceError::Conflict(
                "worker is running; stop it before resetting the queue".to_owned(),
            ));
        }
        let Some(queue) = &self.queue else {
            return Ok(ResetQueueResult::default());
        };
        let pending = self.pending_names().await?;
        let removed = match mode {
            ResetMode::Purge => queue.purge().await?,
            ResetMode::Sync => queue.retain(&pending).await?,
        };
        let mut requeued = 0usize;
        if requeue {
            let inflight = queue.inflight_set().await?;
            for name in pending.iter().filter(|n| !inflight.contains(*n)) {
                queue.enqueue(name).await?;
                requeued += 1;
            }
        }
        Ok(ResetQueueResult {
            removed: count(removed),
            requeued: count(requeued),
            queue_size: count(queue.size().await?),
            db_pending: count(pending.len()),
        })
    }

    async fn requeue_stale(&self, stale_hours: i64, limit: i64) -> OceResult<RequeueStaleResult> {
        let Some(queue) = &self.queue else {
            return Ok(RequeueStaleResult::default());
        };
        let stale = {
            let uow = self.indexing.uow_factory().begin().await?;
            uow.blobs()
                .find_stale_with_staging(stale_hours, limit)
                .await?
        };
        for name in &stale {
            queue.enqueue(name).await?;
        }
        Ok(RequeueStaleResult {
            requeued_count: count(stale.len()),
        })
    }

    /// 过期数据回收（见 `gc` 模块）：链按 `max(updated_at, last_used_at)` 判定过期，blob 只有在不被任何存活链引用
    /// 且 `last_seen` 过期时才删，队列在飞项跳过；分批短事务删除并连带向量 / 路径索引。`dry_run` 只统计。
    async fn run_gc(&self, ttl_days: i64, dry_run: bool, limit: i64) -> OceResult<GcResult> {
        self.gc.run(ttl_days, dry_run, limit).await
    }

    async fn delete_chains(
        &self,
        chain_ids: Vec<String>,
        dry_run: bool,
    ) -> OceResult<DeleteChainsResult> {
        self.gc.delete_chains(&chain_ids, dry_run).await
    }

    async fn list_chains(&self) -> OceResult<ChainListResult> {
        self.gc.list_chains().await
    }

    async fn gc_status(&self) -> OceResult<GcStatus> {
        Ok(self.gc.status())
    }

    async fn monitoring_stats(&self, window_hours: i64) -> OceResult<MonitoringStats> {
        self.reports.stats(window_hours).await
    }

    async fn api_calls_report(&self, window_hours: i64, bucket: &str) -> OceResult<ApiCallsReport> {
        self.reports.api_calls(window_hours, bucket).await
    }

    async fn retrieval_report(
        &self,
        window_hours: i64,
        bucket: &str,
    ) -> OceResult<RetrievalReport> {
        self.reports.retrieval(window_hours, bucket).await
    }

    async fn slow_queries(
        &self,
        window_hours: i64,
        limit: i64,
    ) -> OceResult<Vec<RetrievalQueryDetail>> {
        self.reports.slow_queries(window_hours, limit).await
    }

    async fn empty_queries(
        &self,
        window_hours: i64,
        limit: i64,
    ) -> OceResult<Vec<RetrievalQueryDetail>> {
        self.reports.empty_queries(window_hours, limit).await
    }

    async fn tokens_report(&self, window_hours: i64, bucket: &str) -> OceResult<TokensReport> {
        self.reports.tokens(window_hours, bucket).await
    }

    async fn index_inventory(&self) -> OceResult<IndexInventoryReport> {
        self.reports.index_inventory().await
    }

    async fn resources_report(
        &self,
        window_hours: i64,
        bucket: &str,
    ) -> OceResult<ResourcesReport> {
        self.reports.resources(window_hours, bucket).await
    }

    /// 表空间由 reader 给出；数据目录文件与向量库统计在这里补齐（统计失败一律降级，不让报表报错）。
    async fn storage_report(&self) -> OceResult<StorageReport> {
        let mut report = self.reports.storage().await?;
        if let Some(root) = &self.data_dir
            && let Some((files, total)) = scan_data_dir(root)
        {
            report.data_dir = Some(root.to_string_lossy().into_owned());
            report.data_files = files;
            report.data_dir_total_bytes = total;
        }
        let mut vector = match self.vector_index.stats().await {
            Ok(stat) => stat,
            Err(e) => VectorStoreStat {
                mode: "unavailable".to_owned(),
                error: Some(e.to_string().chars().take(200).collect()),
                ..Default::default()
            },
        };
        if vector.file_bytes == 0
            && let Some(file) = &self.vector_file
        {
            vector.file_bytes = entry_size_bytes(file);
        }
        report.vector = Some(vector);
        Ok(report)
    }

    async fn symbol_backfill_status(&self) -> OceResult<SymbolBackfillStatus> {
        Ok(self.symbol_backfill.refresh_status().await)
    }

    async fn trigger_symbol_backfill(&self, force: bool) -> OceResult<SymbolBackfillStatus> {
        self.symbol_backfill.trigger(force).await
    }

    fn ident_warmup_status(&self) -> Option<IdentWarmupStatus> {
        self.ident_warmup.as_ref().map(|w| w.status())
    }

    async fn retrieval_config(&self) -> OceResult<RetrievalConfigResult> {
        self.require_hot_config()?;
        Ok(self.runtime.snapshot())
    }

    async fn reconfigure_retrieval(
        &self,
        patch: Map<String, Value>,
    ) -> OceResult<RetrievalConfigResult> {
        self.require_hot_config()?;
        self.runtime.reconfigure(patch).await
    }
}
