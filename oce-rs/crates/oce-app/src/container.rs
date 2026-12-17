//! 装配根（对应 Python `application/container.py`）。
//!
//! `Container::build` 需要的配置：
//! - `database.url`（SQLite 或 PostgreSQL，自动迁移）、`database.pool_size` / `max_overflow`；
//! - `milvus.*`（`endpoint` 以 `http(s)://` 开头走 Milvus REST，否则当作本地文件路径走嵌入式向量库）；
//! - `embedding.*`（无 DB 凭据时作为回落；`dimensions` 必须等于 `milvus.dense_dim`）；
//! - `worker.enabled=true` 时需要可连接的 Redis（`redis.url` / `redis.queue_name`），否则走同步嵌入；
//! - `monitoring.enabled` 控制 sink / 资源采样 / 清理任务是否装配；
//! - `memory.*`（`OCE_VECTOR_QUANT_PATHS`、`OCE_SQLITE_IDLE_RELEASE_SECS`）在打开存储之前显式下发给向量库与
//!   `oce_alloc`（进程级的 SQLite 空闲释放节奏），不经进程环境；
//! - `network.*`（`OCE_HTTP_CONNECT_TIMEOUT_SECONDS` 等）在构造任何模型 client 之前显式下发给 `oce_providers::configure_http`；
//!   `OCE_MODEL_WARMUP` 打开时 `start()` 拉起模型连接预热（见 `warmup`）；
//! - `gc.*`（`GC_AUTO_INTERVAL_HOURS`、`GC_TTL_DAYS` 等）：自动清理默认开启，`start()` 拉起（见 `gc`）。
//! - `maintenance.*`：`start()` 拉起标识符数据预热与签名跟随（`OCE_IDENT_WARMUP` / `OCE_IDENT_FOLLOW_SECS`，
//!   见 `ident_warmup`），预热结束后检查符号提取规则版本，不同则后台回填存量符号（`OCE_SYMBOL_BACKFILL`，
//!   见 `symbol_backfill`）。都不阻塞监听。

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use oce_chunk::build_chunker;
use oce_config::Settings;
use oce_core::credentials::{CredentialAdminStore, CredentialResolver, ModelGroupAdminStore};
use oce_core::metrics::{MetricsSink, NoopMetricsSink};
use oce_core::ports::{ChunkLookup, Embedder, Queue, UnitOfWorkFactory};
use oce_core::reports::{MetricsWriter, ReportsReader};
use oce_core::{OceError, OceResult};
use oce_credentials::SqlCredentialStore;
use oce_db::{DbPool, DbTarget, connect_and_migrate, parse_db_url};
use oce_lexical::SqlLexicalSearchStore;
use oce_metrics::{
    MetricsSinkService, MonitoringCleaner, ResourceSampler, SqlMetricsWriter, SqlReportsReader,
};
use oce_providers::{CredentialConfiguredEmbedder, HttpOptions, configure_http};
use oce_queue::RedisQueue;
use oce_store::{SqlChunkLookup, SqlIdentSearchStore, SqlUnitOfWorkFactory};
use oce_vector::{ContentOptions, EmbeddedVectorStore, open_vector_backend_with};
use tracing::{info, warn};

use crate::admin::{AdminDeps, AdminService, HotConfigGate};
use crate::api::{AdminApi, RetrievalApi};
use crate::gc::{AutoGc, ChainUsageRecorder, IndexGc};
use crate::ident_warmup::IdentWarmup;
use crate::indexing::IndexingService;
use crate::model_groups::EmbedDefaults;
use crate::retrieval_service::{RetrievalService, RetrievalServiceDeps};
use crate::runtime::{RetrievalRuntime, StackDeps};
use crate::symbol_backfill::SymbolBackfill;
use crate::warmup::{ModelWarmup, WarmSource};
use crate::worker::EmbedWorker;

/// 装配选项；默认值即生产行为。
#[derive(Default)]
pub struct BuildOptions {
    /// 显式注入队列（测试用进程内队列）。`None` 时按 `worker.enabled` 决定是否连接 Redis。
    pub queue: Option<Arc<dyn Queue>>,
    /// 热改闸门；默认读 `OCE_BENCH_HOT_CONFIG` 环境变量。
    pub hot_config: HotConfigGate,
    /// 注入嵌入器（性能基准用进程内确定性实现）；`None` 时用凭据驱动的 HTTP 嵌入器。
    pub embedder: Option<Arc<dyn Embedder>>,
    /// 注入指标 sink（基准据此收集检索审计）；`Some` 时视为开启检索审计，监控后台任务仍按
    /// `monitoring.enabled` 装配。`None` 保持原行为。
    pub metrics_sink: Option<Arc<dyn MetricsSink>>,
}

/// 向量库 VACUUM 等启动时符号回填这一轮跑完的上限：超过就不再等（两者写的是不同的库文件，只是错开 IO）。
const VACUUM_GATE_MAX_WAIT: Duration = Duration::from_secs(30 * 60);
/// 停机时等检索的链使用记录写完的上限。
const CHAIN_USAGE_DRAIN_WAIT: Duration = Duration::from_secs(3);

/// 需要随进程启停的后台部件（私有：HTTP 层只通过 `start/shutdown` 管理）。
struct Lifecycle {
    pool: DbPool,
    worker: Option<Arc<EmbedWorker>>,
    sink: Option<Arc<MetricsSinkService>>,
    sampler: Option<Arc<ResourceSampler>>,
    cleaner: Option<Arc<MonitoringCleaner>>,
    warmup: Option<ModelWarmup>,
    auto_gc: Option<AutoGc>,
    /// 标识符数据预热与签名跟随（标识符通道关闭时为 `None`）。
    ident_warmup: Option<Arc<IdentWarmup>>,
    symbol_backfill: Arc<SymbolBackfill>,
    /// 启动时是否自动检查并回填（`OCE_SYMBOL_BACKFILL`）。
    auto_symbol_backfill: bool,
    /// 嵌入式向量库（正文去重的后台迁移与 VACUUM 由 `start` / `shutdown` 拉起与收尾）；Milvus 时为 `None`。
    vectors: Option<Arc<EmbeddedVectorStore>>,
    /// 检索的链使用记录：停机时在连接池关闭之前排空在途写入。
    chain_usage: Arc<ChainUsageRecorder>,
}

/// 进程级容器：HTTP 层从这里取门面与监控 sink。
pub struct Container {
    pub settings: Settings,
    pub retrieval: Arc<dyn RetrievalApi>,
    pub admin: Arc<dyn AdminApi>,
    /// API 调用指标中间件写这里（监控关闭时是 Noop）。
    pub metrics: Arc<dyn MetricsSink>,
    lifecycle: Option<Lifecycle>,
}

impl Container {
    /// 连接数据库并迁移、打开向量库、装配全部服务。`data_dir` 只在个人模式下提供（资源采样、存储报表用）。
    pub async fn build(settings: Settings, data_dir: Option<PathBuf>) -> OceResult<Self> {
        Self::build_with(settings, data_dir, BuildOptions::default()).await
    }

    pub async fn build_with(
        settings: Settings,
        data_dir: Option<PathBuf>,
        options: BuildOptions,
    ) -> OceResult<Self> {
        settings.validate().map_err(OceError::infra)?;
        let monitoring = &settings.monitoring;

        // 内存开关的有效值（可能来自个人模式 `.env` / `--env-file`）显式交给各存储，不经进程环境：
        // SQLite 空闲释放节奏是进程级的（元数据库与向量库共用），必须在打开存储之前设定。
        oce_alloc::set_sqlite_idle_release(settings.memory.sqlite_idle_release());
        // 模型 client 的连接参数同样是进程级的：凭据委托惰性构造 client，必须在此之前设定。
        configure_http(HttpOptions::from_settings(&settings.network));
        let pool = connect_and_migrate(
            &settings.database.url,
            settings.database.pool_size,
            settings.database.max_overflow,
        )
        .await?;
        // 元数据库是 SQLite 文件时，嵌入式向量库不再重复保存 chunk 正文，命中后从它的 chunks 表回读。
        let meta_db = match parse_db_url(&settings.database.url)? {
            DbTarget::Sqlite(path) => path,
            DbTarget::Postgres(_) => None,
        };
        let backend = open_vector_backend_with(
            &settings.milvus,
            settings.memory.vector_quant_paths,
            ContentOptions {
                meta_db,
                dedup: settings.memory.vector_dedup_content,
                vacuum: settings.memory.vector_vacuum_after_dedup,
                // 迁移由 `start()` 按启动顺序拉起；VACUUM 等向量写入静默一分钟（避开客户端重连后的首轮同步）。
                defer_start: true,
                vacuum_quiet: Duration::from_secs(60),
            },
        )
        .await?;

        // 监控 sink 先于其它部件构造：模型客户端与检索审计都要拿它作为上报落点。
        // 构造无副作用，后台落库任务在 `start()` 才拉起。
        let metrics_writer: Arc<dyn MetricsWriter> = Arc::new(SqlMetricsWriter::new(pool.clone()));
        let sink_service = monitoring
            .enabled
            .then(|| MetricsSinkService::new(metrics_writer.clone(), monitoring));
        let audit_forced = options.metrics_sink.is_some();
        let sink: Arc<dyn MetricsSink> = match (&options.metrics_sink, &sink_service) {
            (Some(injected), _) => injected.clone(),
            (None, Some(service)) => service.clone(),
            (None, None) => Arc::new(NoopMetricsSink),
        };
        let sampler = monitoring.enabled.then(|| {
            ResourceSampler::new(
                sink.clone(),
                monitoring.resource_sample_interval_seconds,
                data_dir.clone(),
            )
        });
        let cleaner = monitoring
            .enabled
            .then(|| MonitoringCleaner::from_settings(metrics_writer, monitoring));

        // 嵌入默认窗口 / 批预算注入存储层：分组窗口与渠道批预算的交叉约束在写事务里按「有效值」复验
        // （渠道或分组未显式设置时回落到这两个环境变量默认值，与运行时一致）。
        // 向量库维度同样注入：启用嵌入分组的写事务里复验分组维度与可用渠道，堵住「改维度」与「启用」并发。
        let credential_store = Arc::new(
            SqlCredentialStore::new(pool.clone())
                .with_embed_defaults(
                    i64::try_from(settings.embedding.max_input_chars).unwrap_or(i64::MAX),
                    i64::try_from(settings.embedding.max_batch_chars).unwrap_or(i64::MAX),
                )
                .with_dense_dim(i64::try_from(settings.milvus.dense_dim).unwrap_or(i64::MAX)),
        );
        let resolver: Arc<dyn CredentialResolver> = credential_store.clone();
        let credential_admin: Arc<dyn CredentialAdminStore> = credential_store.clone();
        let group_admin: Arc<dyn ModelGroupAdminStore> = credential_store;
        let uow_factory: Arc<dyn UnitOfWorkFactory> =
            Arc::new(SqlUnitOfWorkFactory::new(pool.clone()));
        let chunk_lookup: Arc<dyn ChunkLookup> = Arc::new(SqlChunkLookup::new(pool.clone()));
        // 标识符出现位置召回的 trigram 签名：在开始监听之前同步补齐（已索引的仓库首次全量构建，之后只比水位），
        // 与向量加载同一阶段；失败不挡启动，查询时会明确提示索引未就绪。残留条目的整理（整体重建）留到监听后。
        let ident_store = Arc::new(SqlIdentSearchStore::new(pool.clone()).with_ready_wait(
            Duration::from_secs_f64(settings.retrieval.ident_ready_wait_seconds.max(0.0)),
        ));
        if settings.retrieval.ident_enabled {
            let started = std::time::Instant::now();
            match ident_store.sync_before_listen().await {
                Ok(added) => tracing::info!(
                    added,
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    "标识符签名已就绪"
                ),
                Err(error) => tracing::warn!("标识符签名启动同步失败: {error}"),
            }
        }
        // 开始监听之后的后台维护：标识符数据预热 / 签名跟随、符号存量回填（见 `start()`）。
        let ident_warmup = settings.retrieval.ident_enabled.then(|| {
            IdentWarmup::new(
                ident_store.clone(),
                settings.maintenance.ident_warmup,
                settings.maintenance.ident_follow_secs,
            )
        });
        let auto_symbol_backfill = settings.maintenance.symbol_backfill;
        let symbol_backfill = SymbolBackfill::new(
            pool.clone(),
            settings
                .retrieval
                .ident_enabled
                .then(|| ident_store.clone()),
            settings.maintenance.symbol_backfill_batch,
            Duration::from_millis(settings.maintenance.symbol_backfill_pause_ms),
        );
        let embedder = Arc::new(CredentialConfiguredEmbedder::new(
            resolver.clone(),
            settings.embedding.clone(),
            settings.milvus.dense_dim,
            Some(sink.clone()),
        ));
        let path_index_available = settings.retrieval.path_index_enabled;
        let runtime = Arc::new(RetrievalRuntime::new(
            settings.clone(),
            StackDeps {
                pool: pool.clone(),
                resolver,
                embedder: embedder.clone(),
                embedder_override: options.embedder.clone(),
                chunk_lookup: chunk_lookup.clone(),
                lexical_store: Arc::new(SqlLexicalSearchStore::new(pool.clone())),
                ident_store: ident_store.clone(),
                backend: backend.clone(),
                sink: sink.clone(),
                path_index_available,
                embedding_key: settings.embedding.api_key.clone(),
            },
        )?);

        let indexing = Arc::new(
            IndexingService::new(
                uow_factory.clone(),
                build_chunker(&settings.chunking),
                options
                    .embedder
                    .clone()
                    .unwrap_or(embedder as Arc<dyn Embedder>),
                backend.index.clone(),
                path_index_available.then(|| backend.paths.clone()),
                settings.embedding.enabled,
            )
            // 路径索引关闭时不写路径向量，但删除 / 重分类 blob 时照样删它的路径向量（向量后端总是建好路径表 /
            // 路径集合）：关闭期间留下的残留会在重新开启后占路径召回的 top-k。
            .with_path_cleanup(backend.paths.clone())
            .with_embed_concurrency(settings.embedding.max_concurrency)
            .with_embed_batch_size(settings.embedding.chunk_batch_size)
            .with_vector_reuse(settings.embedding.reuse_vectors)
            .with_prefix_reuse(settings.embedding.reuse_across_prefix),
        );

        // 队列与 worker：个人模式（worker.enabled=false）不建队列，上传走同步嵌入。
        let queue: Option<Arc<dyn Queue>> = match options.queue {
            Some(queue) => Some(queue),
            None if settings.worker.enabled => Some(Arc::new(
                RedisQueue::connect(&settings.redis.url, &settings.redis.queue_name).await?,
            )),
            None => None,
        };
        let worker = queue.as_ref().map(|queue| {
            // 并发不超过 DB 连接池余量与嵌入并发上限。
            let capacity = usize::try_from(settings.database.pool_size.saturating_sub(1))
                .unwrap_or(1)
                .max(1);
            let concurrency = settings
                .worker
                .concurrency
                .min(capacity)
                .min(settings.embedding.max_concurrency)
                .max(1);
            if concurrency != settings.worker.concurrency {
                warn!(
                    "Worker concurrency reduced from {} to {concurrency} to match DB and embedding limits",
                    settings.worker.concurrency
                );
            }
            Arc::new(EmbedWorker::new(
                queue.clone(),
                indexing.clone(),
                concurrency,
                settings.worker.max_retries,
            ))
        });

        // 手动 GC、按链删除与自动清理共用一个实例：会删数据的清理同一时刻只有一个。
        // 检索的链使用记录与清理共用：还没写进库的使用，清理同样当作在用。
        let chain_usage = Arc::new(ChainUsageRecorder::new(uow_factory.clone()));
        let gc = Arc::new(IndexGc::new(
            indexing.clone(),
            queue.clone(),
            &settings.gc,
            Some(chain_usage.clone()),
        ));
        let auto_gc = AutoGc::new(gc.clone(), &settings.gc);

        // 预热任务只拿检索运行时的弱引用：容器释放后不会被它留在内存里。
        let warmup = settings.network.model_warmup.then(|| {
            ModelWarmup::new(
                Arc::downgrade(&runtime) as std::sync::Weak<dyn WarmSource>,
                Duration::from_secs(settings.network.model_warmup_idle_secs.max(1)),
            )
        });
        let reports: Arc<dyn ReportsReader> = Arc::new(SqlReportsReader::new(pool.clone()));
        let retrieval = RetrievalService::new(RetrievalServiceDeps {
            uow_factory,
            lookup: chunk_lookup.clone(),
            indexing: indexing.clone(),
            runtime: runtime.clone(),
            queue: queue.clone(),
            sink: sink.clone(),
            audit_enabled: audit_forced
                || (monitoring.enabled && monitoring.retrieval_audit_enabled),
            store_query_text: monitoring.store_query_text,
            sync_group_concurrency: settings.embedding.sync_group_concurrency,
            chain_usage: chain_usage.clone(),
        });
        let vector_file =
            (!settings.milvus.is_remote()).then(|| PathBuf::from(&settings.milvus.endpoint));
        let admin = AdminService::new(AdminDeps {
            credentials: credential_admin,
            groups: group_admin,
            dense_dim: i64::try_from(settings.milvus.dense_dim).unwrap_or(i64::MAX),
            embed_defaults: EmbedDefaults {
                max_input_chars: i64::try_from(settings.embedding.max_input_chars)
                    .unwrap_or(i64::MAX),
                input_overlap_chars: i64::try_from(settings.embedding.input_overlap_chars)
                    .unwrap_or(i64::MAX),
                max_batch_chars: i64::try_from(settings.embedding.max_batch_chars)
                    .unwrap_or(i64::MAX),
            },
            indexing,
            runtime,
            reports,
            vector_index: backend.index.clone(),
            queue,
            worker: worker.clone(),
            gc,
            data_dir,
            vector_file,
            hot_gate: options.hot_config,
            symbol_backfill: symbol_backfill.clone(),
            ident_warmup: ident_warmup.clone(),
        });

        info!(
            "container assembled (worker={}, monitoring={}, auto_gc={})",
            worker.is_some(),
            monitoring.enabled,
            auto_gc.is_some()
        );
        Ok(Self {
            settings,
            retrieval: Arc::new(retrieval),
            admin: Arc::new(admin),
            metrics: sink,
            lifecycle: Some(Lifecycle {
                pool,
                worker,
                sink: sink_service,
                sampler,
                cleaner,
                warmup,
                auto_gc,
                ident_warmup,
                symbol_backfill,
                auto_symbol_backfill,
                vectors: backend.embedded.clone(),
                chain_usage,
            }),
        })
    }

    /// 启动后台任务：worker（若启用）、监控 flush、资源采样、清理、模型连接预热（若启用）、索引自动清理（若启用）。
    pub async fn start(&self) -> OceResult<()> {
        let Some(life) = &self.lifecycle else {
            return Ok(());
        };
        // 向量库孤儿清理：必须在开始监听、worker 与自动 GC 等一切后台写入之前同步做完
        // （它绕过按 blob 的嵌入闸，只有此刻没有并发 ingest / 嵌入才安全）；没有清理条件时立即返回。
        if let Some(vectors) = &life.vectors {
            vectors.sweep_orphans_before_serving().await;
        }
        if let Some(sink) = &life.sink {
            sink.start();
        }
        if let Some(sampler) = &life.sampler {
            sampler.start();
        }
        if let Some(cleaner) = &life.cleaner {
            cleaner.start();
        }
        if let Some(worker) = &life.worker {
            worker.start().await?;
        }
        if let Some(warmup) = &life.warmup {
            // 后台异步：远端模型是否可达不是启动的前提。
            warmup.start();
        }
        if let Some(auto_gc) = &life.auto_gc {
            auto_gc.start();
        }
        if let Some(ident) = &life.ident_warmup {
            ident.start();
        }
        if life.auto_symbol_backfill {
            // 排在标识符预热之后（两者都大量读库），版本相同时只读一次进度。
            life.symbol_backfill
                .start_on_boot(life.ident_warmup.clone());
        }
        if let Some(vectors) = &life.vectors {
            // 向量库正文迁移：短批、只写向量库（元数据库只读），立即开始，与上面两项并行无写锁冲突。
            // 唯一长时间持锁的 VACUUM（向量库写锁，生产规模约一分钟）排在符号回填这一轮之后、
            // 再等向量写入静默一分钟；自动清理首轮在启动 `GC_AUTO_INITIAL_DELAY_SECONDS`（默认 600 秒）后，
            // 万一与 VACUUM 重叠，清理的元数据事务已先提交，只是删向量那一步排队等写闸。
            let backfill = life
                .auto_symbol_backfill
                .then(|| life.symbol_backfill.clone());
            vectors.start_content_migration(Some(Box::pin(async move {
                if let Some(backfill) = backfill {
                    let deadline = tokio::time::Instant::now() + VACUUM_GATE_MAX_WAIT;
                    while backfill.is_running() && tokio::time::Instant::now() < deadline {
                        tokio::time::sleep(Duration::from_secs(2)).await;
                    }
                }
            })));
        }
        Ok(())
    }

    /// 收到停机信号时立即调用（不等待、可重复调用）：通知后台维护任务停下——向量库正文迁移与 VACUUM 被中断、
    /// 自动清理与符号回填在当前一批之后退出、标识符跟随停止。之后 HTTP 层再排空在途请求：VACUUM 持写闸期间
    /// 等着写向量的上传请求，不必等整个 VACUUM 做完才能结束。真正的收尾在 [`Self::shutdown`]。
    pub fn begin_shutdown(&self) {
        let Some(life) = &self.lifecycle else {
            return;
        };
        if let Some(vectors) = &life.vectors {
            vectors.request_stop_content_migration();
        }
        if let Some(auto_gc) = &life.auto_gc {
            auto_gc.request_stop();
        }
        life.symbol_backfill.request_stop();
        if let Some(ident) = &life.ident_warmup {
            ident.request_stop();
        }
    }

    /// 优雅关闭：停维护任务与 worker、排空链使用记录、最后 flush 监控、关闭连接池。
    pub async fn shutdown(&self) {
        let Some(life) = &self.lifecycle else {
            return;
        };
        self.begin_shutdown();
        if let Some(warmup) = &life.warmup {
            warmup.shutdown().await;
        }
        // 向量库正文迁移在当前一批后退出、进行中的 VACUUM 被中断回滚（下次启动续做），赶在连接池关闭之前。
        if let Some(vectors) = &life.vectors {
            vectors.shutdown_content_migration().await;
        }
        // 先停清理：它的写事务要在连接池关闭之前收尾。
        if let Some(auto_gc) = &life.auto_gc {
            auto_gc.shutdown().await;
        }
        // 符号回填（写事务）与标识符预热 / 跟随同样在连接池关闭之前收尾。
        life.symbol_backfill.shutdown().await;
        if let Some(ident) = &life.ident_warmup {
            ident.shutdown().await;
        }
        if let Some(worker) = &life.worker {
            worker.stop().await;
        }
        if let Some(sampler) = &life.sampler {
            sampler.shutdown().await;
        }
        if let Some(cleaner) = &life.cleaner {
            cleaner.shutdown().await;
        }
        // 检索刚记下的链使用时间（后台写库）在连接池关闭之前写完。
        life.chain_usage.drain(CHAIN_USAGE_DRAIN_WAIT).await;
        if let Some(sink) = &life.sink {
            sink.shutdown().await;
        }
        life.pool.close().await;
        // 向量库文件的全部句柄（sqlx 池与回读连接）也要放掉，否则 Windows 下改名 / 删除向量库文件报「正被占用」。
        if let Some(vectors) = &life.vectors {
            vectors.close().await;
        }
    }

    /// 立即把监控缓冲落库（测试与运维排查用；监控关闭时无操作）。
    pub async fn flush_metrics(&self) {
        if let Some(sink) = self.lifecycle.as_ref().and_then(|l| l.sink.as_ref()) {
            sink.flush().await;
        }
    }

    /// 后台 worker（未启用时为 `None`）。
    pub fn worker(&self) -> Option<Arc<EmbedWorker>> {
        self.lifecycle.as_ref().and_then(|l| l.worker.clone())
    }

    /// 测试/占位用：监控 sink 为 Noop。
    pub fn noop_metrics() -> Arc<dyn MetricsSink> {
        Arc::new(NoopMetricsSink)
    }
}
