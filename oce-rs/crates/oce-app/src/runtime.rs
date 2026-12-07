//! 检索栈装配与热改（对应 Python `application/factories/retrieval.py` 与
//! `application/commands/reconfigure.py::RetrievalReconfigurator`）。
//!
//! 并发模型：Python 靠 asyncio 单线程下的「dict 赋值即原子」换 handler；这里用 `ArcSwap`
//! 持有 `Arc<RetrievalStack>`，请求入口 `load_full()` 一次后全程使用同一份管线，
//! 热改换栈不影响在途请求；多个热改请求由 `apply_lock` 串行化，避免基于同一旧快照交错提交。

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use arc_swap::ArcSwap;
use oce_config::{Settings, apply_hot_patch, effective_snapshot};
use oce_core::credentials::CredentialResolver;
use oce_core::metrics::MetricsSink;
use oce_core::ports::{ChunkLookup, Embedder, LLMClient, SearchStore};
use oce_core::{OceError, OceResult};
use oce_db::DbPool;
use oce_intent::IntentResolver;
use oce_providers::{
    CredentialConfiguredEmbedder, CredentialConfiguredIntentProvider,
    CredentialConfiguredLLMClient, CredentialConfiguredReranker,
};
use oce_retrieval::{LLMReranker, QueryRewriter, RetrievalDeps, RetrievalPipeline};
use oce_store::SymbolSearchStore;
use oce_vector::{MilvusRestStore, VectorBackend};
use serde_json::{Map, Value, json};
use tokio::sync::Mutex;
use tracing::{info, warn};

use crate::api::{ReloadResult, RetrievalConfigResult};

/// 长生命周期、持有连接的昂贵依赖；热改时复用，绝不重建。
pub(crate) struct StackDeps {
    pub pool: DbPool,
    pub resolver: Arc<dyn CredentialResolver>,
    pub embedder: Arc<CredentialConfiguredEmbedder>,
    pub chunk_lookup: Arc<dyn ChunkLookup>,
    pub backend: VectorBackend,
    pub sink: Arc<dyn MetricsSink>,
    /// 启动时路径索引是否开启。关闭时没有任何路径向量在写，之后热开只会静默无效，必须拒绝。
    pub path_index_available: bool,
    /// RERANK 未单独配 key 时复用的 EMBED key。
    pub embedding_key: Option<String>,
}

/// 一次构造产出的检索栈（对应 Python `RetrievalStack`）。
pub(crate) struct RetrievalStack {
    pub pipeline: RetrievalPipeline,
    pub reranker: Arc<CredentialConfiguredReranker>,
    pub search: Arc<dyn SearchStore>,
    /// 本栈新建的 LLM 客户端，`reload_credentials` 据此刷新当前生效的集合。
    pub llm_clients: Vec<Arc<CredentialConfiguredLLMClient>>,
    pub intent_provider: Option<Arc<CredentialConfiguredIntentProvider>>,
}

pub(crate) fn new_reranker(
    settings: &Settings,
    deps: &StackDeps,
) -> Arc<CredentialConfiguredReranker> {
    Arc::new(CredentialConfiguredReranker::new(
        deps.resolver.clone(),
        settings.rerank.clone(),
        deps.embedding_key.clone(),
        Some(deps.sink.clone()),
    ))
}

/// 纯构造、无 I/O（凭据客户端惰性解析），可反复调用；失败不留半生效状态。
///
/// 注意（与 Python 一致）：reranker 不按 enabled 开关摘除，enabled 语义在
/// `CredentialConfiguredReranker` 内部；LLM 客户端按各自开关决定是否构造——
/// 它们的 `reload()` 会查库，不能无条件全构造。
pub(crate) fn build_stack(
    settings: &Settings,
    deps: &StackDeps,
    reranker: Arc<CredentialConfiguredReranker>,
    search: Arc<dyn SearchStore>,
) -> OceResult<RetrievalStack> {
    let retrieval = &settings.retrieval;
    let llm = &settings.llm;
    let metrics = Some(deps.sink.clone());

    let exact_store = Arc::new(SymbolSearchStore::new(
        deps.pool.clone(),
        retrieval.exact_max_scope_blobs,
        Duration::from_secs_f64(retrieval.exact_timeout_seconds.max(0.0)),
    ));

    let mut llm_clients = Vec::new();
    let llm_reranker = if llm.rerank_enabled {
        let client = Arc::new(CredentialConfiguredLLMClient::new(
            "llm_rerank",
            deps.resolver.clone(),
            llm.clone(),
            llm.model.clone(),
            metrics.clone(),
        ));
        llm_clients.push(client.clone());
        let client: Arc<dyn LLMClient> = client;
        Some(LLMReranker::new(
            client,
            llm.model.clone(),
            llm.max_candidates,
            llm.output_top_k,
            llm.snippet_chars,
        ))
    } else {
        None
    };

    let rewriter = if retrieval.query_rewrite_enabled {
        let client = Arc::new(CredentialConfiguredLLMClient::new(
            "query_rewrite",
            deps.resolver.clone(),
            llm.clone(),
            retrieval.query_rewrite_model.clone(),
            metrics.clone(),
        ));
        llm_clients.push(client.clone());
        let client: Arc<dyn LLMClient> = client;
        Some(QueryRewriter::new(
            client,
            retrieval.query_rewrite_model.clone(),
            retrieval.query_rewrite_num,
        ))
    } else {
        None
    };

    let mut intent_provider = None;
    let intent_resolver = if retrieval.intent_classification_enabled {
        // 是否存在 DB 凭据只能在首次请求时判定，不能因环境 key 为空就摘掉 provider。
        let provider = if retrieval.intent_provider_enabled {
            let provider = Arc::new(CredentialConfiguredIntentProvider::new(
                deps.resolver.clone(),
                retrieval.clone(),
                llm.clone(),
                metrics,
            ));
            intent_provider = Some(provider.clone());
            Some(provider as Arc<dyn oce_core::intent::IntentProvider>)
        } else {
            None
        };
        Some(IntentResolver::new(
            provider,
            retrieval.intent_provider_min_confidence,
        ))
    } else {
        None
    };

    let path_store = (retrieval.path_index_enabled && deps.path_index_available)
        .then(|| deps.backend.paths.clone());

    let pipeline_deps = RetrievalDeps {
        embedder: deps.embedder.clone() as Arc<dyn Embedder>,
        store: search.clone(),
        exact_store: Some(exact_store),
        path_store,
        chunk_lookup: Some(deps.chunk_lookup.clone()),
        reranker: reranker.clone(),
        llm_reranker,
        rewriter,
        intent_resolver,
    };
    Ok(RetrievalStack {
        pipeline: RetrievalPipeline::new(pipeline_deps, retrieval.clone(), llm.rerank_enabled),
        reranker,
        search,
        llm_clients,
        intent_provider,
    })
}

/// 检索栈的持有者：数据面每次请求取一份快照，运维面热改/重载凭据时替换。
pub(crate) struct RetrievalRuntime {
    deps: StackDeps,
    stack: ArcSwap<RetrievalStack>,
    /// 当前生效的配置快照；整体替换，旧管线继续持有旧快照里的值。
    live: ArcSwap<Settings>,
    /// 从 0 开始，每次成功热改 +1（评测 harness 据此做 read-after-write 校验）。
    generation: AtomicI64,
    apply_lock: Mutex<()>,
}

impl RetrievalRuntime {
    pub(crate) fn new(settings: Settings, deps: StackDeps) -> OceResult<Self> {
        let reranker = new_reranker(&settings, &deps);
        let stack = build_stack(&settings, &deps, reranker, deps.backend.search.clone())?;
        Ok(Self {
            deps,
            stack: ArcSwap::from_pointee(stack),
            live: ArcSwap::from_pointee(settings),
            generation: AtomicI64::new(0),
            apply_lock: Mutex::new(()),
        })
    }

    pub(crate) fn stack(&self) -> Arc<RetrievalStack> {
        self.stack.load_full()
    }

    pub(crate) fn snapshot(&self) -> RetrievalConfigResult {
        let live = self.live.load_full();
        RetrievalConfigResult {
            generation: self.generation.load(Ordering::SeqCst),
            effective: effective_snapshot(&live),
            reranker_reloaded: None,
        }
    }

    /// 重新解析全部 kind 的生效凭据并原子替换（对应 Python `_CredentialRuntime.reload`）。
    pub(crate) async fn reload_credentials(&self) -> OceResult<ReloadResult> {
        // 与热改串行：否则可能对刚被换下的旧栈调 reload、漏掉新栈。
        let _guard = self.apply_lock.lock().await;
        match self.deps.embedder.reload().await {
            Ok(()) => {}
            Err(OceError::ServiceNotReady(reason)) => {
                return Ok(ReloadResult {
                    reloaded: false,
                    pool_size: 0,
                    reason: Some(reason),
                });
            }
            Err(error) => return Err(error),
        }
        let stack = self.stack.load_full();
        stack.reranker.reload().await?;
        // LLM 客户端与意图判定源是旁路：单个刷新失败不回滚已生效的 embedder/reranker，只记日志。
        for client in &stack.llm_clients {
            if let Err(e) = client.reload().await {
                warn!("LLM client reload failed: {e}");
            }
        }
        if let Some(provider) = &stack.intent_provider
            && let Err(e) = provider.reload().await
        {
            warn!("intent provider reload failed: {e}");
        }
        Ok(ReloadResult {
            reloaded: true,
            pool_size: 1,
            reason: None,
        })
    }

    /// 热改一组 L0 检索参数：校验 → 重建管线 → 原子替换。全有或全无。
    pub(crate) async fn reconfigure(
        &self,
        patch: Map<String, Value>,
    ) -> OceResult<RetrievalConfigResult> {
        let _guard = self.apply_lock.lock().await;
        let live = self.live.load_full();

        // 校验相位（纯函数，零副作用）。
        let next = apply_hot_patch(&live, &patch).map_err(|e| OceError::Validation {
            message: e.message,
            code: e.code,
            details: e.details,
        })?;
        if next.retrieval.path_index_enabled && !self.deps.path_index_available {
            return Err(OceError::Validation {
                message: "cannot enable path_index_enabled at runtime: no path index client \
                          (service started with PATH_INDEX_ENABLED=false, so no path vectors \
                          are being written); restart with it enabled to benchmark path boost"
                    .to_owned(),
                code: "HOT_CONFIG_UNSUPPORTED".to_owned(),
                details: [("field".to_owned(), json!("path_index_enabled"))].into(),
            });
        }

        let current = self.stack.load_full();

        // rerank 的 top_n/min_score/enabled 被烤进 reranker 的委托里，必须重建并预热；
        // 唯一会失败的是解析凭据（查库），排在所有替换之前，失败则保持旧配置。
        let touches_rerank = patch
            .get("rerank")
            .and_then(Value::as_object)
            .is_some_and(|m| !m.is_empty())
            || patch
                .get("flags")
                .and_then(Value::as_object)
                .is_some_and(|m| m.contains_key("rerank_enabled"));
        let reranker = if touches_rerank {
            let reranker = new_reranker(&next, &self.deps);
            reranker.reload().await?;
            reranker
        } else {
            current.reranker.clone()
        };

        // hnsw_ef_search 在 Milvus REST 存储构造时固化，改它必须换一个新的搜索端点（无 I/O）。
        let search: Arc<dyn SearchStore> = if next.milvus.hnsw_ef_search
            != live.milvus.hnsw_ef_search
            && next.milvus.is_remote()
        {
            Arc::new(MilvusRestStore::new(&next.milvus)?)
        } else {
            current.search.clone()
        };

        let stack = build_stack(&next, &self.deps, reranker, search)?;

        let effective = effective_snapshot(&next);
        self.stack.store(Arc::new(stack));
        self.live.store(Arc::new(next));
        let generation = self.generation.fetch_add(1, Ordering::SeqCst) + 1;
        info!("retrieval reconfigured: generation={generation}");
        Ok(RetrievalConfigResult {
            generation,
            effective,
            reranker_reloaded: Some(touches_rerank),
        })
    }
}
