//! 检索栈装配与热改（对应 Python `application/factories/retrieval.py` 与
//! `application/commands/reconfigure.py::RetrievalReconfigurator`）。
//!
//! 并发模型：Python 靠 asyncio 单线程下的「dict 赋值即原子」换 handler；这里把检索栈、生效
//! Settings 与 generation 封成不可变的 `RuntimeSnapshot`，经一次 `ArcSwap` 发布与读取：
//! 请求入口 `load_full()` 一次后全程使用同一份快照，热改换栈不影响在途请求，
//! 读配置的接口也不会读到不属于同一代的 settings 与 generation；
//! 多个热改/凭据重载由 `apply_lock` 串行化，避免基于同一旧快照交错提交。

use std::ops::Deref;
use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwap;
use oce_config::{Settings, apply_hot_patch, effective_snapshot};
use oce_core::credentials::CredentialResolver;
use oce_core::metrics::MetricsSink;
use oce_core::ports::{ChunkLookup, Embedder, IdentSearchStore, LLMClient, SearchStore};
use oce_core::{OceError, OceResult};
use oce_db::DbPool;
use oce_intent::IntentResolver;
use oce_lexical::LexicalSearchStore;
use oce_providers::{
    ChannelRuntimeReport, CredentialConfiguredEmbedder, CredentialConfiguredIntentProvider,
    CredentialConfiguredLLMClient, CredentialConfiguredReranker, WarmTarget,
};
use oce_retrieval::{LLMReranker, QueryRewriter, RetrievalDeps, RetrievalPipeline};
use oce_store::SymbolSearchStore;
use oce_vector::{MilvusRestStore, VectorBackend};
use serde_json::{Map, Value, json};
use tokio::sync::Mutex;
use tracing::info;

use crate::api::{ReloadResult, RetrievalConfigResult};
use crate::warmup::WarmSource;

/// 长生命周期、持有连接的昂贵依赖；热改时复用，绝不重建。
pub(crate) struct StackDeps {
    pub pool: DbPool,
    pub resolver: Arc<dyn CredentialResolver>,
    pub embedder: Arc<CredentialConfiguredEmbedder>,
    /// 注入的嵌入器（基准/测试用）；`Some` 时检索管线用它代替 `embedder`，凭据重载不影响它。
    pub embedder_override: Option<Arc<dyn Embedder>>,
    pub chunk_lookup: Arc<dyn ChunkLookup>,
    /// 词面召回（BM25）：由 chunk 表惰性重建的内存索引，跨热改复用。
    pub lexical_store: Arc<dyn LexicalSearchStore>,
    /// 标识符出现位置召回：由 trigram 签名表驱动，跨热改复用（同步状态在其中）。
    pub ident_store: Arc<dyn IdentSearchStore>,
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

    let exact_store = SymbolSearchStore::new(
        deps.pool.clone(),
        retrieval.exact_max_scope_blobs,
        Duration::from_secs_f64(retrieval.exact_timeout_seconds.max(0.0)),
    );
    // 管线在 `exact_timeout_seconds > 0`（配置校验保证）时自己计时并把超时记为 TimedOut；存储层再用同一期限
    // 计时的话，内层先到期会把超时转成空的成功结果、观测里记成正常完成。所以这时超时只由管线一层负责。
    let exact_store = Arc::new(if retrieval.exact_timeout_seconds > 0.0 {
        exact_store.with_timeout(None)
    } else {
        exact_store
    });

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
        Some(
            QueryRewriter::new(
                client,
                retrieval.query_rewrite_model.clone(),
                retrieval.query_rewrite_num,
            )
            .with_translate_only(retrieval.query_rewrite_mode == "translate"),
        )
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
        embedder: deps
            .embedder_override
            .clone()
            .unwrap_or_else(|| deps.embedder.clone() as Arc<dyn Embedder>),
        store: search.clone(),
        exact_store: Some(exact_store),
        path_store,
        lexical_store: Some(deps.lexical_store.clone()),
        ident_store: Some(deps.ident_store.clone()),
        chunk_lookup: Some(deps.chunk_lookup.clone()),
        reranker: reranker.clone(),
        llm_reranker,
        rewriter,
        intent_resolver,
    };
    Ok(RetrievalStack {
        pipeline: RetrievalPipeline::new(pipeline_deps, retrieval.clone(), llm.rerank_enabled)
            .with_rerank_min_keep(settings.rerank.min_keep)
            .with_rerank_score_precision(settings.rerank.score_precision)
            .with_rerank_split_targets(settings.rerank.split_targets)
            .with_rerank_split_reserve(settings.rerank.split_reserve),
        reranker,
        search,
        llm_clients,
        intent_provider,
    })
}

/// 一代不可变的运行时状态：检索栈 + 生效配置 + 代际号，三者永远同代发布。
pub(crate) struct RuntimeSnapshot {
    stack: RetrievalStack,
    /// 当前生效的配置；旧管线继续持有旧快照里的值。
    settings: Settings,
    /// 从 0 开始，每次成功热改 +1（评测 harness 据此做 read-after-write 校验）。
    generation: i64,
}

impl Deref for RuntimeSnapshot {
    type Target = RetrievalStack;

    fn deref(&self) -> &RetrievalStack {
        &self.stack
    }
}

impl RuntimeSnapshot {
    fn config_result(&self, reranker_reloaded: Option<bool>) -> RetrievalConfigResult {
        RetrievalConfigResult {
            generation: self.generation,
            effective: effective_snapshot(&self.settings),
            reranker_reloaded,
        }
    }
}

/// 检索栈的持有者：数据面每次请求取一份快照，运维面热改/重载凭据时替换。
pub(crate) struct RetrievalRuntime {
    deps: StackDeps,
    state: ArcSwap<RuntimeSnapshot>,
    apply_lock: Mutex<()>,
}

impl RetrievalRuntime {
    pub(crate) fn new(settings: Settings, deps: StackDeps) -> OceResult<Self> {
        let reranker = new_reranker(&settings, &deps);
        let stack = build_stack(&settings, &deps, reranker, deps.backend.search.clone())?;
        Ok(Self {
            deps,
            state: ArcSwap::from_pointee(RuntimeSnapshot {
                stack,
                settings,
                generation: 0,
            }),
            apply_lock: Mutex::new(()),
        })
    }

    /// 当前快照；可直接当 `RetrievalStack` 用（`Deref`）。
    pub(crate) fn stack(&self) -> Arc<RuntimeSnapshot> {
        self.state.load_full()
    }

    pub(crate) fn snapshot(&self) -> RetrievalConfigResult {
        self.state.load().config_result(None)
    }

    /// 各渠道运行时统计与观测字段（`GET /admin/model-groups/runtime`）：嵌入池 + 当前快照里的重排池；
    /// 单条凭据模式下两者都返回空。
    pub(crate) fn channel_runtime(&self) -> Vec<ChannelRuntimeReport> {
        let mut reports = self.deps.embedder.channel_runtime();
        reports.extend(self.state.load().reranker.channel_runtime());
        reports
    }

    /// 重新解析全部 kind 的生效凭据并原子替换（对应 Python `_CredentialRuntime.reload`）。
    ///
    /// 两阶段：先为 embedder、reranker、LLM 客户端、意图判定源全部构造替换委托（只解析凭据、
    /// 不改运行状态），全部成功后再一起激活；任一准备失败则现有运行状态保持不变。
    pub(crate) async fn reload_credentials(&self) -> OceResult<ReloadResult> {
        // 与热改串行：否则可能对刚被换下的旧栈调 reload、漏掉新栈。
        let _guard = self.apply_lock.lock().await;
        let embedder = match self.deps.embedder.prepare_reload().await {
            Ok(prepared) => prepared,
            Err(OceError::ServiceNotReady(reason)) => {
                return Ok(ReloadResult {
                    reloaded: false,
                    pool_size: 0,
                    reason: Some(reason),
                });
            }
            Err(error) => return Err(error),
        };
        let snapshot = self.state.load_full();
        let reranker = snapshot.reranker.prepare_reload().await?;
        let mut llm_clients = Vec::with_capacity(snapshot.llm_clients.len());
        for client in &snapshot.llm_clients {
            llm_clients.push(client.prepare_reload().await?);
        }
        let intent = match &snapshot.intent_provider {
            Some(provider) => Some(provider.prepare_reload().await?),
            None => None,
        };

        // 激活阶段无 I/O、不会失败。
        self.deps.embedder.activate(embedder);
        snapshot.reranker.activate(reranker);
        for (client, prepared) in snapshot.llm_clients.iter().zip(llm_clients) {
            client.activate(prepared);
        }
        if let (Some(provider), Some(prepared)) = (&snapshot.intent_provider, intent) {
            provider.activate(prepared);
        }
        // 激活之后再读：分组模式 = 嵌入渠道数，单条凭据模式 = 1。
        Ok(ReloadResult {
            reloaded: true,
            pool_size: i64::try_from(self.deps.embedder.pool_size()).unwrap_or(i64::MAX),
            reason: None,
        })
    }

    /// 热改一组 L0 检索参数：校验 → 重建管线 → 原子替换。全有或全无。
    pub(crate) async fn reconfigure(
        &self,
        patch: Map<String, Value>,
    ) -> OceResult<RetrievalConfigResult> {
        let _guard = self.apply_lock.lock().await;
        let current = self.state.load_full();
        let live = &current.settings;

        // 校验相位（纯函数，零副作用）。
        let next = apply_hot_patch(live, &patch).map_err(|e| OceError::Validation {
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

        // 栈、配置、代际号一次发布；apply_lock 保证 generation 单调递增且不会丢更新。
        let snapshot = Arc::new(RuntimeSnapshot {
            stack,
            settings: next,
            generation: current.generation + 1,
        });
        let result = snapshot.config_result(Some(touches_rerank));
        info!("retrieval reconfigured: generation={}", result.generation);
        self.state.store(snapshot);
        Ok(result)
    }
}

/// 连接预热目标（`OCE_MODEL_WARMUP`）：查询嵌入（注入了嵌入器时跳过，检索不走它）+ 当前快照里的重排器。
#[async_trait::async_trait]
impl WarmSource for RetrievalRuntime {
    async fn warm_targets(&self) -> Vec<WarmTarget> {
        let mut targets = Vec::new();
        if self.deps.embedder_override.is_none() {
            targets.extend(self.deps.embedder.warm_targets().await);
        }
        let reranker = self.state.load().reranker.clone();
        targets.extend(reranker.warm_targets().await);
        targets
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex as StdMutex;
    use std::sync::atomic::{AtomicBool, Ordering};

    use async_trait::async_trait;
    use axum::extract::State;
    use axum::routing::post;
    use axum::{Json, Router};
    use oce_core::credentials::ActiveCredential;
    use oce_core::metrics::NoopMetricsSink;
    use oce_db::connect_and_migrate;
    use oce_lexical::SqlLexicalSearchStore;
    use oce_store::{SqlChunkLookup, SqlIdentSearchStore};
    use oce_vector::open_vector_backend;

    use super::*;

    const DIM: usize = 4;

    /// 可控的凭据来源：embed 凭据可动态设置，rerank 解析可注入失败。
    #[derive(Default)]
    struct TestResolver {
        embed: StdMutex<Option<ActiveCredential>>,
        fail_rerank: AtomicBool,
    }

    #[async_trait]
    impl CredentialResolver for TestResolver {
        async fn resolve_active(
            &self,
            kind: &str,
            _required: bool,
        ) -> OceResult<Option<ActiveCredential>> {
            match kind {
                "embed" => Ok(self.embed.lock().unwrap().clone()),
                "rerank" if self.fail_rerank.load(Ordering::SeqCst) => {
                    Err(OceError::infra("rerank credential lookup failed"))
                }
                _ => Ok(None),
            }
        }
    }

    fn embed_cred(id: i64, base: &str) -> ActiveCredential {
        ActiveCredential {
            id,
            kind: "embed".into(),
            provider: None,
            api_key: format!("key-{id}"),
            endpoint: Some(format!("{base}/v1/embeddings")),
            model: None,
            timeout_seconds: 5,
            dimensions: Some(DIM as i64),
            max_batch_size: None,
            max_batch_chars: None,
            max_input_chars: None,
            input_overlap_chars: None,
            top_n: None,
            min_score: None,
            tpm_limit: None,
            max_candidates: None,
            output_top_k: None,
            snippet_chars: None,
            num_rewrites: None,
            ..Default::default()
        }
    }

    /// 记录每次嵌入请求的 Authorization 头。
    async fn spawn_embed_server() -> (Arc<StdMutex<Vec<String>>>, String) {
        let auths = Arc::new(StdMutex::new(Vec::new()));
        let app = Router::new()
            .route(
                "/v1/embeddings",
                post(
                    |State(auths): State<Arc<StdMutex<Vec<String>>>>,
                     headers: axum::http::HeaderMap,
                     Json(body): Json<Value>| async move {
                        auths
                            .lock()
                            .unwrap()
                            .push(headers["authorization"].to_str().unwrap().to_owned());
                        let n = body["input"].as_array().unwrap().len();
                        let data: Vec<Value> = (0..n)
                            .map(|i| json!({"index": i, "embedding": vec![0.5; DIM]}))
                            .collect();
                        Json(json!({"data": data, "usage": {"total_tokens": 1}}))
                    },
                ),
            )
            .with_state(auths.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (auths, format!("http://{addr}"))
    }

    struct Fixture {
        _dir: tempfile::TempDir,
        resolver: Arc<TestResolver>,
        runtime: Arc<RetrievalRuntime>,
        auths: Arc<StdMutex<Vec<String>>>,
        base: String,
    }

    async fn fixture() -> Fixture {
        let dir = tempfile::tempdir().unwrap();
        let (auths, base) = spawn_embed_server().await;
        let mut settings = Settings::defaults();
        settings.database.url = format!(
            "sqlite+aiosqlite:///{}",
            dir.path().join("oce.db").display()
        );
        settings.milvus.endpoint = dir
            .path()
            .join("oce_vectors.db")
            .to_string_lossy()
            .into_owned();
        settings.milvus.dense_dim = DIM;
        settings.embedding.dimensions = DIM;
        settings.embedding.endpoint = format!("{base}/v1/embeddings");
        settings.embedding.api_key = Some("env-key".into());
        settings.retrieval.intent_provider_enabled = false;
        // 初始值取 1，使 effective 里的该字段与 generation 存在可校验的对应关系。
        settings.retrieval.query_max_queries = 1;
        settings.validate().unwrap();

        let pool = connect_and_migrate(&settings.database.url, 2, 0)
            .await
            .unwrap();
        let backend = open_vector_backend(&settings.milvus, settings.memory.vector_quant_paths)
            .await
            .unwrap();
        let resolver = Arc::new(TestResolver::default());
        let sink: Arc<dyn MetricsSink> = Arc::new(NoopMetricsSink);
        let resolver_dyn: Arc<dyn CredentialResolver> = resolver.clone();
        let embedder = Arc::new(CredentialConfiguredEmbedder::new(
            resolver_dyn.clone(),
            settings.embedding.clone(),
            DIM,
            Some(sink.clone()),
        ));
        let runtime = Arc::new(
            RetrievalRuntime::new(
                settings.clone(),
                StackDeps {
                    pool: pool.clone(),
                    resolver: resolver_dyn,
                    embedder,
                    embedder_override: None,
                    chunk_lookup: Arc::new(SqlChunkLookup::new(pool.clone())),
                    lexical_store: Arc::new(SqlLexicalSearchStore::new(pool.clone())),
                    ident_store: Arc::new(SqlIdentSearchStore::new(pool)),
                    backend,
                    sink,
                    path_index_available: true,
                    embedding_key: settings.embedding.api_key.clone(),
                },
            )
            .unwrap(),
        );
        Fixture {
            _dir: dir,
            resolver,
            runtime,
            auths,
            base,
        }
    }

    fn last_auth(f: &Fixture) -> String {
        f.auths.lock().unwrap().last().cloned().unwrap()
    }

    #[tokio::test]
    async fn failed_prepare_leaves_running_state_untouched() {
        let f = fixture().await;
        let embedder = f.runtime.deps.embedder.clone();
        embedder.embed_query("warm").await.unwrap();
        assert_eq!(last_auth(&f), "Bearer env-key");

        // embedder 准备会成功，但 reranker 准备失败：embedder 不得被提前换成新凭据。
        *f.resolver.embed.lock().unwrap() = Some(embed_cred(5, &f.base));
        f.resolver.fail_rerank.store(true, Ordering::SeqCst);
        assert!(f.runtime.reload_credentials().await.is_err());
        embedder.embed_query("after-failed").await.unwrap();
        assert_eq!(last_auth(&f), "Bearer env-key");

        // 故障恢复后整体一起生效。
        f.resolver.fail_rerank.store(false, Ordering::SeqCst);
        let reloaded = f.runtime.reload_credentials().await.unwrap();
        assert!(reloaded.reloaded, "{reloaded:?}");
        embedder.embed_query("after-ok").await.unwrap();
        assert_eq!(last_auth(&f), "Bearer key-5");
    }

    #[tokio::test]
    async fn config_reads_never_tear_between_settings_and_generation() {
        let f = fixture().await;
        let reader = {
            let runtime = f.runtime.clone();
            tokio::spawn(async move {
                loop {
                    let got = runtime.snapshot();
                    // 第 g 代的 query_max_queries 恒为 (g % 8) + 1。
                    let value = got.effective["retrieval"]["query_max_queries"]
                        .as_i64()
                        .unwrap();
                    assert_eq!(value, got.generation % 8 + 1, "配置与 generation 撕裂");
                    // stack() 与 snapshot() 取自同一份发布，同样自洽。
                    let _ = runtime.stack();
                    if got.generation >= 60 {
                        return got.generation;
                    }
                    tokio::task::yield_now().await;
                }
            })
        };
        for generation in 1..=60i64 {
            let patch = json!({"retrieval": {"query_max_queries": generation % 8 + 1}});
            let result = f
                .runtime
                .reconfigure(patch.as_object().cloned().unwrap())
                .await
                .unwrap();
            assert_eq!(result.generation, generation);
        }
        assert_eq!(reader.await.unwrap(), 60);
    }
}
