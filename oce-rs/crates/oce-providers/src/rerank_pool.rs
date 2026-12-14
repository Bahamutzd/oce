//! 模型分组的重排渠道池（设计 §5.6）：实现 [`Reranker`]。
//!
//! - 组级参数（`top_n`、`min_score`、指令、缓存键里的模型名）整组一致，结果与渠道无关；
//! - 渠道 `max_batch_size` = 单请求最多文档数，超出则拆成多次并发请求，合并后统一取整、过滤 `min_score`、
//!   全序排序、截 `top_n`（Qwen3-Reranker 等逐文档打分，拆分不改变分数，结果与不拆分一致）；
//! - 池在组内切换渠道，全部失败才降级为融合顺序（降级结果不缓存）。

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures::future::BoxFuture;
use oce_core::SearchHit;
use oce_core::credentials::ChannelRuntimeStats;
use oce_core::metrics::MetricsSink;
use oce_core::ports::{RerankOutcome, Reranker};
use oce_core::{OceError, OceResult};
use reqwest::Client;

use crate::channel_observe::ChannelRuntimeReport;
use crate::channel_pool::{
    AttemptFailure, BatchWork, Channel, ChannelSet, ChannelSpec, DispatchMode, PoolPolicy,
    run_batches,
};
use crate::http::{Ticket, client_for_proxy};
use crate::rate_limiter::estimate_tokens;
use crate::rerank_cache::{RerankCache, cache_key, round_score};
use crate::rerank_input::{RerankInputConfig, documents_cost, rerank_documents};
use crate::reranker::{hits_from_cache, meta_tokens, parse_scores_strict, post_rerank, select_top};
use crate::usage::UsageReporter;

/// 重排渠道的调用参数。
#[derive(Debug, Clone)]
pub struct RerankChannelConfig {
    pub credential_id: i64,
    pub group_id: i64,
    pub name: String,
    pub priority: i64,
    /// 完整 URL，例如 `https://api.example.com/v1/rerank`。
    pub endpoint: String,
    pub api_key: String,
    /// 该平台上的模型名（组内各渠道可以不同）。
    pub model: String,
    pub timeout_seconds: f64,
    /// 单请求最多文档数；`None` = 不拆分。
    pub max_batch_size: Option<usize>,
    /// 同时在途请求数上限；`None` = 不限。
    pub max_concurrency: Option<usize>,
    pub rpm: Option<u64>,
    pub tpm: Option<u64>,
}

/// 重排分组的组级参数与渠道列表。
#[derive(Debug, Clone)]
pub struct RerankPoolConfig {
    /// 分组 model：决定缓存键与默认指令。
    pub model: String,
    pub top_n: usize,
    pub min_score: f64,
    /// 已按「环境变量 → 分组 model 默认值」解析好的指令。
    pub instruct: Option<String>,
    /// 发送文档的总字符预算（`chars` 输入模式用）。
    pub char_budget: usize,
    /// 送给重排模型的文档怎么裁剪（`RERANK_INPUT_*`，整组一致）。
    pub input: RerankInputConfig,
    pub score_precision: usize,
    pub cache_size: usize,
    pub cache_ttl_seconds: f64,
    pub channels: Vec<RerankChannelConfig>,
}

struct RerankChannelClient {
    client: Client,
    endpoint: String,
    api_key: String,
    model: String,
    max_batch_size: Option<usize>,
    usage: UsageReporter,
}

pub struct ChannelPoolReranker {
    config: RerankPoolConfig,
    set: ChannelSet,
    clients: Vec<RerankChannelClient>,
    cache: Option<RerankCache>,
    /// 缓存键里的输入裁剪标识（模式与参数），构造时算好。
    input_tag: String,
}

impl ChannelPoolReranker {
    pub fn new(
        mut config: RerankPoolConfig,
        metrics: Option<Arc<dyn MetricsSink>>,
    ) -> OceResult<Self> {
        if config.channels.is_empty() {
            return Err(OceError::infra("Rerank group has no channels"));
        }
        let mut channels = std::mem::take(&mut config.channels);
        channels.sort_by_key(|c| (c.priority, c.credential_id));
        let mut specs = Vec::with_capacity(channels.len());
        let mut clients = Vec::with_capacity(channels.len());
        for c in channels {
            specs.push(ChannelSpec {
                id: c.credential_id,
                name: c.name.clone(),
                kind: "rerank".to_owned(),
                group_id: c.group_id,
                priority: c.priority,
                // 重排只在检索时调用，按 priority 分层即可，不看用途。
                query_priority: None,
                in_query_path: true,
                in_index_path: true,
                max_concurrency: c.max_concurrency,
                rpm: c.rpm,
                tpm_bucket: c.tpm,
                embed_throttle: None,
                timeout: Duration::from_secs_f64(c.timeout_seconds.max(0.001)),
                max_batch_size: c.max_batch_size.filter(|v| *v > 0),
                max_batch_chars: None,
            });
            clients.push(RerankChannelClient {
                client: client_for_proxy(None)?,
                endpoint: c.endpoint,
                api_key: c.api_key,
                model: c.model,
                max_batch_size: c.max_batch_size.filter(|v| *v > 0),
                usage: UsageReporter::new(metrics.clone(), c.credential_id),
            });
        }
        let cache = RerankCache::new(config.cache_size, config.cache_ttl_seconds);
        let input_tag = config.input.cache_tag(config.char_budget);
        Ok(Self {
            config,
            set: ChannelSet::new(specs, PoolPolicy::default()),
            clients,
            cache,
            input_tag,
        })
    }

    /// 覆盖冷却 / 等待策略（测试用毫秒级值）。必须在首次使用前调用。
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn with_policy(mut self, policy: PoolPolicy) -> Self {
        self.set.set_policy(policy);
        self
    }

    /// 渠道数。
    pub fn channel_count(&self) -> usize {
        self.set.len()
    }

    /// 各渠道的运行时统计（按 priority、id 升序）。
    pub fn channel_stats(&self) -> Vec<ChannelRuntimeStats> {
        self.set.stats()
    }

    /// 各渠道的运行时统计 + 观测字段（重排请求都记为查询流量）。
    pub fn channel_runtime(&self) -> Vec<ChannelRuntimeReport> {
        self.set.runtime()
    }

    /// 按输入裁剪配置生成发送文本，返回 (文档文本, 对应的原始下标)；拆批之前整体裁剪，拆分不改变文本。
    fn slim_documents(&self, query: &str, hits: &[SearchHit]) -> (Vec<String>, Vec<usize>) {
        rerank_documents(query, hits, self.config.char_budget, &self.config.input)
    }
}

struct RerankWork<'a> {
    pool: &'a ChannelPoolReranker,
    query: &'a str,
    documents: &'a [String],
    tokens: Vec<u64>,
    query_tokens: u64,
    /// (发送列表下标, 原始分数)；所有成功请求合并，合并后才模拟远端截断与取整。
    scores: Mutex<Vec<(usize, f64)>>,
    /// 成功的子请求数。
    successes: AtomicUsize,
    /// 是否有子请求返回了比请求的 `top_n`（`min(top_n, 该请求文档数)`）更多的结果——
    /// 说明远端不按 top_n 截断，此时不能再模拟截断。
    over_returned: AtomicBool,
}

impl BatchWork for RerankWork<'_> {
    fn take_count(&self, channel: &Channel, queue: &VecDeque<usize>) -> usize {
        self.pool.clients[channel.index]
            .max_batch_size
            .map_or(queue.len(), |max| max.min(queue.len()))
    }

    fn item_tokens(&self, item: usize) -> u64 {
        self.tokens[item]
    }

    fn base_tokens(&self) -> u64 {
        self.query_tokens
    }

    fn send<'a>(
        &'a self,
        channel: &'a Channel,
        batch: &'a [usize],
        _ticket: Option<Ticket>,
    ) -> BoxFuture<'a, Result<u64, AttemptFailure>> {
        Box::pin(async move {
            let client = &self.pool.clients[channel.index];
            let docs: Vec<String> = batch.iter().map(|&i| self.documents[i].clone()).collect();
            // 每个子请求都要求返回自己的全部文档（不超过 top_n）：全局 top_n 必然是各子请求 top_n 的并集的子集。
            let payload = post_rerank(
                &client.client,
                &client.endpoint,
                &client.api_key,
                &client.model,
                channel.timeout,
                self.query,
                &docs,
                self.pool.config.top_n,
                self.pool.config.instruct.as_deref(),
            )
            .await?;
            let expected = self.pool.config.top_n.min(docs.len());
            let parsed = parse_scores_strict(&payload, docs.len(), expected).map_err(|e| {
                tracing::warn!(channel = %channel.name, "重排渠道响应不合规: {e}");
                AttemptFailure::Transient(e)
            })?;
            let tokens = meta_tokens(&payload);
            // rerank 无 prompt/completion 之分：总量记入 prompt，并按该渠道的 credential_id 记账。
            client.usage.report("rerank", &client.model, tokens, 0);
            if parsed.len() > expected {
                self.over_returned.store(true, Ordering::Relaxed);
            }
            self.successes.fetch_add(1, Ordering::Relaxed);
            let mut scores = self.scores.lock().unwrap_or_else(|p| p.into_inner());
            scores.extend(
                parsed
                    .into_iter()
                    .filter_map(|(local, score)| Some((*batch.get(local)?, score))),
            );
            Ok(tokens)
        })
    }
}

#[async_trait]
impl Reranker for ChannelPoolReranker {
    /// 全部渠道失败一律降级为检索原顺序的前 `top_n`，不向上抛错，也不缓存。
    async fn rerank(&self, query: &str, hits: Vec<SearchHit>) -> OceResult<Vec<SearchHit>> {
        self.run(query, hits).await.map(|outcome| outcome.hits)
    }

    /// 显式报告降级（全部渠道失败、没有可发送的文档、空输入）：降级结果与「重排分数恰好等于召回分数」
    /// 无法从分数上区分。
    async fn rerank_checked(&self, query: &str, hits: Vec<SearchHit>) -> OceResult<RerankOutcome> {
        self.run(query, hits).await
    }

    /// 按本组的输入裁剪规则算一遍发送文本的量（与 `run` 发送的文档相同，各子请求合计）。
    async fn input_cost(&self, query: &str, hits: &[SearchHit]) -> Option<(usize, usize)> {
        Some(documents_cost(&self.slim_documents(query, hits).0))
    }
}

impl ChannelPoolReranker {
    /// 重排一次；`scored = false` 表示没有拿到任何渠道的分数、原样返回了候选（降级）。
    async fn run(&self, query: &str, hits: Vec<SearchHit>) -> OceResult<RerankOutcome> {
        let passthrough = |hits: Vec<SearchHit>| RerankOutcome {
            hits,
            scored: false,
        };
        if hits.is_empty() {
            return Ok(passthrough(hits));
        }
        let config = &self.config;
        let top_n = config.top_n;
        let key = self.cache.as_ref().map(|_| {
            cache_key(
                query,
                &config.model,
                config.instruct.as_deref(),
                &self.input_tag,
                &hits,
            )
        });
        if let (Some(cache), Some(key)) = (&self.cache, &key) {
            if let Some(cached) = cache.get(key) {
                return Ok(RerankOutcome {
                    hits: hits_from_cache(hits, cached),
                    scored: true,
                });
            }
        }
        let (documents, keep) = self.slim_documents(query, &hits);
        if documents.is_empty() {
            return Ok(passthrough(hits.into_iter().take(top_n).collect()));
        }
        let work = RerankWork {
            pool: self,
            query,
            tokens: documents.iter().map(|d| estimate_tokens(d)).collect(),
            query_tokens: estimate_tokens(query),
            documents: &documents,
            scores: Mutex::new(Vec::new()),
            successes: AtomicUsize::new(0),
            over_returned: AtomicBool::new(false),
        };
        if let Err(error) = run_batches(
            &self.set,
            &work,
            documents.len(),
            DispatchMode::Retrieval,
            "rerank request",
        )
        .await
        {
            tracing::warn!("Rerank 渠道全部失败，沿用检索顺序: {error}");
            return Ok(passthrough(hits.into_iter().take(top_n).collect()));
        }
        // 单条模式下远端按【原始分数】只返回前 top_n 个，OCE 再取整、全序排序。拆分后每个子请求各返回自己的
        // 前 top_n，合并后候选可能多于 top_n；若直接取整排序，原始分数排在 top_n 之后、但取整后与第 top_n 名
        // 同分的文档会按路径挤进来，结果与不拆分不一致。所以先按原始分数降序（同分按发送下标升序）
        // 模拟一次远端截断，再走与单条模式完全相同的取整 / 过滤 / 全序 / 截断。
        // 只有一个子请求（未拆分）时完全沿用单条路径，不做任何截断；拆分且远端确实按 top_n 截断
        //（没有子请求返回超额结果）时才模拟截断。
        let split = work.successes.load(Ordering::Relaxed) > 1;
        let truncating = split && !work.over_returned.load(Ordering::Relaxed);
        let mut merged = work.scores.into_inner().unwrap_or_else(|p| p.into_inner());
        if truncating {
            merged.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
            merged.truncate(top_n.min(documents.len()));
        }
        let ranked: Vec<(usize, f64)> = merged
            .into_iter()
            .map(|(index, score)| (index, round_score(score, config.score_precision)))
            .filter(|&(index, score)| index < keep.len() && score >= config.min_score)
            .map(|(index, score)| (keep[index], score))
            .collect();
        let (output, survivors) = select_top(hits, ranked, top_n);
        if let (Some(cache), Some(key)) = (&self.cache, key) {
            cache.put(key, survivors);
        }
        Ok(RerankOutcome {
            hits: output,
            scored: true,
        })
    }
}
