//! 检索管线编排（对应 Python `domain/services/retrieval.py::RetrievalPipeline`）。
//!
//! 流程：intent -> (路径分支 | rewrite -> clause split -> planner)
//!   -> dense 与 exact 并发召回 -> 加权 RRF 融合 -> 合并 exact -> API rerank（多目标问题按子问题）
//!   -> source priority -> LLM rerank -> promote -> confidence floor -> CoverageSelector。

use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures::StreamExt;
use futures::future::join_all;
use futures::stream::FuturesUnordered;
use oce_config::RetrievalSettings;
use oce_core::errors::{OceError, OceResult};
use oce_core::intent::QueryIntent;
use oce_core::ports::{
    ChunkLookup, Embedder, ExactSearchStore, IdentSearchStore, PathSearchStore, Reranker,
    SearchStore,
};
use oce_core::search::{IdentRecall, IdentTerm, ReserveGroup, SearchHit};
use oce_intent::{
    HeuristicQueryPlanner, IntentResolver, RetrievalStrategy, extract_ident_terms, extract_symbols,
    get_strategy, should_use_path_index, split_independent_clauses, split_target_queries_with,
};
use oce_lexical::LexicalSearchStore;
use tokio::sync::OnceCell;
use tracing::{debug, info, warn};

use crate::audit::RetrievalAudit;
use crate::llm::{LLMReranker, QueryRewriter};
use crate::ranking::{
    path_query_priority_factor, promote_symbol_endpoints, source_priority_factor,
};
use crate::segments::{ExactRun, RetrievalSegments, SegmentStats, TextCost};
use crate::selector::{CoverageSelector, HitKey, search_hit_key};

/// 路径索引每个查询变体的召回数。
const PATH_TOP_K: usize = 20;

/// 管线依赖；由 app 装配层构造。
pub struct RetrievalDeps {
    pub embedder: Arc<dyn Embedder>,
    pub store: Arc<dyn SearchStore>,
    pub exact_store: Option<Arc<dyn ExactSearchStore>>,
    pub path_store: Option<Arc<dyn PathSearchStore>>,
    /// 词面（BM25）召回；缺失或 `lexical_enabled=false` 时不启用。
    pub lexical_store: Option<Arc<dyn LexicalSearchStore>>,
    /// 标识符出现位置（grep 式）召回；缺失或 `ident_enabled=false` 时不启用。
    pub ident_store: Option<Arc<dyn IdentSearchStore>>,
    /// 路径召回回填首个 chunk 用；缺失时路径召回只对内容命中加权。
    pub chunk_lookup: Option<Arc<dyn ChunkLookup>>,
    pub reranker: Arc<dyn Reranker>,
    pub llm_reranker: Option<LLMReranker>,
    pub rewriter: Option<QueryRewriter>,
    pub intent_resolver: Option<IntentResolver>,
}

#[derive(Debug, Clone)]
pub struct SearchOutcome {
    pub hits: Vec<SearchHit>,
    pub audit: RetrievalAudit,
}

pub struct RetrievalPipeline {
    deps: RetrievalDeps,
    settings: RetrievalSettings,
    llm_rerank_enabled: bool,
    planner: HeuristicQueryPlanner,
    /// 精确召回与端点提升使用的标识符提取函数；默认 `oce_intent::extract_symbols`，测试可注入。
    symbol_extractor: fn(&str) -> Vec<String>,
    /// 出现位置通道的查询词提取函数；默认 `oce_intent::extract_ident_terms`，测试可注入。
    ident_extractor: fn(&str) -> Vec<IdentTerm>,
    /// API rerank 后至少保留的候选数（`RERANK_MIN_KEEP`）；0 = 不补足，与此前行为一致。
    rerank_min_keep: usize,
    /// rerank 分数取整的小数位数（`RERANK_SCORE_PRECISION`），默认 3。
    rerank_score_precision: usize,
    /// 多目标问题按子问题分别重排（`RERANK_SPLIT_TARGETS`），默认开启。
    rerank_split_targets: bool,
    /// 每个子问题保证进入最终结果的前几名（`RERANK_SPLIT_RESERVE`），默认 3；0 = 只合并分数、不保底。
    rerank_split_reserve: usize,
    /// 检索分段观测写到这里；默认是进程共享的 [`SegmentStats::global`]，管理接口从它读。
    segment_stats: Arc<SegmentStats>,
}

/// 请求内一个查询文本的嵌入结果。失败也留在单元里（`get_or_init` 而不是 `get_or_try_init`）：
/// 路径分支与内容分支等同一个单元时，第一路失败（可能已走完一遍渠道故障切换）后另一路直接拿到同一个错误，
/// 不再重新请求；重试与切换由渠道池负责。失败只在本次检索内共享，不进进程级缓存。
type EmbedCell = Arc<OnceCell<Result<Arc<Vec<f32>>, Arc<OceError>>>>;

/// 拆分重排的合并结果：原问题定顺序，子问题只决定「谁能进结果」。
struct SplitRerank {
    /// 排在前面的候选：原问题的幸存者，用原问题自己的分数与全序；原问题没有幸存者时是全部幸存者按最高分排。
    ranked: Vec<SearchHit>,
    /// 只在子问题里幸存的候选：彼此按各子问题里的最高分排，分数封顶到原问题最后一个幸存者的分数。
    extra: Vec<SearchHit>,
    /// 各候选在子问题（不含原问题）里的真实最高分：`extra` 判断置信度下限用它（封顶后的分数只用来维持
    /// 原问题定的顺序）；原问题的幸存者没过最终下限时，也按它判断能否改作只在子问题里幸存的候选。
    sub_scores: HashMap<HitKey, f64>,
    /// 封顶值：原问题最后一个幸存者的分数；原问题没有幸存者时为 `None`。
    cap: Option<f64>,
    /// 各查询的幸存者（第一个是原问题），用于每个子问题的保底。
    per_query: Vec<Vec<SearchHit>>,
}

/// 拆分重排的结果。
enum SplitOutcome {
    /// 全部子问题（含原问题）都已评分：按「原问题定顺序」合并。
    Merged(SplitRerank),
    /// 某个子问题失败或未评分、拆分不可用，但原问题已评分：它的幸存者（已取整、按全序排）直接作单查询结果。
    Original(Vec<SearchHit>),
    /// 拆分不可用且原问题也失败或未评分（或没有拆分）：走单查询路径，对原问题再调用一次（原有降级行为）。
    Unavailable,
}

/// 一次 exact 召回的候选与执行情况（分段观测用）。默认值 = 没有查询存储。
#[derive(Default)]
struct ExactRecall {
    hits: Vec<SearchHit>,
    run: ExactRun,
    /// 走的是大检索范围的受限模式：候选作为一路参与加权 RRF，只追加在语义融合结果之后。
    limited: bool,
    /// 受限模式里因低选择性被跳过的标识符数。
    dropped_identifiers: usize,
}

impl ExactRecall {
    /// 完整模式（或被跳过）的结果。
    fn ran(hits: Vec<SearchHit>, run: ExactRun) -> Self {
        Self {
            hits,
            run,
            ..Self::default()
        }
    }
}

/// 标识符保底的结果，另带 `top_n` 分组里已入选、已计入目标的成员：拆分时的子问题插入不能挤掉它们
/// （它们不算新补入，不占共享的插入预算）。
struct IdentReserve {
    hits: Vec<SearchHit>,
    counted: HashSet<HitKey>,
}

/// 请求内 embedding 缓存：同一文本只 embed 一次（并发请求同一文本时共享同一次调用，失败也共享）。
/// 顺带记分段观测：实际发起的次数、请求内命中次数、实际发起里最慢一次的耗时（在调用处计时）。
struct EmbedCache<'a> {
    embedder: &'a dyn Embedder,
    cells: Mutex<HashMap<String, EmbedCell>>,
    calls: AtomicUsize,
    hits: AtomicUsize,
    /// -1 = 没有实际发起过。
    slowest_ms: AtomicI64,
}

impl<'a> EmbedCache<'a> {
    fn new(embedder: &'a dyn Embedder) -> Self {
        Self {
            embedder,
            cells: Mutex::new(HashMap::new()),
            calls: AtomicUsize::new(0),
            hits: AtomicUsize::new(0),
            slowest_ms: AtomicI64::new(-1),
        }
    }

    fn fill_segments(&self, segments: &mut RetrievalSegments) {
        segments.embed_calls = self.calls.load(Ordering::Relaxed);
        segments.embed_cache_hits = self.hits.load(Ordering::Relaxed);
        let slowest = self.slowest_ms.load(Ordering::Relaxed);
        segments.embed_ms = (slowest >= 0).then_some(slowest);
    }

    async fn embed_query(&self, text: &str) -> OceResult<Arc<Vec<f32>>> {
        let cell = {
            let mut cells = self
                .cells
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            cells.entry(text.to_owned()).or_default().clone()
        };
        let mut fetched = false;
        let result = cell
            .get_or_init(|| {
                fetched = true;
                async {
                    let t = Instant::now();
                    let result = self.embedder.embed_query(text).await;
                    self.calls.fetch_add(1, Ordering::Relaxed);
                    self.slowest_ms.fetch_max(elapsed_ms(t), Ordering::Relaxed);
                    result.map(Arc::new).map_err(Arc::new)
                }
            })
            .await;
        if !fetched {
            self.hits.fetch_add(1, Ordering::Relaxed);
        }
        match result {
            Ok(vector) => Ok(vector.clone()),
            Err(error) => Err(clone_error(error)),
        }
    }
}

/// 一次检索里 API 重排的输入量与拆分各路耗时（分段观测）；拆分的各路在同一任务里并发，用原子量累加。
#[derive(Default)]
struct RerankMeter {
    calls: AtomicUsize,
    unscored: AtomicUsize,
    chars: AtomicUsize,
    tokens: AtomicUsize,
    /// reranker 按自己的输入裁剪规则报告的实际送出量（查询 + 裁剪后的文档）；`reported` 为 false 时不输出。
    sent_chars: AtomicUsize,
    sent_tokens: AtomicUsize,
    reported: AtomicBool,
    /// 拆分各路里最慢一路的耗时；-1 = 没有拆分。
    slowest_ms: AtomicI64,
}

impl RerankMeter {
    fn new() -> Self {
        Self {
            slowest_ms: AtomicI64::new(-1),
            ..Default::default()
        }
    }

    /// 记一次重排调用：查询与文档的输入量。
    fn sent(&self, query: &str, docs: TextCost) {
        let cost = TextCost::of_query(query).plus(docs);
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.chars.fetch_add(cost.chars, Ordering::Relaxed);
        self.tokens.fetch_add(cost.tokens, Ordering::Relaxed);
    }

    /// 记一次重排调用实际送出的量：reranker 报告的裁剪后文档量加上查询；不报告（`None`）时不计。
    fn trimmed(&self, query: &str, docs: Option<(usize, usize)>) {
        let Some((chars, tokens)) = docs else {
            return;
        };
        let cost = TextCost::of_query(query).plus(TextCost::reported(chars, tokens));
        self.sent_chars.fetch_add(cost.chars, Ordering::Relaxed);
        self.sent_tokens.fetch_add(cost.tokens, Ordering::Relaxed);
        self.reported.store(true, Ordering::Relaxed);
    }

    fn unscored(&self) {
        self.unscored.fetch_add(1, Ordering::Relaxed);
    }

    fn fill_segments(&self, segments: &mut RetrievalSegments) {
        segments.rerank_calls = self.calls.load(Ordering::Relaxed);
        segments.rerank_unscored_calls = self.unscored.load(Ordering::Relaxed);
        segments.rerank_chars = self.chars.load(Ordering::Relaxed);
        segments.rerank_tokens_est = self.tokens.load(Ordering::Relaxed);
        if self.reported.load(Ordering::Relaxed) {
            segments.rerank_sent_chars = Some(self.sent_chars.load(Ordering::Relaxed));
            segments.rerank_sent_tokens_est = Some(self.sent_tokens.load(Ordering::Relaxed));
        }
        let slowest = self.slowest_ms.load(Ordering::Relaxed);
        segments.split_slowest_ms = (slowest >= 0).then_some(slowest);
    }
}

/// `OceError` 没有实现 `Clone`（共享契约），按变体逐字段复制；新增变体时这里会编译失败、提醒补上。
/// 保留原错误类别（`ServiceNotReady` 仍映射 503），不能统一转成基础设施错误。
fn clone_error(error: &OceError) -> OceError {
    match error {
        OceError::Domain(m) => OceError::Domain(m.clone()),
        OceError::InvalidCheckpointToken(m) => OceError::InvalidCheckpointToken(m.clone()),
        OceError::ServiceNotReady(m) => OceError::ServiceNotReady(m.clone()),
        OceError::NeedsReset(m) => OceError::NeedsReset(m.clone()),
        OceError::CredentialConflict(m) => OceError::CredentialConflict(m.clone()),
        OceError::ScopeRequired(m) => OceError::ScopeRequired(m.clone()),
        OceError::Conflict(m) => OceError::Conflict(m.clone()),
        OceError::NotFound(m) => OceError::NotFound(m.clone()),
        OceError::Validation {
            message,
            code,
            details,
        } => OceError::Validation {
            message: message.clone(),
            code: code.clone(),
            details: details.clone(),
        },
        OceError::Infrastructure(m) => OceError::Infrastructure(m.clone()),
    }
}

fn elapsed_ms(start: Instant) -> i64 {
    i64::try_from(start.elapsed().as_millis()).unwrap_or(i64::MAX)
}

/// 同分时的确定全序：路径升序 -> 起始行升序 -> 内容哈希（无哈希时用正文）-> blob 名。
/// 只用于 rerank 输出：其余环节同分按首次出现顺序（稳定排序），本来就确定，不能改，否则无线索问题的结果会与旧版不同。
fn tie_break(a: &SearchHit, b: &SearchHit) -> std::cmp::Ordering {
    let ident = |h: &SearchHit| -> String {
        if h.content_hash.is_empty() {
            h.content.clone()
        } else {
            h.content_hash.clone()
        }
    };
    a.path
        .cmp(&b.path)
        .then(a.start_line.cmp(&b.start_line))
        .then_with(|| ident(a).cmp(&ident(b)))
        .then_with(|| a.blob_name.cmp(&b.blob_name))
}

fn sort_by_score_desc(hits: &mut [SearchHit]) {
    // 稳定排序：同分保持原有相对顺序（首次出现顺序）。
    hits.sort_by(|a, b| {
        b.score
            .partial_cmp(&a.score)
            .unwrap_or(std::cmp::Ordering::Equal)
    });
}

/// rerank 输出专用：分数降序，同分按全序（路径 -> 起始行 -> 内容哈希 -> blob 名）。
fn sort_rerank_output(hits: &mut [SearchHit]) {
    hits.sort_by(|a, b| b.score.total_cmp(&a.score).then_with(|| tie_break(a, b)));
}

/// 取整幂等，已取整的值再取整不变。
fn round_score(score: f64, precision: usize) -> f64 {
    if !score.is_finite() {
        return score;
    }
    let scale = 10f64.powi(precision.min(12) as i32);
    (score * scale).round() / scale
}

impl RetrievalPipeline {
    pub fn new(deps: RetrievalDeps, settings: RetrievalSettings, llm_rerank_enabled: bool) -> Self {
        let max_queries = if settings.query_decomposition_enabled {
            settings.query_max_queries
        } else {
            1
        };
        let planner = HeuristicQueryPlanner::new(max_queries, settings.query_min_facet_chars);
        Self {
            deps,
            settings,
            llm_rerank_enabled,
            planner,
            symbol_extractor: extract_symbols,
            ident_extractor: extract_ident_terms,
            rerank_min_keep: 0,
            rerank_score_precision: 3,
            rerank_split_targets: true,
            rerank_split_reserve: 3,
            segment_stats: SegmentStats::global(),
        }
    }

    /// 分段观测写到指定的实例（测试用；默认写进程共享的 [`SegmentStats::global`]）。
    pub fn with_segment_stats(mut self, stats: Arc<SegmentStats>) -> Self {
        self.segment_stats = stats;
        self
    }

    /// rerank 返回的分数先取整到 `precision` 位小数，再按全序排序：分数降序 -> 路径 -> 起始行 -> 内容哈希。
    /// 远端模型分数有细微波动，取整后边界候选的相对顺序不再抖动。
    pub fn with_rerank_score_precision(mut self, precision: usize) -> Self {
        self.rerank_score_precision = precision;
        self
    }

    /// 替换标识符提取函数（测试与评测使用）。
    pub fn with_symbol_extractor(mut self, extractor: fn(&str) -> Vec<String>) -> Self {
        self.symbol_extractor = extractor;
        self
    }

    /// rerank 的 `min_score` 阈值可能把候选砍得只剩一两个：幸存者少于 `min_keep` 时，
    /// 用 rerank 前融合顺序里未入选的候选补足（排在幸存者之后，不改变幸存者顺序与分数）。
    pub fn with_rerank_min_keep(mut self, min_keep: usize) -> Self {
        self.rerank_min_keep = min_keep;
        self
    }

    /// 多目标问题（2–4 个强代码线索）按子问题分别重排，每个候选取各子问题里的最高分；
    /// 关闭时与此前行为逐位一致。拆分规则见 `oce_intent::split_target_queries`。
    pub fn with_rerank_split_targets(mut self, enabled: bool) -> Self {
        self.rerank_split_targets = enabled;
        self
    }

    /// 每个子问题排名前 `reserve` 的候选保证进入最终结果（插入总数不超过总名额的一半）；0 = 不保底。
    pub fn with_rerank_split_reserve(mut self, reserve: usize) -> Self {
        self.rerank_split_reserve = reserve;
        self
    }

    /// 替换出现位置通道的查询词提取函数（测试使用）。
    pub fn with_ident_extractor(mut self, extractor: fn(&str) -> Vec<IdentTerm>) -> Self {
        self.ident_extractor = extractor;
        self
    }

    /// 执行一次检索。`allowed_blob_names` 为空 = 没有可搜索内容，直接返回空结果。
    pub async fn search(
        &self,
        query: &str,
        allowed_blob_names: &[String],
    ) -> OceResult<SearchOutcome> {
        self.search_impl(query, allowed_blob_names, None, false)
            .await
    }

    /// 与 `search` 相同，但调用方保证 `scope` 已排序去重（例如来自缓存的 checkpoint 成员），
    /// 省掉每次请求的复制与排序（2 万个 blob 时约数毫秒到十几毫秒）。
    pub async fn search_presorted(
        &self,
        query: &str,
        scope: &[String],
    ) -> OceResult<SearchOutcome> {
        self.search_impl(query, scope, None, true).await
    }

    /// 跳过意图判定、直接指定意图（评测与测试使用）；此时也不再用 `should_use_path_index` 启发式。
    pub async fn search_with_intent(
        &self,
        query: &str,
        allowed_blob_names: &[String],
        intent: QueryIntent,
    ) -> OceResult<SearchOutcome> {
        self.search_impl(query, allowed_blob_names, Some(intent), false)
            .await
    }

    async fn search_impl(
        &self,
        query: &str,
        allowed_blob_names: &[String],
        forced_intent: Option<QueryIntent>,
        presorted: bool,
    ) -> OceResult<SearchOutcome> {
        let started = Instant::now();
        let mut audit = RetrievalAudit {
            scope_size: Some(allowed_blob_names.len()),
            ..Default::default()
        };
        if allowed_blob_names.is_empty() {
            // 空范围（合法 checkpoint 为空、added 全被 deleted 抵消）也是一次成功返回的检索，同样计入最近 N 次
            // 的分段统计（各段都没有运行），否则环形缓冲保留的就不是「最近 N 次检索」。
            self.segment_stats.record(audit.segments.clone());
            return Ok(SearchOutcome {
                hits: Vec::new(),
                audit,
            });
        }
        // 排序后传给存储实现，保证请求可复现；整个请求只构造一次，各召回通道按引用共享。
        let owned: Vec<String>;
        let scope: &[String] = if presorted {
            allowed_blob_names
        } else {
            let mut v: Vec<String> = allowed_blob_names.to_vec();
            v.sort_unstable();
            v.dedup();
            owned = v;
            &owned
        };

        // 1. 意图
        let mut detected: Option<QueryIntent> = forced_intent;
        if forced_intent.is_none() && self.settings.intent_classification_enabled {
            if let Some(resolver) = &self.deps.intent_resolver {
                let t = Instant::now();
                let decision = resolver.resolve(query).await;
                audit.add_stage("intent", elapsed_ms(t));
                audit.intent_source = Some(decision.source.to_owned());
                audit.intent_decision_reason = Some(decision.reason.clone());
                detected = Some(decision.intent);
            }
        }
        audit.intent = detected.map(|i| i.code().to_owned());
        // 未启用/未判定意图时按 FEATURE 的默认策略。
        let strategy = get_strategy(detected.unwrap_or(QueryIntent::Feature));
        debug!("Query intent: {:?}, strategy: {:?}", detected, strategy);

        let cache = EmbedCache::new(self.deps.embedder.as_ref());

        // 2. 路径分支
        let use_path_index = strategy.enable_path_index
            || (forced_intent.is_none()
                && self.deps.path_store.is_some()
                && should_use_path_index(query));
        let result =
            if use_path_index && self.deps.path_store.is_some() && self.settings.path_index_enabled
            {
                audit.path_boosted = true;
                self.search_with_path_boost(query, scope, &strategy, detected, &cache, &mut audit)
                    .await
            } else {
                self.search_content(query, scope, &strategy, detected, &cache, &mut audit)
                    .await
            };
        // 失败的检索也记（查询嵌入失败正是要观测的情况之一）。
        cache.fill_segments(&mut audit.segments);
        self.segment_stats.record(audit.segments.clone());
        let hits = result?;

        audit.hit_count = hits.len();
        audit.total_ms = elapsed_ms(started);
        Ok(SearchOutcome { hits, audit })
    }

    fn use_rewrite(&self, strategy: &RetrievalStrategy) -> bool {
        self.settings.query_rewrite_enabled
            && self.deps.rewriter.is_some()
            && strategy.enable_query_rewrite
    }

    fn use_llm_rerank(&self, strategy: &RetrievalStrategy) -> bool {
        self.llm_rerank_enabled && self.deps.llm_reranker.is_some() && strategy.enable_llm_rerank
    }

    /// rewrite 阶段：改写结果已包含原查询，非空时整体替换。
    async fn rewrite_queries(
        &self,
        query: &str,
        strategy: &RetrievalStrategy,
        audit: &mut RetrievalAudit,
    ) -> Vec<String> {
        let mut queries = vec![query.to_owned()];
        if self.use_rewrite(strategy) {
            if let Some(rewriter) = &self.deps.rewriter {
                let t = Instant::now();
                let rewritten = rewriter.rewrite(query).await;
                audit.add_stage("rewrite", elapsed_ms(t));
                if !rewritten.is_empty() {
                    queries = rewritten;
                }
            }
        }
        queries
    }

    /// 翻译模式下把英文检索句附在重排查询后：重排模型同时看到原问题与译文，
    /// 比只看中文问题更容易判断英文代码是否相关（真实模型评测里 rerank 开启时四组均不降）。
    /// `queries` 是 rewrite 阶段的原样结果（下标 0 原问题、1 译文）；内容分支与路径分支共用，两边重排查询一致。
    fn translate_rerank_hint(
        &self,
        queries: &[String],
        strategy: &RetrievalStrategy,
    ) -> Option<String> {
        self.deps
            .rewriter
            .as_ref()
            .filter(|r| r.translate_only && self.use_rewrite(strategy))
            .and_then(|_| queries.get(1).cloned())
    }

    async fn search_content(
        &self,
        query: &str,
        scope: &[String],
        strategy: &RetrievalStrategy,
        detected: Option<QueryIntent>,
        cache: &EmbedCache<'_>,
        audit: &mut RetrievalAudit,
    ) -> OceResult<Vec<SearchHit>> {
        let mut queries = self.rewrite_queries(query, strategy, audit).await;
        // 词面通道的查询 = 原查询 + 改写出的额外查询（如英文检索句），
        // 让中文问题也能命中英文标识符；未改写时就是原查询。
        let lexical_query = match queries.iter().filter(|q| q.as_str() != query).count() {
            0 => query.to_owned(),
            _ => queries.join(" "),
        };
        // 必须在复合查询拆分前取：拆分会往 `queries` 追加子句，下标 1 就不再是译文了。
        let rerank_hint = self.translate_rerank_hint(&queries, strategy);

        // 复合查询拆分：策略表里只有 COMPOUND 的 split_clauses 为真。
        if strategy.split_clauses {
            let parts = split_independent_clauses(query);
            if parts.len() >= 2 {
                let known: HashSet<String> = queries.iter().cloned().collect();
                queries.extend(parts.iter().filter(|p| !known.contains(*p)).cloned());
                info!(
                    "Compound query split into {} retrieval branches",
                    queries.len()
                );
                audit.compound_parts = Some(parts);
            }
        }

        // dense 与 exact 并发；各自计时（墙钟会重叠）。
        let dense = async {
            let t = Instant::now();
            let result = self.recall_dense(&queries, scope, cache).await;
            (result, elapsed_ms(t))
        };
        let exact = async {
            let t = Instant::now();
            let result = self.recall_exact(query, scope).await;
            (result, elapsed_ms(t))
        };
        let lexical = async {
            let t = Instant::now();
            let result = self.recall_lexical(&lexical_query, scope).await;
            (result, elapsed_ms(t))
        };
        let ident = async {
            let t = Instant::now();
            let result = self.recall_ident(query, scope).await;
            (result, elapsed_ms(t))
        };
        let (
            (dense_result, dense_ms),
            (exact_recall, exact_ms),
            (lexical_hits, lexical_ms),
            (ident_recall, ident_ms),
        ) = futures::join!(dense, exact, lexical, ident);
        audit.add_stage("dense", dense_ms);
        audit.add_stage("exact", exact_ms);
        audit.segments.exact = match exact_recall.run {
            ExactRun::Ran { .. } => ExactRun::Ran { ms: exact_ms },
            other => other,
        };
        audit.segments.exact_limited = exact_recall.limited;
        audit.segments.exact_hits = exact_recall.hits.len();
        audit.segments.exact_dropped_identifiers = exact_recall.dropped_identifiers;
        if self.lexical_active() {
            audit.add_stage("lexical", lexical_ms);
        }
        // 只有查询含代码线索、通道真的运行过才记录阶段，无线索查询的审计与之前一致。
        if ident_recall.is_some() {
            audit.add_stage("ident", ident_ms);
        }
        let ident_recall = ident_recall.unwrap_or_default();
        Self::note_ident_pending(&ident_recall, audit);
        let result_lists = dense_result?;
        if result_lists.is_empty()
            && exact_recall.hits.is_empty()
            && lexical_hits.is_empty()
            && ident_recall.hits.is_empty()
        {
            return Ok(Vec::new());
        }

        let t = Instant::now();
        let reserve = ident_recall.reserved.clone();
        let hits = if exact_recall.limited {
            let (hits, appended) = self.fuse_with_limited_exact(
                result_lists,
                lexical_hits,
                ident_recall,
                exact_recall.hits,
            );
            audit.segments.exact_appended = appended;
            hits
        } else {
            let fused = self.fuse_channels(result_lists, lexical_hits, ident_recall);
            self.merge_exact_hits(exact_recall.hits, fused, detected)
        };
        audit.add_stage("fuse", elapsed_ms(t));

        self.finish(
            query,
            hits,
            strategy,
            source_priority_factor,
            detected,
            detected,
            rerank_hint.as_deref(),
            &reserve,
            audit,
        )
        .await
    }

    /// rerank -> source priority -> LLM rerank -> promote -> confidence floor -> select。
    #[allow(clippy::too_many_arguments)] // 路径分支不做 symbol 提升，promote_intent 与 applied_intent 需分开传
    async fn finish(
        &self,
        query: &str,
        hits: Vec<SearchHit>,
        strategy: &RetrievalStrategy,
        factor: fn(&str) -> f64,
        promote_intent: Option<QueryIntent>,
        applied_intent: Option<QueryIntent>,
        rerank_hint: Option<&str>,
        reserve: &[ReserveGroup],
        audit: &mut RetrievalAudit,
    ) -> OceResult<Vec<SearchHit>> {
        let use_llm = self.use_llm_rerank(strategy);
        let rerank_query = match rerank_hint {
            Some(hint) => format!("{query}\n{hint}"),
            None => query.to_owned(),
        };

        // 多目标问题按子问题分别重排。LLM 重排要的是整句的连续评分、翻译模式的重排查询带着整句译文，都不拆分。
        // 原问题本身也作为一个子问题（排在最前）一起取最高分、一起保底：拆分只会抬高候选的分数，
        // 不会因为某个子问题写得残缺而丢掉整句重排本来能留下的候选。
        let split_queries = if self.rerank_split_targets && !use_llm && rerank_hint.is_none() {
            split_target_queries_with(query, &(self.ident_extractor)(query)).map(|subs| {
                let mut queries = vec![query.to_owned()];
                queries.extend(subs.into_iter().filter(|q| q != query));
                queries
            })
        } else {
            None
        };

        // API rerank 会同时「按 top_n 截断」和「按 min_score 淘汰」，而 `Reranker` 端口只返回幸存者，
        // 两种丢弃无法区分。要交给 LLM 重排时，在管线侧对「没出现在结果里的候选」继续追加 rerank：
        // 某一轮返回空即说明剩余候选全被 min_score 淘汰，不再恢复；仍有返回说明是 top_n 截断，
        // 继续评分。这样被明确淘汰的候选不会带着旧分数回流给 LLM。
        let t = Instant::now();
        let fused_order = hits.clone();
        let meter = RerankMeter::new();
        let docs = TextCost::of_documents(&hits);
        audit.segments.rerank_candidates = Some(hits.len());
        let split = match &split_queries {
            Some(queries) => {
                audit.segments.split_queries = queries.len();
                self.rerank_split(queries, &hits, &meter, docs).await
            }
            None => SplitOutcome::Unavailable,
        };
        let mut split_survivors: Vec<Vec<SearchHit>> = Vec::new();
        let mut split_extra: Vec<SearchHit> = Vec::new();
        let mut split_sub_scores: HashMap<HitKey, f64> = HashMap::new();
        let mut split_cap: Option<f64> = None;
        let (mut reranked, tail) = match split {
            SplitOutcome::Merged(SplitRerank {
                ranked,
                extra,
                sub_scores,
                cap,
                per_query,
            }) => {
                split_survivors = per_query;
                split_extra = extra;
                split_sub_scores = sub_scores;
                split_cap = cap;
                (ranked, Vec::new())
            }
            // 拆分不可用但原问题已评分：它就是单查询路径再调一次原问题会拿到的结果（同样取整、按全序排），
            // 直接按单查询回退规则使用（拆分只在不用 LLM 重排时进行，所以不需要续评分）。
            SplitOutcome::Original(first) => (first, Vec::new()),
            SplitOutcome::Unavailable => {
                meter.sent(&rerank_query, docs);
                match self
                    .rerank_scored(&rerank_query, hits.clone(), &meter)
                    .await
                {
                    Ok(first) if use_llm => {
                        self.rerank_until_exhausted(&rerank_query, hits, first, &meter)
                            .await
                    }
                    Ok(first) => (first, Vec::new()),
                    Err(error) => {
                        warn!("Rerank failed: {error}, keeping fused order");
                        (hits, Vec::new())
                    }
                }
            }
        };
        // 候选被 min_score 全部淘汰时 API 返回空：回退到重排前的融合顺序，而不是整条查询返回空结果。
        if reranked.is_empty() && tail.is_empty() && split_extra.is_empty() {
            reranked = fused_order.clone();
        }
        audit.add_stage("rerank", elapsed_ms(t));
        meter.fill_segments(&mut audit.segments);

        // 拆分时 `hits` 只含原问题的幸存者（源码优先重排、补足、下限都与不拆分时相同），
        // 只在子问题里幸存的候选另放在 `split_extra`，到选择阶段再按「原问题的选择尽量不动」接上。
        let filled = self.fill_to_min_keep(&fused_order, &reranked, &tail);
        let mut hits = apply_source_priority(reranked, factor);
        hits.extend(apply_source_priority(tail, factor));
        // 补足项排在所有幸存者之后，不参与源码优先重排。
        hits.extend(filled);

        if use_llm {
            if let Some(llm) = &self.deps.llm_reranker {
                let t = Instant::now();
                hits = llm.rerank(query, hits, None).await;
                audit.add_stage("llm_rerank", elapsed_ms(t));
            }
        }
        if promote_intent == Some(QueryIntent::Symbol) {
            hits = promote_symbol_endpoints(query, &(self.symbol_extractor)(query), hits);
        }

        let t = Instant::now();
        let floor = self.settings.confidence_floor;
        let real_score = |h: &SearchHit| {
            split_sub_scores
                .get(&search_hit_key(h))
                .copied()
                .unwrap_or(h.score)
        };
        if let Some(cap) = split_cap {
            // 原问题的幸存者没过最终下限（原问题 0.55、下限 0.6），但在子问题里的真实最高分能过（0.91）：
            // 改作只在子问题里幸存的候选（封顶排序、可补位、可保底），不随原问题的分数一起被删。
            let mut demoted: Vec<SearchHit> = Vec::new();
            hits.retain(|h| {
                let keep = h.score * factor(&h.path) >= floor;
                if !keep && split_sub_scores.contains_key(&search_hit_key(h)) {
                    let score = real_score(h).min(cap);
                    demoted.push(SearchHit { score, ..h.clone() });
                }
                keep
            });
            if !demoted.is_empty() {
                let known: HashSet<HitKey> = split_extra.iter().map(search_hit_key).collect();
                split_extra.extend(
                    demoted
                        .into_iter()
                        .filter(|h| !known.contains(&search_hit_key(h))),
                );
                split_extra.sort_by(|a, b| {
                    real_score(b)
                        .total_cmp(&real_score(a))
                        .then_with(|| tie_break(a, b))
                });
            }
        } else {
            hits.retain(|h| h.score * factor(&h.path) >= floor);
        }
        let selector = self.selector_for(strategy, applied_intent)?;
        let selected = selector.select(&hits, self.settings.final_select_k);
        let selected = if split_survivors.is_empty() {
            self.reserve_identifiers(&selector, &hits, selected, reserve)
        } else {
            // 只在子问题里幸存的候选按真实分数（封顶前）判断下限：封顶只为维持原问题定的顺序，
            // 不能让子问题里的高分候选（通用子问题 0.91、封顶成 0.55）被下限误删。与补足项重复的不再计入。
            let present: HashSet<HitKey> = hits.iter().map(search_hit_key).collect();
            split_extra.retain(|h| {
                !present.contains(&search_hit_key(h)) && real_score(h) * factor(&h.path) >= floor
            });
            self.select_with_split(
                &selector,
                &hits,
                &split_extra,
                selected,
                reserve,
                &split_survivors,
                factor,
            )
        };
        audit.add_stage("select", elapsed_ms(t));
        Ok(selected)
    }

    /// 拆分时的最终选择，原则是「原问题的选择结果尽量不动」：
    /// 1. 只用原问题的幸存者 `hits` 选择（`plain` = `selector.select(hits)`）并做标识符保底，结果与不拆分时一致；
    /// 2. 名额没满时，用只在子问题里幸存的候选 `extra` 按同样规则（单文件上限、重叠、字符预算）补选，已选的不动；
    /// 3. 各子问题（含原问题）的保底按「最小改动插入」补进来，不重新跑选择器（见 `insert_split_reserves`）；
    /// 4. 有改动时，出现在合并候选列表（`hits` 后接 `extra`）里的片段按合并顺序稳定排序，不在列表里的
    ///    （标识符通道补入、没经过重排的）保持原位；没有改动时原样返回，与不拆分时逐位一致。
    #[allow(clippy::too_many_arguments)] // 选择器、两段候选、已选结果、两类保底来源与源码因子缺一不可
    fn select_with_split(
        &self,
        selector: &CoverageSelector,
        hits: &[SearchHit],
        extra: &[SearchHit],
        plain: Vec<SearchHit>,
        reserve: &[ReserveGroup],
        per_query: &[Vec<SearchHit>],
        factor: fn(&str) -> f64,
    ) -> Vec<SearchHit> {
        let top_k = self.settings.final_select_k;
        let plain_keys: HashSet<HitKey> = plain.iter().map(search_hit_key).collect();
        let IdentReserve {
            hits: base,
            counted,
        } = self.reserve_identifiers_tracked(selector, hits, plain, reserve);
        // 标识符保底新补入的片段。
        let ident_forced: HashSet<HitKey> = base
            .iter()
            .map(search_hit_key)
            .filter(|key| !plain_keys.contains(key))
            .collect();
        // 受保护：新补入的，以及 `top_n` 分组里已入选、已计入目标的成员（如只在处理类里出现的标识符的处理类）。
        let mut protected = ident_forced.clone();
        protected.extend(
            base.iter()
                .map(search_hit_key)
                .filter(|key| counted.contains(key)),
        );
        let mut result = if base.len() < top_k && !extra.is_empty() {
            selector.select_after(&base, extra, top_k)
        } else {
            base.clone()
        };
        let candidates: Vec<SearchHit> = hits.iter().chain(extra).cloned().collect();
        // 子问题保底插入的总数自成上限：不超过总名额的一半（不与标识符保底合计）。
        let budget = (top_k / 2).max(1);
        if budget > 0 {
            let groups = self.split_reserve_groups(per_query, &candidates, factor);
            if !groups.is_empty() {
                let mut position: HashMap<HitKey, usize> = HashMap::with_capacity(candidates.len());
                for (i, h) in candidates.iter().enumerate() {
                    position.entry(search_hit_key(h)).or_insert(i);
                }
                insert_split_reserves(
                    selector,
                    &mut result,
                    &groups,
                    protected,
                    &position,
                    budget,
                    top_k,
                );
            }
        }
        if result == base {
            return base;
        }
        order_like_candidates(result, &candidates)
    }

    /// 每个子问题（含排在最前的原问题）对全部候选各重排一次（并发），按「原问题定顺序」合并：
    /// 原问题的幸存者用原问题的分数与全序排在前面；只在子问题里幸存的候选排在后面，彼此按各子问题里的最高分排，
    /// 分数封顶到原问题最后一个幸存者（同 `fill_to_min_keep`）；原问题没有幸存者时全部按最高分排。
    /// 结果与调用完成先后、候选输入顺序无关（按下标归位，不按完成顺序合并）。
    /// 任一子问题失败、或 reranker 报告原样返回了候选（未评分：`NoopReranker`、请求失败降级）时拆分不可用：
    /// 降级结果带的是融合分数，不能与 rerank 分数混在一起取最高。这时不再等其余子问题——
    /// 原问题已评分就直接用它的结果（[`SplitOutcome::Original`]，不再重复调用），还没完成就只等原问题；
    /// 原问题自己失败或未评分时立即返回 [`SplitOutcome::Unavailable`]，由调用方按原有降级再调一次原问题。
    ///
    /// 两条调度约束（都只影响失败与资源竞争的场景，各路都正常评分时结果与调度无关）：
    /// - 原问题总是先被轮询（`biased`，原问题分支排在最前）：它先进凭据懒初始化的锁队列、先占渠道并发名额与
    ///   RPM 额度。否则额度只剩一次时可能被子问题抢走，原问题降级、子问题随后失败，结果就取决于调度顺序；
    /// - 子问题一失败就立即丢弃其余子问题的 future，再单独等原问题。没完成的子问题可能正排在原问题前面
    ///   占着先进先出的共享资源（凭据初始化锁、单槽名额）：只停止轮询而不丢弃，它们既不前进也不让位，
    ///   原问题会永远等下去。
    async fn rerank_split(
        &self,
        queries: &[String],
        hits: &[SearchHit],
        meter: &RerankMeter,
        docs: TextCost,
    ) -> SplitOutcome {
        info!(
            "Rerank split into {} queries (original query included)",
            queries.len()
        );
        let Some((first, rest)) = queries.split_first() else {
            return SplitOutcome::Unavailable;
        };
        let scored = |result: OceResult<Option<Vec<SearchHit>>>| match result {
            Ok(Some(survivors)) => Some(survivors),
            Ok(None) => {
                debug!("Rerank sub-query returned unscored candidates; using the original query");
                None
            }
            Err(error) => {
                warn!("Rerank sub-query failed: {error}; using the original query");
                None
            }
        };
        let mut original = std::pin::pin!(self.rerank_sub_query_timed(first, hits, meter, docs));
        let mut subs: FuturesUnordered<_> =
            rest.iter()
                .enumerate()
                .map(|(i, q)| async move {
                    (i, self.rerank_sub_query_timed(q, hits, meter, docs).await)
                })
                .collect();
        let mut original_survivors: Option<Vec<SearchHit>> = None;
        let mut sub_survivors: Vec<Option<Vec<SearchHit>>> = vec![None; rest.len()];
        let mut sub_failed = false;
        // 两个分支都关闭（原问题已完成、子问题全部完成）时 `else` 退出；子问题失败时 `break`。
        loop {
            tokio::select! {
                biased;
                result = &mut original, if original_survivors.is_none() => {
                    let Some(survivors) = scored(result) else {
                        return SplitOutcome::Unavailable;
                    };
                    original_survivors = Some(survivors);
                }
                Some((i, result)) = subs.next() => {
                    match scored(result) {
                        Some(survivors) => sub_survivors[i] = Some(survivors),
                        None => {
                            sub_failed = true;
                            break;
                        }
                    }
                }
                else => break,
            }
        }
        if sub_failed {
            // 先丢弃其余子问题（释放它们占着或排着的锁、名额），再单独等原问题。
            drop(subs);
            let survivors = match original_survivors {
                Some(survivors) => Some(survivors),
                None => scored(original.await),
            };
            return survivors.map_or(SplitOutcome::Unavailable, SplitOutcome::Original);
        }
        // 走到这里说明没有子问题失败、各路都已完成；按下标归位（第一个是原问题），与完成先后无关。
        let (Some(original), Some(sub_lists)) = (
            original_survivors,
            sub_survivors.into_iter().collect::<Option<Vec<_>>>(),
        ) else {
            return SplitOutcome::Unavailable;
        };
        let mut per_query: Vec<Vec<SearchHit>> = Vec::with_capacity(queries.len());
        per_query.push(original);
        per_query.extend(sub_lists);
        let mut best: HashMap<HitKey, SearchHit> = HashMap::new();
        for h in per_query.iter().flatten() {
            match best.entry(search_hit_key(h)) {
                Entry::Occupied(mut slot) => {
                    if h.score.total_cmp(&slot.get().score).is_gt() {
                        slot.get_mut().score = h.score;
                    }
                }
                Entry::Vacant(slot) => {
                    slot.insert(h.clone());
                }
            }
        }
        let mut sub_scores: HashMap<HitKey, f64> = HashMap::new();
        for h in per_query.iter().skip(1).flatten() {
            let slot = sub_scores.entry(search_hit_key(h)).or_insert(h.score);
            if h.score.total_cmp(slot).is_gt() {
                *slot = h.score;
            }
        }
        let original = per_query.first().cloned().unwrap_or_default();
        let Some(cap) = original.last().map(|h| h.score) else {
            let mut ranked: Vec<SearchHit> = best.into_values().collect();
            sort_rerank_output(&mut ranked);
            return SplitOutcome::Merged(SplitRerank {
                ranked,
                extra: Vec::new(),
                sub_scores: HashMap::new(),
                cap: None,
                per_query,
            });
        };
        let kept: HashSet<HitKey> = original.iter().map(search_hit_key).collect();
        let mut extra: Vec<SearchHit> = best
            .into_values()
            .filter(|h| !kept.contains(&search_hit_key(h)))
            .collect();
        sort_rerank_output(&mut extra);
        for h in &mut extra {
            h.score = h.score.min(cap);
        }
        SplitOutcome::Merged(SplitRerank {
            ranked: original,
            extra,
            sub_scores,
            cap: Some(cap),
            per_query,
        })
    }

    /// 子问题保底分组：每个子问题（含原问题）一组，成员是它的幸存者里通过置信度下限（按该子问题自己的分数）、
    /// 仍在候选列表 `hits` 里的，按「该子问题的分数 × 源码优先因子」降序（同分按全序）排出完整名次，
    /// 目标是凑够 `rerank_split_reserve` 个已在结果里或已插入的成员；分组里放的是候选列表里的副本（合并后的分数）。
    fn split_reserve_groups(
        &self,
        survivors: &[Vec<SearchHit>],
        hits: &[SearchHit],
        factor: fn(&str) -> f64,
    ) -> Vec<ReserveGroup> {
        let target = self.rerank_split_reserve;
        if target == 0 || survivors.is_empty() {
            return Vec::new();
        }
        let floor = self.settings.confidence_floor;
        let candidates: HashMap<HitKey, &SearchHit> =
            hits.iter().map(|h| (search_hit_key(h), h)).collect();
        survivors
            .iter()
            .filter_map(|list| {
                let mut ranked: Vec<(&SearchHit, &SearchHit)> = list
                    .iter()
                    .filter(|h| h.score * factor(&h.path) >= floor)
                    .filter_map(|h| candidates.get(&search_hit_key(h)).map(|c| (h, *c)))
                    .collect();
                ranked.sort_by(|(a, _), (b, _)| {
                    (b.score * factor(&b.path))
                        .total_cmp(&(a.score * factor(&a.path)))
                        .then_with(|| tie_break(a, b))
                });
                let group: Vec<SearchHit> = ranked.into_iter().map(|(_, c)| c.clone()).collect();
                (!group.is_empty()).then_some(ReserveGroup {
                    hits: group,
                    target,
                    top_n: true,
                })
            })
            .collect()
    }

    /// 调用 rerank 并让结果确定：分数取整后按全序重排（远端分数每次有细微波动）。
    /// 原样返回输入（`NoopReranker`、请求失败降级为检索原顺序）时分数没有被替换，不取整、不重排，
    /// 保持融合顺序。
    ///
    /// 「未评分」的观测取 reranker 显式报告的 `RerankOutcome::scored`：全部候选低于 `min_score` 的空结果、
    /// 精确召回原分数 1.0 而重排分数取整后也是 1.0，都是真实评分，不能凭「分数没变」记成未评分。
    /// 是否取整重排仍按「有没有分数被替换」判断，与此前完全相同（各实现的 `rerank_checked().hits`
    /// 与 `rerank()` 一致，检索结果不变）。
    async fn rerank_scored(
        &self,
        query: &str,
        hits: Vec<SearchHit>,
        meter: &RerankMeter,
    ) -> OceResult<Vec<SearchHit>> {
        let input: HashMap<HitKey, f64> =
            hits.iter().map(|h| (search_hit_key(h), h.score)).collect();
        meter.trimmed(query, self.deps.reranker.input_cost(query, &hits).await);
        let outcome = self.deps.reranker.rerank_checked(query, hits).await?;
        if !outcome.scored {
            meter.unscored();
        }
        let mut out = outcome.hits;
        let rescored = out
            .iter()
            .any(|h| input.get(&search_hit_key(h)).is_none_or(|s| *s != h.score));
        if rescored {
            for h in &mut out {
                h.score = round_score(h.score, self.rerank_score_precision);
            }
            sort_rerank_output(&mut out);
        }
        Ok(out)
    }

    /// 同 `rerank_sub_query`，另记分段观测：真正开始时记输入量（失败短路后没开始的不算），完成时记耗时（各路取最慢）。
    async fn rerank_sub_query_timed(
        &self,
        query: &str,
        hits: &[SearchHit],
        meter: &RerankMeter,
        docs: TextCost,
    ) -> OceResult<Option<Vec<SearchHit>>> {
        meter.sent(query, docs);
        let t = Instant::now();
        let result = self.rerank_sub_query(query, hits.to_vec(), meter).await;
        meter.slowest_ms.fetch_max(elapsed_ms(t), Ordering::Relaxed);
        result
    }

    /// 拆分路径的一个子问题：分数来自重排模型时取整、按全序排；原样返回候选（降级）时返回 `None`。
    /// 依据 reranker 显式报告的状态区分，不凭「分数与输入相同」推断：精确召回候选原分数 1.0、
    /// 重排分数取整后也是 1.0 时，那样会把有效结果误判成降级。
    async fn rerank_sub_query(
        &self,
        query: &str,
        hits: Vec<SearchHit>,
        meter: &RerankMeter,
    ) -> OceResult<Option<Vec<SearchHit>>> {
        meter.trimmed(query, self.deps.reranker.input_cost(query, &hits).await);
        let outcome = self.deps.reranker.rerank_checked(query, hits).await?;
        if !outcome.scored {
            meter.unscored();
            return Ok(None);
        }
        let mut out = outcome.hits;
        for h in &mut out {
            h.score = round_score(h.score, self.rerank_score_precision);
        }
        sort_rerank_output(&mut out);
        Ok(Some(out))
    }

    /// 幸存者（含未评分的 tail）不足 `rerank_min_keep` 时，按 rerank 前的融合顺序补足。
    /// 补足项分数封顶到最后一个幸存者的分数，保持最终列表分数不增；`min_keep=0` 或已足够时返回空。
    fn fill_to_min_keep(
        &self,
        fused_order: &[SearchHit],
        reranked: &[SearchHit],
        tail: &[SearchHit],
    ) -> Vec<SearchHit> {
        let have = reranked.len() + tail.len();
        if self.rerank_min_keep == 0 || have >= self.rerank_min_keep || have == 0 {
            return Vec::new();
        }
        let floor = reranked
            .last()
            .or(tail.last())
            .map_or(f64::INFINITY, |h| h.score);
        let kept: HashSet<HitKey> = reranked.iter().chain(tail).map(search_hit_key).collect();
        fused_order
            .iter()
            .filter(|h| !kept.contains(&search_hit_key(h)))
            .take(self.rerank_min_keep - have)
            .map(|h| SearchHit {
                score: h.score.min(floor),
                ..h.clone()
            })
            .collect()
    }

    /// 对 API rerank 没覆盖到的候选继续 rerank，直到返回空（剩余的都被 min_score 淘汰）。
    /// 返回 `(评分幸存者, 因轮数上限仍未评分的候选)`；后者按「未评分」保留给 LLM。
    async fn rerank_until_exhausted(
        &self,
        query: &str,
        all: Vec<SearchHit>,
        first: Vec<SearchHit>,
        meter: &RerankMeter,
    ) -> (Vec<SearchHit>, Vec<SearchHit>) {
        // 每轮一次 API 调用；上限避免异常 reranker（总返回非空）造成长时间循环。
        const MAX_ROUNDS: usize = 8;
        let mut kept: HashSet<HitKey> = first.iter().map(search_hit_key).collect();
        let mut survivors = first;
        let mut residual: Vec<SearchHit> = all
            .into_iter()
            .filter(|h| !kept.contains(&search_hit_key(h)))
            .collect();
        for _ in 1..MAX_ROUNDS {
            // 首轮就为空：没有「被截断」的信号，剩余候选都算被淘汰。
            if residual.is_empty() || survivors.is_empty() {
                return (survivors, Vec::new());
            }
            meter.sent(query, TextCost::of_documents(&residual));
            let round = match self.rerank_scored(query, residual.clone(), meter).await {
                Ok(round) => round,
                Err(error) => {
                    warn!("Rerank continuation failed: {error}");
                    return (survivors, residual);
                }
            };
            let fresh: Vec<SearchHit> = round
                .into_iter()
                .filter(|h| kept.insert(search_hit_key(h)))
                .collect();
            if fresh.is_empty() {
                return (survivors, Vec::new());
            }
            residual.retain(|h| !kept.contains(&search_hit_key(h)));
            survivors.extend(fresh);
        }
        (survivors, residual)
    }

    /// 按意图返回选择器。`prefer_breadth`（U）要跨文件铺开，单文件上限压到 1。
    /// 单文件上限：只有实际判定了意图才用策略的覆盖值；关闭意图分类或未判定时用
    /// `settings.max_chunks_per_path`（可热改）。
    fn selector_for(
        &self,
        strategy: &RetrievalStrategy,
        applied_intent: Option<QueryIntent>,
    ) -> OceResult<CoverageSelector> {
        let max_per_path = match applied_intent {
            Some(_) if strategy.prefer_breadth => 1,
            Some(_) => strategy.max_chunks_per_path,
            None => self.settings.max_chunks_per_path,
        };
        CoverageSelector::new(
            max_per_path,
            self.settings.max_context_chars,
            self.settings.overlap_threshold,
        )
    }

    /// 对每个（改写后的）查询做 planner 拆分，所有子查询并发 embed + 向量检索。
    async fn recall_dense(
        &self,
        queries: &[String],
        scope: &[String],
        cache: &EmbedCache<'_>,
    ) -> OceResult<Vec<Vec<SearchHit>>> {
        let mut jobs: Vec<(String, usize)> = Vec::new();
        for search_query in queries {
            let planned = self.planner.plan(search_query);
            let count = planned.len();
            jobs.extend(planned.into_iter().map(|q| (q, count)));
        }
        // 先并发 embed（同文本只算一次），再按 top_k 分组，每组用 `search_batch` 一次扫描完成。
        let vectors = join_all(jobs.iter().map(|(q, _)| cache.embed_query(q))).await;
        let mut vectors_ok = Vec::with_capacity(vectors.len());
        for v in vectors {
            vectors_ok.push(v?);
        }
        let mut groups: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
        for (index, (_, count)) in jobs.iter().enumerate() {
            groups
                .entry(self.top_k_for(*count))
                .or_default()
                .push(index);
        }
        let mut results: Vec<Vec<SearchHit>> = vec![Vec::new(); jobs.len()];
        let calls = groups.into_iter().map(|(top_k, indexes)| {
            let batch: Vec<(String, Vec<f32>)> = indexes
                .iter()
                .map(|&i| (jobs[i].0.clone(), vectors_ok[i].as_ref().clone()))
                .collect();
            async move {
                let found = self
                    .deps
                    .store
                    .search_batch(&batch, Some(scope), top_k, self.settings.vector_threshold)
                    .await;
                (indexes, found)
            }
        });
        for (indexes, found) in join_all(calls).await {
            for (index, hits) in indexes.into_iter().zip(found?) {
                results[index] = hits;
            }
        }
        Ok(results)
    }

    /// 单查询用 default_top_k，多查询每路用 per_query_top_k。
    fn top_k_for(&self, num_queries: usize) -> usize {
        if num_queries == 1 {
            self.settings.default_top_k
        } else {
            self.settings.per_query_top_k
        }
    }

    /// 精确标识符召回：超出 scope 上限跳过（开启大范围受限模式且不超过它的上限时改走受限 exact），
    /// 超时或失败都降级为空（不影响语义召回）。另返回执行情况供分段观测（`Ran` 的耗时由调用处按墙钟填）。
    async fn recall_exact(&self, query: &str, scope: &[String]) -> ExactRecall {
        let Some(store) = &self.deps.exact_store else {
            return ExactRecall::default();
        };
        let limit = self.settings.exact_max_scope_blobs;
        if limit == 0 {
            return ExactRecall::default();
        }
        if scope.len() > limit {
            if self.large_scope_exact_applies(scope.len()) {
                return self
                    .recall_exact_limited(store.as_ref(), query, scope)
                    .await;
            }
            debug!(
                "Skipping exact recall for scope size {} (limit {})",
                scope.len(),
                limit
            );
            return ExactRecall::ran(Vec::new(), ExactRun::SkippedScope);
        }
        let identifiers = (self.symbol_extractor)(query);
        if identifiers.is_empty() {
            return ExactRecall::default();
        }
        let call = store.search_exact(&identifiers, Some(scope), self.settings.default_top_k);
        let Some(outcome) = self.within_exact_timeout(call).await else {
            warn!("Exact identifier recall timed out; using semantic candidates");
            return ExactRecall::ran(Vec::new(), ExactRun::TimedOut);
        };
        match outcome {
            Ok(hits) => ExactRecall::ran(hits, ExactRun::Ran { ms: 0 }),
            Err(error) => {
                warn!("Exact identifier recall failed; using semantic candidates: {error}");
                ExactRecall::ran(Vec::new(), ExactRun::Failed)
            }
        }
    }

    /// scope 超过 `exact_max_scope_blobs` 时是否改走大范围受限 exact：`exact_large_scope_blobs` 比完整模式上限大、
    /// 且 scope 不超过它。默认 0 = 不走，与此前逐位一致。
    fn large_scope_exact_applies(&self, scope_len: usize) -> bool {
        let large = self.settings.exact_large_scope_blobs;
        large > self.settings.exact_max_scope_blobs && scope_len <= large
    }

    /// 按 `exact_timeout_seconds` 计时（大于 0 时）；超时返回 `None`。
    async fn within_exact_timeout<T>(
        &self,
        call: impl std::future::Future<Output = T>,
    ) -> Option<T> {
        if self.settings.exact_timeout_seconds > 0.0 {
            tokio::time::timeout(
                Duration::from_secs_f64(self.settings.exact_timeout_seconds),
                call,
            )
            .await
            .ok()
        } else {
            Some(call.await)
        }
    }

    /// 大检索范围的受限 exact（openidea 9103 个文件那类仓库）：只用 scope 内定义数不超过
    /// `exact_large_scope_max_definitions` 的高选择性标识符，至多 `exact_large_scope_max_hits` 条。
    /// 不做选择性过滤时，`SSH`、`TODO` 这类缩写会连同小写变体命中几十处 `let ssh = …`、`const todo = …`，
    /// 以固定高分占满送重排的名额（第六轮 openidea Q03、Q24 退化的原因）。
    async fn recall_exact_limited(
        &self,
        store: &dyn ExactSearchStore,
        query: &str,
        scope: &[String],
    ) -> ExactRecall {
        let identifiers = (self.symbol_extractor)(query);
        if identifiers.is_empty() {
            return ExactRecall::default();
        }
        let max_hits = self.settings.exact_large_scope_max_hits;
        let call = store.search_exact_selective(
            &identifiers,
            scope,
            self.settings.exact_large_scope_max_definitions,
            max_hits,
        );
        let limited = |hits: Vec<SearchHit>, run: ExactRun, dropped: usize| ExactRecall {
            hits,
            run,
            limited: true,
            dropped_identifiers: dropped,
        };
        match self.within_exact_timeout(call).await {
            None => {
                warn!("Large-scope exact recall timed out; using semantic candidates");
                limited(Vec::new(), ExactRun::TimedOut, 0)
            }
            Some(Err(error)) => {
                warn!("Large-scope exact recall failed; using semantic candidates: {error}");
                limited(Vec::new(), ExactRun::Failed, 0)
            }
            Some(Ok(found)) => {
                debug!(
                    used = found.used_identifiers,
                    dropped = found.dropped_identifiers,
                    hits = found.hits.len(),
                    "大范围受限 exact"
                );
                // 候选数硬上限由管线再保证一次（存储实现不守约时也不会多占名额）。
                let mut hits = found.hits;
                hits.truncate(max_hits);
                limited(hits, ExactRun::Ran { ms: 0 }, found.dropped_identifiers)
            }
        }
    }

    /// 标识符出现位置召回：只在查询含明确代码线索时运行；超时或失败降级为空。
    /// 返回 `None` 表示通道没有运行（关闭、无存储、无线索），此时整条检索与未引入该通道时一致。
    async fn recall_ident(&self, query: &str, scope: &[String]) -> Option<IdentRecall> {
        if !self.settings.ident_enabled {
            return None;
        }
        let store = self.deps.ident_store.as_ref()?;
        let terms = (self.ident_extractor)(query);
        if terms.is_empty() {
            return None;
        }
        debug!(
            terms = ?terms.iter().map(|t| format!("{}{}", t.text, if t.weak { "(weak)" } else { "" })).collect::<Vec<_>>(),
            "标识符出现位置通道触发"
        );
        let call = store.search_ident(
            &terms,
            scope,
            self.settings.ident_top_k,
            self.settings.ident_max_per_path,
        );
        let outcome = match tokio::time::timeout(
            Duration::from_secs_f64(self.settings.ident_timeout_seconds.max(0.001)),
            call,
        )
        .await
        {
            Ok(result) => result,
            Err(_) => {
                warn!("Identifier occurrence recall timed out; using other channels");
                return Some(IdentRecall {
                    index_pending: Some("超时".to_owned()),
                    ..IdentRecall::default()
                });
            }
        };
        Some(outcome.unwrap_or_else(|error| {
            warn!("Identifier occurrence recall failed; using other channels: {error}");
            IdentRecall {
                index_pending: Some(format!("失败: {error}")),
                ..IdentRecall::default()
            }
        }))
    }

    /// 最终选择保底：rerank 与覆盖度选择都拿原问题比较，命中数多的标识符（SM4 的 4–5 个文件）会占满名额，
    /// 只有一个文件的标识符（BCrypt）、或只有一行 `X.class` 的处理类（GlobalConfigure）被挤掉，
    /// 甚至在 rerank 阶段就被 top_n 截掉。因此保底候选取自出现位置通道自己的排序（定义/处理用法优先，已带正文），
    /// 不依赖 rerank 幸存者：把没入选的保底 chunk 放到候选最前再走同一个选择器
    /// （每文件上限、字符预算、重叠规则都不变），保底名额不超过总名额的一半。
    /// `reserved` 为空（无线索、弱线索、常见词、通道关闭）时原样返回，与未引入保底时逐位一致。
    fn reserve_identifiers(
        &self,
        selector: &CoverageSelector,
        hits: &[SearchHit],
        selected: Vec<SearchHit>,
        reserved: &[ReserveGroup],
    ) -> Vec<SearchHit> {
        self.reserve_identifiers_tracked(selector, hits, selected, reserved)
            .hits
    }

    /// 同 `reserve_identifiers`，另返回 `top_n` 分组里已入选、已计入目标的成员。
    fn reserve_identifiers_tracked(
        &self,
        selector: &CoverageSelector,
        hits: &[SearchHit],
        selected: Vec<SearchHit>,
        reserved: &[ReserveGroup],
    ) -> IdentReserve {
        if reserved.iter().all(|g| g.hits.is_empty()) {
            return IdentReserve {
                hits: selected,
                counted: HashSet::new(),
            };
        }
        let top_k = self.settings.final_select_k;
        let cap = (top_k / 2).max(1);
        let mut present: HashSet<HitKey> = selected.iter().map(search_hit_key).collect();
        let mut forced: Vec<SearchHit> = Vec::new();
        // top_n 分组里已入选、已计入目标的成员：重新选择时必须一并保护，否则补入新成员后可能被选择器挤掉。
        let mut protected: Vec<SearchHit> = Vec::new();
        // 按标识符轮流分配：每轮每组至多补入一个；已入选的候选计数后跳过，继续往后找缺的。
        let mut cursor = vec![0usize; reserved.len()];
        let mut count = vec![0usize; reserved.len()];
        let mut progressed = true;
        while progressed && forced.len() < cap {
            progressed = false;
            for (gi, g) in reserved.iter().enumerate() {
                if forced.len() >= cap {
                    break;
                }
                while count[gi] < g.target && cursor[gi] < g.hits.len() {
                    let h = &g.hits[cursor[gi]];
                    cursor[gi] += 1;
                    let key = search_hit_key(h);
                    if present.contains(&key) {
                        if g.top_n {
                            count[gi] += 1;
                            if let Some(sel) = selected.iter().find(|x| search_hit_key(x) == key) {
                                if !protected.iter().any(|x| search_hit_key(x) == key) {
                                    protected.push(sel.clone());
                                }
                            }
                        }
                        continue;
                    }
                    present.insert(key);
                    forced.push(h.clone());
                    count[gi] += 1;
                    progressed = true;
                    break;
                }
            }
        }
        let counted: HashSet<HitKey> = protected.iter().map(search_hit_key).collect();
        if forced.is_empty() {
            return IdentReserve {
                hits: selected,
                counted,
            };
        }
        let front_keys: HashSet<HitKey> = forced
            .iter()
            .chain(protected.iter())
            .map(search_hit_key)
            .collect();
        let mut ordered: Vec<SearchHit> = forced.clone();
        ordered.extend(protected.iter().cloned());
        ordered.extend(
            hits.iter()
                .filter(|h| !front_keys.contains(&search_hit_key(h)))
                .cloned(),
        );
        let mut out = selector.select(&ordered, top_k);
        // 恢复原有排名顺序：保底项只是「入选」；不在候选里的保底项排在最后。
        let mut rank: HashMap<HitKey, usize> = HashMap::new();
        for (i, h) in forced.iter().enumerate() {
            rank.insert(search_hit_key(h), hits.len() + i);
        }
        for (i, h) in hits.iter().enumerate() {
            rank.insert(search_hit_key(h), i);
        }
        out.sort_by_key(|h| rank.get(&search_hit_key(h)).copied().unwrap_or(usize::MAX));
        debug!(
            forced = ?forced.iter().map(|h| h.path.as_str()).collect::<Vec<_>>(),
            final_paths = ?out.iter().map(|h| h.path.as_str()).collect::<Vec<_>>(),
            "标识符保底"
        );
        IdentReserve { hits: out, counted }
    }

    /// 通道被触发却没能召回：写进审计（阶段 `ident_pending` + 原因），输出层据此加提示行。
    fn note_ident_pending(recall: &IdentRecall, audit: &mut RetrievalAudit) {
        if let Some(reason) = &recall.index_pending {
            audit.ident_pending = Some(reason.clone());
            audit.add_stage("ident_pending", 0);
        }
    }

    fn lexical_active(&self) -> bool {
        self.settings.lexical_enabled && self.deps.lexical_store.is_some()
    }

    /// 词面召回：失败降级为空，不影响其它通道。
    async fn recall_lexical(&self, query: &str, scope: &[String]) -> Vec<SearchHit> {
        let Some(store) = self
            .deps
            .lexical_store
            .as_ref()
            .filter(|_| self.lexical_active())
        else {
            return Vec::new();
        };
        let mut hits = store
            .search_lexical(query, scope, self.settings.lexical_top_k)
            .await
            .unwrap_or_else(|error| {
                warn!("Lexical recall failed; using other channels: {error}");
                Vec::new()
            });
        // 词面命中先按源码优先先验重排：文档/测试里词频再高也不应挤掉实现文件。
        for h in &mut hits {
            h.score *= source_priority_factor(&h.path);
        }
        sort_by_score_desc(&mut hits);
        hits
    }

    /// dense 各路 + 词面一路 + 标识符出现位置一路统一进加权 RRF；后两路都没有命中时与原行为完全一致。
    fn fuse_channels(
        &self,
        dense_lists: Vec<Vec<SearchHit>>,
        lexical_hits: Vec<SearchHit>,
        ident: IdentRecall,
    ) -> Vec<SearchHit> {
        let (lists, tail_weights) = self.channel_lists(dense_lists, lexical_hits, ident);
        if tail_weights.is_empty() {
            return if lists.is_empty() {
                Vec::new()
            } else {
                self.fuse(lists)
            };
        }
        self.fuse_weighted(lists, &tail_weights)
    }

    /// 参与融合的各路与词面/标识符两路的权重（没有命中的通道不参与）。
    fn channel_lists(
        &self,
        mut dense_lists: Vec<Vec<SearchHit>>,
        lexical_hits: Vec<SearchHit>,
        ident: IdentRecall,
    ) -> (Vec<Vec<SearchHit>>, Vec<f64>) {
        let mut tail_weights: Vec<f64> = Vec::new();
        if !lexical_hits.is_empty() {
            dense_lists.push(lexical_hits);
            tail_weights.push(self.settings.lexical_weight);
        }
        if !ident.hits.is_empty() {
            dense_lists.push(ident.hits);
            // 常见词（命中文件占比高）按选择性降权。
            tail_weights.push(self.settings.ident_weight * ident.weight_scale.clamp(0.0, 1.0));
        }
        (dense_lists, tail_weights)
    }

    /// 大检索范围的受限 exact 参与融合：exact 作为一路按 `exact_large_scope_weight` 参与加权 RRF，只决定顺序；
    /// 送重排的名单 = 不含 exact 时的融合结果（`fuse_channels` 原样的 top_k，语义候选一个不少）加上
    /// 只由 exact 召回、不在其中的候选（至多 `exact_large_scope_max_hits` 条，占用 top_k 之外的追加名额）。
    /// exact 候选已在名单里时只按 RRF 提前，不重复计数。返回 `(名单, 追加条数)`。
    ///
    /// 不用固定高分（endpoint 1.0 / definition 0.95）与语义候选比较：那样几十个低价值定义会整体排在前面，
    /// 把正确文件挤出 top_k（第六轮 openidea Q03、Q24）。
    fn fuse_with_limited_exact(
        &self,
        dense_lists: Vec<Vec<SearchHit>>,
        lexical_hits: Vec<SearchHit>,
        ident: IdentRecall,
        exact_hits: Vec<SearchHit>,
    ) -> (Vec<SearchHit>, usize) {
        if exact_hits.is_empty() {
            return (self.fuse_channels(dense_lists, lexical_hits, ident), 0);
        }
        let semantic = self.fuse_channels(dense_lists.clone(), lexical_hits.clone(), ident.clone());
        let protected: HashSet<HitKey> = semantic.iter().map(search_hit_key).collect();
        let exact_keys: HashSet<HitKey> = exact_hits.iter().map(search_hit_key).collect();
        let (mut lists, mut tail_weights) = self.channel_lists(dense_lists, lexical_hits, ident);
        lists.push(exact_hits);
        tail_weights.push(self.settings.exact_large_scope_weight);
        let mut appended = 0;
        let merged: Vec<SearchHit> = self
            .fuse_weighted_limit(lists, &tail_weights, usize::MAX)
            .into_iter()
            .filter(|h| {
                let key = search_hit_key(h);
                if protected.contains(&key) {
                    true
                } else if exact_keys.contains(&key) {
                    appended += 1;
                    true
                } else {
                    false
                }
            })
            .collect();
        (merged, appended)
    }

    fn fuse(&self, result_lists: Vec<Vec<SearchHit>>) -> Vec<SearchHit> {
        self.fuse_weighted(result_lists, &[])
    }

    /// 加权 RRF 融合：原查询权重 1，其余子查询 `query_facet_weight`；分数归一到 [0, 1]。
    /// `tail_weights` 非空时，最后 `tail_weights.len()` 路是词面/标识符召回，依次用这些权重；其余路按原规则。
    fn fuse_weighted(
        &self,
        result_lists: Vec<Vec<SearchHit>>,
        tail_weights: &[f64],
    ) -> Vec<SearchHit> {
        self.fuse_weighted_limit(result_lists, tail_weights, self.settings.default_top_k)
    }

    /// 同 `fuse_weighted`，融合后截取前 `limit` 条（只有一路时原样返回）。
    fn fuse_weighted_limit(
        &self,
        mut result_lists: Vec<Vec<SearchHit>>,
        tail_weights: &[f64],
        limit: usize,
    ) -> Vec<SearchHit> {
        if result_lists.len() == 1 {
            return result_lists.swap_remove(0);
        }
        let rrf_k = f64::from(self.settings.rrf_k);
        let dense_count = result_lists.len().saturating_sub(tail_weights.len());
        let mut weights: Vec<f64> = std::iter::once(1.0)
            .chain(std::iter::repeat_n(
                self.settings.query_facet_weight,
                dense_count.saturating_sub(1),
            ))
            .take(dense_count)
            .collect();
        weights.extend_from_slice(tail_weights);
        let max_score: f64 = weights.iter().map(|w| w / (rrf_k + 1.0)).sum();

        let mut scores: HashMap<HitKey, f64> = HashMap::new();
        let mut first_seen: HashMap<HitKey, usize> = HashMap::new();
        let mut order: Vec<(HitKey, SearchHit)> = Vec::new();
        for (weight, hits) in weights.iter().zip(result_lists) {
            for (index, hit) in hits.into_iter().enumerate() {
                let key = search_hit_key(&hit);
                if !first_seen.contains_key(&key) {
                    first_seen.insert(key.clone(), order.len());
                    order.push((key.clone(), hit));
                }
                *scores.entry(key).or_insert(0.0) += weight / (rrf_k + (index + 1) as f64);
            }
        }
        // order 本身就是首次出现顺序，稳定排序即可得到 (-score, first_seen)。
        let mut fused: Vec<SearchHit> = order
            .into_iter()
            .map(|(key, mut hit)| {
                hit.score = scores.get(&key).copied().unwrap_or(0.0) / max_score;
                hit
            })
            .collect();
        sort_by_score_desc(&mut fused);
        fused.truncate(limit);
        fused
    }

    fn merge_exact_hits(
        &self,
        exact_hits: Vec<SearchHit>,
        semantic_hits: Vec<SearchHit>,
        intent: Option<QueryIntent>,
    ) -> Vec<SearchHit> {
        let top_k = self.settings.default_top_k;
        if intent == Some(QueryIntent::CallChain) && !semantic_hits.is_empty() {
            // 调用链：精确命中只占约 1/3 名额，且分数封顶到锚点，避免挤掉语义召回。
            let semantic_keys: HashSet<HitKey> = semantic_hits.iter().map(search_hit_key).collect();
            let exact_only: Vec<SearchHit> = exact_hits
                .into_iter()
                .filter(|h| !semantic_keys.contains(&search_hit_key(h)))
                .collect();
            let window = top_k.min(
                self.deps
                    .llm_reranker
                    .as_ref()
                    .map_or(top_k, |l| l.max_candidates),
            );
            let reserved = exact_only.len().min((window / 3).max(1));
            let semantic_slots = window.saturating_sub(reserved).max(1);
            let anchor_index = semantic_slots.min(semantic_hits.len()) - 1;
            let anchor_score = semantic_hits[anchor_index].score;
            let mut merged = semantic_hits;
            merged.extend(exact_only.into_iter().take(reserved).map(|mut h| {
                h.score = h.score.min(anchor_score);
                h
            }));
            sort_by_score_desc(&mut merged);
            merged.truncate(top_k);
            return merged;
        }

        let mut merged: Vec<SearchHit> = Vec::new();
        let mut positions: HashMap<HitKey, usize> = HashMap::new();
        for hit in exact_hits.into_iter().chain(semantic_hits) {
            let key = search_hit_key(&hit);
            match positions.get(&key) {
                None => {
                    positions.insert(key, merged.len());
                    merged.push(hit);
                }
                Some(&position) if hit.score > merged[position].score => merged[position] = hit,
                Some(_) => {}
            }
        }
        sort_by_score_desc(&mut merged);
        merged.truncate(top_k);
        merged
    }

    /// 路径索引增强检索：路径索引回答「哪个文件」，内容索引回答「文件里哪一段」，
    /// 按 chunk 粒度合并——路径命中的文件已有内容命中则加权提分，不替换。
    async fn search_with_path_boost(
        &self,
        query: &str,
        scope: &[String],
        strategy: &RetrievalStrategy,
        detected: Option<QueryIntent>,
        cache: &EmbedCache<'_>,
        audit: &mut RetrievalAudit,
    ) -> OceResult<Vec<SearchHit>> {
        info!("Path-boosted search");
        let queries = self.rewrite_queries(query, strategy, audit).await;
        // 与内容分支相同：翻译模式下重排查询带上译文（随之与内容分支一样不做多目标拆分）。
        let rerank_hint = self.translate_rerank_hint(&queries, strategy);

        // 路径索引与内容索引共用改写变体，并发召回；同一文本的 embedding 只算一次。
        let mut variants: Vec<String> = vec![query.to_owned()];
        for q in &queries {
            if !variants.contains(q) {
                variants.push(q.clone());
            }
        }
        let t = Instant::now();
        let path_fut = self.recall_paths(&variants, scope, cache);
        let content_fut = self.recall_dense(&queries, scope, cache);
        let lexical_fut = self.recall_lexical(query, scope);
        let ident_fut = self.recall_ident(query, scope);
        let (path_scores, content_lists, lexical_hits, ident_recall) =
            futures::join!(path_fut, content_fut, lexical_fut, ident_fut);
        audit.add_stage("dense", elapsed_ms(t));
        let ident_recall = ident_recall.unwrap_or_default();
        Self::note_ident_pending(&ident_recall, audit);
        let reserve = ident_recall.reserved.clone();

        let content_hits = match content_lists {
            Ok(lists) => self.fuse_channels(lists, lexical_hits, ident_recall),
            // 路径索引有结果时内容检索失败可降级；两边都没有就必须把错误交还调用方。
            Err(error) if !path_scores.is_empty() => {
                warn!("Content search failed: {error}");
                Vec::new()
            }
            Err(error) => return Err(error),
        };

        let t = Instant::now();
        let hits = if path_scores.is_empty() {
            content_hits
        } else {
            self.merge_path_and_content(&path_scores, content_hits)
                .await
        };
        audit.add_stage("fuse", elapsed_ms(t));

        self.finish(
            query,
            hits,
            strategy,
            path_query_priority_factor,
            None,
            detected,
            rerank_hint.as_deref(),
            &reserve,
            audit,
        )
        .await
    }

    /// 每个变体检索一次路径索引，每个 blob 取最高路径分；失败降级为空。
    async fn recall_paths(
        &self,
        variants: &[String],
        scope: &[String],
        cache: &EmbedCache<'_>,
    ) -> BTreeMap<String, f64> {
        let mut scores: BTreeMap<String, f64> = BTreeMap::new();
        let Some(path_store) = &self.deps.path_store else {
            return scores;
        };
        let results = join_all(variants.iter().map(|variant| async move {
            let vector = cache.embed_query(variant).await?;
            path_store
                .search_paths(&vector, Some(scope), PATH_TOP_K)
                .await
        }))
        .await;
        for result in results {
            match result {
                Ok(found) => {
                    for r in found {
                        let entry = scores.entry(r.blob_name).or_insert(f64::NEG_INFINITY);
                        if r.score > *entry {
                            *entry = r.score;
                        }
                    }
                }
                Err(error) => {
                    warn!("Path index search failed: {error}, falling back to content-only")
                }
            }
        }
        scores
    }

    async fn merge_path_and_content(
        &self,
        path_scores: &BTreeMap<String, f64>,
        content_hits: Vec<SearchHit>,
    ) -> Vec<SearchHit> {
        let weight = self.settings.path_boost_weight;
        let mut covered: HashSet<String> = HashSet::new();
        let mut merged: Vec<SearchHit> = Vec::with_capacity(content_hits.len());
        for mut hit in content_hits {
            if let Some(boost) = path_scores.get(&hit.blob_name) {
                covered.insert(hit.blob_name.clone());
                hit.score += weight * boost;
            }
            merged.push(hit);
        }

        // 内容召回完全没覆盖的文件才回填首个 chunk，保住纯文件名查询的召回；一次批量查询。
        let missing: Vec<String> = path_scores
            .keys()
            .filter(|n| !covered.contains(*n))
            .cloned()
            .collect();
        if !missing.is_empty() {
            if let Some(lookup) = &self.deps.chunk_lookup {
                match lookup.first_chunks(&missing).await {
                    Ok(chunks) => {
                        let mut filled: HashSet<String> = HashSet::new();
                        for chunk in chunks {
                            let Some(score) = path_scores.get(&chunk.blob_name) else {
                                continue;
                            };
                            if !filled.insert(chunk.blob_name.clone()) {
                                continue;
                            }
                            merged.push(SearchHit {
                                blob_name: chunk.blob_name,
                                path: chunk.path,
                                content: chunk.content,
                                score: *score,
                                content_hash: chunk.content_hash,
                                start_line: chunk.start_line,
                                end_line: chunk.end_line,
                            });
                        }
                    }
                    Err(error) => warn!("Failed to fetch content for paths: {error}"),
                }
            }
        }
        sort_by_score_desc(&mut merged);
        merged
    }
}

/// 子问题保底的「最小改动插入」：各组轮流，每组沿自己的名次往下走，直到凑够 `target` 个已在结果里或已插入的成员。
/// 与已选片段相同、或同文件且重叠达到阈值的算已在。需要插入时挤掉一个未受保护的片段：插入片段所在文件已达单文件上限，
/// 挤掉该文件里按合并顺序最靠后的；否则名额已满时，先挤所在文件已选了不止一段的片段里按合并顺序最靠后的，
/// 没有这类片段再挤全局最靠后的。插入后超出字符预算就按同样的先后继续挤，
/// 挤不动（只剩受保护的）就放弃这次插入、试本组的下一名。受保护的：`protected` 初值（标识符保底新补入的、
/// `top_n` 分组里已入选并计入目标的），
/// 以及本次各组已计数或已插入的。插入总数不超过 `budget`。
fn insert_split_reserves(
    selector: &CoverageSelector,
    result: &mut Vec<SearchHit>,
    groups: &[ReserveGroup],
    mut protected: HashSet<HitKey>,
    position: &HashMap<HitKey, usize>,
    budget: usize,
    top_k: usize,
) {
    let mut cursor = vec![0usize; groups.len()];
    let mut count = vec![0usize; groups.len()];
    let mut inserted = 0usize;
    let mut progressed = true;
    while progressed && inserted < budget {
        progressed = false;
        for (gi, g) in groups.iter().enumerate() {
            if inserted >= budget {
                break;
            }
            while count[gi] < g.target && cursor[gi] < g.hits.len() {
                let h = &g.hits[cursor[gi]];
                cursor[gi] += 1;
                let key = search_hit_key(h);
                let present = result.iter().find(|x| {
                    search_hit_key(x) == key
                        || (x.path == h.path
                            && selector.overlaps_selected(h, std::slice::from_ref(x)))
                });
                if let Some(present) = present {
                    protected.insert(search_hit_key(present));
                    count[gi] += 1;
                    continue;
                }
                if try_insert(selector, result, h, &protected, position, top_k) {
                    protected.insert(key);
                    count[gi] += 1;
                    inserted += 1;
                    progressed = true;
                    break;
                }
            }
        }
    }
}

/// 把 `h` 插入 `result`（规则见 `insert_split_reserves`）；挤掉的片段由插入片段占住它的位置。插不进去时 `result` 不变。
fn try_insert(
    selector: &CoverageSelector,
    result: &mut Vec<SearchHit>,
    h: &SearchHit,
    protected: &HashSet<HitKey>,
    position: &HashMap<HitKey, usize>,
    top_k: usize,
) -> bool {
    let rank = |x: &SearchHit| {
        position
            .get(&search_hit_key(x))
            .copied()
            .unwrap_or(usize::MAX)
    };
    let latest = |result: &[SearchHit], pick: &dyn Fn(&SearchHit) -> bool| {
        result
            .iter()
            .enumerate()
            .filter(|(_, x)| pick(x) && !protected.contains(&search_hit_key(x)))
            .max_by_key(|(_, x)| rank(x))
            .map(|(i, _)| i)
    };
    // 先挤所在文件已选了不止一段的（每个文件尽量留一段，与选择器第一轮的思路一致），没有再挤全局最靠后的。
    let surplus_first = |result: &[SearchHit], pick: &dyn Fn(&SearchHit) -> bool| {
        latest(result, &|x| {
            pick(x) && result.iter().filter(|y| y.path == x.path).count() > 1
        })
        .or_else(|| latest(result, pick))
    };
    let snapshot = result.clone();
    let same_path = result.iter().filter(|x| x.path == h.path).count();
    let victim = if same_path >= selector.max_per_path {
        match latest(result, &|x| x.path == h.path) {
            Some(i) => Some(i),
            None => return false,
        }
    } else if result.len() >= top_k {
        match surplus_first(result, &|_| true) {
            Some(i) => Some(i),
            None => return false,
        }
    } else {
        None
    };
    match victim {
        Some(i) => result[i] = h.clone(),
        None => result.push(h.clone()),
    }
    let key = search_hit_key(h);
    let chars = |r: &[SearchHit]| r.iter().map(|x| x.content.chars().count()).sum::<usize>();
    while result.len() > 1 && chars(result) > selector.max_chars {
        match surplus_first(result, &|x| search_hit_key(x) != key) {
            Some(i) => {
                result.remove(i);
            }
            None => {
                *result = snapshot;
                return false;
            }
        }
    }
    true
}

/// 最终列表里出现在候选列表 `hits` 中的片段，按它们在 `hits` 里的位置稳定重排、放回它们原来占的位置；
/// 不在 `hits` 里的（标识符通道补进来、没经过重排的）位置不动。
fn order_like_candidates(mut selected: Vec<SearchHit>, hits: &[SearchHit]) -> Vec<SearchHit> {
    let mut rank: HashMap<HitKey, usize> = HashMap::with_capacity(hits.len());
    for (i, h) in hits.iter().enumerate() {
        rank.entry(search_hit_key(h)).or_insert(i);
    }
    let slots: Vec<usize> = (0..selected.len())
        .filter(|&i| rank.contains_key(&search_hit_key(&selected[i])))
        .collect();
    let mut members: Vec<SearchHit> = slots.iter().map(|&i| selected[i].clone()).collect();
    members.sort_by_key(|h| rank.get(&search_hit_key(h)).copied().unwrap_or(usize::MAX));
    for (slot, h) in slots.into_iter().zip(members) {
        selected[slot] = h;
    }
    selected
}

/// 按 `score × 路径因子` 稳定重排（只重排，不改分数）。
fn apply_source_priority(mut hits: Vec<SearchHit>, factor: fn(&str) -> f64) -> Vec<SearchHit> {
    hits.sort_by(|a, b| {
        (b.score * factor(&b.path))
            .partial_cmp(&(a.score * factor(&a.path)))
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    hits
}
