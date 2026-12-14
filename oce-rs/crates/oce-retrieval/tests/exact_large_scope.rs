//! 大检索范围的受限 exact（`RETRIEVAL_EXACT_LARGE_SCOPE_*`）：固定数据复现「大量 exact 命中挤掉语义候选」，
//! 并证明受限模式下语义候选全部留在送重排的名单里、默认配置与此前逐位一致。
//!
//! 数据按第六轮 openidea Q03（「SSH 连接里 SFTP 文件传输的实现在哪个文件？」，期望 `crates/ide-ssh/src/sftp.rs`）缩小而来：
//! 问句里的 `SSH`、`SFTP` 被当作标识符，符号表连同小写变体命中 40 处 `let ssh = …`（定义模式把局部变量也记成定义）、
//! 1 处 `const SSH`、2 处 `sftp`。

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use oce_config::RetrievalSettings;
use oce_core::errors::OceResult;
use oce_core::intent::QueryIntent;
use oce_core::ports::{Embedder, ExactSearchStore, RerankOutcome, Reranker, SearchStore};
use oce_core::search::{SearchHit, SelectiveExact};
use oce_retrieval::{ExactRun, RetrievalDeps, RetrievalPipeline, SearchOutcome};

const Q03: &str = "SSH 连接里 SFTP 文件传输的实现在哪个文件？";
const TARGET: &str = "crates/ide-ssh/src/sftp.rs";
const SESSION: &str = "crates/ide-ssh/src/session.rs";
const TESTING: &str = "crates/ide-ssh/src/testing.rs";

fn hit(path: &str, start: u32, end: u32, score: f64) -> SearchHit {
    SearchHit {
        blob_name: format!("blob:{path}"),
        path: path.to_owned(),
        content: format!("content of {path} {start}-{end}"),
        score,
        content_hash: format!("h-{path}-{start}"),
        start_line: start,
        end_line: end,
    }
}

/// 送重排名单里一条候选的标识：`路径:起始行`。
fn label(h: &SearchHit) -> String {
    format!("{}:{}", h.path, h.start_line)
}

struct ConstEmbedder;

#[async_trait]
impl Embedder for ConstEmbedder {
    async fn embed_documents(&self, texts: &[String]) -> OceResult<Vec<Vec<f32>>> {
        Ok(texts.iter().map(|_| vec![1.0, 0.0]).collect())
    }
    async fn embed_query(&self, _text: &str) -> OceResult<Vec<f32>> {
        Ok(vec![1.0, 0.0])
    }
}

/// 语义召回：固定 30 条（目标文件排第 4），只返回范围内的 blob。
struct DenseStore(Vec<SearchHit>);

#[async_trait]
impl SearchStore for DenseStore {
    async fn search(
        &self,
        _query: &str,
        _query_vector: &[f32],
        allowed_blob_names: Option<&[String]>,
        top_k: usize,
        _vector_threshold: f64,
    ) -> OceResult<Vec<SearchHit>> {
        Ok(self
            .0
            .iter()
            .filter(|h| allowed_blob_names.is_none_or(|a| a.contains(&h.blob_name)))
            .take(top_k)
            .cloned()
            .collect())
    }
}

fn semantic_hits() -> Vec<SearchHit> {
    let mut paths: Vec<(String, u32)> = vec![
        (SESSION.to_owned(), 1),
        ("crates/ide-ssh/src/lib.rs".to_owned(), 1),
        ("crates/ide-remote/src/service.rs".to_owned(), 1),
        (TARGET.to_owned(), 1),
        // 与 exact 的 `let sftp = …` 是同一个片段：受限模式下只提前、不算追加。
        (TESTING.to_owned(), 230),
    ];
    paths.extend((5..30).map(|i| (format!("src/sem{i}.rs"), 1)));
    paths
        .iter()
        .enumerate()
        .map(|(i, (p, start))| hit(p, *start, start + 30, 0.62 - 0.01 * i as f64))
        .collect()
}

/// 符号表假实现：口径与 `SymbolSearchStore` 相同（用户写法 + 小写变体，变体扣 0.05，同一位置取最高分，
/// 分数降序、同分按位置排），`search_exact_selective` 用端口的默认实现（逐个标识符探测）。
struct SymbolTable {
    defs: Vec<(String, SearchHit)>,
    delay: Duration,
    calls: Mutex<usize>,
}

impl SymbolTable {
    fn new(defs: Vec<(&str, SearchHit)>) -> Self {
        Self {
            defs: defs.into_iter().map(|(id, h)| (id.to_owned(), h)).collect(),
            delay: Duration::ZERO,
            calls: Mutex::new(0),
        }
    }
}

#[async_trait]
impl ExactSearchStore for SymbolTable {
    async fn search_exact(
        &self,
        identifiers: &[String],
        allowed_blob_names: Option<&[String]>,
        top_k: usize,
    ) -> OceResult<Vec<SearchHit>> {
        *self.calls.lock().unwrap() += 1;
        tokio::time::sleep(self.delay).await;
        let exact: HashSet<&str> = identifiers.iter().map(String::as_str).collect();
        let lower: HashSet<String> = identifiers.iter().map(|s| s.to_lowercase()).collect();
        let found = self.defs.iter().filter_map(|(id, h)| {
            let in_scope = allowed_blob_names.is_none_or(|a| a.contains(&h.blob_name));
            let score = if exact.contains(id.as_str()) {
                0.95
            } else if lower.contains(id) {
                0.90
            } else {
                return None;
            };
            in_scope.then(|| SearchHit { score, ..h.clone() })
        });
        Ok(SelectiveExact::merge_hits(found, top_k))
    }
}

fn q03_symbols() -> SymbolTable {
    let mut defs: Vec<(&str, SearchHit)> = (0..40)
        .map(|i| {
            (
                "ssh",
                hit(
                    &format!("crates/ide-db/tests/integration/db{i}.rs"),
                    10,
                    40,
                    0.0,
                ),
            )
        })
        .collect();
    defs.push((
        "SSH",
        hit("src/features/project-tree/selectIn.test.ts", 20, 40, 0.0),
    ));
    defs.push(("sftp", hit(SESSION, 390, 420, 0.0)));
    defs.push(("sftp", hit(TESTING, 230, 260, 0.0)));
    SymbolTable::new(defs)
}

/// 模拟真实重排：记录每次收到的名单；只留下相关文件（其余低于 `min_score` 被淘汰）。
struct OracleReranker {
    relevant: Vec<&'static str>,
    seen: Mutex<Vec<Vec<String>>>,
}

impl OracleReranker {
    fn q03() -> Arc<Self> {
        Arc::new(Self {
            relevant: vec![TARGET, SESSION, "crates/ide-ssh/src/lib.rs"],
            seen: Mutex::new(Vec::new()),
        })
    }
    fn inputs(&self) -> Vec<Vec<String>> {
        self.seen.lock().unwrap().clone()
    }
}

#[async_trait]
impl Reranker for OracleReranker {
    async fn rerank(&self, _query: &str, hits: Vec<SearchHit>) -> OceResult<Vec<SearchHit>> {
        self.seen
            .lock()
            .unwrap()
            .push(hits.iter().map(label).collect());
        let mut out: Vec<SearchHit> = hits
            .into_iter()
            .filter_map(|h| {
                let rank = self.relevant.iter().position(|p| *p == h.path)?;
                Some(SearchHit {
                    score: 0.9 - 0.1 * rank as f64,
                    ..h
                })
            })
            .collect();
        out.sort_by(|a, b| b.score.total_cmp(&a.score));
        Ok(out)
    }
    async fn rerank_checked(&self, query: &str, hits: Vec<SearchHit>) -> OceResult<RerankOutcome> {
        Ok(RerankOutcome {
            hits: self.rerank(query, hits).await?,
            scored: true,
        })
    }
}

/// 名单里的全部 blob（语义 30 条 + 40 个噪声文件 + `selectIn.test.ts`，共 71 个）。
fn scope() -> Vec<String> {
    let mut names: Vec<String> = semantic_hits()
        .iter()
        .map(|h| h.blob_name.clone())
        .collect();
    names.extend(q03_symbols().defs.iter().map(|(_, h)| h.blob_name.clone()));
    names.sort();
    names.dedup();
    names
}

/// 单路语义召回（不拆子查询），默认 top_k = 30。
fn base_settings() -> RetrievalSettings {
    RetrievalSettings {
        query_decomposition_enabled: false,
        ..RetrievalSettings::default()
    }
}

/// 完整模式上限 50（小于 71 个 blob 的范围），受限模式上限 1000。
fn limited_settings() -> RetrievalSettings {
    RetrievalSettings {
        exact_max_scope_blobs: 50,
        exact_large_scope_blobs: 1_000,
        ..base_settings()
    }
}

struct Run {
    outcome: SearchOutcome,
    rerank_inputs: Vec<Vec<String>>,
}

async fn run(settings: RetrievalSettings, exact: Option<SymbolTable>) -> Run {
    let reranker = OracleReranker::q03();
    let deps = RetrievalDeps {
        embedder: Arc::new(ConstEmbedder),
        store: Arc::new(DenseStore(semantic_hits())),
        exact_store: exact.map(|e| Arc::new(e) as Arc<dyn ExactSearchStore>),
        path_store: None,
        lexical_store: None,
        ident_store: None,
        chunk_lookup: None,
        reranker: reranker.clone(),
        llm_reranker: None,
        rewriter: None,
        intent_resolver: None,
    };
    let outcome = RetrievalPipeline::new(deps, settings, false)
        .with_rerank_split_targets(false)
        .search_with_intent(Q03, &scope(), QueryIntent::Symbol)
        .await
        .unwrap();
    Run {
        outcome,
        rerank_inputs: reranker.inputs(),
    }
}

fn semantic_labels() -> Vec<String> {
    semantic_hits().iter().map(label).collect()
}

fn final_paths(run: &Run) -> Vec<&str> {
    run.outcome.hits.iter().map(|h| h.path.as_str()).collect()
}

/// 复现：完整模式（相当于第六轮把上限放到 20000）下 exact 以固定高分（0.95 / 0.90）整体排在语义候选（0.62 以下）前面，
/// 送重排的 30 个名额全是 `let ssh = …` 这类噪声，目标文件根本没进重排；重排全部淘汰后回退融合顺序，结果全是噪声。
#[tokio::test]
async fn full_mode_exact_crowds_semantic_candidates_out_of_rerank() {
    let full = run(
        RetrievalSettings {
            exact_max_scope_blobs: 1_000,
            ..base_settings()
        },
        Some(q03_symbols()),
    )
    .await;
    let input = &full.rerank_inputs[0];
    assert_eq!(input.len(), 30);
    let semantic: HashSet<String> = semantic_labels().into_iter().collect();
    assert_eq!(
        input.iter().filter(|l| semantic.contains(*l)).count(),
        0,
        "{input:?}"
    );
    assert!(!input.iter().any(|l| l.starts_with(TARGET)));
    assert!(!final_paths(&full).contains(&TARGET));
    assert!(
        final_paths(&full)
            .iter()
            .all(|p| p.starts_with("crates/ide-db/tests/") || p.ends_with("selectIn.test.ts"))
    );
    let seg = &full.outcome.audit.segments;
    assert!(matches!(seg.exact, ExactRun::Ran { .. }));
    assert!(!seg.exact_limited);
    assert_eq!(seg.exact_hits, 30);
}

/// 受限模式：`SSH`（连同 `ssh` 41 处定义）低选择性被跳过，`SFTP` 的两处保留；语义 30 条全部在送重排的名单里，
/// 只追加 1 条只由 exact 召回的片段（另一处与语义候选重合，只提前），目标文件进入最终结果。
#[tokio::test]
async fn limited_mode_keeps_every_semantic_candidate_in_rerank() {
    let limited = run(limited_settings(), Some(q03_symbols())).await;
    let input = &limited.rerank_inputs[0];
    let semantic = semantic_labels();
    for label in &semantic {
        assert!(
            input.contains(label),
            "语义候选 {label} 不在送重排名单里：{input:?}"
        );
    }
    assert_eq!(input.len(), semantic.len() + 1);
    assert!(input.contains(&format!("{SESSION}:390")));
    // exact 一路按 RRF 参与排序：与语义重合的 `let sftp` 片段两路相加排到最前。
    assert_eq!(input[0], format!("{TESTING}:230"));
    assert!(final_paths(&limited).contains(&TARGET));

    let seg = &limited.outcome.audit.segments;
    assert!(matches!(seg.exact, ExactRun::Ran { .. }));
    assert!(seg.exact_limited);
    assert_eq!(seg.exact_hits, 2);
    assert_eq!(seg.exact_dropped_identifiers, 1);
    assert_eq!(seg.exact_appended, 1);
    assert_eq!(seg.rerank_candidates, Some(31));
}

/// 默认配置（受限模式关闭）：范围超过完整模式上限就跳过 exact，送重排的名单与没有 exact 通道时逐位相同。
#[tokio::test]
async fn default_off_matches_pipeline_without_exact() {
    let settings = RetrievalSettings {
        exact_max_scope_blobs: 50,
        ..base_settings()
    };
    assert_eq!(settings.exact_large_scope_blobs, 0);
    let off = run(settings.clone(), Some(q03_symbols())).await;
    let none = run(settings, None).await;
    assert_eq!(off.rerank_inputs, none.rerank_inputs);
    assert_eq!(off.rerank_inputs[0], semantic_labels());
    assert_eq!(off.outcome.hits, none.outcome.hits);
    let seg = &off.outcome.audit.segments;
    assert_eq!(seg.exact, ExactRun::SkippedScope);
    assert!(!seg.exact_limited);
    assert_eq!((seg.exact_hits, seg.exact_appended), (0, 0));

    // 完整模式关闭（上限 0）时受限模式也不生效。
    let disabled = run(
        RetrievalSettings {
            exact_max_scope_blobs: 0,
            ..limited_settings()
        },
        Some(q03_symbols()),
    )
    .await;
    assert_eq!(disabled.rerank_inputs, none.rerank_inputs);
    assert_eq!(disabled.outcome.audit.segments.exact, ExactRun::NotRun);
    // 受限上限不大于完整模式上限：不生效，照旧跳过。
    let not_larger = run(
        RetrievalSettings {
            exact_max_scope_blobs: 50,
            exact_large_scope_blobs: 50,
            ..base_settings()
        },
        Some(q03_symbols()),
    )
    .await;
    assert_eq!(not_larger.rerank_inputs, none.rerank_inputs);
    assert_eq!(
        not_larger.outcome.audit.segments.exact,
        ExactRun::SkippedScope
    );
    // 范围超过受限上限：照旧跳过。
    let over = run(
        RetrievalSettings {
            exact_large_scope_blobs: 60,
            ..limited_settings()
        },
        Some(q03_symbols()),
    )
    .await;
    assert_eq!(over.rerank_inputs, none.rerank_inputs);
    assert_eq!(over.outcome.audit.segments.exact, ExactRun::SkippedScope);
}

/// 范围不超过完整模式上限时，开启受限模式不改变任何东西（完整模式逐位一致）。
#[tokio::test]
async fn full_mode_is_unchanged_when_limited_mode_is_enabled() {
    let full = RetrievalSettings {
        exact_max_scope_blobs: 1_000,
        ..base_settings()
    };
    let before = run(full.clone(), Some(q03_symbols())).await;
    let after = run(
        RetrievalSettings {
            exact_large_scope_blobs: 20_000,
            exact_large_scope_max_hits: 3,
            exact_large_scope_max_definitions: 1,
            exact_large_scope_weight: 4.0,
            ..full
        },
        Some(q03_symbols()),
    )
    .await;
    assert_eq!(before.rerank_inputs, after.rerank_inputs);
    assert_eq!(before.outcome.hits, after.outcome.hits);
    assert_eq!(
        before.outcome.audit.segments.exact_hits,
        after.outcome.audit.segments.exact_hits
    );
    assert!(!after.outcome.audit.segments.exact_limited);
}

fn many_identifiers(_: &str) -> Vec<String> {
    (0..10).map(|i| format!("id{i}")).collect()
}

/// 很多个高选择性标识符（10 个 × 每个 3 处，都在范围内）一共 30 条 exact 候选：只追加 `max_hits` 条，语义候选一个不少。
#[tokio::test]
async fn many_selective_identifiers_in_scope_append_at_most_max_hits() {
    let defs: Vec<(String, SearchHit)> = (0..10)
        .flat_map(|i| {
            (0..3).map(move |j| {
                (
                    format!("id{i}"),
                    hit(&format!("src/def{i}_{j}.rs"), 1, 20, 0.0),
                )
            })
        })
        .collect();
    let mut names = scope();
    names.extend(defs.iter().map(|(_, h)| h.blob_name.clone()));
    for max_hits in [3usize, 5, 8] {
        let reranker = OracleReranker::q03();
        let deps = RetrievalDeps {
            embedder: Arc::new(ConstEmbedder),
            store: Arc::new(DenseStore(semantic_hits())),
            exact_store: Some(Arc::new(SymbolTable {
                defs: defs.clone(),
                delay: Duration::ZERO,
                calls: Mutex::new(0),
            })),
            path_store: None,
            lexical_store: None,
            ident_store: None,
            chunk_lookup: None,
            reranker: reranker.clone(),
            llm_reranker: None,
            rewriter: None,
            intent_resolver: None,
        };
        let out = RetrievalPipeline::new(
            deps,
            RetrievalSettings {
                exact_large_scope_max_hits: max_hits,
                ..limited_settings()
            },
            false,
        )
        .with_rerank_split_targets(false)
        .with_symbol_extractor(many_identifiers)
        .search_with_intent(Q03, &names, QueryIntent::Symbol)
        .await
        .unwrap();
        let input = &reranker.inputs()[0];
        for label in semantic_labels() {
            assert!(input.contains(&label), "max_hits={max_hits}: {label}");
        }
        assert_eq!(input.len(), 30 + max_hits, "max_hits={max_hits}");
        let seg = &out.audit.segments;
        assert_eq!((seg.exact_hits, seg.exact_appended), (max_hits, max_hits));
        assert_eq!(seg.exact_dropped_identifiers, 0);
    }
}

/// 权重只决定顺序：权重 0 时只追加在最后、不提前已有候选；名单里的成员与默认权重相同。
#[tokio::test]
async fn weight_only_changes_the_order() {
    let zero = run(
        RetrievalSettings {
            exact_large_scope_weight: 0.0,
            ..limited_settings()
        },
        Some(q03_symbols()),
    )
    .await;
    let default = run(limited_settings(), Some(q03_symbols())).await;
    let zero_input = &zero.rerank_inputs[0];
    assert_eq!(zero_input.last(), Some(&format!("{SESSION}:390")));
    assert_eq!(zero_input[..30], semantic_labels()[..]);
    let as_set = |v: &Vec<String>| v.iter().cloned().collect::<HashSet<_>>();
    assert_eq!(as_set(zero_input), as_set(&default.rerank_inputs[0]));
    assert_ne!(zero_input, &default.rerank_inputs[0]);
}

/// 原样返回候选、报告「未评分」的重排器（重排关闭 / 降级）：记下每次收到的完整候选。
struct PassThroughReranker {
    seen: Mutex<Vec<Vec<SearchHit>>>,
}

#[async_trait]
impl Reranker for PassThroughReranker {
    async fn rerank(&self, _query: &str, hits: Vec<SearchHit>) -> OceResult<Vec<SearchHit>> {
        self.seen.lock().unwrap().push(hits.clone());
        Ok(hits)
    }
    async fn rerank_checked(&self, query: &str, hits: Vec<SearchHit>) -> OceResult<RerankOutcome> {
        Ok(RerankOutcome {
            hits: self.rerank(query, hits).await?,
            scored: false,
        })
    }
}

async fn run_unscored(
    settings: RetrievalSettings,
    exact: Option<SymbolTable>,
) -> (SearchOutcome, Vec<SearchHit>) {
    let reranker = Arc::new(PassThroughReranker {
        seen: Mutex::new(Vec::new()),
    });
    let deps = RetrievalDeps {
        embedder: Arc::new(ConstEmbedder),
        store: Arc::new(DenseStore(semantic_hits())),
        exact_store: exact.map(|e| Arc::new(e) as Arc<dyn ExactSearchStore>),
        path_store: None,
        lexical_store: None,
        ident_store: None,
        chunk_lookup: None,
        reranker: reranker.clone(),
        llm_reranker: None,
        rewriter: None,
        intent_resolver: None,
    };
    let outcome = RetrievalPipeline::new(deps, settings, false)
        .with_rerank_split_targets(false)
        .search_with_intent(Q03, &scope(), QueryIntent::Symbol)
        .await
        .unwrap();
    let input = reranker.seen.lock().unwrap()[0].clone();
    (outcome, input)
}

/// 权重 0（审阅 P2-8）：只有一路语义召回时，原融合结果的顺序与分数都不能因为多了 exact 一路而被 RRF 改写
/// （否则 0.62 会被归一成 1.0）；只在末尾追加去重后的 exact 候选（分数 0）。重排关闭 / 降级时按
/// `confidence_floor` 过滤后的最终结果与没有 exact 时逐字段相同。
#[tokio::test]
async fn zero_weight_keeps_semantic_scores_and_filtered_result() {
    let settings = RetrievalSettings {
        exact_large_scope_weight: 0.0,
        confidence_floor: 0.6,
        ..limited_settings()
    };
    let (zero, zero_input) = run_unscored(settings.clone(), Some(q03_symbols())).await;
    let (none, none_input) = run_unscored(settings, None).await;
    // 送重排名单：前面与没有 exact 时逐字段相同（含分数），末尾只多 1 条只由 exact 召回的候选。
    assert_eq!(none_input.len(), 30);
    assert_eq!(zero_input.len(), none_input.len() + 1);
    assert_eq!(zero_input[..none_input.len()], none_input[..]);
    let appended = zero_input.last().unwrap();
    assert_eq!(label(appended), format!("{SESSION}:390"));
    assert_eq!(appended.score, 0.0);
    // 与语义候选重合的 `let sftp` 片段不重复、分数不变。
    let overlap: Vec<&SearchHit> = zero_input
        .iter()
        .filter(|h| label(h) == format!("{TESTING}:230"))
        .collect();
    assert_eq!(overlap.len(), 1);
    assert!((overlap[0].score - 0.58).abs() < 1e-9, "{:?}", overlap[0]);
    // 最终结果（未评分 → confidence_floor 过滤）完全相同。
    assert!(!none.hits.is_empty());
    assert_eq!(zero.hits, none.hits);
    let seg = &zero.audit.segments;
    assert!(seg.exact_limited);
    assert_eq!(seg.exact_appended, 1);
}

/// 受限 exact 超时：降级为纯语义名单，观测记为受限模式的超时。
#[tokio::test]
async fn limited_mode_timeout_degrades_to_semantic() {
    let mut slow = q03_symbols();
    slow.delay = Duration::from_secs(5);
    let out = run(
        RetrievalSettings {
            exact_timeout_seconds: 0.05,
            ..limited_settings()
        },
        Some(slow),
    )
    .await;
    assert_eq!(out.rerank_inputs[0], semantic_labels());
    let seg = &out.outcome.audit.segments;
    assert_eq!(seg.exact, ExactRun::TimedOut);
    assert!(seg.exact_limited);
    assert_eq!(seg.exact_hits, 0);
}
