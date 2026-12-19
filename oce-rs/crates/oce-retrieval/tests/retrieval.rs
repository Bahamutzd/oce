//! 检索管线测试：全部使用内存假实现；意图通过 `search_with_intent` 指定，不依赖规则判定结果。

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use oce_config::RetrievalSettings;
use oce_core::chunk::LocatedChunk;
use oce_core::errors::{OceError, OceResult};
use oce_core::intent::QueryIntent;
use oce_core::ports::{
    ChatMessage, ChunkLookup, Embedder, ExactSearchStore, IdentSearchStore, LLMClient,
    NoopReranker, PathSearchStore, RerankOutcome, Reranker, SearchStore,
};
use oce_core::search::{IdentRecall, IdentTerm, PathSearchResult, ReserveGroup, SearchHit};
use oce_retrieval::selector::CoverageSelector;
use oce_retrieval::{
    ExactRun, IDENT_PENDING_NOTICE, LLMReranker, QueryRewriter, RetrievalDeps, RetrievalPipeline,
    RetrievalSegments, SegmentStats, asks_for_http_endpoint, defines_http_handler,
    format_retrieval, format_retrieval_with_notice, promote_http_handlers, source_priority_factor,
};
use serde_json::Value;

// ---------------------------------------------------------------------------
// 假实现
// ---------------------------------------------------------------------------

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

#[derive(Default)]
struct HashEmbedder {
    calls: Mutex<Vec<String>>,
}

impl HashEmbedder {
    fn count(&self, text: &str) -> usize {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|t| *t == text)
            .count()
    }
}

#[async_trait]
impl Embedder for HashEmbedder {
    async fn embed_documents(&self, texts: &[String]) -> OceResult<Vec<Vec<f32>>> {
        Ok(texts.iter().map(|t| hash_vec(t)).collect())
    }
    async fn embed_query(&self, text: &str) -> OceResult<Vec<f32>> {
        self.calls.lock().unwrap().push(text.to_owned());
        // 让出调度，使并发请求同一文本时能暴露缓存缺陷。
        tokio::time::sleep(Duration::from_millis(5)).await;
        Ok(hash_vec(text))
    }
}

fn hash_vec(text: &str) -> Vec<f32> {
    let mut v = vec![0f32; 4];
    for (i, b) in text.bytes().enumerate() {
        v[i % 4] += f32::from(b) / 255.0;
    }
    v
}

#[derive(Default)]
struct FakeStore {
    by_query: HashMap<String, Vec<SearchHit>>,
    default: Vec<SearchHit>,
    delay: Duration,
    calls: Mutex<Vec<(String, usize)>>,
}

#[async_trait]
impl SearchStore for FakeStore {
    async fn search(
        &self,
        query: &str,
        _query_vector: &[f32],
        allowed_blob_names: Option<&[String]>,
        top_k: usize,
        _vector_threshold: f64,
    ) -> OceResult<Vec<SearchHit>> {
        self.calls.lock().unwrap().push((query.to_owned(), top_k));
        tokio::time::sleep(self.delay).await;
        let hits = self.by_query.get(query).unwrap_or(&self.default).clone();
        // 假实现也遵守契约：只返回范围内的 blob。
        Ok(hits
            .into_iter()
            .filter(|h| allowed_blob_names.is_none_or(|a| a.contains(&h.blob_name)))
            .collect())
    }
}

#[derive(Default)]
struct FakeExact {
    hits: Vec<SearchHit>,
    delay: Duration,
    calls: Mutex<usize>,
}

#[async_trait]
impl ExactSearchStore for FakeExact {
    async fn search_exact(
        &self,
        _identifiers: &[String],
        _allowed_blob_names: Option<&[String]>,
        _top_k: usize,
    ) -> OceResult<Vec<SearchHit>> {
        *self.calls.lock().unwrap() += 1;
        tokio::time::sleep(self.delay).await;
        Ok(self.hits.clone())
    }
}

struct FakePath {
    results: Vec<PathSearchResult>,
}

#[async_trait]
impl PathSearchStore for FakePath {
    async fn search_paths(
        &self,
        _query_vector: &[f32],
        _allowed_blob_names: Option<&[String]>,
        _top_k: usize,
    ) -> OceResult<Vec<PathSearchResult>> {
        Ok(self.results.clone())
    }
    async fn insert(&self, _path_docs: &[oce_core::ports::PathDoc]) -> OceResult<usize> {
        Ok(0)
    }
    async fn delete_by_blob_names(&self, _blob_names: &[String]) -> OceResult<()> {
        Ok(())
    }
}

#[derive(Default)]
struct FakeLookup {
    calls: Mutex<Vec<Vec<String>>>,
}

#[async_trait]
impl ChunkLookup for FakeLookup {
    async fn first_chunks(&self, blob_names: &[String]) -> OceResult<Vec<LocatedChunk>> {
        self.calls.lock().unwrap().push(blob_names.to_vec());
        Ok(blob_names
            .iter()
            .map(|b| LocatedChunk {
                blob_name: b.clone(),
                content_hash: format!("first-{b}"),
                path: b.trim_start_matches("blob:").to_owned(),
                content: "first chunk".to_owned(),
                start_line: 1,
                end_line: 3,
                scope: None,
            })
            .collect())
    }
    async fn chain_members(&self, _chain_id: &str) -> OceResult<Option<BTreeSet<String>>> {
        Ok(None)
    }
    async fn blob_statuses(
        &self,
        _blob_names: &[String],
    ) -> OceResult<std::collections::BTreeMap<String, oce_core::BlobStatus>> {
        Ok(Default::default())
    }
}

/// 模拟 API reranker：只保留前 n 个（真实实现按 top_n 截断）。
struct TruncatingReranker(usize);

#[async_trait]
impl Reranker for TruncatingReranker {
    async fn rerank(&self, _query: &str, hits: Vec<SearchHit>) -> OceResult<Vec<SearchHit>> {
        Ok(hits.into_iter().take(self.0).collect())
    }
}

struct FakeLlm {
    response: Result<String, String>,
    messages: Mutex<Vec<Vec<ChatMessage>>>,
}

impl FakeLlm {
    fn ok(response: &str) -> Arc<Self> {
        Arc::new(Self {
            response: Ok(response.to_owned()),
            messages: Mutex::default(),
        })
    }
    fn failing() -> Arc<Self> {
        Arc::new(Self {
            response: Err("boom".to_owned()),
            messages: Mutex::default(),
        })
    }
    fn calls(&self) -> usize {
        self.messages.lock().unwrap().len()
    }
}

#[async_trait]
impl LLMClient for FakeLlm {
    async fn chat(&self, messages: &[ChatMessage], _options: &Value) -> OceResult<String> {
        self.messages.lock().unwrap().push(messages.to_vec());
        self.response.clone().map_err(OceError::Infrastructure)
    }
}

struct Harness {
    embedder: Arc<HashEmbedder>,
    store: Arc<FakeStore>,
    exact: Option<Arc<FakeExact>>,
    lookup: Arc<FakeLookup>,
    deps: RetrievalDeps,
}

fn deps_with(store: FakeStore, exact: Option<FakeExact>, path: Option<FakePath>) -> Harness {
    let embedder = Arc::new(HashEmbedder::default());
    let store = Arc::new(store);
    let exact = exact.map(Arc::new);
    let lookup = Arc::new(FakeLookup::default());
    let deps = RetrievalDeps {
        embedder: embedder.clone(),
        store: store.clone(),
        exact_store: exact.clone().map(|e| e as Arc<dyn ExactSearchStore>),
        path_store: path.map(|p| Arc::new(p) as Arc<dyn PathSearchStore>),
        lexical_store: None,
        ident_store: None,
        chunk_lookup: Some(lookup.clone()),
        reranker: Arc::new(NoopReranker),
        llm_reranker: None,
        rewriter: None,
        intent_resolver: None,
    };
    Harness {
        embedder,
        store,
        exact,
        lookup,
        deps,
    }
}

fn paths(hits: &[SearchHit]) -> Vec<&str> {
    hits.iter().map(|h| h.path.as_str()).collect()
}

fn foo_symbols(_: &str) -> Vec<String> {
    vec!["Foo".to_owned()]
}

fn all_blobs(store_paths: &[&str]) -> Vec<String> {
    store_paths.iter().map(|p| format!("blob:{p}")).collect()
}

// ---------------------------------------------------------------------------
// formatter / selector / ranking
// ---------------------------------------------------------------------------

#[test]
fn formatter_exact_output() {
    let hits = vec![
        SearchHit {
            content: "fn a() {}\n    b();".into(),
            ..hit("src/a.rs", 9, 10, 1.0)
        },
        SearchHit {
            content: "x".into(),
            ..hit("b.py", 100, 100, 0.5)
        },
    ];
    let expected = "The following code sections were retrieved:\n\
                    Path: src/a.rs\nLines: 9-10\n     9\tfn a() {}\n    10\t    b();\n\n\
                    Path: b.py\nLines: 100-100\n   100\tx";
    assert_eq!(format_retrieval(&hits), expected);
    assert_eq!(
        format_retrieval(&[]),
        "The following code sections were retrieved:"
    );
}

#[test]
fn selector_per_path_cap_and_two_rounds() {
    let hits = vec![
        hit("a.rs", 1, 5, 0.9),
        hit("a.rs", 10, 15, 0.8),
        hit("a.rs", 20, 25, 0.7),
        hit("b.rs", 1, 5, 0.6),
    ];
    let selector = CoverageSelector::new(2, 10_000, 0.6).unwrap();
    let out = selector.select(&hits, 10);
    // 第一轮 a、b 各一段，第二轮补 a 的第二段；第三段被 max_per_path 挡住。
    let picked: Vec<(&str, u32)> = out
        .iter()
        .map(|h| (h.path.as_str(), h.start_line))
        .collect();
    assert_eq!(picked, vec![("a.rs", 1), ("b.rs", 1), ("a.rs", 10)]);
    // top_k 上限
    assert_eq!(selector.select(&hits, 2).len(), 2);
    assert!(selector.select(&hits, 0).is_empty());
}

#[test]
fn selector_drops_overlapping_spans_and_respects_budget() {
    let hits = vec![
        hit("a.rs", 1, 10, 0.9),
        hit("a.rs", 3, 12, 0.8), // 与第一段重叠 8/10 >= 0.6
        hit("a.rs", 8, 20, 0.7), // 重叠 3/10 < 0.6，保留
    ];
    let selector = CoverageSelector::new(5, 10_000, 0.6).unwrap();
    let starts: Vec<u32> = selector
        .select(&hits, 10)
        .iter()
        .map(|h| h.start_line)
        .collect();
    assert_eq!(starts, vec![1, 8]);

    // 字符预算：首段总会放入，放不下的大片段被跳过，后面的小片段仍可入选。
    let mut big = hit("big.rs", 1, 2, 0.9);
    big.content = "x".repeat(100);
    let mut small = hit("small.rs", 1, 2, 0.5);
    small.content = "y".repeat(10);
    let mut huge = hit("huge.rs", 1, 2, 0.7);
    huge.content = "z".repeat(100);
    let selector = CoverageSelector::new(2, 120, 0.6).unwrap();
    let out = selector.select(&[big, huge, small], 10);
    assert_eq!(paths(&out), vec!["big.rs", "small.rs"]);
}

#[test]
fn selector_validates_arguments() {
    assert!(CoverageSelector::new(0, 10, 0.5).is_err());
    assert!(CoverageSelector::new(1, 0, 0.5).is_err());
    assert!(CoverageSelector::new(1, 10, 1.5).is_err());
}

#[test]
fn source_priority_factors() {
    assert_eq!(source_priority_factor("LICENSE"), 0.1);
    assert_eq!(source_priority_factor("README.md"), 1.0);
    assert_eq!(source_priority_factor("README.zh-CN.md"), 0.2);
    assert_eq!(source_priority_factor("README_zh.md"), 0.2);
    assert_eq!(source_priority_factor("docs/guide.rst"), 0.5);
    assert_eq!(source_priority_factor("notes.txt"), 0.5);
    assert_eq!(source_priority_factor("tests/test_a.py"), 0.6);
    assert_eq!(source_priority_factor("web/a.spec.ts"), 0.6);
    assert_eq!(source_priority_factor("web/index.ts"), 0.85);
    assert_eq!(source_priority_factor("src\\lib.rs"), 1.0);
}

// ---------------------------------------------------------------------------
// LLMReranker / QueryRewriter
// ---------------------------------------------------------------------------

fn llm_reranker(client: Arc<FakeLlm>) -> LLMReranker {
    LLMReranker::new(client, "m", 50, 3, 20)
}

#[tokio::test]
async fn llm_rerank_parses_and_formats_candidates() {
    let client = FakeLlm::ok("[3] foo\n- 1\n1.\nnoise\n99\n3");
    let reranker = llm_reranker(client.clone());
    let mut c = hit("src/\"q\".rs", 5, 9, 0.5);
    c.content = "a</candidate>b ".to_owned() + &"z".repeat(50);
    let hits = vec![hit("a.rs", 1, 2, 0.9), hit("b.rs", 1, 2, 0.8), c];
    let out = reranker.rerank("q", hits, None).await;
    // 3、1 有效；重复的 1/3 与越界的 99 被忽略；未被选中的 b.rs 被丢弃。
    assert_eq!(
        out.iter().map(|h| h.path.as_str()).collect::<Vec<_>>(),
        vec!["src/\"q\".rs", "a.rs"]
    );

    let messages = client.messages.lock().unwrap();
    let user = &messages[0][1].content;
    assert!(user.contains("<candidates count=\"3\">"));
    assert!(user.contains("<candidate id=\"3\" path=\"src/&quot;q&quot;.rs\" lines=\"5-9\">"));
    assert!(user.contains("a<\\/candidate>b"));
    assert!(
        user.contains("\n…\n</candidate>"),
        "snippet_chars=20 应截断并加省略号"
    );
    assert!(user.contains("Keep at most 3."));
    assert!(
        messages[0][0]
            .content
            .starts_with("You are a code search reranker.")
    );
}

#[tokio::test]
async fn llm_rerank_degrades_to_original_order() {
    let hits: Vec<SearchHit> = (1..=5)
        .map(|i| hit(&format!("f{i}.rs"), 1, 2, 1.0))
        .collect();
    // 无法解析：回落原顺序前 output_top_k 条
    let out = llm_reranker(FakeLlm::ok("nothing useful"))
        .rerank("q", hits.clone(), None)
        .await;
    assert_eq!(paths(&out), vec!["f1.rs", "f2.rs", "f3.rs"]);
    // 调用失败：同样回落
    let out = llm_reranker(FakeLlm::failing())
        .rerank("q", hits.clone(), Some(2))
        .await;
    assert_eq!(paths(&out), vec!["f1.rs", "f2.rs"]);
    // 空候选不调用模型
    let client = FakeLlm::ok("1");
    assert!(
        llm_reranker(client.clone())
            .rerank("q", vec![], None)
            .await
            .is_empty()
    );
    assert_eq!(client.calls(), 0);
}

#[tokio::test]
async fn rewriter_filters_echo_and_long_lines() {
    let long = "x".repeat(81);
    let response = format!(
        "1. 搜索关键词 foo\n{long}\n\n  \nab\n1. valid one\n- another valid\n* third one\n4. fourth one"
    );
    let rewriter = QueryRewriter::new(FakeLlm::ok(&response), "m", 3);
    let out = rewriter.rewrite("orig query").await;
    assert_eq!(
        out,
        vec!["orig query", "valid one", "another valid", "third one"]
    );

    // 失败时只返回原查询
    let rewriter = QueryRewriter::new(FakeLlm::failing(), "m", 3);
    assert_eq!(rewriter.rewrite("orig query").await, vec!["orig query"]);
}

// ---------------------------------------------------------------------------
// 管线
// ---------------------------------------------------------------------------

fn settings() -> RetrievalSettings {
    RetrievalSettings {
        query_rewrite_enabled: true,
        ..RetrievalSettings::default()
    }
}

#[tokio::test]
async fn empty_scope_returns_empty_without_calls() {
    let h = deps_with(
        FakeStore {
            default: vec![hit("a.rs", 1, 2, 0.9)],
            ..Default::default()
        },
        None,
        None,
    );
    let store = h.store.clone();
    let pipeline = RetrievalPipeline::new(h.deps, settings(), true);
    let out = pipeline.search("q", &[]).await.unwrap();
    assert!(out.hits.is_empty());
    assert_eq!(out.audit.hit_count, 0);
    assert!(store.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn weighted_rrf_fusion_ranks_shared_hits_first() {
    let q = "How is auth handled? Where are sessions stored? Who renders templates?";
    let mut by_query = HashMap::new();
    by_query.insert(
        q.to_owned(),
        vec![hit("a.rs", 1, 2, 0.9), hit("b.rs", 1, 2, 0.8)],
    );
    by_query.insert(
        "How is auth handled".to_owned(),
        vec![hit("c.rs", 1, 2, 0.9), hit("b.rs", 1, 2, 0.8)],
    );
    by_query.insert(
        "Where are sessions stored".to_owned(),
        vec![hit("b.rs", 1, 2, 0.9)],
    );
    by_query.insert("Who renders templates".to_owned(), vec![]);
    let h = deps_with(
        FakeStore {
            by_query,
            ..Default::default()
        },
        None,
        None,
    );
    let store = h.store.clone();
    let pipeline = RetrievalPipeline::new(h.deps, settings(), true);
    let blobs = all_blobs(&["a.rs", "b.rs", "c.rs"]);
    let out = pipeline
        .search_with_intent(q, &blobs, QueryIntent::Feature)
        .await
        .unwrap();
    // b 在三路中都出现；a、c 各一路，a 来自权重 1 的原查询所以排在 c 前。
    assert_eq!(paths(&out.hits), vec!["b.rs", "a.rs", "c.rs"]);
    assert!(out.hits[0].score <= 1.0 && out.hits[0].score > out.hits[1].score);
    // 多查询时每路使用 per_query_top_k
    assert!(store.calls.lock().unwrap().iter().all(|(_, k)| *k == 20));
    for stage in ["dense", "exact", "fuse", "rerank", "select"] {
        assert!(out.audit.stage_ms(stage).is_some(), "缺少阶段 {stage}");
    }
    assert_eq!(out.audit.intent.as_deref(), Some("F"));
    assert_eq!(out.audit.hit_count, 3);
    let metric = out.audit.to_metric("api", Some(3), None);
    assert_eq!(metric.hit_count, 3);
    assert_eq!(metric.scope_size, Some(3));
    assert_eq!(metric.stages.len(), out.audit.stages.len());
}

/// 记录 `search_batch` 调用次数；`search` 被直接调用视为回归（多查询必须走批量接口）。
struct BatchOnlyStore {
    inner: FakeStore,
    batches: Mutex<Vec<usize>>,
}

#[async_trait]
impl SearchStore for BatchOnlyStore {
    async fn search(
        &self,
        _query: &str,
        _query_vector: &[f32],
        _allowed_blob_names: Option<&[String]>,
        _top_k: usize,
        _vector_threshold: f64,
    ) -> OceResult<Vec<SearchHit>> {
        Err(OceError::infra("search 不应被管线直接调用"))
    }
    async fn search_batch(
        &self,
        queries: &[(String, Vec<f32>)],
        allowed_blob_names: Option<&[String]>,
        top_k: usize,
        vector_threshold: f64,
    ) -> OceResult<Vec<Vec<SearchHit>>> {
        self.batches.lock().unwrap().push(queries.len());
        let mut out = Vec::new();
        for (q, v) in queries {
            out.push(
                self.inner
                    .search(q, v, allowed_blob_names, top_k, vector_threshold)
                    .await?,
            );
        }
        Ok(out)
    }
}

#[tokio::test]
async fn multi_query_recall_uses_one_batch_and_matches_sequential_result() {
    let q = "How is auth handled? Where are sessions stored? Who renders templates?";
    let build = || {
        let mut by_query = HashMap::new();
        by_query.insert(
            q.to_owned(),
            vec![hit("a.rs", 1, 2, 0.9), hit("b.rs", 1, 2, 0.8)],
        );
        by_query.insert(
            "How is auth handled".to_owned(),
            vec![hit("c.rs", 1, 2, 0.9), hit("b.rs", 1, 2, 0.8)],
        );
        by_query.insert(
            "Where are sessions stored".to_owned(),
            vec![hit("b.rs", 1, 2, 0.9)],
        );
        FakeStore {
            by_query,
            ..Default::default()
        }
    };
    let blobs = all_blobs(&["a.rs", "b.rs", "c.rs"]);

    let sequential = {
        let h = deps_with(build(), None, None);
        RetrievalPipeline::new(h.deps, settings(), true)
            .search_with_intent(q, &blobs, QueryIntent::Feature)
            .await
            .unwrap()
    };

    let batch_store = Arc::new(BatchOnlyStore {
        inner: build(),
        batches: Mutex::default(),
    });
    let mut h = deps_with(FakeStore::default(), None, None);
    h.deps.store = batch_store.clone();
    let batched = RetrievalPipeline::new(h.deps, settings(), true)
        .search_with_intent(q, &blobs, QueryIntent::Feature)
        .await
        .unwrap();

    assert_eq!(paths(&batched.hits), paths(&sequential.hits));
    let scores =
        |o: &oce_retrieval::SearchOutcome| o.hits.iter().map(|h| h.score).collect::<Vec<_>>();
    assert_eq!(scores(&batched), scores(&sequential));
    // 原查询 + 3 个子查询共用同一个 top_k 组，只调用一次。
    assert_eq!(batch_store.batches.lock().unwrap().len(), 1);
    assert!(batch_store.batches.lock().unwrap()[0] >= 3);
}

#[tokio::test]
async fn exact_hits_are_merged_and_replace_lower_scored_duplicates() {
    let store = FakeStore {
        default: vec![hit("a.rs", 1, 2, 0.5), hit("b.rs", 1, 2, 0.4)],
        ..Default::default()
    };
    let exact = FakeExact {
        hits: vec![hit("a.rs", 1, 2, 1.0), hit("c.rs", 1, 2, 0.45)],
        ..Default::default()
    };
    let h = deps_with(store, Some(exact), None);
    let pipeline =
        RetrievalPipeline::new(h.deps, settings(), true).with_symbol_extractor(foo_symbols);
    let blobs = all_blobs(&["a.rs", "b.rs", "c.rs"]);
    let out = pipeline
        .search_with_intent("where is Foo", &blobs, QueryIntent::Symbol)
        .await
        .unwrap();
    assert_eq!(paths(&out.hits), vec!["a.rs", "c.rs", "b.rs"]);
    assert_eq!(out.hits[0].score, 1.0);
}

#[tokio::test]
async fn call_chain_reserves_a_third_for_exact_only_hits() {
    let semantic: Vec<SearchHit> = (0..6)
        .map(|i| hit(&format!("s{i}.rs"), 1, 2, 0.9 - 0.1 * i as f64))
        .collect();
    let exact = FakeExact {
        hits: (0..3)
            .map(|i| hit(&format!("e{i}.rs"), 1, 2, 1.0))
            .collect(),
        ..Default::default()
    };
    let h = deps_with(
        FakeStore {
            default: semantic,
            ..Default::default()
        },
        Some(exact),
        None,
    );
    let pipeline =
        RetrievalPipeline::new(h.deps, settings(), true).with_symbol_extractor(foo_symbols);
    let mut names: Vec<String> = (0..6).map(|i| format!("blob:s{i}.rs")).collect();
    names.extend((0..3).map(|i| format!("blob:e{i}.rs")));
    let out = pipeline
        .search_with_intent("call chain of Foo", &names, QueryIntent::CallChain)
        .await
        .unwrap();
    // 精确命中分数封顶到锚点（最后一个语义命中），所以排在所有语义命中之后但仍被保留。
    assert_eq!(out.hits.len(), 9);
    assert!(paths(&out.hits)[..6].iter().all(|p| p.starts_with('s')));
    assert!(
        out.hits[6..]
            .iter()
            .all(|h| h.path.starts_with('e') && h.score <= out.hits[5].score + 1e-9)
    );
}

#[tokio::test]
async fn exact_skipped_for_large_scope_and_timeout_degrades() {
    let store = FakeStore {
        default: vec![hit("a.rs", 1, 2, 0.5)],
        ..Default::default()
    };
    let exact = FakeExact {
        hits: vec![hit("x.rs", 1, 2, 1.0)],
        ..Default::default()
    };
    let h = deps_with(store, Some(exact), None);
    let exact = h.exact.clone().unwrap();
    let pipeline = RetrievalPipeline::new(
        h.deps,
        RetrievalSettings {
            exact_max_scope_blobs: 1,
            ..settings()
        },
        true,
    )
    .with_symbol_extractor(foo_symbols);
    let blobs = all_blobs(&["a.rs", "x.rs"]);
    let out = pipeline
        .search_with_intent("Foo", &blobs, QueryIntent::Feature)
        .await
        .unwrap();
    assert_eq!(paths(&out.hits), vec!["a.rs"]);
    assert_eq!(*exact.calls.lock().unwrap(), 0);

    // 超时：exact 很慢，管线按 exact_timeout_seconds 放弃，仍返回语义结果。
    let store = FakeStore {
        default: vec![hit("a.rs", 1, 2, 0.5)],
        ..Default::default()
    };
    let exact = FakeExact {
        hits: vec![hit("x.rs", 1, 2, 1.0)],
        delay: Duration::from_secs(5),
        ..Default::default()
    };
    let h = deps_with(store, Some(exact), None);
    let pipeline = RetrievalPipeline::new(
        h.deps,
        RetrievalSettings {
            exact_timeout_seconds: 0.05,
            ..settings()
        },
        true,
    )
    .with_symbol_extractor(foo_symbols);
    let started = Instant::now();
    let out = pipeline
        .search_with_intent("Foo", &blobs, QueryIntent::Feature)
        .await
        .unwrap();
    assert!(started.elapsed() < Duration::from_secs(2));
    assert_eq!(paths(&out.hits), vec!["a.rs"]);
}

#[tokio::test]
async fn dense_and_exact_run_concurrently() {
    let store = FakeStore {
        default: vec![hit("a.rs", 1, 2, 0.5)],
        delay: Duration::from_millis(250),
        ..Default::default()
    };
    let exact = FakeExact {
        hits: vec![hit("x.rs", 1, 2, 0.6)],
        delay: Duration::from_millis(250),
        ..Default::default()
    };
    let h = deps_with(store, Some(exact), None);
    let pipeline =
        RetrievalPipeline::new(h.deps, settings(), true).with_symbol_extractor(foo_symbols);
    let blobs = all_blobs(&["a.rs", "x.rs"]);
    let started = Instant::now();
    let out = pipeline
        .search_with_intent("Foo", &blobs, QueryIntent::Feature)
        .await
        .unwrap();
    let elapsed = started.elapsed();
    assert_eq!(out.hits.len(), 2);
    assert!(
        elapsed < Duration::from_millis(450),
        "串行执行会 >=500ms，实际 {elapsed:?}"
    );
    assert!(out.audit.stage_ms("dense").unwrap() >= 200);
    assert!(out.audit.stage_ms("exact").unwrap() >= 200);
}

#[tokio::test]
async fn rewrite_variants_are_searched_and_embedded_once() {
    let store = FakeStore {
        default: vec![hit("a.rs", 1, 2, 0.5)],
        ..Default::default()
    };
    let mut h = deps_with(store, None, None);
    let llm = FakeLlm::ok("variant two\nvariant three");
    h.deps.rewriter = Some(QueryRewriter::new(llm.clone(), "m", 3));
    let embedder = h.embedder.clone();
    let store = h.store.clone();
    let pipeline = RetrievalPipeline::new(h.deps, settings(), true);
    let out = pipeline
        .search_with_intent(
            "original query",
            &all_blobs(&["a.rs"]),
            QueryIntent::Feature,
        )
        .await
        .unwrap();
    assert_eq!(llm.calls(), 1);
    let queried: Vec<String> = store
        .calls
        .lock()
        .unwrap()
        .iter()
        .map(|(q, _)| q.clone())
        .collect();
    assert_eq!(
        queried,
        vec!["original query", "variant two", "variant three"]
    );
    assert_eq!(embedder.count("original query"), 1);
    assert!(out.audit.stage_ms("rewrite").is_some());

    // 策略不允许改写（CALL_CHAIN）时不调用 LLM
    let before = llm.calls();
    let _ = pipeline
        .search_with_intent(
            "original query",
            &all_blobs(&["a.rs"]),
            QueryIntent::CallChain,
        )
        .await
        .unwrap();
    assert_eq!(llm.calls(), before);
}

#[tokio::test]
async fn path_branch_boosts_backfills_in_batch_and_embeds_once() {
    let store = FakeStore {
        default: vec![hit("src/a.rs", 10, 20, 0.5), hit("other.rs", 1, 2, 0.45)],
        ..Default::default()
    };
    let path = FakePath {
        results: vec![
            PathSearchResult {
                path: "src/a.rs".into(),
                blob_name: "blob:src/a.rs".into(),
                score: 0.8,
            },
            PathSearchResult {
                path: "z.rs".into(),
                blob_name: "blob:z.rs".into(),
                score: 0.6,
            },
            PathSearchResult {
                path: "y.rs".into(),
                blob_name: "blob:y.rs".into(),
                score: 0.55,
            },
        ],
    };
    let h = deps_with(store, None, Some(path));
    let embedder = h.embedder.clone();
    let lookup = h.lookup.clone();
    let pipeline = RetrievalPipeline::new(h.deps, settings(), true);
    let blobs = all_blobs(&["src/a.rs", "other.rs", "z.rs", "y.rs"]);
    let out = pipeline
        .search_with_intent("where is the a file", &blobs, QueryIntent::Path)
        .await
        .unwrap();

    assert!(out.audit.path_boosted);
    // a.rs: 0.5 + 0.5 * 0.8 = 0.9；z/y 由路径分回填；other 无路径分保持 0.45
    assert_eq!(
        paths(&out.hits),
        vec!["src/a.rs", "z.rs", "y.rs", "other.rs"]
    );
    assert!((out.hits[0].score - 0.9).abs() < 1e-9);
    assert_eq!(out.hits[1].start_line, 1);
    // 批量补回：只有一次 first_chunks 调用，且只含未覆盖的文件
    let calls = lookup.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(
        calls[0],
        vec!["blob:y.rs".to_owned(), "blob:z.rs".to_owned()]
    );
    // 路径检索与内容检索共用同一次 embedding
    assert_eq!(embedder.count("where is the a file"), 1);
}

/// 查询嵌入总是失败的嵌入器：记调用次数；失败前让出调度，让并发的另一路先等在同一个请求内缓存单元上。
#[derive(Default)]
struct FailingEmbedder {
    calls: Mutex<usize>,
}

#[async_trait]
impl Embedder for FailingEmbedder {
    async fn embed_documents(&self, texts: &[String]) -> OceResult<Vec<Vec<f32>>> {
        Ok(texts.iter().map(|t| hash_vec(t)).collect())
    }
    async fn embed_query(&self, _text: &str) -> OceResult<Vec<f32>> {
        *self.calls.lock().unwrap() += 1;
        tokio::time::sleep(Duration::from_millis(5)).await;
        Err(OceError::ServiceNotReady("no embedding channel".to_owned()))
    }
}

#[tokio::test]
async fn failed_query_embedding_is_shared_within_a_request() {
    // 路径分支：路径召回与内容召回并发等同一个查询文本的嵌入。第一路失败后，另一路直接拿到同一个错误，
    // 不再重新请求（原先 `get_or_try_init` 失败不留值，第二路会再走一遍完整的渠道故障切换）。
    let store = FakeStore {
        default: vec![hit("a.rs", 1, 2, 0.5)],
        ..Default::default()
    };
    let mut h = deps_with(store, None, Some(FakePath { results: vec![] }));
    let embedder = Arc::new(FailingEmbedder::default());
    h.deps.embedder = embedder.clone();
    let pipeline = RetrievalPipeline::new(h.deps, settings(), true);
    let blobs = all_blobs(&["a.rs"]);
    let error = pipeline
        .search_with_intent("where is the a file", &blobs, QueryIntent::Path)
        .await
        .unwrap_err();
    assert_eq!(*embedder.calls.lock().unwrap(), 1);
    // 共享的错误保留原类别（SERVICE_NOT_READY 仍映射 503，不变成基础设施错误）。
    assert_eq!(error.code(), "SERVICE_NOT_READY");
    assert!(
        error.to_string().contains("no embedding channel"),
        "{error}"
    );

    // 失败只在本次检索内共享：下一次检索重新请求。
    let _ = pipeline
        .search_with_intent("where is the a file", &blobs, QueryIntent::Path)
        .await;
    assert_eq!(*embedder.calls.lock().unwrap(), 2);
}

#[tokio::test]
async fn path_branch_requires_path_store_and_setting() {
    let store = FakeStore {
        default: vec![hit("a.rs", 1, 2, 0.5)],
        ..Default::default()
    };
    let h = deps_with(store, None, None);
    let pipeline = RetrievalPipeline::new(h.deps, settings(), true);
    let out = pipeline
        .search_with_intent("q", &all_blobs(&["a.rs"]), QueryIntent::Path)
        .await
        .unwrap();
    assert!(!out.audit.path_boosted);
    assert_eq!(paths(&out.hits), vec!["a.rs"]);
}

#[tokio::test]
async fn path_queries_are_not_downweighted_for_docs() {
    let store = FakeStore {
        default: vec![
            hit("docs/guide.md", 1, 2, 0.5),
            hit("src/lib.rs", 1, 2, 0.4),
        ],
        ..Default::default()
    };
    let path = FakePath { results: vec![] };
    let h = deps_with(store, None, Some(path));
    let pipeline = RetrievalPipeline::new(h.deps, settings(), true);
    let blobs = all_blobs(&["docs/guide.md", "src/lib.rs"]);
    // 路径分支：文档中立
    let out = pipeline
        .search_with_intent("guide file", &blobs, QueryIntent::Path)
        .await
        .unwrap();
    assert_eq!(paths(&out.hits), vec!["docs/guide.md", "src/lib.rs"]);
    // 普通分支：docs 乘 0.5，源码优先
    let out = pipeline
        .search_with_intent("guide file", &blobs, QueryIntent::Feature)
        .await
        .unwrap();
    assert_eq!(paths(&out.hits), vec!["src/lib.rs", "docs/guide.md"]);
}

fn five_hits() -> Vec<SearchHit> {
    (1..=5)
        .map(|i| hit(&format!("f{i}.rs"), 1, 2, 1.0 - 0.1 * f64::from(i)))
        .collect()
}

#[tokio::test]
async fn llm_rerank_sees_candidates_beyond_api_rerank_top_n() {
    let mut h = deps_with(
        FakeStore {
            default: five_hits(),
            ..Default::default()
        },
        None,
        None,
    );
    h.deps.reranker = Arc::new(TruncatingReranker(2));
    let llm = FakeLlm::ok("5\n1");
    h.deps.llm_reranker = Some(llm_reranker(llm.clone()));
    let pipeline = RetrievalPipeline::new(h.deps, settings(), true);
    let blobs = all_blobs(&["f1.rs", "f2.rs", "f3.rs", "f4.rs", "f5.rs"]);
    let out = pipeline
        .search_with_intent("q", &blobs, QueryIntent::Feature)
        .await
        .unwrap();
    // API rerank 只留 2 个，但交给 LLM 的仍是 5 个候选；LLM 选了第 5 与第 1 个。
    assert!(
        llm.messages.lock().unwrap()[0][1]
            .content
            .contains("count=\"5\"")
    );
    assert_eq!(paths(&out.hits), vec!["f5.rs", "f1.rs"]);
    assert!(out.audit.stage_ms("llm_rerank").is_some());
}

#[tokio::test]
async fn llm_rerank_switches_and_strategy_gate() {
    // 全局开关关闭：不调用 LLM，API rerank 的截断生效
    let mut h = deps_with(
        FakeStore {
            default: five_hits(),
            ..Default::default()
        },
        None,
        None,
    );
    h.deps.reranker = Arc::new(TruncatingReranker(2));
    let llm = FakeLlm::ok("5");
    h.deps.llm_reranker = Some(llm_reranker(llm.clone()));
    let pipeline = RetrievalPipeline::new(h.deps, settings(), false);
    let blobs = all_blobs(&["f1.rs", "f2.rs", "f3.rs", "f4.rs", "f5.rs"]);
    let out = pipeline
        .search_with_intent("q", &blobs, QueryIntent::Feature)
        .await
        .unwrap();
    assert_eq!(llm.calls(), 0);
    assert_eq!(paths(&out.hits), vec!["f1.rs", "f2.rs"]);

    // 策略关闭（USAGE 的 enable_llm_rerank=false）：同样不调用
    let mut h = deps_with(
        FakeStore {
            default: five_hits(),
            ..Default::default()
        },
        None,
        None,
    );
    let llm = FakeLlm::ok("5");
    h.deps.llm_reranker = Some(llm_reranker(llm.clone()));
    let pipeline = RetrievalPipeline::new(h.deps, settings(), true);
    let _ = pipeline
        .search_with_intent("q", &blobs, QueryIntent::Usage)
        .await
        .unwrap();
    assert_eq!(llm.calls(), 0);
}

#[tokio::test]
async fn confidence_floor_and_final_select_k() {
    let store = FakeStore {
        default: five_hits(),
        ..Default::default()
    };
    let h = deps_with(store, None, None);
    let pipeline = RetrievalPipeline::new(
        h.deps,
        RetrievalSettings {
            confidence_floor: 0.65,
            final_select_k: 2,
            ..settings()
        },
        true,
    );
    let blobs = all_blobs(&["f1.rs", "f2.rs", "f3.rs", "f4.rs", "f5.rs"]);
    let out = pipeline
        .search_with_intent("q", &blobs, QueryIntent::Feature)
        .await
        .unwrap();
    // 分数 0.9/0.8/0.7/0.6/0.5，门槛 0.65 剔除后两个，final_select_k=2 再截断
    assert_eq!(paths(&out.hits), vec!["f1.rs", "f2.rs"]);
}

#[tokio::test]
async fn usage_intent_spreads_across_files() {
    let store = FakeStore {
        default: vec![
            hit("a.rs", 1, 2, 0.9),
            hit("a.rs", 10, 12, 0.8),
            hit("b.rs", 1, 2, 0.7),
        ],
        ..Default::default()
    };
    let h = deps_with(store, None, None);
    let pipeline = RetrievalPipeline::new(h.deps, settings(), true);
    let out = pipeline
        .search_with_intent("q", &all_blobs(&["a.rs", "b.rs"]), QueryIntent::Usage)
        .await
        .unwrap();
    // prefer_breadth：单文件上限 1
    assert_eq!(paths(&out.hits), vec!["a.rs", "b.rs"]);
}

#[tokio::test]
async fn intent_resolver_drives_audit_and_disabled_classification_skips_it() {
    use oce_core::intent::{IntentPrediction, IntentProvider, IntentProviderError};
    use oce_intent::IntentResolver;

    struct Provider;
    #[async_trait]
    impl IntentProvider for Provider {
        async fn predict(&self, _q: &str) -> Result<IntentPrediction, IntentProviderError> {
            Ok(IntentPrediction {
                intent: QueryIntent::Overview,
                confidence: 0.99,
                probabilities: Default::default(),
                model: None,
                latency_ms: None,
            })
        }
    }
    let make = |enabled: bool| {
        let mut h = deps_with(
            FakeStore {
                default: vec![hit("a.rs", 1, 2, 0.5)],
                ..Default::default()
            },
            None,
            None,
        );
        h.deps.intent_resolver = Some(IntentResolver::new(Some(Arc::new(Provider)), 0.6));
        RetrievalPipeline::new(
            h.deps,
            RetrievalSettings {
                intent_classification_enabled: enabled,
                ..settings()
            },
            true,
        )
    };
    let blobs = all_blobs(&["a.rs"]);
    // 关闭意图分类：不判定，audit.intent 为空，按 FEATURE 默认策略
    let out = make(false).search("some query", &blobs).await.unwrap();
    assert_eq!(out.audit.intent, None);
    assert!(out.audit.stage_ms("intent").is_none());
    assert_eq!(out.hits.len(), 1);
    // 开启时 intent 阶段被计时，并记录意图代码或降级结果（硬规则可能直接决定）
    let out = make(true).search("some query", &blobs).await.unwrap();
    assert!(out.audit.intent.is_some());
    assert!(out.audit.stage_ms("intent").is_some());
}

/// 模拟带 top_n + min_score 的 API reranker：`rejected` 里的路径被 min_score 淘汰，
/// 其余按输入顺序最多留 `top_n` 个，并把分数改写成 0.9。
struct MinScoreReranker {
    top_n: usize,
    rejected: Vec<&'static str>,
}

#[async_trait]
impl Reranker for MinScoreReranker {
    async fn rerank(&self, _query: &str, hits: Vec<SearchHit>) -> OceResult<Vec<SearchHit>> {
        Ok(hits
            .into_iter()
            .filter(|h| !self.rejected.contains(&h.path.as_str()))
            .take(self.top_n)
            .map(|h| SearchHit { score: 0.9, ..h })
            .collect())
    }
}

#[tokio::test]
async fn llm_rerank_does_not_resurrect_min_score_rejected_candidates() {
    let mut h = deps_with(
        FakeStore {
            default: five_hits(),
            ..Default::default()
        },
        None,
        None,
    );
    // f2、f4 被 min_score 淘汰；top_n=2 让 f5 一开始被截断而未评分。
    h.deps.reranker = Arc::new(MinScoreReranker {
        top_n: 2,
        rejected: vec!["f2.rs", "f4.rs"],
    });
    let llm = FakeLlm::ok("1\n2\n3");
    h.deps.llm_reranker = Some(llm_reranker(llm.clone()));
    let pipeline = RetrievalPipeline::new(h.deps, settings(), true);
    let blobs = all_blobs(&["f1.rs", "f2.rs", "f3.rs", "f4.rs", "f5.rs"]);
    let out = pipeline
        .search_with_intent("q", &blobs, QueryIntent::Feature)
        .await
        .unwrap();
    let prompt = llm.messages.lock().unwrap()[0][1].content.clone();
    // 只有未被淘汰的 f1、f3、f5 交给 LLM；被淘汰的 f2、f4 不得回流。
    assert!(prompt.contains("count=\"3\""), "{prompt}");
    assert!(
        !prompt.contains("f2.rs") && !prompt.contains("f4.rs"),
        "{prompt}"
    );
    assert_eq!(paths(&out.hits), vec!["f1.rs", "f3.rs", "f5.rs"]);
}

#[tokio::test]
async fn all_candidates_rejected_by_min_score_falls_back_to_fused_order() {
    let mut h = deps_with(
        FakeStore {
            default: five_hits(),
            ..Default::default()
        },
        None,
        None,
    );
    // 全部候选都被 min_score 淘汰：不能返回空，回退到重排前的顺序。
    h.deps.reranker = Arc::new(MinScoreReranker {
        top_n: 10,
        rejected: vec!["f1.rs", "f2.rs", "f3.rs", "f4.rs", "f5.rs"],
    });
    let pipeline = RetrievalPipeline::new(h.deps, settings(), false);
    let blobs = all_blobs(&["f1.rs", "f2.rs", "f3.rs", "f4.rs", "f5.rs"]);
    let out = pipeline
        .search_with_intent("q", &blobs, QueryIntent::Feature)
        .await
        .unwrap();
    assert_eq!(
        paths(&out.hits),
        vec!["f1.rs", "f2.rs", "f3.rs", "f4.rs", "f5.rs"]
    );
}

#[tokio::test]
async fn selector_uses_settings_max_chunks_per_path_without_intent() {
    let same_file = vec![
        hit("a.rs", 1, 5, 0.9),
        hit("a.rs", 20, 25, 0.8),
        hit("a.rs", 40, 45, 0.7),
    ];
    for (cap, expected) in [(1usize, 1usize), (3, 3)] {
        let h = deps_with(
            FakeStore {
                default: same_file.clone(),
                ..Default::default()
            },
            None,
            None,
        );
        let mut s = settings();
        s.intent_classification_enabled = false;
        s.max_chunks_per_path = cap;
        let pipeline = RetrievalPipeline::new(h.deps, s, true);
        let out = pipeline.search("q", &all_blobs(&["a.rs"])).await.unwrap();
        assert_eq!(out.hits.len(), expected, "max_chunks_per_path={cap}");
    }
}

#[tokio::test]
async fn translate_mode_skips_ascii_and_keeps_first_line() {
    // 纯 ASCII 问题不调用 LLM。
    let client = FakeLlm::ok("ignored");
    let rewriter = QueryRewriter::new(client.clone(), "m", 3).with_translate_only(true);
    assert_eq!(
        rewriter.rewrite("how is the config loaded").await,
        vec!["how is the config loaded"]
    );
    assert_eq!(client.calls(), 0);

    // 非 ASCII 问题：原查询 + 英文句，多余的行被丢弃。
    let client = FakeLlm::ok("how to load config\nextra line");
    let rewriter = QueryRewriter::new(client.clone(), "m", 3).with_translate_only(true);
    let out = rewriter.rewrite("如何加载配置").await;
    assert_eq!(out, vec!["如何加载配置", "how to load config"]);
    let messages = client.messages.lock().unwrap();
    assert!(messages[0][0].content.contains("如何加载配置"));
}

/// 记录收到的重排查询，原样返回候选。
#[derive(Default)]
struct RecordingReranker {
    queries: Mutex<Vec<String>>,
}

#[async_trait]
impl Reranker for RecordingReranker {
    async fn rerank(&self, query: &str, hits: Vec<SearchHit>) -> OceResult<Vec<SearchHit>> {
        self.queries.lock().unwrap().push(query.to_owned());
        Ok(hits)
    }
}

#[tokio::test]
async fn translate_mode_appends_english_hint_to_rerank_query() {
    let run = |translate: bool| async move {
        let store = FakeStore {
            default: vec![hit("a.rs", 1, 2, 0.5)],
            ..Default::default()
        };
        let mut h = deps_with(store, None, None);
        let reranker = Arc::new(RecordingReranker::default());
        h.deps.reranker = reranker.clone();
        let llm = FakeLlm::ok("how to load config");
        h.deps.rewriter = Some(QueryRewriter::new(llm, "m", 3).with_translate_only(translate));
        let pipeline = RetrievalPipeline::new(h.deps, settings(), true);
        pipeline
            .search_with_intent("如何加载配置", &all_blobs(&["a.rs"]), QueryIntent::Feature)
            .await
            .unwrap();
        reranker.queries.lock().unwrap().clone()
    };
    assert_eq!(run(true).await, ["如何加载配置\nhow to load config"]);
    // 扩展模式不改重排查询。
    assert_eq!(run(false).await, ["如何加载配置"]);
}

#[tokio::test]
async fn translate_mode_hint_reaches_rerank_in_path_branch_too() {
    // 路径分支同样用译文做 dense 与路径召回，重排查询也要带上译文，与内容分支一致（原先路径分支传的是 None）。
    let run = |translate: bool| async move {
        let store = FakeStore {
            default: vec![hit("src/config.rs", 1, 2, 0.5)],
            ..Default::default()
        };
        let path = FakePath {
            results: vec![PathSearchResult {
                path: "src/config.rs".into(),
                blob_name: "blob:src/config.rs".into(),
                score: 0.8,
            }],
        };
        let mut h = deps_with(store, None, Some(path));
        let reranker = Arc::new(RecordingReranker::default());
        h.deps.reranker = reranker.clone();
        let llm = FakeLlm::ok("where is the config file");
        h.deps.rewriter = Some(QueryRewriter::new(llm, "m", 3).with_translate_only(translate));
        let out = RetrievalPipeline::new(h.deps, settings(), true)
            .search_with_intent(
                "配置文件在哪里",
                &all_blobs(&["src/config.rs"]),
                QueryIntent::Path,
            )
            .await
            .unwrap();
        assert!(out.audit.path_boosted);
        reranker.queries.lock().unwrap().clone()
    };
    assert_eq!(
        run(true).await,
        ["配置文件在哪里\nwhere is the config file"]
    );
    // 扩展模式不改重排查询。
    assert_eq!(run(false).await, ["配置文件在哪里"]);
}

// ---------------------------------------------------------------------------
// 标识符出现位置通道 + 选择保底
// ---------------------------------------------------------------------------

struct FakeIdent {
    recall: IdentRecall,
    calls: Mutex<usize>,
}

impl FakeIdent {
    fn new(recall: IdentRecall) -> Arc<Self> {
        Arc::new(Self {
            recall,
            calls: Mutex::new(0),
        })
    }
    fn calls(&self) -> usize {
        *self.calls.lock().unwrap()
    }
}

#[async_trait]
impl IdentSearchStore for FakeIdent {
    async fn search_ident(
        &self,
        _terms: &[IdentTerm],
        _allowed_blob_names: &[String],
        _top_k: usize,
        _max_per_path: usize,
    ) -> OceResult<IdentRecall> {
        *self.calls.lock().unwrap() += 1;
        Ok(self.recall.clone())
    }
}

fn sm4_bcrypt_terms(_: &str) -> Vec<IdentTerm> {
    vec![IdentTerm::strong("SM4"), IdentTerm::strong("BCrypt")]
}

fn no_symbols(_: &str) -> Vec<String> {
    Vec::new()
}

fn no_terms(_: &str) -> Vec<IdentTerm> {
    Vec::new()
}

fn text_hit(path: &str, content: &str, score: f64) -> SearchHit {
    SearchHit {
        content: content.to_owned(),
        ..hit(path, 1, 5, score)
    }
}

/// SM4 有 12 个文件的高分命中，BCrypt 只有一个文件：不保底时 BCrypt 被挤出最终结果。
/// `reserved`：`"bcrypt"` = 保底 BCrypt 的 chunk，`"dense0"` = 保底一个本来就入选的 chunk，其它 = 不保底。
fn sm4_bcrypt_fixture(reserved: &str) -> (Harness, Arc<FakeIdent>, Vec<String>) {
    let dense: Vec<SearchHit> = (0..12)
        .map(|i| {
            text_hit(
                &format!("sm4/Sm4Impl{i}.java"),
                "class X { Sm4 sm4; }",
                0.9 - 0.01 * i as f64,
            )
        })
        .collect();
    let bcrypt = text_hit(
        "jmsf/JmsfBCryptServiceImpl.java",
        "class JmsfBCryptServiceImpl {}",
        0.5,
    );
    let mut blobs: Vec<String> = dense.iter().map(|h| h.blob_name.clone()).collect();
    blobs.push(bcrypt.blob_name.clone());
    let group = |hits: Vec<SearchHit>| {
        vec![ReserveGroup {
            hits,
            target: 1,
            top_n: false,
        }]
    };
    let reserved_groups = match reserved {
        "bcrypt" => group(vec![bcrypt.clone()]),
        "dense0" => group(vec![dense[0].clone()]),
        _ => Vec::new(),
    };
    let ident = FakeIdent::new(IdentRecall {
        hits: vec![bcrypt],
        weight_scale: 1.0,
        reserved: reserved_groups,
        ..Default::default()
    });
    let mut h = deps_with(
        FakeStore {
            default: dense,
            ..Default::default()
        },
        None,
        None,
    );
    h.deps.ident_store = Some(ident.clone());
    (h, ident, blobs)
}

#[tokio::test]
async fn reserve_keeps_the_rare_identifier_in_final_selection() {
    // 修前（没有保底名单）：BCrypt 被 12 个 SM4 文件挤出前 10。
    let (h, _, blobs) = sm4_bcrypt_fixture("none");
    let pipeline = RetrievalPipeline::new(h.deps, settings(), true)
        .with_symbol_extractor(no_symbols)
        .with_ident_extractor(sm4_bcrypt_terms);
    let before = pipeline
        .search("SM4 和 BCrypt 加密实现", &blobs)
        .await
        .unwrap();
    assert!(
        !paths(&before.hits).iter().any(|p| p.contains("BCrypt")),
        "{:?}",
        paths(&before.hits)
    );

    // 修后：保底候选来自通道自己的排序。即使 rerank 的 top_n 已把 BCrypt 截掉（幸存者里没有它），
    // 它也入选，且保底不超过一半名额。
    let (mut h, _, blobs) = sm4_bcrypt_fixture("bcrypt");
    h.deps.reranker = Arc::new(TruncatingReranker(10));
    let pipeline = RetrievalPipeline::new(h.deps, settings(), true)
        .with_symbol_extractor(no_symbols)
        .with_ident_extractor(sm4_bcrypt_terms);
    let after = pipeline
        .search("SM4 和 BCrypt 加密实现", &blobs)
        .await
        .unwrap();
    assert!(
        paths(&after.hits).iter().any(|p| p.contains("BCrypt")),
        "{:?}",
        paths(&after.hits)
    );
    assert_eq!(after.hits.len(), before.hits.len());
    // 其余名额仍按原顺序给 SM4：展示顺序保持原有排名。
    let sm4_paths: Vec<&str> = paths(&after.hits)
        .into_iter()
        .filter(|p| p.contains("sm4/"))
        .collect();
    let mut sorted = sm4_paths.clone();
    sorted.sort();
    assert_eq!(sm4_paths, sorted);
}

#[tokio::test]
async fn reserve_already_selected_is_bit_identical() {
    let (h, _, blobs) = sm4_bcrypt_fixture("none");
    let base = RetrievalPipeline::new(h.deps, settings(), true)
        .with_symbol_extractor(no_symbols)
        .with_ident_extractor(sm4_bcrypt_terms)
        .search("q", &blobs)
        .await
        .unwrap();
    let (h, _, blobs) = sm4_bcrypt_fixture("dense0");
    let one = RetrievalPipeline::new(h.deps, settings(), true)
        .with_symbol_extractor(no_symbols)
        .with_ident_extractor(sm4_bcrypt_terms)
        .search("q", &blobs)
        .await
        .unwrap();
    assert_eq!(base.hits, one.hits);
}

#[tokio::test]
async fn ident_channel_is_inert_without_clues_or_when_disabled() {
    let plain = |store: FakeStore| deps_with(store, None, None);
    let dense = vec![hit("a.rs", 1, 2, 0.9), hit("b.rs", 1, 2, 0.8)];
    let blobs = all_blobs(&["a.rs", "b.rs", "c.rs"]);
    let make = || FakeStore {
        default: dense.clone(),
        ..Default::default()
    };
    let baseline = RetrievalPipeline::new(plain(make()).deps, settings(), true)
        .search("how does it work", &blobs)
        .await
        .unwrap();

    let ident = FakeIdent::new(IdentRecall {
        hits: vec![hit("c.rs", 1, 2, 1.0)],
        weight_scale: 1.0,
        ..Default::default()
    });
    // 无代码线索：通道不运行（存储不被调用），结果与审计阶段都和没有通道时一致。
    let mut h = plain(make());
    h.deps.ident_store = Some(ident.clone());
    let out = RetrievalPipeline::new(h.deps, settings(), true)
        .with_ident_extractor(no_terms)
        .search("how does it work", &blobs)
        .await
        .unwrap();
    assert_eq!(ident.calls(), 0);
    assert_eq!(out.hits, baseline.hits);
    assert!(out.audit.stage_ms("ident").is_none() && out.audit.ident_pending.is_none());

    // 有线索但 RETRIEVAL_IDENT_ENABLED=false：同样不运行、逐位一致。
    let mut h = plain(make());
    h.deps.ident_store = Some(ident.clone());
    let off = RetrievalSettings {
        ident_enabled: false,
        ..settings()
    };
    let out = RetrievalPipeline::new(h.deps, off, true)
        .with_ident_extractor(sm4_bcrypt_terms)
        .search("SM4 BCrypt", &blobs)
        .await
        .unwrap();
    assert_eq!(ident.calls(), 0);
    assert_eq!(out.hits, baseline.hits);

    // 开启且有线索：运行，命中进入候选。
    let mut h = plain(make());
    h.deps.ident_store = Some(ident.clone());
    let out = RetrievalPipeline::new(h.deps, settings(), true)
        .with_ident_extractor(sm4_bcrypt_terms)
        .search("SM4 BCrypt", &blobs)
        .await
        .unwrap();
    assert_eq!(ident.calls(), 1);
    assert!(paths(&out.hits).contains(&"c.rs"));
    assert!(out.audit.stage_ms("ident").is_some());
}

#[tokio::test]
async fn pending_index_is_audited_and_announced() {
    let ident = FakeIdent::new(IdentRecall {
        index_pending: Some("签名尚在构建".to_owned()),
        ..Default::default()
    });
    let mut h = deps_with(
        FakeStore {
            default: vec![hit("a.rs", 1, 2, 0.9)],
            ..Default::default()
        },
        None,
        None,
    );
    h.deps.ident_store = Some(ident);
    let out = RetrievalPipeline::new(h.deps, settings(), true)
        .with_ident_extractor(sm4_bcrypt_terms)
        .search("SM4 BCrypt", &all_blobs(&["a.rs"]))
        .await
        .unwrap();
    // 其它通道照常出结果，但审计记录了未就绪，输出最前面带固定提示。
    assert_eq!(paths(&out.hits), vec!["a.rs"]);
    assert_eq!(out.audit.ident_pending.as_deref(), Some("签名尚在构建"));
    assert!(out.audit.stage_ms("ident_pending").is_some());
    let text = format_retrieval_with_notice(&out.hits, out.audit.ident_pending.is_some());
    assert_eq!(
        text.lines().next(),
        Some("[提示] 标识符索引尚未就绪，本次结果未包含标识符召回，请稍后重试。")
    );
    assert_eq!(IDENT_PENDING_NOTICE, text.lines().next().unwrap());
    // 没有 pending 时输出与 format_retrieval 完全相同。
    assert_eq!(
        format_retrieval_with_notice(&out.hits, false),
        format_retrieval(&out.hits)
    );
}

// ---------------------------------------------------------------------------
// RERANK_MIN_KEEP：rerank 幸存者过少时用融合顺序补足
// ---------------------------------------------------------------------------

fn eight_hits() -> Vec<SearchHit> {
    (1..=8)
        .map(|i| hit(&format!("f{i}.rs"), 1, 2, 1.0 - 0.1 * f64::from(i)))
        .collect()
}

async fn run_with_min_keep(reranker: Arc<dyn Reranker>, min_keep: usize) -> Vec<SearchHit> {
    let mut h = deps_with(
        FakeStore {
            default: eight_hits(),
            ..Default::default()
        },
        None,
        None,
    );
    h.deps.reranker = reranker;
    let blobs: Vec<String> = (1..=8).map(|i| format!("blob:f{i}.rs")).collect();
    RetrievalPipeline::new(h.deps, settings(), false)
        .with_rerank_min_keep(min_keep)
        .search_with_intent("q", &blobs, QueryIntent::Feature)
        .await
        .unwrap()
        .hits
}

#[tokio::test]
async fn min_keep_fills_up_after_survivors_without_touching_them() {
    // 只有 f3、f6 通过 min_score（分数改写为 0.9）：补足到 5 个，补足项按融合顺序排在幸存者之后。
    let only = || -> Arc<dyn Reranker> {
        Arc::new(MinScoreReranker {
            top_n: 10,
            rejected: vec!["f1.rs", "f2.rs", "f4.rs", "f5.rs", "f7.rs", "f8.rs"],
        })
    };
    let base = run_with_min_keep(only(), 0).await;
    assert_eq!(paths(&base), vec!["f3.rs", "f6.rs"]);

    let filled = run_with_min_keep(only(), 5).await;
    assert_eq!(
        paths(&filled),
        vec!["f3.rs", "f6.rs", "f1.rs", "f2.rs", "f4.rs"]
    );
    // 幸存者的顺序与分数不变；补足项分数不超过最后一个幸存者。
    assert_eq!(&filled[..2], &base[..]);
    assert!(filled[2..].iter().all(|h| h.score <= filled[1].score));
}

#[tokio::test]
async fn min_keep_is_noop_when_enough_survive_or_zero() {
    let many = || -> Arc<dyn Reranker> {
        Arc::new(MinScoreReranker {
            top_n: 10,
            rejected: vec!["f1.rs", "f2.rs"],
        })
    };
    // 幸存者 6 个 >= 5：与 min_keep=0 逐位一致。
    assert_eq!(
        run_with_min_keep(many(), 5).await,
        run_with_min_keep(many(), 0).await
    );
    // 幸存者 1 个：min_keep=0 与旧行为一致（只剩 1 个），min_keep=5 补足到 5 个。
    let one = || -> Arc<dyn Reranker> {
        Arc::new(MinScoreReranker {
            top_n: 1,
            rejected: vec![],
        })
    };
    assert_eq!(run_with_min_keep(one(), 0).await.len(), 1);
    assert_eq!(run_with_min_keep(one(), 5).await.len(), 5);
}

#[tokio::test]
async fn min_keep_keeps_existing_fallback_when_all_rejected() {
    let none = || -> Arc<dyn Reranker> {
        Arc::new(MinScoreReranker {
            top_n: 10,
            rejected: vec![
                "f1.rs", "f2.rs", "f3.rs", "f4.rs", "f5.rs", "f6.rs", "f7.rs", "f8.rs",
            ],
        })
    };
    let base = run_with_min_keep(none(), 0).await;
    assert_eq!(base.len(), 8);
    assert_eq!(run_with_min_keep(none(), 5).await, base);
}

#[tokio::test]
async fn single_strong_identifier_reserves_handler_chunks_missing_from_rerank() {
    // 单个强标识符：通道排序前两位是处理类（Processor、GlobalConfigure），
    // rerank 幸存者（top_n=10）全是贴了注解的 Controller。
    let controllers: Vec<SearchHit> = (0..12)
        .map(|i| {
            text_hit(
                &format!("web/Ctl{i}.java"),
                "@CestcIgnore\n@GetMapping class Ctl {}",
                0.9 - 0.01 * i as f64,
            )
        })
        .collect();
    let processor = text_hit(
        "proc/CheckAnnaProcessor.java",
        "m.isAnnotationPresent(CestcIgnore.class)",
        0.5,
    );
    let global = text_hit("cfg/GlobalConfigure.java", "skip(CestcIgnore.class)", 0.4);
    let mut blobs: Vec<String> = controllers.iter().map(|h| h.blob_name.clone()).collect();
    blobs.push(processor.blob_name.clone());
    blobs.push(global.blob_name.clone());
    let run = |reserved: Vec<SearchHit>| {
        let ident = FakeIdent::new(IdentRecall {
            hits: vec![processor.clone(), global.clone()],
            weight_scale: 1.0,
            reserved: if reserved.is_empty() {
                Vec::new()
            } else {
                vec![ReserveGroup {
                    hits: reserved,
                    target: 2,
                    top_n: true,
                }]
            },
            ..Default::default()
        });
        let mut h = deps_with(
            FakeStore {
                default: controllers.clone(),
                ..Default::default()
            },
            None,
            None,
        );
        h.deps.ident_store = Some(ident);
        h.deps.reranker = Arc::new(TruncatingReranker(10));
        let blobs = blobs.clone();
        async move {
            RetrievalPipeline::new(h.deps, settings(), true)
                .with_symbol_extractor(no_symbols)
                .with_ident_extractor(|_| vec![IdentTerm::strong("@CestcIgnore")])
                .search("加了 @CestcIgnore 注解的接口怎么放行", &blobs)
                .await
                .unwrap()
        }
    };
    let before = run(Vec::new()).await;
    assert!(
        !paths(&before.hits)
            .iter()
            .any(|p| p.contains("GlobalConfigure")),
        "{:?}",
        paths(&before.hits)
    );
    let after = run(vec![processor.clone(), global.clone()]).await;
    let got = paths(&after.hits);
    assert!(
        got.contains(&"proc/CheckAnnaProcessor.java") && got.contains(&"cfg/GlobalConfigure.java"),
        "{got:?}"
    );
    assert_eq!(after.hits.len(), before.hits.len());
}

#[tokio::test]
async fn top_n_reserve_skips_selected_and_fills_the_missing_handler() {
    // 处理文件 A(定义)、B、C：A、B 已在 rerank 幸存者/最终选择里，C 被 Controller 压下去 -> 补入 C。
    let a = text_hit("anno/CestcIgnore.java", "@interface CestcIgnore", 0.9);
    let b = text_hit("proc/CheckAnnaProcessor.java", "x(CestcIgnore.class)", 0.8);
    let c = text_hit("cfg/GlobalConfigure.java", "y(CestcIgnore.class)", 0.3);
    let controllers: Vec<SearchHit> = (0..12)
        .map(|i| {
            text_hit(
                &format!("web/Ctl{i}.java"),
                "@CestcIgnore",
                0.7 - 0.01 * i as f64,
            )
        })
        .collect();
    let mut dense = controllers.clone();
    dense.push(a.clone());
    dense.push(b.clone());
    let mut blobs: Vec<String> = dense.iter().map(|h| h.blob_name.clone()).collect();
    blobs.push(c.blob_name.clone());
    let run = |groups: Vec<ReserveGroup>| {
        let ident = FakeIdent::new(IdentRecall {
            hits: vec![a.clone(), b.clone(), c.clone()],
            weight_scale: 1.0,
            reserved: groups,
            ..Default::default()
        });
        let mut h = deps_with(
            FakeStore {
                default: dense.clone(),
                ..Default::default()
            },
            None,
            None,
        );
        h.deps.ident_store = Some(ident);
        let blobs = blobs.clone();
        async move {
            RetrievalPipeline::new(h.deps, settings(), true)
                .with_symbol_extractor(no_symbols)
                .with_ident_extractor(|_| vec![IdentTerm::strong("@CestcIgnore")])
                .search("q", &blobs)
                .await
                .unwrap()
        }
    };
    let before = run(Vec::new()).await;
    assert!(!paths(&before.hits).contains(&"cfg/GlobalConfigure.java"));
    let after = run(vec![ReserveGroup {
        hits: vec![a.clone(), b.clone(), c.clone()],
        target: 3,
        top_n: true,
    }])
    .await;
    let got = paths(&after.hits);
    for p in [
        "anno/CestcIgnore.java",
        "proc/CheckAnnaProcessor.java",
        "cfg/GlobalConfigure.java",
    ] {
        assert!(got.contains(&p), "{p} 不在 {got:?}");
    }
}

#[tokio::test]
async fn top_n_reserve_protects_counted_members_when_reselecting() {
    // top_k=10：8 个普通 + 处理文件 A、B 已入选，目标 A、B、C；补入 C 后重选不能把已计入的 B（或 A）挤掉。
    let a = text_hit("anno/CestcIgnore.java", "@interface CestcIgnore", 0.5);
    let b = text_hit("proc/CheckAnnaProcessor.java", "x(CestcIgnore.class)", 0.4);
    let c = text_hit("cfg/GlobalConfigure.java", "y(CestcIgnore.class)", 0.3);
    let mut dense: Vec<SearchHit> = (0..8)
        .map(|i| {
            text_hit(
                &format!("web/Ctl{i}.java"),
                "@CestcIgnore",
                0.9 - 0.01 * i as f64,
            )
        })
        .collect();
    dense.push(a.clone());
    dense.push(b.clone());
    let mut blobs: Vec<String> = dense.iter().map(|h| h.blob_name.clone()).collect();
    blobs.push(c.blob_name.clone());
    let ident = FakeIdent::new(IdentRecall {
        hits: vec![c.clone()],
        weight_scale: 1.0,
        reserved: vec![ReserveGroup {
            hits: vec![a.clone(), b.clone(), c.clone()],
            target: 3,
            top_n: true,
        }],
        ..Default::default()
    });
    let mut h = deps_with(
        FakeStore {
            default: dense,
            ..Default::default()
        },
        None,
        None,
    );
    h.deps.ident_store = Some(ident);
    let out = RetrievalPipeline::new(h.deps, settings(), true)
        .with_symbol_extractor(no_symbols)
        .with_ident_extractor(|_| vec![IdentTerm::strong("@CestcIgnore")])
        .search("q", &blobs)
        .await
        .unwrap();
    let got = paths(&out.hits);
    assert_eq!(got.len(), 10, "{got:?}");
    for p in [
        "anno/CestcIgnore.java",
        "proc/CheckAnnaProcessor.java",
        "cfg/GlobalConfigure.java",
    ] {
        assert!(got.contains(&p), "{p} 不在 {got:?}");
    }
}

// ---------------------------------------------------------------------------
// 结果确定性：rerank 分数取整 + 同分全序
// ---------------------------------------------------------------------------

/// 模拟远端 rerank：每次调用给每个候选的分数加 ±0.0004 的抖动（小于取整精度 0.001 的一半），
/// 基础分都落在取整格子的中心，所以取整后每次结果一致；返回顺序按带抖动的分数。
struct JitterReranker {
    calls: Mutex<u64>,
}

impl JitterReranker {
    fn new() -> Self {
        Self {
            calls: Mutex::new(0),
        }
    }
}

#[async_trait]
impl Reranker for JitterReranker {
    async fn rerank(&self, _query: &str, hits: Vec<SearchHit>) -> OceResult<Vec<SearchHit>> {
        let call = {
            let mut c = self.calls.lock().unwrap();
            *c += 1;
            *c
        };
        let mut out: Vec<SearchHit> = hits
            .into_iter()
            .enumerate()
            .map(|(i, h)| {
                // 基础分：f1/f2/f3 同为 0.5（取整后并列），其余递减。
                let base = match h.path.as_str() {
                    "f1.rs" | "f2.rs" | "f3.rs" => 0.5,
                    p => 0.4 - 0.01 * p.len() as f64,
                };
                // 伪随机抖动，范围 [-0.0004, 0.0004]。
                let r = (call.wrapping_mul(2654435761).wrapping_add(i as u64 * 40503)) % 801;
                let jitter = (r as f64 - 400.0) / 1_000_000.0;
                SearchHit {
                    score: base + jitter,
                    ..h
                }
            })
            .collect();
        out.sort_by(|a, b| b.score.total_cmp(&a.score));
        Ok(out)
    }
}

async fn run_with_reranker_on(
    reranker: Arc<dyn Reranker>,
    candidates: Vec<SearchHit>,
) -> Vec<SearchHit> {
    let blobs: Vec<String> = candidates.iter().map(|h| h.blob_name.clone()).collect();
    let mut h = deps_with(
        FakeStore {
            default: candidates,
            ..Default::default()
        },
        None,
        None,
    );
    h.deps.reranker = reranker;
    RetrievalPipeline::new(h.deps, settings(), false)
        .search_with_intent("q", &blobs, QueryIntent::Feature)
        .await
        .unwrap()
        .hits
}

#[tokio::test]
async fn jittery_rerank_scores_give_identical_results_twenty_times() {
    let mut h = deps_with(
        FakeStore {
            default: eight_hits(),
            ..Default::default()
        },
        None,
        None,
    );
    h.deps.reranker = Arc::new(JitterReranker::new());
    let blobs: Vec<String> = (1..=8).map(|i| format!("blob:f{i}.rs")).collect();
    let pipeline = RetrievalPipeline::new(h.deps, settings(), false);
    let first = pipeline
        .search_with_intent("q", &blobs, QueryIntent::Feature)
        .await
        .unwrap()
        .hits;
    // 取整后 f1/f2/f3 并列 0.5，按路径升序排在前面。
    assert_eq!(&paths(&first)[..3], ["f1.rs", "f2.rs", "f3.rs"]);
    assert!(first.iter().take(3).all(|h| h.score == 0.5));
    for _ in 0..19 {
        let again = pipeline
            .search_with_intent("q", &blobs, QueryIntent::Feature)
            .await
            .unwrap()
            .hits;
        assert_eq!(again, first, "同一查询每次结果必须逐位一致");
    }
}

#[tokio::test]
async fn result_does_not_depend_on_candidate_input_order() {
    let rerank = || -> Arc<dyn Reranker> {
        Arc::new(MinScoreReranker {
            top_n: 10,
            rejected: vec!["f2.rs"],
        })
    };
    let base = run_with_reranker_on(rerank(), eight_hits()).await;
    // 分数相同（0.9）的幸存者按路径升序。
    assert_eq!(
        paths(&base),
        vec![
            "f1.rs", "f3.rs", "f4.rs", "f5.rs", "f6.rs", "f7.rs", "f8.rs"
        ]
    );
    let mut reversed = eight_hits();
    reversed.reverse();
    assert_eq!(run_with_reranker_on(rerank(), reversed).await, base);
    let mut rotated = eight_hits();
    rotated.rotate_left(3);
    assert_eq!(run_with_reranker_on(rerank(), rotated).await, base);
}

#[tokio::test]
async fn passthrough_reranker_keeps_unrounded_scores() {
    // NoopReranker 原样返回：分数没有被替换，不取整（0.12345 保持原样），同分保持融合顺序（稳定排序）。
    let hits = vec![
        hit("z.rs", 1, 2, 0.12345),
        hit("a.rs", 1, 2, 0.12345),
        hit("m.rs", 1, 2, 0.5),
    ];
    let out = run_with_reranker_on(Arc::new(NoopReranker), hits).await;
    assert_eq!(paths(&out), vec!["m.rs", "z.rs", "a.rs"]);
    assert_eq!(out[1].score, 0.12345);
    assert_eq!(out[2].score, 0.12345);
}

// ---------------------------------------------------------------------------
// 承诺固定成测试：无代码线索的问题，标识符通道开启与关闭输出逐位一致
// ---------------------------------------------------------------------------

#[tokio::test]
async fn queries_without_code_clues_are_bit_identical_with_ident_channel_on_or_off() {
    // 通道（若被调用）会返回一个本不在稠密召回里的 chunk 与保底名单：只要无线索时通道真的被触发，结果必变。
    let intruder = text_hit("auth/LockPolicy.java", "class LockPolicy {}", 0.5);
    let build = |ident_enabled: bool| {
        let ident = FakeIdent::new(IdentRecall {
            hits: vec![intruder.clone()],
            weight_scale: 1.0,
            reserved: vec![ReserveGroup {
                hits: vec![intruder.clone()],
                target: 1,
                top_n: false,
            }],
            ..Default::default()
        });
        let mut h = deps_with(
            FakeStore {
                default: eight_hits(),
                ..Default::default()
            },
            None,
            None,
        );
        h.deps.ident_store = Some(ident.clone());
        h.deps.reranker = Arc::new(MinScoreReranker {
            top_n: 5,
            rejected: vec!["f2.rs"],
        });
        // 默认的 extract_ident_terms，不注入替身。
        let pipeline = RetrievalPipeline::new(
            h.deps,
            RetrievalSettings {
                ident_enabled,
                ..settings()
            },
            false,
        );
        (pipeline, ident)
    };
    let mut blobs: Vec<String> = (1..=8).map(|i| format!("blob:f{i}.rs")).collect();
    blobs.push(intruder.blob_name.clone());
    let queries = [
        "登录密码输错锁定",
        "用户登录失败次数过多后账号如何被锁定",
        "how does the retry logic work",
        "数据字典怎么缓存",
        "where is the configuration loaded",
    ];
    for q in queries {
        let (on, ident_on) = build(true);
        let (off, ident_off) = build(false);
        let a = on.search(q, &blobs).await.unwrap();
        let b = off.search(q, &blobs).await.unwrap();
        assert_eq!(a.hits, b.hits, "{q}");
        assert_eq!(ident_on.calls(), 0, "无线索的问题不得触发标识符通道: {q}");
        assert_eq!(ident_off.calls(), 0);
        assert!(a.audit.stage_ms("ident").is_none(), "{q}");
    }
    // 对照：带代码线索的问题会触发通道，结果与关闭时不同（排除「两边都没跑」的假阳性）。
    let (on, ident_on) = build(true);
    let (off, _) = build(false);
    let q = "@CestcIgnore 怎么放行 BCryptService";
    let a = on.search(q, &blobs).await.unwrap();
    let b = off.search(q, &blobs).await.unwrap();
    assert_eq!(ident_on.calls(), 1);
    assert_ne!(a.hits, b.hits);
}

// ---------------------------------------------------------------------------
// 多目标问题按子问题重排（RERANK_SPLIT_TARGETS / RERANK_SPLIT_RESERVE）
// ---------------------------------------------------------------------------

const MULTI_Q: &str = "用户密码支持哪些加密方式，SM4 和 BCrypt 的实现在哪里";

/// 拆分时实际发给 rerank 的全部查询（原问题 + 各子问题），排序后便于与调用记录比较。
fn split_queries_sorted() -> Vec<String> {
    let mut all = vec![MULTI_Q.to_owned()];
    all.extend(multi_subs());
    all.sort();
    all
}

/// `[通用子问题, SM4 子问题, BCrypt 子问题]`。
fn multi_subs() -> Vec<String> {
    let subs = oce_intent::split_target_queries(MULTI_Q).unwrap();
    assert_eq!(
        subs,
        [
            "用户密码支持哪些加密方式",
            "用户密码支持哪些加密方式，SM4 的实现在哪里",
            "用户密码支持哪些加密方式，BCrypt 的实现在哪里",
        ]
    );
    subs
}

/// 按查询给分的假 API reranker：`scores[查询][路径]`，表里没有的候选、取整（3 位）后低于 `min_score` 的候选被淘汰；
/// 输出按分数降序、截断到 `top_n`。`order` 非空时各次调用按其中的顺序依次完成（不依赖计时：排在后面的调用
/// 等前面的完成后才返回，若调用不是并发执行就会卡住）；`failing` 里的查询返回错误；
/// `passthrough` 里的查询原样返回候选（模拟请求失败降级为检索原顺序）；
/// `flip = (查询, 路径, 奇数次分数, 偶数次分数)` 模拟远端分数在取整边界附近来回波动；
/// `stall` 里的查询永远不返回（模拟慢到等不起的子请求）。
#[derive(Default)]
struct ScriptedReranker {
    scores: HashMap<String, HashMap<String, f64>>,
    order: Vec<String>,
    /// 已完成的调用数（按 `order` 轮到谁）。
    turn: Option<tokio::sync::watch::Sender<usize>>,
    failing: Vec<String>,
    passthrough: Vec<String>,
    stall: Vec<String>,
    flip: Option<(String, String, f64, f64)>,
    min_score: f64,
    top_n: usize,
    calls: Mutex<Vec<String>>,
    finished: Mutex<Vec<String>>,
}

impl ScriptedReranker {
    fn new(scores: Vec<(&str, Vec<(&str, f64)>)>) -> Self {
        Self {
            scores: scores
                .into_iter()
                .map(|(q, table)| {
                    (
                        q.to_owned(),
                        table.into_iter().map(|(p, s)| (p.to_owned(), s)).collect(),
                    )
                })
                .collect(),
            min_score: 0.5,
            top_n: 10,
            ..Default::default()
        }
    }
    fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }
    fn sorted_calls(&self) -> Vec<String> {
        let mut calls = self.calls();
        calls.sort();
        calls
    }
    fn calls_of(&self, query: &str) -> usize {
        self.calls().iter().filter(|q| *q == query).count()
    }
}

#[async_trait]
impl Reranker for ScriptedReranker {
    async fn rerank(&self, query: &str, hits: Vec<SearchHit>) -> OceResult<Vec<SearchHit>> {
        let nth = {
            let mut calls = self.calls.lock().unwrap();
            calls.push(query.to_owned());
            calls.iter().filter(|q| *q == query).count()
        };
        if self.stall.iter().any(|q| q == query) {
            std::future::pending::<()>().await;
        }
        let position = self.order.iter().position(|q| q == query);
        if let (Some(position), Some(turn)) = (position, &self.turn) {
            let mut rx = turn.subscribe();
            rx.wait_for(|done| *done == position).await.unwrap();
        }
        self.finished.lock().unwrap().push(query.to_owned());
        if let Some(turn) = &self.turn {
            turn.send_modify(|done| *done += 1);
        }
        if self.failing.iter().any(|q| q == query) {
            return Err(OceError::Infrastructure("rerank boom".to_owned()));
        }
        if self.passthrough.iter().any(|q| q == query) {
            return Ok(hits.into_iter().take(self.top_n).collect());
        }
        let table = self.scores.get(query);
        let mut out: Vec<SearchHit> = hits
            .into_iter()
            .filter_map(|h| {
                let flipped = self
                    .flip
                    .as_ref()
                    .filter(|(q, p, _, _)| q == query && *p == h.path)
                    .map(|(_, _, odd, even)| if nth % 2 == 1 { *odd } else { *even });
                let score = flipped.or_else(|| table.and_then(|t| t.get(&h.path)).copied())?;
                ((score * 1000.0).round() / 1000.0 >= self.min_score)
                    .then_some(SearchHit { score, ..h })
            })
            .collect();
        out.sort_by(|a, b| b.score.total_cmp(&a.score));
        out.truncate(self.top_n);
        Ok(out)
    }
}

const SM4_UTIL: &str = "crypto/Sm4Util.java";
const SM4_CONFIG: &str = "crypto/Sm4Config.java";
const BCRYPT: &str = "crypto/BCryptEncoder.java";
const ENCRYPT_DATA: &str = "crypto/EncryptDecryptData.java";
const LOGIN: &str = "web/LoginController.java";
const USER: &str = "web/UserController.java";

fn split_candidates() -> Vec<SearchHit> {
    [
        SM4_UTIL,
        SM4_CONFIG,
        BCRYPT,
        ENCRYPT_DATA,
        LOGIN,
        USER,
        "util/StringUtil.java",
        "util/DateUtil.java",
    ]
    .iter()
    .enumerate()
    .map(|(i, p)| hit(p, 1, 20, 0.9 - 0.05 * i as f64))
    .collect()
}

/// 原问题与三个子问题的打分表：EncryptDecryptData 只回答「支持哪些加密方式」，原问题给它 0.45（被淘汰），
/// 通用子问题给它 0.91。
fn split_reranker() -> ScriptedReranker {
    let subs = multi_subs();
    ScriptedReranker::new(vec![
        (
            MULTI_Q,
            vec![
                (SM4_UTIL, 0.92),
                (SM4_CONFIG, 0.81),
                (BCRYPT, 0.73),
                (LOGIN, 0.55),
                (ENCRYPT_DATA, 0.45),
            ],
        ),
        (
            subs[0].as_str(),
            vec![
                (ENCRYPT_DATA, 0.91),
                (SM4_CONFIG, 0.62),
                (BCRYPT, 0.58),
                (USER, 0.52),
            ],
        ),
        (
            subs[1].as_str(),
            vec![(SM4_UTIL, 0.95), (SM4_CONFIG, 0.88), (ENCRYPT_DATA, 0.57)],
        ),
        (
            subs[2].as_str(),
            vec![(BCRYPT, 0.93), (LOGIN, 0.66), (ENCRYPT_DATA, 0.54)],
        ),
    ])
}

async fn run_split(
    reranker: Arc<dyn Reranker>,
    candidates: Vec<SearchHit>,
    settings: RetrievalSettings,
    split: bool,
    query: &str,
) -> Vec<SearchHit> {
    let blobs: Vec<String> = candidates.iter().map(|h| h.blob_name.clone()).collect();
    let mut h = deps_with(
        FakeStore {
            default: candidates,
            ..Default::default()
        },
        None,
        None,
    );
    h.deps.reranker = reranker;
    RetrievalPipeline::new(h.deps, settings, false)
        .with_rerank_split_targets(split)
        .search(query, &blobs)
        .await
        .unwrap()
        .hits
}

#[tokio::test]
async fn split_rerank_is_inert_without_multiple_strong_targets() {
    for q in [
        "数据字典的缓存刷新是怎么实现的",
        "BCrypt 密码加密的实现在哪里",
        "加了 @CestcIgnore 注解的接口是怎么被识别为免登录放行的",
        "MinIO 文件上传是怎么实现的",
        "Feign 调用下游服务时如何透传请求头里的 token",
        // 线索达到提取上限（可能被截断）：无从判断目标数是否超过 4 个，不拆分。
        "UserService.getUserById、OrderService.getOrderById、RoleService.getRoleById、MenuService.getMenuById 和 BCrypt 的实现在哪里",
    ] {
        let scores: Vec<(&str, f64)> = vec![
            (SM4_UTIL, 0.71),
            (BCRYPT, 0.9),
            (ENCRYPT_DATA, 0.6),
            (LOGIN, 0.6),
            (USER, 0.52),
        ];
        let on = Arc::new(ScriptedReranker::new(vec![(q, scores.clone())]));
        let off = Arc::new(ScriptedReranker::new(vec![(q, scores)]));
        let a = run_split(on.clone(), split_candidates(), settings(), true, q).await;
        let b = run_split(off.clone(), split_candidates(), settings(), false, q).await;
        assert_eq!(on.calls(), [q], "只调用一次、查询是原问题: {q}");
        assert_eq!(off.calls(), [q]);
        assert_eq!(a, b, "{q}");
        assert!(!a.is_empty());
    }
}

#[tokio::test]
async fn split_rerank_lets_the_original_query_decide_the_order() {
    let subs = multi_subs();
    let reranker = Arc::new(split_reranker());
    let out = run_split(
        reranker.clone(),
        split_candidates(),
        settings(),
        true,
        MULTI_Q,
    )
    .await;
    // 原问题与每个子问题对全部候选各调用一次（子问题数 + 1 次）。
    assert_eq!(subs.len(), 3);
    assert_eq!(reranker.sorted_calls(), split_queries_sorted());
    // 关闭开关：只用原问题，EncryptDecryptData 被淘汰。
    let reranker = Arc::new(split_reranker());
    let off = run_split(
        reranker.clone(),
        split_candidates(),
        settings(),
        false,
        MULTI_Q,
    )
    .await;
    assert_eq!(reranker.calls(), [MULTI_Q]);
    assert_eq!(paths(&off), [SM4_UTIL, SM4_CONFIG, BCRYPT, LOGIN]);

    // 原问题的幸存者：相对顺序与分数都和不拆分时一致（子问题里更高的分数不改变它们）。
    assert_eq!(&out[..off.len()], &off[..]);
    // 只在子问题里幸存的候选排在后面，彼此按子问题里的最高分（EncryptDecryptData 0.91 > UserController 0.52），
    // 分数封顶到原问题最后一个幸存者（LoginController 0.55）；哪个子问题都没留下的（StringUtil、DateUtil）不出现。
    assert_eq!(
        paths(&out),
        [SM4_UTIL, SM4_CONFIG, BCRYPT, LOGIN, ENCRYPT_DATA, USER]
    );
    let scores: Vec<f64> = out.iter().map(|h| h.score).collect();
    assert_eq!(scores, [0.92, 0.81, 0.73, 0.55, 0.55, 0.52]);
}

#[tokio::test]
async fn split_rerank_does_not_depend_on_completion_or_input_order() {
    let subs = multi_subs();
    let base = run_split(
        Arc::new(split_reranker()),
        split_candidates(),
        settings(),
        true,
        MULTI_Q,
    )
    .await;
    // 0 = 原问题，1..=3 = 各子问题。
    let all: Vec<String> = std::iter::once(MULTI_Q.to_owned())
        .chain(subs.iter().cloned())
        .collect();
    for (round, order) in [[2, 3, 1, 0], [0, 3, 2, 1], [3, 1, 0, 2]]
        .into_iter()
        .enumerate()
    {
        let order: Vec<String> = order.iter().map(|&i| all[i].clone()).collect();
        let mut reranker = split_reranker();
        reranker.order = order.clone();
        reranker.turn = Some(tokio::sync::watch::channel(0).0);
        let reranker = Arc::new(reranker);
        let mut candidates = split_candidates();
        if round % 2 == 0 {
            candidates.reverse();
        } else {
            candidates.rotate_left(3);
        }
        // 调用若是一个个顺序执行，排在后面完成的调用会一直等下去：超时即说明没有并发。
        let out = tokio::time::timeout(
            Duration::from_secs(10),
            run_split(reranker.clone(), candidates, settings(), true, MULTI_Q),
        )
        .await
        .expect("子问题的 rerank 调用必须并发执行");
        assert_eq!(out, base, "第 {round} 轮");
        assert_eq!(*reranker.finished.lock().unwrap(), order, "第 {round} 轮");
    }
}

#[tokio::test]
async fn split_rerank_keeps_the_general_query_hit_stable() {
    // 原问题给 EncryptDecryptData 的分数在取整边界两侧来回波动（0.4994 -> 0.499 淘汰，0.4996 -> 0.500 保留）：
    // 不拆分时一会儿出现一会儿消失。
    let flip = || {
        let mut r = split_reranker();
        r.flip = Some((MULTI_Q.to_owned(), ENCRYPT_DATA.to_owned(), 0.4994, 0.4996));
        r
    };
    let mut h = deps_with(
        FakeStore {
            default: split_candidates(),
            ..Default::default()
        },
        None,
        None,
    );
    h.deps.reranker = Arc::new(flip());
    let blobs: Vec<String> = split_candidates()
        .iter()
        .map(|c| c.blob_name.clone())
        .collect();
    let off = RetrievalPipeline::new(h.deps, settings(), false).with_rerank_split_targets(false);
    let first = off.search(MULTI_Q, &blobs).await.unwrap().hits;
    let second = off.search(MULTI_Q, &blobs).await.unwrap().hits;
    assert!(!paths(&first).contains(&ENCRYPT_DATA));
    assert!(paths(&second).contains(&ENCRYPT_DATA));

    // 拆分后它在通用子问题里拿到 0.91，每次都在结果里（排在原问题幸存者之后；原问题这次是否留下它
    // 决定它用原问题的 0.5 还是封顶后的 0.55，位置可以变）。
    let mut h = deps_with(
        FakeStore {
            default: split_candidates(),
            ..Default::default()
        },
        None,
        None,
    );
    h.deps.reranker = Arc::new(flip());
    let on = RetrievalPipeline::new(h.deps, settings(), false);
    for _ in 0..10 {
        let hits = on.search(MULTI_Q, &blobs).await.unwrap().hits;
        assert!(paths(&hits).contains(&ENCRYPT_DATA), "{:?}", paths(&hits));
        // 原问题的幸存者始终排在前面、顺序不变。
        assert_eq!(&paths(&hits)[..4], [SM4_UTIL, SM4_CONFIG, BCRYPT, LOGIN]);
    }
}

async fn run_split_reserve(
    reranker: Arc<dyn Reranker>,
    candidates: Vec<SearchHit>,
    final_select_k: usize,
    reserve: usize,
) -> Vec<SearchHit> {
    let blobs: Vec<String> = candidates.iter().map(|h| h.blob_name.clone()).collect();
    let mut h = deps_with(
        FakeStore {
            default: candidates,
            ..Default::default()
        },
        None,
        None,
    );
    h.deps.reranker = reranker;
    let settings = RetrievalSettings {
        final_select_k,
        ..settings()
    };
    RetrievalPipeline::new(h.deps, settings, false)
        .with_rerank_split_reserve(reserve)
        .search(MULTI_Q, &blobs)
        .await
        .unwrap()
        .hits
}

#[tokio::test]
async fn split_rerank_reserves_each_sub_query_top_candidates() {
    // 通用子问题有 5 个高分候选，SM4、BCrypt 子问题的候选分数都低：只按合并分数选 6 个时 BCrypt 一个都进不去。
    // 原问题没有打分表（一个幸存者都没有），合并退回按各子问题里的最高分排。
    let subs = multi_subs();
    let general: Vec<String> = (1..=5).map(|i| format!("src/G{i}.java")).collect();
    let [s1, s2, b1, b2] = ["S1", "S2", "B1", "B2"].map(|n| format!("src/{n}.java"));
    let mut all: Vec<String> = general.clone();
    all.extend([s1.clone(), s2.clone(), b1.clone(), b2.clone()]);
    let candidates: Vec<SearchHit> = all.iter().map(|p| hit(p, 1, 20, 0.5)).collect();
    let reranker = || -> Arc<dyn Reranker> {
        let g: Vec<(&str, f64)> = general
            .iter()
            .enumerate()
            .map(|(i, p)| (p.as_str(), 0.95 - 0.01 * i as f64))
            .collect();
        Arc::new(ScriptedReranker::new(vec![
            (subs[0].as_str(), g),
            (
                subs[1].as_str(),
                vec![(s1.as_str(), 0.6), (s2.as_str(), 0.58)],
            ),
            (
                subs[2].as_str(),
                vec![(b1.as_str(), 0.55), (b2.as_str(), 0.52)],
            ),
        ]))
    };
    fn names<'a>(v: &[&'a String]) -> Vec<&'a str> {
        v.iter().map(|s| s.as_str()).collect()
    }

    // RERANK_SPLIT_RESERVE=0：只合并分数，不保底。
    let plain = run_split_reserve(reranker(), candidates.clone(), 6, 0).await;
    assert_eq!(
        paths(&plain),
        names(&[
            &general[0],
            &general[1],
            &general[2],
            &general[3],
            &general[4],
            &s1
        ])
    );
    // 默认 2：每个子问题的前 2 名都进入结果（补入 3 个 = 6 的一半），展示顺序保持合并排名。
    let reserved = run_split_reserve(reranker(), candidates.clone(), 6, 2).await;
    assert_eq!(
        paths(&reserved),
        names(&[&general[0], &general[1], &s1, &s2, &b1, &b2])
    );
    // 总上限 top_k/2 = 2：轮流分配，每个子问题至少保住第 1 名。
    let capped = run_split_reserve(reranker(), candidates.clone(), 4, 2).await;
    assert_eq!(paths(&capped), names(&[&general[0], &general[1], &s1, &b1]));
}

/// `scores`：原问题与三个子问题各自的打分表（下标 0 = 原问题，1..=3 = 各子问题）。
fn scripted_with(tables: [Vec<(&str, f64)>; 4]) -> ScriptedReranker {
    let subs = multi_subs();
    let [original, general, sm4, bcrypt] = tables;
    ScriptedReranker::new(vec![
        (MULTI_Q, original),
        (subs[0].as_str(), general),
        (subs[1].as_str(), sm4),
        (subs[2].as_str(), bcrypt),
    ])
}

#[tokio::test]
async fn split_reserve_fills_in_at_its_merged_position() {
    // 原问题留下 O1..O5；X 只在通用子问题里幸存（0.95），合并后排在原问题幸存者之后。
    // 只选 4 个时 X 靠保底插入：挤掉的是按合并顺序最靠后的未受保护片段 O4（O1、O2 受原问题分组保护，
    // O3 受 SM4 子问题保护），O1 仍在第 1 位；X 按合并顺序在最后，分数不超过原问题最后一个幸存者。
    let names: Vec<String> = ["O1", "O2", "O3", "O4", "O5", "X"]
        .iter()
        .map(|n| format!("src/{n}.java"))
        .collect();
    let candidates: Vec<SearchHit> = names.iter().map(|p| hit(p, 1, 20, 0.5)).collect();
    let n = |i: usize| names[i].as_str();
    let reranker = Arc::new(scripted_with([
        vec![
            (n(0), 0.9),
            (n(1), 0.85),
            (n(2), 0.8),
            (n(3), 0.75),
            (n(4), 0.7),
        ],
        vec![(n(5), 0.95)],
        vec![(n(2), 0.9)],
        vec![(n(3), 0.9)],
    ]));
    let out = run_split_reserve(reranker, candidates.clone(), 4, 2).await;
    assert_eq!(paths(&out), [n(0), n(1), n(2), n(5)]);
    assert!(out[3].score <= 0.7, "{}", out[3].score);

    // 不保底时 X 进不了前 4。
    let reranker = Arc::new(scripted_with([
        vec![
            (n(0), 0.9),
            (n(1), 0.85),
            (n(2), 0.8),
            (n(3), 0.75),
            (n(4), 0.7),
        ],
        vec![(n(5), 0.95)],
        vec![(n(2), 0.9)],
        vec![(n(3), 0.9)],
    ]));
    let plain = run_split_reserve(reranker, candidates, 4, 0).await;
    assert_eq!(paths(&plain), [n(0), n(1), n(2), n(3)]);
}

/// 片段路径 `src/<file>.java`，起始行 `start`（同一文件的不同片段用不同起始行）。
fn chunk(file: &str, start: u32) -> SearchHit {
    hit(&format!("src/{file}.java"), start, start + 20, 0.5)
}

fn label(h: &SearchHit) -> String {
    format!(
        "{}:{}",
        h.path.trim_start_matches("src/").trim_end_matches(".java"),
        h.start_line
    )
}

/// 片段级的打分表：`(文件, 起始行, 分数)`。
fn chunk_scores(rows: &[(&str, u32, f64)]) -> Vec<(String, u32, f64)> {
    rows.iter().map(|&(f, s, v)| (f.to_owned(), s, v)).collect()
}

/// 按「路径 + 起始行」打分的假 reranker（同一文件的不同片段分数不同）；表里没有的候选淘汰。
struct ChunkReranker {
    tables: HashMap<String, Vec<(String, u32, f64)>>,
}

#[async_trait]
impl Reranker for ChunkReranker {
    async fn rerank(&self, query: &str, hits: Vec<SearchHit>) -> OceResult<Vec<SearchHit>> {
        let table = self.tables.get(query).cloned().unwrap_or_default();
        let mut out: Vec<SearchHit> = hits
            .into_iter()
            .filter_map(|h| {
                let file = h
                    .path
                    .trim_start_matches("src/")
                    .trim_end_matches(".java")
                    .to_owned();
                table
                    .iter()
                    .find(|(f, s, _)| *f == file && *s == h.start_line)
                    .map(|&(_, _, score)| SearchHit { score, ..h })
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

async fn run_chunks(
    candidates: Vec<SearchHit>,
    tables: [Vec<(String, u32, f64)>; 4],
    final_select_k: usize,
    split: bool,
) -> Vec<String> {
    run_chunks_with_ident(candidates, tables, final_select_k, split, Vec::new()).await
}

/// 同 `run_chunks`，另让标识符通道返回给定的保底分组（为空时不接通道）。
/// 这组片段级用例按每个子问题保底 2 名构造（`RERANK_SPLIT_RESERVE` 曾经的默认值），显式设置以保持原有语义。
async fn run_chunks_with_ident(
    candidates: Vec<SearchHit>,
    tables: [Vec<(String, u32, f64)>; 4],
    final_select_k: usize,
    split: bool,
    ident_reserved: Vec<ReserveGroup>,
) -> Vec<String> {
    let subs = multi_subs();
    let [original, general, sm4, bcrypt] = tables;
    let reranker = ChunkReranker {
        tables: [
            (MULTI_Q.to_owned(), original),
            (subs[0].clone(), general),
            (subs[1].clone(), sm4),
            (subs[2].clone(), bcrypt),
        ]
        .into(),
    };
    let blobs: Vec<String> = candidates.iter().map(|h| h.blob_name.clone()).collect();
    let mut h = deps_with(
        FakeStore {
            default: candidates,
            ..Default::default()
        },
        None,
        None,
    );
    h.deps.reranker = Arc::new(reranker);
    if !ident_reserved.is_empty() {
        h.deps.ident_store = Some(FakeIdent::new(IdentRecall {
            hits: Vec::new(),
            weight_scale: 1.0,
            reserved: ident_reserved,
            ..Default::default()
        }));
    }
    let settings = RetrievalSettings {
        final_select_k,
        ..settings()
    };
    RetrievalPipeline::new(h.deps, settings, false)
        .with_symbol_extractor(no_symbols)
        .with_rerank_split_targets(split)
        .with_rerank_split_reserve(2)
        .search(MULTI_Q, &blobs)
        .await
        .unwrap()
        .hits
        .iter()
        .map(label)
        .collect()
}

#[tokio::test]
async fn split_keeps_the_original_selection_when_sub_query_tops_are_already_in() {
    // 复现 flask teardown 题的结构：原问题排序 A1、B、C1、D，同文件的 A2、C2 排在后面（第二轮入选）；
    // 子问题的第 1 名正好是 A2、C2（已在结果里），另有一个只在通用子问题里幸存的 Q。
    // 旧做法把已入选的 A2、C2 当作受保护成员顶到最前面重新选择，第一轮每文件只取一段，A1、C1 被挤掉。
    let candidates: Vec<SearchHit> = [
        ("A", 1),
        ("B", 1),
        ("C", 1),
        ("D", 1),
        ("A", 100),
        ("C", 100),
        ("Q", 1),
    ]
    .iter()
    .map(|&(f, s)| chunk(f, s))
    .collect();
    let tables = || {
        [
            chunk_scores(&[
                ("A", 1, 0.95),
                ("B", 1, 0.9),
                ("C", 1, 0.85),
                ("D", 1, 0.8),
                ("A", 100, 0.7),
                ("C", 100, 0.65),
            ]),
            chunk_scores(&[("A", 100, 0.95), ("B", 1, 0.9), ("Q", 1, 0.85)]),
            chunk_scores(&[("C", 100, 0.95), ("D", 1, 0.9)]),
            chunk_scores(&[("A", 1, 0.9), ("C", 1, 0.85)]),
        ]
    };
    let off = run_chunks(candidates.clone(), tables(), 6, false).await;
    assert_eq!(off, ["A:1", "B:1", "C:1", "D:1", "A:100", "C:100"]);
    let on = run_chunks(candidates, tables(), 6, true).await;
    assert_eq!(on, off);
}

#[tokio::test]
async fn split_reserve_evicts_the_latest_chunk_of_a_full_file() {
    // A 文件已有 A1、A2 两段（单文件上限 2）；通用子问题的第 1 名 A3 不在结果里：
    // 插入时挤掉 A 文件里按合并顺序最靠后的未受保护片段 A2，而不是全局最靠后的 C。
    let candidates: Vec<SearchHit> = [("A", 1), ("B", 1), ("C", 1), ("A", 100), ("A", 200)]
        .iter()
        .map(|&(f, s)| chunk(f, s))
        .collect();
    let tables = || {
        [
            chunk_scores(&[
                ("A", 1, 0.95),
                ("B", 1, 0.9),
                ("C", 1, 0.85),
                ("A", 100, 0.8),
                ("A", 200, 0.7),
            ]),
            chunk_scores(&[("A", 200, 0.95)]),
            chunk_scores(&[("C", 1, 0.9)]),
            chunk_scores(&[("B", 1, 0.9)]),
        ]
    };
    let off = run_chunks(candidates.clone(), tables(), 6, false).await;
    assert_eq!(off, ["A:1", "B:1", "C:1", "A:100"]);
    let on = run_chunks(candidates, tables(), 6, true).await;
    assert_eq!(on, ["A:1", "B:1", "C:1", "A:200"]);
}

#[tokio::test]
async fn split_reserve_does_not_evict_counted_identifier_members() {
    // final_select_k = 4，原结果 [A, B, C, H]；H 是标识符保底 top_n 分组里已入选、已计入目标的处理类。
    // 通用子问题的第 1 名 X 不在结果里：插入时不能挤掉末尾的 H，挤掉的是其它未受保护片段 C
    // （A、B 受原问题分组保护）。
    let candidates: Vec<SearchHit> = ["A", "B", "C", "H", "D", "X"]
        .iter()
        .map(|f| chunk(f, 1))
        .collect();
    let tables = || {
        [
            chunk_scores(&[
                ("A", 1, 0.95),
                ("B", 1, 0.9),
                ("C", 1, 0.85),
                ("H", 1, 0.8),
                ("D", 1, 0.7),
            ]),
            chunk_scores(&[("X", 1, 0.95)]),
            chunk_scores(&[("A", 1, 0.9)]),
            chunk_scores(&[("B", 1, 0.9)]),
        ]
    };
    let handler_group = |members: &[&str]| {
        vec![ReserveGroup {
            hits: members.iter().map(|f| chunk(f, 1)).collect(),
            target: members.len(),
            top_n: true,
        }]
    };
    let off = run_chunks_with_ident(
        candidates.clone(),
        tables(),
        4,
        false,
        handler_group(&["H"]),
    )
    .await;
    assert_eq!(off, ["A:1", "B:1", "C:1", "H:1"]);
    let on =
        run_chunks_with_ident(candidates.clone(), tables(), 4, true, handler_group(&["H"])).await;
    assert_eq!(on, ["A:1", "B:1", "H:1", "X:1"]);

    // C 也是已计入目标的处理类：没有可挤的未受保护片段，放弃插入，与不拆分时一致。
    let on = run_chunks_with_ident(candidates, tables(), 4, true, handler_group(&["C", "H"])).await;
    assert_eq!(on, ["A:1", "B:1", "C:1", "H:1"]);
}

#[tokio::test]
async fn split_reserve_evicts_surplus_chunks_before_single_chunk_files() {
    // 复现 SM4/BCrypt 题的结构：原问题的选择里 P、S、C 三个文件各占两段，标识符保底已补入 3 个片段，
    // 通用子问题的前 2 名 X、Y 都不在结果里。两个都要插入；挤掉的是这 3 个文件的第二段里按合并顺序最靠后的
    // （C:100、P:100），只有一段的 J 不动。
    let candidates: Vec<SearchHit> = [
        ("P", 1),
        ("S", 1),
        ("S", 100),
        ("P", 100),
        ("C", 1),
        ("C", 100),
        ("J", 1),
        ("X", 1),
        ("Y", 1),
    ]
    .iter()
    .map(|&(f, s)| chunk(f, s))
    .collect();
    let tables = || {
        [
            chunk_scores(&[
                ("P", 1, 0.95),
                ("S", 1, 0.94),
                ("S", 100, 0.93),
                ("P", 100, 0.92),
                ("C", 1, 0.9),
                ("C", 100, 0.88),
                ("J", 1, 0.87),
            ]),
            chunk_scores(&[("X", 1, 0.95), ("Y", 1, 0.9)]),
            chunk_scores(&[("S", 1, 0.9)]),
            chunk_scores(&[("J", 1, 0.9)]),
        ]
    };
    let ident = || {
        vec![ReserveGroup {
            hits: ["I1", "I2", "I3"].iter().map(|f| chunk(f, 1)).collect(),
            target: 3,
            top_n: false,
        }]
    };
    let off = run_chunks_with_ident(candidates.clone(), tables(), 10, false, ident()).await;
    assert_eq!(
        off,
        [
            "P:1", "S:1", "S:100", "P:100", "C:1", "C:100", "J:1", "I1:1", "I2:1", "I3:1"
        ]
    );
    let on = run_chunks_with_ident(candidates, tables(), 10, true, ident()).await;
    assert_eq!(
        on,
        [
            "P:1", "S:1", "S:100", "C:1", "J:1", "X:1", "Y:1", "I1:1", "I2:1", "I3:1"
        ]
    );
}

#[tokio::test]
async fn original_survivor_below_floor_is_kept_by_its_sub_query_score() {
    // EncryptDecryptData 通过了原问题的 min_score（0.55 ≥ 0.5），但没过最终下限 0.6；它在通用子问题里得 0.91：
    // 改作只在子问题里幸存的候选（封顶到 0.55、排在原问题幸存者之后），仍留在结果里。
    let tables = || {
        scripted_with([
            vec![
                (SM4_UTIL, 0.92),
                (SM4_CONFIG, 0.81),
                (BCRYPT, 0.73),
                (ENCRYPT_DATA, 0.55),
            ],
            vec![(ENCRYPT_DATA, 0.91)],
            vec![(SM4_UTIL, 0.95)],
            vec![(BCRYPT, 0.93)],
        ])
    };
    let with_floor = || RetrievalSettings {
        confidence_floor: 0.6,
        ..settings()
    };
    let off = run_split(
        Arc::new(tables()),
        split_candidates(),
        with_floor(),
        false,
        MULTI_Q,
    )
    .await;
    assert_eq!(paths(&off), [SM4_UTIL, SM4_CONFIG, BCRYPT]);
    let on = run_split(
        Arc::new(tables()),
        split_candidates(),
        with_floor(),
        true,
        MULTI_Q,
    )
    .await;
    assert_eq!(paths(&on), [SM4_UTIL, SM4_CONFIG, BCRYPT, ENCRYPT_DATA]);
    assert_eq!(&on[..3], &off[..]);
    assert!(on[3].score <= 0.55, "{}", on[3].score);
}

#[tokio::test]
async fn identifier_and_split_reserves_have_separate_caps() {
    // 标识符通道保底 2 个不在候选里的片段，子问题也各有没入选的前几名：两类保底各自不超过 final_select_k / 2，
    // 子问题保底不再扣减标识符保底已补入的数量。
    let names: Vec<String> = (1..=8)
        .map(|i| format!("src/O{i}.java"))
        .chain(["X", "Y", "Z"].map(|n| format!("src/{n}.java")))
        .collect();
    let n = |i: usize| names[i].as_str();
    let candidates: Vec<SearchHit> = names.iter().map(|p| hit(p, 1, 20, 0.5)).collect();
    let tables = || {
        let original: Vec<(&str, f64)> = (0..8).map(|i| (n(i), 0.9 - 0.02 * i as f64)).collect();
        scripted_with([
            original,
            vec![(n(8), 0.95), (n(9), 0.9)],
            vec![(n(10), 0.9)],
            vec![(n(7), 0.95)],
        ])
    };
    let ident_only: Vec<SearchHit> = ["I1", "I2", "I3"]
        .iter()
        .map(|p| text_hit(&format!("ident/{p}.java"), "SM4 BCrypt", 0.4))
        .collect();
    let run = |ident_reserved: bool, split_reserve: usize| {
        let candidates = candidates.clone();
        let reranker: Arc<dyn Reranker> = Arc::new(tables());
        let ident = FakeIdent::new(IdentRecall {
            hits: Vec::new(),
            weight_scale: 1.0,
            reserved: if ident_reserved {
                vec![ReserveGroup {
                    hits: ident_only.clone(),
                    target: 2,
                    top_n: false,
                }]
            } else {
                Vec::new()
            },
            ..Default::default()
        });
        async move {
            let mut blobs: Vec<String> = candidates.iter().map(|h| h.blob_name.clone()).collect();
            blobs.extend(["I1", "I2", "I3"].map(|p| format!("blob:ident/{p}.java")));
            let mut h = deps_with(
                FakeStore {
                    default: candidates,
                    ..Default::default()
                },
                None,
                None,
            );
            h.deps.reranker = reranker;
            h.deps.ident_store = Some(ident);
            let settings = RetrievalSettings {
                final_select_k: 6,
                ..settings()
            };
            RetrievalPipeline::new(h.deps, settings, false)
                .with_symbol_extractor(no_symbols)
                .with_rerank_split_reserve(split_reserve)
                .search(MULTI_Q, &blobs)
                .await
                .unwrap()
                .hits
        }
    };
    let baseline = run(false, 0).await;
    assert_eq!(paths(&baseline), (0..6).map(n).collect::<Vec<_>>());
    let both = run(true, 2).await;
    let forced: Vec<&str> = paths(&both)
        .into_iter()
        .filter(|p| !paths(&baseline).contains(p))
        .collect();
    assert_eq!(both.len(), 6);
    let ident = forced.iter().filter(|p| p.starts_with("ident/")).count();
    let split = forced.len() - ident;
    assert!(ident <= 6 / 2 && split <= 6 / 2, "{forced:?}");
    // 标识符 2 个；子问题插入 X、Z 两个（BCrypt 子问题的 O8 与通用子问题第 2 名 Y 已无可挤的未受保护片段）。
    assert_eq!(ident, 2, "{forced:?}");
    assert_eq!(split, 2, "{forced:?}");
}

#[tokio::test]
async fn split_rerank_judges_the_confidence_floor_on_real_scores() {
    let with_floor = || RetrievalSettings {
        confidence_floor: 0.6,
        ..settings()
    };
    let off = run_split(
        Arc::new(split_reranker()),
        split_candidates(),
        with_floor(),
        false,
        MULTI_Q,
    )
    .await;
    // 不拆分：原问题里 LoginController 0.55 低于下限被删。
    assert_eq!(paths(&off), [SM4_UTIL, SM4_CONFIG, BCRYPT]);
    let on = run_split(
        Arc::new(split_reranker()),
        split_candidates(),
        with_floor(),
        true,
        MULTI_Q,
    )
    .await;
    // EncryptDecryptData 在通用子问题里 0.91，封顶成 0.55 后仍按 0.91 过下限，排在原问题幸存者之后；
    // LoginController 在原问题里 0.55 没过下限，但在 BCrypt 子问题里 0.66 能过，改作子问题候选排在其后；
    // UserController 真实最高分 0.52，照常被下限删掉。
    assert_eq!(
        paths(&on),
        [SM4_UTIL, SM4_CONFIG, BCRYPT, ENCRYPT_DATA, LOGIN]
    );
    assert_eq!(&on[..3], &off[..]);
    assert!(on[3..].iter().all(|h| h.score <= 0.55), "{on:?}");
}

#[tokio::test]
async fn split_rerank_falls_back_to_single_query_when_a_sub_query_fails() {
    let subs = multi_subs();
    let off = run_split(
        Arc::new(split_reranker()),
        split_candidates(),
        settings(),
        false,
        MULTI_Q,
    )
    .await;
    for broken in [&subs[0], &subs[2]] {
        // 调用失败
        let mut failing = split_reranker();
        failing.failing = vec![broken.clone()];
        let failing = Arc::new(failing);
        let out = run_split(
            failing.clone(),
            split_candidates(),
            settings(),
            true,
            MULTI_Q,
        )
        .await;
        assert_eq!(out, off, "{broken}");
        // 原问题已评分：直接复用它的结果走单查询回退规则（结果与不拆分逐位一致），不再对原问题调第二次
        // （原先 4 路都完成后还要再调一次原问题，共 5 次）；子问题一失败就不再等其余子问题，
        // 还没开始的子问题可能根本不发出，所以总调用数不超过 4。
        let calls = failing.calls();
        assert!(calls.len() <= 4, "{calls:?}");
        assert!(calls.contains(broken), "{calls:?}");
        assert_eq!(failing.calls_of(MULTI_Q), 1);

        // 降级为原样返回（未评分）：同样回退，不把融合分数与 rerank 分数混在一起。
        let mut degraded = split_reranker();
        degraded.passthrough = vec![broken.clone()];
        let degraded = Arc::new(degraded);
        let out = run_split(
            degraded.clone(),
            split_candidates(),
            settings(),
            true,
            MULTI_Q,
        )
        .await;
        assert_eq!(out, off, "{broken}");
        assert!(degraded.calls().len() <= 4, "{:?}", degraded.calls());
        assert_eq!(degraded.calls_of(MULTI_Q), 1);
    }
    // 不评分的 reranker（RERANK_ENABLED=false 时的 Noop）：与关闭开关逐位一致。
    let noop_on = run_split(
        Arc::new(NoopReranker),
        split_candidates(),
        settings(),
        true,
        MULTI_Q,
    )
    .await;
    let noop_off = run_split(
        Arc::new(NoopReranker),
        split_candidates(),
        settings(),
        false,
        MULTI_Q,
    )
    .await;
    assert_eq!(noop_on, noop_off);
}

#[tokio::test]
async fn split_rerank_stops_waiting_once_a_sub_query_fails() {
    // 通用子问题卡住不返回，BCrypt 子问题失败：拆分已不可用，不再等卡住的那一路；
    // 原问题在失败之后才完成，只等它，然后直接用它的结果（不再调第二次）。原先 `join_all` 会一直等下去。
    let subs = multi_subs();
    let off = run_split(
        Arc::new(split_reranker()),
        split_candidates(),
        settings(),
        false,
        MULTI_Q,
    )
    .await;
    let mut reranker = split_reranker();
    reranker.stall = vec![subs[0].clone()];
    reranker.failing = vec![subs[2].clone()];
    reranker.order = vec![subs[1].clone(), subs[2].clone(), MULTI_Q.to_owned()];
    reranker.turn = Some(tokio::sync::watch::channel(0).0);
    let reranker = Arc::new(reranker);
    let out = tokio::time::timeout(
        Duration::from_secs(10),
        run_split(
            reranker.clone(),
            split_candidates(),
            settings(),
            true,
            MULTI_Q,
        ),
    )
    .await
    .expect("子问题失败后不应再等卡住的子问题");
    assert_eq!(out, off);
    assert!(reranker.calls().len() <= 4, "{:?}", reranker.calls());
    assert_eq!(reranker.calls_of(MULTI_Q), 1);
    assert_eq!(
        *reranker.finished.lock().unwrap(),
        [subs[1].clone(), subs[2].clone(), MULTI_Q.to_owned()]
    );
}

#[tokio::test]
async fn split_rerank_keeps_the_degraded_path_when_the_original_query_fails() {
    // 原问题自己失败：拆分与复用都不可能，立即停止等待（其余子问题卡住也不等），按原有降级再调一次原问题，
    // 仍失败就保持融合顺序——与关闭拆分时同一个 reranker 的结果逐位一致。
    let subs = multi_subs();
    let failing_original = || {
        let mut r = split_reranker();
        r.failing = vec![MULTI_Q.to_owned()];
        r
    };
    let off = run_split(
        Arc::new(failing_original()),
        split_candidates(),
        settings(),
        false,
        MULTI_Q,
    )
    .await;
    let mut reranker = failing_original();
    reranker.stall = vec![subs[0].clone(), subs[1].clone(), subs[2].clone()];
    let reranker = Arc::new(reranker);
    let out = tokio::time::timeout(
        Duration::from_secs(10),
        run_split(
            reranker.clone(),
            split_candidates(),
            settings(),
            true,
            MULTI_Q,
        ),
    )
    .await
    .expect("原问题失败后不应再等子问题");
    assert_eq!(out, off);
    assert_eq!(reranker.calls_of(MULTI_Q), 2);
    assert_eq!(reranker.calls().last().map(String::as_str), Some(MULTI_Q));
}

/// 各路共用一个先进先出的单槽资源（模拟凭据懒初始化的互斥锁，或渠道唯一的并发名额）：每路先排队占槽再请求。
/// 子问题拿到槽后失败（模拟凭据查询失败），失败释放的槽按先进先出交给下一个排队者；
/// 原问题等至少两个子问题排上队之后才去排队，所以排在仍在等槽的子问题后面。原问题按 `scores` 正常评分。
struct SharedSlotReranker {
    scores: ScriptedReranker,
    slot: tokio::sync::Semaphore,
    /// 已排队（含已拿到槽）的子问题数。
    queued: tokio::sync::watch::Sender<usize>,
}

#[async_trait]
impl Reranker for SharedSlotReranker {
    async fn rerank(&self, query: &str, hits: Vec<SearchHit>) -> OceResult<Vec<SearchHit>> {
        let mut rx = self.queued.subscribe();
        if query == MULTI_Q {
            rx.wait_for(|n| *n >= 2).await.unwrap();
            let _slot = self.slot.acquire().await.unwrap();
            return self.scores.rerank(query, hits).await;
        }
        self.queued.send_modify(|n| *n += 1);
        let _slot = self.slot.acquire().await.unwrap();
        // 等后面确实有子问题在排队再失败：槽释放后先交给它，而不是直接交给原问题。
        rx.wait_for(|n| *n >= 2).await.unwrap();
        Err(OceError::Infrastructure(
            "credential lookup failed".to_owned(),
        ))
    }
}

#[tokio::test]
async fn split_rerank_drops_pending_sub_queries_holding_shared_slots() {
    // 子问题失败后，排在原问题前面、已被分到槽的子问题必须被丢弃让出槽；原先只是不再轮询它们，
    // 它们既不前进也不释放，原问题永远拿不到槽，整个请求挂起。
    let off = run_split(
        Arc::new(split_reranker()),
        split_candidates(),
        settings(),
        false,
        MULTI_Q,
    )
    .await;
    let reranker = Arc::new(SharedSlotReranker {
        scores: split_reranker(),
        slot: tokio::sync::Semaphore::new(1),
        queued: tokio::sync::watch::channel(0).0,
    });
    let out = tokio::time::timeout(
        Duration::from_secs(10),
        run_split(
            reranker.clone(),
            split_candidates(),
            settings(),
            true,
            MULTI_Q,
        ),
    )
    .await
    .expect("子问题失败后应丢弃其余子问题，原问题拿到共享槽后返回");
    // 原问题已评分：直接复用它的结果，与关闭拆分逐位一致。
    assert_eq!(out, off);
    assert_eq!(reranker.scores.calls(), [MULTI_Q.to_owned()]);
    assert_eq!(reranker.slot.available_permits(), 1, "槽已全部归还");
}

/// 单渠道只剩一次 RPM 额度、没有缓存：谁先被轮询谁在第一次 poll 时同步拿走额度（与渠道池在首次 poll 里
/// `try_acquire` 占令牌一致），拿不到的立即报限流。
struct OneQuotaReranker {
    scores: ScriptedReranker,
    quota: Mutex<usize>,
}

#[async_trait]
impl Reranker for OneQuotaReranker {
    async fn rerank(&self, query: &str, hits: Vec<SearchHit>) -> OceResult<Vec<SearchHit>> {
        {
            let mut quota = self.quota.lock().unwrap();
            if *quota == 0 {
                return Err(OceError::Infrastructure("rate limited".to_owned()));
            }
            *quota -= 1;
        }
        self.scores.rerank(query, hits).await
    }
}

#[tokio::test]
async fn split_rerank_lets_the_original_query_take_the_last_quota() {
    // 原问题总是先被轮询、先拿到最后一次额度：子问题全部被限流，直接复用原问题的结果，与关闭拆分逐位一致。
    // 原先随机轮询时约一半的情况下子问题先拿走额度，原问题降级、再调一次也没有额度，只能沿用融合顺序。
    let off = run_split(
        Arc::new(split_reranker()),
        split_candidates(),
        settings(),
        false,
        MULTI_Q,
    )
    .await;
    for round in 0..64 {
        let reranker = Arc::new(OneQuotaReranker {
            scores: split_reranker(),
            quota: Mutex::new(1),
        });
        let out = run_split(
            reranker.clone(),
            split_candidates(),
            settings(),
            true,
            MULTI_Q,
        )
        .await;
        assert_eq!(out, off, "第 {round} 轮");
        assert_eq!(
            reranker.scores.calls(),
            [MULTI_Q.to_owned()],
            "第 {round} 轮"
        );
    }
}

/// 像 `OpenAIReranker` 一样显式报告是否评分：`passthrough` 里的查询报告「未评分」，其余都是「已评分」，
/// 不看分数是否与输入相同。
struct ExplicitReporting(Arc<ScriptedReranker>);

#[async_trait]
impl Reranker for ExplicitReporting {
    async fn rerank(&self, query: &str, hits: Vec<SearchHit>) -> OceResult<Vec<SearchHit>> {
        self.0.rerank(query, hits).await
    }

    async fn rerank_checked(&self, query: &str, hits: Vec<SearchHit>) -> OceResult<RerankOutcome> {
        let scored = !self.0.passthrough.iter().any(|q| q == query);
        let hits = self.0.rerank(query, hits).await?;
        Ok(RerankOutcome { hits, scored })
    }
}

#[tokio::test]
async fn split_rerank_keeps_sub_results_whose_scores_equal_the_input() {
    // 精确召回候选 Sm4Util 原分数 1.0；SM4 子问题只留下它，重排分数取整后也是 1.0：
    // 这个子问题的全部幸存者分数都与输入相同，但它是真实的评分结果，拆分必须有效。
    let subs = multi_subs();
    let scripted = || {
        let mut r = split_reranker();
        r.scores
            .insert(subs[1].clone(), [(SM4_UTIL.to_owned(), 1.0)].into());
        Arc::new(r)
    };
    let run = |reranker: Arc<dyn Reranker>| async move {
        let blobs: Vec<String> = split_candidates()
            .iter()
            .map(|c| c.blob_name.clone())
            .collect();
        let mut h = deps_with(
            FakeStore {
                default: split_candidates(),
                ..Default::default()
            },
            Some(FakeExact {
                hits: vec![hit(SM4_UTIL, 1, 20, 1.0)],
                ..Default::default()
            }),
            None,
        );
        h.deps.reranker = reranker;
        RetrievalPipeline::new(h.deps, settings(), false)
            .with_symbol_extractor(foo_symbols)
            .search(MULTI_Q, &blobs)
            .await
            .unwrap()
            .hits
    };

    let explicit = scripted();
    let out = run(Arc::new(ExplicitReporting(explicit.clone())) as Arc<dyn Reranker>).await;
    assert_eq!(
        explicit.sorted_calls(),
        split_queries_sorted(),
        "不得回退到单查询路径"
    );
    let got = paths(&out);
    assert_eq!(got[0], SM4_UTIL);
    // 排序与分数由原问题决定（Sm4Util 在原问题里 0.92）。
    assert_eq!(out[0].score, 0.92);
    assert!(got.contains(&ENCRYPT_DATA), "{got:?}");

    // 对照：只凭分数推断（端口的默认实现）会把这个子问题误判成降级，整个拆分被丢弃、回退到原问题
    // （EncryptDecryptData 只在通用子问题里幸存，回退后不在结果里）；原问题已评分，直接复用、不再调第二次。
    let inferred = scripted();
    let out = run(inferred.clone() as Arc<dyn Reranker>).await;
    assert!(!paths(&out).contains(&ENCRYPT_DATA), "{:?}", paths(&out));
    assert_eq!(inferred.calls_of(MULTI_Q), 1);

    // 显式报告「未评分」（降级）时照常回退，同样复用原问题的结果。
    let degraded = {
        let mut r = split_reranker();
        r.passthrough = vec![subs[2].clone()];
        Arc::new(r)
    };
    let out = run(Arc::new(ExplicitReporting(degraded.clone())) as Arc<dyn Reranker>).await;
    assert!(!paths(&out).contains(&ENCRYPT_DATA), "{:?}", paths(&out));
    assert!(degraded.calls().len() <= 4, "{:?}", degraded.calls());
    assert_eq!(degraded.calls_of(MULTI_Q), 1);
}

#[tokio::test]
async fn split_rerank_is_skipped_for_llm_rerank_and_translate_mode() {
    let blobs: Vec<String> = split_candidates()
        .iter()
        .map(|c| c.blob_name.clone())
        .collect();
    // LLM 重排：API rerank 只用原问题（可能有续评分轮次，查询都是原问题）。
    let mut h = deps_with(
        FakeStore {
            default: split_candidates(),
            ..Default::default()
        },
        None,
        None,
    );
    let reranker = Arc::new(split_reranker());
    h.deps.reranker = reranker.clone();
    h.deps.llm_reranker = Some(llm_reranker(FakeLlm::ok("1\n2")));
    RetrievalPipeline::new(h.deps, settings(), true)
        .search_with_intent(MULTI_Q, &blobs, QueryIntent::Feature)
        .await
        .unwrap();
    let calls = reranker.calls();
    assert!(!calls.is_empty());
    assert!(calls.iter().all(|q| q == MULTI_Q), "{calls:?}");

    // 翻译模式：重排查询 = 原问题 + 英文译文，不拆分。
    let mut h = deps_with(
        FakeStore {
            default: split_candidates(),
            ..Default::default()
        },
        None,
        None,
    );
    let reranker = Arc::new(split_reranker());
    h.deps.reranker = reranker.clone();
    let hint = "where are SM4 and BCrypt implemented";
    h.deps.rewriter = Some(QueryRewriter::new(FakeLlm::ok(hint), "m", 3).with_translate_only(true));
    RetrievalPipeline::new(h.deps, settings(), false)
        .search_with_intent(MULTI_Q, &blobs, QueryIntent::Feature)
        .await
        .unwrap();
    assert_eq!(reranker.calls(), [format!("{MULTI_Q}\n{hint}")]);

    // 路径分支：翻译模式下重排查询同样带译文、同样不拆分；非翻译模式照常拆分（进入条件不变）。
    let path_run = |translate: bool| {
        let blobs = blobs.clone();
        async move {
            let mut h = deps_with(
                FakeStore {
                    default: split_candidates(),
                    ..Default::default()
                },
                None,
                Some(FakePath { results: vec![] }),
            );
            let reranker = Arc::new(split_reranker());
            h.deps.reranker = reranker.clone();
            h.deps.rewriter =
                Some(QueryRewriter::new(FakeLlm::ok(hint), "m", 3).with_translate_only(translate));
            let out = RetrievalPipeline::new(h.deps, settings(), false)
                .search_with_intent(MULTI_Q, &blobs, QueryIntent::Path)
                .await
                .unwrap();
            assert!(out.audit.path_boosted);
            reranker.sorted_calls()
        }
    };
    assert_eq!(path_run(true).await, [format!("{MULTI_Q}\n{hint}")]);
    assert_eq!(path_run(false).await, split_queries_sorted());
}

// ---------------------------------------------------------------------------
// 检索分段观测
// ---------------------------------------------------------------------------

/// 渠道侧发给重排模型的文档文本（`File: 路径\nLines: a-b\n\n正文`）的字符数。
fn document_chars(hits: &[SearchHit]) -> usize {
    hits.iter()
        .map(|h| {
            format!(
                "File: {}\nLines: {}-{}\n\n{}",
                h.path, h.start_line, h.end_line, h.content
            )
            .chars()
            .count()
        })
        .sum()
}

#[tokio::test]
async fn segments_record_split_rerank_embedding_and_exact() {
    let stats = Arc::new(SegmentStats::new(8));
    let candidates = split_candidates();
    let blobs: Vec<String> = candidates.iter().map(|c| c.blob_name.clone()).collect();
    let run = |stats: Option<Arc<SegmentStats>>| {
        let blobs = blobs.clone();
        async move {
            let mut h = deps_with(
                FakeStore {
                    default: split_candidates(),
                    ..Default::default()
                },
                Some(FakeExact {
                    hits: vec![hit(SM4_UTIL, 1, 20, 1.0)],
                    ..Default::default()
                }),
                None,
            );
            h.deps.reranker = Arc::new(split_reranker());
            let embedder = h.embedder.clone();
            let mut pipeline = RetrievalPipeline::new(h.deps, settings(), false)
                .with_symbol_extractor(foo_symbols);
            if let Some(stats) = stats {
                pipeline = pipeline.with_segment_stats(stats);
            }
            let out = pipeline.search(MULTI_Q, &blobs).await.unwrap();
            let embeds = embedder.calls.lock().unwrap().len();
            (out, embeds)
        }
    };
    let (out, embeds) = run(Some(stats.clone())).await;
    // 观测不改变结果：与写进全局实例的同一次检索逐位一致。
    let (plain, _) = run(None).await;
    assert_eq!(out.hits, plain.hits);

    let recent = stats.recent();
    assert_eq!(recent.len(), 1);
    let seg = &recent[0];
    assert_eq!(seg, &out.audit.segments);
    // 原问题 + 3 个子问题，每路都是全部 8 个候选（精确命中与语义命中是同一片段，合并后仍 8 个）。
    assert_eq!(seg.split_queries, 4);
    assert_eq!(seg.rerank_calls, 4);
    assert_eq!(seg.rerank_unscored_calls, 0);
    assert_eq!(seg.rerank_candidates, Some(8));
    let queries: usize = split_queries_sorted()
        .iter()
        .map(|q| q.chars().count())
        .sum();
    assert_eq!(seg.rerank_chars, queries + 4 * document_chars(&candidates));
    assert!(seg.rerank_tokens_est > 0 && seg.rerank_tokens_est < seg.rerank_chars);
    assert!(seg.split_slowest_ms.is_some());
    // 查询嵌入：实际发起次数与嵌入器收到的调用一致，且有耗时。
    assert_eq!(seg.embed_calls, embeds);
    assert!(seg.embed_calls >= 1 && seg.embed_ms.is_some());
    assert!(matches!(seg.exact, ExactRun::Ran { .. }), "{:?}", seg.exact);

    let snapshot = stats.snapshot();
    assert_eq!(snapshot["samples"], 1);
    assert_eq!(snapshot["split"]["queries"]["p50"], 4);
    assert_eq!(snapshot["rerank"]["candidates"]["p95"], 8);
    assert_eq!(snapshot["exact"]["ran"], 1);
}

#[tokio::test]
async fn segments_record_cache_hits_skips_and_failures() {
    // 路径分支：路径召回与内容召回共用原问题的嵌入（1 次发起、至少 1 次请求内命中）；路径分支不做 exact；
    // NoopReranker 原样返回，记为未评分。
    let stats = Arc::new(SegmentStats::new(8));
    let store = FakeStore {
        default: vec![hit("src/a.rs", 10, 20, 0.5)],
        ..Default::default()
    };
    let h = deps_with(store, None, Some(FakePath { results: vec![] }));
    RetrievalPipeline::new(h.deps, settings(), true)
        .with_segment_stats(stats.clone())
        .search_with_intent(
            "where is the a file",
            &all_blobs(&["src/a.rs"]),
            QueryIntent::Path,
        )
        .await
        .unwrap();
    let seg = stats.recent().pop().unwrap();
    assert!(seg.embed_calls >= 1, "{seg:?}");
    assert!(seg.embed_cache_hits >= 1, "{seg:?}");
    assert_eq!(seg.exact, ExactRun::NotRun);
    assert_eq!(seg.rerank_calls, 1);
    assert_eq!(seg.rerank_unscored_calls, 1);
    assert_eq!(seg.split_queries, 0);
    assert_eq!(seg.split_slowest_ms, None);

    // scope 超过 exact 上限：记为跳过。
    let h = deps_with(
        FakeStore {
            default: vec![hit("a.rs", 1, 2, 0.5)],
            ..Default::default()
        },
        Some(FakeExact::default()),
        None,
    );
    RetrievalPipeline::new(
        h.deps,
        RetrievalSettings {
            exact_max_scope_blobs: 1,
            ..settings()
        },
        true,
    )
    .with_symbol_extractor(foo_symbols)
    .with_segment_stats(stats.clone())
    .search_with_intent("Foo", &all_blobs(&["a.rs", "x.rs"]), QueryIntent::Feature)
    .await
    .unwrap();
    assert_eq!(stats.recent().pop().unwrap().exact, ExactRun::SkippedScope);

    // 查询嵌入失败的检索也记录（只调用一次，带耗时），没有走到重排。
    let mut h = deps_with(FakeStore::default(), None, None);
    h.deps.embedder = Arc::new(FailingEmbedder::default());
    let _ = RetrievalPipeline::new(h.deps, settings(), true)
        .with_segment_stats(stats.clone())
        .search_with_intent("anything", &all_blobs(&["a.rs"]), QueryIntent::Feature)
        .await
        .unwrap_err();
    let seg = stats.recent().pop().unwrap();
    assert_eq!(seg.embed_calls, 1);
    assert!(seg.embed_ms.is_some());
    assert_eq!(seg.rerank_candidates, None);
    assert_eq!(stats.recent().len(), 3);
    assert_eq!(stats.snapshot()["exact"]["skipped_scope"], 1);

    // 空范围直接返回空结果，同样计入（各段都没运行，exact 记为没有运行）。
    let not_run = stats.snapshot()["exact"]["not_run"].as_u64().unwrap();
    let h = deps_with(FakeStore::default(), Some(FakeExact::default()), None);
    let out = RetrievalPipeline::new(h.deps, settings(), true)
        .with_symbol_extractor(foo_symbols)
        .with_segment_stats(stats.clone())
        .search("Foo", &[])
        .await
        .unwrap();
    assert!(out.hits.is_empty());
    assert_eq!(stats.recent().len(), 4);
    let seg = stats.recent().pop().unwrap();
    assert_eq!(seg, RetrievalSegments::default());
    assert_eq!(stats.snapshot()["exact"]["not_run"], not_run + 1);
}

/// 普通（不拆分）重排的「未评分」观测取 reranker 显式报告的状态：全部候选低于 `min_score` 的空结果、
/// 分数取整后恰好等于输入分数的结果都是真实评分。检索结果仍按原有规则，与只调用 `rerank` 时逐位相同。
#[tokio::test]
async fn plain_rerank_counts_unscored_from_the_explicit_report() {
    let blobs: Vec<String> = split_candidates()
        .iter()
        .map(|c| c.blob_name.clone())
        .collect();
    let run = |reranker: Arc<dyn Reranker>| {
        let blobs = blobs.clone();
        async move {
            let stats = Arc::new(SegmentStats::new(8));
            let mut h = deps_with(
                FakeStore {
                    default: split_candidates(),
                    ..Default::default()
                },
                Some(FakeExact {
                    hits: vec![hit(SM4_UTIL, 1, 20, 1.0)],
                    ..Default::default()
                }),
                None,
            );
            h.deps.reranker = reranker;
            let hits = RetrievalPipeline::new(h.deps, settings(), false)
                .with_symbol_extractor(foo_symbols)
                .with_rerank_split_targets(false)
                .with_segment_stats(stats.clone())
                .search(MULTI_Q, &blobs)
                .await
                .unwrap()
                .hits;
            let seg = stats.recent().pop().unwrap();
            (hits, seg.rerank_calls, seg.rerank_unscored_calls)
        }
    };
    let scripted = |table: Vec<(&str, f64)>| {
        let mut r = ScriptedReranker::new(vec![(MULTI_Q, table)]);
        r.min_score = 0.5;
        Arc::new(r)
    };
    // 1. 全部低于 min_score：模型正常返回了空结果（回退融合顺序是原有行为），是一次已评分的调用。
    //    显式报告与端口默认实现（空结果算已评分）都不再记为未评分，结果与原来相同。
    let below = vec![(SM4_UTIL, 0.1), (BCRYPT, 0.2)];
    let (explicit, calls, unscored) =
        run(Arc::new(ExplicitReporting(scripted(below.clone()))) as Arc<dyn Reranker>).await;
    assert_eq!((calls, unscored), (1, 0));
    let (inferred, _, unscored) = run(scripted(below) as Arc<dyn Reranker>).await;
    assert_eq!(unscored, 0);
    assert_eq!(explicit, inferred);
    // 2. 精确召回候选 Sm4Util 原分数 1.0，重排只留下它且分数也是 1.0：显式报告记为已评分；
    //    只凭分数推断的默认实现分不出来（仍记为未评分）。两者检索结果逐位相同。
    let same = vec![(SM4_UTIL, 1.0)];
    let (explicit, calls, unscored) =
        run(Arc::new(ExplicitReporting(scripted(same.clone()))) as Arc<dyn Reranker>).await;
    assert_eq!((calls, unscored), (1, 0));
    let (inferred, _, unscored) = run(scripted(same) as Arc<dyn Reranker>).await;
    assert_eq!(unscored, 1);
    assert_eq!(explicit, inferred);
    // 3. 真正未评分（Noop）仍记为未评分。
    let (_, calls, unscored) = run(Arc::new(NoopReranker) as Arc<dyn Reranker>).await;
    assert_eq!((calls, unscored), (1, 1));
}

// ---------------------------------------------------------------------------
// HTTP 接口提升
// ---------------------------------------------------------------------------

const PORTAL_CTRL: &str = "api/portal/web/PortalOrderController.java";
const ORDER_CTRL: &str = "service-order/web/OrderController.java";
const ORDER_FEIGN: &str = "base/service/OrderFeignClient.java";
const ORDER_DTO: &str = "base/request/OrderCreateRequestDTO.java";
const ORDER_IMPL: &str = "service-order/service/impl/OrderServiceImpl.java";

const PORTAL_CREATE: &str = r#"
    @GetMapping("/detail/{id}")
    @Operation(summary = "订单详情(含明细)")
    public SimpleResult<PortalOrderDetailResponse> detail(@PathVariable("id") String id) {
        return SimpleResult.resultSuccess(portalOrderService.detail(id));
    }

    @PostMapping("/create")
    @Operation(summary = "创建订单")
    public SimpleResult<String> create(@Valid @RequestBody PortalOrderCreateRequest request) {
        portalOrderService.create(request);
        return SimpleResult.resultSuccess();
    }
"#;

const FEIGN_CREATE: &str = r#"
    @PostMapping("/v1.0/order/create")
    @Operation(description = "创建订单")
    SimpleResult<String> createRaw(@Valid @RequestBody OrderCreateRequestDTO request);

    @PostMapping(value = "/v1.0/order/cancel", consumes = "application/json")
    SimpleResult<String> cancelRaw(@Valid @RequestBody OrderCancelRequestDTO request);
"#;

fn java_hit(path: &str, content: &str, score: f64) -> SearchHit {
    SearchHit {
        content: content.to_owned(),
        ..hit(path, 10, 40, score)
    }
}

fn order_hit(path: &str, score: f64) -> SearchHit {
    let content = match path {
        PORTAL_CTRL => PORTAL_CREATE.to_owned(),
        ORDER_CTRL => PORTAL_CREATE.replace("portalOrderService", "orderService"),
        ORDER_FEIGN => FEIGN_CREATE.to_owned(),
        ORDER_DTO => "public class OrderCreateRequestDTO {\n    private String id;\n}".to_owned(),
        _ => {
            "public String create(OrderCreateRequestDTO dto) {\n    return save(dto);\n}".to_owned()
        }
    };
    java_hit(path, &content, score)
}

fn order_hits(table: &[(&str, f64)]) -> Vec<SearchHit> {
    table.iter().map(|(p, s)| order_hit(p, *s)).collect()
}

fn hit_paths(hits: Vec<SearchHit>) -> Vec<String> {
    hits.into_iter().map(|h| h.path).collect()
}

/// 「创建订单的接口」里重排给出的打平分数（取 3 位小数后）：Feign 声明第一，门户与后端 Controller 紧随其后。
const ORDER_RERANK: [(&str, f64); 5] = [
    (ORDER_FEIGN, 0.996),
    (PORTAL_CTRL, 0.995),
    (ORDER_CTRL, 0.994),
    (ORDER_DTO, 0.991),
    (ORDER_IMPL, 0.990),
];

#[test]
fn endpoint_queries_are_recognised() {
    for q in [
        "创建订单的接口",
        "创建订单API在哪",
        "创建订单的 Controller",
        "create order api",
        "订单相关的路由",
        // 有明确的 HTTP 信号时，「实现 / implements」不再排除。
        "创建订单的 HTTP 接口实现在哪个 Controller？",
        "Which controller implements the create order endpoint?",
        // 路径只屏蔽路径本身，相邻的中文信号保留。
        "哪个控制器处理/api/orders？",
        "/orders/create接口在哪里",
        "创建订单的HTTP/REST接口",
        // 只提到 Feign、没说要找声明：仍是在找服务端接口。
        "Feign 调用的创建订单服务端接口在哪",
    ] {
        assert!(asks_for_http_endpoint(q), "{q}");
    }
    for q in [
        "数据字典的缓存刷新是怎么实现的",
        "rapid start 是什么",
        "OrderService 接口的实现类在哪里",
        "which class implements OrderService",
        "OrderService interface",
        // 路径里的 api 不算。
        "src/api/OrderService.java 在哪",
        "`api.java` 在哪里",
        // 明确在找声明式客户端的声明。
        "创建订单的 Feign 接口声明在哪？",
        "OrderFeignClient 接口定义在哪里？",
        "Which Feign client declares the create order API?",
    ] {
        assert!(!asks_for_http_endpoint(q), "{q}");
    }
}

#[test]
fn handler_detection_tells_controllers_from_declarative_clients() {
    let handler = |content: &str| defines_http_handler(PORTAL_CTRL, content);
    assert!(handler(PORTAL_CREATE));
    // Feign 客户端：映射注解后是以 `;` 结尾的声明。
    assert!(!defines_http_handler(ORDER_FEIGN, FEIGN_CREATE));
    // 只有类头（类上的 @RequestMapping 后面是类声明）；record 形式的类型声明同样不算。
    assert!(!handler(
        "@RequestMapping(\"/portal/v1.0/order\")\n@RestController\n@Tag(name = \"前台门户订单\")\npublic class PortalOrderController {\n"
    ));
    assert!(!handler(
        "@RequestMapping(\"/orders\")\npublic record OrderController(OrderService service) {}"
    ));
    // 叫 record 的方法、全限定注解名、JAX-RS（中间夹注释、参数里的字符串带括号）。
    assert!(handler(
        "@PostMapping(\"/r\")\npublic Result record(@RequestBody R r) {"
    ));
    assert!(handler(
        "@org.springframework.web.bind.annotation.PostMapping(\"/x\")\npublic String x() {"
    ));
    assert!(defines_http_handler(
        "web/OrderResource.java",
        "    @POST\n    // 创建\n    @Path(\"/orders\")\n    public Response create(@QueryParam(\"q(x)\") String q) throws IOException {\n"
    ));
    // 片段从块注释中间切开：注解其实在注释里，不算。
    assert!(!handler(
        " * @GetMapping(\"/old\")\n */\npublic void helper() {}"
    ));
    // 注释掉的注解、块注释与字符串里的注解都不算。
    assert!(!handler(
        "// @PostMapping(\"/old\")\npublic void helper() {}"
    ));
    assert!(!handler(
        "/* @GetMapping(\"/old\") public String old() { return \"\"; } */\nvoid x();"
    ));
    assert!(!handler(
        "String example = \"@GET public void example() {\";"
    ));
    // 注解参数里的注释带括号：照样跳过；参数列表里的注释带 `) {`：仍是声明。
    assert!(handler(
        "@PostMapping(/* old route ( */ \"/orders\")\npublic void create() {}"
    ));
    assert!(!handler(
        "@PostMapping(\"/orders\")\nvoid create(/* ) { */ String id);"
    ));
    // 方法签名被切到下一个片段：判断不了，不算。
    assert!(!handler(
        "    @PostMapping(\"/create\")\n    @Operation(summary = \"创建订单\")\n    public SimpleResult<String> create(@Valid"
    ));
    // 只认 Java 文件。
    assert!(!defines_http_handler("web/order.ts", PORTAL_CREATE));
}

#[test]
fn handlers_move_ahead_only_within_the_tied_head() {
    let q = "创建订单的接口";
    let out = promote_http_handlers(q, order_hits(&ORDER_RERANK), source_priority_factor);
    // 头部（与第一名相差 ≤ 0.005）里两个 Controller 挪到最前、彼此按分数；其余保持原相对顺序。
    assert_eq!(
        hit_paths(out),
        vec![PORTAL_CTRL, ORDER_CTRL, ORDER_FEIGN, ORDER_DTO, ORDER_IMPL]
    );
    // 窗口边界：0.991 的处理方法在头部内（被提升），0.990 的在头部外（不动）。
    let edge = order_hits(&[
        (ORDER_FEIGN, 0.996),
        (ORDER_DTO, 0.995),
        (PORTAL_CTRL, 0.991),
        (ORDER_CTRL, 0.990),
    ]);
    assert_eq!(
        hit_paths(promote_http_handlers(q, edge, source_priority_factor)),
        vec![PORTAL_CTRL, ORDER_FEIGN, ORDER_DTO, ORDER_CTRL]
    );
    // 窗口按 `score × factor` 判断：docs 下的处理方法原分 0.995、加权后 0.4975，不在头部。
    let weighted = vec![
        order_hit(ORDER_FEIGN, 0.996),
        order_hit(ORDER_DTO, 0.992),
        java_hit("docs/OrderController.java", PORTAL_CREATE, 0.995),
    ];
    assert_eq!(
        hit_paths(promote_http_handlers(
            q,
            weighted.clone(),
            source_priority_factor
        )),
        hit_paths(weighted)
    );
    // 不是在问接口：不动。
    let out = promote_http_handlers(
        "订单创建的实现逻辑",
        order_hits(&ORDER_RERANK),
        source_priority_factor,
    );
    assert_eq!(hit_paths(out), hit_paths(order_hits(&ORDER_RERANK)));
    // 模型明确拉开差距（Controller 在窗口之外）：不动。
    let spread = order_hits(&[
        (ORDER_FEIGN, 0.996),
        (ORDER_DTO, 0.991),
        (ORDER_IMPL, 0.990),
        (PORTAL_CTRL, 0.97),
        (ORDER_CTRL, 0.96),
    ]);
    assert_eq!(
        hit_paths(promote_http_handlers(
            q,
            spread.clone(),
            source_priority_factor
        )),
        hit_paths(spread)
    );
}

/// 管线里只在采用的结果带模型分数时提升；召回分数彼此也在打平窗口内，去掉这道保护各个降级用例都会失败。
#[tokio::test]
async fn pipeline_promotes_handlers_only_when_rerank_scored() {
    let q = "创建订单的接口";
    let recall: Vec<SearchHit> = ORDER_RERANK
        .iter()
        .enumerate()
        .map(|(i, (p, _))| order_hit(p, 0.900 - 0.001 * i as f64))
        .collect();
    let run = |reranker: Arc<dyn Reranker>, min_keep: usize| {
        let recall = recall.clone();
        async move {
            let mut h = deps_with(
                FakeStore {
                    default: recall,
                    ..Default::default()
                },
                None,
                None,
            );
            h.deps.reranker = reranker;
            let pipeline =
                RetrievalPipeline::new(h.deps, settings(), false).with_rerank_min_keep(min_keep);
            let blobs = all_blobs(&[PORTAL_CTRL, ORDER_CTRL, ORDER_FEIGN, ORDER_DTO, ORDER_IMPL]);
            let out = pipeline
                .search_with_intent(q, &blobs, QueryIntent::Feature)
                .await
                .unwrap();
            hit_paths(out.hits)
        }
    };
    let scripted = |table: Vec<(&str, f64)>| ScriptedReranker::new(vec![(q, table)]);
    // 模型评分：Controller 提到 Feign 前面。
    let scored = run(Arc::new(scripted(ORDER_RERANK.to_vec())), 0).await;
    assert_eq!(&scored[..3], &[PORTAL_CTRL, ORDER_CTRL, ORDER_FEIGN]);
    // 重排失败、Noop、显式报告未评分、全部被淘汰回退融合顺序：都是召回分数，不调整，融合第一名（Feign）仍在最前。
    let mut failing = scripted(vec![]);
    failing.failing = vec![q.to_owned()];
    let mut passthrough = scripted(ORDER_RERANK.to_vec());
    passthrough.passthrough = vec![q.to_owned()];
    let below = scripted(ORDER_RERANK.iter().map(|(p, _)| (*p, 0.1)).collect());
    for reranker in [
        Arc::new(failing) as Arc<dyn Reranker>,
        Arc::new(NoopReranker),
        Arc::new(ExplicitReporting(Arc::new(passthrough))),
        Arc::new(below),
    ] {
        assert_eq!(run(reranker, 0).await[0], ORDER_FEIGN);
    }
    // 补足项（模型淘汰、按融合顺序补回的 Controller）不参与提升，留在模型幸存者之后：
    // 补回的分数封顶为最后一个幸存者的 0.897，落在打平窗口内，提升放错位置就会把它提到 Feign 前面。
    let only_feign = scripted(vec![(ORDER_FEIGN, 0.898), (ORDER_DTO, 0.897)]);
    let kept = run(Arc::new(only_feign), 4).await;
    assert_eq!(&kept[..2], &[ORDER_FEIGN, ORDER_DTO]);
    assert!(kept.contains(&PORTAL_CTRL.to_owned()));
}

/// 拆分重排时按最终采用的结果判断是否带模型分数：合并结果、原问题已评分而某个子问题未评分（采用原问题）都提升；
/// 原问题两次都未评分（回退融合顺序）不提升。
#[tokio::test]
async fn split_rerank_promotes_handlers_by_the_adopted_result() {
    let q = "`PortalOrderController` 和 `OrderController` 里创建订单的接口在哪里";
    let subs = oce_intent::split_target_queries(q).expect("两个代码线索的问题应当拆分");
    let recall: Vec<SearchHit> = ORDER_RERANK
        .iter()
        .enumerate()
        .map(|(i, (p, _))| order_hit(p, 0.900 - 0.001 * i as f64))
        .collect();
    let run = |reranker: Arc<dyn Reranker>| {
        let recall = recall.clone();
        async move {
            let mut h = deps_with(
                FakeStore {
                    default: recall,
                    ..Default::default()
                },
                None,
                None,
            );
            h.deps.reranker = reranker;
            let pipeline = RetrievalPipeline::new(h.deps, settings(), false)
                .with_rerank_split_targets(true)
                .with_rerank_split_reserve(0);
            let blobs = all_blobs(&[PORTAL_CTRL, ORDER_CTRL, ORDER_FEIGN, ORDER_DTO, ORDER_IMPL]);
            let out = pipeline
                .search_with_intent(q, &blobs, QueryIntent::Feature)
                .await
                .unwrap();
            assert!(out.audit.segments.split_queries >= 2, "应当走拆分重排");
            hit_paths(out.hits)
        }
    };
    let scripted = || {
        let mut tables = vec![(q, ORDER_RERANK.to_vec())];
        tables.extend(subs.iter().map(|s| (s.as_str(), ORDER_RERANK.to_vec())));
        ScriptedReranker::new(tables)
    };
    // 各路都评分：合并结果，在原问题幸存者里提升。
    let merged = run(Arc::new(ExplicitReporting(Arc::new(scripted())))).await;
    assert_eq!(&merged[..3], &[PORTAL_CTRL, ORDER_CTRL, ORDER_FEIGN]);
    // 某个子问题显式未评分：采用原问题的评分结果，照样提升。
    let mut sub_unscored = scripted();
    sub_unscored.passthrough = vec![subs[0].clone()];
    let original = run(Arc::new(ExplicitReporting(Arc::new(sub_unscored)))).await;
    assert_eq!(&original[..3], &[PORTAL_CTRL, ORDER_CTRL, ORDER_FEIGN]);
    // 原问题未评分：回退再调一次原问题仍未评分，保持融合顺序。
    let mut original_unscored = scripted();
    original_unscored.passthrough = vec![q.to_owned()];
    let fused = run(Arc::new(ExplicitReporting(Arc::new(original_unscored)))).await;
    assert_eq!(fused[0], ORDER_FEIGN);
}
