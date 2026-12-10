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
    NoopReranker, PathSearchStore, Reranker, SearchStore,
};
use oce_core::search::{IdentRecall, IdentTerm, PathSearchResult, ReserveGroup, SearchHit};
use oce_retrieval::selector::CoverageSelector;
use oce_retrieval::{
    IDENT_PENDING_NOTICE, LLMReranker, QueryRewriter, RetrievalDeps, RetrievalPipeline,
    format_retrieval, format_retrieval_with_notice, source_priority_factor,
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
