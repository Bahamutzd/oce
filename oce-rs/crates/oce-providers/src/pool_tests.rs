//! 模型分组渠道池的集成测试：本地 mock HTTP 服务模拟各渠道（限流、故障、超时、不同模型名）。
//! 冷却与等待时长用毫秒级的 `PoolPolicy`，不依赖真实的几十秒等待。

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use oce_config::settings::{EmbeddingSettings, RerankSettings};
use oce_core::credentials::{ActiveCredential, ActiveGroup, CredentialResolver};
use oce_core::ports::{Embedder, Reranker};
use oce_core::{OceError, OceResult, SearchHit};
use serde_json::{Value, json};
use tokio::time::Instant;

use crate::channel_observe::{
    BatchEndCounts, EmbedTraffic, HedgeCounts, HistogramBucket, with_embed_traffic,
};
use crate::channel_pool::PoolPolicy;
use crate::credential::{CredentialConfiguredEmbedder, CredentialConfiguredReranker};
use crate::embed_pool::{ChannelPoolEmbedder, EmbedChannelConfig, EmbedPoolConfig};
use crate::embedder::{EmbedderConfig, OpenAIEmbedder};
use crate::http::warm_up;
use crate::rate_limiter::estimate_tokens;
use crate::rerank_input::{RerankInputConfig, RerankInputMode};
use crate::rerank_pool::{ChannelPoolReranker, RerankChannelConfig, RerankPoolConfig};
use crate::reranker::{OpenAIReranker, RerankerConfig};
use crate::test_util::spawn;

// ---------------------------------------------------------------------------
// mock 渠道
// ---------------------------------------------------------------------------

/// mock 渠道当前的行为。
#[derive(Clone)]
enum Mode {
    Ok,
    /// 返回指定状态码（可带 `Retry-After`）。
    Status(u16, Option<&'static str>),
    /// 挂住不返回（用于超时）。
    Hang,
    /// 嵌入向量维度错误。
    WrongDim,
    /// 少返回一条。
    DropLast,
    /// 重排：HTTP 200 但返回这段固定 JSON。
    Raw(&'static str),
    /// 重排：忽略请求的 top_n，返回全部文档（兼容端点）。
    AllDocs,
}

struct Mock {
    mode: Mutex<Mode>,
    /// 前 N 次请求按 `fail_first_status` 失败，之后恢复 `mode`。
    fail_first: AtomicUsize,
    fail_first_status: u16,
    latency: Duration,
    calls: AtomicUsize,
    in_flight: AtomicUsize,
    max_in_flight: AtomicUsize,
    models: Mutex<Vec<String>>,
    auth: Mutex<Vec<String>>,
    batch_sizes: Mutex<Vec<usize>>,
    bodies: Mutex<Vec<Value>>,
    /// 预热探针（`GET /v1/models`）次数与鉴权头；不计入 `calls`。
    warm_calls: AtomicUsize,
    warm_auth: Mutex<Vec<String>>,
    /// 嵌入向量第 3 维写入的标记（默认 0）：对冲测试据此看出结果来自哪个渠道。
    tag: AtomicUsize,
    /// 运行中改延迟（毫秒，0 = 用构造时的 `latency`）。
    latency_override_ms: AtomicUsize,
}

impl Mock {
    fn new(latency_ms: u64) -> Arc<Self> {
        Arc::new(Self {
            mode: Mutex::new(Mode::Ok),
            fail_first: AtomicUsize::new(0),
            fail_first_status: 429,
            latency: Duration::from_millis(latency_ms),
            calls: AtomicUsize::new(0),
            in_flight: AtomicUsize::new(0),
            max_in_flight: AtomicUsize::new(0),
            models: Mutex::new(Vec::new()),
            auth: Mutex::new(Vec::new()),
            batch_sizes: Mutex::new(Vec::new()),
            bodies: Mutex::new(Vec::new()),
            warm_calls: AtomicUsize::new(0),
            warm_auth: Mutex::new(Vec::new()),
            tag: AtomicUsize::new(0),
            latency_override_ms: AtomicUsize::new(0),
        })
    }

    fn set_latency_ms(&self, ms: usize) {
        self.latency_override_ms.store(ms, Ordering::SeqCst);
    }

    fn tagged(latency_ms: u64, tag: usize) -> Arc<Self> {
        let mock = Self::new(latency_ms);
        mock.tag.store(tag, Ordering::SeqCst);
        mock
    }

    fn with_mode(latency_ms: u64, mode: Mode) -> Arc<Self> {
        let mock = Self::new(latency_ms);
        mock.set_mode(mode);
        mock
    }

    fn failing_first(latency_ms: u64, n: usize, status: u16) -> Arc<Self> {
        let mut mock = Arc::try_unwrap(Self::new(latency_ms)).ok().unwrap();
        mock.fail_first = AtomicUsize::new(n);
        mock.fail_first_status = status;
        Arc::new(mock)
    }

    fn set_mode(&self, mode: Mode) {
        *self.mode.lock().unwrap() = mode;
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    fn max_in_flight(&self) -> usize {
        self.max_in_flight.load(Ordering::SeqCst)
    }

    fn warm_calls(&self) -> usize {
        self.warm_calls.load(Ordering::SeqCst)
    }
}

/// 模型列表（预热探针的目标）：只记次数与鉴权头，不走 `enter`（不算业务请求、不受故障模式影响）。
async fn models_handler(State(mock): State<Arc<Mock>>, headers: HeaderMap) -> Json<Value> {
    mock.warm_calls.fetch_add(1, Ordering::SeqCst);
    mock.warm_auth.lock().unwrap().push(
        headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_owned(),
    );
    Json(json!({"object": "list", "data": [{"id": "m"}]}))
}

fn status_response(code: u16, retry_after: Option<&'static str>) -> axum::response::Response {
    let status = StatusCode::from_u16(code).unwrap();
    match retry_after {
        Some(v) => (status, [("retry-after", v)], "busy").into_response(),
        None => (status, "busy").into_response(),
    }
}

/// 进入请求：记账并按行为决定是否直接失败 / 挂住；返回 `Some(响应)` 表示已处理。
async fn enter(
    mock: &Mock,
    headers: &HeaderMap,
    body: &Value,
    batch: usize,
) -> Option<axum::response::Response> {
    mock.calls.fetch_add(1, Ordering::SeqCst);
    mock.models
        .lock()
        .unwrap()
        .push(body["model"].as_str().unwrap_or("").to_owned());
    mock.auth.lock().unwrap().push(
        headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_owned(),
    );
    mock.batch_sizes.lock().unwrap().push(batch);
    mock.bodies.lock().unwrap().push(body.clone());
    let remaining = mock.fail_first.load(Ordering::SeqCst);
    if remaining > 0 {
        mock.fail_first.fetch_sub(1, Ordering::SeqCst);
        return Some(status_response(mock.fail_first_status, None));
    }
    let mode = mock.mode.lock().unwrap().clone();
    match mode {
        Mode::Status(code, retry) => return Some(status_response(code, retry)),
        Mode::Hang => {
            tokio::time::sleep(Duration::from_secs(30)).await;
            return Some(status_response(500, None));
        }
        _ => {}
    }
    let cur = mock.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
    mock.max_in_flight.fetch_max(cur, Ordering::SeqCst);
    let latency = match mock.latency_override_ms.load(Ordering::SeqCst) {
        0 => mock.latency,
        ms => Duration::from_millis(ms as u64),
    };
    tokio::time::sleep(latency).await;
    mock.in_flight.fetch_sub(1, Ordering::SeqCst);
    None
}

/// 向量 = [字符数, 1, 0, 0]；乱序返回，验证按 index 排序。usage 与客户端估算同口径。
async fn embed_handler(
    State(mock): State<Arc<Mock>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> axum::response::Response {
    let inputs = body["input"].as_array().unwrap().clone();
    if let Some(response) = enter(&mock, &headers, &body, inputs.len()).await {
        return response;
    }
    let mode = mock.mode.lock().unwrap().clone();
    let dims = if matches!(mode, Mode::WrongDim) { 3 } else { 4 };
    let mut tokens = 0u64;
    let mut data: Vec<Value> = inputs
        .iter()
        .enumerate()
        .map(|(i, t)| {
            let text = t.as_str().unwrap();
            tokens += estimate_tokens(text);
            let mut v = vec![0.0; dims];
            v[0] = text.chars().count() as f64;
            v[1] = 1.0;
            v[2] = mock.tag.load(Ordering::SeqCst) as f64;
            json!({"index": i, "embedding": v})
        })
        .collect();
    data.reverse();
    if matches!(mode, Mode::DropLast) {
        data.pop();
    }
    Json(json!({"data": data, "usage": {"total_tokens": tokens}})).into_response()
}

/// 分数只取决于文档文本本身（与批次组成无关）；服务端按 `top_n` 截断。
fn doc_score(doc: &str) -> f64 {
    // 边界用例：`bndNN` 文档的原始分数是写死的（取整后第 10、11 名同分）。
    if let Some(pos) = doc.find("File: bnd") {
        let n: usize = doc[pos + 9..pos + 11].parse().unwrap();
        return match n {
            0..=8 => 0.9 - 0.01 * n as f64,
            9 => 0.5002,
            10 => 0.5004,
            _ => 0.1,
        };
    }
    let sum: u64 = doc.bytes().map(u64::from).sum();
    (sum % 997) as f64 / 997.0
}

async fn rerank_handler(
    State(mock): State<Arc<Mock>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> axum::response::Response {
    let docs = body["documents"].as_array().unwrap().clone();
    if let Some(response) = enter(&mock, &headers, &body, docs.len()).await {
        return response;
    }
    let mode = mock.mode.lock().unwrap().clone();
    if let Mode::Raw(raw) = mode {
        return Json(serde_json::from_str::<Value>(raw).unwrap()).into_response();
    }
    let mut scored: Vec<(usize, f64)> = docs
        .iter()
        .enumerate()
        .map(|(i, d)| (i, doc_score(d.as_str().unwrap())))
        .collect();
    scored.sort_by(|a, b| b.1.total_cmp(&a.1));
    let top_n = if matches!(mode, Mode::AllDocs) {
        docs.len()
    } else {
        body["top_n"].as_u64().unwrap() as usize
    };
    let results: Vec<Value> = scored
        .into_iter()
        .take(top_n)
        .map(|(i, s)| json!({"index": i, "relevance_score": s}))
        .collect();
    Json(json!({"results": results, "meta": {"tokens": {"input_tokens": 5}}})).into_response()
}

async fn serve(mock: &Arc<Mock>) -> String {
    let app = Router::new()
        .route("/v1/embeddings", post(embed_handler))
        .route("/v1/rerank", post(rerank_handler))
        .route("/v1/models", get(models_handler))
        .with_state(mock.clone());
    format!("http://{}", spawn(app).await)
}

// ---------------------------------------------------------------------------
// 配置辅助
// ---------------------------------------------------------------------------

fn fast_policy() -> PoolPolicy {
    PoolPolicy {
        rate_limit_cooldown_base: Duration::from_millis(100),
        rate_limit_cooldown_max: Duration::from_millis(400),
        failure_cooldown_base: Duration::from_millis(100),
        failure_cooldown_max: Duration::from_millis(400),
        auth_cooldown: Duration::from_secs(5),
        retrieval_max_wait: Duration::from_millis(50),
        index_rate_limit_patience: Duration::from_secs(5),
        index_min_failures: 3,
        rate_window: Duration::from_secs(60),
        rate_window_slack: Duration::from_millis(10),
        index_reserve_ratio: 0.1,
        retrieval_deadline: None,
    }
}

fn embed_channel(id: i64, priority: i64, base: &str, model: &str) -> EmbedChannelConfig {
    EmbedChannelConfig {
        credential_id: id,
        group_id: 7,
        name: format!("渠道{id}"),
        priority,
        query_priority: None,
        purpose: String::new(),
        endpoint: format!("{base}/v1/embeddings"),
        api_key: format!("key-{id}"),
        model: model.into(),
        timeout_seconds: 5.0,
        max_batch_size: 1,
        max_batch_chars: 1000,
        max_concurrency: 64,
        rpm: None,
        tpm: None,
        tpm_burst_tokens: 0,
        tpm_optimistic_start: false,
        proxy: None,
    }
}

fn embed_pool(channels: Vec<EmbedChannelConfig>) -> ChannelPoolEmbedder {
    ChannelPoolEmbedder::new(
        EmbedPoolConfig {
            model: "group-model".into(),
            dimensions: 4,
            max_input_chars: 100,
            input_overlap_chars: 4,
            query_instruction: String::new(),
            query_input_type: String::new(),
            document_input_type: String::new(),
            channels,
        },
        None,
    )
    .unwrap()
    .with_policy(fast_policy())
}

fn texts(n: usize) -> Vec<String> {
    (1..=n).map(|i| "a".repeat(i)).collect()
}

fn assert_in_order(vectors: &[Vec<f32>], expected_len: usize) {
    assert_eq!(vectors.len(), expected_len);
    for (i, v) in vectors.iter().enumerate() {
        assert_eq!(v[0] as usize, i + 1, "第 {i} 条的向量对不上输入");
    }
}

// ---------------------------------------------------------------------------
// 嵌入：负载均衡与限制
// ---------------------------------------------------------------------------

#[tokio::test]
async fn embed_split_is_proportional_to_concurrency_limits() {
    let (a, b) = (Mock::new(40), Mock::new(40));
    let (base_a, base_b) = (serve(&a).await, serve(&b).await);
    let mut ca = embed_channel(1, 100, &base_a, "m");
    let mut cb = embed_channel(2, 100, &base_b, "m");
    ca.max_concurrency = 4;
    cb.max_concurrency = 1;
    let pool = embed_pool(vec![ca, cb]);
    // 文本都很短，每个渠道每次取 1 条。
    let out = pool.embed_documents(&texts(40)).await.unwrap();
    assert_in_order(&out, 40);
    assert!(a.max_in_flight() <= 4, "A 并发 {}", a.max_in_flight());
    assert!(b.max_in_flight() <= 1, "B 并发 {}", b.max_in_flight());
    assert_eq!(a.calls() + b.calls(), 40);
    // 并发上限 4:1，请求量按比例分摊（留足抖动余量）。
    assert!(
        a.calls() >= 2 * b.calls() && b.calls() >= 2,
        "A={} B={}",
        a.calls(),
        b.calls()
    );
    let stats = pool.channel_stats();
    assert_eq!(stats.len(), 2);
    assert_eq!(stats[0].requests as usize, a.calls());
    assert_eq!(stats[0].successes as usize, a.calls());
    assert_eq!(stats[0].in_flight, 0);
    assert_eq!(stats[0].group_id, 7);
    assert_eq!(stats[0].kind, "embed");
}

#[tokio::test]
async fn embed_rpm_bucket_limits_requests_and_spills_to_other_channel() {
    let (a, b) = (Mock::new(5), Mock::new(5));
    let (base_a, base_b) = (serve(&a).await, serve(&b).await);
    let mut ca = embed_channel(1, 100, &base_a, "m");
    ca.rpm = Some(10); // 建索引最多用 90% => 窗口内最多 9 次
    let cb = embed_channel(2, 100, &base_b, "m");
    let pool = embed_pool(vec![ca, cb]);
    let out = pool.embed_documents(&texts(40)).await.unwrap();
    assert_in_order(&out, 40);
    assert!(a.calls() >= 1, "A 应分到请求");
    assert!(a.calls() <= 9, "A 超过 RPM 窗口上限: {}", a.calls());
    assert_eq!(a.calls() + b.calls(), 40);
}

#[tokio::test]
async fn embed_single_channel_waits_for_rpm_tokens() {
    let a = Mock::new(1);
    let base = serve(&a).await;
    let mut ca = embed_channel(1, 100, &base, "m");
    ca.rpm = Some(5); // 建索引每个窗口最多 4 次
    let pool = embed_pool(vec![ca]).with_policy(PoolPolicy {
        rate_window: Duration::from_millis(400),
        ..fast_policy()
    });
    let started = Instant::now();
    // 12 个请求：每个 400ms 窗口放行 4 个，要跨 3 个窗口。
    let out = pool.embed_documents(&texts(12)).await.unwrap();
    assert_in_order(&out, 12);
    assert!(
        started.elapsed() >= Duration::from_millis(750),
        "没有被 RPM 限速: {:?}",
        started.elapsed()
    );
    assert_eq!(a.calls(), 12);
}

#[tokio::test]
async fn embed_tpm_limit_diverts_excess_tokens() {
    let (a, b) = (Mock::new(5), Mock::new(5));
    let (base_a, base_b) = (serve(&a).await, serve(&b).await);
    let mut ca = embed_channel(1, 100, &base_a, "m");
    ca.tpm = Some(600); // 10 token/s，突发 100；每条约 11 token
    let cb = embed_channel(2, 100, &base_b, "m");
    let pool = embed_pool(vec![ca, cb]);
    let batch: Vec<String> = (0..40)
        .map(|i| format!("{}{}", "x".repeat(29), i % 10))
        .collect();
    let out = pool.embed_documents(&batch).await.unwrap();
    assert_eq!(out.len(), 40);
    assert!(a.calls() >= 1);
    assert!(a.calls() <= 12, "A 超过 TPM 额度: {}", a.calls());
    assert_eq!(a.calls() + b.calls(), 40);
    assert!(pool.channel_stats()[0].tokens > 0, "应累计 token 数");
}

// ---------------------------------------------------------------------------
// 嵌入：故障切换与冷却
// ---------------------------------------------------------------------------

/// 第一个渠道（priority 小，主）出故障，第二个渠道（备）接手；主渠道进入冷却后不再被打扰。
async fn failover_case(mode: Mode) -> (Arc<Mock>, Arc<Mock>, ChannelPoolEmbedder) {
    let (a, b) = (Mock::with_mode(5, mode), Mock::new(5));
    let (base_a, base_b) = (serve(&a).await, serve(&b).await);
    // 主渠道一次只放一个请求：它失败进入冷却之后，其余批次才不会再被派给它。
    let mut primary = embed_channel(1, 1, &base_a, "m");
    primary.max_concurrency = 1;
    let pool = embed_pool(vec![primary, embed_channel(2, 2, &base_b, "m")]);
    (a, b, pool)
}

#[tokio::test]
async fn embed_429_switches_channel_and_cools_down() {
    let (a, b, pool) = failover_case(Mode::Status(429, None)).await;
    let out = pool.embed_documents(&texts(6)).await.unwrap();
    assert_in_order(&out, 6);
    assert_eq!(a.calls(), 1, "429 后 A 进入冷却，其余批次都走 B");
    assert_eq!(b.calls(), 6);
    let stats = pool.channel_stats();
    assert_eq!(stats[0].rate_limited, 1);
    assert!(stats[0].cooldown_seconds > 0.0);
    assert_eq!(stats[1].successes, 6);
    // 冷却结束后恢复使用主渠道。
    a.set_mode(Mode::Ok);
    tokio::time::sleep(Duration::from_millis(250)).await;
    pool.embed_documents(&texts(3)).await.unwrap();
    assert!(a.calls() > 1, "冷却结束后应回到主渠道");
}

#[tokio::test]
async fn embed_retry_after_header_sets_cooldown() {
    let (a, _b, pool) = failover_case(Mode::Status(429, Some("0.3"))).await;
    pool.embed_documents(&texts(2)).await.unwrap();
    let cooldown = pool.channel_stats()[0].cooldown_seconds;
    assert!(cooldown > 0.1 && cooldown <= 0.31, "冷却 {cooldown}");
    assert_eq!(a.calls(), 1);
}

#[tokio::test]
async fn embed_5xx_switches_channel_and_cools_down() {
    let (a, b, pool) = failover_case(Mode::Status(503, None)).await;
    let out = pool.embed_documents(&texts(5)).await.unwrap();
    assert_in_order(&out, 5);
    assert_eq!(a.calls(), 1);
    assert_eq!(b.calls(), 5);
    let stats = pool.channel_stats();
    assert_eq!(stats[0].failures, 1);
    assert_eq!(stats[0].rate_limited, 0);
}

#[tokio::test]
async fn embed_timeout_switches_channel() {
    let (a, b) = (Mock::with_mode(5, Mode::Hang), Mock::new(5));
    let (base_a, base_b) = (serve(&a).await, serve(&b).await);
    let mut ca = embed_channel(1, 1, &base_a, "m");
    ca.timeout_seconds = 0.15;
    ca.max_concurrency = 1;
    let pool = embed_pool(vec![ca, embed_channel(2, 2, &base_b, "m")]);
    let out = pool.embed_documents(&texts(4)).await.unwrap();
    assert_in_order(&out, 4);
    assert_eq!(a.calls(), 1, "超时后冷却");
    assert_eq!(pool.channel_stats()[0].failures, 1);
}

#[tokio::test]
async fn embed_401_switches_channel_with_long_cooldown() {
    let (a, b, pool) = failover_case(Mode::Status(401, None)).await;
    pool.embed_documents(&texts(3)).await.unwrap();
    // 鉴权失败的冷却是 auth_cooldown（测试里 5 秒），之后的调用不会再打到它。
    pool.embed_documents(&texts(3)).await.unwrap();
    assert_eq!(a.calls(), 1);
    assert_eq!(b.calls(), 6);
    assert!(pool.channel_stats()[0].cooldown_seconds > 3.0);
}

#[tokio::test]
async fn embed_bad_response_is_channel_failure() {
    for mode in [Mode::WrongDim, Mode::DropLast] {
        let (a, b, pool) = failover_case(mode).await;
        let out = pool.embed_documents(&texts(4)).await.unwrap();
        assert_in_order(&out, 4);
        assert_eq!(a.calls(), 1, "维度或条数错误视为渠道故障并冷却");
        assert_eq!(b.calls(), 4);
    }
}

#[tokio::test]
async fn embed_other_4xx_is_returned_without_switching() {
    let (a, b, pool) = failover_case(Mode::Status(400, None)).await;
    let err = pool.embed_documents(&texts(1)).await.unwrap_err();
    assert!(err.to_string().contains("400"), "{err}");
    assert_eq!(a.calls(), 1);
    assert_eq!(b.calls(), 0, "请求本身的问题不换渠道");
}

#[tokio::test]
async fn embed_gives_up_after_failures_on_every_channel() {
    let (a, b) = (
        Mock::with_mode(1, Mode::Status(500, None)),
        Mock::with_mode(1, Mode::Status(500, None)),
    );
    let (base_a, base_b) = (serve(&a).await, serve(&b).await);
    let pool = embed_pool(vec![
        embed_channel(1, 1, &base_a, "m"),
        embed_channel(2, 1, &base_b, "m"),
    ]);
    let err = pool.embed_documents(&texts(1)).await.unwrap_err();
    assert!(err.to_string().contains("500"), "{err}");
    // 放弃条件 max(3, 2×渠道数) = 4 次失败。
    assert_eq!(a.calls() + b.calls(), 4);
}

#[tokio::test]
async fn embed_documents_wait_when_all_channels_rate_limited() {
    // 唯一渠道前两次 429，冷却 100ms、200ms；建索引路径不放弃，等到恢复。
    let a = Mock::failing_first(1, 2, 429);
    let base = serve(&a).await;
    let pool = embed_pool(vec![embed_channel(1, 1, &base, "m")]);
    let started = Instant::now();
    let out = pool.embed_documents(&texts(1)).await.unwrap();
    assert_in_order(&out, 1);
    assert!(
        started.elapsed() >= Duration::from_millis(250),
        "应等待冷却"
    );
    assert_eq!(a.calls(), 3);
    assert_eq!(pool.channel_stats()[0].rate_limited, 2);
}

#[tokio::test]
async fn embed_query_fails_fast_when_all_channels_rate_limited() {
    let a = Mock::with_mode(1, Mode::Status(429, Some("0.4")));
    let base = serve(&a).await;
    let pool = embed_pool(vec![embed_channel(1, 1, &base, "m")]);
    let started = Instant::now();
    let err = pool.embed_query("hello").await.unwrap_err();
    // 冷却 0.4s 超过检索最长等待（测试里 50ms）：不等，直接失败。
    assert!(
        started.elapsed() < Duration::from_millis(300),
        "{:?}",
        started.elapsed()
    );
    assert!(matches!(err, OceError::Infrastructure(_)), "{err}");
    assert_eq!(a.calls(), 1);
}

#[tokio::test]
async fn embed_query_tries_each_channel_once_then_fails() {
    let (a, b) = (
        Mock::with_mode(1, Mode::Status(500, None)),
        Mock::with_mode(1, Mode::Status(500, None)),
    );
    let (base_a, base_b) = (serve(&a).await, serve(&b).await);
    let pool = embed_pool(vec![
        embed_channel(1, 1, &base_a, "m"),
        embed_channel(2, 2, &base_b, "m"),
    ]);
    assert!(pool.embed_query("hello").await.is_err());
    assert_eq!((a.calls(), b.calls()), (1, 1));
}

#[tokio::test]
async fn embed_query_switches_to_backup_channel() {
    let (a, b, pool) = failover_case(Mode::Status(503, None)).await;
    let v = pool.embed_query("hello").await.unwrap();
    assert_eq!(v[1], 1.0);
    assert_eq!((a.calls(), b.calls()), (1, 1));
}

// ---------------------------------------------------------------------------
// 嵌入：优先级、顺序、模型名、缓存、与单条凭据一致
// ---------------------------------------------------------------------------

#[tokio::test]
async fn embed_uses_primary_tier_until_it_is_unavailable() {
    let (a, b) = (Mock::new(1), Mock::new(1));
    let (base_a, base_b) = (serve(&a).await, serve(&b).await);
    let pool = embed_pool(vec![
        embed_channel(2, 2, &base_b, "m"),
        embed_channel(1, 1, &base_a, "m"),
    ]);
    pool.embed_documents(&texts(5)).await.unwrap();
    assert_eq!((a.calls(), b.calls()), (5, 0), "备用层只在主层不可用时使用");
}

/// 检索与建索引各有主渠道：A 建索引优先（priority 1、检索优先级 2），B 检索优先（priority 2、检索优先级 1）。
fn split_purpose_pool(base_a: &str, base_b: &str) -> ChannelPoolEmbedder {
    let mut index_primary = embed_channel(1, 1, base_a, "m");
    index_primary.query_priority = Some(2);
    let mut query_primary = embed_channel(2, 2, base_b, "m");
    query_primary.query_priority = Some(1);
    embed_pool(vec![index_primary, query_primary])
}

#[tokio::test]
async fn query_priority_splits_retrieval_and_indexing_primaries() {
    let (a, b) = (Mock::new(1), Mock::new(1));
    let (base_a, base_b) = (serve(&a).await, serve(&b).await);
    let pool = split_purpose_pool(&base_a, &base_b);
    let out = pool.embed_documents(&texts(5)).await.unwrap();
    assert_in_order(&out, 5);
    assert_eq!((a.calls(), b.calls()), (5, 0), "建索引按 priority：只走 A");
    for i in 0..3 {
        pool.embed_query(&format!("q{i}")).await.unwrap();
    }
    assert_eq!((a.calls(), b.calls()), (5, 3), "检索按检索优先级：只走 B");
}

#[tokio::test]
async fn query_priority_tiers_still_fail_over_to_each_other() {
    // 检索主渠道 B 故障：查询切到 A（A 在检索路径上是备用层）。
    let (a, b) = (Mock::new(1), Mock::with_mode(1, Mode::Status(503, None)));
    let (base_a, base_b) = (serve(&a).await, serve(&b).await);
    let pool = split_purpose_pool(&base_a, &base_b);
    pool.embed_query("q").await.unwrap();
    assert_eq!((a.calls(), b.calls()), (1, 1));

    // 建索引主渠道 A 故障：文档切到 B（B 在建索引路径上是备用层）。
    let (a, b) = (Mock::with_mode(1, Mode::Status(503, None)), Mock::new(1));
    let (base_a, base_b) = (serve(&a).await, serve(&b).await);
    let mut index_primary = embed_channel(1, 1, &base_a, "m");
    index_primary.query_priority = Some(2);
    index_primary.max_concurrency = 1;
    let mut query_primary = embed_channel(2, 2, &base_b, "m");
    query_primary.query_priority = Some(1);
    let pool = embed_pool(vec![index_primary, query_primary]);
    let out = pool.embed_documents(&texts(4)).await.unwrap();
    assert_in_order(&out, 4);
    assert_eq!((a.calls(), b.calls()), (1, 4));
}

#[tokio::test]
async fn query_priority_ties_balance_retrieval_only() {
    // A、B 建索引分主备，检索优先级相同：检索在两者间均分，建索引只走 A。
    let (a, b) = (Mock::new(1), Mock::new(1));
    let (base_a, base_b) = (serve(&a).await, serve(&b).await);
    let mut first = embed_channel(1, 1, &base_a, "m");
    first.query_priority = Some(5);
    let mut second = embed_channel(2, 2, &base_b, "m");
    second.query_priority = Some(5);
    let pool = embed_pool(vec![first, second]).with_query_cache_capacity(0);
    pool.embed_documents(&texts(4)).await.unwrap();
    assert_eq!((a.calls(), b.calls()), (4, 0));
    for i in 0..4 {
        pool.embed_query(&format!("q{i}")).await.unwrap();
    }
    assert_eq!((a.calls(), b.calls()), (6, 2), "同层无限制渠道轮询均分");
}

/// 用途：A 只建索引、B 只检索（priority 都一样），两条路径互不借用。
fn purpose_pool(base_a: &str, base_b: &str) -> ChannelPoolEmbedder {
    let mut index_only = embed_channel(1, 1, base_a, "m");
    index_only.purpose = "index".into();
    let mut query_only = embed_channel(2, 1, base_b, "m");
    query_only.purpose = "query".into();
    embed_pool(vec![index_only, query_only]).with_query_cache_capacity(0)
}

#[tokio::test]
async fn purpose_keeps_each_path_on_its_own_channels() {
    let (a, b) = (Mock::new(1), Mock::new(1));
    let (base_a, base_b) = (serve(&a).await, serve(&b).await);
    let pool = purpose_pool(&base_a, &base_b);
    pool.embed_documents(&texts(4)).await.unwrap();
    for i in 0..3 {
        pool.embed_query(&format!("q{i}")).await.unwrap();
    }
    assert_eq!((a.calls(), b.calls()), (4, 3));
}

#[tokio::test]
async fn purpose_excluded_channel_is_never_a_backup() {
    // 只检索的 B 故障：查询失败，不会落到只建索引的 A。
    let (a, b) = (Mock::new(1), Mock::with_mode(1, Mode::Status(503, None)));
    let (base_a, base_b) = (serve(&a).await, serve(&b).await);
    let pool = purpose_pool(&base_a, &base_b);
    assert!(pool.embed_query("q").await.is_err());
    assert_eq!(a.calls(), 0, "只建索引的渠道不做检索备用");
    assert!(b.calls() >= 1);
    // 只建索引的 A 故障：建索引失败，不会落到只检索的 B。
    let (a, b) = (Mock::with_mode(1, Mode::Status(503, None)), Mock::new(1));
    let (base_a, base_b) = (serve(&a).await, serve(&b).await);
    let pool = purpose_pool(&base_a, &base_b);
    assert!(pool.embed_documents(&texts(2)).await.is_err());
    assert_eq!(b.calls(), 0);
    assert!(a.calls() >= 1);
}

#[tokio::test]
async fn pool_requires_a_channel_for_each_path() {
    let mut only_index = embed_channel(1, 1, "http://127.0.0.1:9", "m");
    only_index.purpose = "index".into();
    let err = ChannelPoolEmbedder::new(
        EmbedPoolConfig {
            model: "group-model".into(),
            dimensions: 4,
            max_input_chars: 100,
            input_overlap_chars: 4,
            query_instruction: String::new(),
            query_input_type: String::new(),
            document_input_type: String::new(),
            channels: vec![only_index],
        },
        None,
    )
    .err()
    .expect("没有检索渠道应报错");
    assert!(err.to_string().contains("queries"), "{err}");
}

#[tokio::test]
async fn interleaved_index_and_query_keep_their_own_round_robin() {
    // 建索引与检索交替：建索引只有 A 一个候选，不能让检索的轮询总落在同一个渠道上。
    let (a, b) = (Mock::new(1), Mock::new(1));
    let (base_a, base_b) = (serve(&a).await, serve(&b).await);
    let mut first = embed_channel(1, 1, &base_a, "m");
    first.query_priority = Some(5);
    let mut second = embed_channel(2, 2, &base_b, "m");
    second.query_priority = Some(5);
    let pool = embed_pool(vec![first, second]).with_query_cache_capacity(0);
    for i in 0..4 {
        pool.embed_documents(&texts(1)).await.unwrap();
        pool.embed_query(&format!("q{i}")).await.unwrap();
    }
    assert_eq!(
        (a.calls(), b.calls()),
        (6, 2),
        "检索在 A、B 间均分，建索引只走 A"
    );
}

#[tokio::test]
async fn embed_result_order_is_independent_of_channels() {
    let (a, b, c) = (Mock::new(3), Mock::new(25), Mock::new(10));
    let (base_a, base_b, base_c) = (serve(&a).await, serve(&b).await, serve(&c).await);
    let mut channels = vec![
        embed_channel(1, 1, &base_a, "m"),
        embed_channel(2, 1, &base_b, "m"),
        embed_channel(3, 1, &base_c, "m"),
    ];
    for ch in &mut channels {
        ch.max_batch_size = 3;
    }
    let pool = embed_pool(channels);
    let batch = texts(45);
    let out = pool.embed_documents(&batch).await.unwrap();
    assert_in_order(&out, 45);
    let single = embed_pool(vec![embed_channel(9, 1, &base_a, "m")]);
    assert_eq!(single.embed_documents(&batch).await.unwrap(), out);
}

#[tokio::test]
async fn embed_each_channel_sends_its_own_model_name_and_key() {
    let (a, b) = (Mock::new(10), Mock::new(10));
    let (base_a, base_b) = (serve(&a).await, serve(&b).await);
    let pool = embed_pool(vec![
        embed_channel(1, 1, &base_a, "Qwen3-Embedding-0.6B"),
        embed_channel(2, 1, &base_b, "Qwen/Qwen3-Embedding-0.6B"),
    ]);
    pool.embed_documents(&texts(12)).await.unwrap();
    assert!(a.calls() > 0 && b.calls() > 0);
    assert!(
        a.models
            .lock()
            .unwrap()
            .iter()
            .all(|m| m == "Qwen3-Embedding-0.6B")
    );
    assert!(
        b.models
            .lock()
            .unwrap()
            .iter()
            .all(|m| m == "Qwen/Qwen3-Embedding-0.6B")
    );
    assert!(a.auth.lock().unwrap().iter().all(|k| k == "Bearer key-1"));
    assert!(b.auth.lock().unwrap().iter().all(|k| k == "Bearer key-2"));
    assert_eq!(a.bodies.lock().unwrap()[0]["dimensions"], 4);
}

#[tokio::test]
async fn embed_batches_use_each_channels_own_limits() {
    let (a, b) = (Mock::new(15), Mock::new(15));
    let (base_a, base_b) = (serve(&a).await, serve(&b).await);
    let mut ca = embed_channel(1, 1, &base_a, "m");
    let mut cb = embed_channel(2, 1, &base_b, "m");
    ca.max_batch_size = 2;
    cb.max_batch_size = 5;
    let pool = embed_pool(vec![ca, cb]);
    let out = pool.embed_documents(&texts(30)).await.unwrap();
    assert_in_order(&out, 30);
    assert!(a.batch_sizes.lock().unwrap().iter().all(|n| *n <= 2));
    assert!(b.batch_sizes.lock().unwrap().iter().all(|n| *n <= 5));
    assert!(b.batch_sizes.lock().unwrap().iter().any(|n| *n > 2));
}

#[tokio::test]
async fn embed_query_cache_and_single_flight_are_pool_level() {
    let (a, b) = (Mock::new(40), Mock::new(40));
    let (base_a, base_b) = (serve(&a).await, serve(&b).await);
    let pool = Arc::new(embed_pool(vec![
        embed_channel(1, 1, &base_a, "name-a"),
        embed_channel(2, 1, &base_b, "name-b"),
    ]));
    // 并发的同一查询只发一次；之后换渠道也命中池层缓存（键里是分组 model，与渠道无关）。
    let tasks: Vec<_> = (0..6)
        .map(|_| {
            let pool = pool.clone();
            tokio::spawn(async move { pool.embed_query("same query").await.unwrap() })
        })
        .collect();
    let mut vectors = Vec::new();
    for t in tasks {
        vectors.push(t.await.unwrap());
    }
    assert!(vectors.windows(2).all(|w| w[0] == w[1]));
    assert_eq!(a.calls() + b.calls(), 1);
    pool.embed_query("same query").await.unwrap();
    assert_eq!(a.calls() + b.calls(), 1);
    pool.embed_query("other query").await.unwrap();
    assert_eq!(a.calls() + b.calls(), 2);
}

#[tokio::test]
async fn embed_single_channel_group_matches_single_credential() {
    let mock = Mock::new(1);
    let base = serve(&mock).await;
    let mut single_cfg = EmbedderConfig {
        endpoint: format!("{base}/v1/embeddings"),
        api_key: "key-1".into(),
        model: "m".into(),
        dimensions: 4,
        max_batch_size: 3,
        max_batch_chars: 1000,
        max_input_chars: 20,
        input_overlap_chars: 4,
        max_concurrency: 4,
        timeout_seconds: 5.0,
        proxy: None,
        query_instruction: "Q: ".into(),
        query_input_type: String::new(),
        document_input_type: String::new(),
        credential_id: 1,
        tpm_limit: 0,
        tpm_burst_tokens: 0,
        tpm_optimistic_start: false,
    };
    single_cfg.max_batch_size = 3;
    let single = OpenAIEmbedder::new(single_cfg, None).unwrap();
    let mut channel = embed_channel(1, 1, &base, "m");
    channel.max_batch_size = 3;
    channel.max_concurrency = 4;
    let pool = ChannelPoolEmbedder::new(
        EmbedPoolConfig {
            model: "m".into(),
            dimensions: 4,
            max_input_chars: 20,
            input_overlap_chars: 4,
            query_instruction: "Q: ".into(),
            query_input_type: String::new(),
            document_input_type: String::new(),
            channels: vec![channel],
        },
        None,
    )
    .unwrap();
    // 含超长文本（切段 + 加权池化）。
    let mut batch = texts(10);
    batch.push("word ".repeat(30));
    batch.push("b".repeat(55));
    assert_eq!(
        single.embed_documents(&batch).await.unwrap(),
        pool.embed_documents(&batch).await.unwrap()
    );
    assert_eq!(
        single.embed_query("  how does x work ").await.unwrap(),
        pool.embed_query("  how does x work ").await.unwrap()
    );
}

// ---------------------------------------------------------------------------
// 重排
// ---------------------------------------------------------------------------

fn hit(name: &str) -> SearchHit {
    SearchHit {
        blob_name: name.into(),
        path: format!("{name}.rs"),
        content: format!("fn {name}() {{ /* {name} body */ }}"),
        score: 0.0,
        content_hash: String::new(),
        start_line: 1,
        end_line: 3,
    }
}

fn hits(n: usize) -> Vec<SearchHit> {
    (0..n).map(|i| hit(&format!("file{i:02}"))).collect()
}

fn rerank_channel(id: i64, priority: i64, base: &str, model: &str) -> RerankChannelConfig {
    RerankChannelConfig {
        credential_id: id,
        group_id: 9,
        name: format!("重排渠道{id}"),
        priority,
        endpoint: format!("{base}/v1/rerank"),
        api_key: format!("rkey-{id}"),
        model: model.into(),
        timeout_seconds: 5.0,
        max_batch_size: None,
        max_concurrency: None,
        rpm: None,
        tpm: None,
    }
}

fn rerank_config(channels: Vec<RerankChannelConfig>, top_n: usize) -> RerankPoolConfig {
    RerankPoolConfig {
        model: "group-rerank".into(),
        top_n,
        min_score: 0.0,
        instruct: None,
        char_budget: 32_000,
        input: RerankInputConfig::default(),
        score_precision: 3,
        cache_size: 0,
        cache_ttl_seconds: 600.0,
        channels,
    }
}

fn rerank_pool(channels: Vec<RerankChannelConfig>, top_n: usize) -> ChannelPoolReranker {
    ChannelPoolReranker::new(rerank_config(channels, top_n), None)
        .unwrap()
        .with_policy(fast_policy())
}

#[tokio::test]
async fn rerank_split_matches_unsplit_result() {
    let (m1, m2) = (Mock::new(5), Mock::new(5));
    let (base1, base2) = (serve(&m1).await, serve(&m2).await);
    let candidates = hits(13);
    let mut cfg = RerankerConfig::new(format!("{base1}/v1/rerank"), "k".into(), "m".into());
    cfg.top_n = 5;
    cfg.min_score = 0.0;
    cfg.cache_size = 0;
    let single = OpenAIReranker::new(cfg, None).unwrap();
    let expected = single.rerank("query", candidates.clone()).await.unwrap();
    assert_eq!(expected.len(), 5);

    let mut channel = rerank_channel(1, 1, &base2, "m");
    channel.max_batch_size = Some(4);
    let pool = rerank_pool(vec![channel], 5);
    let got = pool.rerank("query", candidates.clone()).await.unwrap();
    assert_eq!(got, expected);
    // 13 篇、每批 4 篇 => 4 个请求，并发发出。
    assert_eq!(m2.calls(), 4);
    assert!(m2.batch_sizes.lock().unwrap().iter().all(|n| *n <= 4));
    assert!(m2.max_in_flight() > 1, "拆分后的请求应并发");
    // 不拆分的单渠道池也一致。
    let unsplit = rerank_pool(vec![rerank_channel(2, 1, &base2, "m")], 5);
    assert_eq!(unsplit.rerank("query", candidates).await.unwrap(), expected);
}

/// evidence 输入模式：渠道池先整体裁剪再拆批，发送的文本与单条凭据重排器相同、结果一致；
/// 返回给调用方的仍是完整正文；`input_cost` 与实际发送的文本一致。
#[tokio::test]
async fn rerank_evidence_mode_trims_before_splitting() {
    let (m1, m2) = (Mock::new(1), Mock::new(1));
    let (base1, base2) = (serve(&m1).await, serve(&m2).await);
    let candidates: Vec<SearchHit> = (0..9)
        .map(|i| {
            let filler = "    let unrelated_value = compute_something_else(input);\n".repeat(40);
            let target = if i % 3 == 0 {
                "fn verify_token(token: &str) -> bool {\n    token_cache.contains(token)\n}\n"
            } else {
                "fn other() {}\n"
            };
            SearchHit {
                content: format!("{filler}{target}{filler}"),
                ..hit(&format!("file{i:02}"))
            }
        })
        .collect();
    let input = RerankInputConfig {
        mode: RerankInputMode::Evidence,
        token_budget: 1_000,
        ..RerankInputConfig::default()
    };
    let query = "verify_token 在哪里校验";
    let mut cfg = RerankerConfig::new(format!("{base1}/v1/rerank"), "k".into(), "m".into());
    cfg.top_n = 5;
    cfg.min_score = 0.0;
    cfg.cache_size = 0;
    cfg.input = input.clone();
    let single = OpenAIReranker::new(cfg, None).unwrap();
    let expected = single.rerank(query, candidates.clone()).await.unwrap();

    let mut channel = rerank_channel(1, 1, &base2, "m");
    channel.max_batch_size = Some(4);
    let mut config = rerank_config(vec![channel], 5);
    config.input = input;
    let pool = ChannelPoolReranker::new(config, None)
        .unwrap()
        .with_policy(fast_policy());
    let got = pool.rerank(query, candidates.clone()).await.unwrap();
    assert_eq!(got, expected);
    // 返回的是完整正文。
    for h in &got {
        let original = candidates
            .iter()
            .find(|c| c.blob_name == h.blob_name)
            .unwrap();
        assert_eq!(h.content, original.content);
    }
    let docs = |m: &Mock| -> Vec<String> {
        m.bodies
            .lock()
            .unwrap()
            .iter()
            .flat_map(|b| b["documents"].as_array().unwrap().clone())
            .map(|d| d.as_str().unwrap().to_owned())
            .collect()
    };
    let (single_docs, mut pool_docs) = (docs(&m1), docs(&m2));
    assert_eq!(m2.calls(), 3, "9 篇、每批 4 篇");
    pool_docs.sort();
    let mut sorted = single_docs.clone();
    sorted.sort();
    assert_eq!(pool_docs, sorted, "拆批不改变发送文本");
    // 9 篇共 1000 token：每篇约 111 token，含命中的候选保留了命中处。
    for (i, doc) in single_docs.iter().enumerate() {
        assert!(estimate_tokens(doc) <= 112, "{doc}");
        assert!(doc.starts_with(&format!("File: file{i:02}.rs\nLines: 1-3\n\n")));
        if i % 3 == 0 {
            assert!(
                doc.contains("fn verify_token(token: &str) -> bool {"),
                "{doc}"
            );
        }
    }
    let total: u64 = single_docs.iter().map(|d| estimate_tokens(d)).sum();
    assert!(total <= 1_000, "{total}");
    let sent_chars: usize = single_docs.iter().map(|d| d.chars().count()).sum();
    let cost = (sent_chars, usize::try_from(total).unwrap());
    assert_eq!(single.input_cost(query, &candidates).await, Some(cost));
    assert_eq!(pool.input_cost(query, &candidates).await, Some(cost));
}

#[tokio::test]
async fn rerank_splits_across_channels_with_their_own_models() {
    let (m1, m2) = (Mock::new(15), Mock::new(15));
    let (base1, base2) = (serve(&m1).await, serve(&m2).await);
    let mut c1 = rerank_channel(1, 1, &base1, "rerank-a");
    let mut c2 = rerank_channel(2, 1, &base2, "vendor/rerank-b");
    c1.max_batch_size = Some(2);
    c2.max_batch_size = Some(2);
    c1.max_concurrency = Some(1);
    c2.max_concurrency = Some(1);
    let pool = rerank_pool(vec![c1, c2], 4);
    let candidates = hits(8);
    let got = pool.rerank("query", candidates.clone()).await.unwrap();
    let reference = rerank_pool(vec![rerank_channel(3, 1, &base1, "x")], 4);
    assert_eq!(got, reference.rerank("query", candidates).await.unwrap());
    assert!(m1.models.lock().unwrap().iter().any(|m| m == "rerank-a"));
    assert!(
        m2.models
            .lock()
            .unwrap()
            .iter()
            .all(|m| m == "vendor/rerank-b")
    );
    assert!(m2.calls() > 0);
}

#[tokio::test]
async fn rerank_switches_on_failure_and_degrades_only_when_all_fail() {
    let (a, b) = (
        Mock::with_mode(1, Mode::Status(500, None)),
        Mock::with_mode(1, Mode::Status(429, None)),
    );
    let (base_a, base_b) = (serve(&a).await, serve(&b).await);
    let mut cfg = rerank_config(
        vec![
            rerank_channel(1, 1, &base_a, "m"),
            rerank_channel(2, 2, &base_b, "m"),
        ],
        3,
    );
    cfg.cache_size = 64;
    let pool = ChannelPoolReranker::new(cfg, None)
        .unwrap()
        .with_policy(fast_policy());
    let candidates = hits(6);
    // 全部失败：降级为融合顺序的前 top_n，且不缓存。
    let degraded = pool.rerank("q", candidates.clone()).await.unwrap();
    let names: Vec<_> = degraded.iter().map(|h| h.blob_name.as_str()).collect();
    assert_eq!(names, ["file00", "file01", "file02"]);
    assert_eq!((a.calls(), b.calls()), (1, 1), "每个渠道只试一次");
    // 备用渠道恢复后立刻生效（等主渠道 / 备用渠道的冷却过去）。
    b.set_mode(Mode::Ok);
    tokio::time::sleep(Duration::from_millis(450)).await;
    let ranked = pool.rerank("q", candidates.clone()).await.unwrap();
    assert!(ranked.iter().all(|h| h.score > 0.0));
    assert_eq!(b.calls(), 2);
    // 成功结果进缓存：再来一次不发请求，分数一致。
    let before = (a.calls(), b.calls());
    assert_eq!(pool.rerank("q", candidates).await.unwrap(), ranked);
    assert_eq!((a.calls(), b.calls()), before);
}

#[tokio::test]
async fn rerank_pool_reports_degrade_explicitly() {
    // 渠道给的分数恰好等于召回分数（`hit` 的 0.0）：分数上与降级无法区分，仍要报告「已评分」。
    let same = Mock::with_mode(
        1,
        Mode::Raw(
            r#"{"results":[{"index":0,"relevance_score":0.0},{"index":1,"relevance_score":0.0},{"index":2,"relevance_score":0.0}]}"#,
        ),
    );
    let base = serve(&same).await;
    let pool = rerank_pool(vec![rerank_channel(1, 1, &base, "m")], 3);
    let out = pool.rerank_checked("q", hits(3)).await.unwrap();
    assert!(out.scored);
    assert_eq!(out.hits.len(), 3);
    assert!(out.hits.iter().all(|h| h.score == 0.0));

    // 全部渠道失败：降级为融合顺序的前 top_n，报告「未评分」。
    let (a, b) = (
        Mock::with_mode(1, Mode::Status(500, None)),
        Mock::with_mode(1, Mode::Status(429, None)),
    );
    let (base_a, base_b) = (serve(&a).await, serve(&b).await);
    let pool = rerank_pool(
        vec![
            rerank_channel(1, 1, &base_a, "m"),
            rerank_channel(2, 2, &base_b, "m"),
        ],
        3,
    );
    let out = pool.rerank_checked("q", hits(6)).await.unwrap();
    assert!(!out.scored);
    let names: Vec<_> = out.hits.iter().map(|h| h.blob_name.as_str()).collect();
    assert_eq!(names, ["file00", "file01", "file02"]);
    // 空输入没有调用任何渠道，也算未评分。
    assert!(!pool.rerank_checked("q", Vec::new()).await.unwrap().scored);

    // 凭据委托（分组模式）经 `dyn Reranker` 调用时同样转发渠道池的显式报告，
    // 不退回按分数推断（分数恰好等于输入时，推断会误判成降级）。
    let resolver = Arc::new(GroupResolver::default());
    let mut g = group("rerank", vec![channel_cred("rerank", 1, &base, "m")]);
    g.top_n = Some(3);
    g.min_score = Some(0.0);
    g.dimensions = None;
    resolver.groups.lock().unwrap().insert("rerank".into(), g);
    let settings = RerankSettings {
        enabled: true,
        ..RerankSettings::default()
    };
    let configured: Arc<dyn Reranker> = Arc::new(CredentialConfiguredReranker::new(
        resolver, settings, None, None,
    ));
    let out = configured.rerank_checked("q", hits(3)).await.unwrap();
    assert!(out.scored);
    assert!(out.hits.iter().all(|h| h.score == 0.0));
}

#[tokio::test]
async fn rerank_cache_key_uses_group_model_not_channel_model() {
    let (a, b) = (Mock::new(1), Mock::new(1));
    let (base_a, base_b) = (serve(&a).await, serve(&b).await);
    let mut cfg = rerank_config(
        vec![
            rerank_channel(1, 1, &base_a, "name-a"),
            rerank_channel(2, 2, &base_b, "name-b"),
        ],
        3,
    );
    cfg.cache_size = 64;
    let pool = ChannelPoolReranker::new(cfg, None)
        .unwrap()
        .with_policy(fast_policy());
    let candidates = hits(5);
    let first = pool.rerank("q", candidates.clone()).await.unwrap();
    // 主渠道故障，缓存仍按分组 model 命中（不会因为换了渠道而重新请求）。
    a.set_mode(Mode::Status(500, None));
    assert_eq!(pool.rerank("q", candidates).await.unwrap(), first);
    assert_eq!(a.calls() + b.calls(), 1);
}

#[tokio::test]
async fn rerank_instruction_follows_group_model() {
    let mock = Mock::new(1);
    let base = serve(&mock).await;
    let mut cfg = rerank_config(vec![rerank_channel(1, 1, &base, "vendor/x")], 3);
    cfg.instruct = Some("custom".into());
    ChannelPoolReranker::new(cfg, None)
        .unwrap()
        .rerank("q", hits(3))
        .await
        .unwrap();
    assert_eq!(mock.bodies.lock().unwrap()[0]["instruction"], "custom");
    assert_eq!(mock.bodies.lock().unwrap()[0]["model"], "vendor/x");
}

// ---------------------------------------------------------------------------
// 装配：CredentialConfigured* 对分组的处理
// ---------------------------------------------------------------------------

#[derive(Default)]
struct GroupResolver {
    groups: Mutex<std::collections::HashMap<String, ActiveGroup>>,
    singles: Mutex<std::collections::HashMap<String, ActiveCredential>>,
}

#[async_trait]
impl CredentialResolver for GroupResolver {
    async fn resolve_active(&self, kind: &str, _: bool) -> OceResult<Option<ActiveCredential>> {
        Ok(self.singles.lock().unwrap().get(kind).cloned())
    }

    async fn resolve_active_group(&self, kind: &str) -> OceResult<Option<ActiveGroup>> {
        Ok(self.groups.lock().unwrap().get(kind).cloned())
    }
}

fn channel_cred(kind: &str, id: i64, base: &str, model: &str) -> ActiveCredential {
    ActiveCredential {
        id,
        kind: kind.into(),
        name: format!("c{id}"),
        api_key: format!("key-{id}"),
        endpoint: Some(format!(
            "{base}/v1/{}",
            if kind == "embed" {
                "embeddings"
            } else {
                "rerank"
            }
        )),
        model: Some(model.into()),
        priority: id,
        timeout_seconds: 5,
        group_id: Some(3),
        ..Default::default()
    }
}

fn group(kind: &str, channels: Vec<ActiveCredential>) -> ActiveGroup {
    ActiveGroup {
        id: 3,
        kind: kind.into(),
        name: "我的分组".into(),
        model: "Qwen3-Embedding-0.6B".into(),
        dimensions: Some(4),
        channels,
        ..Default::default()
    }
}

fn embed_settings() -> EmbeddingSettings {
    EmbeddingSettings {
        dimensions: 4,
        api_key: None,
        ..EmbeddingSettings::default()
    }
}

#[tokio::test]
async fn configured_embedder_builds_pool_from_group() {
    let (a, b) = (Mock::new(5), Mock::new(5));
    let (base_a, base_b) = (serve(&a).await, serve(&b).await);
    let resolver = Arc::new(GroupResolver::default());
    resolver.groups.lock().unwrap().insert(
        "embed".into(),
        group(
            "embed",
            vec![
                channel_cred("embed", 1, &base_a, "Qwen3-Embedding-0.6B"),
                channel_cred("embed", 2, &base_b, "Qwen/Qwen3-Embedding-0.6B"),
            ],
        ),
    );
    let mut settings = embed_settings();
    settings.max_batch_size = 1;
    let e = CredentialConfiguredEmbedder::new(resolver.clone(), settings, 4, None);
    assert_eq!(e.pool_size(), 1, "尚未初始化按单条处理");
    e.reload().await.unwrap();
    assert_eq!(e.pool_size(), 2);
    let out = e.embed_documents(&texts(10)).await.unwrap();
    assert_in_order(&out, 10);
    let stats = e.channel_stats();
    assert_eq!(stats.len(), 2);
    assert_eq!(stats.iter().map(|s| s.requests).sum::<u64>(), 10);
    // 分组的 model 是 Qwen3-Embedding：查询带默认指令。
    e.embed_query("q").await.unwrap();
    let all: Vec<Value> = [&a, &b]
        .iter()
        .flat_map(|m| m.bodies.lock().unwrap().clone())
        .collect();
    assert!(all.iter().any(|b| {
        b["input"][0]
            .as_str()
            .is_some_and(|t| t.starts_with("Instruct:") && t.ends_with("Query: q"))
    }));
    // 取消分组后 reload 回到单条模式（这里没有单条凭据也没有环境变量 key：服务未就绪，旧委托保留）。
    resolver.groups.lock().unwrap().clear();
    assert!(e.reload().await.is_err());
    assert_eq!(e.pool_size(), 2);
}

#[tokio::test]
async fn configured_embedder_passes_channel_query_priority() {
    let (a, b) = (Mock::new(1), Mock::new(1));
    let (base_a, base_b) = (serve(&a).await, serve(&b).await);
    let resolver = Arc::new(GroupResolver::default());
    let index_primary = ActiveCredential {
        query_priority: Some(20),
        ..channel_cred("embed", 1, &base_a, "m")
    };
    let query_primary = ActiveCredential {
        query_priority: Some(10),
        ..channel_cred("embed", 2, &base_b, "m")
    };
    resolver.groups.lock().unwrap().insert(
        "embed".into(),
        group("embed", vec![index_primary, query_primary]),
    );
    let e = CredentialConfiguredEmbedder::new(resolver, embed_settings(), 4, None);
    e.reload().await.unwrap();
    e.embed_documents(&texts(3)).await.unwrap();
    e.embed_query("q").await.unwrap();
    assert!(a.calls() >= 1, "建索引走 priority 小的渠道 1");
    assert_eq!(b.calls(), 1, "检索走检索优先级小的渠道 2");
    let stats = e.channel_stats();
    assert_eq!(
        stats.iter().map(|s| s.requests).sum::<u64>(),
        a.calls() as u64 + 1
    );
}

#[tokio::test]
async fn configured_embedder_rejects_group_without_a_query_channel() {
    let (a, b) = (Mock::new(1), Mock::new(1));
    let (base_a, base_b) = (serve(&a).await, serve(&b).await);
    let resolver = Arc::new(GroupResolver::default());
    let only_index = |id: i64, base: &str| ActiveCredential {
        purpose: "index".into(),
        ..channel_cred("embed", id, base, "m")
    };
    resolver.groups.lock().unwrap().insert(
        "embed".into(),
        group(
            "embed",
            vec![only_index(1, &base_a), only_index(2, &base_b)],
        ),
    );
    let e = CredentialConfiguredEmbedder::new(resolver.clone(), embed_settings(), 4, None);
    let err = e.reload().await.unwrap_err();
    assert!(err.to_string().contains("检索"), "{err}");
    // 改成一个只检索、一个都用：可以加载，检索不走只建索引的渠道
    resolver.groups.lock().unwrap().insert(
        "embed".into(),
        group(
            "embed",
            vec![
                only_index(1, &base_a),
                ActiveCredential {
                    purpose: "query".into(),
                    ..channel_cred("embed", 2, &base_b, "m")
                },
            ],
        ),
    );
    e.reload().await.unwrap();
    e.embed_query("q").await.unwrap();
    e.embed_documents(&texts(2)).await.unwrap();
    assert_eq!(b.calls(), 1);
    assert!(a.calls() >= 1);
}

#[tokio::test]
async fn configured_embedder_group_errors_are_service_not_ready() {
    let resolver = Arc::new(GroupResolver::default());
    let build = |resolver: Arc<GroupResolver>, expected: usize| {
        let e = CredentialConfiguredEmbedder::new(resolver, embed_settings(), expected, None);
        async move { e.reload().await }
    };
    // 没有渠道。
    resolver
        .groups
        .lock()
        .unwrap()
        .insert("embed".into(), group("embed", vec![]));
    match build(resolver.clone(), 4).await {
        Err(OceError::ServiceNotReady(m)) => assert_eq!(m, "分组「我的分组」没有可用渠道"),
        other => panic!("{other:?}"),
    }
    // 维度缺失。
    let mut g = group("embed", vec![channel_cred("embed", 1, "http://x", "m")]);
    g.dimensions = None;
    resolver
        .groups
        .lock()
        .unwrap()
        .insert("embed".into(), g.clone());
    assert!(matches!(
        build(resolver.clone(), 4).await,
        Err(OceError::ServiceNotReady(_))
    ));
    // 维度不等于 MILVUS_DENSE_DIM。
    g.dimensions = Some(4);
    resolver.groups.lock().unwrap().insert("embed".into(), g);
    assert!(matches!(
        build(resolver.clone(), 1024).await,
        Err(OceError::ServiceNotReady(_))
    ));
    assert!(build(resolver, 4).await.is_ok());
}

#[tokio::test]
async fn group_channel_limits_do_not_fall_back_to_env_tpm() {
    let mock = Mock::new(1);
    let base = serve(&mock).await;
    let resolver = Arc::new(GroupResolver::default());
    resolver.groups.lock().unwrap().insert(
        "embed".into(),
        group("embed", vec![channel_cred("embed", 1, &base, "m")]),
    );
    // 环境变量里配了很低的 TPM（给环境变量那个渠道用的），分组渠道没配 = 不限，不能被它误限速。
    let mut settings = embed_settings();
    settings.tpm_limit = 60;
    let e = CredentialConfiguredEmbedder::new(resolver, settings, 4, None);
    let started = Instant::now();
    let big: Vec<String> = (0..6).map(|_| "y".repeat(3000)).collect();
    e.embed_documents(&big).await.unwrap();
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "被环境变量 TPM 限速了"
    );
}

#[tokio::test]
async fn configured_reranker_builds_pool_from_group() {
    let (a, b) = (Mock::new(5), Mock::new(5));
    let (base_a, base_b) = (serve(&a).await, serve(&b).await);
    let resolver = Arc::new(GroupResolver::default());
    let mut g = group(
        "rerank",
        vec![
            channel_cred("rerank", 1, &base_a, "rerank-a"),
            channel_cred("rerank", 2, &base_b, "rerank-b"),
        ],
    );
    g.model = "Qwen3-Reranker-0.6B".into();
    g.top_n = Some(3);
    g.min_score = Some(0.0);
    g.dimensions = None;
    g.channels[0].max_batch_size = Some(2);
    g.channels[1].max_batch_size = Some(2);
    resolver.groups.lock().unwrap().insert("rerank".into(), g);
    let settings = RerankSettings {
        enabled: true,
        ..RerankSettings::default()
    };
    let r = CredentialConfiguredReranker::new(resolver.clone(), settings.clone(), None, None);
    assert!(r.channel_stats().is_empty());
    r.reload().await.unwrap();
    let out = r.rerank("q", hits(6)).await.unwrap();
    assert!(out.len() <= 3);
    // 委托原样转发 `rerank_checked`：分组渠道池拿到了分数，报告「已评分」。
    let checked = r.rerank_checked("q", hits(6)).await.unwrap();
    assert!(checked.scored);
    assert_eq!(checked.hits, out);
    let stats = r.channel_stats();
    assert_eq!(stats.len(), 2);
    assert_eq!(
        stats.iter().map(|s| s.requests).sum::<u64>() as usize,
        a.calls() + b.calls()
    );
    assert_eq!(stats[0].kind, "rerank");
    // 分组 model 含 qwen3-reranker：请求带默认指令。
    assert!(a.bodies.lock().unwrap()[0]["instruction"].is_string());
    // 没有渠道的分组 -> ServiceNotReady。
    resolver
        .groups
        .lock()
        .unwrap()
        .get_mut("rerank")
        .unwrap()
        .channels
        .clear();
    let empty = CredentialConfiguredReranker::new(resolver, settings, None, None);
    match empty.reload().await {
        Err(OceError::ServiceNotReady(m)) => assert_eq!(m, "分组「我的分组」没有可用渠道"),
        other => panic!("{:?}", other.map(|_| ())),
    }
}

#[tokio::test]
async fn without_group_single_mode_is_unchanged() {
    let mock = Mock::new(1);
    let base = serve(&mock).await;
    let resolver = Arc::new(GroupResolver::default());
    resolver.singles.lock().unwrap().insert(
        "embed".into(),
        channel_cred("embed", 5, &base, "single-model"),
    );
    let e = CredentialConfiguredEmbedder::new(resolver, embed_settings(), 4, None);
    e.embed_documents(&texts(2)).await.unwrap();
    assert_eq!(e.pool_size(), 1);
    assert!(e.channel_stats().is_empty());
    assert!(
        mock.models
            .lock()
            .unwrap()
            .iter()
            .all(|m| m == "single-model")
    );
}

#[tokio::test]
async fn blank_group_query_instruction_falls_back_to_env_then_default() {
    // 分组 query_instruction 为空串 / 全空白视为未设置：先回落环境变量非空值，再回落按分组 model 推导的默认值。
    for (group_value, env_value, expected_prefix) in [
        (Some("   "), "ENV: ", "ENV: "),
        (Some(""), "", "Instruct:"),
        (None, "", "Instruct:"),
        (Some("GROUP: "), "ENV: ", "GROUP: "),
    ] {
        let mock = Mock::new(1);
        let base = serve(&mock).await;
        let resolver = Arc::new(GroupResolver::default());
        let mut g = group("embed", vec![channel_cred("embed", 1, &base, "m")]);
        g.query_instruction = group_value.map(str::to_owned);
        resolver.groups.lock().unwrap().insert("embed".into(), g);
        let mut settings = embed_settings();
        settings.query_instruction = env_value.to_owned();
        let e = CredentialConfiguredEmbedder::new(resolver, settings, 4, None);
        e.embed_query("q").await.unwrap();
        let sent = mock.bodies.lock().unwrap()[0]["input"][0]
            .as_str()
            .unwrap()
            .to_owned();
        assert!(
            sent.starts_with(expected_prefix),
            "{group_value:?}/{env_value:?}: {sent}"
        );
        assert!(sent.ends_with('q'));
    }
}

// ---------------------------------------------------------------------------
// codex 审阅后的修复
// ---------------------------------------------------------------------------

#[tokio::test]
async fn rerank_malformed_200_responses_are_channel_failures() {
    let reference_mock = Mock::new(1);
    let reference_base = serve(&reference_mock).await;
    let candidates = hits(6);
    let expected = rerank_pool(vec![rerank_channel(9, 1, &reference_base, "x")], 3)
        .rerank("q", candidates.clone())
        .await
        .unwrap();
    for raw in [
        r#"{}"#,
        r#"{"results": []}"#,
        r#"{"results": [{"index": 0, "relevance_score": 0.9}]}"#,
        r#"{"results": [{"index": 1, "relevance_score": 0.9}, {"index": 1, "relevance_score": 0.8}, {"index": 2, "relevance_score": 0.7}]}"#,
        r#"{"results": [{"index": 1, "relevance_score": 0.9}, {"index": 99, "relevance_score": 0.8}, {"index": 2, "relevance_score": 0.7}]}"#,
        r#"{"results": [{"index": 1, "relevance_score": 0.9}, {"index": 3}, {"index": 2, "relevance_score": 0.7}]}"#,
    ] {
        let (a, b) = (Mock::with_mode(1, Mode::Raw(raw)), Mock::new(1));
        let (base_a, base_b) = (serve(&a).await, serve(&b).await);
        let mut cfg = rerank_config(
            vec![
                rerank_channel(1, 1, &base_a, "m"),
                rerank_channel(2, 2, &base_b, "m"),
            ],
            3,
        );
        cfg.cache_size = 16;
        let pool = ChannelPoolReranker::new(cfg, None)
            .unwrap()
            .with_policy(fast_policy());
        let got = pool.rerank("q", candidates.clone()).await.unwrap();
        assert_eq!(got, expected, "坏响应应换渠道得到完整结果: {raw}");
        assert_eq!((a.calls(), b.calls()), (1, 1), "{raw}");
        assert_eq!(pool.channel_stats()[0].failures, 1, "{raw}");
        assert!(pool.channel_stats()[0].cooldown_seconds > 0.0);
    }
}

#[tokio::test]
async fn index_does_not_spill_to_backup_tier_while_primary_is_only_busy() {
    let (a, b) = (Mock::new(30), Mock::new(1));
    let (base_a, base_b) = (serve(&a).await, serve(&b).await);
    let mut primary = embed_channel(1, 1, &base_a, "m");
    primary.max_concurrency = 1;
    let pool = embed_pool(vec![primary, embed_channel(2, 2, &base_b, "m")]);
    let out = pool.embed_documents(&texts(6)).await.unwrap();
    assert_in_order(&out, 6);
    assert_eq!(
        (a.calls(), b.calls()),
        (6, 0),
        "主层只是占满，建索引时不能溢出到收费备用层"
    );
}

#[tokio::test]
async fn index_spills_to_backup_tier_when_primary_is_in_cooldown() {
    let (a, b, pool) = failover_case(Mode::Status(503, None)).await;
    pool.embed_documents(&texts(4)).await.unwrap();
    assert_eq!(a.calls(), 1);
    assert_eq!(b.calls(), 4);
}

#[tokio::test]
async fn retrieval_may_borrow_backup_tier_when_primary_is_busy() {
    let (a, b) = (Mock::new(80), Mock::new(1));
    let (base_a, base_b) = (serve(&a).await, serve(&b).await);
    let mut primary = rerank_channel(1, 1, &base_a, "m");
    primary.max_concurrency = Some(1);
    let pool = Arc::new(rerank_pool(
        vec![primary, rerank_channel(2, 2, &base_b, "m")],
        3,
    ));
    let (p1, p2) = (pool.clone(), pool.clone());
    let (r1, r2) = tokio::join!(
        async move { p1.rerank("q1", hits(4)).await.unwrap() },
        async move { p2.rerank("q2", hits(4)).await.unwrap() },
    );
    assert!(!r1.is_empty() && !r2.is_empty());
    assert!(
        a.calls() >= 1 && b.calls() >= 1,
        "检索时主层占满可临时借用备用层"
    );
}

#[tokio::test]
async fn busy_channel_keeps_retrieval_waiting_instead_of_giving_up() {
    let (a, b) = (Mock::new(150), Mock::with_mode(1, Mode::Status(401, None)));
    let (base_a, base_b) = (serve(&a).await, serve(&b).await);
    let mut backup = embed_channel(2, 2, &base_a, "m");
    backup.max_concurrency = 1;
    let pool = Arc::new(
        embed_pool(vec![embed_channel(1, 1, &base_b, "m"), backup]).with_policy(PoolPolicy {
            retrieval_max_wait: Duration::from_secs(1),
            ..fast_policy()
        }),
    );
    // 预热：主渠道 401 进入 5 秒冷却，之后只有 A 可用。
    pool.embed_query("warm").await.unwrap();
    let p1 = pool.clone();
    let first = tokio::spawn(async move { p1.embed_query("first").await });
    tokio::time::sleep(Duration::from_millis(30)).await;
    // A 被占满、B 长冷却：不能因为 B 的定时提示（5 秒）超过预算就判定无望，A 很快释放。
    pool.embed_query("second").await.unwrap();
    first.await.unwrap().unwrap();
}

#[tokio::test]
async fn slow_error_body_does_not_hold_the_channel_until_timeout() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let _ = socket.read(&mut buf).await;
                let _ = socket
                    .write_all(
                        b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 100000\r\n\r\npartial",
                    )
                    .await;
                tokio::time::sleep(Duration::from_secs(30)).await;
            });
        }
    });
    let good = Mock::new(1);
    let base_good = serve(&good).await;
    let mut bad = embed_channel(1, 1, &format!("http://{addr}"), "m");
    bad.timeout_seconds = 20.0;
    bad.max_concurrency = 1;
    let pool = embed_pool(vec![bad, embed_channel(2, 2, &base_good, "m")]);
    let started = Instant::now();
    let out = pool.embed_documents(&texts(2)).await.unwrap();
    assert_in_order(&out, 2);
    assert!(
        started.elapsed() < Duration::from_secs(4),
        "{:?}",
        started.elapsed()
    );
}

#[tokio::test]
async fn group_excludes_channels_whose_batch_chars_cannot_hold_one_window() {
    let mock = Mock::new(1);
    let base = serve(&mock).await;
    let resolver = Arc::new(GroupResolver::default());
    let mut small = channel_cred("embed", 1, &base, "m");
    small.max_batch_chars = Some(100);
    let ok = channel_cred("embed", 2, &base, "m");
    let mut g = group("embed", vec![small.clone(), ok]);
    g.max_input_chars = Some(500);
    resolver
        .groups
        .lock()
        .unwrap()
        .insert("embed".into(), g.clone());
    let e = CredentialConfiguredEmbedder::new(resolver.clone(), embed_settings(), 4, None);
    e.reload().await.unwrap();
    assert_eq!(e.pool_size(), 1, "字符上限不足的渠道被排除");
    assert_eq!(e.channel_stats()[0].credential_id, 2);
    // 全部被排除：ServiceNotReady 并说明原因。
    g.channels = vec![small];
    resolver.groups.lock().unwrap().insert("embed".into(), g);
    let e = CredentialConfiguredEmbedder::new(resolver, embed_settings(), 4, None);
    match e.reload().await {
        Err(OceError::ServiceNotReady(m)) => {
            assert!(m.contains("max_batch_chars") && m.contains("c1"), "{m}")
        }
        other => panic!("{:?}", other.map(|_| ())),
    }
}

#[tokio::test]
async fn rerank_split_simulates_remote_top_n_truncation_on_raw_scores() {
    // 12 个候选：原始分数第 10 名（bnd10, 0.5004）与第 11 名（bnd09, 0.5002）取整后同为 0.500，
    // 路径上 bnd09 排在 bnd10 之前。单条模式下远端只返回前 10 名，bnd09 根本进不来；
    // 拆分后若不先按原始分数截断，bnd09 会按路径挤掉 bnd10。
    let candidates: Vec<SearchHit> = (0..12).map(|i| hit(&format!("bnd{i:02}"))).collect();
    let (m1, m2) = (Mock::new(1), Mock::new(1));
    let (base1, base2) = (serve(&m1).await, serve(&m2).await);
    let mut cfg = RerankerConfig::new(format!("{base1}/v1/rerank"), "k".into(), "m".into());
    cfg.top_n = 10;
    cfg.min_score = 0.0;
    cfg.cache_size = 0;
    let expected = OpenAIReranker::new(cfg, None)
        .unwrap()
        .rerank("q", candidates.clone())
        .await
        .unwrap();
    assert_eq!(expected.len(), 10);
    assert_eq!(expected[9].blob_name, "bnd10");
    for batch in [3, 4, 5, 11] {
        let mut channel = rerank_channel(1, 1, &base2, "m");
        channel.max_batch_size = Some(batch);
        let pool = rerank_pool(vec![channel], 10);
        let got = pool.rerank("q", candidates.clone()).await.unwrap();
        assert_eq!(got, expected, "批大小 {batch} 的拆分结果应与不拆分逐位一致");
    }
}

// ---------------------------------------------------------------------------
// 严格滑动窗口上游 + 检索预留
// ---------------------------------------------------------------------------

/// 按滑动窗口严格计数的上游：窗口内请求数达到上限就返回 429（模拟 fault-proxy）。
struct StrictUpstream {
    window: Duration,
    limit: usize,
    seen: Mutex<std::collections::VecDeque<Instant>>,
    ok: AtomicUsize,
    limited: AtomicUsize,
}

async fn strict_handler(
    State(up): State<Arc<StrictUpstream>>,
    Json(body): Json<Value>,
) -> axum::response::Response {
    {
        let mut seen = up.seen.lock().unwrap();
        let now = Instant::now();
        while seen
            .front()
            .is_some_and(|t| now.duration_since(*t) >= up.window)
        {
            seen.pop_front();
        }
        if seen.len() >= up.limit {
            up.limited.fetch_add(1, Ordering::SeqCst);
            return status_response(429, None);
        }
        seen.push_back(now);
    }
    up.ok.fetch_add(1, Ordering::SeqCst);
    let data: Vec<Value> = body["input"]
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
        .map(|(i, t)| {
            json!({"index": i, "embedding": [t.as_str().unwrap().chars().count() as f64, 1.0, 0.0, 0.0]})
        })
        .collect();
    Json(json!({"data": data, "usage": {"total_tokens": 1}})).into_response()
}

#[tokio::test]
async fn full_load_indexing_never_trips_strict_upstream_and_queries_still_succeed() {
    let window = Duration::from_millis(400);
    let up = Arc::new(StrictUpstream {
        window,
        limit: 20,
        seen: Mutex::new(Default::default()),
        ok: AtomicUsize::new(0),
        limited: AtomicUsize::new(0),
    });
    let addr = spawn(
        Router::new()
            .route("/v1/embeddings", post(strict_handler))
            .with_state(up.clone()),
    )
    .await;
    let mut channel = embed_channel(1, 1, &format!("http://{addr}"), "m");
    channel.rpm = Some(20);
    let pool = Arc::new(embed_pool(vec![channel]).with_policy(PoolPolicy {
        rate_window: window,
        rate_window_slack: Duration::from_millis(100),
        retrieval_max_wait: Duration::from_millis(600),
        ..fast_policy()
    }));
    // 持续满负荷建索引：90 个单条批次，每个窗口最多放行 18 个（上限 20 的 90%）。
    let indexing = {
        let pool = pool.clone();
        tokio::spawn(async move { pool.embed_documents(&texts(90)).await })
    };
    // 建索引期间不停发检索：每个窗口至少有 2 个预留额度，查询应全部成功。
    let mut queries = 0;
    while !indexing.is_finished() {
        pool.embed_query(&format!("query {queries}"))
            .await
            .expect("满负荷建索引期间检索应成功");
        queries += 1;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let out = indexing.await.unwrap().unwrap();
    assert_in_order(&out, 90);
    assert!(queries >= 5, "应有足够多的检索发生在建索引期间: {queries}");
    assert_eq!(
        up.limited.load(Ordering::SeqCst),
        0,
        "上游一次 429 都不应收到"
    );
}

#[tokio::test]
async fn rerank_tpm_window_is_strict_and_reserves_nothing_for_retrieval_path() {
    // 重排只有检索路径：TPM 用满整个窗口，且任意窗口内估算 token 合计不超过上限。
    let mock = Mock::new(1);
    let base = serve(&mock).await;
    let mut channel = rerank_channel(1, 1, &base, "m");
    channel.tpm = Some(12);
    let pool = rerank_pool(vec![channel], 3).with_policy(PoolPolicy {
        rate_window: Duration::from_millis(300),
        retrieval_max_wait: Duration::from_millis(500),
        ..fast_policy()
    });
    let started = Instant::now();
    for i in 0..6 {
        let out = pool.rerank(&format!("q{i}"), hits(4)).await.unwrap();
        assert!(!out.is_empty());
    }
    assert_eq!(mock.calls(), 6);
    assert!(
        started.elapsed() >= Duration::from_millis(1200),
        "TPM 窗口应限速"
    );
}

#[tokio::test]
async fn rerank_unsplit_over_returned_results_match_single_credential() {
    // top_n=1，端点却返回两条：原单条路径取整后同分按路径选 a；池在未拆分时不能提前按原始分数截断。
    let raw = r#"{"results": [{"index": 0, "relevance_score": 0.5002}, {"index": 1, "relevance_score": 0.5004}]}"#;
    let (m1, m2) = (
        Mock::with_mode(1, Mode::Raw(raw)),
        Mock::with_mode(1, Mode::Raw(raw)),
    );
    let (base1, base2) = (serve(&m1).await, serve(&m2).await);
    let candidates = vec![hit("a"), hit("b")];
    let mut cfg = RerankerConfig::new(format!("{base1}/v1/rerank"), "k".into(), "m".into());
    cfg.top_n = 1;
    cfg.min_score = 0.0;
    cfg.cache_size = 0;
    let expected = OpenAIReranker::new(cfg, None)
        .unwrap()
        .rerank("q", candidates.clone())
        .await
        .unwrap();
    assert_eq!(expected[0].blob_name, "a");
    let pool = rerank_pool(vec![rerank_channel(1, 1, &base2, "m")], 1);
    assert_eq!(pool.rerank("q", candidates).await.unwrap(), expected);
}

#[tokio::test]
async fn rerank_split_with_remote_over_return_matches_single_credential() {
    // 远端忽略 top_n、返回全部文档：拆分时不能再模拟截断，否则与单条路径（取整后按路径选）不一致。
    let candidates: Vec<SearchHit> = (0..12).map(|i| hit(&format!("bnd{i:02}"))).collect();
    let (m1, m2) = (
        Mock::with_mode(1, Mode::AllDocs),
        Mock::with_mode(1, Mode::AllDocs),
    );
    let (base1, base2) = (serve(&m1).await, serve(&m2).await);
    let mut cfg = RerankerConfig::new(format!("{base1}/v1/rerank"), "k".into(), "m".into());
    cfg.top_n = 10;
    cfg.min_score = 0.0;
    cfg.cache_size = 0;
    let expected = OpenAIReranker::new(cfg, None)
        .unwrap()
        .rerank("q", candidates.clone())
        .await
        .unwrap();
    assert_eq!(expected[9].blob_name, "bnd09", "取整同分按路径选 bnd09");
    let mut channel = rerank_channel(1, 1, &base2, "m");
    channel.max_batch_size = Some(11);
    let pool = rerank_pool(vec![channel], 10);
    assert_eq!(pool.rerank("q", candidates).await.unwrap(), expected);
    assert_eq!(m2.calls(), 2, "确实拆成了两个请求");
}

#[tokio::test]
async fn retrieval_hung_primary_gets_a_share_of_budget_and_is_cooled_down() {
    // 主、备渠道超时相同（2 秒）：主渠道挂起时单次尝试只能用预算的一半（约 1 秒），
    // 备用渠道仍有时间完成；挂起的渠道按超时故障计数并进入冷却，而不是被外层整体超时静默取消。
    let (a, b) = (Mock::with_mode(1, Mode::Hang), Mock::new(1));
    let (base_a, base_b) = (serve(&a).await, serve(&b).await);
    let mut ca = embed_channel(1, 1, &base_a, "m");
    let mut cb = embed_channel(2, 2, &base_b, "m");
    ca.timeout_seconds = 2.0;
    cb.timeout_seconds = 2.0;
    let pool = embed_pool(vec![ca, cb]).with_policy(PoolPolicy {
        failure_cooldown_base: Duration::from_secs(30),
        failure_cooldown_max: Duration::from_secs(30),
        ..fast_policy()
    });
    let started = Instant::now();
    pool.embed_query("hello").await.unwrap();
    assert!(
        started.elapsed() < Duration::from_millis(1800),
        "{:?}",
        started.elapsed()
    );
    let stats = pool.channel_stats();
    assert_eq!(stats[0].failures, 1, "挂起算超时故障");
    assert!(stats[0].cooldown_seconds > 20.0, "主渠道应进入冷却");
    // 之后的检索直接走备用，不再被挂起的主渠道拖住。
    let again = Instant::now();
    pool.embed_query("another").await.unwrap();
    assert!(again.elapsed() < Duration::from_millis(500));
    assert_eq!(a.calls(), 1);
}

#[tokio::test]
async fn retrieval_share_ignores_channels_that_cannot_recover_before_deadline() {
    // 备用渠道 401 冷却（测试里 5 秒，远超本轮预算 2 秒）不能瓜分主渠道的时间份额：
    // 主渠道正常但要 1.2 秒才返回，必须拿满剩余预算，不被判超时、不被冷却。
    let a = Mock::with_mode(1200, Mode::Status(500, None));
    let b = Mock::with_mode(1, Mode::Status(401, None));
    let (base_a, base_b) = (serve(&a).await, serve(&b).await);
    let mut ca = embed_channel(1, 1, &base_a, "m");
    let mut cb = embed_channel(2, 2, &base_b, "m");
    ca.timeout_seconds = 2.0;
    cb.timeout_seconds = 2.0;
    let pool = embed_pool(vec![ca, cb]);
    // 预热：主渠道 500 -> 备用 401（进入长冷却），整次检索失败。
    assert!(pool.embed_query("warm").await.is_err());
    a.set_mode(Mode::Ok);
    tokio::time::sleep(Duration::from_millis(200)).await; // 主渠道的短冷却过去
    let started = Instant::now();
    pool.embed_query("real").await.unwrap();
    let elapsed = started.elapsed();
    assert!(
        elapsed >= Duration::from_millis(1100) && elapsed < Duration::from_millis(1900),
        "{elapsed:?}"
    );
    let stats = pool.channel_stats();
    assert_eq!(stats[0].failures, 1, "只有预热时那一次 500，没有被判超时");
    assert_eq!(stats[0].cooldown_seconds, 0.0, "主渠道不应被冷却");
}

/// 挂起的渠道在整轮检索预算内必须先于外层超时被记账并冷却：检索在预算内失败返回，下一次检索不再等它。
async fn hung_channel_case(primary_fails_first: bool) {
    let (a, b) = if primary_fails_first {
        (
            Mock::with_mode(1, Mode::Status(500, None)),
            Mock::with_mode(1, Mode::Hang),
        )
    } else {
        (Mock::with_mode(1, Mode::Hang), Mock::new(1))
    };
    let (base_a, base_b) = (serve(&a).await, serve(&b).await);
    let mut channels = vec![embed_channel(1, 1, &base_a, "m")];
    if primary_fails_first {
        channels.push(embed_channel(2, 2, &base_b, "m"));
    }
    for c in &mut channels {
        c.timeout_seconds = 1.0;
    }
    let pool = embed_pool(channels).with_policy(PoolPolicy {
        failure_cooldown_base: Duration::from_secs(30),
        failure_cooldown_max: Duration::from_secs(30),
        ..fast_policy()
    });
    let started = Instant::now();
    assert!(pool.embed_query("hello").await.is_err());
    assert!(
        started.elapsed() < Duration::from_millis(1400),
        "应在预算内失败返回: {:?}",
        started.elapsed()
    );
    // 挂起的那个渠道（单渠道时是唯一渠道，否则是最后一个渠道）已按超时故障记账并进入冷却。
    let stats = pool.channel_stats();
    let hung = stats.last().unwrap();
    assert!(hung.failures >= 1, "{hung:?}");
    assert!(hung.cooldown_seconds > 20.0, "{hung:?}");
    // 下一次检索不再等它：全部在冷却，快速失败。
    let again = Instant::now();
    assert!(pool.embed_query("again").await.is_err());
    assert!(
        again.elapsed() < Duration::from_millis(300),
        "{:?}",
        again.elapsed()
    );
    let hung_calls = if primary_fails_first {
        b.calls()
    } else {
        a.calls()
    };
    assert_eq!(hung_calls, 1, "挂起的渠道不应再被选中");
}

#[tokio::test]
async fn retrieval_single_hung_channel_is_cooled_down_within_budget() {
    hung_channel_case(false).await;
}

#[tokio::test]
async fn retrieval_last_hung_channel_is_cooled_down_within_budget() {
    hung_channel_case(true).await;
}

// ---------------------------------------------------------------------------
// 渠道观测（/admin/model-groups/runtime 新增字段）
// ---------------------------------------------------------------------------

fn observed_channel(
    base: &str,
    max_batch_size: usize,
    max_batch_chars: usize,
    max_concurrency: usize,
) -> EmbedChannelConfig {
    EmbedChannelConfig {
        max_batch_size,
        max_batch_chars,
        max_concurrency,
        ..embed_channel(1, 1, base, "m")
    }
}

fn bucket(buckets: &[HistogramBucket], le: u64) -> u64 {
    buckets
        .iter()
        .find(|b| b.le == Some(le))
        .map_or(0, |b| b.count)
}

fn ends(full_items: u64, full_chars: u64, queue_drained: u64, retry_split: u64) -> BatchEndCounts {
    BatchEndCounts {
        full_items,
        full_chars,
        queue_drained,
        retry_split,
    }
}

#[tokio::test]
async fn runtime_reports_limits_batch_sizes_latency_and_in_flight() {
    let a = Mock::new(20);
    let base = serve(&a).await;
    let pool = embed_pool(vec![observed_channel(&base, 5, 1000, 1)]);
    pool.embed_documents(&texts(12)).await.unwrap();
    let report = &pool.channel_runtime()[0];
    let (s, o) = (&report.stats, &report.observation);
    assert_eq!((s.requests, s.successes), (3, 3));
    assert_eq!(
        (o.max_concurrency, o.max_batch_size, o.max_batch_chars),
        (Some(1), Some(5), Some(1000))
    );
    // 12 条、每请求最多 5 条：5 + 5 + 2，前两个满条数、最后一个取完队列。
    assert_eq!(*a.batch_sizes.lock().unwrap(), vec![5, 5, 2]);
    assert_eq!(o.batch_items_sum, 12);
    assert_eq!(bucket(&o.batch_items_buckets, 8), 2);
    assert_eq!(bucket(&o.batch_items_buckets, 2), 1);
    assert_eq!(o.batch_chars_sum, (1..=12).sum::<u64>());
    assert_eq!(o.batch_end, ends(2, 0, 1, 0));
    // 成功耗时：mock 每个请求至少 20ms。
    let samples: u64 = o.latency_ms_buckets.iter().map(|b| b.count).sum();
    assert_eq!(samples, 3);
    assert!(o.latency_ms_sum >= 60, "{}", o.latency_ms_sum);
    let p50 = o.latency_ms_p50.unwrap();
    assert!(p50 >= 10.0 && o.latency_ms_p95.unwrap() >= p50, "{p50}");
    // 并发上限 1、串行三个请求：在途积分 ≥ 3×20ms，且在途只有 0/1，积分 = 繁忙时长 = 占满时长。
    assert!(
        o.in_flight_integral_ms >= 60.0,
        "{}",
        o.in_flight_integral_ms
    );
    assert!((o.in_flight_integral_ms - o.busy_ms).abs() < 1e-6);
    assert!((o.saturated_ms - o.busy_ms).abs() < 1e-6);
    assert_eq!(o.peak_in_flight, 1);
    assert!(o.avg_in_flight > 0.0 && o.avg_in_flight <= 1.0 + 1e-9);
    assert!(o.busy_ratio > 0.0 && o.busy_ratio <= 1.0 + 1e-9);
    assert!(o.observed_ms >= o.busy_ms);
    assert_eq!(o.traffic.index_content.requests, 3);
    assert_eq!(o.traffic.index_content.tokens, s.tokens);
    assert_eq!(
        (o.traffic.index_path.requests, o.traffic.query.requests),
        (0, 0)
    );
}

#[tokio::test]
async fn runtime_counts_batches_ended_by_char_budget() {
    let a = Mock::new(1);
    let base = serve(&a).await;
    let pool = embed_pool(vec![observed_channel(&base, 25, 200, 1)]);
    let docs: Vec<String> = (0..5).map(|i| format!("{i}{}", "x".repeat(89))).collect();
    pool.embed_documents(&docs).await.unwrap();
    let o = &pool.channel_runtime()[0].observation;
    // 每条 90 字符、单请求字符上限 200：2 + 2 + 1，前两个因字符上限结束。
    assert_eq!(*a.batch_sizes.lock().unwrap(), vec![2, 2, 1]);
    assert_eq!(o.batch_end, ends(0, 2, 1, 0));
    assert_eq!(o.batch_chars_sum, 450);
}

#[tokio::test]
async fn runtime_counts_retried_batches_and_only_successful_latency() {
    let a = Mock::failing_first(1, 1, 500);
    let base = serve(&a).await;
    let pool = embed_pool(vec![observed_channel(&base, 5, 1000, 1)]);
    pool.embed_documents(&texts(5)).await.unwrap();
    let report = &pool.channel_runtime()[0];
    let (s, o) = (&report.stats, &report.observation);
    assert_eq!((s.requests, s.successes, s.failures), (2, 1, 1));
    // 第一次取完队列（5 条）后 500 失败，整批放回重发，记为失败重拆；只有成功的那次计入耗时。
    assert_eq!(o.batch_end, ends(0, 0, 1, 1));
    assert_eq!(o.batch_items_sum, 10);
    let samples: u64 = o.latency_ms_buckets.iter().map(|b| b.count).sum();
    assert_eq!(samples, 1);
    assert_eq!(o.traffic.index_content.requests, 2);
}

#[tokio::test]
async fn runtime_splits_requests_and_tokens_by_traffic() {
    let a = Mock::new(1);
    let base = serve(&a).await;
    let pool = embed_pool(vec![observed_channel(&base, 25, 1000, 4)]);
    pool.embed_documents(&texts(3)).await.unwrap();
    with_embed_traffic(EmbedTraffic::IndexPath, pool.embed_documents(&texts(2)))
        .await
        .unwrap();
    pool.embed_query("where is main").await.unwrap();
    let report = &pool.channel_runtime()[0];
    let t = &report.observation.traffic;
    assert_eq!(
        (
            t.index_content.requests,
            t.index_path.requests,
            t.query.requests
        ),
        (1, 1, 1)
    );
    assert!(t.index_content.tokens > 0 && t.index_path.tokens > 0 && t.query.tokens > 0);
    assert_eq!(
        t.index_content.tokens + t.index_path.tokens + t.query.tokens,
        report.stats.tokens
    );
    assert_eq!(report.stats.requests, 3);
}

#[tokio::test]
async fn rerank_runtime_reports_query_traffic_without_char_budget() {
    let m = Mock::new(1);
    let base = serve(&m).await;
    let mut channel = rerank_channel(1, 1, &base, "m");
    channel.max_batch_size = Some(4);
    let pool = rerank_pool(vec![channel], 5);
    pool.rerank("query", hits(10)).await.unwrap();
    let report = &pool.channel_runtime()[0];
    let o = &report.observation;
    assert_eq!(
        (o.max_concurrency, o.max_batch_size, o.max_batch_chars),
        (None, Some(4), None)
    );
    // 10 篇、每请求最多 4 篇：4 + 4 + 2。
    assert_eq!(report.stats.requests, 3);
    assert_eq!(o.traffic.query.requests, 3);
    assert_eq!(o.batch_end, ends(2, 0, 1, 0));
    assert_eq!((o.batch_items_sum, o.batch_chars_sum), (10, 0));
}

// ---------------------------------------------------------------------------
// 连接预热（OCE_MODEL_WARMUP）
// ---------------------------------------------------------------------------

#[tokio::test]
async fn warm_up_hits_query_primary_and_stays_out_of_business_stats() {
    // 建索引首选 A、检索首选 B：预热只探检索路径首选层（B），用 B 的密钥。
    let (a, b) = (Mock::with_mode(1, Mode::Status(500, None)), Mock::new(1));
    let (base_a, base_b) = (serve(&a).await, serve(&b).await);
    let mut ca = embed_channel(1, 1, &base_a, "m");
    let mut cb = embed_channel(2, 2, &base_b, "m");
    ca.query_priority = Some(2);
    cb.query_priority = Some(1);
    let pool = embed_pool(vec![ca, cb]);
    let targets = pool.warm_targets();
    assert_eq!(targets.len(), 1, "{targets:?}");
    assert_eq!(targets[0].url(), format!("{base_b}/v1/models"));
    let outcomes = warm_up(targets).await;
    assert_eq!(outcomes[0].status, Some(200), "{outcomes:?}");
    assert_eq!((a.warm_calls(), b.warm_calls()), (0, 1));
    assert_eq!(b.warm_auth.lock().unwrap()[0], "Bearer key-2");
    // 不是业务请求：上游没收到嵌入请求，渠道请求数 / 失败 / 冷却 / 查询流量都不变。
    assert_eq!(a.calls() + b.calls(), 0);
    for report in pool.channel_runtime() {
        assert_eq!(report.stats.requests, 0, "{report:?}");
        assert_eq!(report.stats.failures, 0);
        assert_eq!(report.stats.cooldown_seconds, 0.0);
        assert_eq!(report.observation.traffic.query.requests, 0);
        assert_eq!(report.observation.peak_in_flight, 0);
    }
    // 预热之后查询照常走 B。
    pool.embed_query("hello").await.unwrap();
    assert_eq!((a.calls(), b.calls()), (0, 1));
}

#[tokio::test]
async fn configured_wrappers_warm_their_first_tier_and_build_delegates() {
    let (a, b, c) = (Mock::new(1), Mock::new(1), Mock::new(1));
    let (base_a, base_b, base_c) = (serve(&a).await, serve(&b).await, serve(&c).await);
    let resolver = Arc::new(GroupResolver::default());
    // 嵌入：单渠道分组（检索首选 = 唯一渠道 A）。
    resolver.groups.lock().unwrap().insert(
        "embed".into(),
        group("embed", vec![channel_cred("embed", 1, &base_a, "m")]),
    );
    // 重排：priority 2（B）与 3（C）两层，预热只探首层 B。
    let mut g = group(
        "rerank",
        vec![
            channel_cred("rerank", 2, &base_b, "r"),
            channel_cred("rerank", 3, &base_c, "r"),
        ],
    );
    g.dimensions = None;
    resolver.groups.lock().unwrap().insert("rerank".into(), g);
    let e = CredentialConfiguredEmbedder::new(resolver.clone(), embed_settings(), 4, None);
    let r = CredentialConfiguredReranker::new(
        resolver.clone(),
        RerankSettings {
            enabled: true,
            ..RerankSettings::default()
        },
        None,
        None,
    );
    // 委托尚未构造：预热顺带完成凭据解析与构造（之后统计接口能看到渠道）。
    assert!(e.channel_stats().is_empty() && r.channel_stats().is_empty());
    let mut targets = e.warm_targets().await;
    targets.extend(r.warm_targets().await);
    assert_eq!(targets.len(), 2, "{targets:?}");
    assert_eq!(e.channel_stats().len(), 1);
    assert_eq!(r.channel_stats().len(), 2);
    warm_up(targets).await;
    assert_eq!((a.warm_calls(), b.warm_calls(), c.warm_calls()), (1, 1, 0));
    assert_eq!(a.calls() + b.calls() + c.calls(), 0);
    assert!(
        e.channel_stats()
            .iter()
            .chain(r.channel_stats().iter())
            .all(|s| s.requests == 0 && s.failures == 0)
    );
    // 单条凭据模式：探该凭据的端点；没有凭据（构造失败）时返回空而不是报错。
    let single = Arc::new(GroupResolver::default());
    single.singles.lock().unwrap().insert(
        "embed".into(),
        channel_cred("embed", 5, &base_c, "single-model"),
    );
    let e = CredentialConfiguredEmbedder::new(single, embed_settings(), 4, None);
    let targets = e.warm_targets().await;
    assert_eq!(targets.len(), 1);
    assert_eq!(targets[0].url(), format!("{base_c}/v1/models"));
    let empty = CredentialConfiguredEmbedder::new(
        Arc::new(GroupResolver::default()),
        embed_settings(),
        4,
        None,
    );
    assert!(empty.warm_targets().await.is_empty());
}

// ---------------------------------------------------------------------------
// 查询嵌入对冲（EMBED_QUERY_HEDGE_MS）
// ---------------------------------------------------------------------------

/// 主渠道 A（检索优先）与备用渠道 B；向量第 3 维是各自的标记（A = 1、B = 2），能看出结果来自哪一方。
async fn hedge_pair(
    a_ms: u64,
    b_ms: u64,
    hedge_ms: Option<u64>,
) -> (Arc<Mock>, Arc<Mock>, ChannelPoolEmbedder) {
    let (a, b) = (Mock::tagged(a_ms, 1), Mock::tagged(b_ms, 2));
    let (base_a, base_b) = (serve(&a).await, serve(&b).await);
    let pool = embed_pool(vec![
        embed_channel(1, 1, &base_a, "m"),
        embed_channel(2, 2, &base_b, "m"),
    ])
    .with_query_hedge(hedge_ms.map(Duration::from_millis));
    (a, b, pool)
}

fn hedge_counts(pool: &ChannelPoolEmbedder) -> Vec<HedgeCounts> {
    pool.channel_runtime()
        .into_iter()
        .map(|r| r.observation.hedge)
        .collect()
}

fn no_hedge(pool: &ChannelPoolEmbedder) -> bool {
    hedge_counts(pool)
        .iter()
        .all(|h| *h == HedgeCounts::default())
}

#[tokio::test]
async fn hedge_off_keeps_waiting_for_the_slow_primary() {
    // 未设置与显式 0 都是关闭：慢主渠道照样等满，不向备用渠道发请求，对冲计数全为 0。
    for hedge in [None, Some(0)] {
        let (a, b, pool) = hedge_pair(400, 1, hedge).await;
        let started = Instant::now();
        let v = pool.embed_query("hello").await.unwrap();
        assert!(started.elapsed() >= Duration::from_millis(380));
        assert_eq!(v[2], 1.0, "结果来自主渠道");
        assert_eq!((a.calls(), b.calls()), (1, 0));
        assert!(no_hedge(&pool));
    }
}

#[tokio::test]
async fn hedge_sends_backup_after_threshold_and_cancels_the_loser() {
    let (a, b, pool) = hedge_pair(1500, 20, Some(100)).await;
    let started = Instant::now();
    let v = pool.embed_query("hello").await.unwrap();
    let elapsed = started.elapsed();
    assert!(
        elapsed >= Duration::from_millis(100) && elapsed < Duration::from_millis(900),
        "{elapsed:?}"
    );
    assert_eq!(v[2], 2.0, "备用渠道先返回，结果来自它");
    assert_eq!((a.calls(), b.calls()), (1, 1));
    let h = hedge_counts(&pool);
    assert_eq!(
        h[0],
        HedgeCounts {
            triggered: 1,
            ..Default::default()
        }
    );
    assert_eq!(
        h[1],
        HedgeCounts {
            sent: 1,
            won: 1,
            ..Default::default()
        }
    );
    // 被取消的主请求：计一次请求，但不记成功、不记失败、不冷却，名额已释放。
    let stats = pool.channel_stats();
    assert_eq!(
        (stats[0].requests, stats[0].successes, stats[0].failures),
        (1, 0, 0)
    );
    assert_eq!(stats[0].cooldown_seconds, 0.0);
    assert_eq!(stats[0].in_flight, 0);
    assert_eq!((stats[1].requests, stats[1].successes), (1, 1));
    // 结果进了查询缓存：同一问题不再发请求。
    pool.embed_query("hello").await.unwrap();
    assert_eq!((a.calls(), b.calls()), (1, 1));
}

#[tokio::test]
async fn hedge_is_not_sent_when_the_primary_answers_in_time() {
    let (a, b, pool) = hedge_pair(20, 1, Some(300)).await;
    for q in ["one", "two", "three"] {
        let v = pool.embed_query(q).await.unwrap();
        assert_eq!(v[2], 1.0);
    }
    assert_eq!((a.calls(), b.calls()), (3, 0));
    assert!(no_hedge(&pool));
}

#[tokio::test]
async fn hedge_error_is_never_the_winner() {
    // 对冲方立刻 500：不能当成胜出者，继续等主请求；对冲方的失败照常记账。
    let a = Mock::tagged(400, 1);
    let b = Mock::with_mode(1, Mode::Status(500, None));
    let (base_a, base_b) = (serve(&a).await, serve(&b).await);
    let pool = embed_pool(vec![
        embed_channel(1, 1, &base_a, "m"),
        embed_channel(2, 2, &base_b, "m"),
    ])
    .with_policy(PoolPolicy {
        failure_cooldown_base: Duration::from_secs(30),
        failure_cooldown_max: Duration::from_secs(30),
        ..fast_policy()
    })
    .with_query_hedge(Some(Duration::from_millis(50)));
    let v = pool.embed_query("hello").await.unwrap();
    assert_eq!(v[2], 1.0);
    assert_eq!((a.calls(), b.calls()), (1, 1));
    let h = hedge_counts(&pool);
    assert_eq!(
        h[0],
        HedgeCounts {
            triggered: 1,
            primary_won: 1,
            ..Default::default()
        }
    );
    assert_eq!(
        h[1],
        HedgeCounts {
            sent: 1,
            ..Default::default()
        }
    );
    let stats = pool.channel_stats();
    assert_eq!((stats[0].successes, stats[0].failures), (1, 0));
    assert_eq!(stats[1].failures, 1);
    assert!(stats[1].cooldown_seconds > 0.0);
}

#[tokio::test]
async fn hedge_failover_before_threshold_is_not_a_hedge() {
    // 主渠道在阈值之前就失败：走原有的故障切换，不算对冲。
    let a = Mock::with_mode(1, Mode::Status(500, None));
    let b = Mock::tagged(1, 2);
    let (base_a, base_b) = (serve(&a).await, serve(&b).await);
    let pool = embed_pool(vec![
        embed_channel(1, 1, &base_a, "m"),
        embed_channel(2, 2, &base_b, "m"),
    ])
    .with_query_hedge(Some(Duration::from_millis(200)));
    let v = pool.embed_query("hello").await.unwrap();
    assert_eq!(v[2], 2.0);
    assert_eq!((a.calls(), b.calls()), (1, 1));
    assert!(no_hedge(&pool));
}

#[tokio::test]
async fn hedge_sends_at_most_one_extra_request() {
    // 三个渠道：A、B 都慢，C 快。到点只对冲一次（发往检索次优的 B），不再发往 C。
    let (a, b, c) = (
        Mock::tagged(500, 1),
        Mock::tagged(800, 2),
        Mock::tagged(1, 3),
    );
    let (base_a, base_b, base_c) = (serve(&a).await, serve(&b).await, serve(&c).await);
    let pool = embed_pool(vec![
        embed_channel(1, 1, &base_a, "m"),
        embed_channel(2, 2, &base_b, "m"),
        embed_channel(3, 3, &base_c, "m"),
    ])
    .with_query_hedge(Some(Duration::from_millis(50)));
    let v = pool.embed_query("hello").await.unwrap();
    assert_eq!(v[2], 1.0, "主请求先返回");
    assert_eq!((a.calls(), b.calls(), c.calls()), (1, 1, 0));
    let h = hedge_counts(&pool);
    assert_eq!(
        (h[0].triggered, h[0].primary_won, h[1].sent, h[1].won),
        (1, 1, 1, 0)
    );
    assert_eq!(h[2], HedgeCounts::default());
}

#[tokio::test]
async fn hedge_respects_backup_admission() {
    // 备用渠道 B 的 RPM（1）已被建索引用掉：到点不可放行，不对冲（记 skipped），查询照常等主渠道 A。
    let a = Mock::tagged(300, 1);
    let b = Mock::tagged(1, 2);
    let (base_a, base_b) = (serve(&a).await, serve(&b).await);
    let mut cb = embed_channel(1, 1, &base_b, "m");
    cb.rpm = Some(1);
    cb.query_priority = Some(2);
    let mut ca = embed_channel(2, 2, &base_a, "m");
    ca.query_priority = Some(1);
    let pool = embed_pool(vec![cb, ca]).with_query_hedge(Some(Duration::from_millis(50)));
    pool.embed_documents(&texts(1)).await.unwrap();
    assert_eq!((a.calls(), b.calls()), (0, 1), "建索引走 B");
    let started = Instant::now();
    let v = pool.embed_query("hello").await.unwrap();
    assert!(started.elapsed() >= Duration::from_millis(280));
    assert_eq!(v[2], 1.0);
    assert_eq!((a.calls(), b.calls()), (1, 1), "B 没有收到对冲请求");
    // 渠道按 (priority, id) 排序：下标 0 = B，1 = A。
    let h = hedge_counts(&pool);
    assert_eq!(
        h[1],
        HedgeCounts {
            skipped: 1,
            ..Default::default()
        }
    );
    assert_eq!(h[0], HedgeCounts::default());
}

#[tokio::test]
async fn indexing_and_rerank_never_hedge() {
    let (a, b, pool) = hedge_pair(300, 1, Some(50)).await;
    pool.embed_documents(&texts(1)).await.unwrap();
    assert_eq!((a.calls(), b.calls()), (1, 0));
    assert!(no_hedge(&pool));
    let (ra, rb) = (Mock::new(300), Mock::new(1));
    let (base_ra, base_rb) = (serve(&ra).await, serve(&rb).await);
    let pool = rerank_pool(
        vec![
            rerank_channel(1, 1, &base_ra, "r"),
            rerank_channel(2, 2, &base_rb, "r"),
        ],
        3,
    );
    pool.rerank("q", hits(4)).await.unwrap();
    assert_eq!((ra.calls(), rb.calls()), (1, 0));
}

// ---------------------------------------------------------------------------
// 检索路径快速失败（查询错误体短上限、整轮截止上限）
// ---------------------------------------------------------------------------

/// 每个连接都立刻回 503 头和一小段错误体，然后挂着不结束。
async fn stalling_error_body_server() -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let _ = socket.read(&mut buf).await;
                let _ = socket
                    .write_all(
                        b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 100000\r\n\r\npartial",
                    )
                    .await;
                tokio::time::sleep(Duration::from_secs(30)).await;
            });
        }
    });
    format!("http://{addr}")
}

#[tokio::test]
async fn query_path_reads_slow_error_body_briefly_indexing_keeps_one_second() {
    let base_bad = stalling_error_body_server().await;
    let good = Mock::tagged(1, 2);
    let base_good = serve(&good).await;
    let channels = || {
        let mut bad = embed_channel(1, 1, &base_bad, "m");
        let mut ok = embed_channel(2, 2, &base_good, "m");
        bad.timeout_seconds = 20.0;
        ok.timeout_seconds = 20.0;
        vec![bad, ok]
    };
    // 查询：拿到 503 头后错误体只等 100 毫秒，随即换渠道。
    let pool = embed_pool(channels());
    let started = Instant::now();
    let v = pool.embed_query("hello").await.unwrap();
    assert_eq!(v[2], 2.0);
    assert!(
        started.elapsed() < Duration::from_millis(600),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(pool.channel_stats()[0].failures, 1, "503 照常按故障记账");
    // 建索引：错误体仍按原来的 1 秒上限读取。
    let pool = embed_pool(channels());
    let started = Instant::now();
    pool.embed_documents(&texts(1)).await.unwrap();
    assert!(
        started.elapsed() >= Duration::from_millis(900),
        "{:?}",
        started.elapsed()
    );
}

#[tokio::test]
async fn query_deadline_caps_the_whole_round() {
    let hung_pair = || async {
        let (a, b) = (
            Mock::with_mode(1, Mode::Hang),
            Mock::with_mode(1, Mode::Hang),
        );
        let (base_a, base_b) = (serve(&a).await, serve(&b).await);
        let mut ca = embed_channel(1, 1, &base_a, "m");
        let mut cb = embed_channel(2, 2, &base_b, "m");
        ca.timeout_seconds = 1.0;
        cb.timeout_seconds = 1.0;
        (a, b, embed_pool(vec![ca, cb]))
    };
    // 不设上限（默认）：整轮预算 = 渠道最长超时 1 秒。
    let (_, _, pool) = hung_pair().await;
    let started = Instant::now();
    assert!(pool.embed_query("hello").await.is_err());
    assert!(started.elapsed() >= Duration::from_millis(900));
    // 上限 300 毫秒：两个渠道按剩余预算分份各试一次，约 300 毫秒内失败返回，都按超时故障记账。
    let (a, b, pool) = hung_pair().await;
    let pool = pool.with_query_deadline(Some(Duration::from_millis(300)));
    let started = Instant::now();
    assert!(pool.embed_query("hello").await.is_err());
    let elapsed = started.elapsed();
    assert!(
        elapsed >= Duration::from_millis(250) && elapsed < Duration::from_millis(800),
        "{elapsed:?}"
    );
    assert_eq!((a.calls(), b.calls()), (1, 1));
    assert!(pool.channel_stats().iter().all(|s| s.failures == 1));
    // 建索引不受影响（没有整轮截止）：主渠道恢复后照常完成。
    a.set_mode(Mode::Ok);
    b.set_mode(Mode::Ok);
    tokio::time::sleep(Duration::from_millis(450)).await; // 冷却（测试策略最长 400 毫秒）过去
    pool.embed_documents(&texts(2)).await.unwrap();
}

#[tokio::test]
async fn rerank_deadline_degrades_within_budget_in_both_modes() {
    let hang = Mock::with_mode(1, Mode::Hang);
    let base = serve(&hang).await;
    let settings = RerankSettings {
        enabled: true,
        deadline_ms: 200,
        ..RerankSettings::default()
    };
    // 分组模式：渠道超时 5 秒，整轮截止上限 200 毫秒。
    let grouped = Arc::new(GroupResolver::default());
    let mut g = group("rerank", vec![channel_cred("rerank", 1, &base, "r")]);
    g.dimensions = None;
    grouped.groups.lock().unwrap().insert("rerank".into(), g);
    // 单条凭据模式：单次请求超时取 min(5 秒, 200 毫秒)。
    let single = Arc::new(GroupResolver::default());
    single
        .singles
        .lock()
        .unwrap()
        .insert("rerank".into(), channel_cred("rerank", 2, &base, "r"));
    for resolver in [grouped, single] {
        let r = CredentialConfiguredReranker::new(resolver, settings.clone(), None, None);
        let started = Instant::now();
        let out = r.rerank_checked("q", hits(3)).await.unwrap();
        assert!(!out.scored, "到期降级为融合顺序");
        assert!(
            started.elapsed() < Duration::from_millis(800),
            "{:?}",
            started.elapsed()
        );
    }
}

// ---------------------------------------------------------------------------
// 对冲的精确计时（开启对冲但不触发时没有额外等待；被取消的一方不拖慢后续请求）
// ---------------------------------------------------------------------------

/// 线上拓扑：moark #1、#3（建索引 priority 100、检索 200，慢）与硅基流动 #6（建索引 200、检索 100，快）。
async fn production_like(
    hedge_ms: Option<u64>,
) -> (Arc<Mock>, Arc<Mock>, Arc<Mock>, ChannelPoolEmbedder) {
    let (m1, m3, sf) = (
        Mock::tagged(800, 1),
        Mock::tagged(800, 3),
        Mock::tagged(100, 6),
    );
    let (b1, b3, b6) = (serve(&m1).await, serve(&m3).await, serve(&sf).await);
    let mut c1 = embed_channel(1, 100, &b1, "m");
    let mut c3 = embed_channel(3, 100, &b3, "m");
    let mut c6 = embed_channel(6, 200, &b6, "m");
    c1.query_priority = Some(200);
    c3.query_priority = Some(200);
    c6.query_priority = Some(100);
    let pool = embed_pool(vec![c1, c3, c6]).with_query_hedge(hedge_ms.map(Duration::from_millis));
    (m1, m3, sf, pool)
}

#[tokio::test]
async fn hedge_enabled_but_not_triggered_adds_no_wait() {
    // 主渠道 100 毫秒返回、对冲阈值 250 毫秒：开对冲时单次耗时必须 ≈100 毫秒（远小于 250），与关闭时相同。
    for hedge in [None, Some(250)] {
        let (m1, m3, sf, pool) = production_like(hedge).await;
        for i in 0..8 {
            let started = Instant::now();
            let v = pool.embed_query(&format!("q{i}")).await.unwrap();
            let elapsed = started.elapsed();
            assert_eq!(v[2], 6.0, "结果来自硅基流动");
            assert!(
                elapsed >= Duration::from_millis(95) && elapsed < Duration::from_millis(200),
                "hedge={hedge:?} 第 {i} 次 {elapsed:?}"
            );
        }
        // 并发子问题（检索的拆分 / 改写会同时算几条查询向量）：每条同样 ≈100 毫秒。
        for round in 0..3 {
            let started = Instant::now();
            let texts: Vec<String> = (0..4).map(|i| format!("r{round}-{i}")).collect();
            let all = futures::future::join_all(texts.iter().map(|t| pool.embed_query(t))).await;
            let elapsed = started.elapsed();
            assert!(all.iter().all(|v| v.as_ref().unwrap()[2] == 6.0));
            assert!(
                elapsed < Duration::from_millis(200),
                "hedge={hedge:?} 第 {round} 轮并发 {elapsed:?}"
            );
        }
        assert_eq!((m1.calls(), m3.calls(), sf.calls()), (0, 0, 20));
        assert!(no_hedge(&pool));
    }
}

#[tokio::test]
async fn cancelled_hedge_does_not_slow_later_requests() {
    // 对冲方输掉被取消：之后的请求照常 ≈100 毫秒，被取消的一方名额已释放、没有失败与冷却。
    let (m1, m3, sf, pool) = production_like(Some(250)).await;
    sf.set_latency_ms(600);
    let started = Instant::now();
    let v = pool.embed_query("slow").await.unwrap();
    assert_eq!(v[2], 6.0, "主请求 600 毫秒先于 moark（250 + 800 毫秒）返回");
    let elapsed = started.elapsed();
    assert!(
        elapsed >= Duration::from_millis(590) && elapsed < Duration::from_millis(800),
        "{elapsed:?}"
    );
    assert_eq!(m1.calls() + m3.calls(), 1, "只对冲一次");
    sf.set_latency_ms(0);
    for i in 0..6 {
        let started = Instant::now();
        pool.embed_query(&format!("after{i}")).await.unwrap();
        let elapsed = started.elapsed();
        assert!(
            elapsed >= Duration::from_millis(95) && elapsed < Duration::from_millis(200),
            "第 {i} 次 {elapsed:?}"
        );
    }
    assert_eq!(m1.calls() + m3.calls(), 1, "之后的请求不再对冲");
    for s in pool.channel_stats() {
        assert_eq!((s.in_flight, s.failures), (0, 0), "{s:?}");
        assert_eq!(s.cooldown_seconds, 0.0, "{s:?}");
    }
    let h = hedge_counts(&pool);
    assert_eq!((h[2].triggered, h[2].primary_won), (1, 1));
    assert_eq!(h[0].sent + h[1].sent, 1);
}

#[tokio::test]
async fn cancelled_primary_releases_its_only_slot() {
    // 主渠道只允许 1 个在途：对冲方胜出、主请求被取消后，名额立刻释放，下一条查询仍走主渠道且不慢，
    // 不会因为名额被占而借用备用渠道。
    let (a, b) = (Mock::tagged(1000, 1), Mock::tagged(50, 2));
    let (base_a, base_b) = (serve(&a).await, serve(&b).await);
    let mut ca = embed_channel(1, 1, &base_a, "m");
    ca.max_concurrency = 1;
    let pool = embed_pool(vec![ca, embed_channel(2, 2, &base_b, "m")])
        .with_query_hedge(Some(Duration::from_millis(100)));
    let started = Instant::now();
    let v = pool.embed_query("slow").await.unwrap();
    assert_eq!(v[2], 2.0, "对冲方胜出");
    assert!(started.elapsed() < Duration::from_millis(400));
    assert_eq!(
        pool.channel_stats()[0].in_flight,
        0,
        "被取消的主请求已释放名额"
    );
    a.set_latency_ms(30);
    for i in 0..4 {
        let started = Instant::now();
        let v = pool.embed_query(&format!("next{i}")).await.unwrap();
        let elapsed = started.elapsed();
        assert_eq!(v[2], 1.0, "第 {i} 次仍走主渠道");
        assert!(
            elapsed < Duration::from_millis(200),
            "第 {i} 次 {elapsed:?}"
        );
    }
    assert_eq!((a.calls(), b.calls()), (5, 1));
}
