//! 本地 mock「令牌桶 TPM 服务」：模拟补充速率、突发容量，超限返回 429 且不带 `Retry-After`、
//! 响应体含 `TPM limit reached`（与硅基流动的实测行为一致）。比较无 controller / 固定速率 / 乐观启动。

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::post;
use axum::{Json, Router};
use serde_json::{Value, json};

use crate::embedder::{EmbedderConfig, OpenAIEmbedder};
use crate::http::RetryPolicy;
use crate::test_util::spawn;
use oce_core::ports::Embedder;

#[derive(Clone, Copy)]
enum UsageMode {
    Exact,
    Missing,
    Zero,
}

struct Bucket {
    tokens: f64,
    last: Instant,
}

struct TpmServer {
    rate_per_sec: f64,
    capacity: f64,
    /// 一个 token 对应多少字符（决定估算偏高还是偏低：`estimate_tokens` 约 3 字符/token）。
    chars_per_token: f64,
    usage: UsageMode,
    latency: Duration,
    bucket: Mutex<Bucket>,
    ok: AtomicUsize,
    limited: AtomicUsize,
    first_limited_at: Mutex<Option<Instant>>,
    served_tokens: AtomicU64,
}

async fn handler(
    State(server): State<Arc<TpmServer>>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let inputs = body["input"].as_array().unwrap();
    let chars: usize = inputs
        .iter()
        .map(|t| t.as_str().unwrap().chars().count())
        .sum();
    let need = (chars as f64 / server.chars_per_token).ceil();
    let admitted = {
        let mut bucket = server.bucket.lock().unwrap();
        let now = Instant::now();
        let elapsed = now.duration_since(bucket.last).as_secs_f64();
        bucket.last = now;
        bucket.tokens = (bucket.tokens + elapsed * server.rate_per_sec).min(server.capacity);
        if bucket.tokens >= need {
            bucket.tokens -= need;
            true
        } else {
            false
        }
    };
    if !admitted {
        server.limited.fetch_add(1, Ordering::SeqCst);
        server
            .first_limited_at
            .lock()
            .unwrap()
            .get_or_insert_with(Instant::now);
        return (
            StatusCode::TOO_MANY_REQUESTS,
            r#"{"message":"TPM limit reached"}"#,
        )
            .into_response();
    }
    tokio::time::sleep(server.latency).await;
    server.ok.fetch_add(1, Ordering::SeqCst);
    server
        .served_tokens
        .fetch_add(need as u64, Ordering::SeqCst);
    let data: Vec<Value> = inputs
        .iter()
        .enumerate()
        .map(|(i, _)| json!({"index": i, "embedding": [1.0, 0.0, 0.0, 0.0]}))
        .collect();
    let mut payload = json!({ "data": data });
    match server.usage {
        UsageMode::Exact => payload["usage"] = json!({"total_tokens": need as u64}),
        UsageMode::Zero => payload["usage"] = json!({"total_tokens": 0}),
        UsageMode::Missing => {}
    }
    Json(payload).into_response()
}

async fn start(
    rate_per_sec: f64,
    capacity: f64,
    chars_per_token: f64,
    usage: UsageMode,
) -> (Arc<TpmServer>, String) {
    let server = Arc::new(TpmServer {
        rate_per_sec,
        capacity,
        chars_per_token,
        usage,
        latency: Duration::from_millis(20),
        bucket: Mutex::new(Bucket {
            tokens: capacity,
            last: Instant::now(),
        }),
        ok: AtomicUsize::new(0),
        limited: AtomicUsize::new(0),
        first_limited_at: Mutex::new(None),
        served_tokens: AtomicU64::new(0),
    });
    let app = Router::new()
        .route("/v1/embeddings", post(handler))
        .with_state(server.clone());
    let addr = spawn(app).await;
    (server, format!("http://{addr}/v1/embeddings"))
}

fn config(endpoint: String, tpm: u64, burst: u64, optimistic: bool) -> EmbedderConfig {
    EmbedderConfig {
        endpoint,
        api_key: "k".into(),
        model: "m".into(),
        dimensions: 4,
        max_batch_size: 1,
        max_batch_chars: 100_000,
        max_input_chars: 100_000,
        input_overlap_chars: 0,
        max_concurrency: 4,
        timeout_seconds: 5.0,
        proxy: None,
        query_instruction: String::new(),
        query_input_type: String::new(),
        document_input_type: String::new(),
        credential_id: 0,
        tpm_limit: tpm,
        tpm_burst_tokens: burst,
        tpm_optimistic_start: optimistic,
    }
}

/// 429 预算足够大、退避很短：测的是 429 次数与完成时间，不是重试预算耗尽。
fn patient() -> RetryPolicy {
    RetryPolicy {
        max_retries: 2,
        base_delay: Duration::from_millis(5),
        max_delay: Duration::from_millis(100),
        rate_limit_retries: 200,
        rate_limit_base_delay: Duration::from_millis(20),
    }
}

/// 120 批、每批 3000 字符（估算约 1001 token，mock 实际 1000）。
fn workload() -> Vec<String> {
    (0..120).map(|_| "a".repeat(3000)).collect()
}

struct Outcome {
    limited: usize,
    ok: usize,
    elapsed: Duration,
    calibration: f64,
    congestion_events: u64,
}

async fn run(
    server: &Arc<TpmServer>,
    cfg: EmbedderConfig,
    texts: Vec<String>,
) -> (Outcome, OpenAIEmbedder) {
    let embedder = OpenAIEmbedder::new(cfg, None)
        .unwrap()
        .with_document_retry_policy(patient());
    let started = Instant::now();
    let vectors = embedder.embed_documents(&texts).await.unwrap();
    let elapsed = started.elapsed();
    assert_eq!(vectors.len(), texts.len());
    let stats = embedder.throttle_stats();
    (
        Outcome {
            limited: server.limited.load(Ordering::SeqCst),
            ok: server.ok.load(Ordering::SeqCst),
            elapsed,
            calibration: stats.map_or(1.0, |s| s.calibration),
            congestion_events: stats.map_or(0, |s| s.congestion_events),
        },
        embedder,
    )
}

/// 服务端：稳态 30k token/s、突发 60k；总量 60k token，桶满启动。
/// 无 controller：4 并发每批 1000 token、每 20ms 一轮 → 200k token/s ≫ 30k，必然大量 429。
#[tokio::test]
async fn controller_cuts_429s_without_slowing_completion() {
    // 无 controller
    let (server, url) = start(30_000.0, 40_000.0, 3.0, UsageMode::Exact).await;
    let (none, _) = run(&server, config(url, 0, 0, false), workload()).await;

    // 固定速率：稳态 = 服务端速率，突发保守地只给 10k
    let (server, url) = start(30_000.0, 40_000.0, 3.0, UsageMode::Exact).await;
    let (fixed, _) = run(&server, config(url, 30_000 * 60, 10_000, false), workload()).await;

    // 乐观启动：首次 429 前不限速，利用服务端的初始突发
    let (server, url) = start(30_000.0, 40_000.0, 3.0, UsageMode::Exact).await;
    let (optimistic, _) = run(&server, config(url, 30_000 * 60, 10_000, true), workload()).await;

    eprintln!(
        "[mock TPM] 无 controller: 429={} 成功={} 耗时={:?}",
        none.limited, none.ok, none.elapsed
    );
    eprintln!(
        "[mock TPM] 固定速率:      429={} 成功={} 耗时={:?} 拥塞事件={}",
        fixed.limited, fixed.ok, fixed.elapsed, fixed.congestion_events
    );
    eprintln!(
        "[mock TPM] 乐观启动:      429={} 成功={} 耗时={:?} 拥塞事件={}",
        optimistic.limited, optimistic.ok, optimistic.elapsed, optimistic.congestion_events
    );
    assert_eq!(none.ok, 120);
    assert_eq!(fixed.ok, 120);
    assert_eq!(optimistic.ok, 120);
    assert!(
        none.limited >= 20,
        "无 controller 应该大量 429: {}",
        none.limited
    );
    // 429 减少 >= 80%
    assert!(
        fixed.limited * 5 <= none.limited,
        "固定速率 429 {} vs 无 controller {}",
        fixed.limited,
        none.limited
    );
    // 乐观启动只允许少量发现型 429（首次 429 后即切稳态）。
    assert!(
        optimistic.limited * 5 <= none.limited.max(5),
        "{}",
        optimistic.limited
    );
    // 总耗时：固定速率的理论下限 (120k-10k)/30k ≈ 3.7s，给约 2 倍余量。
    assert!(
        fixed.elapsed < Duration::from_secs(8),
        "{:?}",
        fixed.elapsed
    );
    // 乐观启动不应比固定速率慢（用服务端突发赢回启动段）。
    assert!(optimistic.elapsed <= fixed.elapsed + Duration::from_millis(500));
}

#[tokio::test]
async fn overestimate_is_calibrated_down() {
    // 实际 6 字符/token，估算按约 3 字符/token → 高估 2 倍。
    let (server, url) = start(30_000.0, 30_000.0, 6.0, UsageMode::Exact).await;
    let (outcome, _) = run(&server, config(url, 30_000 * 60, 5_000, false), workload()).await;
    assert!(
        outcome.calibration < 0.8,
        "校准系数 {}",
        outcome.calibration
    );
    assert_eq!(outcome.ok, 120);
}

#[tokio::test]
async fn underestimate_is_calibrated_up_and_still_succeeds() {
    // 实际 1.5 字符/token，估算低估 2 倍：先有少量 429，校准后稳定。
    let (server, url) = start(30_000.0, 30_000.0, 1.5, UsageMode::Exact).await;
    let (outcome, _) = run(&server, config(url, 30_000 * 60, 5_000, false), workload()).await;
    assert!(
        outcome.calibration > 1.3,
        "校准系数 {}",
        outcome.calibration
    );
    assert_eq!(outcome.ok, 120);
}

#[tokio::test]
async fn missing_or_zero_usage_keeps_conservative_estimate_and_vectors() {
    for mode in [UsageMode::Missing, UsageMode::Zero] {
        let (server, url) = start(30_000.0, 30_000.0, 3.0, mode).await;
        let (outcome, _) = run(
            &server,
            config(url, 30_000 * 60, 5_000, false),
            (0..10).map(|_| "a".repeat(3000)).collect(),
        )
        .await;
        assert_eq!(outcome.ok, 10);
        assert!((outcome.calibration - 1.0).abs() < 1e-9);
    }
}

#[tokio::test]
async fn every_retry_attempt_is_admitted_again() {
    // 服务端桶一开始是空的：前几次必 429，补充到位才成功；每次真实尝试都要经过准入。
    let (server, url) = start(2_000.0, 1_000.0, 3.0, UsageMode::Exact).await;
    server.bucket.lock().unwrap().tokens = 0.0;
    // 本地速率故意设得比服务端高，让第一次尝试必然撞上空桶。
    let embedder = OpenAIEmbedder::new(config(url, 120_000_000, 5_000, false), None)
        .unwrap()
        .with_document_retry_policy(patient());
    embedder.embed_documents(&["a".repeat(3000)]).await.unwrap();
    let stats = embedder.throttle_stats().unwrap();
    let limited = server.limited.load(Ordering::SeqCst);
    assert!(limited >= 1);
    assert_eq!(
        stats.admissions as usize,
        server.ok.load(Ordering::SeqCst) + limited
    );
    assert_eq!(stats.rate_limited_responses as usize, limited);
}

#[tokio::test]
async fn cancelling_a_waiting_call_returns_its_reservation() {
    let (server, url) = start(1_000_000.0, 1_000_000.0, 3.0, UsageMode::Exact).await;
    // 1200 tpm = 20 token/s、突发 1000：第一批吃光，第二批要等很久。
    let embedder = Arc::new(OpenAIEmbedder::new(config(url, 1_200, 1_000, false), None).unwrap());
    embedder.embed_documents(&["a".repeat(3000)]).await.unwrap();
    let waiting = {
        let embedder = embedder.clone();
        tokio::spawn(async move { embedder.embed_documents(&["a".repeat(3000)]).await })
    };
    tokio::time::sleep(Duration::from_millis(100)).await;
    waiting.abort();
    let _ = waiting.await;
    // 取消的调用没有发出请求；它的预留已归还，新的查询（只记账不等待）立刻可用。
    assert_eq!(server.ok.load(Ordering::SeqCst), 1);
    embedder.embed_query("hello").await.unwrap();
    assert_eq!(server.ok.load(Ordering::SeqCst), 2);
}
