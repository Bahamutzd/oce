use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, TimeZone, Utc};
use oce_config::MonitoringSettings;
use oce_core::metrics::*;
use oce_core::reports::*;
use oce_core::{OceError, OceResult};
use oce_db::DbPool;

use crate::*;

static SEQ: AtomicUsize = AtomicUsize::new(0);

/// 临时目录守卫：drop 时清理。
struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!(
            "oce-metrics-test-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

async fn sqlite_pool(dir: &TempDir) -> DbPool {
    let url = format!("sqlite+aiosqlite:///{}", dir.0.join("oce.db").display());
    oce_db::connect_and_migrate(&url, 2, 0).await.unwrap()
}

fn api(endpoint: &str, status: u16, latency: i64, ts: DateTime<Utc>) -> ApiCallRecord {
    ApiCallRecord {
        endpoint: endpoint.into(),
        method: "POST".into(),
        status_code: status,
        latency_ms: latency,
        error_type: (status >= 400).then(|| "boom".to_string()),
        ts,
    }
}

fn retrieval(
    hits: i32,
    total: i64,
    scope: Option<i32>,
    intent: &str,
    ts: DateTime<Utc>,
) -> RetrievalMetricRecord {
    RetrievalMetricRecord {
        source: "search".into(),
        hit_count: hits,
        scope_size: scope,
        total_ms: total,
        intent: Some(intent.into()),
        path_boosted: intent == "path",
        query_text: Some("q".into()),
        stages: vec![
            ("dense".into(), total / 2),
            ("rerank".into(), 10),
            ("bogus".into(), 99),
        ],
        ts,
    }
}

fn token(
    kind: &str,
    model: &str,
    cred: Option<i32>,
    prompt: i64,
    completion: i64,
    ts: DateTime<Utc>,
) -> TokenUsageRecord {
    TokenUsageRecord {
        kind: kind.into(),
        model: model.into(),
        prompt_tokens: prompt,
        completion_tokens: completion,
        total_tokens: prompt + completion,
        credential_id: cred,
        ts,
    }
}

fn sample(data: i64, free: i64, ts: DateTime<Utc>) -> ResourceSampleRecord {
    ResourceSampleRecord {
        disk_data_bytes: data,
        disk_free_bytes: free,
        disk_total_bytes: 1_000_000,
        mem_rss_bytes: 1000,
        mem_percent: 2.0,
        cpu_percent: 10.0,
        ts,
    }
}

/// 固定在整点附近，避免分桶测试在跨小时边界时抖动。
fn base_hour() -> DateTime<Utc> {
    let now = Utc::now();
    Utc.with_ymd_and_hms(
        chrono::Datelike::year(&now),
        chrono::Datelike::month(&now),
        chrono::Datelike::day(&now),
        chrono::Timelike::hour(&now),
        0,
        0,
    )
    .unwrap()
}

async fn seed(writer: &SqlMetricsWriter) {
    let h = base_hour() - ChronoDuration::hours(1);
    let t = |m: i64| h + ChronoDuration::minutes(m);
    // 上一小时 4 条：1 条 5xx、1 条 4xx；本小时 1 条
    writer
        .write_api_calls(&[
            api("/a", 200, 10, t(1)),
            api("/a", 200, 20, t(2)),
            api("/a", 500, 100, t(3)),
            api("/b", 404, 30, t(4)),
            api("/a", 200, 40, t(70)),
        ])
        .await
        .unwrap();
    writer
        .write_retrieval(&[
            retrieval(0, 100, Some(50), "semantic", t(1)),
            retrieval(3, 200, Some(500), "semantic", t(2)),
            retrieval(5, 300, None, "path", t(3)),
            retrieval(2, 400, Some(20000), "semantic", t(70)),
        ])
        .await
        .unwrap();
    writer
        .write_token_usage(&[
            token("embedding", "m1", Some(1), 100, 0, t(1)),
            token("embedding", "m1", Some(1), 50, 0, t(2)),
            token("llm", "m2", None, 10, 5, t(3)),
        ])
        .await
        .unwrap();
    writer
        .write_resource_samples(&[
            sample(1000, 900_000, t(0) - ChronoDuration::hours(5)),
            sample(3400, 800_000, t(1)),
        ])
        .await
        .unwrap();
}

#[tokio::test]
async fn writer_maps_stage_columns_and_ignores_unknown() {
    let dir = TempDir::new();
    let pool = sqlite_pool(&dir).await;
    let writer = SqlMetricsWriter::new(pool.clone());
    writer
        .write_retrieval(&[retrieval(1, 100, Some(1), "x", Utc::now())])
        .await
        .unwrap();
    let DbPool::Sqlite(p) = &pool else {
        unreachable!()
    };
    let row: (Option<i64>, Option<i64>, Option<i64>) =
        sqlx::query_as("SELECT dense_ms, rerank_ms, intent_ms FROM retrieval_metrics")
            .fetch_one(p)
            .await
            .unwrap();
    assert_eq!(row, (Some(50), Some(10), None));
    // 空批次也不能报错
    writer.write_api_calls(&[]).await.unwrap();
}

#[tokio::test]
async fn reports_over_empty_db_are_empty() {
    let dir = TempDir::new();
    let reader = SqlReportsReader::new(sqlite_pool(&dir).await);
    let stats = reader.stats(24).await.unwrap();
    assert_eq!(stats.api_calls.count, 0);
    assert!(stats.resource.is_none());
    assert_eq!(stats.retrieval.empty_rate, 0.0);
    assert!(
        reader
            .api_calls(24, "hour")
            .await
            .unwrap()
            .buckets
            .is_empty()
    );
    assert!(reader.retrieval(24, "day").await.unwrap().stages.is_empty());
    assert!(reader.slow_queries(24, 10).await.unwrap().is_empty());
    assert!(reader.empty_queries(24, 10).await.unwrap().is_empty());
    assert!(reader.tokens(24, "hour").await.unwrap().models.is_empty());
    let res = reader.resources(24, "hour").await.unwrap();
    assert_eq!((res.disk_total_bytes, res.disk_days_until_full), (0, None));
    assert_eq!(reader.index_inventory().await.unwrap().blob_total, 0);
    assert!(reader.api_calls(24, "week").await.is_err());
}

#[tokio::test]
async fn api_calls_report_buckets_and_error_rate() {
    let dir = TempDir::new();
    let pool = sqlite_pool(&dir).await;
    seed(&SqlMetricsWriter::new(pool.clone())).await;
    let reader = SqlReportsReader::new(pool);

    let report = reader.api_calls(24, "hour").await.unwrap();
    assert_eq!(report.buckets.len(), 2);
    let first = &report.buckets[0];
    assert_eq!(
        (first.count, first.error_count, first.max_latency_ms),
        (4, 1, 100)
    );
    assert_eq!(first.avg_latency_ms, 40.0);
    assert_eq!(first.p95_latency_ms, 100);
    assert_eq!(report.buckets[1].count, 1);
    assert!(reader.api_calls(24, "day").await.unwrap().buckets.len() <= 2);

    let a = &report.endpoints[0];
    assert_eq!((a.endpoint.as_str(), a.count, a.error_count), ("/a", 4, 1));
    assert_eq!(a.error_rate, 0.25);
    // 4xx 与 5xx 都进错误明细，但只有 5xx 计入 error_count
    assert_eq!(report.errors.len(), 2);

    let stats = reader.stats(24).await.unwrap();
    assert_eq!(stats.api_calls.count, 5);
    assert_eq!(stats.api_calls.error_count, 1);
    assert_eq!(stats.api_calls.p50_latency_ms, 30);
    assert_eq!(stats.api_calls.p95_latency_ms, 100);
    assert_eq!(stats.retrieval.count, 4);
    assert_eq!(stats.retrieval.empty_count, 1);
    assert_eq!(stats.retrieval.empty_rate, 0.25);
    assert_eq!(stats.tokens_total, 165);
    assert_eq!(stats.resource.unwrap().disk_data_bytes, 3400);
}

#[tokio::test]
async fn retrieval_report_stages_intents_scopes() {
    let dir = TempDir::new();
    let pool = sqlite_pool(&dir).await;
    seed(&SqlMetricsWriter::new(pool.clone())).await;
    let reader = SqlReportsReader::new(pool);

    let report = reader.retrieval(24, "hour").await.unwrap();
    assert_eq!(report.buckets.len(), 2);
    assert_eq!(report.buckets[0].count, 3);
    assert_eq!(report.buckets[0].empty_count, 1);
    assert_eq!(report.buckets[0].empty_rate, 0.3333);
    assert_eq!(report.buckets[0].p95_total_ms, 300);

    let names: Vec<&str> = report.stages.iter().map(|s| s.stage.as_str()).collect();
    assert_eq!(names, ["dense", "rerank"]);
    assert_eq!(report.stages[0].count, 4);
    assert_eq!(report.stages[0].max_ms, 200);

    assert_eq!(report.intents[0].intent.as_deref(), Some("semantic"));
    assert_eq!(report.intents[0].count, 3);
    assert_eq!(report.intents[1].path_boosted_count, 1);

    let labels: Vec<&str> = report.scopes.iter().map(|s| s.label.as_str()).collect();
    assert_eq!(labels, ["1-100", "101-1000", ">10000", "unknown"]);

    let slow = reader.slow_queries(24, 2).await.unwrap();
    assert_eq!(
        slow.iter().map(|q| q.total_ms).collect::<Vec<_>>(),
        [400, 300]
    );
    let empty = reader.empty_queries(24, 10).await.unwrap();
    assert_eq!(empty.len(), 1);
    assert_eq!(empty[0].hit_count, 0);
}

#[tokio::test]
async fn tokens_and_resources_reports() {
    let dir = TempDir::new();
    let pool = sqlite_pool(&dir).await;
    seed(&SqlMetricsWriter::new(pool.clone())).await;
    let reader = SqlReportsReader::new(pool);

    let report = reader.tokens(24, "hour").await.unwrap();
    assert_eq!(report.tokens_total, 165);
    assert_eq!(report.buckets.len(), 2);
    assert_eq!(report.models[0].model, "m1");
    assert_eq!(
        (report.models[0].calls, report.models[0].total_tokens),
        (2, 150)
    );
    assert_eq!(report.models[0].avg_tokens_per_call, 75.0);
    assert_eq!(report.credentials[0].credential_id, Some(1));
    assert_eq!(report.credentials[1].credential_id, None);

    let res = reader.resources(24, "hour").await.unwrap();
    assert_eq!(res.disk_total_bytes, 1_000_000);
    assert_eq!(res.buckets.len(), 2);
    assert!(res.disk_growth_bytes_per_day > 0.0);
    let days = res.disk_days_until_full.unwrap();
    assert!(days > 0.0);
}

#[tokio::test]
async fn inventory_and_storage() {
    let dir = TempDir::new();
    let pool = sqlite_pool(&dir).await;
    let DbPool::Sqlite(p) = &pool else {
        unreachable!()
    };
    let now = Utc::now();
    let old = now - ChronoDuration::days(10);
    for (name, lang, status, retry) in [
        ("b1", Some("rust"), "done", 0),
        ("b2", Some("rust"), "pending", 2),
        ("b3", None, "done", 0),
    ] {
        sqlx::query("INSERT INTO blobs (blob_name, path, content_size, language, status, retry_count, last_seen, created_at) VALUES (?, 'p', 10, ?, ?, ?, ?, ?)")
            .bind(name).bind(lang).bind(status).bind(retry).bind(now).bind(now)
            .execute(p).await.unwrap();
    }
    for (hash, embedded) in [("h1", true), ("h2", false)] {
        sqlx::query("INSERT INTO chunks (content_hash, content, content_size, chunk_type, embedded, created_at) VALUES (?, 'c', 5, NULL, ?, ?)")
            .bind(hash).bind(embedded).bind(now)
            .execute(p).await.unwrap();
    }
    sqlx::query("INSERT INTO blob_chunks (blob_name, content_hash, start_line, end_line, chunk_index) VALUES ('b1','h1',1,2,0)")
        .execute(p).await.unwrap();
    sqlx::query(
        "INSERT INTO chains (chain_id, created_at, updated_at) VALUES ('c1', ?, ?), ('c2', ?, ?)",
    )
    .bind(old)
    .bind(old)
    .bind(now)
    .bind(now)
    .execute(p)
    .await
    .unwrap();
    sqlx::query("INSERT INTO blob_staging (blob_name, content, created_at) VALUES ('b2', 'x', ?)")
        .bind(now)
        .execute(p)
        .await
        .unwrap();

    let reader = SqlReportsReader::new(pool.clone());
    let inv = reader.index_inventory().await.unwrap();
    assert_eq!(
        (inv.blob_total, inv.blob_retrying, inv.blob_content_bytes),
        (3, 1, 30)
    );
    assert_eq!(inv.blob_by_language[0].key, "rust");
    assert_eq!(inv.blob_by_language[0].count, 2);
    assert!(inv.blob_by_language.iter().any(|c| c.key == "unknown"));
    assert_eq!(
        (
            inv.chunk_total,
            inv.chunk_pending_embed,
            inv.chunk_content_bytes
        ),
        (2, 1, 10)
    );
    assert_eq!(inv.chunk_by_type[0].key, "unknown");
    assert_eq!(
        (
            inv.blob_chunk_links,
            inv.chain_total,
            inv.chain_stale_7d,
            inv.chain_stale_30d
        ),
        (1, 2, 1, 0)
    );
    assert_eq!(inv.staging_rows, 1);

    let storage = reader.storage().await.unwrap();
    assert_eq!(storage.dialect, "sqlite");
    assert_eq!(storage.tables.len(), 12);
    let blobs = storage.tables.iter().find(|t| t.table == "blobs").unwrap();
    assert_eq!(blobs.rows, 3);
    assert!(blobs.approximate || blobs.bytes > 0);
}

// ---------------------------------------------------------------- sink

#[derive(Default)]
struct FakeWriter {
    api_batches: Mutex<Vec<usize>>,
    fail: bool,
}

#[async_trait]
impl MetricsWriter for FakeWriter {
    async fn write_api_calls(&self, records: &[ApiCallRecord]) -> OceResult<()> {
        if self.fail {
            return Err(OceError::infra("down"));
        }
        self.api_batches.lock().unwrap().push(records.len());
        Ok(())
    }
    async fn write_token_usage(&self, _: &[TokenUsageRecord]) -> OceResult<()> {
        Ok(())
    }
    async fn write_resource_samples(&self, _: &[ResourceSampleRecord]) -> OceResult<()> {
        Ok(())
    }
    async fn write_retrieval(&self, _: &[RetrievalMetricRecord]) -> OceResult<()> {
        Ok(())
    }
    async fn delete_before(&self, _: DateTime<Utc>) -> OceResult<u64> {
        Ok(0)
    }
}

fn settings(interval: f64, max: usize) -> MonitoringSettings {
    MonitoringSettings {
        flush_interval_seconds: interval,
        flush_max_buffer: max,
        ..Default::default()
    }
}

async fn wait_for(mut cond: impl FnMut() -> bool) {
    for _ in 0..200 {
        if cond() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("等待条件超时");
}

#[tokio::test]
async fn sink_buffers_until_shutdown_flush() {
    let writer = Arc::new(FakeWriter::default());
    let sink = MetricsSinkService::new(writer.clone(), &settings(3600.0, 100));
    sink.start();
    sink.record_api_call(api("/a", 200, 1, Utc::now()));
    sink.record_api_call(api("/a", 200, 1, Utc::now()));
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(writer.api_batches.lock().unwrap().is_empty());
    sink.shutdown().await;
    assert_eq!(*writer.api_batches.lock().unwrap(), vec![2]);
}

#[tokio::test]
async fn sink_flushes_immediately_when_buffer_full() {
    let writer = Arc::new(FakeWriter::default());
    let sink = MetricsSinkService::new(writer.clone(), &settings(3600.0, 3));
    sink.start();
    for _ in 0..3 {
        sink.record_api_call(api("/a", 200, 1, Utc::now()));
    }
    wait_for(|| !writer.api_batches.lock().unwrap().is_empty()).await;
    assert_eq!(*writer.api_batches.lock().unwrap(), vec![3]);
    sink.shutdown().await;
}

#[tokio::test]
async fn sink_flushes_on_interval() {
    let writer = Arc::new(FakeWriter::default());
    let sink = MetricsSinkService::new(writer.clone(), &settings(0.05, 100));
    sink.start();
    sink.record_api_call(api("/a", 200, 1, Utc::now()));
    wait_for(|| !writer.api_batches.lock().unwrap().is_empty()).await;
    sink.shutdown().await;
}

#[tokio::test]
async fn sink_swallows_writer_failures() {
    let writer = Arc::new(FakeWriter {
        fail: true,
        ..Default::default()
    });
    let sink = MetricsSinkService::new(writer.clone(), &settings(3600.0, 2));
    sink.start();
    for _ in 0..5 {
        sink.record_api_call(api("/a", 500, 1, Utc::now()));
    }
    sink.shutdown().await; // 不 panic、不报错即通过
    assert!(writer.api_batches.lock().unwrap().is_empty());
}

#[tokio::test]
async fn sink_persists_to_sqlite_end_to_end() {
    let dir = TempDir::new();
    let pool = sqlite_pool(&dir).await;
    let sink = MetricsSinkService::new(
        Arc::new(SqlMetricsWriter::new(pool.clone())),
        &settings(3600.0, 100),
    );
    sink.start();
    sink.record_api_call(api("/a", 200, 5, Utc::now()));
    sink.record_retrieval(retrieval(0, 9, None, "x", Utc::now()));
    sink.shutdown().await;
    let reader = SqlReportsReader::new(pool);
    assert_eq!(reader.stats(1).await.unwrap().api_calls.count, 1);
    assert_eq!(reader.empty_queries(1, 5).await.unwrap().len(), 1);
}

// ---------------------------------------------------------------- cleaner / sampler

#[tokio::test]
async fn cleaner_deletes_old_rows_only() {
    let dir = TempDir::new();
    let pool = sqlite_pool(&dir).await;
    let writer = Arc::new(SqlMetricsWriter::new(pool.clone()));
    let now = Utc::now();
    let old = now - ChronoDuration::days(40);
    writer
        .write_api_calls(&[api("/a", 200, 1, old), api("/a", 200, 1, now)])
        .await
        .unwrap();
    writer
        .write_token_usage(&[token("llm", "m", None, 1, 1, old)])
        .await
        .unwrap();
    writer
        .write_resource_samples(&[sample(1, 1, old)])
        .await
        .unwrap();
    writer
        .write_retrieval(&[retrieval(1, 1, None, "x", old)])
        .await
        .unwrap();

    let cleaner = MonitoringCleaner::new(writer.clone(), 30, 3600.0);
    assert_eq!(cleaner.cleanup_once().await, 4);
    let reader = SqlReportsReader::new(pool);
    assert_eq!(reader.stats(24 * 100).await.unwrap().api_calls.count, 1);
    cleaner.start();
    cleaner.shutdown().await;
}

#[tokio::test]
async fn sampler_collects_and_writes_to_sink() {
    let dir = TempDir::new();
    std::fs::write(dir.0.join("f.bin"), vec![0u8; 4096]).unwrap();
    let writer = Arc::new(FakeWriter::default());
    let sink = MetricsSinkService::new(writer, &settings(3600.0, 100));
    let sampler = ResourceSampler::new(sink.clone(), 0.02, Some(dir.0.clone()));
    let rec = sampler.sample().await.unwrap();
    assert!(rec.mem_rss_bytes > 0);
    assert!(rec.disk_data_bytes >= 4096);
    assert!(rec.disk_total_bytes >= rec.disk_free_bytes);
    sampler.start();
    tokio::time::sleep(Duration::from_millis(100)).await;
    sampler.shutdown().await;
    sink.shutdown().await;
}

#[tokio::test]
async fn pg_reports_smoke() {
    let Ok(url) = std::env::var("OCE_TEST_PG_URL") else {
        return;
    };
    let pool = oce_db::connect_and_migrate(&url, 2, 0).await.unwrap();
    let writer = SqlMetricsWriter::new(pool.clone());
    writer
        .write_api_calls(&[api("/pg", 200, 5, Utc::now())])
        .await
        .unwrap();
    writer
        .write_retrieval(&[retrieval(0, 9, Some(1), "x", Utc::now())])
        .await
        .unwrap();
    let reader = SqlReportsReader::new(pool);
    assert!(reader.stats(1).await.unwrap().api_calls.count >= 1);
    assert!(
        !reader
            .api_calls(1, "hour")
            .await
            .unwrap()
            .buckets
            .is_empty()
    );
    assert!(
        !reader
            .retrieval(1, "hour")
            .await
            .unwrap()
            .buckets
            .is_empty()
    );
    reader.index_inventory().await.unwrap();
    assert!(reader.storage().await.unwrap().total_table_bytes > 0);
}
