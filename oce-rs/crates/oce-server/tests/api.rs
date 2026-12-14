//! HTTP 层测试：全部使用测试替身，不依赖真实容器。

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axum::Router;
use axum::body::Body;
use axum::http::{HeaderMap, Method, Request, StatusCode};
use chrono::{TimeZone, Utc};
use http_body_util::BodyExt;
use oce_app::api::*;
use oce_config::Settings;
use oce_core::chain::ChainSummary;
use oce_core::credentials::{
    ChannelRuntimeStats, CredentialCreate, CredentialPatch, CredentialRecord, ModelGroupCreate,
    ModelGroupPatch, ModelGroupRecord,
};
use oce_core::metrics::{ApiCallRecord, MetricsSink};
use oce_core::reports::*;
use oce_core::{OceError, OceResult};
use oce_server::{AppState, build_router};
use serde_json::{Map, Value, json};
use tower::ServiceExt;

type Failure = fn() -> OceError;

#[derive(Default)]
struct StubRetrieval {
    calls: Mutex<Vec<String>>,
    fail: Mutex<Option<Failure>>,
}

impl StubRetrieval {
    fn record(&self, call: String) -> OceResult<()> {
        self.calls.lock().unwrap().push(call);
        match *self.fail.lock().unwrap() {
            Some(f) => Err(f()),
            None => Ok(()),
        }
    }
}

#[async_trait]
impl RetrievalApi for StubRetrieval {
    async fn find_missing(&self, names: Vec<String>) -> OceResult<FindMissingResult> {
        self.record(format!("find_missing {names:?}"))?;
        Ok(FindMissingResult {
            unknown: vec!["u1".into()],
            nonindexed: vec!["n1".into()],
        })
    }
    async fn batch_upload(
        &self,
        blobs: Vec<BlobUpload>,
        checkpoint_id: Option<String>,
    ) -> OceResult<BatchUploadResult> {
        let paths: Vec<_> = blobs.iter().map(|b| b.path.clone()).collect();
        self.record(format!("batch_upload {paths:?} {checkpoint_id:?}"))?;
        Ok(BatchUploadResult {
            blob_names: blobs
                .iter()
                .map(|b| format!("{}:{}", b.path, b.content.len()))
                .collect(),
        })
    }
    async fn retrieve(
        &self,
        information_request: &str,
        checkpoint_id: Option<String>,
        added_blobs: Vec<String>,
        deleted_blobs: Vec<String>,
    ) -> OceResult<RetrieveResult> {
        self.record(format!(
            "retrieve {information_request} {checkpoint_id:?} {added_blobs:?} {deleted_blobs:?}"
        ))?;
        Ok(RetrieveResult {
            formatted_retrieval: "ctx".into(),
            elapsed_ms: 12,
            total_tokens: 34,
        })
    }
    async fn checkpoint(
        &self,
        checkpoint_id: Option<String>,
        added_blobs: Vec<String>,
        deleted_blobs: Vec<String>,
    ) -> OceResult<CheckpointResult> {
        self.record(format!(
            "checkpoint {checkpoint_id:?} {added_blobs:?} {deleted_blobs:?}"
        ))?;
        Ok(CheckpointResult {
            new_checkpoint_id: "cp-new".into(),
            ..Default::default()
        })
    }
    async fn blob_status(
        &self,
        blob_names: Vec<String>,
        checkpoint_id: Option<String>,
    ) -> OceResult<BlobStatusResult> {
        self.record(format!("blob_status {blob_names:?} {checkpoint_id:?}"))?;
        Ok(BlobStatusResult {
            unknown: vec!["x".into()],
            nonindexed: vec![],
            checkpoint_not_found: true,
        })
    }
}

fn sample_group(id: i64) -> ModelGroupRecord {
    ModelGroupRecord {
        id,
        kind: "embed".into(),
        name: "g".into(),
        model: "m".into(),
        status: "disabled".into(),
        dimensions: Some(1024),
        max_input_chars: None,
        input_overlap_chars: None,
        query_instruction: None,
        top_n: None,
        min_score: None,
        note: None,
        channel_count: 2,
        active_channel_count: 1,
        created_at: Some(Utc.with_ymd_and_hms(2024, 1, 2, 3, 4, 5).unwrap()),
        updated_at: None,
    }
}

fn sample_record(id: i64) -> CredentialRecord {
    CredentialRecord {
        id,
        kind: "embed".into(),
        provider: None,
        name: "n".into(),
        status: "active".into(),
        priority: 100,
        query_priority: None,
        purpose: "all".into(),
        endpoint: None,
        model: None,
        timeout_seconds: 30,
        rate_limit: None,
        note: None,
        group_id: None,
        max_concurrency: None,
        dimensions: None,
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
        api_key_last4: "1234".into(),
        last_used_at: None,
        created_at: Some(Utc.with_ymd_and_hms(2024, 1, 2, 3, 4, 5).unwrap()),
        updated_at: None,
    }
}

#[derive(Default)]
struct StubAdmin {
    calls: Mutex<Vec<String>>,
    fail: Mutex<Option<Failure>>,
}

impl StubAdmin {
    fn record(&self, call: String) -> OceResult<()> {
        self.calls.lock().unwrap().push(call);
        match *self.fail.lock().unwrap() {
            Some(f) => Err(f()),
            None => Ok(()),
        }
    }
    fn last(&self) -> String {
        self.calls
            .lock()
            .unwrap()
            .last()
            .cloned()
            .unwrap_or_default()
    }
}

#[async_trait]
impl AdminApi for StubAdmin {
    async fn list_credentials(&self) -> OceResult<Vec<CredentialRecord>> {
        self.record("list_credentials".into())?;
        Ok(vec![sample_record(1)])
    }
    async fn create_credential(&self, data: CredentialCreate) -> OceResult<CredentialRecord> {
        self.record(format!(
            "create {} {:?} {:?} {:?} {:?}",
            data.kind, data.status, data.priority, data.timeout_seconds, data.provider
        ))?;
        Ok(sample_record(2))
    }
    async fn update_credential(&self, id: i64, c: CredentialPatch) -> OceResult<CredentialRecord> {
        self.record(format!("update {id} {:?} {:?}", c.name, c.status))?;
        Ok(sample_record(id))
    }
    async fn delete_credential(&self, id: i64) -> OceResult<()> {
        self.record(format!("delete {id}"))
    }
    async fn duplicate_credential(
        &self,
        id: i64,
        c: CredentialPatch,
    ) -> OceResult<CredentialRecord> {
        self.record(format!("duplicate {id} {:?}", c.kind))?;
        Ok(sample_record(9))
    }
    async fn reload_credentials(&self) -> OceResult<ReloadResult> {
        self.record("reload".into())?;
        Ok(ReloadResult {
            reloaded: true,
            pool_size: 2,
            reason: None,
        })
    }
    async fn list_model_groups(&self) -> OceResult<Vec<ModelGroupRecord>> {
        self.record("list_groups".into())?;
        Ok(vec![sample_group(1)])
    }
    async fn create_model_group(&self, d: ModelGroupCreate) -> OceResult<ModelGroupRecord> {
        self.record(format!(
            "create_group {} {:?} {:?} {:?}",
            d.kind, d.status, d.dimensions, d.query_instruction
        ))?;
        Ok(sample_group(3))
    }
    async fn update_model_group(&self, id: i64, c: ModelGroupPatch) -> OceResult<ModelGroupRecord> {
        self.record(format!(
            "update_group {id} {:?} {:?} {:?}",
            c.name, c.status, c.query_instruction
        ))?;
        Ok(sample_group(id))
    }
    async fn delete_model_group(&self, id: i64) -> OceResult<()> {
        self.record(format!("delete_group {id}"))
    }
    async fn activate_model_group(&self, id: i64) -> OceResult<ModelGroupRecord> {
        self.record(format!("activate_group {id}"))?;
        Ok(sample_group(id))
    }
    async fn model_group_runtime(&self) -> OceResult<Vec<ChannelRuntimeReport>> {
        self.record("group_runtime".into())?;
        Ok(vec![ChannelRuntimeReport {
            stats: ChannelRuntimeStats {
                credential_id: 5,
                kind: "embed".into(),
                group_id: 1,
                name: "ch".into(),
                requests: 3,
                ..Default::default()
            },
            ..Default::default()
        }])
    }
    async fn queue_status(&self) -> OceResult<QueueStatus> {
        self.record("queue".into())?;
        Ok(QueueStatus {
            enabled: true,
            main_size: 1,
            inflight: 2,
            db_pending: 3,
        })
    }
    async fn reset_queue(&self, mode: ResetMode, requeue: bool) -> OceResult<ResetQueueResult> {
        self.record(format!("reset {mode:?} {requeue}"))?;
        Ok(ResetQueueResult::default())
    }
    async fn requeue_stale(&self, h: i64, l: i64) -> OceResult<RequeueStaleResult> {
        self.record(format!("requeue_stale {h} {l}"))?;
        Ok(RequeueStaleResult { requeued_count: 5 })
    }
    async fn run_gc(&self, ttl: i64, dry: bool, limit: i64) -> OceResult<GcResult> {
        self.record(format!("gc {ttl} {dry} {limit}"))?;
        Ok(GcResult {
            dry_run: dry,
            ttl_days: ttl,
            ..Default::default()
        })
    }
    async fn delete_chains(&self, ids: Vec<String>, dry: bool) -> OceResult<DeleteChainsResult> {
        self.record(format!("delete_chains {} {dry}", ids.join(",")))?;
        Ok(DeleteChainsResult {
            dry_run: dry,
            requested_chains: i64::try_from(ids.len()).unwrap(),
            ..Default::default()
        })
    }
    async fn list_chains(&self) -> OceResult<ChainListResult> {
        self.record("list_chains".into())?;
        let at = Utc.with_ymd_and_hms(2024, 1, 2, 0, 0, 0).unwrap();
        let used = Utc.with_ymd_and_hms(2024, 1, 3, 0, 0, 0).unwrap();
        Ok(ChainListResult {
            total: 1,
            auto_gc_ttl_days: Some(30),
            chains: vec![ChainListItem {
                summary: ChainSummary {
                    chain_id: "c1".into(),
                    version: 4,
                    total_blobs: 12,
                    created_at: at,
                    updated_at: at,
                    last_used_at: used,
                },
                last_active_at: used,
                expires_at: Some(Utc.with_ymd_and_hms(2024, 2, 2, 0, 0, 0).unwrap()),
            }],
        })
    }
    /// 不记调用：库存报表一次请求同时取库存与清理状态，`last()` 仍指向库存。
    async fn gc_status(&self) -> OceResult<GcStatus> {
        Ok(GcStatus {
            auto_enabled: true,
            auto_interval_hours: 24,
            ttl_days: 30,
            ..Default::default()
        })
    }
    async fn monitoring_stats(&self, w: i64) -> OceResult<MonitoringStats> {
        self.record(format!("stats {w}"))?;
        Ok(MonitoringStats {
            window_hours: w,
            ..Default::default()
        })
    }
    async fn api_calls_report(&self, w: i64, b: &str) -> OceResult<ApiCallsReport> {
        self.record(format!("api_calls {w} {b}"))?;
        Ok(ApiCallsReport {
            window_hours: w,
            bucket: b.into(),
            ..Default::default()
        })
    }
    async fn retrieval_report(&self, w: i64, b: &str) -> OceResult<RetrievalReport> {
        self.record(format!("retrieval {w} {b}"))?;
        Ok(RetrievalReport {
            window_hours: w,
            bucket: b.into(),
            ..Default::default()
        })
    }
    async fn slow_queries(&self, w: i64, l: i64) -> OceResult<Vec<RetrievalQueryDetail>> {
        self.record(format!("slow {w} {l}"))?;
        Ok(vec![RetrievalQueryDetail {
            ts: Utc.with_ymd_and_hms(2024, 1, 2, 3, 4, 5).unwrap(),
            source: "api".into(),
            ..Default::default()
        }])
    }
    async fn empty_queries(&self, w: i64, l: i64) -> OceResult<Vec<RetrievalQueryDetail>> {
        self.record(format!("empty {w} {l}"))?;
        Ok(vec![])
    }
    async fn tokens_report(&self, w: i64, b: &str) -> OceResult<TokensReport> {
        self.record(format!("tokens {w} {b}"))?;
        Ok(TokensReport {
            window_hours: w,
            bucket: b.into(),
            ..Default::default()
        })
    }
    async fn index_inventory(&self) -> OceResult<IndexInventoryReport> {
        self.record("inventory".into())?;
        Ok(IndexInventoryReport::default())
    }
    async fn resources_report(&self, w: i64, b: &str) -> OceResult<ResourcesReport> {
        self.record(format!("resources {w} {b}"))?;
        Ok(ResourcesReport {
            window_hours: w,
            bucket: b.into(),
            ..Default::default()
        })
    }
    async fn storage_report(&self) -> OceResult<StorageReport> {
        self.record("storage".into())?;
        Ok(StorageReport::default())
    }
    async fn retrieval_config(&self) -> OceResult<RetrievalConfigResult> {
        self.record("get_config".into())?;
        Ok(RetrievalConfigResult {
            generation: 3,
            effective: json!({"retrieval": {"top_k": 5}, "extra": 1}),
            reranker_reloaded: None,
        })
    }
    async fn reconfigure_retrieval(
        &self,
        patch: Map<String, Value>,
    ) -> OceResult<RetrievalConfigResult> {
        self.record(format!("reconfigure {}", Value::Object(patch.clone())))?;
        Ok(RetrievalConfigResult {
            generation: 4,
            effective: json!({"retrieval": patch["retrieval"].clone()}),
            reranker_reloaded: Some(true),
        })
    }
    // 状态查询不记录调用：存储报表也会读它，避免改变既有用例里 `last()` 的值。
    async fn symbol_backfill_status(&self) -> OceResult<SymbolBackfillStatus> {
        Ok(sample_backfill("running"))
    }
    async fn trigger_symbol_backfill(&self, force: bool) -> OceResult<SymbolBackfillStatus> {
        self.record(format!("backfill {force}"))?;
        Ok(sample_backfill("running"))
    }
    fn ident_warmup_status(&self) -> Option<IdentWarmupStatus> {
        Some(IdentWarmupStatus {
            enabled: true,
            state: "done".into(),
            elapsed_ms: Some(1234),
            follow_secs: 5,
            ..Default::default()
        })
    }
}

fn sample_backfill(state: &str) -> SymbolBackfillStatus {
    SymbolBackfillStatus {
        rules_version: 2,
        done_version: Some(1),
        state: state.into(),
        trigger: Some("startup".into()),
        total_blobs: 45_000,
        processed_blobs: 1_200,
        ..Default::default()
    }
}

#[derive(Default)]
struct RecordingSink(Mutex<Vec<ApiCallRecord>>);

impl MetricsSink for RecordingSink {
    fn record_api_call(&self, record: ApiCallRecord) {
        self.0.lock().unwrap().push(record);
    }
    fn record_token_usage(&self, _: oce_core::metrics::TokenUsageRecord) {}
    fn record_resource_sample(&self, _: oce_core::metrics::ResourceSampleRecord) {}
    fn record_retrieval(&self, _: oce_core::metrics::RetrievalMetricRecord) {}
}

struct Harness {
    router: Router,
    retrieval: Arc<StubRetrieval>,
    admin: Arc<StubAdmin>,
    sink: Arc<RecordingSink>,
}

const KEY: &str = "sk-test";
const ADMIN_KEY: &str = "sk-admin";

fn harness_with(configure: impl FnOnce(&mut Settings)) -> Harness {
    let mut settings = Settings::defaults();
    settings.api_key = KEY.into();
    settings.admin_api_key = ADMIN_KEY.into();
    settings.cors_origins = String::new();
    configure(&mut settings);
    let retrieval = Arc::new(StubRetrieval::default());
    let admin = Arc::new(StubAdmin::default());
    let sink = Arc::new(RecordingSink::default());
    let router = build_router(AppState {
        settings: Arc::new(settings),
        retrieval: retrieval.clone(),
        admin: admin.clone(),
        metrics: sink.clone(),
    });
    Harness {
        router,
        retrieval,
        admin,
        sink,
    }
}

fn harness() -> Harness {
    harness_with(|_| {})
}

async fn send(
    h: &Harness,
    method: Method,
    uri: &str,
    key: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, HeaderMap, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(key) = key {
        builder = builder.header("authorization", format!("Bearer {key}"));
    }
    let body = match body {
        Some(v) => {
            builder = builder.header("content-type", "application/json");
            Body::from(v.to_string())
        }
        None => Body::empty(),
    };
    raw(h, builder.body(body).unwrap()).await
}

async fn raw(h: &Harness, request: Request<Body>) -> (StatusCode, HeaderMap, Value) {
    let response = h.router.clone().oneshot(request).await.unwrap();
    let (parts, body) = response.into_parts();
    let bytes = body.collect().await.unwrap().to_bytes();
    let value = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap_or(Value::Null)
    };
    (parts.status, parts.headers, value)
}

async fn post(h: &Harness, uri: &str, body: Value) -> (StatusCode, Value) {
    let (s, _, v) = send(h, Method::POST, uri, Some(KEY), Some(body)).await;
    (s, v)
}

async fn admin_get(h: &Harness, uri: &str) -> (StatusCode, Value) {
    let (s, _, v) = send(h, Method::GET, uri, Some(ADMIN_KEY), None).await;
    (s, v)
}

async fn admin_post(h: &Harness, uri: &str, body: Value) -> (StatusCode, Value) {
    let (s, _, v) = send(h, Method::POST, uri, Some(ADMIN_KEY), Some(body)).await;
    (s, v)
}

// ---------------------------------------------------------------- 公开端点与鉴权

#[tokio::test]
async fn health_and_version_are_public() {
    let h = harness();
    let (s, _, v) = send(&h, Method::GET, "/health", None, None).await;
    assert_eq!((s, v), (StatusCode::OK, json!({"status": "ok"})));
    let (s, _, v) = send(&h, Method::GET, "/version", None, None).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(
        v,
        json!({"name": "oce", "version": env!("CARGO_PKG_VERSION"), "commit": oce_server::COMMIT})
    );
}

fn message(v: &Value) -> &str {
    v["detail"]["error"]["message"].as_str().unwrap()
}

#[tokio::test]
async fn four_unauthorized_messages() {
    let h = harness();
    let (s, _, v) = send(&h, Method::POST, "/find-missing", None, Some(json!({}))).await;
    assert_eq!(s, StatusCode::UNAUTHORIZED);
    assert_eq!(message(&v), "You didn't provide an API key.");
    assert_eq!(v["detail"]["error"]["type"], "invalid_request_error");
    assert_eq!(v["detail"]["error"]["param"], Value::Null);
    assert_eq!(v["detail"]["error"]["code"], "invalid_api_key");

    for header in ["bearer sk-test", "Basic abc", "Bearersk-test"] {
        let request = Request::builder()
            .method("POST")
            .uri("/find-missing")
            .header("authorization", header)
            .body(Body::from("{}"))
            .unwrap();
        let (s, _, v) = raw(&h, request).await;
        assert_eq!(s, StatusCode::UNAUTHORIZED, "{header}");
        assert_eq!(
            message(&v),
            "Invalid API key format. Expected 'Bearer <key>'"
        );
    }

    let (s, _, v) = send(
        &h,
        Method::POST,
        "/find-missing",
        Some("wrong"),
        Some(json!({})),
    )
    .await;
    assert_eq!(
        (s, message(&v)),
        (StatusCode::UNAUTHORIZED, "Invalid API key provided")
    );

    let (s, _, v) = send(&h, Method::GET, "/admin/queue", Some(KEY), None).await;
    assert_eq!(
        (s, message(&v)),
        (StatusCode::UNAUTHORIZED, "Invalid admin key provided")
    );
}

#[tokio::test]
async fn admin_key_falls_back_to_api_key_when_unset() {
    let h = harness_with(|s| s.admin_api_key = String::new());
    let (s, _, _) = send(&h, Method::GET, "/admin/queue", Some(KEY), None).await;
    assert_eq!(s, StatusCode::OK);
    // 配置了 admin key 后数据面 key 不再放行运维面（见 four_unauthorized_messages），反向同理。
    let h = harness();
    let (s, _, _) = send(
        &h,
        Method::POST,
        "/find-missing",
        Some(ADMIN_KEY),
        Some(json!({})),
    )
    .await;
    assert_eq!(s, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn auth_happens_before_body_validation() {
    let h = harness();
    let (s, _, _) = send(
        &h,
        Method::POST,
        "/batch-upload",
        None,
        Some(json!({"blobs": 1})),
    )
    .await;
    assert_eq!(s, StatusCode::UNAUTHORIZED);
}

// ---------------------------------------------------------------- 数据面

#[tokio::test]
async fn find_missing_maps_field_names() {
    let h = harness();
    let (s, v) = post(
        &h,
        "/find-missing",
        json!({"mem_object_names": ["a", "b"], "extra": 1}),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(
        v,
        json!({"unknown_memory_names": ["u1"], "nonindexed_blob_names": ["n1"]})
    );
    assert_eq!(
        h.retrieval.calls.lock().unwrap()[0],
        "find_missing [\"a\", \"b\"]"
    );
    // 缺省字段走默认值。
    let (s, _) = post(&h, "/find-missing", json!({})).await;
    assert_eq!(s, StatusCode::OK);
}

#[tokio::test]
async fn batch_upload_normalizes_checkpoint() {
    let h = harness();
    let body = json!({"blobs": [{"path": "a.py", "content": "xx"}], "checkpoint_id": null});
    let (s, v) = post(&h, "/batch-upload", body).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(v, json!({"blob_names": ["a.py:2"]}));
    assert_eq!(
        h.retrieval.calls.lock().unwrap()[0],
        "batch_upload [\"a.py\"] None"
    );

    let body = json!({"blobs": [], "checkpoint_id": ""});
    post(&h, "/batch-upload", body).await;
    assert_eq!(h.retrieval.calls.lock().unwrap()[1], "batch_upload [] None");
    post(&h, "/batch-upload", json!({"checkpoint_id": "cp"})).await;
    assert_eq!(
        h.retrieval.calls.lock().unwrap()[2],
        "batch_upload [] Some(\"cp\")"
    );
}

/// 大批量写入请求处理完会请求后台尽快整理堆（无论成败）；计数是进程级的，并行测试只会让它更大。
#[tokio::test]
async fn bulk_write_requests_ask_for_heap_trim() {
    let h = harness();
    let before = oce_alloc::trim_request_count();
    let (s, _) = post(
        &h,
        "/batch-upload",
        json!({"blobs": [{"path": "a.py", "content": "x"}]}),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    let after_upload = oce_alloc::trim_request_count();
    assert!(after_upload > before, "batch-upload 后应请求整理");
    let (s, _) = admin_post(&h, "/admin/gc", json!({"dry_run": true})).await;
    assert_eq!(s, StatusCode::OK);
    assert!(
        oce_alloc::trim_request_count() > after_upload,
        "GC 后应请求整理"
    );
}

#[tokio::test]
async fn batch_upload_validates_path_length() {
    let h = harness();
    let (s, v) = post(
        &h,
        "/batch-upload",
        json!({"blobs": [{"path": "", "content": "x"}]}),
    )
    .await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
    let err = &v["detail"][0];
    assert_eq!(err["type"], "string_too_short");
    assert_eq!(err["loc"], json!(["body", "blobs", 0, "path"]));
    assert!(h.retrieval.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn retrieval_maps_request_and_response() {
    let h = harness();
    let body = json!({
        "information_request": "where",
        "blobs": {"checkpoint_id": null, "added_blobs": null, "deleted_blobs": ["d"]},
        "chat_history": [1, "x"],
    });
    let (s, v) = post(&h, "/agents/codebase-retrieval", body).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(
        v,
        json!({
            "formatted_retrieval": "ctx",
            "codebase_retrieval_elapsed_ms": 12,
            "codebase_retrieval_total_tokens": 34,
        })
    );
    assert_eq!(
        h.retrieval.calls.lock().unwrap()[0],
        "retrieve where None [] [\"d\"]"
    );

    let (s, v) = post(
        &h,
        "/agents/codebase-retrieval",
        json!({"information_request": ""}),
    )
    .await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(
        v["detail"][0]["loc"],
        json!(["body", "information_request"])
    );
}

#[tokio::test]
async fn checkpoint_and_blob_status() {
    let h = harness();
    let (s, v) = post(
        &h,
        "/checkpoint-blobs",
        json!({"blobs": {"added_blobs": ["a"]}}),
    )
    .await;
    assert_eq!(
        (s, v),
        (StatusCode::OK, json!({"new_checkpoint_id": "cp-new"}))
    );
    assert_eq!(
        h.retrieval.calls.lock().unwrap()[0],
        "checkpoint None [\"a\"] []"
    );

    let (s, v) = post(
        &h,
        "/agents/blob-status",
        json!({"blobs": {"added_blobs": ["a"], "checkpoint_id": "c"}}),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(
        v,
        json!({"unknown_blob_names": ["x"], "nonindexed_blob_names": [], "checkpoint_not_found": true})
    );
    assert_eq!(
        h.retrieval.calls.lock().unwrap()[1],
        "blob_status [\"a\"] Some(\"c\")"
    );
    // blobs 整体缺省。
    let (s, _) = post(&h, "/checkpoint-blobs", json!({})).await;
    assert_eq!(s, StatusCode::OK);
}

// ---------------------------------------------------------------- 错误映射

fn set_fail(h: &Harness, f: Failure) {
    *h.retrieval.fail.lock().unwrap() = Some(f);
}

#[tokio::test]
async fn business_errors_map_to_status_codes() {
    let h = harness();
    let cases: Vec<(Failure, StatusCode, &str)> = vec![
        (
            || OceError::InvalidCheckpointToken("bad".into()),
            StatusCode::BAD_REQUEST,
            "[INVALID_CHECKPOINT_TOKEN] Invalid checkpoint token format: bad",
        ),
        (
            || OceError::ScopeRequired("scope".into()),
            StatusCode::BAD_REQUEST,
            "[SCOPE_REQUIRED] scope",
        ),
        (
            || OceError::NeedsReset("gone".into()),
            StatusCode::NOT_FOUND,
            "[NEEDS_RESET] gone",
        ),
        (
            || OceError::NotFound("nf".into()),
            StatusCode::NOT_FOUND,
            "nf",
        ),
        (|| OceError::Conflict("c".into()), StatusCode::CONFLICT, "c"),
        (
            || OceError::CredentialConflict("dup".into()),
            StatusCode::CONFLICT,
            "[CREDENTIAL_CONFLICT] dup",
        ),
    ];
    for (fail, status, detail) in cases {
        set_fail(&h, fail);
        let (s, headers, v) = send(
            &h,
            Method::POST,
            "/find-missing",
            Some(KEY),
            Some(json!({})),
        )
        .await;
        assert_eq!(s, status, "{detail}");
        assert_eq!(v, json!({"detail": detail}));
        assert!(headers.get("retry-after").is_none());
    }
}

#[tokio::test]
async fn service_not_ready_is_503_with_retry_after() {
    let h = harness();
    set_fail(&h, || OceError::ServiceNotReady("no cred".into()));
    let (s, headers, v) = send(
        &h,
        Method::POST,
        "/find-missing",
        Some(KEY),
        Some(json!({})),
    )
    .await;
    assert_eq!(s, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(headers.get("retry-after").unwrap(), "0");
    assert_eq!(v, json!({"detail": "[SERVICE_NOT_READY] no cred"}));
}

#[tokio::test]
async fn infrastructure_error_is_500_without_leaking_details() {
    let h = harness();
    set_fail(&h, || OceError::infra("db password leaked"));
    let (s, _, v) = send(
        &h,
        Method::POST,
        "/find-missing",
        Some(KEY),
        Some(json!({})),
    )
    .await;
    assert_eq!(s, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(!v.to_string().contains("password"));
}

#[tokio::test]
async fn validation_error_carries_details() {
    let h = harness();
    *h.admin.fail.lock().unwrap() = Some(|| {
        let mut details = BTreeMap::new();
        details.insert("unknown".to_string(), json!(["foo"]));
        OceError::Validation {
            message: "bad key".into(),
            code: "HOT_CONFIG_UNKNOWN".into(),
            details,
        }
    });
    let (s, v) = admin_post(
        &h,
        "/admin/bench/retrieval-config",
        json!({"retrieval": {"foo": 1}}),
    )
    .await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(
        v,
        json!({"detail": {"message": "bad key", "code": "HOT_CONFIG_UNKNOWN", "unknown": ["foo"]}})
    );
}

#[tokio::test]
async fn malformed_json_and_type_errors_are_422_list() {
    let h = harness();
    let request = Request::builder()
        .method("POST")
        .uri("/find-missing")
        .header("authorization", format!("Bearer {KEY}"))
        .body(Body::from("{not json"))
        .unwrap();
    let (s, _, v) = raw(&h, request).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
    let err = &v["detail"][0];
    assert_eq!(err["type"], "json_invalid");
    assert!(err["loc"].is_array() && err["msg"].is_string() && err.get("input").is_some());

    let (s, v) = post(&h, "/find-missing", json!({"mem_object_names": "x"})).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
    assert!(v["detail"][0]["msg"].is_string());

    let (s, v) = post(&h, "/agents/codebase-retrieval", json!({})).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(v["detail"][0]["type"], "missing");
    assert_eq!(
        v["detail"][0]["loc"],
        json!(["body", "information_request"])
    );
}

#[tokio::test]
async fn unknown_route_and_wrong_method() {
    let h = harness();
    let (s, _, v) = send(&h, Method::GET, "/nope", None, None).await;
    assert_eq!(
        (s, v),
        (StatusCode::NOT_FOUND, json!({"detail": "Not Found"}))
    );
    let (s, _, v) = send(&h, Method::GET, "/find-missing", Some(KEY), None).await;
    assert_eq!(
        (s, v),
        (
            StatusCode::METHOD_NOT_ALLOWED,
            json!({"detail": "Method Not Allowed"})
        )
    );
    let (s, _, v) = send(&h, Method::POST, "/health", None, None).await;
    assert_eq!(
        (s, v),
        (
            StatusCode::METHOD_NOT_ALLOWED,
            json!({"detail": "Method Not Allowed"})
        )
    );
}

#[tokio::test]
async fn body_over_2mb_is_accepted() {
    let h = harness();
    let content = "a".repeat(3 * 1024 * 1024);
    let (s, v) = post(
        &h,
        "/batch-upload",
        json!({"blobs": [{"path": "big", "content": content}]}),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(v["blob_names"][0], format!("big:{}", 3 * 1024 * 1024));
}

// ---------------------------------------------------------------- CORS 与指标

#[tokio::test]
async fn cors_preflight_only_when_configured() {
    let off = harness();
    let preflight = |origin: &str| {
        Request::builder()
            .method("OPTIONS")
            .uri("/find-missing")
            .header("origin", origin)
            .header("access-control-request-method", "POST")
            .header(
                "access-control-request-headers",
                "authorization,content-type",
            )
            .body(Body::empty())
            .unwrap()
    };
    let (_, headers, _) = raw(&off, preflight("https://a.example")).await;
    assert!(headers.get("access-control-allow-origin").is_none());

    let on = harness_with(|s| s.cors_origins = "https://a.example/, https://b.example".into());
    let (s, headers, _) = raw(&on, preflight("https://a.example")).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(
        headers.get("access-control-allow-origin").unwrap(),
        "https://a.example"
    );
    assert_eq!(headers.get("access-control-max-age").unwrap(), "600");
    assert!(headers.get("access-control-allow-credentials").is_none());
    let methods = headers
        .get("access-control-allow-methods")
        .unwrap()
        .to_str()
        .unwrap();
    assert!(methods.contains("PATCH") && methods.contains("DELETE"));
    let (_, headers, _) = raw(&on, preflight("https://evil.example")).await;
    assert!(headers.get("access-control-allow-origin").is_none());
}

#[tokio::test]
async fn metrics_record_route_template_and_skip_health() {
    let h = harness();
    send(&h, Method::GET, "/health", None, None).await;
    send(
        &h,
        Method::DELETE,
        "/admin/credentials/42",
        Some(ADMIN_KEY),
        None,
    )
    .await;
    send(
        &h,
        Method::POST,
        "/find-missing",
        Some("bad"),
        Some(json!({})),
    )
    .await;
    send(&h, Method::GET, "/no/such/path", None, None).await;
    let records = h.sink.0.lock().unwrap();
    assert_eq!(records.len(), 3);
    assert_eq!(
        (
            records[0].endpoint.as_str(),
            records[0].method.as_str(),
            records[0].status_code
        ),
        ("/admin/credentials/{credential_id}", "DELETE", 204)
    );
    assert_eq!(
        (records[1].endpoint.as_str(), records[1].status_code),
        ("/find-missing", 401)
    );
    assert_eq!(
        (records[2].endpoint.as_str(), records[2].status_code),
        ("/no/such/path", 404)
    );
}

#[tokio::test]
async fn metrics_disabled_records_nothing() {
    let h = harness_with(|s| s.monitoring.enabled = false);
    send(&h, Method::GET, "/version", None, None).await;
    assert!(h.sink.0.lock().unwrap().is_empty());
}

// ---------------------------------------------------------------- 运维面

#[tokio::test]
async fn credentials_crud_status_codes_and_defaults() {
    let h = harness();
    let (s, v) = admin_get(&h, "/admin/credentials").await;
    assert_eq!(s, StatusCode::OK);
    let cred = &v["credentials"][0];
    assert_eq!(cred["api_key_last4"], "1234");
    assert_eq!(cred["created_at"], "2024-01-02T03:04:05Z");
    assert_eq!(cred["last_used_at"], Value::Null);
    assert!(cred.get("provider").is_some());

    let (s, _) = admin_post(
        &h,
        "/admin/credentials",
        json!({"kind": "embed", "name": "n", "api_key": "k"}),
    )
    .await;
    assert_eq!(s, StatusCode::CREATED);
    assert_eq!(
        h.admin.last(),
        "create embed Some(\"active\") Some(100) Some(30) None"
    );

    let (s, v) = admin_post(
        &h,
        "/admin/credentials",
        json!({"kind": "bogus", "name": "n", "api_key": "k"}),
    )
    .await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
    assert!(v["detail"].is_array());
    let (s, _) = admin_post(
        &h,
        "/admin/credentials",
        json!({"kind": "embed", "name": "", "api_key": "k"}),
    )
    .await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);

    let (s, _, v) = send(
        &h,
        Method::PATCH,
        "/admin/credentials/7",
        Some(ADMIN_KEY),
        Some(json!({"name": "x", "status": "disabled"})),
    )
    .await;
    assert_eq!((s, v["id"].clone()), (StatusCode::OK, json!(7)));
    assert_eq!(h.admin.last(), "update 7 Some(\"x\") Some(\"disabled\")");

    let (s, _, v) = send(
        &h,
        Method::DELETE,
        "/admin/credentials/7",
        Some(ADMIN_KEY),
        None,
    )
    .await;
    assert_eq!((s, v), (StatusCode::NO_CONTENT, Value::Null));

    let (s, _) = admin_post(
        &h,
        "/admin/credentials/7/duplicate",
        json!({"kind": "rerank"}),
    )
    .await;
    assert_eq!(s, StatusCode::CREATED);
    assert_eq!(h.admin.last(), "duplicate 7 Some(\"rerank\")");
    let (s, _) = admin_post(&h, "/admin/credentials/7/duplicate", json!({"name": ""})).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);

    let (s, v) = admin_post(&h, "/admin/credentials/reload", json!(null)).await;
    assert_eq!(
        (s, v),
        (
            StatusCode::OK,
            json!({"reloaded": true, "pool_size": 2, "reason": null})
        )
    );

    let (s, _, v) = send(
        &h,
        Method::DELETE,
        "/admin/credentials/abc",
        Some(ADMIN_KEY),
        None,
    )
    .await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(v["detail"][0]["loc"], json!(["path", "credential_id"]));
}

#[tokio::test]
async fn credential_not_found_and_conflict() {
    let h = harness();
    *h.admin.fail.lock().unwrap() = Some(|| OceError::NotFound("credential not found".into()));
    let (s, _, v) = send(
        &h,
        Method::DELETE,
        "/admin/credentials/1",
        Some(ADMIN_KEY),
        None,
    )
    .await;
    assert_eq!(
        (s, v),
        (
            StatusCode::NOT_FOUND,
            json!({"detail": "credential not found"})
        )
    );
    *h.admin.fail.lock().unwrap() = Some(|| OceError::CredentialConflict("exists".into()));
    let (s, _) = admin_post(
        &h,
        "/admin/credentials",
        json!({"kind": "embed", "name": "n", "api_key": "k"}),
    )
    .await;
    assert_eq!(s, StatusCode::CONFLICT);
}

#[tokio::test]
async fn model_groups_crud_and_runtime() {
    let h = harness();
    let (s, v) = admin_get(&h, "/admin/model-groups").await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(v["groups"][0]["id"], 1);
    assert_eq!(v["groups"][0]["channel_count"], 2);
    assert_eq!(v["groups"][0]["created_at"], "2024-01-02T03:04:05Z");

    // runtime 不能被当成 {group_id}
    let (s, v) = admin_get(&h, "/admin/model-groups/runtime").await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(h.admin.last(), "group_runtime");
    assert_eq!(v["channels"][0]["credential_id"], 5);
    assert_eq!(v["channels"][0]["requests"], 3);
    // 新增观测字段与原有字段平铺在同一层。
    assert!(v["channels"][0]["max_concurrency"].is_null());
    assert_eq!(v["channels"][0]["traffic"]["index_path"]["requests"], 0);
    assert_eq!(v["channels"][0]["batch_end"]["full_items"], 0);

    let (s, v) = admin_post(
        &h,
        "/admin/model-groups",
        json!({"kind": "embed", "name": "g", "model": "m", "dimensions": "1024", "query_instruction": ""}),
    )
    .await;
    assert_eq!((s, v["id"].clone()), (StatusCode::CREATED, json!(3)));
    assert_eq!(
        h.admin.last(),
        "create_group embed None Some(1024) Some(\"\")"
    );

    let (s, _, v) = send(
        &h,
        Method::PATCH,
        "/admin/model-groups/4",
        Some(ADMIN_KEY),
        Some(json!({"name": "x", "status": "active", "query_instruction": ""})),
    )
    .await;
    assert_eq!((s, v["id"].clone()), (StatusCode::OK, json!(4)));
    assert_eq!(
        h.admin.last(),
        "update_group 4 Some(\"x\") Some(\"active\") Some(\"\")"
    );

    let (s, v) = admin_post(&h, "/admin/model-groups/4/activate", json!(null)).await;
    assert_eq!((s, v["id"].clone()), (StatusCode::OK, json!(4)));
    assert_eq!(h.admin.last(), "activate_group 4");

    let (s, _, v) = send(
        &h,
        Method::DELETE,
        "/admin/model-groups/4",
        Some(ADMIN_KEY),
        None,
    )
    .await;
    assert_eq!((s, v), (StatusCode::NO_CONTENT, Value::Null));
}

#[tokio::test]
async fn model_groups_request_validation_422() {
    let h = harness();
    for body in [
        json!({"kind": "llm_rerank", "name": "g", "model": "m"}),
        json!({"kind": "bogus", "name": "g", "model": "m"}),
        json!({"kind": "embed", "name": "", "model": "m"}),
        json!({"kind": "embed", "name": "g", "model": ""}),
        json!({"kind": "embed", "name": "g", "model": "m", "status": "paused"}),
        json!({"name": "g", "model": "m"}),
    ] {
        let (s, v) = admin_post(&h, "/admin/model-groups", body.clone()).await;
        assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
        assert!(v["detail"].is_array());
    }
    let (s, _, _) = send(
        &h,
        Method::PATCH,
        "/admin/model-groups/1",
        Some(ADMIN_KEY),
        Some(json!({"status": "paused"})),
    )
    .await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
    let (s, _, v) = send(
        &h,
        Method::DELETE,
        "/admin/model-groups/abc",
        Some(ADMIN_KEY),
        None,
    )
    .await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(v["detail"][0]["loc"], json!(["path", "group_id"]));
}

#[tokio::test]
async fn model_groups_error_mapping_and_auth() {
    let h = harness();
    *h.admin.fail.lock().unwrap() = Some(|| OceError::NotFound("model group not found".into()));
    let (s, _, v) = send(
        &h,
        Method::DELETE,
        "/admin/model-groups/9",
        Some(ADMIN_KEY),
        None,
    )
    .await;
    assert_eq!(
        (s, v),
        (
            StatusCode::NOT_FOUND,
            json!({"detail": "model group not found"})
        )
    );
    let (s, _) = admin_post(&h, "/admin/model-groups/9/activate", json!(null)).await;
    assert_eq!(s, StatusCode::NOT_FOUND);

    *h.admin.fail.lock().unwrap() = Some(|| OceError::CredentialConflict("分组下还有渠道".into()));
    let (s, _, _) = send(
        &h,
        Method::DELETE,
        "/admin/model-groups/1",
        Some(ADMIN_KEY),
        None,
    )
    .await;
    assert_eq!(s, StatusCode::CONFLICT);
    let (s, _) = admin_post(
        &h,
        "/admin/model-groups",
        json!({"kind": "rerank", "name": "g", "model": "m"}),
    )
    .await;
    assert_eq!(s, StatusCode::CONFLICT);

    *h.admin.fail.lock().unwrap() = Some(|| OceError::Validation {
        message: "分组没有可用渠道".into(),
        code: "VALIDATION_ERROR".into(),
        details: Default::default(),
    });
    let (s, _) = admin_post(&h, "/admin/model-groups/1/activate", json!(null)).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);

    // 鉴权：缺 key 与数据面 key 都不能访问
    *h.admin.fail.lock().unwrap() = None;
    for (method, uri) in [
        (Method::GET, "/admin/model-groups"),
        (Method::POST, "/admin/model-groups"),
        (Method::GET, "/admin/model-groups/runtime"),
        (Method::PATCH, "/admin/model-groups/1"),
        (Method::DELETE, "/admin/model-groups/1"),
        (Method::POST, "/admin/model-groups/1/activate"),
    ] {
        for key in [None, Some(KEY)] {
            let (s, _, _) = send(&h, method.clone(), uri, key, Some(json!({}))).await;
            assert_eq!(s, StatusCode::UNAUTHORIZED, "{method} {uri}");
        }
    }
}

#[tokio::test]
async fn credential_group_fields_pass_through_and_serialize() {
    let h = harness();
    let (s, _, _) = send(
        &h,
        Method::PATCH,
        "/admin/credentials/7",
        Some(ADMIN_KEY),
        Some(json!({"group_id": 0, "max_concurrency": 4, "tpm_limit": 100, "query_priority": "5", "purpose": "query"})),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    // 用途只接受 all / query / index
    let (s, _, _) = send(
        &h,
        Method::PATCH,
        "/admin/credentials/7",
        Some(ADMIN_KEY),
        Some(json!({"purpose": "both"})),
    )
    .await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
    let (s, v) = admin_get(&h, "/admin/credentials").await;
    assert_eq!(s, StatusCode::OK);
    assert!(v["credentials"][0].get("group_id").is_some());
    assert!(v["credentials"][0].get("max_concurrency").is_some());
    assert!(v["credentials"][0].get("query_priority").is_some());
    assert_eq!(v["credentials"][0]["purpose"], "all");
}

#[tokio::test]
async fn hot_config_passthrough_and_gate_error() {
    let h = harness();
    let (s, v) = admin_get(&h, "/admin/bench/retrieval-config").await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(
        v,
        json!({"generation": 3, "effective": {"retrieval": {"top_k": 5}, "flags": {}, "milvus": {}, "rerank": {}}, "reranker_reloaded": null})
    );
    let (s, v) = admin_post(
        &h,
        "/admin/bench/retrieval-config",
        json!({"retrieval": {"top_k": "30"}}),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(v["reranker_reloaded"], true);
    assert_eq!(v["generation"], 4);
    // 值原样透传（字符串不在 HTTP 层强转），四组齐全。
    assert_eq!(
        h.admin.last(),
        r#"reconfigure {"flags":{},"milvus":{},"rerank":{},"retrieval":{"top_k":"30"}}"#
    );

    *h.admin.fail.lock().unwrap() = Some(|| {
        OceError::Conflict(
            "hot retrieval config disabled; start with OCE_BENCH_HOT_CONFIG=allow".into(),
        )
    });
    let (s, v) = admin_get(&h, "/admin/bench/retrieval-config").await;
    assert_eq!(s, StatusCode::CONFLICT);
    assert_eq!(
        v["detail"],
        "hot retrieval config disabled; start with OCE_BENCH_HOT_CONFIG=allow"
    );
}

#[tokio::test]
async fn queue_and_gc_defaults() {
    let h = harness();
    let (s, v) = admin_get(&h, "/admin/queue").await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(
        v,
        json!({"enabled": true, "main_size": 1, "inflight": 2, "db_pending": 3})
    );

    admin_post(&h, "/admin/queue/reset", json!({})).await;
    assert_eq!(h.admin.last(), "reset Sync true");
    admin_post(
        &h,
        "/admin/queue/reset",
        json!({"mode": "purge", "requeue": false}),
    )
    .await;
    assert_eq!(h.admin.last(), "reset Purge false");
    let (s, _) = admin_post(&h, "/admin/queue/reset", json!({"mode": "x"})).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);

    let (_, v) = admin_post(&h, "/admin/queue/requeue-stale", json!({})).await;
    assert_eq!(
        (h.admin.last(), v),
        ("requeue_stale 24 100".into(), json!({"requeued_count": 5}))
    );
    let (_, v) = admin_post(&h, "/admin/gc", json!({})).await;
    assert_eq!(h.admin.last(), "gc 30 true 1000");
    assert_eq!(v["dry_run"], true);
    assert_eq!(v["deleted_blobs"], 0);
}

#[tokio::test]
async fn reports_clamp_and_validate() {
    let h = harness();
    let (s, v) = admin_get(&h, "/admin/reports/api-calls?window_hours=99999&bucket=day").await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(
        (v["window_hours"].clone(), v["bucket"].clone()),
        (json!(720), json!("day"))
    );
    assert_eq!(h.admin.last(), "api_calls 720 day");
    admin_get(&h, "/admin/reports/tokens?window_hours=-5").await;
    assert_eq!(h.admin.last(), "tokens 1 hour");
    admin_get(&h, "/admin/reports/resources").await;
    assert_eq!(h.admin.last(), "resources 24 hour");
    let (s, v) = admin_get(&h, "/admin/reports/retrieval").await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(h.admin.last(), "retrieval 24 hour");
    // 原有字段原样平铺；新增 recent_segments：本进程最近若干次检索的分段观测（p50/p95）。
    assert_eq!(
        (v["window_hours"].clone(), v["bucket"].clone()),
        (json!(24), json!("hour"))
    );
    for key in ["buckets", "stages", "intents", "scopes"] {
        assert!(v[key].is_array(), "{key}: {v}");
    }
    let segments = &v["recent_segments"];
    assert_eq!(segments["capacity"], 512);
    for (group, key) in [
        ("rerank", "candidates"),
        ("rerank", "chars"),
        ("rerank", "tokens_est"),
        ("split", "queries"),
        ("split", "slowest_ms"),
        ("embed", "ms"),
        ("exact", "ms"),
    ] {
        let p = &segments[group][key];
        assert!(
            p.get("p50").is_some() && p.get("p95").is_some(),
            "{group}.{key}: {segments}"
        );
    }

    let (s, v) = admin_get(&h, "/admin/reports/retrieval?bucket=week").await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(v, json!({"detail": "bucket must be 'hour' or 'day'"}));

    let (s, v) = admin_get(
        &h,
        "/admin/reports/retrieval/slow-queries?window_hours=0&limit=9999",
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(h.admin.last(), "slow 1 500");
    assert_eq!(v["window_hours"], 1);
    assert_eq!(v["items"][0]["ts"], "2024-01-02T03:04:05Z");
    assert_eq!(v["items"][0]["query_text"], Value::Null);
    admin_get(&h, "/admin/reports/retrieval/empty-queries?limit=0").await;
    assert_eq!(h.admin.last(), "empty 24 1");

    let (s, v) = admin_get(&h, "/admin/reports/retrieval?window_hours=abc").await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(v["detail"][0]["loc"], json!(["query", "window_hours"]));

    for path in ["index-inventory", "storage"] {
        let (s, _) = admin_get(&h, &format!("/admin/reports/{path}")).await;
        assert_eq!(s, StatusCode::OK);
    }
}

/// 链管理：列出链（摘要平铺 + 过期时间）、按链删除（dry_run 默认 true、校验链 ID 列表），库存报表只新增 `gc` 字段。
#[tokio::test]
async fn chain_admin_routes_and_inventory_gc_status() {
    let h = harness();
    let (s, v) = admin_get(&h, "/admin/chains").await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(h.admin.last(), "list_chains");
    assert_eq!(
        (v["total"].clone(), v["auto_gc_ttl_days"].clone()),
        (json!(1), json!(30))
    );
    let chain = &v["chains"][0];
    assert_eq!(chain["chain_id"], "c1");
    assert_eq!(chain["total_blobs"], 12);
    assert_eq!(chain["updated_at"], "2024-01-02T00:00:00Z");
    assert_eq!(chain["last_used_at"], "2024-01-03T00:00:00Z");
    assert_eq!(chain["last_active_at"], "2024-01-03T00:00:00Z");
    assert_eq!(chain["expires_at"], "2024-02-02T00:00:00Z");

    let (s, v) = admin_post(&h, "/admin/chains/delete", json!({"chain_ids": ["a", "b"]})).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(
        h.admin.last(),
        "delete_chains a,b true",
        "dry_run 默认 true"
    );
    assert_eq!(
        (v["dry_run"].clone(), v["requested_chains"].clone()),
        (json!(true), json!(2))
    );
    for key in [
        "deleted_chains",
        "deleted_blobs",
        "deleted_vectors",
        "deletable_blobs",
    ] {
        assert_eq!(v[key], 0, "{key}");
    }
    let (s, v) = admin_post(
        &h,
        "/admin/chains/delete",
        json!({"chain_ids": ["a"], "dry_run": "false"}),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(h.admin.last(), "delete_chains a false");
    assert_eq!(v["dry_run"], false);

    let calls = h.admin.calls.lock().unwrap().len();
    let (s, v) = admin_post(&h, "/admin/chains/delete", json!({"chain_ids": null})).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(v["detail"][0]["loc"], json!(["body", "chain_ids"]));
    assert_eq!(v["detail"][0]["type"], "too_short");
    let (s, v) = admin_post(&h, "/admin/chains/delete", json!({"chain_ids": ["a", " "]})).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(v["detail"][0]["loc"], json!(["body", "chain_ids", 1]));
    let many: Vec<String> = (0..101).map(|i| format!("c{i}")).collect();
    let (s, v) = admin_post(&h, "/admin/chains/delete", json!({ "chain_ids": many })).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(v["detail"][0]["type"], "too_long");
    assert_eq!(
        h.admin.calls.lock().unwrap().len(),
        calls,
        "校验失败不调用应用层"
    );

    // 数据面 key 不能调用运维面。
    let (s, _, _) = send(&h, Method::GET, "/admin/chains", Some(KEY), None).await;
    assert_ne!(s, StatusCode::OK);

    let (s, v) = admin_get(&h, "/admin/reports/index-inventory").await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(h.admin.last(), "inventory");
    assert_eq!(v["blob_total"], 0, "原有字段原样平铺");
    assert_eq!(v["gc"]["auto_enabled"], true);
    assert_eq!(v["gc"]["ttl_days"], 30);
    assert_eq!(v["gc"]["auto_interval_hours"], 24);
    assert_eq!(v["gc"]["last_auto"], Value::Null);
}

/// 符号回填管理接口：GET 读状态，POST 触发（`force` 查询参数，非法值 422）；存储报表只新增
/// `symbol_backfill` 与 `ident_warmup` 两个字段，原有字段不变。
#[tokio::test]
async fn symbol_backfill_routes_and_storage_fields() {
    let h = harness();
    let (s, v) = admin_get(&h, "/admin/symbols/backfill").await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(v["rules_version"], 2);
    assert_eq!(v["done_version"], 1);
    assert_eq!(v["state"], "running");
    assert_eq!(v["processed_blobs"], 1_200);
    let (s, _) = admin_post(&h, "/admin/symbols/backfill", json!({})).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(h.admin.last(), "backfill false");
    let (s, _) = admin_post(&h, "/admin/symbols/backfill?force=true", json!({})).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(h.admin.last(), "backfill true");
    let (s, _) = admin_post(&h, "/admin/symbols/backfill?force=maybe", json!({})).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(h.admin.last(), "backfill true");
    // 运维面鉴权照旧。
    let (s, _, _) = send(&h, Method::GET, "/admin/symbols/backfill", Some(KEY), None).await;
    assert_ne!(s, StatusCode::OK);

    let (s, v) = admin_get(&h, "/admin/reports/storage").await;
    assert_eq!(s, StatusCode::OK);
    for key in [
        "dialect",
        "total_table_bytes",
        "tables",
        "data_files",
        "vector",
    ] {
        assert!(v.get(key).is_some(), "缺少原有字段 {key}");
    }
    assert_eq!(h.admin.last(), "storage");
    assert_eq!(v["symbol_backfill"]["total_blobs"], 45_000);
    assert_eq!(v["ident_warmup"]["state"], "done");
    assert_eq!(v["ident_warmup"]["elapsed_ms"], 1234);
}

/// 存储报表补齐内存账本：进程内存、glibc 堆统计（非 glibc 平台为 null）与 SQLite 进程级内存，只新增字段。
#[tokio::test]
async fn storage_report_adds_memory_ledger() {
    let h = harness();
    let (s, v) = admin_get(&h, "/admin/reports/storage").await;
    assert_eq!(s, StatusCode::OK);
    // 原有字段保持不变。
    for key in [
        "dialect",
        "total_table_bytes",
        "tables",
        "data_files",
        "vector",
    ] {
        assert!(v.get(key).is_some(), "缺少原有字段 {key}");
    }
    let sqlite = &v["sqlite_memory"];
    assert!(sqlite["used_bytes"].as_i64().unwrap() >= 0);
    assert!(sqlite["highwater_bytes"].as_i64().unwrap() >= sqlite["used_bytes"].as_i64().unwrap());
    assert!(sqlite["page_cache_bytes"].is_i64() && sqlite["allocations"].is_i64());
    if cfg!(all(target_os = "linux", target_env = "gnu")) {
        let a = &v["allocator"];
        assert!(a["in_use_bytes"].as_i64().unwrap() > 0);
        for key in [
            "arena_bytes",
            "free_bytes",
            "mmap_bytes",
            "mmap_count",
            "top_releasable_bytes",
            "free_chunks",
            "trim_count",
        ] {
            assert!(a[key].is_i64(), "allocator.{key}");
        }
    } else {
        assert_eq!(v["allocator"], Value::Null);
    }
    if cfg!(target_os = "linux") {
        let p = &v["process_memory"];
        assert!(p["rss_bytes"].as_i64().unwrap() > 0);
        assert!(p["rss_anon_bytes"].as_i64().unwrap() <= p["rss_bytes"].as_i64().unwrap());
        assert!(p["threads"].as_i64().unwrap() >= 1);
    } else {
        assert_eq!(v["process_memory"], Value::Null);
    }
}

#[tokio::test]
async fn stats_window_is_not_clamped() {
    let h = harness();
    let (s, v) = admin_get(&h, "/admin/stats?window_hours=5000").await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(v["window_hours"], 5000);
    assert_eq!(v["resource"], Value::Null);
    admin_get(&h, "/admin/stats").await;
    assert_eq!(h.admin.last(), "stats 24");
}

// ---------------------------------------------------------------- 第三轮审阅修复

#[tokio::test]
async fn cors_wildcard_does_not_panic_and_allows_any_origin() {
    for value in ["*", "https://a.example, *"] {
        let h = harness_with(|s| s.cors_origins = value.into());
        let request = Request::builder()
            .method("OPTIONS")
            .uri("/find-missing")
            .header("origin", "https://anything.example")
            .header("access-control-request-method", "POST")
            .body(Body::empty())
            .unwrap();
        let (s, headers, _) = raw(&h, request).await;
        assert_eq!(s, StatusCode::OK, "{value}");
        assert_eq!(headers.get("access-control-allow-origin").unwrap(), "*");
    }
}

#[tokio::test]
async fn validation_error_does_not_echo_whole_body() {
    let h = harness();
    let (s, _, v) = send(
        &h,
        Method::POST,
        "/admin/credentials",
        Some(ADMIN_KEY),
        Some(json!({"kind": "embed", "name": "n", "api_key": "sk-very-secret-1234", "priority": "bad"})),
    )
    .await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
    let text = v.to_string();
    assert!(!text.contains("sk-very-secret"), "{text}");
    let err = &v["detail"][0];
    assert_eq!(err["loc"], json!(["body", "priority"]));
    assert_eq!(err["input"], "bad");
    assert_eq!(err["type"], "int_parsing");

    // 缺失字段时 input 为父对象，其中的密钥同样脱敏。
    let (_, _, v) = send(
        &h,
        Method::POST,
        "/admin/credentials",
        Some(ADMIN_KEY),
        Some(json!({"kind": "embed", "api_key": "sk-very-secret-1234"})),
    )
    .await;
    assert!(!v.to_string().contains("sk-very-secret"), "{v}");
    assert_eq!(v["detail"][0]["loc"], json!(["body", "name"]));
}

#[tokio::test]
async fn scalar_fields_accept_pydantic_lax_values() {
    let h = harness();
    let (s, _) = admin_post(
        &h,
        "/admin/gc",
        json!({"ttl_days": "7", "dry_run": "false", "limit": 50.0}),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(h.admin.last(), "gc 7 false 50");
    admin_post(&h, "/admin/queue/reset", json!({"requeue": "no"})).await;
    assert_eq!(h.admin.last(), "reset Sync false");
    admin_post(
        &h,
        "/admin/queue/requeue-stale",
        json!({"stale_hours": "12", "limit": "5"}),
    )
    .await;
    assert_eq!(h.admin.last(), "requeue_stale 12 5");

    let (s, _) = admin_post(
        &h,
        "/admin/credentials",
        json!({"kind": "embed", "name": "n", "api_key": "k", "priority": "5", "timeout_seconds": "45", "min_score": "0.3"}),
    )
    .await;
    assert_eq!(s, StatusCode::CREATED);

    // 真正非法的输入仍是 422。
    for body in [
        json!({"ttl_days": "abc"}),
        json!({"dry_run": "maybe"}),
        json!({"limit": 1.5}),
    ] {
        let (s, _) = admin_post(&h, "/admin/gc", body).await;
        assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
    }
}

#[tokio::test]
async fn query_ints_accept_integral_floats() {
    let h = harness();
    let (s, _) = admin_get(&h, "/admin/reports/api-calls?window_hours=24.0").await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(h.admin.last(), "api_calls 24 hour");
    admin_get(&h, "/admin/reports/retrieval/slow-queries?limit=50.0").await;
    assert_eq!(h.admin.last(), "slow 24 50");
    let (s, v) = admin_get(&h, "/admin/reports/api-calls?window_hours=24.5").await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(v["detail"][0]["loc"], json!(["query", "window_hours"]));
}

#[tokio::test]
async fn trailing_slash_redirects_with_307() {
    let h = harness();
    let (s, headers, _) = send(
        &h,
        Method::POST,
        "/find-missing/",
        Some(KEY),
        Some(json!({})),
    )
    .await;
    assert_eq!(s, StatusCode::TEMPORARY_REDIRECT);
    assert_eq!(headers.get("location").unwrap(), "/find-missing");

    let (s, headers, _) = send(
        &h,
        Method::GET,
        "/admin/reports/retrieval/?window_hours=5&bucket=day",
        None,
        None,
    )
    .await;
    assert_eq!(s, StatusCode::TEMPORARY_REDIRECT);
    assert_eq!(
        headers.get("location").unwrap(),
        "/admin/reports/retrieval?window_hours=5&bucket=day"
    );
    let (s, headers, _) = send(&h, Method::DELETE, "/admin/credentials/7/", None, None).await;
    assert_eq!(s, StatusCode::TEMPORARY_REDIRECT);
    assert_eq!(headers.get("location").unwrap(), "/admin/credentials/7");

    // 未知路由的尾斜杠仍是 404。
    let (s, _, _) = send(&h, Method::GET, "/nope/", None, None).await;
    assert_eq!(s, StatusCode::NOT_FOUND);
}
