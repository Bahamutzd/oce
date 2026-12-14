//! 运维面（对应 Python `api/admin_router.py`）。鉴权由 `build_router` 在整组路由上挂载。

use axum::extract::{Path, State};
use axum::http::{StatusCode, Uri};
use axum::routing::{get, patch, post};
use axum::{Json, Router};
use oce_app::api::{
    ChainListResult, DeleteChainsResult, GcResult, QueueStatus, ReloadResult, RequeueStaleResult,
    ResetMode, ResetQueueResult, RetrievalConfigResult, SymbolBackfillStatus,
};
use oce_core::credentials::{CredentialRecord, ModelGroupRecord};
use oce_core::reports::{
    AllocatorStat, ApiCallsReport, MonitoringStats, ProcessMemoryStat, ResourcesReport,
    SqliteMemoryStat, StorageReport, TokensReport,
};
use oce_retrieval::SegmentStats;
use serde_json::Value;

use super::QueryParams;
use crate::AppState;
use crate::dto::{
    ChainDeleteRequest, CredentialCreateRequest, CredentialDuplicateRequest,
    CredentialListResponse, CredentialPatchRequest, GcRequest, IndexInventoryResponse,
    ModelGroupCreateRequest, ModelGroupListResponse, ModelGroupPatchRequest,
    ModelGroupRuntimeResponse, QueueResetMode, QueueResetRequest, RequeueStaleRequest,
    RetrievalConfigPatchRequest, RetrievalConfigResponse, RetrievalQueryListResponse,
    RetrievalReportResponse, normalize_effective,
};
use crate::errors::{ApiError, ApiJson, ApiResult, FieldError};

pub fn router() -> Router<AppState> {
    Router::new()
        .route(
            "/admin/credentials",
            get(list_credentials).post(create_credential),
        )
        .route("/admin/credentials/reload", post(reload_credentials))
        .route(
            "/admin/credentials/{credential_id}",
            patch(update_credential).delete(delete_credential),
        )
        .route(
            "/admin/credentials/{credential_id}/duplicate",
            post(duplicate_credential),
        )
        .route(
            "/admin/model-groups",
            get(list_model_groups).post(create_model_group),
        )
        // 静态段 `runtime` 优先于 `{group_id}`（axum 路由器按具体度匹配，与注册顺序无关）。
        .route("/admin/model-groups/runtime", get(model_group_runtime))
        .route(
            "/admin/model-groups/{group_id}",
            patch(update_model_group).delete(delete_model_group),
        )
        .route(
            "/admin/model-groups/{group_id}/activate",
            post(activate_model_group),
        )
        .route(
            "/admin/bench/retrieval-config",
            get(get_retrieval_config).post(post_retrieval_config),
        )
        .route("/admin/queue", get(queue_status))
        .route("/admin/queue/reset", post(reset_queue))
        .route("/admin/queue/requeue-stale", post(requeue_stale))
        .route("/admin/gc", post(run_gc))
        .route("/admin/chains", get(list_chains))
        .route("/admin/chains/delete", post(delete_chains))
        .route(
            "/admin/symbols/backfill",
            get(symbol_backfill_status).post(trigger_symbol_backfill),
        )
        .route("/admin/stats", get(admin_stats))
        .route("/admin/reports/api-calls", get(report_api_calls))
        .route("/admin/reports/retrieval", get(report_retrieval))
        .route(
            "/admin/reports/retrieval/slow-queries",
            get(report_slow_queries),
        )
        .route(
            "/admin/reports/retrieval/empty-queries",
            get(report_empty_queries),
        )
        .route("/admin/reports/tokens", get(report_tokens))
        .route(
            "/admin/reports/index-inventory",
            get(report_index_inventory),
        )
        .route("/admin/reports/resources", get(report_resources))
        .route("/admin/reports/storage", get(report_storage))
}

fn parse_credential_id(raw: &str) -> Result<i64, ApiError> {
    raw.parse::<i64>().map_err(|_| {
        ApiError::validation(FieldError::new(
            "int_parsing",
            vec!["path".into(), "credential_id".into()],
            "Input should be a valid integer, unable to parse string as an integer",
            Value::String(raw.to_string()),
        ))
    })
}

// ---------------------------------------------------------------- 凭据

async fn list_credentials(
    State(state): State<AppState>,
) -> ApiResult<Json<CredentialListResponse>> {
    let credentials = state.admin.list_credentials().await?;
    Ok(Json(CredentialListResponse { credentials }))
}

async fn create_credential(
    State(state): State<AppState>,
    ApiJson(request): ApiJson<CredentialCreateRequest>,
) -> ApiResult<(StatusCode, Json<CredentialRecord>)> {
    let record = state.admin.create_credential(request.into()).await?;
    Ok((StatusCode::CREATED, Json(record)))
}

async fn update_credential(
    State(state): State<AppState>,
    Path(credential_id): Path<String>,
    ApiJson(request): ApiJson<CredentialPatchRequest>,
) -> ApiResult<Json<CredentialRecord>> {
    let id = parse_credential_id(&credential_id)?;
    Ok(Json(
        state.admin.update_credential(id, request.into()).await?,
    ))
}

async fn delete_credential(
    State(state): State<AppState>,
    Path(credential_id): Path<String>,
) -> ApiResult<StatusCode> {
    let id = parse_credential_id(&credential_id)?;
    state.admin.delete_credential(id).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn duplicate_credential(
    State(state): State<AppState>,
    Path(credential_id): Path<String>,
    ApiJson(request): ApiJson<CredentialDuplicateRequest>,
) -> ApiResult<(StatusCode, Json<CredentialRecord>)> {
    let id = parse_credential_id(&credential_id)?;
    let record = state
        .admin
        .duplicate_credential(id, request.0.into())
        .await?;
    Ok((StatusCode::CREATED, Json(record)))
}

async fn reload_credentials(State(state): State<AppState>) -> ApiResult<Json<ReloadResult>> {
    Ok(Json(state.admin.reload_credentials().await?))
}

// ---------------------------------------------------------------- 模型分组

fn parse_group_id(raw: &str) -> Result<i64, ApiError> {
    raw.parse::<i64>().map_err(|_| {
        ApiError::validation(FieldError::new(
            "int_parsing",
            vec!["path".into(), "group_id".into()],
            "Input should be a valid integer, unable to parse string as an integer",
            Value::String(raw.to_string()),
        ))
    })
}

async fn list_model_groups(
    State(state): State<AppState>,
) -> ApiResult<Json<ModelGroupListResponse>> {
    let groups = state.admin.list_model_groups().await?;
    Ok(Json(ModelGroupListResponse { groups }))
}

async fn create_model_group(
    State(state): State<AppState>,
    ApiJson(request): ApiJson<ModelGroupCreateRequest>,
) -> ApiResult<(StatusCode, Json<ModelGroupRecord>)> {
    let record = state.admin.create_model_group(request.into()).await?;
    Ok((StatusCode::CREATED, Json(record)))
}

async fn update_model_group(
    State(state): State<AppState>,
    Path(group_id): Path<String>,
    ApiJson(request): ApiJson<ModelGroupPatchRequest>,
) -> ApiResult<Json<ModelGroupRecord>> {
    let id = parse_group_id(&group_id)?;
    Ok(Json(
        state.admin.update_model_group(id, request.into()).await?,
    ))
}

async fn delete_model_group(
    State(state): State<AppState>,
    Path(group_id): Path<String>,
) -> ApiResult<StatusCode> {
    let id = parse_group_id(&group_id)?;
    state.admin.delete_model_group(id).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn activate_model_group(
    State(state): State<AppState>,
    Path(group_id): Path<String>,
) -> ApiResult<Json<ModelGroupRecord>> {
    let id = parse_group_id(&group_id)?;
    Ok(Json(state.admin.activate_model_group(id).await?))
}

async fn model_group_runtime(
    State(state): State<AppState>,
) -> ApiResult<Json<ModelGroupRuntimeResponse>> {
    let channels = state.admin.model_group_runtime().await?;
    Ok(Json(ModelGroupRuntimeResponse { channels }))
}

// ---------------------------------------------------------------- 热改

fn config_response(result: RetrievalConfigResult) -> Json<RetrievalConfigResponse> {
    Json(RetrievalConfigResponse {
        generation: result.generation,
        effective: normalize_effective(&result.effective),
        reranker_reloaded: result.reranker_reloaded,
    })
}

/// 热改闸（`OCE_BENCH_HOT_CONFIG=allow`）由应用层判定，未开启时返回 `OceError::Conflict`。
async fn get_retrieval_config(
    State(state): State<AppState>,
) -> ApiResult<Json<RetrievalConfigResponse>> {
    Ok(config_response(state.admin.retrieval_config().await?))
}

async fn post_retrieval_config(
    State(state): State<AppState>,
    ApiJson(request): ApiJson<RetrievalConfigPatchRequest>,
) -> ApiResult<Json<RetrievalConfigResponse>> {
    let result = state
        .admin
        .reconfigure_retrieval(request.into_patch())
        .await?;
    Ok(config_response(result))
}

// ---------------------------------------------------------------- 队列 / GC

async fn queue_status(State(state): State<AppState>) -> ApiResult<Json<QueueStatus>> {
    Ok(Json(state.admin.queue_status().await?))
}

async fn reset_queue(
    State(state): State<AppState>,
    ApiJson(request): ApiJson<QueueResetRequest>,
) -> ApiResult<Json<ResetQueueResult>> {
    let mode = match request.mode {
        QueueResetMode::Sync => ResetMode::Sync,
        QueueResetMode::Purge => ResetMode::Purge,
    };
    Ok(Json(state.admin.reset_queue(mode, request.requeue).await?))
}

async fn requeue_stale(
    State(state): State<AppState>,
    ApiJson(request): ApiJson<RequeueStaleRequest>,
) -> ApiResult<Json<RequeueStaleResult>> {
    Ok(Json(
        state
            .admin
            .requeue_stale(request.stale_hours, request.limit)
            .await?,
    ))
}

async fn run_gc(
    State(state): State<AppState>,
    ApiJson(request): ApiJson<GcRequest>,
) -> ApiResult<Json<GcResult>> {
    // 批量删除会释放大量向量行与临时结构：处理完（含出错、请求被取消）请后台尽快整理一次堆（有防抖）。
    let _trim = oce_alloc::TrimOnDrop::new();
    Ok(Json(
        state
            .admin
            .run_gc(request.ttl_days, request.dry_run, request.limit)
            .await?,
    ))
}

/// 列出全部 checkpoint 链（不含成员）：成员数、创建 / 同步 / 最后检索使用时间与自动清理的过期时间。
async fn list_chains(State(state): State<AppState>) -> ApiResult<Json<ChainListResult>> {
    Ok(Json(state.admin.list_chains().await?))
}

/// 按链 ID 删除，并清理只属于这些链的 blob（仍被其它链引用的不删）；`dry_run`（默认 true）只统计。
async fn delete_chains(
    State(state): State<AppState>,
    ApiJson(request): ApiJson<ChainDeleteRequest>,
) -> ApiResult<Json<DeleteChainsResult>> {
    let _trim = oce_alloc::TrimOnDrop::new();
    Ok(Json(
        state
            .admin
            .delete_chains(request.chain_ids, request.dry_run)
            .await?,
    ))
}

// ---------------------------------------------------------------- 符号回填

async fn symbol_backfill_status(
    State(state): State<AppState>,
) -> ApiResult<Json<SymbolBackfillStatus>> {
    Ok(Json(state.admin.symbol_backfill_status().await?))
}

/// `POST /admin/symbols/backfill?force=true`：立即返回当前状态，回填在后台进行。
async fn trigger_symbol_backfill(
    State(state): State<AppState>,
    uri: Uri,
) -> ApiResult<Json<SymbolBackfillStatus>> {
    let raw = QueryParams::from_uri(&uri)?.string("force", "false");
    let force = crate::lenient::parse_bool_str(&raw).ok_or_else(|| {
        ApiError::validation(FieldError::new(
            "bool_parsing",
            vec!["query".into(), "force".into()],
            "Input should be a valid boolean, unable to interpret input",
            Value::String(raw.clone()),
        ))
    })?;
    Ok(Json(state.admin.trigger_symbol_backfill(force).await?))
}

// ---------------------------------------------------------------- 统计与报表

/// `/admin/stats` 的 window_hours 不 clamp（与 Python 一致）。
async fn admin_stats(State(state): State<AppState>, uri: Uri) -> ApiResult<Json<MonitoringStats>> {
    let window_hours = QueryParams::from_uri(&uri)?.int("window_hours", 24)?;
    Ok(Json(state.admin.monitoring_stats(window_hours).await?))
}

fn clamp_window(window_hours: i64) -> i64 {
    window_hours.clamp(1, 720)
}

fn clamp_limit(limit: i64) -> i64 {
    limit.clamp(1, 500)
}

fn validate_bucket(bucket: String) -> Result<String, ApiError> {
    if bucket == "hour" || bucket == "day" {
        Ok(bucket)
    } else {
        Err(ApiError::Detail(
            StatusCode::UNPROCESSABLE_ENTITY,
            Value::String("bucket must be 'hour' or 'day'".into()),
        ))
    }
}

/// 解析 `window_hours` + `bucket`（报表通用入参）。
fn window_and_bucket(uri: &Uri) -> Result<(i64, String), ApiError> {
    let query = QueryParams::from_uri(uri)?;
    let window = clamp_window(query.int("window_hours", 24)?);
    let bucket = validate_bucket(query.string("bucket", "hour"))?;
    Ok((window, bucket))
}

async fn report_api_calls(
    State(state): State<AppState>,
    uri: Uri,
) -> ApiResult<Json<ApiCallsReport>> {
    let (window, bucket) = window_and_bucket(&uri)?;
    Ok(Json(state.admin.api_calls_report(window, &bucket).await?))
}

async fn report_retrieval(
    State(state): State<AppState>,
    uri: Uri,
) -> ApiResult<Json<RetrievalReportResponse>> {
    let (window, bucket) = window_and_bucket(&uri)?;
    Ok(Json(RetrievalReportResponse {
        report: state.admin.retrieval_report(window, &bucket).await?,
        recent_segments: SegmentStats::global().snapshot(),
    }))
}

fn window_and_limit(uri: &Uri) -> Result<(i64, i64), ApiError> {
    let query = QueryParams::from_uri(uri)?;
    Ok((
        clamp_window(query.int("window_hours", 24)?),
        clamp_limit(query.int("limit", 50)?),
    ))
}

async fn report_slow_queries(
    State(state): State<AppState>,
    uri: Uri,
) -> ApiResult<Json<RetrievalQueryListResponse>> {
    let (window_hours, limit) = window_and_limit(&uri)?;
    let items = state.admin.slow_queries(window_hours, limit).await?;
    Ok(Json(RetrievalQueryListResponse {
        window_hours,
        items,
    }))
}

async fn report_empty_queries(
    State(state): State<AppState>,
    uri: Uri,
) -> ApiResult<Json<RetrievalQueryListResponse>> {
    let (window_hours, limit) = window_and_limit(&uri)?;
    let items = state.admin.empty_queries(window_hours, limit).await?;
    Ok(Json(RetrievalQueryListResponse {
        window_hours,
        items,
    }))
}

async fn report_tokens(State(state): State<AppState>, uri: Uri) -> ApiResult<Json<TokensReport>> {
    let (window, bucket) = window_and_bucket(&uri)?;
    Ok(Json(state.admin.tokens_report(window, &bucket).await?))
}

async fn report_index_inventory(
    State(state): State<AppState>,
) -> ApiResult<Json<IndexInventoryResponse>> {
    Ok(Json(IndexInventoryResponse {
        report: state.admin.index_inventory().await?,
        gc: state.admin.gc_status().await?,
    }))
}

async fn report_resources(
    State(state): State<AppState>,
    uri: Uri,
) -> ApiResult<Json<ResourcesReport>> {
    let (window, bucket) = window_and_bucket(&uri)?;
    Ok(Json(state.admin.resources_report(window, &bucket).await?))
}

/// 存储报表；另补两项后台维护的观测（只加字段）：`symbol_backfill`（符号回填进度，读不到时为 null）
/// 与 `ident_warmup`（标识符数据预热完成时间与跟随同步次数，通道关闭时为 null）。
async fn report_storage(State(state): State<AppState>) -> ApiResult<Json<Value>> {
    let mut report = state.admin.storage_report().await?;
    fill_memory_ledger(&mut report);
    let backfill = state.admin.symbol_backfill_status().await.ok();
    let warmup = state.admin.ident_warmup_status();
    let mut value = serde_json::to_value(&report).map_err(|e| {
        ApiError::from(oce_core::OceError::infra(format!("storage report: {e}")))
    })?;
    if let Value::Object(map) = &mut value {
        map.insert(
            "symbol_backfill".to_owned(),
            serde_json::to_value(backfill).unwrap_or(Value::Null),
        );
        map.insert(
            "ident_warmup".to_owned(),
            serde_json::to_value(warmup).unwrap_or(Value::Null),
        );
    }
    Ok(Json(value))
}

/// 内存账本：进程内存分项、glibc 堆统计与 SQLite 进程级内存在服务层补齐（应用层只管表空间、数据目录与
/// 向量库）。和向量表的 `memory` 分项在同一个请求里采样，便于对账：
/// `rss_anon ≤ allocator.arena + allocator.mmap + 线程栈等`（trim 归还的整页仍计入 arena 但已不在 RSS），
/// `allocator.in_use` 里包含向量表 `memory.total_bytes` 与 `sqlite_memory.used_bytes`，余下是其它活对象。
fn fill_memory_ledger(report: &mut StorageReport) {
    let n = |v: u64| i64::try_from(v).unwrap_or(i64::MAX);
    report.process_memory = oce_alloc::process_memory().map(|m| ProcessMemoryStat {
        rss_bytes: n(m.rss_bytes),
        rss_anon_bytes: n(m.rss_anon_bytes),
        rss_file_bytes: n(m.rss_file_bytes),
        rss_shmem_bytes: n(m.rss_shmem_bytes),
        swap_bytes: n(m.swap_bytes),
        threads: n(m.threads),
    });
    report.allocator = oce_alloc::heap_stats().map(|h| AllocatorStat {
        arena_bytes: n(h.arena_bytes),
        in_use_bytes: n(h.in_use_bytes),
        free_bytes: n(h.free_bytes),
        mmap_bytes: n(h.mmap_bytes),
        mmap_count: n(h.mmap_count),
        top_releasable_bytes: n(h.top_releasable_bytes),
        free_chunks: n(h.free_chunks),
        trim_count: n(oce_alloc::trim_count()),
        trim_request_count: n(oce_alloc::trim_request_count()),
    });
    let sqlite = oce_alloc::sqlite_memory();
    report.sqlite_memory = Some(SqliteMemoryStat {
        used_bytes: sqlite.used_bytes,
        highwater_bytes: sqlite.highwater_bytes,
        page_cache_bytes: sqlite.page_cache_bytes,
        allocations: sqlite.allocations,
    });
}
