//! API 调用指标中间件（对应 Python `ApiCallMetricsMiddleware`）：旁路上报，绝不影响请求。

use std::panic::AssertUnwindSafe;
use std::time::Instant;

use axum::extract::{MatchedPath, Request, State};
use axum::middleware::Next;
use axum::response::Response;
use chrono::Utc;
use oce_core::metrics::ApiCallRecord;

use crate::AppState;

const ENDPOINT_MAX: usize = 128;
/// 健康检查不记账，避免探活流量淹没真实调用。
const EXEMPT_PATHS: [&str; 1] = ["/health"];

pub async fn api_call_metrics(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Response {
    let path = request.uri().path().to_string();
    if !state.settings.monitoring.enabled || EXEMPT_PATHS.contains(&path.as_str()) {
        return next.run(request).await;
    }
    let method = request.method().to_string();
    // 用路由模板而非原始路径，避免 `/admin/credentials/{id}` 按 id 拆成无数个 endpoint。
    let endpoint = request
        .extensions()
        .get::<MatchedPath>()
        .map(|matched| matched.as_str().to_string())
        .unwrap_or(path);

    let started = Instant::now();
    let response = next.run(request).await;
    let latency_ms = started.elapsed().as_millis() as i64;

    let record = ApiCallRecord {
        endpoint: endpoint.chars().take(ENDPOINT_MAX).collect(),
        method,
        status_code: response.status().as_u16(),
        latency_ms,
        error_type: None,
        ts: Utc::now(),
    };
    // 监控是旁路：sink 即便 panic 也只记日志。
    let sink = state.metrics.clone();
    if std::panic::catch_unwind(AssertUnwindSafe(move || sink.record_api_call(record))).is_err() {
        tracing::warn!("record api call failed");
    }
    response
}
