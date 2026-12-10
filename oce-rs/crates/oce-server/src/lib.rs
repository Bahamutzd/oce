//! OpenContextEngine HTTP 服务与 CLI（对应 Python `oce.api` / `oce.auth` / `oce.cli` / `oce.main`）。
//!
//! `build_router` 是唯一的装配入口：测试用替身构造 [`AppState`] 后直接 `oneshot`，
//! 真实进程由 `cli::run` 从 `Container` 构造。

pub mod auth;
pub mod cli;
pub mod dto;
pub mod errors;
pub mod lenient;
pub mod logging;
pub mod middleware;
pub mod routes;

use std::sync::Arc;

use axum::Router;
use axum::extract::DefaultBodyLimit;
use axum::http::{HeaderName, HeaderValue, Method, StatusCode, Uri, header};
use axum::middleware::from_fn_with_state;
use axum::response::{IntoResponse, Response};
use oce_app::Container;
use oce_app::api::{AdminApi, RetrievalApi};
use oce_config::Settings;
use oce_core::metrics::MetricsSink;
use std::time::Duration;
use tower_http::cors::{AllowOrigin, CorsLayer};

/// 构建时的提交号（前 12 位，取不到时为 `unknown`），由 `build.rs` 注入。
pub const COMMIT: &str = env!("OCE_BUILD_COMMIT");

/// `oce --version` 里程序名之后的部分：`0.3.1 (commit 1a2b3c4d5e6f)`。
pub const LONG_VERSION: &str = concat!(
    env!("CARGO_PKG_VERSION"),
    " (commit ",
    env!("OCE_BUILD_COMMIT"),
    ")"
);

/// 路由共享状态；全部是 `Arc`，clone 廉价。
#[derive(Clone)]
pub struct AppState {
    pub settings: Arc<Settings>,
    pub retrieval: Arc<dyn RetrievalApi>,
    pub admin: Arc<dyn AdminApi>,
    pub metrics: Arc<dyn MetricsSink>,
}

impl AppState {
    pub fn from_container(container: &Container) -> Self {
        Self {
            settings: Arc::new(container.settings.clone()),
            retrieval: container.retrieval.clone(),
            admin: container.admin.clone(),
            metrics: container.metrics.clone(),
        }
    }
}

/// 解析逗号分隔的 CORS 白名单：去空白、去尾部 `/`、丢弃空项。
pub fn parse_cors_origins(value: &str) -> Vec<String> {
    value
        .split(',')
        .map(|origin| origin.trim().trim_end_matches('/').to_string())
        .filter(|origin| !origin.is_empty())
        .collect()
}

fn cors_layer(cors_origins: &str) -> Option<CorsLayer> {
    let parsed = parse_cors_origins(cors_origins);
    // `AllowOrigin::list` 禁止通配符（会 panic）：含 `*` 的配置按 Starlette 语义放行任意来源。
    let allow_origin = if parsed.iter().any(|origin| origin == "*") {
        AllowOrigin::any()
    } else {
        let origins: Vec<HeaderValue> = parsed
            .iter()
            .filter_map(|origin| HeaderValue::from_str(origin).ok())
            .collect();
        if origins.is_empty() {
            return None;
        }
        AllowOrigin::list(origins)
    };
    Some(
        CorsLayer::new()
            .allow_origin(allow_origin)
            .allow_methods([
                Method::GET,
                Method::POST,
                Method::PATCH,
                Method::DELETE,
                Method::OPTIONS,
            ])
            .allow_headers([header::AUTHORIZATION, header::CONTENT_TYPE] as [HeaderName; 2])
            .max_age(Duration::from_secs(600)),
    )
}

/// 已注册的路由模板（`{x}` 匹配任意单段）；仅用于尾斜杠重定向的判定，需与 `routes::*` 保持一致。
const KNOWN_ROUTES: [&str; 29] = [
    "/health",
    "/version",
    "/find-missing",
    "/batch-upload",
    "/checkpoint-blobs",
    "/agents/blob-status",
    "/agents/codebase-retrieval",
    "/admin/stats",
    "/admin/gc",
    "/admin/queue",
    "/admin/queue/reset",
    "/admin/queue/requeue-stale",
    "/admin/credentials",
    "/admin/credentials/reload",
    "/admin/credentials/{credential_id}",
    "/admin/credentials/{credential_id}/duplicate",
    "/admin/model-groups",
    "/admin/model-groups/runtime",
    "/admin/model-groups/{group_id}",
    "/admin/model-groups/{group_id}/activate",
    "/admin/bench/retrieval-config",
    "/admin/reports/api-calls",
    "/admin/reports/index-inventory",
    "/admin/reports/resources",
    "/admin/reports/retrieval",
    "/admin/reports/retrieval/empty-queries",
    "/admin/reports/retrieval/slow-queries",
    "/admin/reports/storage",
    "/admin/reports/tokens",
];

fn is_known_path(path: &str) -> bool {
    let segments: Vec<&str> = path.split('/').collect();
    KNOWN_ROUTES.iter().any(|template| {
        let pattern: Vec<&str> = template.split('/').collect();
        pattern.len() == segments.len()
            && pattern
                .iter()
                .zip(&segments)
                .all(|(p, s)| (p.starts_with('{') && !s.is_empty()) || p == s)
    })
}

/// 未匹配路由的兜底：已知路由的尾斜杠变体 307 重定向到规范路径（FastAPI `redirect_slashes`，
/// 307 让客户端保留方法与请求体，查询串原样保留）；其余 404。
async fn fallback(uri: Uri) -> Response {
    let path = uri.path();
    if path.len() > 1 && path.ends_with('/') {
        let canonical = path.trim_end_matches('/');
        if is_known_path(canonical) {
            let location = match uri.query() {
                Some(query) => format!("{canonical}?{query}"),
                None => canonical.to_string(),
            };
            if let Ok(value) = HeaderValue::from_str(&location) {
                let mut response = StatusCode::TEMPORARY_REDIRECT.into_response();
                response.headers_mut().insert(header::LOCATION, value);
                return response;
            }
        }
    }
    errors::not_found().await
}

pub fn build_router(state: AppState) -> Router {
    let data = routes::data::router()
        .route_layer(from_fn_with_state(state.clone(), auth::require_api_key));
    let admin = routes::admin::router()
        .route_layer(from_fn_with_state(state.clone(), auth::require_admin_key));

    let mut router = Router::new()
        .merge(routes::meta::router())
        .merge(data)
        .merge(admin)
        .fallback(fallback)
        .method_not_allowed_fallback(errors::method_not_allowed)
        // 上传的代码库快照可能很大：不设请求体上限（与 Python 版一致）。
        .layer(DefaultBodyLimit::disable())
        .layer(from_fn_with_state(
            state.clone(),
            middleware::api_call_metrics,
        ));

    // CORS 放在最外层：预检请求不经过鉴权与指标。
    if let Some(cors) = cors_layer(&state.settings.cors_origins) {
        router = router.layer(cors);
    }
    router.with_state(state)
}
