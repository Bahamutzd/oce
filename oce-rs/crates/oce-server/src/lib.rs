//! OpenContextEngine HTTP 服务与 CLI（对应 Python `oce.api` / `oce.auth` / `oce.cli` / `oce.main`）。
//!
//! `build_router` 是唯一的装配入口：测试用替身构造 [`AppState`] 后直接 `oneshot`，
//! 真实进程由 `cli::run` 从 `Container` 构造。

pub mod auth;
pub mod cli;
pub mod dto;
pub mod errors;
pub mod logging;
pub mod middleware;
pub mod routes;

use std::sync::Arc;

use axum::Router;
use axum::extract::DefaultBodyLimit;
use axum::http::{HeaderName, HeaderValue, Method, header};
use axum::middleware::from_fn_with_state;
use oce_app::Container;
use oce_app::api::{AdminApi, RetrievalApi};
use oce_config::Settings;
use oce_core::metrics::MetricsSink;
use std::time::Duration;
use tower_http::cors::{AllowOrigin, CorsLayer};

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
    let origins: Vec<HeaderValue> = parse_cors_origins(cors_origins)
        .iter()
        .filter_map(|origin| HeaderValue::from_str(origin).ok())
        .collect();
    if origins.is_empty() {
        return None;
    }
    Some(
        CorsLayer::new()
            .allow_origin(AllowOrigin::list(origins))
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

pub fn build_router(state: AppState) -> Router {
    let data = routes::data::router()
        .route_layer(from_fn_with_state(state.clone(), auth::require_api_key));
    let admin = routes::admin::router()
        .route_layer(from_fn_with_state(state.clone(), auth::require_admin_key));

    let mut router = Router::new()
        .merge(routes::meta::router())
        .merge(data)
        .merge(admin)
        .fallback(errors::not_found)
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
