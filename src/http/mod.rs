pub mod error;
pub mod handler;
pub mod middleware;
pub mod probe;

use axum::{
    error_handling::HandleErrorLayer,
    extract::DefaultBodyLimit,
    http::StatusCode,
    middleware::from_fn_with_state,
    routing::get,
    BoxError, Router,
};
use std::time::Duration;
use tower::{limit::ConcurrencyLimitLayer, timeout::TimeoutLayer, ServiceBuilder};
use tower_http::{compression::CompressionLayer, trace::TraceLayer};

use crate::config::AppConfig;
use crate::store::ItemRepo;
use handler::{
    create_item, delete_item, get_item, health_check, list_items, readiness_check, search_items,
    update_item,
};
use middleware::{api_key_auth, build_cors_layer};
use probe::{probe_handler, rif_load_shedding, LoadTracker};

/// 최대 요청 본문 크기 (64 KiB)
pub const MAX_BODY_SIZE: usize = 64 * 1024;

/// Inbound HTTP Adapter: 라우터 및 고성능/보안 미들웨어 스택 조립
///
/// `ItemRepo` 닫힌 `enum`을 상태로 주입하여 제네릭(`<R>`) 및 터보피쉬(`::<R>`) 없이
/// 정적 디스패치 라우터를 구성합니다.
pub fn create_router(repo: impl Into<ItemRepo>, config: &AppConfig) -> Router {
    let cors = build_cors_layer(config);
    let max_rif = config
        .max_concurrency
        .min(tokio::sync::Semaphore::MAX_PERMITS);
    let load_tracker = LoadTracker::new(max_rif);

    let api_routes = Router::new()
        .route("/api/items", get(list_items).post(create_item))
        .route("/api/items/search", get(search_items))
        .route(
            "/api/items/{id}",
            get(get_item).put(update_item).delete(delete_item),
        )
        .route_layer(from_fn_with_state(config.api_key.clone(), api_key_auth))
        .route_layer(ConcurrencyLimitLayer::new(max_rif.max(1)))
        .route_layer(from_fn_with_state(load_tracker.clone(), rif_load_shedding));

    let probe_route = Router::new()
        .route("/internal/probe", get(probe_handler))
        .with_state(load_tracker);

    Router::new()
        .route("/health", get(health_check))
        .route("/ready", get(readiness_check))
        .merge(api_routes)
        .with_state(repo.into())
        .merge(probe_route)
        .layer(DefaultBodyLimit::max(MAX_BODY_SIZE))
        .layer(
            ServiceBuilder::new()
                .layer(TraceLayer::new_for_http())
                .layer(cors)
                .layer(CompressionLayer::new())
                .layer(HandleErrorLayer::new(|_: BoxError| async {
                    StatusCode::REQUEST_TIMEOUT
                }))
                .layer(TimeoutLayer::new(Duration::from_secs(
                    config.request_timeout_secs,
                ))),
        )
}
