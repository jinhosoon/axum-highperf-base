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
use crate::domain::WritePolicy;
use crate::store::ItemRepo;
use handler::{
    create_item, delete_item, get_item, health_check, list_items, readiness_check, search_items,
    update_item,
};
use middleware::{api_key_auth, build_cors_layer, warmup_write_gate};
use probe::{probe_handler, rif_load_shedding, LoadTracker};

/// 최대 요청 본문 크기 (64 KiB)
pub const MAX_BODY_SIZE: usize = 64 * 1024;

/// Inbound HTTP Adapter: 명시적 `WritePolicy`와 독립 `LoadTracker`로 라우터 조립
pub fn create_router(
    repo: impl Into<ItemRepo>,
    config: &AppConfig,
    write_policy: WritePolicy,
) -> Router {
    let max_rif = config
        .max_concurrency
        .min(tokio::sync::Semaphore::MAX_PERMITS);
    create_router_with_tracker(repo, config, write_policy, LoadTracker::new(max_rif))
}

/// Inbound HTTP Adapter: REST와 gRPC가 **동일한 `LoadTracker` 입구 예산**을 공유할 때 사용
pub fn create_router_with_tracker(
    repo: impl Into<ItemRepo>,
    config: &AppConfig,
    write_policy: WritePolicy,
    load_tracker: LoadTracker,
) -> Router {
    let cors = build_cors_layer(config);
    let max_rif = config
        .max_concurrency
        .min(tokio::sync::Semaphore::MAX_PERMITS);

    let repo = repo.into();
    let api_routes = Router::new()
        .route("/api/items", get(list_items).post(create_item))
        .route("/api/items/search", get(search_items))
        .route(
            "/api/items/{id}",
            get(get_item).put(update_item).delete(delete_item),
        )
        // Axum route_layer runs outer-to-inner in reverse registration order:
        // rif_load_shedding -> ConcurrencyLimit -> api_key_auth -> warmup_write_gate
        .route_layer(from_fn_with_state(repo.clone(), warmup_write_gate))
        .route_layer(from_fn_with_state(write_policy, api_key_auth))
        .route_layer(ConcurrencyLimitLayer::new(max_rif.max(1)))
        .route_layer(from_fn_with_state(load_tracker.clone(), rif_load_shedding));

    let probe_route = Router::new()
        .route("/internal/probe", get(probe_handler))
        .with_state(load_tracker);

    Router::new()
        .route("/health", get(health_check))
        .route("/ready", get(readiness_check))
        .merge(api_routes)
        .with_state(repo)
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
