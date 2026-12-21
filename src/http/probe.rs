use axum::{
    extract::{Request, State},
    http::StatusCode,
    middleware::Next,
    response::{IntoResponse, Response},
    Json,
};
use serde_json::json;

pub use crate::domain::{LoadTracker, ProbeSnapshot, RifGuard};

/// Fail-fast HTTP admission control middleware returning `503` above `max_rif`.
pub async fn rif_load_shedding(
    State(tracker): State<LoadTracker>,
    req: Request,
    next: Next,
) -> Response {
    let Some(_guard) = tracker.try_acquire() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({
                "error": "Service overloaded: max in-flight limit reached"
            })),
        )
            .into_response();
    };

    next.run(req).await
}

/// Lightweight probe handler exposing real-time RIF and EMA latency (`GET /internal/probe`).
pub async fn probe_handler(State(tracker): State<LoadTracker>) -> Json<ProbeSnapshot> {
    Json(tracker.snapshot())
}
