use axum::{
    extract::{Request, State},
    http::{header, HeaderValue, Method},
    middleware::Next,
    response::Response,
};
use tower_http::cors::{AllowOrigin, CorsLayer};

use crate::config::AppConfig;
use crate::domain::{error::AppError, WritePolicy};
use crate::http::error::HttpError;

/// ALLOWED_ORIGINS 설정을 기반으로 최소 권한 CORS 레이어 생성
pub fn build_cors_layer(config: &AppConfig) -> CorsLayer {
    let origins: Vec<HeaderValue> = config
        .allowed_origins
        .iter()
        .filter_map(|s| HeaderValue::from_str(s.trim()).ok())
        .collect();

    let allow_origin = if origins.is_empty() {
        AllowOrigin::list([
            HeaderValue::from_static("http://localhost:3000"),
            HeaderValue::from_static("http://localhost:8080"),
        ])
    } else {
        AllowOrigin::list(origins)
    };

    CorsLayer::new()
        .allow_origin(allow_origin)
        .allow_methods([Method::GET, Method::POST, Method::PUT, Method::DELETE])
        .allow_headers([
            header::CONTENT_TYPE,
            header::AUTHORIZATION,
            header::HeaderName::from_static("x-api-key"),
        ])
}

pub use crate::domain::constant_time_eq;

/// 쓰기 작업(POST/PUT/DELETE) 시 명시적 `WritePolicy` 기반 인증 검증 (기본 Fail-closed)
pub async fn api_key_auth(
    State(write_policy): State<WritePolicy>,
    req: Request,
    next: Next,
) -> Result<Response, HttpError> {
    if matches!(*req.method(), Method::POST | Method::PUT | Method::DELETE) {
        let provided = req
            .headers()
            .get("x-api-key")
            .and_then(|v| v.to_str().ok())
            .or_else(|| {
                req.headers()
                    .get(header::AUTHORIZATION)
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.strip_prefix("Bearer "))
            });

        if !write_policy.is_authorized(provided) {
            return Err(AppError::Unauthorized("Invalid or missing API key".to_string()).into());
        }
    }
    Ok(next.run(req).await)
}
