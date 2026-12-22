use std::sync::Arc;

use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    Json,
};
use jiff::Timestamp;
use serde::Deserialize;
use uuid::Uuid;

use crate::domain::model::{CreateItem, Item, ItemPage, PageQuery, ScoredItem, SearchQuery, UpdateItem};
use crate::http::error::HttpError;
use crate::store::{ItemRepo, ReadinessStatus};

/// 검색 쿼리 파라미터 DTO (`GET /api/items/search?q=...&limit=...`)
#[derive(Debug, Deserialize)]
pub struct SearchParams {
    pub q: String,
    pub limit: Option<usize>,
}

/// Keyset(Cursor) 페이징 파라미터 DTO (`GET /api/items?limit=20&cursor=...`)
#[derive(Debug, Deserialize)]
pub struct ListParams {
    pub limit: Option<usize>,
    pub cursor: Option<String>,
}

// ─── Health Check ────────────────────────────────────────────

/// Liveness 프로브 엔드포인트 (프로세스/HTTP 생존 확인; DB 장애로 인한 불필요한 재시작 루프 방지)
pub async fn health_check() -> Json<serde_json::Value> {
    Json(serde_json::json!({
        "status": "healthy",
        "timestamp": Timestamp::now().to_string(),
    }))
}

/// Readiness 프로브 엔드포인트 (초기 코퍼스 워밍업 완료 및 검색 엔진 준비 상태 검증)
pub async fn readiness_check(State(repo): State<ItemRepo>) -> (StatusCode, Json<serde_json::Value>) {
    let timestamp = Timestamp::now().to_string();
    match repo.readiness() {
        ReadinessStatus::Ready { indexed_items } => (
            StatusCode::OK,
            Json(serde_json::json!({
                "status": "ready",
                "backend": repo.backend_name(),
                "indexed_items": indexed_items,
                "timestamp": timestamp,
            })),
        ),
        ReadinessStatus::WarmingUp { indexed_items } => {
            tracing::warn!(
                backend = repo.backend_name(),
                indexed_items,
                "readiness probe: search engine still warming up"
            );
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(serde_json::json!({
                    "status": "warming_up",
                    "backend": repo.backend_name(),
                    "indexed_items": indexed_items,
                    "timestamp": timestamp,
                })),
            )
        }
    }
}

// ─── CRUD & Search Handlers (`enum ItemRepo` 닫힌 다형성) ────

/// Keyset(Cursor) 페이징 아이템 조회 (`(created_at DESC, id DESC)`)
pub async fn list_items(
    State(repo): State<ItemRepo>,
    Query(params): Query<ListParams>,
) -> Result<Json<ItemPage>, HttpError> {
    let query = PageQuery::try_new(params.limit, params.cursor.as_deref())?;
    let page = repo.find_page(query).await?;
    Ok(Json(page))
}

/// 역색인 + Okapi BM25 랭킹 검색
pub async fn search_items(
    State(repo): State<ItemRepo>,
    Query(params): Query<SearchParams>,
) -> Result<Json<Vec<ScoredItem>>, HttpError> {
    let query = SearchQuery::try_new(&params.q, params.limit)?;
    let results = repo.search(query).await?;
    Ok(Json(results))
}

/// 단일 아이템 조회
pub async fn get_item(
    State(repo): State<ItemRepo>,
    Path(id): Path<Uuid>,
) -> Result<Json<Arc<Item>>, HttpError> {
    repo.find_by_id(id)
        .await?
        .map(Json)
        .ok_or_else(|| crate::domain::error::AppError::NotFound(format!("Item with id '{}' not found", id)).into())
}

/// 아이템 생성
pub async fn create_item(
    State(repo): State<ItemRepo>,
    Json(input): Json<CreateItem>,
) -> Result<(StatusCode, Json<Arc<Item>>), HttpError> {
    let item = repo.create(input).await?;
    tracing::info!(id = %item.id, "Item created");
    Ok((StatusCode::CREATED, Json(item)))
}

/// 아이템 수정 (부분 업데이트)
pub async fn update_item(
    State(repo): State<ItemRepo>,
    Path(id): Path<Uuid>,
    Json(input): Json<UpdateItem>,
) -> Result<Json<Arc<Item>>, HttpError> {
    let item = repo.update(id, input).await?;
    tracing::info!(id = %id, "Item updated");
    Ok(Json(item))
}

/// 아이템 삭제
pub async fn delete_item(
    State(repo): State<ItemRepo>,
    Path(id): Path<Uuid>,
) -> Result<StatusCode, HttpError> {
    repo.delete(id).await?;
    tracing::info!(id = %id, "Item deleted");
    Ok(StatusCode::NO_CONTENT)
}
