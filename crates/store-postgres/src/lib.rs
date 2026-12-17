use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use domain::{
    error::AppError,
    model::{
        CreateItem, Item, ItemContent, ItemPage, ItemTitle, PageCursor, PageQuery, ScoredItem,
        SearchQuery, UpdateItem,
    },
    port::ItemRepository,
};
use jiff_sqlx::{Timestamp as SqlxTimestamp, ToSqlx as _};
use sqlx::{
    postgres::{PgConnectOptions, PgPoolOptions, PgRow},
    PgPool, Row,
};
use tokio::sync::Semaphore;
use uuid::Uuid;

static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations");

/// 호스트 CPU 코어 수를 기반으로 PostgreSQL 커넥션 풀 기본 상한 산출 (`(cores * 2).clamp(4, 32)`)
pub fn default_max_connections() -> u32 {
    let cpus = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4);
    cpus.saturating_mul(2).clamp(4, 32) as u32
}

/// PostgreSQL 커넥션 풀 및 쿼리 격리(Bulkhead / Timeout) 설정
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostgresPoolConfig {
    pub max_connections: u32,
    pub min_connections: u32,
    pub acquire_timeout: Duration,
    pub idle_timeout: Duration,
    pub statement_timeout: Duration,
    pub statement_cache_capacity: usize,
    pub search_max_concurrency: usize,
}

impl PostgresPoolConfig {
    pub fn with_max_connections(max_connections: u32) -> Self {
        let clamped_max = max_connections.max(1);
        Self {
            max_connections: clamped_max,
            min_connections: 4.min(clamped_max),
            search_max_concurrency: ((clamped_max as usize) / 2).max(1),
            ..Self::default()
        }
    }

    pub fn resolved_min_connections(&self) -> u32 {
        self.min_connections.min(self.max_connections.max(1))
    }

    pub fn resolved_search_max_concurrency(&self) -> usize {
        let max_conns = self.max_connections.max(1) as usize;
        self.search_max_concurrency.clamp(1, max_conns)
    }
}

impl Default for PostgresPoolConfig {
    fn default() -> Self {
        let max_connections = default_max_connections();
        Self {
            max_connections,
            min_connections: 4.min(max_connections),
            acquire_timeout: Duration::from_secs(3),
            idle_timeout: Duration::from_secs(300),
            statement_timeout: Duration::from_secs(5),
            statement_cache_capacity: 100,
            search_max_concurrency: ((max_connections as usize) / 2).max(1),
        }
    }
}

/// Outbound Adapter: PostgreSQL 16 + GIN Full-Text Search + Keyset Pagination 저장소
#[derive(Debug, Clone)]
pub struct PostgresItemRepository {
    pool: PgPool,
    search_semaphore: Arc<Semaphore>,
    search_acquire_timeout: Duration,
    persist_statements: bool,
}

impl PostgresItemRepository {
    /// 커넥션 풀 생성 (`database_url`에는 자격 증명이 포함될 수 있으므로 절대 로깅하지 않음)
    pub async fn connect(database_url: &str, config: PostgresPoolConfig) -> Result<Self, AppError> {
        let max_conns = config.max_connections.max(1);
        let min_conns = config.resolved_min_connections();
        let search_concurrency = config.resolved_search_max_concurrency();
        let statement_timeout_ms = config.statement_timeout.as_millis().clamp(100, 60_000) as u64;
        let persist_statements = config.statement_cache_capacity > 0;

        // Direct PostgreSQL 연결에서는 startup `options` 파라미터로 `statement_timeout`을 전달한다.
        // 반면 PgBouncer Transaction Pooling(`IGNORE_STARTUP_PARAMETERS=options`)은 세션 상태 오염을 막기 위해
        // startup `options`를 무시하므로, 추가 RTT 없이 PG 서버/Role 기본값(`-c statement_timeout` 또는 `ALTER ROLE`)과
        // PgBouncer `QUERY_TIMEOUT` 2차 백스톱으로 타임아웃을 제어한다.
        let connect_options = PgConnectOptions::from_str(database_url)
            .map_err(map_db_error)?
            .application_name("rust-api")
            .statement_cache_capacity(config.statement_cache_capacity)
            .options([("statement_timeout", format!("{statement_timeout_ms}ms"))]);

        let pool = PgPoolOptions::new()
            .max_connections(max_conns)
            .min_connections(min_conns)
            .acquire_timeout(config.acquire_timeout)
            .idle_timeout(Some(config.idle_timeout))
            .connect_with(connect_options)
            .await
            .map_err(map_db_error)?;

        Ok(Self {
            pool,
            search_semaphore: Arc::new(Semaphore::new(search_concurrency)),
            search_acquire_timeout: config.acquire_timeout,
            persist_statements,
        })
    }

    /// 기존 `PgPool`로부터 저장소 인스턴스 생성 (테스트 또는 커스텀 풀 공유용)
    pub fn from_pool(pool: PgPool) -> Self {
        let defaults = PostgresPoolConfig::default();
        Self {
            pool,
            search_semaphore: Arc::new(Semaphore::new(defaults.resolved_search_max_concurrency())),
            search_acquire_timeout: defaults.acquire_timeout,
            persist_statements: true,
        }
    }

    /// 내부 `PgPool` 참조 반환 (트랜잭션 또는 마이그레이션 제어용)
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// 임베디드 SQLx 마이그레이션 실행
    pub async fn migrate(&self) -> Result<(), AppError> {
        MIGRATOR.run(&self.pool).await.map_err(|err| {
            tracing::error!(error = %err, "failed to apply postgres migrations");
            AppError::Internal("Database migration failed".to_string())
        })
    }

    /// 데이터베이스 연결 및 `items` 스키마 준비 상태 체크 (`SELECT 1 FROM items LIMIT 0`)
    pub async fn health_check(&self) -> Result<(), AppError> {
        sqlx::query("SELECT 1 FROM items LIMIT 0")
            .persistent(self.persist_statements)
            .execute(&self.pool)
            .await
            .map_err(map_db_error)?;
        Ok(())
    }
}

fn row_to_item(row: &PgRow) -> Result<Item, AppError> {
    let id: Uuid = row.try_get("id").map_err(map_db_error)?;
    let raw_name: String = row.try_get("name").map_err(map_db_error)?;
    let raw_description: Option<String> = row.try_get("description").map_err(map_db_error)?;
    let created_at_sqlx: SqlxTimestamp = row.try_get("created_at").map_err(map_db_error)?;

    let title = ItemTitle::try_new(raw_name)?;
    let content = ItemContent::try_new(raw_description.unwrap_or_default())?;

    Ok(Item {
        id,
        title,
        content,
        created_at: created_at_sqlx.to_jiff(),
    })
}

fn map_db_error(err: sqlx::Error) -> AppError {
    if let Some(db_err) = err.as_database_error() {
        let code = db_err.code().unwrap_or_default();
        if code.starts_with("22") || code == "23502" || code == "23503" || code == "23514" {
            return AppError::BadRequest(format!("Invalid database input ({})", code));
        }
        if code == "23505" {
            return AppError::BadRequest("Item already exists".to_string());
        }
        if code == "57014" {
            tracing::warn!(sqlstate = %code, "postgres query cancelled by statement_timeout");
            return AppError::Internal("Database query timed out".to_string());
        }
    }

    if matches!(err, sqlx::Error::RowNotFound) {
        return AppError::NotFound("Item not found".to_string());
    }

    tracing::error!(error = %err, "postgres operation failed");
    AppError::Internal("Database operation failed".to_string())
}

impl ItemRepository for PostgresItemRepository {
    async fn find_page(&self, query: PageQuery) -> Result<ItemPage, AppError> {
        let fetch_limit = i64::try_from(query.limit() + 1)
            .map_err(|_| AppError::BadRequest("Page limit out of range".to_string()))?;

        let rows = match query.cursor() {
            Some(cursor) => {
                sqlx::query(
                    "SELECT id, name, description, created_at \
                     FROM items \
                     WHERE (created_at, id) < ($1, $2) \
                     ORDER BY created_at DESC, id DESC \
                     LIMIT $3",
                )
                .persistent(self.persist_statements)
                .bind(cursor.created_at.to_sqlx())
                .bind(cursor.id)
                .bind(fetch_limit)
                .fetch_all(&self.pool)
                .await
                .map_err(map_db_error)?
            }
            None => {
                sqlx::query(
                    "SELECT id, name, description, created_at \
                     FROM items \
                     ORDER BY created_at DESC, id DESC \
                     LIMIT $1",
                )
                .persistent(self.persist_statements)
                .bind(fetch_limit)
                .fetch_all(&self.pool)
                .await
                .map_err(map_db_error)?
            }
        };

        let has_more = rows.len() > query.limit();
        let mut items = Vec::with_capacity(query.limit().min(rows.len()));
        for row in rows.iter().take(query.limit()) {
            items.push(Arc::new(row_to_item(row)?));
        }

        let next_cursor = if has_more {
            items.last().map(|it| {
                PageCursor {
                    created_at: it.created_at,
                    id: it.id,
                }
                .encode()
            })
        } else {
            None
        };

        Ok(ItemPage {
            items,
            next_cursor,
            has_more,
        })
    }

    async fn find_by_id(&self, id: Uuid) -> Result<Option<Arc<Item>>, AppError> {
        let maybe_row = sqlx::query(
            "SELECT id, name, description, created_at \
             FROM items \
             WHERE id = $1",
        )
        .persistent(self.persist_statements)
        .bind(id)
        .fetch_optional(&self.pool)
        .await
        .map_err(map_db_error)?;

        maybe_row
            .map(|row| row_to_item(&row).map(Arc::new))
            .transpose()
    }

    async fn create(&self, input: CreateItem) -> Result<Arc<Item>, AppError> {
        let item = Item::try_new(input)?;

        let row = sqlx::query(
            "INSERT INTO items (id, name, description, created_at) \
             VALUES ($1, $2, $3, $4) \
             RETURNING id, name, description, created_at",
        )
        .persistent(self.persist_statements)
        .bind(item.id)
        .bind(item.title.as_str())
        .bind(item.content.as_str())
        .bind(item.created_at.to_sqlx())
        .fetch_one(&self.pool)
        .await
        .map_err(map_db_error)?;

        Ok(Arc::new(row_to_item(&row)?))
    }

    async fn update(&self, id: Uuid, input: UpdateItem) -> Result<Arc<Item>, AppError> {
        let mut tx = self.pool.begin().await.map_err(map_db_error)?;

        let maybe_row = sqlx::query(
            "SELECT id, name, description, created_at \
             FROM items \
             WHERE id = $1 \
             FOR UPDATE",
        )
        .persistent(self.persist_statements)
        .bind(id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_db_error)?;

        let Some(row) = maybe_row else {
            return Err(AppError::NotFound(format!("Item with id '{}' not found", id)));
        };

        let mut item = row_to_item(&row)?;
        item.apply_update(input)?;

        let updated_row = sqlx::query(
            "UPDATE items \
             SET name = $2, description = $3 \
             WHERE id = $1 \
             RETURNING id, name, description, created_at",
        )
        .persistent(self.persist_statements)
        .bind(item.id)
        .bind(item.title.as_str())
        .bind(item.content.as_str())
        .fetch_one(&mut *tx)
        .await
        .map_err(map_db_error)?;

        tx.commit().await.map_err(map_db_error)?;
        Ok(Arc::new(row_to_item(&updated_row)?))
    }

    async fn delete(&self, id: Uuid) -> Result<(), AppError> {
        let result = sqlx::query("DELETE FROM items WHERE id = $1")
            .persistent(self.persist_statements)
            .bind(id)
            .execute(&self.pool)
            .await
            .map_err(map_db_error)?;

        if result.rows_affected() == 0 {
            return Err(AppError::NotFound(format!("Item with id '{}' not found", id)));
        }

        Ok(())
    }

    async fn search(&self, query: SearchQuery) -> Result<Vec<ScoredItem>, AppError> {
        let permit = match tokio::time::timeout(
            self.search_acquire_timeout,
            Arc::clone(&self.search_semaphore).acquire_owned(),
        )
        .await
        {
            Ok(Ok(permit)) => permit,
            Ok(Err(_closed)) => {
                return Err(AppError::Internal(
                    "Search concurrency limiter closed".to_string(),
                ));
            }
            Err(_elapsed) => {
                tracing::warn!(
                    timeout_ms = self.search_acquire_timeout.as_millis() as u64,
                    "search bulkhead concurrency limit saturated"
                );
                return Err(AppError::TooManyRequests(
                    "Search concurrency limit reached; please retry".to_string(),
                ));
            }
        };

        let limit = i64::try_from(query.limit())
            .map_err(|_| AppError::BadRequest("Search limit out of range".to_string()))?;
        let pool = self.pool.clone();
        let persist_statements = self.persist_statements;

        // 호출자 Future가 취소(drop)되어도 DB 쿼리가 끝날 때까지 OwnedSemaphorePermit과 풀 커넥션 수명을 묶는다.
        tokio::spawn(async move {
            let _search_permit = permit;
            let rows = sqlx::query(
                "SELECT \
                     id, \
                     name, \
                     description, \
                     created_at, \
                     ts_rank(search_tsv, websearch_to_tsquery('english', $1), 1)::float8 AS score \
                 FROM items \
                 WHERE search_tsv @@ websearch_to_tsquery('english', $1) \
                 ORDER BY score DESC, created_at DESC, id DESC \
                 LIMIT $2",
            )
            .persistent(persist_statements)
            .bind(query.query())
            .bind(limit)
            .fetch_all(&pool)
            .await
            .map_err(map_db_error)?;

            let mut results = Vec::with_capacity(rows.len());
            for row in &rows {
                let item = Arc::new(row_to_item(row)?);
                let score: f64 = row.try_get("score").map_err(map_db_error)?;
                results.push(ScoredItem { item, score });
            }

            Ok(results)
        })
        .await
        .map_err(|err| {
            tracing::error!(error = %err, "postgres search task failed unexpectedly");
            AppError::Internal("Database operation failed".to_string())
        })?
    }
}

#[cfg(test)]
#[path = "../tests/internal/unit.rs"]
mod tests;
