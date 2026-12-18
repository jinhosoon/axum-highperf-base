use std::collections::HashSet;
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
use jiff::Timestamp;
use sqlx::{
    error::ErrorKind,
    mysql::{MySqlConnectOptions, MySqlDatabaseError, MySqlPoolOptions, MySqlRow},
    MySqlPool, Row,
};
use time::OffsetDateTime;
use tokio::sync::Semaphore;
use uuid::Uuid;

static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations");

/// InnoDB 기본 영문 불용어(`INFORMATION_SCHEMA.INNODB_FT_DEFAULT_STOPWORD`) 중 3자 이상 목록
///
/// 1~2자 토큰은 기본 `innodb_ft_min_token_size = 3`으로 이미 색인에서 제외되므로,
/// Boolean Mode `+token` 질의 시 인덱스 미존재 불용어로 인해 0건이 되는 현상을 방지합니다.
const INNODB_STOPWORDS_LEN3_PLUS: &[&str] = &[
    "about", "are", "com", "for", "from", "how", "that", "the", "this", "und", "was", "what",
    "when", "where", "who", "will", "with", "www",
];

/// 호스트 CPU 코어 수를 기반으로 MySQL 커넥션 풀 기본 상한 산출 (`(cores * 2).clamp(4, 32)`)
pub fn default_max_connections() -> u32 {
    let cpus = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4);
    cpus.saturating_mul(2).clamp(4, 32) as u32
}

/// MySQL 커넥션 풀 및 쿼리 격리(Bulkhead / Timeout) 설정
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MysqlPoolConfig {
    pub max_connections: u32,
    pub min_connections: u32,
    pub acquire_timeout: Duration,
    pub idle_timeout: Duration,
    pub statement_timeout: Duration,
    pub statement_cache_capacity: usize,
    pub search_max_concurrency: usize,
}

impl MysqlPoolConfig {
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

impl Default for MysqlPoolConfig {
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

/// Outbound Adapter: MySQL 8.4 InnoDB + FULLTEXT Boolean Search + Keyset Pagination 저장소
#[derive(Debug, Clone)]
pub struct MysqlItemRepository {
    pool: MySqlPool,
    search_semaphore: Arc<Semaphore>,
    search_acquire_timeout: Duration,
    persist_statements: bool,
}

impl MysqlItemRepository {
    /// 커넥션 풀 생성 (`database_url`에는 자격 증명이 포함될 수 있으므로 절대 로깅하지 않음)
    pub async fn connect(database_url: &str, config: MysqlPoolConfig) -> Result<Self, AppError> {
        let max_conns = config.max_connections.max(1);
        let min_conns = config.resolved_min_connections();
        let search_concurrency = config.resolved_search_max_concurrency();
        let statement_timeout_ms = config.statement_timeout.as_millis().clamp(100, 60_000) as u64;
        let lock_wait_timeout_secs = statement_timeout_ms.div_ceil(1_000).clamp(1, 60);
        let persist_statements = config.statement_cache_capacity > 0;

        let connect_options = MySqlConnectOptions::from_str(database_url)
            .map_err(map_db_error)?
            .statement_cache_capacity(config.statement_cache_capacity);

        // MySQL은 SELECT 전용 `max_execution_time`과 DML 락 대기 `innodb_lock_wait_timeout`이 분리되어 있어
        // 물리 커넥션 수립 시 세션 변수 두 개를 함께 고정한다.
        let session_timeout_sql = format!(
            "SET SESSION max_execution_time = {statement_timeout_ms}, innodb_lock_wait_timeout = {lock_wait_timeout_secs}"
        );

        let pool = MySqlPoolOptions::new()
            .max_connections(max_conns)
            .min_connections(min_conns)
            .acquire_timeout(config.acquire_timeout)
            .idle_timeout(Some(config.idle_timeout))
            .after_connect(move |conn, _meta| {
                let sql = session_timeout_sql.clone();
                Box::pin(async move {
                    sqlx::query(&sql).execute(conn).await?;
                    Ok(())
                })
            })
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

    /// 기존 `MySqlPool`로부터 저장소 인스턴스 생성 (테스트 또는 커스텀 풀 공유용)
    pub fn from_pool(pool: MySqlPool) -> Self {
        let defaults = MysqlPoolConfig::default();
        Self {
            pool,
            search_semaphore: Arc::new(Semaphore::new(defaults.resolved_search_max_concurrency())),
            search_acquire_timeout: defaults.acquire_timeout,
            persist_statements: true,
        }
    }

    /// 내부 `MySqlPool` 참조 반환 (트랜잭션 또는 마이그레이션 제어용)
    pub fn pool(&self) -> &MySqlPool {
        &self.pool
    }

    /// 임베디드 SQLx 마이그레이션 실행
    pub async fn migrate(&self) -> Result<(), AppError> {
        MIGRATOR.run(&self.pool).await.map_err(|err| {
            tracing::error!(error = %err, "failed to apply mysql migrations");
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

/// MySQL `DATETIME(6)` 정밀도와 일치하도록 타임스탬프를 마이크로초 단위로 절삭
pub fn truncate_to_micros(ts: Timestamp) -> Result<Timestamp, AppError> {
    Timestamp::from_microsecond(ts.as_microsecond())
        .map_err(|_| AppError::Internal("Timestamp out of range".to_string()))
}

fn jiff_to_offset_datetime(ts: Timestamp) -> Result<OffsetDateTime, AppError> {
    let nanos = i128::from(ts.as_microsecond()) * 1_000;
    OffsetDateTime::from_unix_timestamp_nanos(nanos)
        .map_err(|_| AppError::BadRequest("Timestamp out of supported MySQL range".to_string()))
}

fn offset_datetime_to_jiff(dt: OffsetDateTime) -> Result<Timestamp, AppError> {
    let micros = i64::try_from(dt.unix_timestamp_nanos() / 1_000)
        .map_err(|_| AppError::Internal("Timestamp out of range".to_string()))?;
    Timestamp::from_microsecond(micros)
        .map_err(|_| AppError::Internal("Timestamp out of range".to_string()))
}

/// 사용자 검색어를 InnoDB `FULLTEXT` Boolean Mode(`+token`) 질의로 안전하게 변환
///
/// MySQL 8.4 InnoDB 내장 FULLTEXT 파서(`INNODB_FT_INDEX_CACHE` 실측 기준)는
/// 밑줄(`_`)은 단어 문자로 유지하지만(`quantum_field` → 1토큰), MyISAM과 달리
/// 아포스트로피(`'`)는 토큰 구분자로 처리합니다(`O'Reilly` → `reilly`, `don't` → `don`, `foo'bar` → `foo`, `bar`).
/// 따라서 영숫자와 `_`만 유지하고 `'` 및 Boolean 연산자(`+`, `-`, `*`, `@`, `>`, `<`, `(`, `)`, `~`, `"`)·구두점을
/// 분리한 뒤, InnoDB 기본 최소 토큰 길이(`3`) 미만 단어와 불용어를 걸러내어 `None` 또는 `+token` 문자열을 반환합니다.
pub fn build_boolean_fts_query(raw: &str) -> Option<String> {
    let mut seen = HashSet::new();
    let mut terms = Vec::new();

    for token in raw.split(|c: char| !(c.is_alphanumeric() || c == '_')) {
        if token.chars().count() < 3 {
            continue;
        }
        let lower = token.to_ascii_lowercase();
        if INNODB_STOPWORDS_LEN3_PLUS.contains(&lower.as_str()) {
            continue;
        }
        if seen.insert(lower.clone()) {
            terms.push(format!("+{lower}"));
        }
    }

    if terms.is_empty() {
        None
    } else {
        Some(terms.join(" "))
    }
}

fn row_to_item(row: &MySqlRow) -> Result<Item, AppError> {
    let id: Uuid = row.try_get("id").map_err(map_db_error)?;
    let raw_name: String = row.try_get("name").map_err(map_db_error)?;
    let raw_description: Option<String> = row.try_get("description").map_err(map_db_error)?;
    let created_at_dt: OffsetDateTime = row.try_get("created_at").map_err(map_db_error)?;

    let title = ItemTitle::try_new(raw_name)?;
    let content = ItemContent::try_new(raw_description.unwrap_or_default())?;

    Ok(Item {
        id,
        title,
        content,
        created_at: offset_datetime_to_jiff(created_at_dt)?,
    })
}

fn map_db_error(err: sqlx::Error) -> AppError {
    if let Some(db_err) = err.as_database_error() {
        match db_err.kind() {
            ErrorKind::UniqueViolation => {
                return AppError::BadRequest("Item already exists".to_string());
            }
            ErrorKind::NotNullViolation
            | ErrorKind::ForeignKeyViolation
            | ErrorKind::CheckViolation => {
                return AppError::BadRequest(format!(
                    "Invalid database input ({})",
                    db_err.code().unwrap_or_default()
                ));
            }
            _ => {}
        }

        if let Some(mysql_err) = db_err.try_downcast_ref::<MySqlDatabaseError>() {
            let number = mysql_err.number();
            if number == 3024 || number == 1969 {
                tracing::warn!(mysql_error = number, "mysql query cancelled by max_execution_time");
                return AppError::Internal("Database query timed out".to_string());
            }
            if number == 1205 || number == 1213 {
                tracing::warn!(mysql_error = number, "mysql innodb lock timeout or deadlock");
                return AppError::Internal("Database operation timed out".to_string());
            }
            if number == 1406 || db_err.code().as_deref().is_some_and(|c| c.starts_with("22")) {
                return AppError::BadRequest(format!("Invalid database input ({number})"));
            }
        }
    }

    if matches!(err, sqlx::Error::RowNotFound) {
        return AppError::NotFound("Item not found".to_string());
    }

    tracing::error!(error = %err, "mysql operation failed");
    AppError::Internal("Database operation failed".to_string())
}

impl ItemRepository for MysqlItemRepository {
    async fn find_page(&self, query: PageQuery) -> Result<ItemPage, AppError> {
        let fetch_limit = i64::try_from(query.limit() + 1)
            .map_err(|_| AppError::BadRequest("Page limit out of range".to_string()))?;

        let rows = match query.cursor() {
            Some(cursor) => {
                let cursor_dt = jiff_to_offset_datetime(cursor.created_at)?;
                sqlx::query(
                    "SELECT id, name, description, created_at \
                     FROM items \
                     WHERE (created_at < ? OR (created_at = ? AND id < ?)) \
                     ORDER BY created_at DESC, id DESC \
                     LIMIT ?",
                )
                .persistent(self.persist_statements)
                .bind(cursor_dt)
                .bind(cursor_dt)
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
                     LIMIT ?",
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
             WHERE id = ?",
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
        let mut item = Item::try_new(input)?;
        item.created_at = truncate_to_micros(item.created_at)?;
        let created_at_dt = jiff_to_offset_datetime(item.created_at)?;

        // MySQL 8.4 `INSERT`는 PostgreSQL `RETURNING`이 없으므로, DATETIME(6) 정밀도로 절삭한
        // 타임스탬프를 삽입하고 검증 완료된 도메인 엔티티를 그대로 반환합니다.
        sqlx::query(
            "INSERT INTO items (id, name, description, created_at) \
             VALUES (?, ?, ?, ?)",
        )
        .persistent(self.persist_statements)
        .bind(item.id)
        .bind(item.title.as_str())
        .bind(item.content.as_str())
        .bind(created_at_dt)
        .execute(&self.pool)
        .await
        .map_err(map_db_error)?;

        Ok(Arc::new(item))
    }

    async fn update(&self, id: Uuid, input: UpdateItem) -> Result<Arc<Item>, AppError> {
        let mut tx = self.pool.begin().await.map_err(map_db_error)?;

        let maybe_row = sqlx::query(
            "SELECT id, name, description, created_at \
             FROM items \
             WHERE id = ? \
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

        sqlx::query(
            "UPDATE items \
             SET name = ?, description = ? \
             WHERE id = ?",
        )
        .persistent(self.persist_statements)
        .bind(item.title.as_str())
        .bind(item.content.as_str())
        .bind(item.id)
        .execute(&mut *tx)
        .await
        .map_err(map_db_error)?;

        tx.commit().await.map_err(map_db_error)?;
        Ok(Arc::new(item))
    }

    async fn delete(&self, id: Uuid) -> Result<(), AppError> {
        let result = sqlx::query("DELETE FROM items WHERE id = ?")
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
        let Some(boolean_query) = build_boolean_fts_query(query.query()) else {
            return Ok(Vec::new());
        };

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
                    "mysql search bulkhead concurrency limit saturated"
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

        // 호출자 Future가 취소(drop)되어도 MySQL 쿼리가 끝날 때까지 OwnedSemaphorePermit과 풀 커넥션 수명을 묶는다.
        tokio::spawn(async move {
            let _search_permit = permit;
            let rows = sqlx::query(
                "SELECT \
                     id, \
                     name, \
                     description, \
                     created_at, \
                     CAST(MATCH(name, description) AGAINST (? IN BOOLEAN MODE) AS DOUBLE) AS score \
                 FROM items \
                 WHERE MATCH(name, description) AGAINST (? IN BOOLEAN MODE) \
                 ORDER BY score DESC, created_at DESC, id DESC \
                 LIMIT ?",
            )
            .persistent(persist_statements)
            .bind(&boolean_query)
            .bind(&boolean_query)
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
            tracing::error!(error = %err, "mysql search task failed unexpectedly");
            AppError::Internal("Database operation failed".to_string())
        })?
    }
}

#[cfg(test)]
#[path = "../tests/internal/unit.rs"]
mod tests;
