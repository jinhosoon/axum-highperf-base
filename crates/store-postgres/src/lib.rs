use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

#[cfg(any(test, feature = "test-utils"))]
pub mod testing;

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
    Executor as _, PgPool, Row,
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
}

impl PostgresItemRepository {
    /// 커넥션 풀 생성 (`database_url`에는 자격 증명이 포함될 수 있으므로 절대 로깅하지 않음)
    pub async fn connect(database_url: &str, config: PostgresPoolConfig) -> Result<Self, AppError> {
        let max_conns = config.max_connections.max(1);
        let min_conns = config.resolved_min_connections();
        let search_concurrency = config.resolved_search_max_concurrency();
        let statement_timeout_ms = config.statement_timeout.as_millis().clamp(100, 60_000) as u64;

        let connect_options = PgConnectOptions::from_str(database_url)
            .map_err(map_db_error)?
            .application_name("rust-api");

        let pool = PgPoolOptions::new()
            .max_connections(max_conns)
            .min_connections(min_conns)
            .acquire_timeout(config.acquire_timeout)
            .idle_timeout(Some(config.idle_timeout))
            .after_connect(move |conn, _meta| {
                let sql = format!("SET statement_timeout = '{}ms'", statement_timeout_ms);
                Box::pin(async move {
                    conn.execute(sql.as_str()).await?;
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
        })
    }

    /// 기존 `PgPool`로부터 저장소 인스턴스 생성 (테스트 또는 커스텀 풀 공유용)
    pub fn from_pool(pool: PgPool) -> Self {
        let defaults = PostgresPoolConfig::default();
        Self {
            pool,
            search_semaphore: Arc::new(Semaphore::new(defaults.resolved_search_max_concurrency())),
            search_acquire_timeout: defaults.acquire_timeout,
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

    /// 데이터베이스 헬스 체크 (`SELECT 1`)
    pub async fn health_check(&self) -> Result<(), AppError> {
        sqlx::query("SELECT 1")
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
        let _search_permit = match tokio::time::timeout(
            self.search_acquire_timeout,
            self.search_semaphore.acquire(),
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
        .bind(query.query())
        .bind(limit)
        .fetch_all(&self.pool)
        .await
        .map_err(map_db_error)?;

        let mut results = Vec::with_capacity(rows.len());
        for row in &rows {
            let item = Arc::new(row_to_item(row)?);
            let score: f64 = row.try_get("score").map_err(map_db_error)?;
            results.push(ScoredItem { item, score });
        }

        Ok(results)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Milestone 1 실제 arXiv 100k 데이터셋에서 추출한 원문 논문 5건 (더미 데이터 생성 금지 원칙 준수)
    const REAL_ARXIV_PAPERS: [(&str, &str); 5] = [
        (
            "Calculation of prompt diphoton production cross sections at Tevatron and LHC energies",
            "A fully differential calculation in perturbative quantum chromodynamics is presented for the production of massive photon pairs at hadron colliders. All next-to-leading order perturbative contributions from quark-antiquark, gluon-(anti)quark, and gluon-gluon subprocesses are included, as well as all-orders resummation of initial-state gluon radiation valid at next-to-next-to-leading logarithmic accuracy. The region of phase space is specified in which the calculation is most reliable. Good agreement is demonstrated with data from the Fermilab Tevatron, and predictions are made for more detailed tests with CDF and DO data. Predictions are shown for distributions of diphoton pairs produced at the energy of the Large Hadron Collider (LHC). Distributions of the diphoton pairs from the decay of a Higgs boson are contrasted with those produced from QCD processes at the LHC, showing that enhanced sensitivity to the signal can be obtained with judicious selection of events.",
        ),
        (
            "Sparsity-certifying Graph Decompositions",
            "We describe a new algorithm, the $(k,\\ell)$-pebble game with colors, and use it obtain a characterization of the family of $(k,\\ell)$-sparse graphs and algorithmic solutions to a family of problems concerning tree decompositions of graphs. Special instances of sparse graphs appear in rigidity theory and have received increased attention in recent years. In particular, our colored pebbles generalize and strengthen the previous results of Lee and Streinu and give a new proof of the Tutte-Nash-Williams characterization of arboricity. We also present a new decomposition that certifies sparsity based on the $(k,\\ell)$-pebble game with colors. Our work also exposes connections between pebble game algorithms and previous sparse graph algorithms by Gabow, Gabow and Westermann and Hendrickson.",
        ),
        (
            "Polymer Quantum Mechanics and its Continuum Limit",
            "A rather non-standard quantum representation of the canonical commutation relations of quantum mechanics systems, known as the polymer representation has gained some attention in recent years, due to its possible relation with Planck scale physics. In particular, this approach has been followed in a symmetric sector of loop quantum cosmology. Here we explore different aspects of the relation between the ordinary Schroedinger theory and the polymer description. The paper has two parts. In the first one, we derive the polymer quantum mechanics starting from the ordinary Schroedinger theory and show that the polymer description arises as an appropriate limit. In the second part we consider the continuum limit of this theory, namely, the reverse process in which one starts from the discrete theory and tries to recover back the ordinary Schroedinger quantum mechanics. We consider several examples of interest, including the harmonic oscillator, the free particle and a simple cosmological model.",
        ),
        (
            "Partial cubes: structures, characterizations, and constructions",
            "Partial cubes are isometric subgraphs of hypercubes. Structures on a graph defined by means of semicubes, and Djokovi\\'{c}'s and Winkler's relations play an important role in the theory of partial cubes. These structures are employed in the paper to characterize bipartite graphs and partial cubes of arbitrary dimension. New characterizations are established and new proofs of some known results are given. The operations of Cartesian product and pasting, and expansion and contraction processes are utilized in the paper to construct new partial cubes from old ones. In particular, the isometric and lattice dimensions of finite partial cubes obtained by means of these operations are calculated.",
        ),
        (
            "Origin of adaptive mutants: a quantum measurement?",
            "This is a supplement to the paper arXiv:q-bio/0701050, containing the text of correspondence sent to Nature in 1990.",
        ),
    ];

    #[test]
    fn default_pool_config_has_bounded_settings() {
        let cfg = PostgresPoolConfig::default();
        let expected_max = default_max_connections();
        assert!((4..=32).contains(&expected_max));
        assert_eq!(cfg.max_connections, expected_max);
        assert_eq!(cfg.min_connections, 4.min(expected_max));
        assert_eq!(cfg.acquire_timeout, Duration::from_secs(3));
        assert_eq!(cfg.idle_timeout, Duration::from_secs(300));
        assert_eq!(cfg.statement_timeout, Duration::from_secs(5));
        assert_eq!(
            cfg.resolved_search_max_concurrency(),
            ((expected_max as usize) / 2).max(1)
        );
    }

    #[test]
    fn pool_config_clamps_min_and_search_concurrency() {
        let cfg = PostgresPoolConfig::with_max_connections(2);
        assert_eq!(cfg.max_connections, 2);
        assert_eq!(cfg.resolved_min_connections(), 2);
        assert_eq!(cfg.resolved_search_max_concurrency(), 1);

        let mut custom = PostgresPoolConfig::with_max_connections(12);
        custom.search_max_concurrency = 99;
        assert_eq!(custom.resolved_search_max_concurrency(), 12);

        let zero_cfg = PostgresPoolConfig::with_max_connections(0);
        assert_eq!(zero_cfg.max_connections, 1);
        assert_eq!(zero_cfg.resolved_min_connections(), 1);
        assert_eq!(zero_cfg.resolved_search_max_concurrency(), 1);
    }

    #[test]
    fn isolated_search_path_url_preserves_query_params_and_parses_in_sqlx() {
        let plain = testing::append_search_path_to_url(
            "postgres://app:pass@127.0.0.1:5432/items",
            "test_schema_1",
        );
        assert_eq!(
            plain,
            "postgres://app:pass@127.0.0.1:5432/items?options=-c%20search_path%3Dtest_schema_1"
        );
        assert!(PgConnectOptions::from_str(&plain).is_ok());

        let with_params = testing::append_search_path_to_url(
            "postgres://app:pass@127.0.0.1:5432/items?sslmode=disable",
            "test_schema_2",
        );
        assert_eq!(
            with_params,
            "postgres://app:pass@127.0.0.1:5432/items?sslmode=disable&options=-c%20search_path%3Dtest_schema_2"
        );
        assert!(PgConnectOptions::from_str(&with_params).is_ok());
    }

    #[test]
    fn sqlx_error_maps_row_not_found_and_connection_errors() {
        assert_eq!(
            map_db_error(sqlx::Error::RowNotFound),
            AppError::NotFound("Item not found".to_string())
        );

        let internal = map_db_error(sqlx::Error::PoolTimedOut);
        assert_eq!(
            internal,
            AppError::Internal("Database operation failed".to_string())
        );
    }

    #[test]
    fn migration_sql_contains_expected_gin_and_keyset_ddl() {
        let ddl = include_str!("../migrations/0001_create_items.sql");
        assert!(ddl.contains("GENERATED ALWAYS AS"));
        assert!(ddl.contains("idx_items_created_id"));
        assert!(ddl.contains("idx_items_search_tsv_gin"));
        assert!(ddl.contains("USING GIN (search_tsv)"));

        let tune_ddl = include_str!("../migrations/0002_tune_fts_storage.sql");
        assert!(tune_ddl.contains("SET STORAGE MAIN"));
        assert!(tune_ddl.contains("COMPRESSION lz4"));
    }

    #[tokio::test]
    #[ignore = "requires live PostgreSQL instance configured via DATABASE_URL"]
    async fn live_postgres_crud_keyset_and_gin_search_with_real_arxiv_papers() {
        testing::with_isolated_postgres(|ctx| async move {
            let repo = &ctx.repo;
            repo.health_check().await.expect("health check passes");
            let initial = repo
                .find_page(PageQuery::try_new(Some(10), None).unwrap())
                .await
                .expect("initial find_page");
            assert!(
                initial.items.is_empty() && !initial.has_more,
                "isolated schema must start empty regardless of public.items rows"
            );

            let mut created_ids = Vec::with_capacity(REAL_ARXIV_PAPERS.len());
            for (title, content) in REAL_ARXIV_PAPERS {
                let item = repo
                    .create(CreateItem {
                        title: title.to_string(),
                        content: content.to_string(),
                    })
                    .await
                    .expect("create real arxiv paper");
                created_ids.push(item.id);
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let seeded = repo
                .find_page(PageQuery::try_new(Some(10), None).unwrap())
                .await
                .expect("find_page 5");
            assert_eq!(seeded.items.len(), 5);
            assert!(!seeded.has_more);

            let first = repo
                .find_by_id(created_ids[0])
                .await
                .expect("find_by_id query")
                .expect("created paper exists");
            assert_eq!(first.title.as_str(), REAL_ARXIV_PAPERS[0].0);

            // Partial update preserves content when only title changes, and returns exact updated Item
            let updated_title =
                "Calculation of prompt diphoton production cross sections (Tevatron/LHC)";
            let updated = repo
                .update(
                    created_ids[0],
                    UpdateItem {
                        title: Some(updated_title.to_string()),
                        content: None,
                    },
                )
                .await
                .expect("partial update");
            assert_eq!(updated.title.as_str(), updated_title);
            assert_eq!(updated.content.as_str(), REAL_ARXIV_PAPERS[0].1);

            // Exhaustive Keyset pagination across all 3 pages (2 + 2 + 1) inside isolated schema
            let page1 = repo
                .find_page(PageQuery::try_new(Some(2), None).unwrap())
                .await
                .expect("find_page 1");
            assert_eq!(page1.items.len(), 2);
            assert!(page1.has_more);
            let cursor1 = page1.next_cursor.as_deref().expect("page1 next_cursor");
            assert_eq!(page1.items[0].id, created_ids[4]);
            assert_eq!(page1.items[1].id, created_ids[3]);

            let page2 = repo
                .find_page(PageQuery::try_new(Some(2), Some(cursor1)).unwrap())
                .await
                .expect("find_page 2");
            assert_eq!(page2.items.len(), 2);
            assert!(page2.has_more);
            let cursor2 = page2.next_cursor.as_deref().expect("page2 next_cursor");
            assert_eq!(page2.items[0].id, created_ids[2]);
            assert_eq!(page2.items[1].id, created_ids[1]);

            let page3 = repo
                .find_page(PageQuery::try_new(Some(2), Some(cursor2)).unwrap())
                .await
                .expect("find_page 3");
            assert_eq!(page3.items.len(), 1);
            assert_eq!(page3.items[0].id, created_ids[0]);
            assert!(!page3.has_more);
            assert!(page3.next_cursor.is_none());

            // GIN Full-Text Search with English stemming & setweight('A') title boost
            let quantum_hits = repo
                .search(SearchQuery::try_new("quantum", Some(10)).unwrap())
                .await
                .expect("search quantum");
            assert!(!quantum_hits.is_empty());
            assert!(quantum_hits.windows(2).all(|w| w[0].score >= w[1].score));
            assert!(quantum_hits.iter().any(|h| h.item.id == created_ids[2]));
            assert!(quantum_hits.iter().any(|h| h.item.id == created_ids[4]));

            let diphoton_hits = repo
                .search(SearchQuery::try_new("diphoton", Some(10)).unwrap())
                .await
                .expect("search diphoton");
            assert_eq!(diphoton_hits.len(), 1);
            assert_eq!(diphoton_hits[0].item.id, created_ids[0]);

            let stopword_hits = repo
                .search(SearchQuery::try_new("the", Some(10)).unwrap())
                .await
                .expect("stopword search should succeed with empty results");
            assert!(stopword_hits.is_empty());

            // Cleanup & Delete NotFound verification
            for id in created_ids {
                repo.delete(id).await.expect("delete created paper");
                let deleted = repo.find_by_id(id).await.expect("lookup after delete");
                assert!(deleted.is_none());
                let err = repo.delete(id).await.unwrap_err();
                assert_eq!(
                    err,
                    AppError::NotFound(format!("Item with id '{}' not found", id))
                );
            }
            let final_page = repo
                .find_page(PageQuery::try_new(Some(10), None).unwrap())
                .await
                .expect("final empty page");
            assert!(final_page.items.is_empty() && !final_page.has_more);
        })
        .await;
    }

    #[tokio::test]
    #[ignore = "requires live PostgreSQL instance configured via DATABASE_URL"]
    async fn live_postgres_isolated_schema_drops_even_on_panic() {
        let recorded_schema = Arc::new(std::sync::Mutex::new(None::<String>));
        let recorded_for_task = Arc::clone(&recorded_schema);

        let join = tokio::spawn(async move {
            testing::with_isolated_postgres(move |ctx| async move {
                *recorded_for_task.lock().unwrap() = Some(ctx.schema_name.clone());
                ctx.repo
                    .create(CreateItem {
                        title: REAL_ARXIV_PAPERS[4].0.to_string(),
                        content: REAL_ARXIV_PAPERS[4].1.to_string(),
                    })
                    .await
                    .expect("insert before simulated panic");
                panic!("simulated test failure to verify schema cleanup");
            })
            .await;
        })
        .await;

        assert!(join.expect_err("panic propagates to caller").is_panic());
        let schema_name = recorded_schema
            .lock()
            .unwrap()
            .clone()
            .expect("schema name captured");

        let base_url =
            std::env::var("DATABASE_URL").expect("DATABASE_URL must be set for ignored PG tests");
        let admin_pool = PgPoolOptions::new()
            .max_connections(1)
            .connect(&base_url)
            .await
            .expect("connect admin pool to inspect schemas");
        let remaining: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM information_schema.schemata WHERE schema_name = $1",
        )
        .bind(&schema_name)
        .fetch_one(&admin_pool)
        .await
        .expect("query schemata");
        admin_pool.close().await;

        assert_eq!(
            remaining, 0,
            "isolated schema must be dropped even when the test panics"
        );
    }

    #[tokio::test]
    #[ignore = "requires live PostgreSQL instance configured via DATABASE_URL"]
    async fn live_postgres_search_bulkhead_returns_too_many_requests_when_saturated() {
        let mut cfg = PostgresPoolConfig::with_max_connections(2);
        cfg.min_connections = 1;
        cfg.search_max_concurrency = 1;
        cfg.acquire_timeout = Duration::from_millis(500);

        testing::with_isolated_postgres_with_config(cfg, |ctx| async move {
            let repo = &ctx.repo;
            let (title, content) = REAL_ARXIV_PAPERS[2];
            repo.create(CreateItem {
                title: title.to_string(),
                content: content.to_string(),
            })
            .await
            .expect("seed real arxiv paper for bulkhead test");

            let held_permit = repo
                .search_semaphore
                .acquire()
                .await
                .expect("acquire sole search bulkhead permit");

            let err = repo
                .search(SearchQuery::try_new("quantum", Some(10)).unwrap())
                .await
                .expect_err("saturated search bulkhead must fail fast with TooManyRequests");
            match err {
                AppError::TooManyRequests(msg) => {
                    assert!(
                        msg.contains("Search concurrency limit reached"),
                        "unexpected TooManyRequests message: {msg}"
                    );
                }
                other => panic!("expected AppError::TooManyRequests, got {other:?}"),
            }

            // 검색 Bulkhead가 포화 상태여도 Keyset 페이지 조회는 영향을 받지 않아야 함
            let page = repo
                .find_page(PageQuery::try_new(Some(10), None).unwrap())
                .await
                .expect("keyset find_page must stay healthy while search bulkhead is saturated");
            assert_eq!(page.items.len(), 1);
            assert!(!page.has_more);

            drop(held_permit);

            let hits = repo
                .search(SearchQuery::try_new("quantum", Some(10)).unwrap())
                .await
                .expect("search recovers immediately after bulkhead permit is released");
            assert_eq!(hits.len(), 1);
        })
        .await;
    }

    #[tokio::test]
    #[ignore = "requires live PostgreSQL instance configured via DATABASE_URL"]
    async fn live_postgres_statement_timeout_maps_sqlstate_57014() {
        let mut cfg = PostgresPoolConfig::with_max_connections(2);
        cfg.min_connections = 1;
        cfg.statement_timeout = Duration::from_millis(200);

        testing::with_isolated_postgres_with_config(cfg, |ctx| async move {
            let timeout_setting: String = sqlx::query_scalar("SHOW statement_timeout")
                .fetch_one(ctx.repo.pool())
                .await
                .expect("read session statement_timeout");
            assert_eq!(timeout_setting, "200ms");

            let err = sqlx::query("SELECT pg_sleep(0.6)")
                .execute(ctx.repo.pool())
                .await
                .map(|_| ())
                .map_err(map_db_error)
                .expect_err("pg_sleep exceeding statement_timeout must be cancelled with 57014");
            assert_eq!(
                err,
                AppError::Internal("Database query timed out".to_string())
            );

            ctx.repo
                .health_check()
                .await
                .expect("pool remains healthy after statement_timeout cancellation");
        })
        .await;
    }
}
