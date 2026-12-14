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
    postgres::{PgPoolOptions, PgRow},
    PgPool, Row,
};
use uuid::Uuid;

static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations");

/// PostgreSQL 커넥션 풀 설정
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostgresPoolConfig {
    pub max_connections: u32,
    pub min_connections: u32,
    pub acquire_timeout: Duration,
    pub idle_timeout: Duration,
}

impl PostgresPoolConfig {
    pub fn with_max_connections(max_connections: u32) -> Self {
        let clamped_max = max_connections.max(1);
        Self {
            max_connections: clamped_max,
            min_connections: 4.min(clamped_max),
            ..Self::default()
        }
    }

    pub fn resolved_min_connections(&self) -> u32 {
        self.min_connections.min(self.max_connections.max(1))
    }
}

impl Default for PostgresPoolConfig {
    fn default() -> Self {
        Self {
            max_connections: 32,
            min_connections: 4,
            acquire_timeout: Duration::from_secs(3),
            idle_timeout: Duration::from_secs(300),
        }
    }
}

/// Outbound Adapter: PostgreSQL 16 + GIN Full-Text Search + Keyset Pagination 저장소
#[derive(Debug, Clone)]
pub struct PostgresItemRepository {
    pool: PgPool,
}

impl PostgresItemRepository {
    /// 커넥션 풀 생성 (`database_url`에는 자격 증명이 포함될 수 있으므로 절대 로깅하지 않음)
    pub async fn connect(database_url: &str, config: PostgresPoolConfig) -> Result<Self, AppError> {
        let max_conns = config.max_connections.max(1);
        let min_conns = config.resolved_min_connections();

        let pool = PgPoolOptions::new()
            .max_connections(max_conns)
            .min_connections(min_conns)
            .acquire_timeout(config.acquire_timeout)
            .idle_timeout(Some(config.idle_timeout))
            .connect(database_url)
            .await
            .map_err(map_db_error)?;

        Ok(Self { pool })
    }

    /// 기존 `PgPool`로부터 저장소 인스턴스 생성 (테스트 또는 커스텀 풀 공유용)
    pub fn from_pool(pool: PgPool) -> Self {
        Self { pool }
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
    }

    if matches!(err, sqlx::Error::RowNotFound) {
        return AppError::NotFound("Item not found".to_string());
    }

    tracing::error!(error = %err, "postgres operation failed");
    AppError::Internal("Database operation failed".to_string())
}

impl ItemRepository for PostgresItemRepository {
    async fn find_all(&self) -> Result<Vec<Arc<Item>>, AppError> {
        let rows = sqlx::query(
            "SELECT id, name, description, created_at \
             FROM items \
             ORDER BY created_at DESC, id DESC",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(map_db_error)?;

        let mut items = Vec::with_capacity(rows.len());
        for row in &rows {
            items.push(Arc::new(row_to_item(row)?));
        }
        Ok(items)
    }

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
        assert_eq!(cfg.max_connections, 32);
        assert_eq!(cfg.min_connections, 4);
        assert_eq!(cfg.acquire_timeout, Duration::from_secs(3));
        assert_eq!(cfg.idle_timeout, Duration::from_secs(300));
    }

    #[test]
    fn pool_config_clamps_min_connections_to_max() {
        let cfg = PostgresPoolConfig::with_max_connections(2);
        assert_eq!(cfg.max_connections, 2);
        assert_eq!(cfg.resolved_min_connections(), 2);

        let zero_cfg = PostgresPoolConfig::with_max_connections(0);
        assert_eq!(zero_cfg.max_connections, 1);
        assert_eq!(zero_cfg.resolved_min_connections(), 1);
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
    }

    #[tokio::test]
    #[ignore = "requires live PostgreSQL instance configured via DATABASE_URL"]
    async fn live_postgres_crud_keyset_and_gin_search_with_real_arxiv_papers() {
        let database_url =
            std::env::var("DATABASE_URL").expect("DATABASE_URL must be set for ignored PG tests");
        let repo = PostgresItemRepository::connect(
            &database_url,
            PostgresPoolConfig::with_max_connections(4),
        )
        .await
        .expect("connect to postgres");
        repo.migrate().await.expect("run migrations");
        repo.health_check().await.expect("health check passes");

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

        // Clean helper closure on panic? Better: clean up explicitly at end, and verify each created item first
        let first = repo
            .find_by_id(created_ids[0])
            .await
            .expect("find_by_id query")
            .expect("created paper exists");
        assert_eq!(first.title.as_str(), REAL_ARXIV_PAPERS[0].0);

        // Partial update preserves content when only title changes, and returns exact updated Item
        let updated_title = "Calculation of prompt diphoton production cross sections (Tevatron/LHC)";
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

        // Keyset pagination across multiple pages (created_at DESC, id DESC)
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
        assert_eq!(page2.items[0].id, created_ids[2]);
        assert_eq!(page2.items[1].id, created_ids[1]);

        // GIN Full-Text Search with English stemming & setweight('A') title boost
        let quantum_hits = repo
            .search(SearchQuery::try_new("quantum", Some(10)).unwrap())
            .await
            .expect("search quantum");
        assert!(!quantum_hits.is_empty());
        assert!(quantum_hits.windows(2).all(|w| w[0].score >= w[1].score));

        let polymer_hits = repo
            .search(SearchQuery::try_new("polymer quantum harmonic cosmology", Some(10)).unwrap())
            .await
            .expect("search polymer quantum paper");
        assert!(polymer_hits.iter().any(|h| h.item.id == created_ids[2]));

        let diphoton_hits = repo
            .search(
                SearchQuery::try_new(
                    "diphoton tevatron lhc chromodynamics",
                    Some(10),
                )
                .unwrap(),
            )
            .await
            .expect("search diphoton");
        assert!(diphoton_hits.iter().any(|h| h.item.id == created_ids[0]));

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
            assert_eq!(err, AppError::NotFound(format!("Item with id '{}' not found", id)));
        }
    }
}
