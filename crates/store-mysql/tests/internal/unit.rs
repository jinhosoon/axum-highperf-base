use super::*;
use test_support::{fixtures::REAL_ARXIV_PAPERS, mysql::with_isolated_database};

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
fn timestamp_roundtrip_truncates_submicroseconds_losslessly() {
    let raw = Timestamp::from_nanosecond(1_765_000_123_456_789_987).expect("valid timestamp");
    let trunc = truncate_to_micros(raw).expect("truncate to micros");
    assert_eq!(trunc.subsec_nanosecond(), 456_789_000);

    let dt = jiff_to_offset_datetime(trunc).expect("convert to OffsetDateTime");
    let back = offset_datetime_to_jiff(dt).expect("convert back to jiff Timestamp");
    assert_eq!(back, trunc);
}

#[tokio::test]
#[ignore = "requires live MySQL 8.4 instance configured via MYSQL_URL"]
async fn live_mysql_search_bulkhead_returns_too_many_requests_when_saturated() {
    with_isolated_database(|db| async move {
        let mut setup_cfg = MysqlPoolConfig::with_max_connections(1);
        setup_cfg.min_connections = 1;
        let setup_repo = MysqlItemRepository::connect(&db.database_url, setup_cfg)
            .await
            .expect("connect migration pool inside isolated database");
        db.register_pool(setup_repo.pool().clone());
        setup_repo
            .migrate()
            .await
            .expect("apply migrations inside isolated database");
        setup_repo.pool().close().await;

        let mut cfg = MysqlPoolConfig::with_max_connections(2);
        cfg.min_connections = 1;
        cfg.search_max_concurrency = 1;
        cfg.acquire_timeout = Duration::from_millis(500);

        let repo = MysqlItemRepository::connect(&db.database_url, cfg)
            .await
            .expect("connect bulkhead repository inside isolated database");
        db.register_pool(repo.pool().clone());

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
#[ignore = "requires live MySQL 8.4 instance configured via MYSQL_URL"]
async fn live_mysql_map_db_error_handles_mysql_constraints() {
    with_isolated_database(|db| async move {
        let mut setup_cfg = MysqlPoolConfig::with_max_connections(1);
        setup_cfg.min_connections = 1;
        let setup_repo = MysqlItemRepository::connect(&db.database_url, setup_cfg)
            .await
            .expect("connect migration pool inside isolated database");
        db.register_pool(setup_repo.pool().clone());
        setup_repo.migrate().await.expect("apply migrations");
        setup_repo.pool().close().await;

        let mut cfg = MysqlPoolConfig::with_max_connections(1);
        cfg.min_connections = 1;
        let repo = MysqlItemRepository::connect(&db.database_url, cfg)
            .await
            .expect("connect isolated repo for constraint mapping test");
        db.register_pool(repo.pool().clone());

        let seeded = repo
            .create(CreateItem {
                title: REAL_ARXIV_PAPERS[0].0.to_string(),
                content: REAL_ARXIV_PAPERS[0].1.to_string(),
            })
            .await
            .expect("seed item");

        // ER_DUP_ENTRY (1062)
        let dup_err = sqlx::query("INSERT INTO items (id, name, description) VALUES (?, ?, ?)")
            .bind(seeded.id)
            .bind(REAL_ARXIV_PAPERS[0].0)
            .bind(REAL_ARXIV_PAPERS[0].1)
            .execute(repo.pool())
            .await
            .map(|_| ())
            .map_err(map_db_error)
            .expect_err("duplicate UUID must trigger 1062 UniqueViolation");
        assert_eq!(
            dup_err,
            AppError::BadRequest("Item already exists".to_string())
        );

        // ER_BAD_NULL_ERROR (1048)
        let null_err =
            sqlx::query("INSERT INTO items (id, name, description) VALUES (?, NULL, ?)")
                .bind(Uuid::new_v4())
                .bind(REAL_ARXIV_PAPERS[1].1)
                .execute(repo.pool())
                .await
                .map(|_| ())
                .map_err(map_db_error)
                .expect_err("NULL name must trigger 1048 NotNullViolation");
        assert_eq!(
            null_err,
            AppError::BadRequest("Invalid database input (23000)".to_string())
        );

        // ER_DATA_TOO_LONG (1406) -> BadRequest
        let too_long_name = "x".repeat(300);
        let len_err = sqlx::query("INSERT INTO items (id, name, description) VALUES (?, ?, ?)")
            .bind(Uuid::new_v4())
            .bind(&too_long_name)
            .bind(REAL_ARXIV_PAPERS[1].1)
            .execute(repo.pool())
            .await
            .map(|_| ())
            .map_err(map_db_error)
            .expect_err("oversized VARCHAR(255) name must trigger 1406");
        assert_eq!(
            len_err,
            AppError::BadRequest("Invalid database input (1406)".to_string())
        );

        // max_execution_time (ERROR 3024) -> Database query timed out
        let mut timeout_cfg = MysqlPoolConfig::with_max_connections(1);
        timeout_cfg.min_connections = 1;
        timeout_cfg.statement_timeout = Duration::from_millis(120);
        let timeout_repo = MysqlItemRepository::connect(&db.database_url, timeout_cfg)
            .await
            .expect("connect timeout repo");
        db.register_pool(timeout_repo.pool().clone());

        let timeout_err = sqlx::query(
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 900) \
             SELECT COUNT(*) FROM r a, r b, r c",
        )
        .execute(timeout_repo.pool())
        .await
        .map(|_| ())
        .map_err(map_db_error)
        .expect_err("max_execution_time must trigger 3024");
        assert_eq!(
            timeout_err,
            AppError::Internal("Database query timed out".to_string())
        );
    })
    .await;
}
