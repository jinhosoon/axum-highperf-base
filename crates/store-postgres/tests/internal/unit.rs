use super::*;
use test_support::{fixtures::REAL_ARXIV_PAPERS, postgres::with_isolated_schema};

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

#[tokio::test]
#[ignore = "requires live PostgreSQL instance configured via DATABASE_URL"]
async fn live_postgres_search_bulkhead_returns_too_many_requests_when_saturated() {
    with_isolated_schema(|schema| async move {
        let mut setup_cfg = PostgresPoolConfig::with_max_connections(1);
        setup_cfg.min_connections = 1;
        let setup_repo = PostgresItemRepository::connect(&schema.database_url, setup_cfg)
            .await
            .expect("connect migration pool inside isolated schema");
        schema.register_pool(setup_repo.pool().clone());
        setup_repo
            .migrate()
            .await
            .expect("apply migrations inside isolated schema");
        setup_repo.pool().close().await;

        let mut cfg = PostgresPoolConfig::with_max_connections(2);
        cfg.min_connections = 1;
        cfg.search_max_concurrency = 1;
        cfg.acquire_timeout = Duration::from_millis(500);

        let repo = PostgresItemRepository::connect(&schema.database_url, cfg)
            .await
            .expect("connect bulkhead repository inside isolated schema");
        schema.register_pool(repo.pool().clone());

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
