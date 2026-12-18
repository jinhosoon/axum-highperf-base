mod common;

use std::time::Duration;

use domain::{
    error::AppError,
    model::{CreateItem, PageQuery, SearchQuery, UpdateItem},
    port::ItemRepository,
};
use test_support::fixtures::REAL_ARXIV_PAPERS;

use common::{with_isolated_mysql, with_isolated_mysql_with_config};
use store_mysql::{MysqlItemRepository, MysqlPoolConfig};
use uuid::Uuid;

#[tokio::test]
#[ignore = "requires live MySQL 8.4 instance configured via MYSQL_URL"]
async fn live_mysql_crud_keyset_and_fulltext_search_with_real_arxiv_papers() {
    with_isolated_mysql(|ctx| async move {
        let repo = &ctx.repo;
        repo.health_check().await.expect("health check passes");
        let initial = repo
            .find_page(PageQuery::try_new(Some(10), None).unwrap())
            .await
            .expect("initial find_page");
        assert!(
            initial.items.is_empty() && !initial.has_more,
            "isolated database must start empty regardless of items.items rows"
        );

        let mut created_items = Vec::with_capacity(REAL_ARXIV_PAPERS.len());
        for (title, content) in REAL_ARXIV_PAPERS {
            let item = repo
                .create(CreateItem {
                    title: title.to_string(),
                    content: content.to_string(),
                })
                .await
                .expect("create real arxiv paper");
            created_items.push(item);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let seeded = repo
            .find_page(PageQuery::try_new(Some(10), None).unwrap())
            .await
            .expect("find_page 5");
        assert_eq!(seeded.items.len(), 5);
        assert!(!seeded.has_more);

        let first = repo
            .find_by_id(created_items[0].id)
            .await
            .expect("find_by_id query")
            .expect("created paper exists");
        assert_eq!(first.title.as_str(), REAL_ARXIV_PAPERS[0].0);
        // DATETIME(6) 정밀도 왕복 무손실 검증 (UTC 기준 마이크로초 동일)
        assert_eq!(first.created_at, created_items[0].created_at);

        let from_pool_repo = MysqlItemRepository::from_pool(repo.pool().clone());
        from_pool_repo
            .health_check()
            .await
            .expect("from_pool repository health_check passes");

        let missing_update = from_pool_repo
            .update(
                Uuid::new_v4(),
                UpdateItem {
                    title: Some("Missing".to_string()),
                    content: None,
                },
            )
            .await
            .expect_err("updating nonexistent UUID returns NotFound");
        assert!(matches!(missing_update, AppError::NotFound(_)));

        let bad_connect =
            MysqlItemRepository::connect("not-a-valid-mysql-url", MysqlPoolConfig::default()).await;
        assert!(matches!(bad_connect, Err(AppError::Internal(_))));

        let updated_title =
            "Calculation of prompt diphoton production cross sections (Tevatron/LHC)";
        let updated = repo
            .update(
                created_items[0].id,
                UpdateItem {
                    title: Some(updated_title.to_string()),
                    content: None,
                },
            )
            .await
            .expect("partial update");
        assert_eq!(updated.title.as_str(), updated_title);
        assert_eq!(updated.content.as_str(), REAL_ARXIV_PAPERS[0].1);

        // Exhaustive Keyset pagination across all 3 pages (2 + 2 + 1) inside isolated database
        let page1 = repo
            .find_page(PageQuery::try_new(Some(2), None).unwrap())
            .await
            .expect("find_page 1");
        assert_eq!(page1.items.len(), 2);
        assert!(page1.has_more);
        let cursor1 = page1.next_cursor.as_deref().expect("page1 next_cursor");
        assert_eq!(page1.items[0].id, created_items[4].id);
        assert_eq!(page1.items[1].id, created_items[3].id);

        let page2 = repo
            .find_page(PageQuery::try_new(Some(2), Some(cursor1)).unwrap())
            .await
            .expect("find_page 2");
        assert_eq!(page2.items.len(), 2);
        assert!(page2.has_more);
        let cursor2 = page2.next_cursor.as_deref().expect("page2 next_cursor");
        assert_eq!(page2.items[0].id, created_items[2].id);
        assert_eq!(page2.items[1].id, created_items[1].id);

        let page3 = repo
            .find_page(PageQuery::try_new(Some(2), Some(cursor2)).unwrap())
            .await
            .expect("find_page 3");
        assert_eq!(page3.items.len(), 1);
        assert_eq!(page3.items[0].id, created_items[0].id);
        assert!(!page3.has_more);
        assert!(page3.next_cursor.is_none());

        // InnoDB FULLTEXT Search in Boolean Mode
        let quantum_hits = repo
            .search(SearchQuery::try_new("quantum", Some(10)).unwrap())
            .await
            .expect("search quantum");
        assert!(!quantum_hits.is_empty());
        assert!(quantum_hits.windows(2).all(|w| w[0].score >= w[1].score));
        assert!(quantum_hits.iter().any(|h| h.item.id == created_items[2].id));
        assert!(quantum_hits.iter().any(|h| h.item.id == created_items[4].id));

        let diphoton_hits = repo
            .search(SearchQuery::try_new("diphoton", Some(10)).unwrap())
            .await
            .expect("search diphoton");
        assert_eq!(diphoton_hits.len(), 1);
        assert_eq!(diphoton_hits[0].item.id, created_items[0].id);

        let stopword_hits = repo
            .search(SearchQuery::try_new("the", Some(10)).unwrap())
            .await
            .expect("stopword search should succeed with empty results");
        assert!(stopword_hits.is_empty());

        for item in created_items {
            repo.delete(item.id).await.expect("delete created paper");
            let deleted = repo
                .find_by_id(item.id)
                .await
                .expect("lookup after delete");
            assert!(deleted.is_none());
            let err = repo.delete(item.id).await.unwrap_err();
            assert_eq!(
                err,
                AppError::NotFound(format!("Item with id '{}' not found", item.id))
            );
        }
    })
    .await;
}

#[tokio::test]
#[ignore = "requires live MySQL 8.4 instance configured via MYSQL_URL"]
async fn live_mysql_statement_timeout_cancels_slow_select() {
    let mut cfg = MysqlPoolConfig::with_max_connections(2);
    cfg.min_connections = 1;
    cfg.statement_timeout = Duration::from_millis(150);

    with_isolated_mysql_with_config(cfg, |ctx| async move {
        let timeout_row: (u64,) = sqlx::query_as("SELECT @@SESSION.max_execution_time")
            .fetch_one(ctx.repo.pool())
            .await
            .expect("read max_execution_time session variable");
        assert_eq!(timeout_row.0, 150);

        // `max_execution_time`이 SELECT 쿼리를 강제 중단해 ERROR 3024를 반환하는지 검증
        // (`cte_max_recursion_depth = 1000` 미만으로 900^3 카테시안 곱 실행)
        let res = sqlx::query(
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 900) \
             SELECT COUNT(*) FROM r a, r b, r c",
        )
        .execute(ctx.repo.pool())
        .await;
        match res {
            Ok(_) => panic!("expected slow recursive SELECT to be cancelled by max_execution_time"),
            Err(err) => {
                let db_err = err.as_database_error().expect("expected MySqlDatabaseError");
                let mysql_err = db_err
                    .try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
                    .expect("expected MySqlDatabaseError");
                assert!(
                    mysql_err.number() == 3024 || mysql_err.number() == 1969,
                    "expected ERROR 3024/1969 query timeout, got {}",
                    mysql_err.number()
                );
            }
        }
    })
    .await;
}

#[tokio::test]
#[ignore = "requires live MySQL 8.4 instance configured via MYSQL_URL"]
async fn live_mysql_statement_cache_zero_crud_and_search_work() {
    let mut cfg = MysqlPoolConfig::with_max_connections(2);
    cfg.min_connections = 1;
    cfg.statement_cache_capacity = 0;

    with_isolated_mysql_with_config(cfg, |ctx| async move {
        let (title, content) = REAL_ARXIV_PAPERS[0];
        let created = ctx
            .repo
            .create(CreateItem {
                title: title.to_string(),
                content: content.to_string(),
            })
            .await
            .expect("create with statement_cache_capacity=0");

        let found = ctx
            .repo
            .find_by_id(created.id)
            .await
            .expect("find_by_id")
            .expect("created row present");
        assert_eq!(found.id, created.id);

        let page = ctx
            .repo
            .find_page(PageQuery::try_new(Some(10), None).unwrap())
            .await
            .expect("find_page");
        assert_eq!(page.items.len(), 1);

        let hits = ctx
            .repo
            .search(SearchQuery::try_new("diphoton", Some(10)).unwrap())
            .await
            .expect("search");
        assert_eq!(hits.len(), 1);

        ctx.repo.delete(created.id).await.expect("delete");
    })
    .await;
}

#[tokio::test]
#[ignore = "requires live MySQL 8.4 instance configured via MYSQL_URL"]
async fn live_mysql_health_check_requires_migrated_schema() {
    test_support::mysql::with_isolated_database(|db| async move {
        let mut cfg = MysqlPoolConfig::with_max_connections(1);
        cfg.min_connections = 1;
        let repo = MysqlItemRepository::connect(&db.database_url, cfg)
            .await
            .expect("connect to unmigrated isolated mysql database");
        db.register_pool(repo.pool().clone());

        let unmigrated_err = repo
            .health_check()
            .await
            .expect_err("readiness check must fail before items table is migrated");
        assert!(matches!(unmigrated_err, AppError::Internal(_)));

        repo.migrate()
            .await
            .expect("apply migrations inside isolated mysql database");

        repo.health_check()
            .await
            .expect("readiness check passes once items table exists");
    })
    .await;
}

#[tokio::test]
#[ignore = "requires live MySQL 8.4 instance configured via MYSQL_URL"]
async fn live_mysql_fulltext_matches_innodb_underscore_and_apostrophe_rules() {
    with_isolated_mysql(|ctx| async move {
        let repo = &ctx.repo;

        let underscore_item = repo
            .create(CreateItem {
                title: "quantum_field".to_string(),
                content: String::new(),
            })
            .await
            .expect("create underscore item");

        let apostrophe_item = repo
            .create(CreateItem {
                title: "O'Reilly".to_string(),
                content: String::new(),
            })
            .await
            .expect("create apostrophe item");

        let underscore_hits = repo
            .search(SearchQuery::try_new("quantum_field", Some(10)).unwrap())
            .await
            .expect("search quantum_field");
        assert_eq!(underscore_hits.len(), 1);
        assert_eq!(underscore_hits[0].item.id, underscore_item.id);

        let apostrophe_hits = repo
            .search(SearchQuery::try_new("O'Reilly", Some(10)).unwrap())
            .await
            .expect("search O'Reilly");
        assert_eq!(apostrophe_hits.len(), 1);
        assert_eq!(apostrophe_hits[0].item.id, apostrophe_item.id);

        let quoted_apostrophe_hits = repo
            .search(SearchQuery::try_new("'O'Reilly'", Some(10)).unwrap())
            .await
            .expect("search 'O'Reilly'");
        assert_eq!(quoted_apostrophe_hits.len(), 1);
        assert_eq!(quoted_apostrophe_hits[0].item.id, apostrophe_item.id);

        let combined_hits = repo
            .search(SearchQuery::try_new("O'Reilly quantum_field", Some(10)).unwrap())
            .await
            .expect("search both tokens across separate items");
        assert!(combined_hits.is_empty());
    })
    .await;
}
