mod common;

use std::sync::Arc;
use std::time::Duration;

use domain::{
    error::AppError,
    model::{CreateItem, PageQuery, SearchQuery, UpdateItem},
    port::ItemRepository,
};
use sqlx::postgres::PgPoolOptions;
use test_support::fixtures::REAL_ARXIV_PAPERS;

use common::{with_isolated_postgres, with_isolated_postgres_with_config};
use store_postgres::{PostgresItemRepository, PostgresPoolConfig};
use uuid::Uuid;

#[tokio::test]
#[ignore = "requires live PostgreSQL instance configured via DATABASE_URL"]
async fn live_postgres_crud_keyset_and_gin_search_with_real_arxiv_papers() {
    with_isolated_postgres(|ctx| async move {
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
        let from_pool_repo = PostgresItemRepository::from_pool(repo.pool().clone());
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

        let bad_connect = PostgresItemRepository::connect(
            "not-a-valid-postgres-url",
            PostgresPoolConfig::default(),
        )
        .await;
        assert!(matches!(bad_connect, Err(AppError::Internal(_))));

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
        with_isolated_postgres(move |ctx| async move {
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
async fn live_postgres_statement_timeout_maps_sqlstate_57014() {
    let mut cfg = PostgresPoolConfig::with_max_connections(3);
    cfg.min_connections = 1;
    cfg.statement_timeout = Duration::from_millis(200);

    with_isolated_postgres_with_config(cfg, |ctx| async move {
        let timeout_setting: String = sqlx::query_scalar("SHOW statement_timeout")
            .fetch_one(ctx.repo.pool())
            .await
            .expect("read session statement_timeout");
        assert_eq!(timeout_setting, "200ms");

        let created = ctx
            .repo
            .create(CreateItem {
                title: REAL_ARXIV_PAPERS[0].0.to_string(),
                content: REAL_ARXIV_PAPERS[0].1.to_string(),
            })
            .await
            .expect("seed item for row-lock statement_timeout test");

        // 다른 트랜잭션이 동일 행에 FOR UPDATE 락을 잡고 있는 동안 공개 update()를 호출해 실제 SQLSTATE 57014 취소 유발
        let mut blocker_tx = ctx.repo.pool().begin().await.expect("begin blocker tx");
        sqlx::query("SELECT id FROM items WHERE id = $1 FOR UPDATE")
            .bind(created.id)
            .fetch_one(&mut *blocker_tx)
            .await
            .expect("acquire row lock in blocker tx");

        let err = ctx
            .repo
            .update(
                created.id,
                UpdateItem {
                    title: Some("Should time out behind row lock".to_string()),
                    content: None,
                },
            )
            .await
            .expect_err("blocked update exceeding statement_timeout must return 57014 timeout");
        assert_eq!(
            err,
            AppError::Internal("Database query timed out".to_string())
        );

        blocker_tx.rollback().await.expect("release row lock");

        ctx.repo
            .health_check()
            .await
            .expect("pool remains healthy after statement_timeout cancellation");
    })
    .await;
}

#[tokio::test]
#[ignore = "requires live PostgreSQL instance configured via DATABASE_URL"]
async fn live_postgres_statement_cache_zero_crud_and_search_work() {
    let mut cfg = PostgresPoolConfig::with_max_connections(4);
    cfg.statement_cache_capacity = 0;

    with_isolated_postgres_with_config(cfg, |ctx| async move {
        let created = ctx
            .repo
            .create(CreateItem {
                title: REAL_ARXIV_PAPERS[2].0.to_string(),
                content: REAL_ARXIV_PAPERS[2].1.to_string(),
            })
            .await
            .expect("create with statement_cache_capacity=0");

        let fetched = ctx
            .repo
            .find_by_id(created.id)
            .await
            .expect("find_by_id")
            .expect("created item present");
        assert_eq!(fetched.id, created.id);

        let updated = ctx
            .repo
            .update(
                created.id,
                UpdateItem {
                    title: Some(format!("{} (uncached)", REAL_ARXIV_PAPERS[2].0)),
                    content: None,
                },
            )
            .await
            .expect("update with statement_cache_capacity=0");
        assert!(updated.title.ends_with("(uncached)"));

        let page = ctx
            .repo
            .find_page(PageQuery::try_new(Some(10), None).unwrap())
            .await
            .expect("find_page with statement_cache_capacity=0");
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].id, created.id);

        let hits = ctx
            .repo
            .search(SearchQuery::try_new("quantum", Some(10)).unwrap())
            .await
            .expect("search with statement_cache_capacity=0");
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].item.id, created.id);

        ctx.repo
            .delete(created.id)
            .await
            .expect("delete with statement_cache_capacity=0");
        assert!(
            ctx.repo
                .find_by_id(created.id)
                .await
                .expect("find_by_id after delete")
                .is_none()
        );
    })
    .await;
}

#[tokio::test]
#[ignore = "requires live PostgreSQL instance configured via DATABASE_URL"]
async fn live_postgres_health_check_requires_migrated_schema() {
    test_support::postgres::with_isolated_schema(|schema| async move {
        let mut cfg = PostgresPoolConfig::with_max_connections(1);
        cfg.min_connections = 1;
        let repo = PostgresItemRepository::connect(&schema.database_url, cfg)
            .await
            .expect("connect to unmigrated isolated postgres schema");
        schema.register_pool(repo.pool().clone());

        let unmigrated_err = repo
            .health_check()
            .await
            .expect_err("readiness check must fail before items table is migrated");
        assert!(matches!(unmigrated_err, AppError::Internal(_)));

        repo.migrate()
            .await
            .expect("apply migrations inside isolated schema");

        repo.health_check()
            .await
            .expect("readiness check passes once items table exists");
    })
    .await;
}

#[tokio::test]
#[ignore = "requires live PgBouncer instance configured via PGBOUNCER_URL"]
async fn live_pgbouncer_transaction_pooling_roundtrip() {
    let Ok(pgbouncer_url) = std::env::var("PGBOUNCER_URL") else {
        eprintln!("PGBOUNCER_URL unset; skipping live PgBouncer transaction pooling test");
        return;
    };
    if pgbouncer_url.trim().is_empty() {
        eprintln!("PGBOUNCER_URL empty; skipping live PgBouncer transaction pooling test");
        return;
    }

    let mut cfg = PostgresPoolConfig::with_max_connections(8);
    cfg.min_connections = 2;
    cfg.statement_cache_capacity = 100;

    let repo = PostgresItemRepository::connect(&pgbouncer_url, cfg)
        .await
        .expect("connect to PgBouncer transaction pool");
    repo.health_check()
        .await
        .expect("PgBouncer health check passes");

    let created_ids = Arc::new(std::sync::Mutex::new(Vec::<Uuid>::new()));
    let cleanup_ids = Arc::clone(&created_ids);
    let repo_for_tasks = repo.clone();

    let join = tokio::spawn(async move {
        let mut handles = Vec::with_capacity(8);
        for task_idx in 0..8 {
            let task_repo = repo_for_tasks.clone();
            let task_ids = Arc::clone(&created_ids);
            handles.push(tokio::spawn(async move {
                let (title, content) = REAL_ARXIV_PAPERS[task_idx % REAL_ARXIV_PAPERS.len()];
                let created = task_repo
                    .create(CreateItem {
                        title: format!("{title} quantum [pgbouncer-{task_idx}]"),
                        content: content.to_string(),
                    })
                    .await
                    .expect("create via PgBouncer");
                task_ids.lock().unwrap_or_else(|e| e.into_inner()).push(created.id);

                let fetched = task_repo
                    .find_by_id(created.id)
                    .await
                    .expect("find_by_id via PgBouncer")
                    .expect("created item visible through PgBouncer");
                assert_eq!(fetched.id, created.id);

                let updated = task_repo
                    .update(
                        created.id,
                        UpdateItem {
                            title: Some(format!("{title} quantum [pgbouncer-updated-{task_idx}]")),
                            content: None,
                        },
                    )
                    .await
                    .expect("multi-statement update tx via PgBouncer");
                assert!(updated.title.contains("pgbouncer-updated"));

                let page = task_repo
                    .find_page(PageQuery::try_new(Some(10), None).unwrap())
                    .await
                    .expect("find_page via PgBouncer");
                assert!(!page.items.is_empty());

                let hits = task_repo
                    .search(SearchQuery::try_new("quantum", Some(5)).unwrap())
                    .await
                    .expect("GIN search via PgBouncer");
                assert!(!hits.is_empty());
                assert!(hits.windows(2).all(|w| w[0].score >= w[1].score));

                task_repo
                    .delete(created.id)
                    .await
                    .expect("delete via PgBouncer");
                assert!(
                    task_repo
                        .find_by_id(created.id)
                        .await
                        .expect("verify deleted via PgBouncer")
                        .is_none()
                );
            }));
        }

        let mut first_err: Option<tokio::task::JoinError> = None;
        for h in handles {
            if let Err(err) = h.await {
                if first_err.is_none() {
                    first_err = Some(err);
                }
            }
        }
        if let Some(err) = first_err {
            if err.is_panic() {
                std::panic::resume_unwind(err.into_panic());
            }
            panic!("PgBouncer concurrent task failed: {err}");
        }
    })
    .await;

    let ids_to_clean = std::mem::take(&mut *cleanup_ids.lock().unwrap_or_else(|e| e.into_inner()));
    for id in ids_to_clean {
        if let Err(err) = repo.delete(id).await {
            if !matches!(err, AppError::NotFound(_)) {
                eprintln!("cleanup delete failed for {id}: {err:?}");
            }
        }
    }
    repo.pool().close().await;

    if let Err(err) = join {
        if err.is_panic() {
            std::panic::resume_unwind(err.into_panic());
        }
        panic!("PgBouncer roundtrip task failed: {err}");
    }
}
