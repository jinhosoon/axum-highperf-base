use std::future::Future;

use store_postgres::{PostgresItemRepository, PostgresPoolConfig};
use test_support::postgres::with_isolated_schema;

/// 테스트별 격리된 PostgreSQL 저장소 컨텍스트
pub struct IsolatedPostgres {
    pub schema_name: String,
    pub repo: PostgresItemRepository,
}

/// 커스텀 풀 설정(Bulkhead, `statement_timeout` 등)으로 격리된 스키마 테스트를 실행합니다.
///
/// SQLx `MIGRATOR.run()`은 DB 전역 `pg_advisory_lock`을 잡으므로, 짧은 `statement_timeout`을
/// 검증하는 테스트에서도 병렬 마이그레이션 대기로 57014가 나지 않도록 부트스트랩 풀(5s)로 먼저 스키마를 초기화합니다.
pub async fn with_isolated_postgres_with_config<F, Fut>(
    pool_config: PostgresPoolConfig,
    test_fn: F,
) where
    F: FnOnce(IsolatedPostgres) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    with_isolated_schema(move |schema| async move {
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

        let repo = PostgresItemRepository::connect(&schema.database_url, pool_config)
            .await
            .expect("connect repository inside isolated schema");
        schema.register_pool(repo.pool().clone());

        let active_schema: String = sqlx::query_scalar("SELECT current_schema()")
            .fetch_one(repo.pool())
            .await
            .expect("verify active search_path schema");
        assert_eq!(
            active_schema, schema.schema_name,
            "isolated connection did not bind to dedicated test schema"
        );

        let ctx = IsolatedPostgres {
            schema_name: schema.schema_name,
            repo,
        };
        test_fn(ctx).await;
    })
    .await;
}

/// 테스트마다 고유 스키마(`test_<uuid>`)를 생성·마이그레이션하고,
/// 셋업·마이그레이션·본문 중 어디서 패닉이 발생해도 반드시 `DROP SCHEMA ... CASCADE`로 회수합니다.
pub async fn with_isolated_postgres<F, Fut>(test_fn: F)
where
    F: FnOnce(IsolatedPostgres) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    with_isolated_postgres_with_config(PostgresPoolConfig::with_max_connections(4), test_fn).await;
}
