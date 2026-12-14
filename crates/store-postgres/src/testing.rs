use std::future::Future;

use sqlx::postgres::PgPoolOptions;
use uuid::Uuid;

use crate::{PostgresItemRepository, PostgresPoolConfig};

/// 테스트별 격리된 PostgreSQL 스키마 컨텍스트
pub struct IsolatedPostgres {
    pub schema_name: String,
    pub database_url: String,
    pub repo: PostgresItemRepository,
}

/// PostgreSQL 접속 URL에 스키마 전용 `search_path` startup 옵션을 추가합니다.
///
/// 의도적으로 `,public` 폴백을 두지 않아 테스트 쿼리나 SQLx 마이그레이션이
/// 공용 `public._sqlx_migrations` 또는 `public.items`를 읽는 사고를 원천 차단합니다.
pub fn append_search_path_to_url(base_url: &str, schema: &str) -> String {
    let (without_frag, frag) = match base_url.split_once('#') {
        Some((head, tail)) => (head, Some(tail)),
        None => (base_url, None),
    };
    let sep = if without_frag.contains('?') { '&' } else { '?' };
    let mut url = format!("{without_frag}{sep}options=-c%20search_path%3D{schema}");
    if let Some(tail) = frag {
        url.push('#');
        url.push_str(tail);
    }
    url
}

/// 테스트마다 고유 스키마(`test_<uuid>`)를 생성·마이그레이션하고,
/// 본문에서 패닉이 발생하더라도 반드시 `DROP SCHEMA ... CASCADE`로 정리합니다.
pub async fn with_isolated_postgres<F, Fut>(test_fn: F)
where
    F: FnOnce(IsolatedPostgres) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let base_url =
        std::env::var("DATABASE_URL").expect("DATABASE_URL must be set for isolated PG tests");
    let schema = format!("test_{}", Uuid::new_v4().simple());

    let admin_pool = PgPoolOptions::new()
        .max_connections(1)
        .connect(&base_url)
        .await
        .expect("connect admin pool for isolated test schema");

    let create_sql = format!(r#"CREATE SCHEMA "{schema}""#);
    sqlx::query(&create_sql)
        .execute(&admin_pool)
        .await
        .expect("create isolated test schema");

    let isolated_url = append_search_path_to_url(&base_url, &schema);
    let setup = async {
        let repo = PostgresItemRepository::connect(
            &isolated_url,
            PostgresPoolConfig::with_max_connections(4),
        )
        .await
        .expect("connect repository inside isolated schema");
        repo.migrate()
            .await
            .expect("apply migrations inside isolated schema");

        let active_schema: String = sqlx::query_scalar("SELECT current_schema()")
            .fetch_one(repo.pool())
            .await
            .expect("verify active search_path schema");
        assert_eq!(
            active_schema, schema,
            "isolated connection did not bind to dedicated test schema"
        );
        repo
    }
    .await;

    let test_pool = setup.pool().clone();
    let ctx = IsolatedPostgres {
        schema_name: schema.clone(),
        database_url: isolated_url,
        repo: setup,
    };

    let join = tokio::spawn(test_fn(ctx)).await;

    // 테스트가 패닉하더라도 풀 커넥션을 먼저 닫고 임시 스키마를 무조건 회수
    test_pool.close().await;
    let drop_sql = format!(r#"DROP SCHEMA IF EXISTS "{schema}" CASCADE"#);
    let drop_res = sqlx::query(&drop_sql).execute(&admin_pool).await;
    admin_pool.close().await;
    drop_res.expect("drop isolated test schema");

    if let Err(err) = join {
        if err.is_panic() {
            std::panic::resume_unwind(err.into_panic());
        }
        panic!("isolated test task failed unexpectedly: {err}");
    }
}
