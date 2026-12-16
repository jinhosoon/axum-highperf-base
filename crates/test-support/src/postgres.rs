use std::future::Future;
use std::sync::{Arc, Mutex};

use sqlx::{postgres::PgPoolOptions, PgPool};
use uuid::Uuid;

/// 테스트별 격리된 PostgreSQL 임시 스키마 컨텍스트
pub struct IsolatedSchema {
    pub schema_name: String,
    pub database_url: String,
    opened_pools: Arc<Mutex<Vec<PgPool>>>,
}

impl IsolatedSchema {
    /// 테스트 도중 생성한 `PgPool`을 등록해 패닉 시에도 스키마 삭제 전 반드시 풀을 종료합니다.
    pub fn register_pool(&self, pool: PgPool) {
        self.opened_pools
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(pool);
    }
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

/// 테스트마다 고유 스키마(`test_<uuid>`)를 생성하고,
/// 셋업·마이그레이션·본문 중 어디서 패닉이 발생해도 등록된 풀을 닫은 뒤 `DROP SCHEMA ... CASCADE`로 회수합니다.
pub async fn with_isolated_schema<F, Fut>(test_fn: F)
where
    F: FnOnce(IsolatedSchema) -> Fut + Send + 'static,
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
    let opened_pools: Arc<Mutex<Vec<PgPool>>> = Arc::new(Mutex::new(Vec::new()));
    let ctx = IsolatedSchema {
        schema_name: schema.clone(),
        database_url: isolated_url,
        opened_pools: Arc::clone(&opened_pools),
    };

    let join = tokio::spawn(async move { test_fn(ctx).await }).await;

    let pools = std::mem::take(&mut *opened_pools.lock().unwrap_or_else(|e| e.into_inner()));
    for pool in pools {
        pool.close().await;
    }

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
