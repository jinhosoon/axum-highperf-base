use std::future::Future;
use std::sync::{Arc, Mutex};

use sqlx::{mysql::MySqlPoolOptions, MySqlPool};
use uuid::Uuid;

/// 테스트별 격리된 MySQL 임시 데이터베이스 컨텍스트
pub struct IsolatedDatabase {
    pub database_name: String,
    pub database_url: String,
    opened_pools: Arc<Mutex<Vec<MySqlPool>>>,
}

impl IsolatedDatabase {
    /// 테스트 도중 생성한 `MySqlPool`을 등록해 패닉 시에도 데이터베이스 삭제 전 반드시 풀을 종료합니다.
    pub fn register_pool(&self, pool: MySqlPool) {
        self.opened_pools
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(pool);
    }
}

/// MySQL 접속 URL의 데이터베이스 경로 세그먼트를 격리 테스트 DB 이름으로 교체합니다.
///
/// 쿼리 파라미터(`?ssl-mode=...`)와 프래그먼트(`#...`)는 그대로 보존합니다.
pub fn replace_database_in_url(base_url: &str, database: &str) -> String {
    let (without_frag, frag) = match base_url.split_once('#') {
        Some((head, tail)) => (head, Some(tail)),
        None => (base_url, None),
    };
    let (base, query) = match without_frag.split_once('?') {
        Some((head, tail)) => (head, Some(tail)),
        None => (without_frag, None),
    };

    let scheme_end = base.find("://").map(|i| i + 3).unwrap_or(0);
    let authority = match base[scheme_end..].find('/') {
        Some(slash_rel) => &base[..scheme_end + slash_rel],
        None => base,
    };

    let mut url = format!("{authority}/{database}");
    if let Some(q) = query {
        url.push('?');
        url.push_str(q);
    }
    if let Some(f) = frag {
        url.push('#');
        url.push_str(f);
    }
    url
}

/// 테스트마다 고유 MySQL 데이터베이스(`` `test_<uuid>` ``)를 생성하고,
/// 셋업·마이그레이션·본문 중 어디서 패닉이 발생해도 등록된 풀을 닫은 뒤 `DROP DATABASE IF EXISTS`로 회수합니다.
pub async fn with_isolated_database<F, Fut>(test_fn: F)
where
    F: FnOnce(IsolatedDatabase) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let base_url =
        std::env::var("MYSQL_URL").expect("MYSQL_URL must be set for isolated MySQL tests");
    let db_name = format!("test_{}", Uuid::new_v4().simple());

    let admin_pool = MySqlPoolOptions::new()
        .max_connections(1)
        .connect(&base_url)
        .await
        .expect("connect admin pool for isolated MySQL database");

    let create_sql = format!(
        "CREATE DATABASE `{db_name}` CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci"
    );
    sqlx::query(&create_sql)
        .execute(&admin_pool)
        .await
        .expect("create isolated test database");

    let isolated_url = replace_database_in_url(&base_url, &db_name);
    let opened_pools: Arc<Mutex<Vec<MySqlPool>>> = Arc::new(Mutex::new(Vec::new()));
    let ctx = IsolatedDatabase {
        database_name: db_name.clone(),
        database_url: isolated_url,
        opened_pools: Arc::clone(&opened_pools),
    };

    let join = tokio::spawn(async move { test_fn(ctx).await }).await;

    let pools = std::mem::take(&mut *opened_pools.lock().unwrap_or_else(|e| e.into_inner()));
    for pool in pools {
        pool.close().await;
    }

    let drop_sql = format!("DROP DATABASE IF EXISTS `{db_name}`");
    let drop_res = sqlx::query(&drop_sql).execute(&admin_pool).await;
    admin_pool.close().await;
    drop_res.expect("drop isolated test database");

    if let Err(err) = join {
        if err.is_panic() {
            std::panic::resume_unwind(err.into_panic());
        }
        panic!("isolated mysql test task failed unexpectedly: {err}");
    }
}
