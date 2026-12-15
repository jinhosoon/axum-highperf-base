use std::future::Future;

use store_mysql::{MysqlItemRepository, MysqlPoolConfig};
use test_support::mysql::{with_isolated_database, IsolatedDatabase};

pub struct IsolatedMysqlContext {
    pub repo: MysqlItemRepository,
    #[allow(dead_code)]
    pub database_url: String,
    #[allow(dead_code)]
    pub database_name: String,
}

#[allow(dead_code)]
pub async fn with_isolated_mysql<F, Fut>(test_fn: F)
where
    F: FnOnce(IsolatedMysqlContext) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let mut cfg = MysqlPoolConfig::with_max_connections(4);
    cfg.min_connections = 1;
    with_isolated_mysql_with_config(cfg, test_fn).await;
}

pub async fn with_isolated_mysql_with_config<F, Fut>(cfg: MysqlPoolConfig, test_fn: F)
where
    F: FnOnce(IsolatedMysqlContext) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    with_isolated_database(move |db: IsolatedDatabase| async move {
        let mut mig_cfg = cfg.clone();
        mig_cfg.max_connections = 1;
        mig_cfg.min_connections = 1;

        let mig_repo = MysqlItemRepository::connect(&db.database_url, mig_cfg)
            .await
            .expect("connect migration pool in isolated database");
        db.register_pool(mig_repo.pool().clone());
        mig_repo
            .migrate()
            .await
            .expect("run store-mysql migrations inside isolated database");
        mig_repo.pool().close().await;

        let repo = MysqlItemRepository::connect(&db.database_url, cfg)
            .await
            .expect("connect MysqlItemRepository in isolated database");
        db.register_pool(repo.pool().clone());

        let ctx = IsolatedMysqlContext {
            repo,
            database_url: db.database_url.clone(),
            database_name: db.database_name.clone(),
        };
        test_fn(ctx).await;
    })
    .await;
}
