use std::time::Duration;

use store_postgres::{default_max_connections, PostgresPoolConfig};

#[test]
fn default_pool_config_has_bounded_settings() {
    let cfg = PostgresPoolConfig::default();
    let expected_max = default_max_connections();
    assert!((4..=32).contains(&expected_max));
    assert_eq!(cfg.max_connections, expected_max);
    assert_eq!(cfg.min_connections, 4.min(expected_max));
    assert_eq!(cfg.acquire_timeout, Duration::from_secs(3));
    assert_eq!(cfg.idle_timeout, Duration::from_secs(300));
    assert_eq!(cfg.statement_timeout, Duration::from_secs(5));
    assert_eq!(cfg.statement_cache_capacity, 100);
    assert_eq!(
        cfg.resolved_search_max_concurrency(),
        ((expected_max as usize) / 2).max(1)
    );
}

#[test]
fn pool_config_clamps_min_and_search_concurrency() {
    let cfg = PostgresPoolConfig::with_max_connections(2);
    assert_eq!(cfg.max_connections, 2);
    assert_eq!(cfg.resolved_min_connections(), 2);
    assert_eq!(cfg.resolved_search_max_concurrency(), 1);

    let mut custom = PostgresPoolConfig::with_max_connections(12);
    custom.search_max_concurrency = 99;
    assert_eq!(custom.resolved_search_max_concurrency(), 12);

    let zero_cfg = PostgresPoolConfig::with_max_connections(0);
    assert_eq!(zero_cfg.max_connections, 1);
    assert_eq!(zero_cfg.resolved_min_connections(), 1);
    assert_eq!(zero_cfg.resolved_search_max_concurrency(), 1);
}

#[test]
fn migration_sql_contains_expected_gin_and_keyset_ddl() {
    let ddl = include_str!("../migrations/0001_create_items.sql");
    assert!(ddl.contains("GENERATED ALWAYS AS"));
    assert!(ddl.contains("idx_items_created_id"));
    assert!(ddl.contains("idx_items_search_tsv_gin"));
    assert!(ddl.contains("USING GIN (search_tsv)"));

    let tune_ddl = include_str!("../migrations/0002_tune_fts_storage.sql");
    assert!(tune_ddl.contains("SET STORAGE MAIN"));
    assert!(tune_ddl.contains("COMPRESSION lz4"));
}
