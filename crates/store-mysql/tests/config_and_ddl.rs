use std::time::Duration;

use store_mysql::{build_boolean_fts_query, default_max_connections, MysqlPoolConfig};

#[test]
fn default_pool_config_has_bounded_settings() {
    let cfg = MysqlPoolConfig::default();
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
    let cfg = MysqlPoolConfig::with_max_connections(2);
    assert_eq!(cfg.max_connections, 2);
    assert_eq!(cfg.resolved_min_connections(), 2);
    assert_eq!(cfg.resolved_search_max_concurrency(), 1);

    let mut custom = MysqlPoolConfig::with_max_connections(12);
    custom.search_max_concurrency = 99;
    assert_eq!(custom.resolved_search_max_concurrency(), 12);

    let zero_cfg = MysqlPoolConfig::with_max_connections(0);
    assert_eq!(zero_cfg.max_connections, 1);
    assert_eq!(zero_cfg.resolved_min_connections(), 1);
    assert_eq!(zero_cfg.resolved_search_max_concurrency(), 1);
}

#[test]
fn boolean_fts_query_sanitizes_operators_and_strips_stopwords() {
    assert_eq!(
        build_boolean_fts_query("quantum field"),
        Some("+quantum +field".to_string())
    );
    assert_eq!(
        build_boolean_fts_query("Neural network LEARNING"),
        Some("+neural +network +learning".to_string())
    );
    assert_eq!(
        build_boolean_fts_query("C++ -- (quantum)* foo! @quantum"),
        Some("+quantum +foo".to_string())
    );
    assert_eq!(
        build_boolean_fts_query("the quantum of light"),
        Some("+quantum +light".to_string())
    );
    // InnoDB 36개 기본 불용어(about/for/the 등) 및 <3자 토큰(to/in/a)은 제거되고, 목록 외 3자 토큰(and)은 유지됨
    assert_eq!(build_boolean_fts_query("the about for to in a"), None);
    assert_eq!(build_boolean_fts_query("and"), Some("+and".to_string()));
    assert_eq!(build_boolean_fts_query("+++ --- ** !!"), None);
}

#[test]
fn boolean_fts_query_matches_innodb_underscore_and_apostrophe_rules() {
    assert_eq!(
        build_boolean_fts_query("quantum_field"),
        Some("+quantum_field".to_string())
    );
    assert_eq!(
        build_boolean_fts_query("O'Reilly"),
        Some("+reilly".to_string())
    );
    assert_eq!(
        build_boolean_fts_query("O'Reilly's"),
        Some("+reilly".to_string())
    );
    assert_eq!(
        build_boolean_fts_query("don't"),
        Some("+don".to_string())
    );
    assert_eq!(
        build_boolean_fts_query("foo'bar"),
        Some("+foo +bar".to_string())
    );
    assert_eq!(
        build_boolean_fts_query("'quantum' foo''bar a'''b"),
        Some("+quantum +foo +bar".to_string())
    );
    assert_eq!(
        build_boolean_fts_query("O'Reilly quantum_field"),
        Some("+reilly +quantum_field".to_string())
    );
    assert_eq!(build_boolean_fts_query("''' ---"), None);
}

#[test]
fn migration_sql_contains_expected_innodb_fulltext_and_keyset_ddl() {
    let ddl = include_str!("../migrations/0001_create_items.sql");
    assert!(ddl.contains("BIGINT UNSIGNED NOT NULL AUTO_INCREMENT"));
    assert!(ddl.contains("BINARY(16) NOT NULL"));
    assert!(ddl.contains("DATETIME(6) NOT NULL"));
    assert!(ddl.contains("PRIMARY KEY (seq_id)"));
    assert!(ddl.contains("UNIQUE KEY uk_items_id (id)"));
    assert!(ddl.contains("KEY idx_items_created_id (created_at DESC, id DESC)"));
    assert!(ddl.contains("FULLTEXT KEY idx_items_fulltext (name, description)"));
    assert!(ddl.contains("ENGINE=InnoDB"));
}
