use std::time::Duration;

use rust_api::{AppConfig, LoadTracker};

#[test]
fn parse_max_concurrency_handles_bounds() {
    assert_eq!(AppConfig::parse_max_concurrency(None), 1024);
    assert_eq!(AppConfig::parse_max_concurrency(Some("0")), 1024);
    assert_eq!(
        AppConfig::parse_max_concurrency(Some(&usize::MAX.to_string())),
        1024
    );
    assert_eq!(AppConfig::parse_max_concurrency(Some("512")), 512);
    assert_eq!(
        AppConfig::parse_max_concurrency(Some(
            &tokio::sync::Semaphore::MAX_PERMITS.to_string()
        )),
        tokio::sync::Semaphore::MAX_PERMITS
    );
}

#[test]
fn parse_max_in_memory_items_handles_bounds() {
    assert_eq!(AppConfig::parse_max_in_memory_items(None), 50_000);
    assert_eq!(AppConfig::parse_max_in_memory_items(Some("0")), 50_000);
    assert_eq!(
        AppConfig::parse_max_in_memory_items(Some("150000")),
        150_000
    );
}

#[test]
fn parse_db_max_connections_handles_bounds() {
    let default_conns = AppConfig::default_db_max_connections();
    assert!((4..=32).contains(&default_conns));
    assert_eq!(AppConfig::parse_db_max_connections(None), default_conns);
    assert_eq!(AppConfig::parse_db_max_connections(Some("0")), default_conns);
    assert_eq!(AppConfig::parse_db_max_connections(Some("201")), default_conns);
    assert_eq!(AppConfig::parse_db_max_connections(Some("200")), 200);
    assert_eq!(AppConfig::parse_db_max_connections(Some("64")), 64);
}

#[test]
fn parse_db_statement_timeout_and_search_bulkhead_handle_bounds() {
    assert_eq!(AppConfig::parse_db_statement_timeout_ms(None), 5_000);
    assert_eq!(AppConfig::parse_db_statement_timeout_ms(Some("99")), 5_000);
    assert_eq!(
        AppConfig::parse_db_statement_timeout_ms(Some("60001")),
        5_000
    );
    assert_eq!(
        AppConfig::parse_db_statement_timeout_ms(Some("2500")),
        2_500
    );

    assert_eq!(AppConfig::parse_db_search_max_concurrency(None, 12), 6);
    assert_eq!(AppConfig::parse_db_search_max_concurrency(Some("0"), 12), 6);
    assert_eq!(
        AppConfig::parse_db_search_max_concurrency(Some("13"), 12),
        6
    );
    assert_eq!(
        AppConfig::parse_db_search_max_concurrency(Some("10"), 12),
        10
    );
}

#[test]
fn rif_guard_releases_on_drop_and_updates_ema() {
    let tracker = LoadTracker::new(4);
    assert_eq!(tracker.snapshot().rif, 0);

    {
        let _guard = tracker.try_acquire().expect("slot 1 available");
        assert_eq!(tracker.snapshot().rif, 1);
        // Guarantee non-zero microsecond measurement across platforms
        std::thread::sleep(Duration::from_millis(1));
    }

    let snap = tracker.snapshot();
    assert_eq!(snap.rif, 0);
    assert_eq!(snap.completed_total, 1);
    assert!(snap.latency_ema_us >= 500, "ema_us={}", snap.latency_ema_us);
}

#[test]
fn load_tracker_sheds_above_max_rif() {
    let tracker = LoadTracker::new(2);
    let g1 = tracker.try_acquire().expect("slot 1 available");
    let _g2 = tracker.try_acquire().expect("slot 2 available");

    assert!(tracker.try_acquire().is_none(), "slot 3 should be shed");
    let snap = tracker.snapshot();
    assert_eq!(snap.rif, 2);
    assert_eq!(snap.shed_total, 1);

    drop(g1);
    assert_eq!(tracker.snapshot().rif, 1);
    let _g3 = tracker
        .try_acquire()
        .expect("slot freed after dropping guard");
    assert_eq!(tracker.snapshot().rif, 2);
}
