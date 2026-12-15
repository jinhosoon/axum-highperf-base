use std::io::{Read, Write};
use std::net::TcpListener;
use std::thread;
use std::time::Duration;

use axum::{http::StatusCode, response::IntoResponse};
use http_body_util::BodyExt;
use rust_api::{
    detect_database_scheme, domain::error::AppError, http::error::HttpError, run_healthcheck,
    AppConfig, DatabaseScheme, ItemRepo, LoadTracker,
};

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
fn parse_db_statement_cache_capacity_and_run_migrations_handle_bounds() {
    assert_eq!(AppConfig::parse_db_statement_cache_capacity(None), 100);
    assert_eq!(AppConfig::parse_db_statement_cache_capacity(Some("0")), 0);
    assert_eq!(AppConfig::parse_db_statement_cache_capacity(Some(" 250 ")), 250);
    assert_eq!(AppConfig::parse_db_statement_cache_capacity(Some("1000")), 1000);
    assert_eq!(AppConfig::parse_db_statement_cache_capacity(Some("1001")), 100);
    assert_eq!(AppConfig::parse_db_statement_cache_capacity(Some("-1")), 100);
    assert_eq!(AppConfig::parse_db_statement_cache_capacity(Some("abc")), 100);

    assert!(AppConfig::parse_db_run_migrations(None));
    assert!(!AppConfig::parse_db_run_migrations(Some("false")));
    assert!(!AppConfig::parse_db_run_migrations(Some("0")));
    assert!(!AppConfig::parse_db_run_migrations(Some(" NO ")));
    assert!(!AppConfig::parse_db_run_migrations(Some("off")));
    assert!(AppConfig::parse_db_run_migrations(Some("true")));
    assert!(AppConfig::parse_db_run_migrations(Some("1")));
    assert!(AppConfig::parse_db_run_migrations(Some("yes")));
    assert!(AppConfig::parse_db_run_migrations(Some("on")));
    assert!(AppConfig::parse_db_run_migrations(Some("invalid")));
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

#[test]
fn app_config_from_env_and_bind_addr_return_bounded_defaults() {
    let cfg = AppConfig::from_env();
    assert!(!cfg.host.is_empty());
    assert!(cfg.port > 0);
    assert!(cfg.max_concurrency >= 1);
    assert!(cfg.max_in_memory_items >= 1);
    assert!((1..=200).contains(&cfg.db_max_connections));
    assert!((100..=60_000).contains(&cfg.db_statement_timeout_ms));
    assert!((1..=cfg.db_max_connections).contains(&cfg.db_search_max_concurrency));
    assert!(cfg.db_statement_cache_capacity <= 1_000);
    assert_eq!(cfg.bind_addr(), format!("{}:{}", cfg.host, cfg.port));
}

#[test]
fn healthcheck_returns_false_for_closed_eof_and_non_200_ports() {
    // 1. 닫힌 포트
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let closed_port = listener.local_addr().unwrap().port();
    drop(listener);
    assert!(!run_healthcheck(closed_port));

    // 2. HTTP 503 응답 서버
    let err_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let err_port = err_listener.local_addr().unwrap().port();
    let err_handle = thread::spawn(move || {
        if let Ok((mut stream, _)) = err_listener.accept() {
            let mut buf = [0u8; 256];
            let _ = stream.read(&mut buf);
            let _ = stream.write_all(
                b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            );
        }
    });
    assert!(!run_healthcheck(err_port));
    err_handle.join().unwrap();

    // 3. 응답 없이 즉시 연결 종료(EOF)
    let eof_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let eof_port = eof_listener.local_addr().unwrap().port();
    let eof_handle = thread::spawn(move || {
        if let Ok((stream, _)) = eof_listener.accept() {
            drop(stream);
        }
    });
    assert!(!run_healthcheck(eof_port));
    eof_handle.join().unwrap();
}

#[tokio::test]
async fn http_error_maps_all_variants_and_masks_internal_details() {
    let cases = [
        (
            AppError::NotFound("Item 1 missing".to_string()),
            StatusCode::NOT_FOUND,
            "Item 1 missing",
        ),
        (
            AppError::BadRequest("Invalid field".to_string()),
            StatusCode::BAD_REQUEST,
            "Invalid field",
        ),
        (
            AppError::Unauthorized("Missing key".to_string()),
            StatusCode::UNAUTHORIZED,
            "Missing key",
        ),
        (
            AppError::TooManyRequests("Bulkhead full".to_string()),
            StatusCode::TOO_MANY_REQUESTS,
            "Bulkhead full",
        ),
        (
            AppError::Internal("secret database password leak".to_string()),
            StatusCode::INTERNAL_SERVER_ERROR,
            "Internal server error",
        ),
    ];

    for (app_err, expected_status, expected_msg) in cases {
        let res = HttpError::from(app_err).into_response();
        assert_eq!(res.status(), expected_status);
        let bytes = res.into_body().collect().await.unwrap().to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(json["error"]["code"].as_u64().unwrap(), expected_status.as_u16() as u64);
        assert_eq!(json["error"]["message"].as_str().unwrap(), expected_msg);
    }
}

#[test]
fn detect_database_scheme_dispatches_and_rejects_invalid_urls() {
    assert_eq!(
        detect_database_scheme("postgres://user:pw@localhost/items").unwrap(),
        DatabaseScheme::Postgres
    );
    assert_eq!(
        detect_database_scheme("postgresql://user:pw@localhost/items").unwrap(),
        DatabaseScheme::Postgres
    );
    assert_eq!(
        detect_database_scheme("mysql://user:pw@localhost:3306/items").unwrap(),
        DatabaseScheme::Mysql
    );
    assert_eq!(
        detect_database_scheme("  mariadb://user:pw@localhost:3306/items  ").unwrap(),
        DatabaseScheme::Mysql
    );
    assert!(matches!(
        detect_database_scheme("sqlite://items.db"),
        Err(AppError::Internal(_))
    ));
    assert!(matches!(
        detect_database_scheme("not-a-url"),
        Err(AppError::Internal(_))
    ));
}

#[tokio::test]
async fn item_repo_from_config_rejects_unsupported_scheme_without_connecting() {
    let mut cfg = AppConfig::from_env();
    cfg.database_url = Some("sqlite://local.db".to_string());
    let err = ItemRepo::from_config(&cfg)
        .await
        .expect_err("unsupported scheme must fail before pool connect");
    assert!(matches!(err, AppError::Internal(_)));
}
