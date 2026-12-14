#![cfg(feature = "postgres")]

use std::str::FromStr;

use sqlx::postgres::PgConnectOptions;
use test_support::postgres::append_search_path_to_url;

#[test]
fn isolated_search_path_url_preserves_query_params_and_parses_in_sqlx() {
    let plain = append_search_path_to_url(
        "postgres://app:pass@127.0.0.1:5432/items",
        "test_schema_1",
    );
    assert_eq!(
        plain,
        "postgres://app:pass@127.0.0.1:5432/items?options=-c%20search_path%3Dtest_schema_1"
    );
    assert!(PgConnectOptions::from_str(&plain).is_ok());

    let with_params = append_search_path_to_url(
        "postgres://app:pass@127.0.0.1:5432/items?sslmode=disable",
        "test_schema_2",
    );
    assert_eq!(
        with_params,
        "postgres://app:pass@127.0.0.1:5432/items?sslmode=disable&options=-c%20search_path%3Dtest_schema_2"
    );
    assert!(PgConnectOptions::from_str(&with_params).is_ok());
}
