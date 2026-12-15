#[cfg(feature = "mysql")]
#[test]
fn replace_database_in_url_preserves_query_and_fragment() {
    use test_support::mysql::replace_database_in_url;

    assert_eq!(
        replace_database_in_url("mysql://app:pass@127.0.0.1:3306/items", "test_123"),
        "mysql://app:pass@127.0.0.1:3306/test_123"
    );
    assert_eq!(
        replace_database_in_url(
            "mysql://app:pass@127.0.0.1:3306/items?ssl-mode=disabled#frag",
            "test_123"
        ),
        "mysql://app:pass@127.0.0.1:3306/test_123?ssl-mode=disabled#frag"
    );
    assert_eq!(
        replace_database_in_url("mysql://app:pass@127.0.0.1:3306", "test_123"),
        "mysql://app:pass@127.0.0.1:3306/test_123"
    );
}

#[cfg(feature = "postgres")]
#[test]
fn append_search_path_to_url_preserves_query_and_fragment() {
    use test_support::postgres::append_search_path_to_url;

    assert_eq!(
        append_search_path_to_url("postgres://app:pass@127.0.0.1:5432/items", "test_123"),
        "postgres://app:pass@127.0.0.1:5432/items?options=-c%20search_path%3Dtest_123"
    );
    assert_eq!(
        append_search_path_to_url(
            "postgres://app:pass@127.0.0.1:5432/items?sslmode=disable#frag",
            "test_123"
        ),
        "postgres://app:pass@127.0.0.1:5432/items?sslmode=disable&options=-c%20search_path%3Dtest_123#frag"
    );
}
