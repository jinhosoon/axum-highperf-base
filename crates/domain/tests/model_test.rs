use std::sync::Arc;

use jiff::Timestamp;
use uuid::Uuid;

use domain::{
    constant_time_eq,
    error::AppError,
    model::{
        CreateItem, Item, ItemContent, ItemTitle, PageCursor, PageQuery, SearchQuery, UpdateItem,
        DEFAULT_PAGE_LIMIT, DEFAULT_SEARCH_LIMIT, MAX_CONTENT_LEN, MAX_PAGE_LIMIT, MAX_QUERY_LEN,
        MAX_SEARCH_LIMIT, MAX_TITLE_LEN,
    },
    WritePolicy,
};

#[test]
fn creates_valid_item_and_trims_title() {
    let item = Item::try_new(CreateItem {
        title: "  Hello Rust  ".to_string(),
        content: "Hexagonal Architecture".to_string(),
    })
    .unwrap();

    assert_eq!(item.title, "Hello Rust");
    assert_eq!(item.content, "Hexagonal Architecture");
}

#[test]
fn rejects_empty_title() {
    let res = Item::try_new(CreateItem {
        title: "   ".to_string(),
        content: "body".to_string(),
    });
    assert!(matches!(res, Err(AppError::BadRequest(_))));
}

#[test]
fn rejects_oversized_title() {
    let res = Item::try_new(CreateItem {
        title: "a".repeat(MAX_TITLE_LEN + 1),
        content: "body".to_string(),
    });
    assert!(matches!(res, Err(AppError::BadRequest(_))));
}

#[test]
fn validates_search_query_and_limit() {
    let q = SearchQuery::try_new("  rust bm25  ", None).unwrap();
    assert_eq!(q.query(), "rust bm25");
    assert_eq!(q.limit(), DEFAULT_SEARCH_LIMIT);

    assert!(matches!(
        SearchQuery::try_new("   ", Some(10)),
        Err(AppError::BadRequest(_))
    ));
    assert!(matches!(
        SearchQuery::try_new("rust", Some(0)),
        Err(AppError::BadRequest(_))
    ));
    assert!(matches!(
        SearchQuery::try_new("rust", Some(MAX_SEARCH_LIMIT + 1)),
        Err(AppError::BadRequest(_))
    ));
}

#[test]
fn page_cursor_roundtrips_and_rejects_malformed() {
    let cursor = PageCursor {
        created_at: Timestamp::now(),
        id: Uuid::new_v4(),
    };
    let encoded = cursor.encode();
    let decoded = PageCursor::decode(&encoded).expect("valid cursor decodes");
    assert_eq!(decoded, cursor);

    for invalid in ["", "no_underscore_uuid", "123_notauuid", "abc_def"] {
        assert!(matches!(
            PageCursor::decode(invalid),
            Err(AppError::BadRequest(_))
        ));
    }
}

#[test]
fn page_query_validates_limit_bounds() {
    let default_q = PageQuery::try_new(None, None).expect("default page query");
    assert_eq!(default_q.limit(), DEFAULT_PAGE_LIMIT);
    assert!(default_q.cursor().is_none());

    assert!(matches!(
        PageQuery::try_new(Some(0), None),
        Err(AppError::BadRequest(_))
    ));
    assert!(matches!(
        PageQuery::try_new(Some(MAX_PAGE_LIMIT + 1), None),
        Err(AppError::BadRequest(_))
    ));
    assert!(matches!(
        PageQuery::try_new(Some(10), Some("bad-cursor")),
        Err(AppError::BadRequest(_))
    ));
}

#[test]
fn domain_newtypes_validation_display_and_apply_update_work() {
    let title = ItemTitle::try_new("  Quantum Diphoton  ").unwrap();
    let content = ItemContent::try_new("Perturbative QCD").unwrap();
    assert_eq!(title.as_ref(), "Quantum Diphoton");
    assert_eq!(content.as_ref(), "Perturbative QCD");
    assert_eq!(&*title, "Quantum Diphoton");
    assert_eq!(&*content, "Perturbative QCD");
    assert_eq!(format!("{title}"), "Quantum Diphoton");
    assert_eq!(format!("{content}"), "Perturbative QCD");

    assert!(matches!(
        ItemContent::try_new("x".repeat(MAX_CONTENT_LEN + 1)),
        Err(AppError::BadRequest(_))
    ));
    assert!(matches!(
        SearchQuery::try_new("q".repeat(MAX_QUERY_LEN + 1), Some(10)),
        Err(AppError::BadRequest(_))
    ));

    let mut item = Item::try_new(CreateItem {
        title: "Initial".to_string(),
        content: "Original body".to_string(),
    })
    .unwrap();

    // 잘못된 본문 업데이트 실패 시 기존 필드 보존
    assert!(matches!(
        item.apply_update(UpdateItem {
            title: Some("Temp".to_string()),
            content: Some("z".repeat(MAX_CONTENT_LEN + 1)),
        }),
        Err(AppError::BadRequest(_))
    ));
    assert_eq!(item.title, "Initial");

    item.apply_update(UpdateItem {
        title: Some("  Updated  ".to_string()),
        content: Some("Updated body".to_string()),
    })
    .unwrap();
    assert_eq!(item.title, "Updated");
    assert_eq!(item.content, "Updated body");
}

#[test]
fn constant_time_eq_compares_bytes_accurately() {
    assert!(constant_time_eq(b"", b""));
    assert!(constant_time_eq(b"secret-key", b"secret-key"));
    assert!(!constant_time_eq(b"secret-key", b"secret-kez"));
    assert!(!constant_time_eq(b"short", b"longer-key"));
}

#[test]
fn write_policy_fails_closed_and_prioritizes_api_key() {
    // Default is DenyAll (fail-closed)
    assert_eq!(WritePolicy::default(), WritePolicy::DenyAll);

    // No key + no opt-in -> DenyAll (even for any caller)
    let deny = WritePolicy::from_config(None, false);
    assert_eq!(deny, WritePolicy::DenyAll);
    assert!(!deny.is_authorized(None));
    assert!(!deny.is_authorized(Some("anything")));

    // Empty key + no opt-in -> DenyAll
    assert_eq!(
        WritePolicy::from_config(Some(Arc::from("")), false),
        WritePolicy::DenyAll
    );

    // No key + explicit opt-in -> AllowAll
    let allow = WritePolicy::from_config(None, true);
    assert_eq!(allow, WritePolicy::AllowAll);
    assert!(allow.is_authorized(None));
    assert!(allow.is_authorized(Some("ignored")));

    // Non-empty key ALWAYS takes precedence over opt-in flag
    let require = WritePolicy::from_config(Some(Arc::from("top-secret")), true);
    assert_eq!(require, WritePolicy::RequireKey(Arc::from("top-secret")));
    assert!(!require.is_authorized(None));
    assert!(!require.is_authorized(Some("wrong-key")));
    assert!(require.is_authorized(Some("top-secret")));
}
