use jiff::Timestamp;
use uuid::Uuid;

use domain::{
    error::AppError,
    model::{
        CreateItem, Item, PageCursor, PageQuery, SearchQuery, DEFAULT_PAGE_LIMIT,
        DEFAULT_SEARCH_LIMIT, MAX_PAGE_LIMIT, MAX_SEARCH_LIMIT, MAX_TITLE_LEN,
    },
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
