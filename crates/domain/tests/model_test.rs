use std::sync::Arc;

use jiff::Timestamp;
use uuid::Uuid;

use domain::{
    constant_time_eq,
    error::AppError,
    model::{
        CorpusItemInput, CreateItem, Item, ItemContent, ItemTitle, PageCursor, PageQuery,
        SearchQuery, UpdateItem, DEFAULT_PAGE_LIMIT, DEFAULT_SEARCH_LIMIT, MAX_CONTENT_LEN,
        MAX_PAGE_LIMIT, MAX_QUERY_LEN, MAX_SEARCH_LIMIT, MAX_TITLE_LEN,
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

#[test]
fn corpus_item_generates_deterministic_v5_id_and_arxiv_timestamp() {
    let expected_id = Uuid::new_v5(
        &Uuid::NAMESPACE_URL,
        b"https://arxiv.org/abs/0704.0001",
    );
    let item_4digit = Item::try_new_from_corpus(CorpusItemInput {
        arxiv_id: Some("0704.0001".to_string()),
        title: "Diphoton Production".to_string(),
        content: "Perturbative QCD abstract".to_string(),
    })
    .unwrap();
    assert_eq!(item_4digit.id, expected_id);
    assert_eq!(item_4digit.created_at.to_string(), "2007-04-01T00:00:00Z");

    let item_5digit = Item::try_new_from_corpus(CorpusItemInput {
        arxiv_id: Some("2305.12345".to_string()),
        title: "Modern Paper".to_string(),
        content: "Five digit sequence".to_string(),
    })
    .unwrap();
    assert_eq!(
        item_5digit.id,
        Uuid::new_v5(&Uuid::NAMESPACE_URL, b"https://arxiv.org/abs/2305.12345")
    );
    assert_eq!(item_5digit.created_at.to_string(), "2023-05-01T00:00:00Z");

    // Non-matching formats (legacy, invalid month, version suffix) keep v5 ID and fall back to UNIX_EPOCH
    for weird in ["hep-th/9901001", "0713.0001", "0704.0001v2", "custom-id"] {
        let item = Item::try_new_from_corpus(CorpusItemInput {
            arxiv_id: Some(weird.to_string()),
            title: "Weird ID".to_string(),
            content: "Body".to_string(),
        })
        .unwrap();
        assert_eq!(
            item.id,
            Uuid::new_v5(
                &Uuid::NAMESPACE_URL,
                format!("https://arxiv.org/abs/{weird}").as_bytes()
            )
        );
        assert_eq!(item.created_at, Timestamp::UNIX_EPOCH, "arxiv_id={weird}");
    }

    // Missing/blank arxiv_id uses length-prefixed (title, content) v5 ID and UNIX_EPOCH
    let a = Item::try_new_from_corpus(CorpusItemInput {
        arxiv_id: None,
        title: "ab".to_string(),
        content: "c".to_string(),
    })
    .unwrap();
    let b = Item::try_new_from_corpus(CorpusItemInput {
        arxiv_id: Some("   ".to_string()),
        title: "a".to_string(),
        content: "bc".to_string(),
    })
    .unwrap();
    assert_ne!(a.id, b.id, "length prefix must prevent boundary collisions");
    assert_eq!(a.created_at, Timestamp::UNIX_EPOCH);
    assert_eq!(b.created_at, Timestamp::UNIX_EPOCH);

    let a_repeat = Item::try_new_from_corpus(CorpusItemInput {
        arxiv_id: None,
        title: "  ab  ".to_string(),
        content: "c".to_string(),
    })
    .unwrap();
    assert_eq!(a.id, a_repeat.id);
}
