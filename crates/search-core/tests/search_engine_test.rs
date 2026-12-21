use std::collections::HashSet;

use domain::{
    error::AppError,
    model::{CreateItem, PageQuery, SearchQuery, UpdateItem},
    port::ItemRepository,
};
use search_core::SearchEngine;
use test_support::fixtures::REAL_ARXIV_PAPERS;
use uuid::Uuid;

#[tokio::test]
async fn crud_lifecycle_works() {
    let engine = SearchEngine::new();

    let created = engine
        .create(CreateItem {
            title: "Item 1".to_string(),
            content: "Content 1".to_string(),
        })
        .await
        .unwrap();

    let fetched = engine.find_by_id(created.id).await.unwrap().unwrap();
    assert_eq!(fetched.title, "Item 1");

    let updated = engine
        .update(
            created.id,
            UpdateItem {
                title: Some("Updated".to_string()),
                content: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(updated.title, "Updated");

    engine.delete(created.id).await.unwrap();
    assert!(engine.find_by_id(created.id).await.unwrap().is_none());
    assert_eq!(engine.len(), 0);
}

#[tokio::test]
async fn inverted_index_bm25_ranks_title_and_korean_tokens() {
    let engine = SearchEngine::new();

    let doc_title_match = engine
        .create(CreateItem {
            title: "Rust 역색인 BM25 검색 엔진".to_string(),
            content: "고성능 비동기 백엔드 아키텍처 설계".to_string(),
        })
        .await
        .unwrap();

    let doc_body_match = engine
        .create(CreateItem {
            title: "일반 백엔드 노트".to_string(),
            content: "Rust 언어로 간단한 서버를 만들고 bm25 개념을 참고함".to_string(),
        })
        .await
        .unwrap();

    let _doc_unrelated = engine
        .create(CreateItem {
            title: "Kubernetes Argo CD".to_string(),
            content: "GitOps 무중단 배포 파이프라인".to_string(),
        })
        .await
        .unwrap();

    let q = SearchQuery::try_new("rust bm25", Some(5)).unwrap();
    let results = engine.search(q).await.unwrap();

    assert_eq!(results.len(), 2);
    // 제목 가중치 부스팅 덕분에 doc_title_match가 1순위여야 함
    assert_eq!(results[0].item.id, doc_title_match.id);
    assert_eq!(results[1].item.id, doc_body_match.id);
    assert!(results[0].score > results[1].score);

    // 한글 토큰 검색 및 삭제 후 인덱스 동기화 검증
    let kr_results = engine
        .search(SearchQuery::try_new("역색인", Some(5)).unwrap())
        .await
        .unwrap();
    assert_eq!(kr_results.len(), 1);
    assert_eq!(kr_results[0].item.id, doc_title_match.id);

    engine.delete(doc_title_match.id).await.unwrap();
    let after_delete = engine
        .search(SearchQuery::try_new("역색인", Some(5)).unwrap())
        .await
        .unwrap();
    assert!(after_delete.is_empty());
}

#[tokio::test]
async fn keyset_pagination_traverses_real_arxiv_papers_without_duplicates_or_skips() {
    let engine = SearchEngine::new();
    let mut created_ids = Vec::new();
    for (title, content) in REAL_ARXIV_PAPERS {
        let item = engine
            .create(CreateItem {
                title: title.to_string(),
                content: content.to_string(),
            })
            .await
            .unwrap();
        created_ids.push(item.id);
    }

    let mut seen = Vec::new();
    let mut cursor: Option<String> = None;
    loop {
        let page = engine
            .find_page(PageQuery::try_new(Some(2), cursor.as_deref()).unwrap())
            .await
            .unwrap();
        for item in &page.items {
            seen.push(item.id);
        }
        if !page.has_more {
            assert!(page.next_cursor.is_none());
            break;
        }
        cursor = page.next_cursor;
    }

    assert_eq!(seen.len(), 5);
    let unique: HashSet<Uuid> = seen.iter().copied().collect();
    assert_eq!(unique.len(), 5);

    // 중간 항목 삭제 후 Keyset 커서가 삭제된 항목을 건너뛰며 정합성을 유지하는지 검증
    engine.delete(created_ids[2]).await.unwrap();
    let mut after_delete = Vec::new();
    cursor = None;
    loop {
        let page = engine
            .find_page(PageQuery::try_new(Some(2), cursor.as_deref()).unwrap())
            .await
            .unwrap();
        after_delete.extend(page.items.iter().map(|i| i.id));
        if !page.has_more {
            break;
        }
        cursor = page.next_cursor;
    }
    assert_eq!(after_delete.len(), 4);
    assert!(!after_delete.contains(&created_ids[2]));
}

#[tokio::test]
async fn topk_heap_matches_full_sort_ranking_on_real_arxiv_papers() {
    let engine = SearchEngine::new();
    for (title, content) in REAL_ARXIV_PAPERS {
        engine
            .create(CreateItem {
                title: title.to_string(),
                content: content.to_string(),
            })
            .await
            .unwrap();
    }

    // 단일어 경로("quantum"): 3편 매칭 (0704.0007, 0704.0034, 0704.0001)
    let full_single = engine
        .search(SearchQuery::try_new("quantum", Some(10)).unwrap())
        .await
        .unwrap();
    assert_eq!(full_single.len(), 3);
    let top2_single = engine
        .search(SearchQuery::try_new("quantum", Some(2)).unwrap())
        .await
        .unwrap();
    assert_eq!(top2_single.len(), 2);
    assert_eq!(top2_single[0].item.id, full_single[0].item.id);
    assert_eq!(top2_single[1].item.id, full_single[1].item.id);
    assert!(top2_single[0].score >= top2_single[1].score);

    // 다중어 경로("quantum graph cubes")
    let full_multi = engine
        .search(SearchQuery::try_new("quantum graph cubes", Some(10)).unwrap())
        .await
        .unwrap();
    assert!(full_multi.len() >= 4);
    let top2_multi = engine
        .search(SearchQuery::try_new("quantum graph cubes", Some(2)).unwrap())
        .await
        .unwrap();
    assert_eq!(top2_multi.len(), 2);
    assert_eq!(top2_multi[0].item.id, full_multi[0].item.id);
    assert_eq!(top2_multi[1].item.id, full_multi[1].item.id);
}

#[tokio::test]
async fn search_engine_covers_capacity_missing_ids_and_empty_queries() {
    let default_engine = SearchEngine::default();
    assert!(default_engine.is_empty());

    // 저장 상한(with_max_items) 초과 시 TooManyRequests 반환
    let capped = SearchEngine::with_max_items(2);
    for (title, content) in &REAL_ARXIV_PAPERS[..2] {
        capped
            .create(CreateItem {
                title: (*title).to_string(),
                content: (*content).to_string(),
            })
            .await
            .unwrap();
    }
    assert!(!capped.is_empty());
    let overflow = capped
        .create(CreateItem {
            title: REAL_ARXIV_PAPERS[2].0.to_string(),
            content: REAL_ARXIV_PAPERS[2].1.to_string(),
        })
        .await
        .unwrap_err();
    assert!(matches!(overflow, AppError::TooManyRequests(_)));

    // 미존재 ID update/delete -> NotFound, 불용어/미매칭 검색 -> 빈 결과
    assert!(matches!(
        capped
            .update(
                Uuid::new_v4(),
                UpdateItem {
                    title: Some("x".to_string()),
                    content: None
                }
            )
            .await,
        Err(AppError::NotFound(_))
    ));
    assert!(matches!(
        capped.delete(Uuid::new_v4()).await,
        Err(AppError::NotFound(_))
    ));
    assert!(capped
        .search(SearchQuery::try_new("...", Some(5)).unwrap())
        .await
        .unwrap()
        .is_empty());
    assert!(capped
        .search(SearchQuery::try_new("unmatchedtokenxyz", Some(5)).unwrap())
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn scientific_analyzer_preserves_compounds_tech_symbols_stopwords_and_stems() {
    let tokens = search_core::tokenize(
        "COVID-19 and C++ / C# quark-antiquark quantum_field energies graphs running hopping subprocesses",
    );
    assert!(tokens.contains(&"covid-19".to_string()));
    assert!(tokens.contains(&"covid".to_string()));
    assert!(tokens.contains(&"19".to_string()));
    assert!(tokens.contains(&"c++".to_string()));
    assert!(tokens.contains(&"c#".to_string()));
    assert!(tokens.contains(&"quark-antiquark".to_string()));
    assert!(tokens.contains(&"quark".to_string()));
    assert!(tokens.contains(&"antiquark".to_string()));
    assert!(tokens.contains(&"quantum_field".to_string()));
    assert!(tokens.contains(&"quantum".to_string()));
    assert!(!tokens.contains(&"and".to_string()));
    assert!(search_core::is_english_stopword("which"));
    assert!(!search_core::is_english_stopword("quantum"));

    // Plural/stem equivalence (`energies` <-> `energy`, `graphs` <-> `graph`, `subprocesses` <-> `subprocess`)
    let engine = SearchEngine::new();
    let paper = engine
        .create(CreateItem {
            title: "COVID-19 and C++ quark-antiquark simulations at LHC energies".to_string(),
            content: "Sparse graphs and gluon subprocesses hopped and running in quantum_field theory".to_string(),
        })
        .await
        .unwrap();

    for query_str in [
        "COVID-19",
        "covid",
        "C++",
        "quark-antiquark",
        "antiquark",
        "energy",
        "graph",
        "subprocess",
        "hop",
        "run",
        "theories",
    ] {
        let hits = engine
            .search(SearchQuery::try_new(query_str, Some(5)).unwrap())
            .await
            .unwrap();
        assert_eq!(hits.len(), 1, "expected match for query '{query_str}'");
        assert_eq!(hits[0].item.id, paper.id);
    }

    // Pure stopword query yields 0 terms -> empty result without error
    let stop_hits = engine
        .search(SearchQuery::try_new("the and which between", Some(5)).unwrap())
        .await
        .unwrap();
    assert!(stop_hits.is_empty());
}

#[tokio::test]
async fn index_batch_and_readiness_gate_enforce_bounds_and_atomicity() {
    let engine = SearchEngine::with_max_items(6);
    assert_eq!(engine.max_items(), 6);
    assert!(engine.is_ready());

    engine.set_ready(false);
    assert!(!engine.is_ready());

    assert_eq!(engine.index_batch(Vec::new()).await.unwrap(), 0);

    let batch: Vec<CreateItem> = REAL_ARXIV_PAPERS
        .iter()
        .map(|(t, c)| CreateItem {
            title: (*t).to_string(),
            content: (*c).to_string(),
        })
        .collect();
    let inserted = engine.index_batch(batch).await.unwrap();
    assert_eq!(inserted, 5);
    assert_eq!(engine.len(), 5);

    // Exceeding remaining capacity (5 + 2 > 6) must reject the whole batch without partial insert
    let overflow_batch = vec![
        CreateItem {
            title: REAL_ARXIV_PAPERS[0].0.to_string(),
            content: REAL_ARXIV_PAPERS[0].1.to_string(),
        },
        CreateItem {
            title: REAL_ARXIV_PAPERS[1].0.to_string(),
            content: REAL_ARXIV_PAPERS[1].1.to_string(),
        },
    ];
    let err = engine.index_batch(overflow_batch).await.unwrap_err();
    assert!(matches!(err, AppError::TooManyRequests(_)));
    assert_eq!(engine.len(), 5);

    engine.set_ready(true);
    assert!(engine.is_ready());
}
