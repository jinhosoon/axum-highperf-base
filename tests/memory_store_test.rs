use std::collections::HashSet;

use rust_api::{
    domain::{
        model::{CreateItem, PageQuery, SearchQuery, UpdateItem},
        port::ItemRepository,
    },
    InMemoryItemRepository,
};
use test_support::fixtures::REAL_ARXIV_PAPERS;
use uuid::Uuid;

#[tokio::test]
async fn crud_lifecycle_works() {
    let repo = InMemoryItemRepository::new();

    let created = repo
        .create(CreateItem {
            title: "Item 1".to_string(),
            content: "Content 1".to_string(),
        })
        .await
        .unwrap();

    let fetched = repo.find_by_id(created.id).await.unwrap().unwrap();
    assert_eq!(fetched.title, "Item 1");

    let updated = repo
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

    repo.delete(created.id).await.unwrap();
    assert!(repo.find_by_id(created.id).await.unwrap().is_none());
    assert_eq!(repo.len(), 0);
}

#[tokio::test]
async fn inverted_index_bm25_ranks_title_and_korean_tokens() {
    let repo = InMemoryItemRepository::new();

    let doc_title_match = repo
        .create(CreateItem {
            title: "Rust 역색인 BM25 검색 엔진".to_string(),
            content: "고성능 비동기 백엔드 아키텍처 설계".to_string(),
        })
        .await
        .unwrap();

    let doc_body_match = repo
        .create(CreateItem {
            title: "일반 백엔드 노트".to_string(),
            content: "Rust 언어로 간단한 서버를 만들고 bm25 개념을 참고함".to_string(),
        })
        .await
        .unwrap();

    let _doc_unrelated = repo
        .create(CreateItem {
            title: "Kubernetes Argo CD".to_string(),
            content: "GitOps 무중단 배포 파이프라인".to_string(),
        })
        .await
        .unwrap();

    let q = SearchQuery::try_new("rust bm25", Some(5)).unwrap();
    let results = repo.search(q).await.unwrap();

    assert_eq!(results.len(), 2);
    // 제목 가중치 부스팅 덕분에 doc_title_match가 1순위여야 함
    assert_eq!(results[0].item.id, doc_title_match.id);
    assert_eq!(results[1].item.id, doc_body_match.id);
    assert!(results[0].score > results[1].score);

    // 한글 토큰 검색 및 삭제 후 인덱스 동기화 검증
    let kr_results = repo
        .search(SearchQuery::try_new("역색인", Some(5)).unwrap())
        .await
        .unwrap();
    assert_eq!(kr_results.len(), 1);
    assert_eq!(kr_results[0].item.id, doc_title_match.id);

    repo.delete(doc_title_match.id).await.unwrap();
    let after_delete = repo
        .search(SearchQuery::try_new("역색인", Some(5)).unwrap())
        .await
        .unwrap();
    assert!(after_delete.is_empty());
}

#[tokio::test]
async fn keyset_pagination_traverses_real_arxiv_papers_without_duplicates_or_skips() {
    let repo = InMemoryItemRepository::new();
    let mut created_ids = Vec::new();
    for (title, content) in REAL_ARXIV_PAPERS {
        let item = repo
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
        let page = repo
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
    repo.delete(created_ids[2]).await.unwrap();
    let mut after_delete = Vec::new();
    cursor = None;
    loop {
        let page = repo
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
    let repo = InMemoryItemRepository::new();
    for (title, content) in REAL_ARXIV_PAPERS {
        repo.create(CreateItem {
            title: title.to_string(),
            content: content.to_string(),
        })
        .await
        .unwrap();
    }

    // 단일어 경로("quantum"): 3편 매칭 (0704.0007, 0704.0034, 0704.0001)
    let full_single = repo
        .search(SearchQuery::try_new("quantum", Some(10)).unwrap())
        .await
        .unwrap();
    assert_eq!(full_single.len(), 3);
    let top2_single = repo
        .search(SearchQuery::try_new("quantum", Some(2)).unwrap())
        .await
        .unwrap();
    assert_eq!(top2_single.len(), 2);
    assert_eq!(top2_single[0].item.id, full_single[0].item.id);
    assert_eq!(top2_single[1].item.id, full_single[1].item.id);
    assert!(top2_single[0].score >= top2_single[1].score);

    // 다중어 경로("quantum graph cubes")
    let full_multi = repo
        .search(SearchQuery::try_new("quantum graph cubes", Some(10)).unwrap())
        .await
        .unwrap();
    assert!(full_multi.len() >= 4);
    let top2_multi = repo
        .search(SearchQuery::try_new("quantum graph cubes", Some(2)).unwrap())
        .await
        .unwrap();
    assert_eq!(top2_multi.len(), 2);
    assert_eq!(top2_multi[0].item.id, full_multi[0].item.id);
    assert_eq!(top2_multi[1].item.id, full_multi[1].item.id);
}
