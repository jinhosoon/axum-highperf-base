use super::*;

#[tokio::test]
async fn cancelled_create_does_not_leak_count_or_desync_index() {
    let repo = SearchEngine::new();
    let idx_guard = repo.index.write().await;

    {
        let fut = repo.create(CreateItem {
            title: "Cancelled item".to_string(),
            content: "Should never leak count or index".to_string(),
        });
        tokio::pin!(fut);
        tokio::select! {
            biased;
            res = &mut fut => panic!("create unexpectedly completed while index locked: {res:?}"),
            _ = tokio::task::yield_now() => {}
        }
    }
    drop(idx_guard);

    assert_eq!(repo.len(), 0);
    let page = repo
        .find_page(PageQuery::try_new(Some(10), None).unwrap())
        .await
        .unwrap();
    assert!(page.items.is_empty());
    assert!(!page.has_more);
    assert!(repo
        .search(SearchQuery::try_new("cancelled", Some(5)).unwrap())
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn cancelled_delete_preserves_item_and_index_consistency() {
    let repo = SearchEngine::new();
    let item1 = repo
        .create(CreateItem {
            title: "grpc grpc".to_string(),
            content: "x".to_string(),
        })
        .await
        .unwrap();
    let item2 = repo
        .create(CreateItem {
            title: "grpc".to_string(),
            content: "x".to_string(),
        })
        .await
        .unwrap();

    let shard_guard = repo.shards[shard_index(item1.id)].write().await;
    {
        let fut = repo.delete(item1.id);
        tokio::pin!(fut);
        tokio::select! {
            biased;
            res = &mut fut => panic!("delete unexpectedly completed while shard locked: {res:?}"),
            _ = tokio::task::yield_now() => {}
        }
    }
    drop(shard_guard);

    assert_eq!(repo.len(), 2);
    assert!(repo.find_by_id(item1.id).await.unwrap().is_some());
    let top1 = repo
        .search(SearchQuery::try_new("grpc", Some(1)).unwrap())
        .await
        .unwrap();
    assert_eq!(top1.len(), 1);
    assert_eq!(top1[0].item.id, item1.id);

    repo.delete(item1.id).await.unwrap();
    assert_eq!(repo.len(), 1);
    let after_real_delete = repo
        .search(SearchQuery::try_new("grpc", Some(1)).unwrap())
        .await
        .unwrap();
    assert_eq!(after_real_delete.len(), 1);
    assert_eq!(after_real_delete[0].item.id, item2.id);
}

#[tokio::test]
async fn cancelled_update_preserves_original_item_and_index() {
    let repo = SearchEngine::new();
    let created = repo
        .create(CreateItem {
            title: "original title".to_string(),
            content: "immutable body".to_string(),
        })
        .await
        .unwrap();

    let shard_guard = repo.shards[shard_index(created.id)].write().await;
    {
        let fut = repo.update(
            created.id,
            UpdateItem {
                title: Some("updated title".to_string()),
                content: None,
            },
        );
        tokio::pin!(fut);
        tokio::select! {
            biased;
            res = &mut fut => panic!("update unexpectedly completed while shard locked: {res:?}"),
            _ = tokio::task::yield_now() => {}
        }
    }
    drop(shard_guard);

    let stored = repo.find_by_id(created.id).await.unwrap().unwrap();
    assert_eq!(stored.title, "original title");
    assert_eq!(
        repo.search(SearchQuery::try_new("original", Some(5)).unwrap())
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(repo
        .search(SearchQuery::try_new("updated", Some(5)).unwrap())
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn cancelled_index_batch_does_not_leak_count_or_partial_items() {
    let repo = InMemoryItemRepository::new();
    let idx_guard = repo.index.write().await;

    {
        let fut = repo.index_batch(vec![
            CreateItem {
                title: "Batch Paper 1".to_string(),
                content: "Quantum chromodynamics".to_string(),
            },
            CreateItem {
                title: "Batch Paper 2".to_string(),
                content: "Sparse graphs".to_string(),
            },
        ]);
        tokio::pin!(fut);
        tokio::select! {
            biased;
            res = &mut fut => panic!("index_batch unexpectedly completed while index locked: {res:?}"),
            _ = tokio::task::yield_now() => {}
        }
    }
    drop(idx_guard);

    assert_eq!(repo.len(), 0);
    assert!(repo
        .search(SearchQuery::try_new("quantum", Some(5)).unwrap())
        .await
        .unwrap()
        .is_empty());
}
