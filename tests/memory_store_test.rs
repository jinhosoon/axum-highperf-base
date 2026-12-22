use rust_api::{
    domain::model::{CreateItem, UpdateItem},
    AppConfig, ItemRepo, ReadinessStatus, SearchEngine,
};
use test_support::fixtures::REAL_ARXIV_PAPERS;

#[tokio::test]
async fn item_repo_wrapper_delegates_to_search_engine() {
    let mut cfg = AppConfig::from_env();
    cfg.max_in_memory_items = 10;
    let from_cfg = ItemRepo::from_config(&cfg).await.unwrap();
    assert_eq!(from_cfg.backend_name(), "InMemory");

    let wrapped = ItemRepo::from(SearchEngine::new());
    let bounded_repo = ItemRepo::in_memory_with_max_items(5);
    assert_eq!(wrapped.backend_name(), "InMemory");
    let created = bounded_repo
        .create(CreateItem {
            title: REAL_ARXIV_PAPERS[4].0.to_string(),
            content: REAL_ARXIV_PAPERS[4].1.to_string(),
        })
        .await
        .unwrap();
    let updated = bounded_repo
        .update(
            created.id,
            UpdateItem {
                title: None,
                content: Some(REAL_ARXIV_PAPERS[0].1.to_string()),
            },
        )
        .await
        .unwrap();
    assert_eq!(updated.content.as_str(), REAL_ARXIV_PAPERS[0].1);

    assert_eq!(
        bounded_repo.readiness(),
        ReadinessStatus::Ready { indexed_items: 1 }
    );
    bounded_repo.set_ready(false);
    assert_eq!(
        bounded_repo.readiness(),
        ReadinessStatus::WarmingUp { indexed_items: 1 }
    );
    bounded_repo.set_ready(true);
    assert_eq!(
        bounded_repo.readiness(),
        ReadinessStatus::Ready { indexed_items: 1 }
    );
}
