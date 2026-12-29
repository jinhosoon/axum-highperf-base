use std::sync::Arc;
use uuid::Uuid;

use domain::{
    error::AppError,
    model::{
        CorpusItemInput, CreateItem, Item, ItemPage, PageQuery, ScoredItem, SearchQuery, UpdateItem,
    },
    port::ItemRepository,
};

use crate::config::AppConfig;

pub use search_core::{
    InMemoryItemRepository, SearchEngine, DEFAULT_MAX_IN_MEMORY_ITEMS, DEFAULT_MAX_ITEMS,
};

/// 준비 상태(Readiness) 열거형 (기존 `AppError::TooManyRequests` 오용 제거)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadinessStatus {
    Ready { indexed_items: usize },
    WarmingUp { indexed_items: usize },
}

/// 닫힌 다형성(Closed Polymorphism) 기반 저장소 열거형
///
/// 제네릭(`<R: ItemRepository>`)과 터보피쉬(`::<R>`) 전염을 제거하면서도
/// `Box<dyn Future>` 동적 할당 없이 컴파일 타임 정적 디스패치를 유지합니다.
#[derive(Debug, Clone)]
pub enum ItemRepo {
    Memory(SearchEngine),
}

impl ItemRepo {
    pub fn in_memory() -> Self {
        Self::Memory(SearchEngine::new())
    }

    pub fn in_memory_with_max_items(max_items: usize) -> Self {
        Self::Memory(SearchEngine::with_max_items(max_items))
    }

    /// 런타임 설정에 따라 검색 엔진 저장소 어댑터를 초기화
    pub async fn from_config(config: &AppConfig) -> Result<Self, AppError> {
        if std::env::var_os("DATABASE_URL").is_some_and(|v| !v.is_empty()) {
            tracing::warn!(
                "DATABASE_URL is set but ignored: external PostgreSQL support was moved to rdb-benchmark-lab; items are stored in memory only and lost on restart"
            );
        }
        Ok(Self::in_memory_with_max_items(config.max_in_memory_items))
    }

    pub fn backend_name(&self) -> &'static str {
        match self {
            Self::Memory(_) => "InMemory",
        }
    }

    pub fn as_search_engine(&self) -> &SearchEngine {
        match self {
            Self::Memory(engine) => engine,
        }
    }

    pub fn len(&self) -> usize {
        match self {
            Self::Memory(engine) => engine.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn is_ready(&self) -> bool {
        match self {
            Self::Memory(engine) => engine.is_ready(),
        }
    }

    pub fn set_ready(&self, ready: bool) {
        match self {
            Self::Memory(engine) => engine.set_ready(ready),
        }
    }

    pub async fn index_batch(&self, inputs: Vec<CreateItem>) -> Result<usize, AppError> {
        match self {
            Self::Memory(engine) => engine.index_batch(inputs).await,
        }
    }

    pub async fn index_corpus_batch(
        &self,
        inputs: Vec<CorpusItemInput>,
    ) -> Result<usize, AppError> {
        match self {
            Self::Memory(engine) => engine.index_corpus_batch(inputs).await,
        }
    }

    pub fn readiness(&self) -> ReadinessStatus {
        let ready = self.is_ready();
        let indexed_items = self.len();
        if ready {
            ReadinessStatus::Ready { indexed_items }
        } else {
            ReadinessStatus::WarmingUp { indexed_items }
        }
    }

    pub async fn find_page(&self, query: PageQuery) -> Result<ItemPage, AppError> {
        match self {
            Self::Memory(repo) => repo.find_page(query).await,
        }
    }

    pub async fn find_by_id(&self, id: Uuid) -> Result<Option<Arc<Item>>, AppError> {
        match self {
            Self::Memory(repo) => repo.find_by_id(id).await,
        }
    }

    pub async fn create(&self, input: CreateItem) -> Result<Arc<Item>, AppError> {
        match self {
            Self::Memory(repo) => repo.create(input).await,
        }
    }

    pub async fn update(&self, id: Uuid, input: UpdateItem) -> Result<Arc<Item>, AppError> {
        match self {
            Self::Memory(repo) => repo.update(id, input).await,
        }
    }

    pub async fn delete(&self, id: Uuid) -> Result<(), AppError> {
        match self {
            Self::Memory(repo) => repo.delete(id).await,
        }
    }

    pub async fn search(&self, query: SearchQuery) -> Result<Vec<ScoredItem>, AppError> {
        match self {
            Self::Memory(repo) => repo.search(query).await,
        }
    }
}

impl From<SearchEngine> for ItemRepo {
    fn from(repo: SearchEngine) -> Self {
        Self::Memory(repo)
    }
}
