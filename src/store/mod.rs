pub mod memory;

use std::sync::Arc;
use uuid::Uuid;

use domain::{
    error::AppError,
    model::{CreateItem, Item, ItemPage, PageQuery, ScoredItem, SearchQuery, UpdateItem},
    port::ItemRepository,
};

use crate::config::AppConfig;

pub use memory::{InMemoryItemRepository, DEFAULT_MAX_IN_MEMORY_ITEMS};
#[cfg(feature = "postgres")]
pub use store_postgres::{PostgresItemRepository, PostgresPoolConfig};

/// 닫힌 다형성(Closed Polymorphism) 기반 저장소 열거형
///
/// 제네릭(`<R: ItemRepository>`)과 터보피쉬(`::<R>`) 전염을 제거하면서도
/// `Box<dyn Future>` 동적 할당 없이 컴파일 타임 정적 디스패치를 유지합니다.
#[derive(Debug, Clone)]
pub enum ItemRepo {
    Memory(InMemoryItemRepository),
    #[cfg(feature = "postgres")]
    Postgres(PostgresItemRepository),
}

impl ItemRepo {
    pub fn in_memory() -> Self {
        Self::Memory(InMemoryItemRepository::new())
    }

    pub fn in_memory_with_max_items(max_items: usize) -> Self {
        Self::Memory(InMemoryItemRepository::with_max_items(max_items))
    }

    /// 런타임 설정(`DATABASE_URL` 유무)에 따라 PostgreSQL 또는 InMemory 어댑터를 초기화
    pub async fn from_config(config: &AppConfig) -> Result<Self, AppError> {
        if let Some(database_url) = config.database_url.as_deref() {
            #[cfg(feature = "postgres")]
            {
                use std::time::Duration;

                let max_conns = u32::try_from(config.db_max_connections).unwrap_or(12);
                let mut pool_cfg = PostgresPoolConfig::with_max_connections(max_conns);
                pool_cfg.statement_timeout = Duration::from_millis(config.db_statement_timeout_ms);
                pool_cfg.statement_cache_capacity = config.db_statement_cache_capacity;
                pool_cfg.search_max_concurrency = config.db_search_max_concurrency;
                let repo = PostgresItemRepository::connect(database_url, pool_cfg).await?;
                if config.db_run_migrations {
                    repo.migrate().await?;
                }
                return Ok(Self::Postgres(repo));
            }
            #[cfg(not(feature = "postgres"))]
            {
                let _ = database_url;
                return Err(AppError::Internal(
                    "DATABASE_URL is configured, but `postgres` feature is disabled at compile time"
                        .to_string(),
                ));
            }
        }

        Ok(Self::in_memory_with_max_items(config.max_in_memory_items))
    }

    pub fn backend_name(&self) -> &'static str {
        match self {
            Self::Memory(_) => "InMemory",
            #[cfg(feature = "postgres")]
            Self::Postgres(_) => "PostgreSQL",
        }
    }

    pub async fn health_check(&self) -> Result<(), AppError> {
        match self {
            Self::Memory(_) => Ok(()),
            #[cfg(feature = "postgres")]
            Self::Postgres(repo) => repo.health_check().await,
        }
    }

    pub async fn find_page(&self, query: PageQuery) -> Result<ItemPage, AppError> {
        match self {
            Self::Memory(repo) => repo.find_page(query).await,
            #[cfg(feature = "postgres")]
            Self::Postgres(repo) => repo.find_page(query).await,
        }
    }

    pub async fn find_by_id(&self, id: Uuid) -> Result<Option<Arc<Item>>, AppError> {
        match self {
            Self::Memory(repo) => repo.find_by_id(id).await,
            #[cfg(feature = "postgres")]
            Self::Postgres(repo) => repo.find_by_id(id).await,
        }
    }

    pub async fn create(&self, input: CreateItem) -> Result<Arc<Item>, AppError> {
        match self {
            Self::Memory(repo) => repo.create(input).await,
            #[cfg(feature = "postgres")]
            Self::Postgres(repo) => repo.create(input).await,
        }
    }

    pub async fn update(&self, id: Uuid, input: UpdateItem) -> Result<Arc<Item>, AppError> {
        match self {
            Self::Memory(repo) => repo.update(id, input).await,
            #[cfg(feature = "postgres")]
            Self::Postgres(repo) => repo.update(id, input).await,
        }
    }

    pub async fn delete(&self, id: Uuid) -> Result<(), AppError> {
        match self {
            Self::Memory(repo) => repo.delete(id).await,
            #[cfg(feature = "postgres")]
            Self::Postgres(repo) => repo.delete(id).await,
        }
    }

    pub async fn search(&self, query: SearchQuery) -> Result<Vec<ScoredItem>, AppError> {
        match self {
            Self::Memory(repo) => repo.search(query).await,
            #[cfg(feature = "postgres")]
            Self::Postgres(repo) => repo.search(query).await,
        }
    }
}

#[cfg(feature = "postgres")]
impl From<PostgresItemRepository> for ItemRepo {
    fn from(repo: PostgresItemRepository) -> Self {
        Self::Postgres(repo)
    }
}

impl From<InMemoryItemRepository> for ItemRepo {
    fn from(repo: InMemoryItemRepository) -> Self {
        Self::Memory(repo)
    }
}
