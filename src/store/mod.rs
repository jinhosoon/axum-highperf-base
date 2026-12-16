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
#[cfg(feature = "mysql")]
pub use store_mysql::{MysqlItemRepository, MysqlPoolConfig};
#[cfg(feature = "postgres")]
pub use store_postgres::{PostgresItemRepository, PostgresPoolConfig};

/// `DATABASE_URL` 스킴에서 판별되는 영속 저장소 백엔드 종류
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DatabaseScheme {
    Postgres,
    Mysql,
}

/// `DATABASE_URL` 스킴을 판별해 PostgreSQL 또는 MySQL 어댑터를 선택합니다.
pub fn detect_database_scheme(database_url: &str) -> Result<DatabaseScheme, AppError> {
    let trimmed = database_url.trim();
    let scheme = trimmed
        .split_once("://")
        .map(|(s, _)| s.to_ascii_lowercase())
        .ok_or_else(|| {
            AppError::Internal(
                "DATABASE_URL must start with a valid scheme (postgres:// or mysql://)".to_string(),
            )
        })?;

    match scheme.as_str() {
        "postgres" | "postgresql" => Ok(DatabaseScheme::Postgres),
        "mysql" | "mariadb" => Ok(DatabaseScheme::Mysql),
        other => Err(AppError::Internal(format!(
            "Unsupported DATABASE_URL scheme '{other}'; expected postgres:// or mysql://"
        ))),
    }
}

/// 닫힌 다형성(Closed Polymorphism) 기반 저장소 열거형
///
/// 제네릭(`<R: ItemRepository>`)과 터보피쉬(`::<R>`) 전염을 제거하면서도
/// `Box<dyn Future>` 동적 할당 없이 컴파일 타임 정적 디스패치를 유지합니다.
#[derive(Debug, Clone)]
pub enum ItemRepo {
    Memory(InMemoryItemRepository),
    #[cfg(feature = "postgres")]
    Postgres(PostgresItemRepository),
    #[cfg(feature = "mysql")]
    Mysql(MysqlItemRepository),
}

impl ItemRepo {
    pub fn in_memory() -> Self {
        Self::Memory(InMemoryItemRepository::new())
    }

    pub fn in_memory_with_max_items(max_items: usize) -> Self {
        Self::Memory(InMemoryItemRepository::with_max_items(max_items))
    }

    /// 런타임 설정(`DATABASE_URL` 스킴 및 유무)에 따라 PostgreSQL, MySQL 또는 InMemory 어댑터를 초기화
    pub async fn from_config(config: &AppConfig) -> Result<Self, AppError> {
        if let Some(database_url) = config.database_url.as_deref() {
            #[cfg_attr(
                not(any(feature = "postgres", feature = "mysql")),
                allow(unused_variables)
            )]
            let max_conns = u32::try_from(config.db_max_connections).unwrap_or(12);
            #[cfg_attr(
                not(any(feature = "postgres", feature = "mysql")),
                allow(unused_variables)
            )]
            let statement_timeout = std::time::Duration::from_millis(config.db_statement_timeout_ms);
            match detect_database_scheme(database_url)? {
                DatabaseScheme::Postgres => {
                    #[cfg(feature = "postgres")]
                    {
                        let mut pool_cfg = PostgresPoolConfig::with_max_connections(max_conns);
                        pool_cfg.statement_timeout = statement_timeout;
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
                        return Err(AppError::Internal(
                            "PostgreSQL DATABASE_URL is configured, but `postgres` feature is disabled at compile time"
                                .to_string(),
                        ));
                    }
                }
                DatabaseScheme::Mysql => {
                    #[cfg(feature = "mysql")]
                    {
                        let mut pool_cfg = MysqlPoolConfig::with_max_connections(max_conns);
                        pool_cfg.statement_timeout = statement_timeout;
                        pool_cfg.statement_cache_capacity = config.db_statement_cache_capacity;
                        pool_cfg.search_max_concurrency = config.db_search_max_concurrency;
                        let repo = MysqlItemRepository::connect(database_url, pool_cfg).await?;
                        if config.db_run_migrations {
                            repo.migrate().await?;
                        }
                        return Ok(Self::Mysql(repo));
                    }
                    #[cfg(not(feature = "mysql"))]
                    {
                        return Err(AppError::Internal(
                            "MySQL DATABASE_URL is configured, but `mysql` feature is disabled at compile time"
                                .to_string(),
                        ));
                    }
                }
            }
        }

        Ok(Self::in_memory_with_max_items(config.max_in_memory_items))
    }

    pub fn backend_name(&self) -> &'static str {
        match self {
            Self::Memory(_) => "InMemory",
            #[cfg(feature = "postgres")]
            Self::Postgres(_) => "PostgreSQL",
            #[cfg(feature = "mysql")]
            Self::Mysql(_) => "MySQL",
        }
    }

    pub async fn health_check(&self) -> Result<(), AppError> {
        match self {
            Self::Memory(_) => Ok(()),
            #[cfg(feature = "postgres")]
            Self::Postgres(repo) => repo.health_check().await,
            #[cfg(feature = "mysql")]
            Self::Mysql(repo) => repo.health_check().await,
        }
    }

    pub async fn find_page(&self, query: PageQuery) -> Result<ItemPage, AppError> {
        match self {
            Self::Memory(repo) => repo.find_page(query).await,
            #[cfg(feature = "postgres")]
            Self::Postgres(repo) => repo.find_page(query).await,
            #[cfg(feature = "mysql")]
            Self::Mysql(repo) => repo.find_page(query).await,
        }
    }

    pub async fn find_by_id(&self, id: Uuid) -> Result<Option<Arc<Item>>, AppError> {
        match self {
            Self::Memory(repo) => repo.find_by_id(id).await,
            #[cfg(feature = "postgres")]
            Self::Postgres(repo) => repo.find_by_id(id).await,
            #[cfg(feature = "mysql")]
            Self::Mysql(repo) => repo.find_by_id(id).await,
        }
    }

    pub async fn create(&self, input: CreateItem) -> Result<Arc<Item>, AppError> {
        match self {
            Self::Memory(repo) => repo.create(input).await,
            #[cfg(feature = "postgres")]
            Self::Postgres(repo) => repo.create(input).await,
            #[cfg(feature = "mysql")]
            Self::Mysql(repo) => repo.create(input).await,
        }
    }

    pub async fn update(&self, id: Uuid, input: UpdateItem) -> Result<Arc<Item>, AppError> {
        match self {
            Self::Memory(repo) => repo.update(id, input).await,
            #[cfg(feature = "postgres")]
            Self::Postgres(repo) => repo.update(id, input).await,
            #[cfg(feature = "mysql")]
            Self::Mysql(repo) => repo.update(id, input).await,
        }
    }

    pub async fn delete(&self, id: Uuid) -> Result<(), AppError> {
        match self {
            Self::Memory(repo) => repo.delete(id).await,
            #[cfg(feature = "postgres")]
            Self::Postgres(repo) => repo.delete(id).await,
            #[cfg(feature = "mysql")]
            Self::Mysql(repo) => repo.delete(id).await,
        }
    }

    pub async fn search(&self, query: SearchQuery) -> Result<Vec<ScoredItem>, AppError> {
        match self {
            Self::Memory(repo) => repo.search(query).await,
            #[cfg(feature = "postgres")]
            Self::Postgres(repo) => repo.search(query).await,
            #[cfg(feature = "mysql")]
            Self::Mysql(repo) => repo.search(query).await,
        }
    }
}

#[cfg(feature = "postgres")]
impl From<PostgresItemRepository> for ItemRepo {
    fn from(repo: PostgresItemRepository) -> Self {
        Self::Postgres(repo)
    }
}

#[cfg(feature = "mysql")]
impl From<MysqlItemRepository> for ItemRepo {
    fn from(repo: MysqlItemRepository) -> Self {
        Self::Mysql(repo)
    }
}

impl From<InMemoryItemRepository> for ItemRepo {
    fn from(repo: InMemoryItemRepository) -> Self {
        Self::Memory(repo)
    }
}
