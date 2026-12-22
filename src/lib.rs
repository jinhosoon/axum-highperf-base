pub use domain;
pub use grpc_service;
pub use search_core;

pub mod cli;
pub mod config;
pub mod http;
pub mod loader;
pub mod server;
pub mod store;
pub mod telemetry;

pub use cli::run_healthcheck;
pub use config::AppConfig;
pub use domain::WritePolicy;
pub use http::probe::{LoadTracker, ProbeSnapshot, RifGuard};
pub use http::{create_router, create_router_with_tracker};
pub use loader::{load_corpus_jsonl, CorpusLoadStats, DEFAULT_LOADER_BATCH_SIZE};
pub use server::{serve_unified, serve_unified_from_config, serve_unified_with_incoming};
pub use store::{InMemoryItemRepository, ItemRepo, ReadinessStatus, SearchEngine};
