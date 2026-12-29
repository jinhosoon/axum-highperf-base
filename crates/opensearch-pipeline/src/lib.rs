//! Standalone OpenSearch scientific-paper lexical pipeline crate.
//!
//! Intentionally independent of `domain::port::ItemRepository`, `search-core`, and `rust-api`
//! so OpenSearch's native custom analyzers, streaming `_bulk` ingestion, Query DSL, and `_explain`
//! scoring remain clean without lowest-common-denominator abstractions.

pub mod bulk;
pub mod cli;
pub mod client;
pub mod config;
pub mod error;
pub mod lifecycle;
pub mod mapping;
pub mod model;
pub mod query;
