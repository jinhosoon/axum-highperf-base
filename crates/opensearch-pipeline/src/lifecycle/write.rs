//! Alias write commands (`upsert`, `delete`) enforcing `?require_alias=true`.

use std::path::Path;
use std::time::Instant;

use serde::{Deserialize, Serialize};
use tokio::sync::watch;

use crate::bulk::{stream_bulk_batches, DeleteBulkOp, IndexBulkOp};
use crate::client::OpenSearchClient;
use crate::config::{BulkIngestConfig, IndexName};
use crate::error::PipelineError;

use super::require_single_alias_target;

/// Output returned by [`upsert_jsonl_to_alias`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpsertAliasResult {
    pub alias: String,
    pub index: String,
    pub total_docs: usize,
    pub batches: usize,
    pub created_docs: usize,
    pub updated_docs: usize,
    pub retried_docs: usize,
    pub elapsed_ms: u128,
    pub refresh_elapsed_ms: u128,
}

/// Output returned by [`delete_ids_from_alias`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeleteAliasResult {
    pub alias: String,
    pub index: String,
    pub total_ids: usize,
    pub batches: usize,
    pub deleted_docs: usize,
    pub not_found_docs: usize,
    pub retried_docs: usize,
    pub elapsed_ms: u128,
    pub refresh_elapsed_ms: u128,
}

/// Upserts delta JSONL documents through `alias` using `?require_alias=true` without disabling refresh.
pub async fn upsert_jsonl_to_alias(
    client: &OpenSearchClient,
    alias: &IndexName,
    path: impl AsRef<Path>,
    bulk_cfg: &BulkIngestConfig,
    cancel_rx: watch::Receiver<bool>,
) -> Result<UpsertAliasResult, PipelineError> {
    let mut cfg = bulk_cfg.clone();
    cfg.disable_refresh_during_ingest = false;
    cfg.verify_document_count = false;
    cfg.validate()?;

    let backing = require_single_alias_target(client, alias).await?;
    let started = Instant::now();

    let (total_docs, batches, outcome) =
        stream_bulk_batches::<IndexBulkOp>(client, alias, path.as_ref(), &cfg, true, cancel_rx)
            .await?;

    let applied = outcome.created_docs + outcome.updated_docs;
    if applied != total_docs {
        return Err(PipelineError::Validation(format!(
            "upsert outcome mismatch on alias '{alias}': created ({}) + updated ({}) = {applied} != file docs {total_docs}",
            outcome.created_docs, outcome.updated_docs
        )));
    }

    let refresh_started = Instant::now();
    client.refresh_index(alias).await?;
    let refresh_elapsed_ms = refresh_started.elapsed().as_millis();

    Ok(UpsertAliasResult {
        alias: alias.as_str().to_string(),
        index: backing.as_str().to_string(),
        total_docs,
        batches,
        created_docs: outcome.created_docs,
        updated_docs: outcome.updated_docs,
        retried_docs: outcome.retried_docs,
        elapsed_ms: started.elapsed().as_millis(),
        refresh_elapsed_ms,
    })
}

/// Deletes document IDs listed one per line through `alias` using `?require_alias=true`.
pub async fn delete_ids_from_alias(
    client: &OpenSearchClient,
    alias: &IndexName,
    ids_path: impl AsRef<Path>,
    bulk_cfg: &BulkIngestConfig,
    cancel_rx: watch::Receiver<bool>,
) -> Result<DeleteAliasResult, PipelineError> {
    bulk_cfg.validate()?;
    let backing = require_single_alias_target(client, alias).await?;
    let started = Instant::now();

    let (total_ids, batches, outcome) = stream_bulk_batches::<DeleteBulkOp>(
        client,
        alias,
        ids_path.as_ref(),
        bulk_cfg,
        true,
        cancel_rx,
    )
    .await?;

    let accounted = outcome.deleted_docs + outcome.not_found_docs;
    if accounted != total_ids {
        return Err(PipelineError::Validation(format!(
            "delete outcome mismatch on alias '{alias}': deleted ({}) + not_found ({}) = {accounted} != file ids {total_ids}",
            outcome.deleted_docs, outcome.not_found_docs
        )));
    }

    let refresh_started = Instant::now();
    client.refresh_index(alias).await?;
    let refresh_elapsed_ms = refresh_started.elapsed().as_millis();

    Ok(DeleteAliasResult {
        alias: alias.as_str().to_string(),
        index: backing.as_str().to_string(),
        total_ids,
        batches,
        deleted_docs: outcome.deleted_docs,
        not_found_docs: outcome.not_found_docs,
        retried_docs: outcome.retried_docs,
        elapsed_ms: started.elapsed().as_millis(),
        refresh_elapsed_ms,
    })
}
