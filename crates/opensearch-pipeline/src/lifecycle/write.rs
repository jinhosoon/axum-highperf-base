//! Alias write commands (`upsert`, `delete`) enforcing `?require_alias=true`.

use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use serde::{Deserialize, Serialize};
use tokio::fs::File;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
use tokio::sync::{watch, Semaphore};
use tokio::task::JoinSet;

use crate::bulk::{ingest_batches_inner, wait_for_cancel, BulkBatchOutcome};
use crate::client::OpenSearchClient;
use crate::config::{BulkIngestConfig, IndexName};
use crate::error::PipelineError;
use crate::model::{validate_doc_id, MAX_JSONL_LINE_BYTES};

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
        ingest_batches_inner(client, alias, path.as_ref(), &cfg, true, cancel_rx).await?;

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
    mut cancel_rx: watch::Receiver<bool>,
) -> Result<DeleteAliasResult, PipelineError> {
    bulk_cfg.validate()?;
    let backing = require_single_alias_target(client, alias).await?;
    let started = Instant::now();

    let file = File::open(ids_path.as_ref()).await?;
    let mut reader = BufReader::with_capacity(64 * 1024, file);
    let mut line_buf = Vec::with_capacity(256);

    let sem = Arc::new(Semaphore::new(bulk_cfg.max_in_flight_batches));
    let mut join_set: JoinSet<Result<BulkBatchOutcome, PipelineError>> = JoinSet::new();

    let mut seen_ids = HashSet::new();
    let mut pending_ids: Vec<String> = Vec::with_capacity(bulk_cfg.batch_docs);
    let mut pending_bytes = 0usize;
    let mut total_ids = 0usize;
    let mut batches = 0usize;
    let mut outcome = BulkBatchOutcome::default();
    let mut line_no = 0usize;
    let mut first_error: Option<PipelineError> = None;

    loop {
        if *cancel_rx.borrow() {
            first_error = Some(PipelineError::Cancelled(
                "delete cancelled by shutdown signal".into(),
            ));
            break;
        }

        line_buf.clear();
        let bytes_read = (&mut reader)
            .take((MAX_JSONL_LINE_BYTES as u64) + 1)
            .read_until(b'\n', &mut line_buf)
            .await?;
        if bytes_read == 0 {
            break;
        }
        line_no += 1;

        if line_buf.len() > MAX_JSONL_LINE_BYTES {
            first_error = Some(PipelineError::Validation(format!(
                "line {line_no}: ID line exceeds maximum size ({MAX_JSONL_LINE_BYTES} bytes)"
            )));
            break;
        }

        let raw_str = match std::str::from_utf8(&line_buf) {
            Ok(s) => s,
            Err(_) => {
                first_error = Some(PipelineError::Validation(format!(
                    "line {line_no}: ID line is not valid UTF-8"
                )));
                break;
            }
        };
        let trimmed = raw_str.trim();
        if trimmed.is_empty() {
            continue;
        }

        let doc_id = match validate_doc_id(trimmed) {
            Ok(id) => id,
            Err(err) => {
                first_error = Some(PipelineError::Validation(format!("line {line_no}: {err}")));
                break;
            }
        };
        if !seen_ids.insert(doc_id.clone()) {
            first_error = Some(PipelineError::Validation(format!(
                "line {line_no}: duplicate arxiv_id '{doc_id}' in ids file"
            )));
            break;
        }

        let entry_bytes = doc_id.len() + 28;
        if !pending_ids.is_empty()
            && (pending_ids.len() >= bulk_cfg.batch_docs
                || pending_bytes + entry_bytes > bulk_cfg.max_batch_bytes)
        {
            let batch = std::mem::replace(&mut pending_ids, Vec::with_capacity(bulk_cfg.batch_docs));
            pending_bytes = 0;
            batches += 1;
            if let Err(err) = spawn_delete_batch(
                &sem,
                &mut join_set,
                client.clone(),
                alias.clone(),
                batch,
                bulk_cfg,
                &mut cancel_rx,
            )
            .await
            {
                first_error = Some(err);
                break;
            }
            while let Some(res) = join_set.try_join_next() {
                match res {
                    Ok(Ok(batch_out)) => outcome.add_assign(batch_out),
                    Ok(Err(err)) => {
                        first_error = Some(err);
                        break;
                    }
                    Err(join_err) => {
                        first_error = Some(PipelineError::Config(format!(
                            "bulk delete worker task failed: {join_err}"
                        )));
                        break;
                    }
                }
            }
            if first_error.is_some() {
                break;
            }
        }

        pending_bytes += entry_bytes;
        pending_ids.push(doc_id);
        total_ids += 1;
    }

    if first_error.is_none() && !pending_ids.is_empty() {
        if *cancel_rx.borrow() {
            first_error = Some(PipelineError::Cancelled(
                "delete cancelled before flushing final pending batch".into(),
            ));
        } else {
            batches += 1;
            if let Err(err) = spawn_delete_batch(
                &sem,
                &mut join_set,
                client.clone(),
                alias.clone(),
                pending_ids,
                bulk_cfg,
                &mut cancel_rx,
            )
            .await
            {
                first_error = Some(err);
            }
        }
    }

    while let Some(res) = join_set.join_next().await {
        match res {
            Ok(Ok(batch_out)) => outcome.add_assign(batch_out),
            Ok(Err(err)) => {
                if first_error.is_none() {
                    first_error = Some(err);
                }
            }
            Err(join_err) => {
                if first_error.is_none() {
                    first_error = Some(PipelineError::Config(format!(
                        "bulk delete worker task failed: {join_err}"
                    )));
                }
            }
        }
    }

    if let Some(err) = first_error {
        return Err(err);
    }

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

async fn spawn_delete_batch(
    sem: &Arc<Semaphore>,
    join_set: &mut JoinSet<Result<BulkBatchOutcome, PipelineError>>,
    client: OpenSearchClient,
    alias: IndexName,
    batch: Vec<String>,
    cfg: &BulkIngestConfig,
    cancel_rx: &mut watch::Receiver<bool>,
) -> Result<(), PipelineError> {
    if *cancel_rx.borrow() {
        return Err(PipelineError::Cancelled(
            "delete cancelled before acquiring permit".into(),
        ));
    }

    let permit = tokio::select! {
        () = wait_for_cancel(cancel_rx) => {
            return Err(PipelineError::Cancelled(
                "delete cancelled while waiting for bulk concurrency permit".into(),
            ));
        }
        res = sem.clone().acquire_owned() => {
            res.map_err(|_| PipelineError::Config("bulk concurrency semaphore closed".into()))?
        }
    };

    let max_retries = cfg.max_retries;
    let initial_backoff_ms = cfg.initial_backoff_ms;
    let task_cancel_rx = cancel_rx.clone();

    join_set.spawn(async move {
        let _permit = permit;
        client
            .send_bulk_delete_with_retry_cancel(
                &alias,
                batch,
                true,
                max_retries,
                initial_backoff_ms,
                Some(task_cancel_rx),
            )
            .await
    });
    Ok(())
}
