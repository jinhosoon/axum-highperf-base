//! Alias-based OpenSearch lifecycle commands (`init`, `upsert`, `delete`, `status`).

use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use jiff::{tz::TimeZone, Timestamp};
use serde::{Deserialize, Serialize};
use tokio::fs::File;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
use tokio::sync::{watch, Semaphore};
use tokio::task::JoinSet;
use uuid::Uuid;

use crate::bulk::{
    ingest_batches_inner, ingest_jsonl_file_with_cancel, wait_for_cancel, BulkBatchOutcome,
    BulkIngestStats,
};
use crate::client::OpenSearchClient;
use crate::config::{BulkIngestConfig, IndexName};
use crate::error::PipelineError;
use crate::model::{validate_doc_id, MAX_JSONL_LINE_BYTES};

/// Default operational alias name for scientific papers.
pub const DEFAULT_ALIAS_NAME: &str = "papers";

/// Output returned by [`init_alias_from_file`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InitAliasResult {
    pub alias: String,
    pub index: String,
    pub stats: BulkIngestStats,
}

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

/// Output returned by [`unlock_alias_write`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnlockAliasResult {
    pub alias: String,
    pub index: String,
    pub unlocked: bool,
}

/// Read-only operational status returned by [`alias_status`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AliasStatus {
    pub alias: String,
    pub index: String,
    pub doc_count: u64,
    pub write_blocked: bool,
    pub write_blocks: Vec<String>,
    pub refresh_interval: String,
}

/// Generates a unique concrete backing index name: `{alias}-{UTC yyyymmddHHMMSS}-{8-hex}`.
pub fn generate_backing_index_name(alias: &IndexName) -> Result<IndexName, PipelineError> {
    let ts = Timestamp::now().to_zoned(TimeZone::UTC);
    let stamp = ts.strftime("%Y%m%d%H%M%S");
    let suffix = &Uuid::new_v4().simple().to_string()[..8];
    IndexName::try_new(format!("{alias}-{stamp}-{suffix}"))
}

/// Ensures `alias` resolves to exactly one concrete backing index.
pub async fn require_single_alias_target(
    client: &OpenSearchClient,
    alias: &IndexName,
) -> Result<IndexName, PipelineError> {
    let targets = client.resolve_alias(alias).await?;
    match targets.as_slice() {
        [] => Err(PipelineError::Validation(format!(
            "alias '{alias}' does not exist"
        ))),
        [single] => IndexName::try_new(single),
        multiple => Err(PipelineError::Validation(format!(
            "alias '{alias}' points to multiple indices {multiple:?}; refusing operation"
        ))),
    }
}

/// Refuses experimental `ingest` against an alias or any concrete index attached to an alias.
pub async fn ensure_not_aliased_index(
    client: &OpenSearchClient,
    target: &IndexName,
) -> Result<(), PipelineError> {
    let alias_targets = client.resolve_alias(target).await?;
    if !alias_targets.is_empty() {
        return Err(PipelineError::Validation(format!(
            "target '{target}' is an alias pointing to {alias_targets:?}; use upsert/delete instead of ingest"
        )));
    }
    let attached_aliases = client.get_index_aliases(target).await?;
    if !attached_aliases.is_empty() {
        return Err(PipelineError::Validation(format!(
            "target '{target}' has alias(es) {attached_aliases:?} attached; use upsert/delete instead of ingest"
        )));
    }
    Ok(())
}

/// Creates a new backing index, ingests a JSONL corpus, verifies exact count, and attaches `alias`.
///
/// Never automatically deletes the newly created index on failure or cancellation.
pub async fn init_alias_from_file(
    client: &OpenSearchClient,
    alias: &IndexName,
    path: impl AsRef<Path>,
    shards: u32,
    replicas: u32,
    bulk_cfg: &BulkIngestConfig,
    cancel_rx: watch::Receiver<bool>,
) -> Result<InitAliasResult, PipelineError> {
    let path_ref = path.as_ref();
    let existing = client.resolve_alias(alias).await?;
    if !existing.is_empty() {
        return Err(PipelineError::Validation(format!(
            "alias '{alias}' already exists (points to {existing:?}); init refuses to overwrite"
        )));
    }
    if client.index_exists(alias).await? {
        return Err(PipelineError::Validation(format!(
            "concrete index '{alias}' already exists without an alias; init refuses before creating or loading"
        )));
    }
    // Verify input file is readable before creating a new empty backing index.
    let _probe = File::open(path_ref).await.map_err(|err| {
        PipelineError::Io(std::io::Error::new(
            err.kind(),
            format!("cannot open init file '{}': {err}", path_ref.display()),
        ))
    })?;
    drop(_probe);

    let new_index = generate_backing_index_name(alias)?;
    client
        .create_scientific_index(&new_index, shards, replicas)
        .await?;

    let mut cfg = bulk_cfg.clone();
    cfg.verify_document_count = true;

    let stats = match ingest_jsonl_file_with_cancel(
        client,
        &new_index,
        path_ref,
        &cfg,
        cancel_rx.clone(),
    )
    .await
    {
        Ok(s) => s,
        Err(err) => {
            return Err(annotate_leftover_index(err, &new_index));
        }
    };

    let expected = stats.total_docs as u64;
    if stats.verified_count != Some(expected) {
        return Err(PipelineError::Validation(format!(
            "init refused to add alias '{alias}': verified_count={:?} != file_docs={expected} [new index '{new_index}' was NOT auto-deleted; inspect via GET /{new_index}/_count or remove manually via DELETE /{new_index}]",
            stats.verified_count
        )));
    }

    if *cancel_rx.borrow() {
        return Err(PipelineError::Cancelled(format!(
            "init cancelled before attaching alias '{alias}'; index '{new_index}' was left intact (inspect via GET /{new_index}/_count)"
        )));
    }

    if let Err(err) = client.add_alias(alias, &new_index).await {
        let is_concurrent_init = err.to_string().contains("다른 init이 먼저 끝남");
        if is_concurrent_init {
            return Err(annotate_leftover_index(err, &new_index));
        }
        let is_uncertain = matches!(err, PipelineError::Http(_))
            || matches!(err, PipelineError::UpstreamStatus { status, .. } if status >= 500);
        if is_uncertain {
            match client.resolve_alias(alias).await {
                Ok(targets) if targets.as_slice() == [new_index.as_str()] => {
                    return Ok(InitAliasResult {
                        alias: alias.as_str().to_string(),
                        index: new_index.as_str().to_string(),
                        stats,
                    });
                }
                Ok(targets) if targets.is_empty() => {
                    return Err(annotate_leftover_index(err, &new_index));
                }
                Ok(targets) => {
                    return Err(PipelineError::Validation(format!(
                        "init alias '{alias}' add result was uncertain ({err}); alias currently points to {targets:?}. Check with status before deleting '{new_index}'"
                    )));
                }
                Err(check_err) => {
                    return Err(PipelineError::Validation(format!(
                        "init alias '{alias}' add result was uncertain ({err}) and re-check failed ({check_err}). Check with status before deleting '{new_index}'"
                    )));
                }
            }
        }
        return Err(annotate_leftover_index(err, &new_index));
    }

    let after = client.resolve_alias(alias).await?;
    if after.as_slice() != [new_index.as_str()] {
        return Err(PipelineError::Validation(format!(
            "post-init alias verification failed for '{alias}': expected ['{new_index}'], got {after:?}. Check with status (GET /_alias/{alias})"
        )));
    }

    Ok(InitAliasResult {
        alias: alias.as_str().to_string(),
        index: new_index.as_str().to_string(),
        stats,
    })
}

fn annotate_leftover_index(err: PipelineError, index: &IndexName) -> PipelineError {
    let hint = format!(
        " [new index '{index}' was NOT auto-deleted; inspect via GET /{index}/_count or remove manually via DELETE /{index}]"
    );
    match err {
        PipelineError::Io(io_err) => PipelineError::Io(std::io::Error::new(
            io_err.kind(),
            format!("{io_err}{hint}"),
        )),
        PipelineError::WriteBlocked { doc_id, reason } => PipelineError::WriteBlocked {
            doc_id,
            reason: format!("{reason}{hint}"),
        },
        PipelineError::Cancelled(msg) => PipelineError::Cancelled(format!("{msg}{hint}")),
        PipelineError::Validation(msg) => PipelineError::Validation(format!("{msg}{hint}")),
        PipelineError::Http(msg) => PipelineError::Http(format!("{msg}{hint}")),
        PipelineError::DocumentCountMismatch {
            expected_min,
            expected_max,
            actual,
        } => PipelineError::Validation(format!(
            "post-ingest count mismatch ({actual} not in {expected_min}..={expected_max}){hint}"
        )),
        PipelineError::UpstreamStatus {
            status,
            body_preview,
        } => PipelineError::UpstreamStatus {
            status,
            body_preview: format!("{body_preview}{hint}"),
        },
        PipelineError::BulkPartialFailure {
            failed_docs,
            first_doc_id,
            first_status,
            first_reason,
        } => PipelineError::BulkPartialFailure {
            failed_docs,
            first_doc_id,
            first_status,
            first_reason: format!("{first_reason}{hint}"),
        },
        other => other,
    }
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

/// Returns read-only operational status for `alias`.
pub async fn alias_status(
    client: &OpenSearchClient,
    alias: &IndexName,
) -> Result<AliasStatus, PipelineError> {
    let index = require_single_alias_target(client, alias).await?;
    let doc_count = client.count(&index).await?;
    let settings = client.get_index_settings_summary(&index).await?;
    Ok(AliasStatus {
        alias: alias.as_str().to_string(),
        index: index.as_str().to_string(),
        doc_count,
        write_blocked: settings.write_blocked,
        write_blocks: settings.write_blocks,
        refresh_interval: settings.refresh_interval,
    })
}

/// Clears `index.blocks.write` on the single index backing `alias` only when no `_reindex`
/// or pending `index-aliases` tasks exist (refuses if either check fails).
///
/// Does not remove `read_only` or `read_only_allow_delete` blocks.
pub async fn unlock_alias_write(
    client: &OpenSearchClient,
    alias: &IndexName,
) -> Result<UnlockAliasResult, PipelineError> {
    let index = require_single_alias_target(client, alias).await?;

    let reindex_tasks = client.list_active_reindex_tasks().await.map_err(|err| {
        PipelineError::Validation(format!(
            "refusing unlock on '{index}': failed to inspect active _reindex tasks ({err})"
        ))
    })?;
    if !reindex_tasks.is_empty() {
        return Err(PipelineError::Validation(format!(
            "refusing unlock on '{index}': {} active _reindex task(s) running ({:?})",
            reindex_tasks.len(),
            reindex_tasks
        )));
    }

    let pending_aliases = client.has_pending_alias_tasks().await.map_err(|err| {
        PipelineError::Validation(format!(
            "refusing unlock on '{index}': failed to inspect pending cluster tasks ({err})"
        ))
    })?;
    if pending_aliases {
        return Err(PipelineError::Validation(format!(
            "refusing unlock on '{index}': pending 'index-aliases' task detected in _cluster/pending_tasks"
        )));
    }

    client.unlock_index_write(&index).await?;
    Ok(UnlockAliasResult {
        alias: alias.as_str().to_string(),
        index: index.as_str().to_string(),
        unlocked: true,
    })
}
