//! Alias-based OpenSearch lifecycle commands (`init`, `upsert`, `delete`, `status`).

use std::collections::{BTreeMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use jiff::{tz::TimeZone, Timestamp};
use serde::{Deserialize, Serialize};
use tokio::fs::File;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
use tokio::sync::{watch, Semaphore};
use tokio::task::JoinSet;
use uuid::Uuid;

use crate::bulk::{
    ingest_batches_inner, ingest_jsonl_file_with_cancel, restore_refresh_interval_with_retry,
    wait_for_cancel, BulkBatchOutcome, BulkIngestStats,
};
use crate::client::{OpenSearchClient, SwapAliasError};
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

/// Output returned by [`rebuild_alias`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RebuildAliasResult {
    pub alias: String,
    pub old_index: String,
    pub new_index: String,
    pub doc_count: u64,
    pub shards: u32,
    pub replicas: u32,
    pub total_elapsed_ms: u128,
    pub write_blocked_elapsed_ms: u128,
    pub old_index_note: String,
}

const UNLOCK_MAX_ATTEMPTS: u32 = 3;
const UNLOCK_RETRY_DELAY_MS: u64 = 100;
const REINDEX_POLL_INTERVAL: Duration = Duration::from_secs(1);

struct WriteBlockGuard {
    armed: bool,
    client: OpenSearchClient,
    index: IndexName,
}

impl WriteBlockGuard {
    fn new(client: OpenSearchClient, index: IndexName) -> Self {
        Self {
            armed: true,
            client,
            index,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for WriteBlockGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let client = self.client.clone();
            let index = self.index.clone();
            handle.spawn(async move {
                if let Err(err) = unlock_index_write_with_retry(&client, &index).await {
                    tracing::warn!(
                        error = %err,
                        index = %index,
                        "Failed to unlock write block after dropped rebuild future"
                    );
                }
            });
        }
    }
}

async fn unlock_index_write_with_retry(
    client: &OpenSearchClient,
    index: &IndexName,
) -> Result<(), PipelineError> {
    let mut last_err = None;
    for attempt in 1..=UNLOCK_MAX_ATTEMPTS {
        match client.unlock_index_write(index).await {
            Ok(()) => return Ok(()),
            Err(err) => {
                last_err = Some(err);
                if attempt < UNLOCK_MAX_ATTEMPTS {
                    tokio::time::sleep(Duration::from_millis(
                        UNLOCK_RETRY_DELAY_MS * u64::from(attempt),
                    ))
                    .await;
                }
            }
        }
    }
    let detail = last_err
        .map(|e| e.to_string())
        .unwrap_or_else(|| "unknown error".into());
    Err(PipelineError::Http(format!(
        "failed to unlock index '{index}' after {UNLOCK_MAX_ATTEMPTS} attempts ({detail}); inspect with status and run unlock once rebuild has exited"
    )))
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
    if let Err(err) = client
        .create_scientific_index(&new_index, shards, replicas)
        .await
    {
        return Err(PipelineError::Validation(format!(
            "index creation failed ({err}); new index '{new_index}' 생성됐을 수 있음 — inspect via GET /{new_index} before retrying or deleting"
        )));
    }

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
                    return Err(PipelineError::Validation(format!(
                        "init alias '{alias}' add result was uncertain ({err}); alias currently appears empty, but may apply later. 잠시 뒤 status로 확인 (new index '{new_index}')"
                    )));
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

async fn cleanup_unlock_with_guard(
    client: &OpenSearchClient,
    old_index: &IndexName,
    guard: &mut WriteBlockGuard,
    base_err: PipelineError,
) -> PipelineError {
    match unlock_index_write_with_retry(client, old_index).await {
        Ok(()) => {
            guard.disarm();
            base_err
        }
        Err(unlock_err) => {
            guard.disarm();
            PipelineError::Validation(format!(
                "{base_err} | AND unlock failed on '{old_index}': {unlock_err}"
            ))
        }
    }
}

async fn cancel_matching_reindex_tasks(
    client: &OpenSearchClient,
    old_index: &IndexName,
    new_index: &IndexName,
) {
    if let Ok(tasks) = client.list_active_reindex_tasks().await {
        let old_marker = format!("[{old_index}]");
        let new_marker = format!("[{new_index}]");
        for task in tasks {
            if task.description.contains(&old_marker) && task.description.contains(&new_marker) {
                let _ = client.cancel_task(&task.task_id).await;
            }
        }
    }
}

/// Rebuilds the single backing index behind `alias` into a freshly created index with the latest
/// mapping/analyzer while keeping search online and blocking writes until atomic swap completes.
pub async fn rebuild_alias(
    client: &OpenSearchClient,
    alias: &IndexName,
    cancel_rx: watch::Receiver<bool>,
) -> Result<RebuildAliasResult, PipelineError> {
    rebuild_alias_with_poll(client, alias, cancel_rx, REINDEX_POLL_INTERVAL).await
}

/// Same as [`rebuild_alias`] with an explicit `_reindex` task polling interval.
pub async fn rebuild_alias_with_poll(
    client: &OpenSearchClient,
    alias: &IndexName,
    mut cancel_rx: watch::Receiver<bool>,
    poll_interval: Duration,
) -> Result<RebuildAliasResult, PipelineError> {
    let total_started = Instant::now();

    // Step 1: resolve single old backing index; refuse if already write-blocked.
    let old_index = require_single_alias_target(client, alias).await?;
    let old_settings = client.get_index_settings_summary(&old_index).await?;
    if old_settings.write_blocked {
        return Err(PipelineError::Validation(format!(
            "alias '{alias}' backing index '{old_index}' is already write-blocked ({:?}); inspect with status and resolve with unlock before rebuild",
            old_settings.write_blocks
        )));
    }
    let shards = old_settings.number_of_shards;
    let replicas = old_settings.number_of_replicas;

    // Step 2: create new index copying shard/replica counts with refresh_interval = "-1".
    let new_index = generate_backing_index_name(alias)?;
    if let Err(err) = client
        .create_scientific_index_with_refresh(&new_index, shards, replicas, "-1")
        .await
    {
        return Err(PipelineError::Validation(format!(
            "index creation failed ({err}); new index '{new_index}' 생성됐을 수 있음 — inspect via GET /{new_index} before retrying or deleting"
        )));
    }

    // Step 3: arm WriteBlockGuard BEFORE sending _block/write so timeout/partial ack/drop unlocks.
    let mut guard = WriteBlockGuard::new(client.clone(), old_index.clone());
    let blocked_started = Instant::now();
    if let Err(err) = client.block_index_write(&old_index).await {
        return Err(cleanup_unlock_with_guard(
            client,
            &old_index,
            &mut guard,
            annotate_leftover_index(err, &new_index),
        )
        .await);
    }

    // Step 4: refresh old index, record doc count and all primary shard max_seq_no values.
    if let Err(err) = client.refresh_index(&old_index).await {
        return Err(cleanup_unlock_with_guard(
            client,
            &old_index,
            &mut guard,
            annotate_leftover_index(err, &new_index),
        )
        .await);
    }
    let old_count = match client.count(&old_index).await {
        Ok(c) => c,
        Err(err) => {
            return Err(cleanup_unlock_with_guard(
                client,
                &old_index,
                &mut guard,
                annotate_leftover_index(err, &new_index),
            )
            .await);
        }
    };
    let old_seq_nos: BTreeMap<u32, i64> = match client.get_primary_max_seq_nos(&old_index).await {
        Ok(m) => m,
        Err(err) => {
            return Err(cleanup_unlock_with_guard(
                client,
                &old_index,
                &mut guard,
                annotate_leftover_index(err, &new_index),
            )
            .await);
        }
    };
    if old_seq_nos.len() != shards as usize {
        let err = PipelineError::Validation(format!(
            "primary shard count mismatch on '{old_index}': expected {shards}, got {} ({old_seq_nos:?})",
            old_seq_nos.len()
        ));
        return Err(cleanup_unlock_with_guard(
            client,
            &old_index,
            &mut guard,
            annotate_leftover_index(err, &new_index),
        )
        .await);
    }

    if *cancel_rx.borrow() {
        let err = PipelineError::Cancelled("rebuild cancelled before starting _reindex".into());
        return Err(cleanup_unlock_with_guard(
            client,
            &old_index,
            &mut guard,
            annotate_leftover_index(err, &new_index),
        )
        .await);
    }

    // Step 5: start async _reindex (op_type: create) and poll until completion.
    let task_id = match client.start_reindex_async(&old_index, &new_index).await {
        Ok(id) => id,
        Err(err) => {
            cancel_matching_reindex_tasks(client, &old_index, &new_index).await;
            return Err(cleanup_unlock_with_guard(
                client,
                &old_index,
                &mut guard,
                annotate_leftover_index(err, &new_index),
            )
            .await);
        }
    };

    loop {
        if *cancel_rx.borrow() {
            let _ = client.cancel_task(&task_id).await;
            let err = PipelineError::Cancelled(format!(
                "rebuild cancelled during _reindex task '{task_id}'"
            ));
            return Err(cleanup_unlock_with_guard(
                client,
                &old_index,
                &mut guard,
                annotate_leftover_index(err, &new_index),
            )
            .await);
        }

        let status = match client.get_task_status(&task_id).await {
            Ok(s) => s,
            Err(err) => {
                let _ = client.cancel_task(&task_id).await;
                return Err(cleanup_unlock_with_guard(
                    client,
                    &old_index,
                    &mut guard,
                    annotate_leftover_index(err, &new_index),
                )
                .await);
            }
        };

        if status.completed {
            if let Some(err_detail) = status.error {
                let err = PipelineError::upstream(
                    502,
                    &format!("_reindex task '{task_id}' failed: {err_detail}"),
                );
                return Err(cleanup_unlock_with_guard(
                    client,
                    &old_index,
                    &mut guard,
                    annotate_leftover_index(err, &new_index),
                )
                .await);
            }
            if !status.failures.is_empty() || status.version_conflicts > 0 {
                let err = PipelineError::Validation(format!(
                    "_reindex task '{task_id}' reported {} failure(s) and {} version_conflict(s)",
                    status.failures.len(),
                    status.version_conflicts
                ));
                return Err(cleanup_unlock_with_guard(
                    client,
                    &old_index,
                    &mut guard,
                    annotate_leftover_index(err, &new_index),
                )
                .await);
            }
            break;
        }

        tokio::select! {
            () = wait_for_cancel(&mut cancel_rx) => {
                let _ = client.cancel_task(&task_id).await;
                let err = PipelineError::Cancelled(format!(
                    "rebuild cancelled while polling _reindex task '{task_id}'"
                ));
                return Err(cleanup_unlock_with_guard(
                    client,
                    &old_index,
                    &mut guard,
                    annotate_leftover_index(err, &new_index),
                )
                .await);
            }
            _ = tokio::time::sleep(poll_interval) => {}
        }
    }

    // Step 6: restore new index refresh_interval="1s", refresh, verify exact doc count.
    if let Err(err) = restore_refresh_interval_with_retry(client, &new_index).await {
        return Err(cleanup_unlock_with_guard(
            client,
            &old_index,
            &mut guard,
            annotate_leftover_index(err, &new_index),
        )
        .await);
    }
    if let Err(err) = client.refresh_index(&new_index).await {
        return Err(cleanup_unlock_with_guard(
            client,
            &old_index,
            &mut guard,
            annotate_leftover_index(err, &new_index),
        )
        .await);
    }
    let new_count = match client.count(&new_index).await {
        Ok(c) => c,
        Err(err) => {
            return Err(cleanup_unlock_with_guard(
                client,
                &old_index,
                &mut guard,
                annotate_leftover_index(err, &new_index),
            )
            .await);
        }
    };
    if new_count != old_count {
        let err = PipelineError::Validation(format!(
            "rebuild doc count mismatch: old '{old_index}'={old_count}, new '{new_index}'={new_count}"
        ));
        return Err(cleanup_unlock_with_guard(
            client,
            &old_index,
            &mut guard,
            annotate_leftover_index(err, &new_index),
        )
        .await);
    }

    // Step 7: pre-swap re-verification (old still locked AND every primary shard max_seq_no unchanged).
    let pre_swap_settings = match client.get_index_settings_summary(&old_index).await {
        Ok(s) => s,
        Err(err) => {
            return Err(cleanup_unlock_with_guard(
                client,
                &old_index,
                &mut guard,
                annotate_leftover_index(err, &new_index),
            )
            .await);
        }
    };
    if !pre_swap_settings.write_block_active {
        let err = PipelineError::Validation(format!(
            "pre-swap check failed: '{old_index}' is no longer write-blocked"
        ));
        return Err(cleanup_unlock_with_guard(
            client,
            &old_index,
            &mut guard,
            annotate_leftover_index(err, &new_index),
        )
        .await);
    }
    let pre_swap_seq_nos = match client.get_primary_max_seq_nos(&old_index).await {
        Ok(m) => m,
        Err(err) => {
            return Err(cleanup_unlock_with_guard(
                client,
                &old_index,
                &mut guard,
                annotate_leftover_index(err, &new_index),
            )
            .await);
        }
    };
    if pre_swap_seq_nos != old_seq_nos {
        let err = PipelineError::Validation(format!(
            "pre-swap check failed: '{old_index}' shard max_seq_no changed (before={old_seq_nos:?}, now={pre_swap_seq_nos:?})"
        ));
        return Err(cleanup_unlock_with_guard(
            client,
            &old_index,
            &mut guard,
            annotate_leftover_index(err, &new_index),
        )
        .await);
    }

    // Step 8: re-check cancel right before disarming; once swap starts, ignore cancel through step 10.
    if *cancel_rx.borrow() {
        let err = PipelineError::Cancelled("rebuild cancelled before atomic alias swap".into());
        return Err(cleanup_unlock_with_guard(
            client,
            &old_index,
            &mut guard,
            annotate_leftover_index(err, &new_index),
        )
        .await);
    }
    guard.disarm();
    let swap_res = client
        .swap_alias_atomic(alias, &old_index, &new_index)
        .await;

    // Step 9: resolve uncertain/failed swap outcomes without unlocking unless definitively rejected.
    if let Err(swap_err) = swap_res {
        let recheck = client.resolve_alias(alias).await;
        match recheck {
            Ok(targets) if targets.as_slice() == [new_index.as_str()] => {
                // Swap actually succeeded on cluster; proceed to step 10.
            }
            Ok(targets) if targets.as_slice() == [old_index.as_str()] => {
                if let SwapAliasError::Definitive4xx { status, body } = swap_err {
                    let base = annotate_leftover_index(
                        PipelineError::upstream(status, &body),
                        &new_index,
                    );
                    let mut tmp_guard = WriteBlockGuard::new(client.clone(), old_index.clone());
                    return Err(cleanup_unlock_with_guard(client, &old_index, &mut tmp_guard, base).await);
                }
                let detail = match swap_err {
                    SwapAliasError::Uncertain(e) => e.to_string(),
                    SwapAliasError::Definitive4xx { status, body } => {
                        format!("HTTP {status}: {body}")
                    }
                };
                return Err(PipelineError::Validation(format!(
                    "alias swap outcome uncertain ({detail}); alias still reports '{old_index}', leaving '{old_index}' LOCKED. Check with status and run unlock only after confirming swap state [new index '{new_index}' NOT auto-deleted]"
                )));
            }
            Ok(targets) => {
                return Err(PipelineError::Validation(format!(
                    "alias swap outcome uncertain ({swap_err:?}); alias currently points to {targets:?}. Leaving '{old_index}' LOCKED; inspect with status and unlock [new index '{new_index}' NOT auto-deleted]"
                )));
            }
            Err(check_err) => {
                return Err(PipelineError::Validation(format!(
                    "alias swap outcome uncertain ({swap_err:?}) and alias re-check failed ({check_err}). Leaving '{old_index}' LOCKED; inspect with status and unlock [new index '{new_index}' NOT auto-deleted]"
                )));
            }
        }
    }

    let write_blocked_elapsed_ms = blocked_started.elapsed().as_millis();

    // Step 10: leave old index LOCKED and verify old shard max_seq_no one last time.
    let post_swap_seq_nos = match client.get_primary_max_seq_nos(&old_index).await {
        Ok(m) => m,
        Err(err) => {
            return Err(PipelineError::Validation(format!(
                "alias는 새 색인으로 교체됨, 마지막 확인만 실패 (alias '{alias}': old='{old_index}', new='{new_index}', error={err}); 옛 색인을 지우기 전에 확인하세요"
            )));
        }
    };
    if post_swap_seq_nos != old_seq_nos {
        return Err(PipelineError::Validation(format!(
            "CRITICAL: alias '{alias}' switched to '{new_index}', BUT old index '{old_index}' max_seq_no changed during swap (before={old_seq_nos:?}, after={post_swap_seq_nos:?}); writes may exist only in locked '{old_index}' — do NOT delete '{old_index}' before recovering them"
        )));
    }

    Ok(RebuildAliasResult {
        alias: alias.as_str().to_string(),
        old_index: old_index.as_str().to_string(),
        new_index: new_index.as_str().to_string(),
        doc_count: new_count,
        shards,
        replicas,
        total_elapsed_ms: total_started.elapsed().as_millis(),
        write_blocked_elapsed_ms,
        old_index_note: format!(
            "old index '{old_index}' was left write-blocked and NOT auto-deleted; inspect via GET /{old_index}/_count and delete manually via DELETE /{old_index} after verification"
        ),
    })
}
