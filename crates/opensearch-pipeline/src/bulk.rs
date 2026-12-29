//! Bounded NDJSON `_bulk` payload serialization, item-level `429` partial retry, and streaming JSONL ingestion.

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use serde::{Deserialize, Serialize};
use tokio::fs::File;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
use tokio::sync::{watch, Semaphore};
use tokio::task::JoinSet;

use crate::client::OpenSearchClient;
use crate::config::{BulkIngestConfig, IndexName, MAX_BULK_BATCH_BYTES};
use crate::error::{truncate_utf8_preview, PipelineError, MAX_UPSTREAM_BODY_PREVIEW_BYTES};
use crate::model::{PaperDocument, RawArxivJsonlLine, MAX_JSONL_LINE_BYTES};

const REFRESH_RESTORE_MAX_ATTEMPTS: u32 = 3;
const REFRESH_RESTORE_RETRY_DELAY_MS: u64 = 50;

/// Single pre-serialized document ready for OpenSearch `_bulk` NDJSON framing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BulkDocEntry {
    pub id: String,
    pub source_line: String,
}

impl BulkDocEntry {
    /// Serializes a validated [`PaperDocument`] into a single-line `_bulk` source payload.
    pub fn from_paper(doc: &PaperDocument) -> Result<Self, PipelineError> {
        let source_line = serde_json::to_string(doc)?;
        Ok(Self {
            id: doc.arxiv_id.clone(),
            source_line,
        })
    }
}

#[derive(Serialize)]
struct BulkActionWrapper<'a> {
    index: BulkIndexMeta<'a>,
}

#[derive(Serialize)]
struct BulkIndexMeta<'a> {
    _id: &'a str,
}

#[derive(Serialize)]
struct BulkDeleteWrapper<'a> {
    delete: BulkIndexMeta<'a>,
}

/// Serializes document IDs into OpenSearch delete NDJSON (`{"delete":{"_id":"..."}}\n`),
/// enforcing the `5 MiB` batch ceiling.
pub fn build_delete_ndjson_payload(ids: &[String]) -> Result<Vec<u8>, PipelineError> {
    let estimated_bytes: usize = ids.iter().map(|id| id.len() + 28).sum();
    let mut buf = Vec::with_capacity(estimated_bytes);

    for id in ids {
        if id.contains('\n') || id.contains('\r') {
            return Err(PipelineError::Validation(
                "bulk delete _id must not contain CR/LF".into(),
            ));
        }
        let meta = BulkDeleteWrapper {
            delete: BulkIndexMeta { _id: id },
        };
        serde_json::to_writer(&mut buf, &meta)?;
        buf.push(b'\n');
        if buf.len() > MAX_BULK_BATCH_BYTES {
            return Err(PipelineError::Validation(format!(
                "_bulk delete payload exceeds maximum size ({MAX_BULK_BATCH_BYTES} bytes)"
            )));
        }
    }

    Ok(buf)
}

/// Serializes entries into OpenSearch NDJSON (`{"index":{"_id":"..."}}\n<source>\n`),
/// enforcing the `5 MiB` batch ceiling.
pub fn build_ndjson_payload(entries: &[BulkDocEntry]) -> Result<Vec<u8>, PipelineError> {
    let estimated_bytes: usize = entries
        .iter()
        .map(|e| e.id.len() + e.source_line.len() + 32)
        .sum();
    let mut buf = Vec::with_capacity(estimated_bytes);

    for entry in entries {
        if entry.id.contains('\n') || entry.id.contains('\r') {
            return Err(PipelineError::Validation(
                "bulk document _id must not contain CR/LF".into(),
            ));
        }
        if entry.source_line.contains('\n') || entry.source_line.contains('\r') {
            return Err(PipelineError::Validation(
                "bulk document JSON source must be a single line without CR/LF".into(),
            ));
        }

        let meta = BulkActionWrapper {
            index: BulkIndexMeta { _id: &entry.id },
        };
        serde_json::to_writer(&mut buf, &meta)?;
        buf.push(b'\n');
        buf.extend_from_slice(entry.source_line.as_bytes());
        buf.push(b'\n');
        if buf.len() > MAX_BULK_BATCH_BYTES {
            return Err(PipelineError::Validation(format!(
                "_bulk payload exceeds maximum size ({MAX_BULK_BATCH_BYTES} bytes)"
            )));
        }
    }

    Ok(buf)
}

/// Raw OpenSearch `_bulk` response structure.
#[derive(Clone, Debug, Deserialize)]
pub struct BulkResponseBody {
    #[serde(default)]
    pub errors: bool,
    #[serde(default)]
    pub items: Vec<HashMap<String, BulkItemResult>>,
}

/// Per-item action outcome inside OpenSearch `_bulk` `items[]`.
#[derive(Clone, Debug, Deserialize)]
pub struct BulkItemResult {
    pub _id: Option<String>,
    pub status: u16,
    #[serde(default)]
    pub result: Option<String>,
    pub error: Option<BulkErrorDetail>,
}

/// Aggregated per-batch outcome counts returned by `_bulk` execution.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BulkBatchOutcome {
    pub created_docs: usize,
    pub updated_docs: usize,
    pub deleted_docs: usize,
    pub not_found_docs: usize,
    pub retried_docs: usize,
}

impl BulkBatchOutcome {
    pub(crate) fn add_assign(&mut self, other: Self) {
        self.created_docs += other.created_docs;
        self.updated_docs += other.updated_docs;
        self.deleted_docs += other.deleted_docs;
        self.not_found_docs += other.not_found_docs;
        self.retried_docs += other.retried_docs;
    }
}

/// Structured OpenSearch item error detail inside `_bulk` responses.
#[derive(Clone, Debug, Deserialize)]
pub struct BulkErrorDetail {
    #[serde(rename = "type")]
    pub error_type: Option<String>,
    pub reason: Option<String>,
}

/// Extracted retryable subset and outcome counters from a `_bulk` response.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetryExtraction {
    pub retry_entries: Vec<BulkDocEntry>,
    pub created_docs: usize,
    pub updated_docs: usize,
    pub first_doc_id: String,
    pub first_status: u16,
    pub first_reason: String,
}

/// Extracted outcome counters and retryable IDs from a `_bulk` delete response.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DeleteRetryExtraction {
    pub retry_ids: Vec<String>,
    pub deleted_docs: usize,
    pub not_found_docs: usize,
    pub first_doc_id: String,
    pub first_status: u16,
    pub first_reason: String,
}

/// Returns true for transient HTTP/OpenSearch bulk status codes safe to retry with backoff.
pub fn is_retryable_status(status: u16) -> bool {
    matches!(status, 429 | 502 | 503 | 504)
}

fn is_cluster_block_error(err: Option<&BulkErrorDetail>) -> bool {
    err.and_then(|e| e.error_type.as_deref()) == Some("cluster_block_exception")
}

/// Inspects an OpenSearch `_bulk` index response 1:1 against the submitted batch.
///
/// - `2xx` items succeed.
/// - `403` items with `cluster_block_exception` fail immediately with [`PipelineError::WriteBlocked`] (never retried).
/// - Other `403` items (e.g. `security_exception`) fail immediately with [`PipelineError::BulkPartialFailure`] (never retried).
/// - `429` / `502` / `503` / `504` items are collected into `retry_entries` so only failed docs are retried.
/// - Any non-retryable failure (e.g. `400 mapper_parsing_exception`) returns [`PipelineError::BulkPartialFailure`].
pub fn extract_retryable_failures(
    entries: &[BulkDocEntry],
    resp: &BulkResponseBody,
) -> Result<RetryExtraction, PipelineError> {
    if resp.items.len() != entries.len() {
        return Err(PipelineError::upstream(
            502,
            &format!(
                "bulk response items length {} does not match submitted batch length {}",
                resp.items.len(),
                entries.len()
            ),
        ));
    }

    let mut retry_entries = Vec::new();
    let mut created_docs = 0usize;
    let mut updated_docs = 0usize;
    let mut first_retry_doc_id = String::new();
    let mut first_retry_status = 0u16;
    let mut first_retry_reason = String::new();
    let mut non_retryable_count = 0usize;
    let mut first_fatal_doc_id = String::new();
    let mut first_fatal_status = 0u16;
    let mut first_fatal_reason = String::new();

    for (idx, item_map) in resp.items.iter().enumerate() {
        let Some(result) = item_map.values().next() else {
            return Err(PipelineError::upstream(
                502,
                "bulk response item missing action result object",
            ));
        };

        if (200..300).contains(&result.status) {
            match result.result.as_deref() {
                Some("created") => created_docs += 1,
                Some("updated") => updated_docs += 1,
                None if result.status == 201 => created_docs += 1,
                None => updated_docs += 1,
                Some(_) => {}
            }
            continue;
        }

        let doc_id = result
            ._id
            .clone()
            .unwrap_or_else(|| entries[idx].id.clone());
        let raw_reason = result
            .error
            .as_ref()
            .and_then(|e| e.reason.clone().or_else(|| e.error_type.clone()))
            .unwrap_or_else(|| format!("HTTP status {}", result.status));
        let reason = truncate_utf8_preview(&raw_reason, MAX_UPSTREAM_BODY_PREVIEW_BYTES);

        if result.status == 403 && is_cluster_block_error(result.error.as_ref()) {
            return Err(PipelineError::WriteBlocked { doc_id, reason });
        }

        if is_retryable_status(result.status) {
            if first_retry_status == 0 {
                first_retry_doc_id = doc_id;
                first_retry_status = result.status;
                first_retry_reason = reason;
            }
            retry_entries.push(entries[idx].clone());
        } else {
            non_retryable_count += 1;
            if first_fatal_status == 0 {
                first_fatal_doc_id = doc_id;
                first_fatal_status = result.status;
                first_fatal_reason = reason;
            }
        }
    }

    if non_retryable_count > 0 {
        return Err(PipelineError::BulkPartialFailure {
            failed_docs: non_retryable_count,
            first_doc_id: first_fatal_doc_id,
            first_status: first_fatal_status,
            first_reason: first_fatal_reason,
        });
    }

    Ok(RetryExtraction {
        retry_entries,
        created_docs,
        updated_docs,
        first_doc_id: first_retry_doc_id,
        first_status: first_retry_status,
        first_reason: first_retry_reason,
    })
}

/// Inspects an OpenSearch `_bulk` delete response 1:1 against submitted IDs.
///
/// - Only `404` with `result == "not_found"` counts as `not_found_docs`; missing index/alias `404` fails.
/// - `403` fails immediately with [`PipelineError::WriteBlocked`] (never retried).
pub(crate) fn extract_delete_failures(
    ids: &[String],
    resp: &BulkResponseBody,
) -> Result<DeleteRetryExtraction, PipelineError> {
    if resp.items.len() != ids.len() {
        return Err(PipelineError::upstream(
            502,
            &format!(
                "bulk delete response items length {} does not match submitted batch length {}",
                resp.items.len(),
                ids.len()
            ),
        ));
    }

    let mut retry_ids = Vec::new();
    let mut deleted_docs = 0usize;
    let mut not_found_docs = 0usize;
    let mut first_retry_doc_id = String::new();
    let mut first_retry_status = 0u16;
    let mut first_retry_reason = String::new();
    let mut non_retryable_count = 0usize;
    let mut first_fatal_doc_id = String::new();
    let mut first_fatal_status = 0u16;
    let mut first_fatal_reason = String::new();

    for (idx, item_map) in resp.items.iter().enumerate() {
        let Some(result) = item_map.values().next() else {
            return Err(PipelineError::upstream(
                502,
                "bulk delete response item missing action result object",
            ));
        };

        if (200..300).contains(&result.status) && result.result.as_deref() != Some("not_found") {
            deleted_docs += 1;
            continue;
        }
        if result.status == 404 && result.result.as_deref() == Some("not_found") {
            not_found_docs += 1;
            continue;
        }

        let doc_id = result._id.clone().unwrap_or_else(|| ids[idx].clone());
        let raw_reason = result
            .error
            .as_ref()
            .and_then(|e| e.reason.clone().or_else(|| e.error_type.clone()))
            .unwrap_or_else(|| format!("HTTP status {}", result.status));
        let reason = truncate_utf8_preview(&raw_reason, MAX_UPSTREAM_BODY_PREVIEW_BYTES);

        if result.status == 403 && is_cluster_block_error(result.error.as_ref()) {
            return Err(PipelineError::WriteBlocked { doc_id, reason });
        }

        if is_retryable_status(result.status) {
            if first_retry_status == 0 {
                first_retry_doc_id = doc_id;
                first_retry_status = result.status;
                first_retry_reason = reason;
            }
            retry_ids.push(ids[idx].clone());
        } else {
            non_retryable_count += 1;
            if first_fatal_status == 0 {
                first_fatal_doc_id = doc_id;
                first_fatal_status = result.status;
                first_fatal_reason = reason;
            }
        }
    }

    if non_retryable_count > 0 {
        return Err(PipelineError::BulkPartialFailure {
            failed_docs: non_retryable_count,
            first_doc_id: first_fatal_doc_id,
            first_status: first_fatal_status,
            first_reason: first_fatal_reason,
        });
    }

    Ok(DeleteRetryExtraction {
        retry_ids,
        deleted_docs,
        not_found_docs,
        first_doc_id: first_retry_doc_id,
        first_status: first_retry_status,
        first_reason: first_retry_reason,
    })
}

/// Empirical summary returned after streaming a JSONL file into OpenSearch.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BulkIngestStats {
    pub total_docs: usize,
    pub batches: usize,
    pub created_docs: usize,
    pub updated_docs: usize,
    pub retried_docs: usize,
    pub bulk_elapsed_ms: u128,
    pub refresh_elapsed_ms: u128,
    pub total_elapsed_ms: u128,
    pub verified_count: Option<u64>,
    pub client_vm_hwm_kib: Option<u64>,
}

struct RefreshRestoreGuard {
    armed: bool,
    client: OpenSearchClient,
    index: IndexName,
}

impl RefreshRestoreGuard {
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

pub(crate) async fn restore_refresh_interval_with_retry(
    client: &OpenSearchClient,
    index: &IndexName,
) -> Result<(), PipelineError> {
    let mut last_err = None;
    for attempt in 1..=REFRESH_RESTORE_MAX_ATTEMPTS {
        match client.set_refresh_interval(index, "1s").await {
            Ok(()) => return Ok(()),
            Err(err) => {
                last_err = Some(err);
                if attempt < REFRESH_RESTORE_MAX_ATTEMPTS {
                    tokio::time::sleep(std::time::Duration::from_millis(
                        REFRESH_RESTORE_RETRY_DELAY_MS * u64::from(attempt),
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
        "failed to restore refresh_interval='1s' on index '{index}' after {REFRESH_RESTORE_MAX_ATTEMPTS} attempts ({detail}); recover manually via: PUT /{index}/_settings {{\"index\":{{\"refresh_interval\":\"1s\"}}}}"
    )))
}

impl Drop for RefreshRestoreGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let client = self.client.clone();
            let index = self.index.clone();
            handle.spawn(async move {
                if let Err(err) = restore_refresh_interval_with_retry(&client, &index).await {
                    tracing::warn!(
                        error = %err,
                        index = %index,
                        "Failed to restore refresh_interval after dropped ingest future"
                    );
                }
            });
        }
    }
}

/// Streams a JSONL arXiv corpus into OpenSearch `_bulk` with bounded in-flight concurrency.
pub async fn ingest_jsonl_file(
    client: &OpenSearchClient,
    index: &IndexName,
    path: impl AsRef<Path>,
    cfg: &BulkIngestConfig,
) -> Result<BulkIngestStats, PipelineError> {
    let (_tx, rx) = watch::channel(false);
    ingest_jsonl_file_with_cancel(client, index, path, cfg, rx).await
}

/// Cancellation-aware variant of [`ingest_jsonl_file`](Self::ingest_jsonl_file) for `SIGINT`/`SIGTERM`.
///
/// - Rejects lines over `128 KiB` before OOM buffering and rejects duplicate `arxiv_id` within the file.
/// - Restores `refresh_interval = "1s"` even when errors, OS cancellation, or future drop occur.
/// - When `cancel_rx` triggers, stops spawning new batches, drains in-flight tasks cleanly, and returns
///   [`PipelineError::Cancelled`].
/// - When `verify_document_count` is true, checks `post_count == file_docs` when `pre_count == 0`,
///   or `max(pre_count, file_docs) <= post_count <= pre_count + file_docs` otherwise.
pub async fn ingest_jsonl_file_with_cancel(
    client: &OpenSearchClient,
    index: &IndexName,
    path: impl AsRef<Path>,
    cfg: &BulkIngestConfig,
    cancel_rx: watch::Receiver<bool>,
) -> Result<BulkIngestStats, PipelineError> {
    cfg.validate()?;
    let path_ref = path.as_ref();
    let total_started = Instant::now();

    let pre_count = if cfg.verify_document_count {
        Some(client.count(index).await?)
    } else {
        None
    };

    let mut refresh_guard = if cfg.disable_refresh_during_ingest {
        let mut guard = RefreshRestoreGuard::new(client.clone(), index.clone());
        if let Err(err) = client.set_refresh_interval(index, "-1").await {
            match restore_refresh_interval_with_retry(client, index).await {
                Ok(()) => guard.disarm(),
                Err(restore_err) => {
                    tracing::warn!(
                        error = %restore_err,
                        index = %index,
                        "Failed to restore refresh_interval after failed disable request"
                    );
                }
            }
            return Err(err);
        }
        Some(guard)
    } else {
        None
    };

    let ingest_res = ingest_batches_inner(client, index, path_ref, cfg, false, cancel_rx).await;

    if let Some(guard) = refresh_guard.as_mut() {
        match restore_refresh_interval_with_retry(client, index).await {
            Ok(()) => guard.disarm(),
            Err(restore_err) => {
                if ingest_res.is_ok() {
                    return Err(restore_err);
                }
                tracing::warn!(
                    error = %restore_err,
                    index = %index,
                    "Failed to restore refresh_interval after aborted/cancelled ingest"
                );
            }
        }
    }

    let (total_docs, batches, outcome) = ingest_res?;
    let bulk_elapsed_ms = total_started.elapsed().as_millis();

    let refresh_started = Instant::now();
    client.refresh_index(index).await?;
    let refresh_elapsed_ms = refresh_started.elapsed().as_millis();

    let verified_count = if let Some(before) = pre_count {
        let file_docs = total_docs as u64;
        let (expected_min, expected_max) = if before == 0 {
            (file_docs, file_docs)
        } else {
            (before.max(file_docs), before.saturating_add(file_docs))
        };
        let actual = client.count(index).await?;
        if !(expected_min..=expected_max).contains(&actual) {
            return Err(PipelineError::DocumentCountMismatch {
                expected_min,
                expected_max,
                actual,
            });
        }
        Some(actual)
    } else {
        None
    };

    let total_elapsed_ms = total_started.elapsed().as_millis();

    Ok(BulkIngestStats {
        total_docs,
        batches,
        created_docs: outcome.created_docs,
        updated_docs: outcome.updated_docs,
        retried_docs: outcome.retried_docs,
        bulk_elapsed_ms,
        refresh_elapsed_ms,
        total_elapsed_ms,
        verified_count,
        client_vm_hwm_kib: read_process_vm_hwm_kib(),
    })
}

pub(crate) async fn ingest_batches_inner(
    client: &OpenSearchClient,
    index: &IndexName,
    path_ref: &Path,
    cfg: &BulkIngestConfig,
    require_alias: bool,
    mut cancel_rx: watch::Receiver<bool>,
) -> Result<(usize, usize, BulkBatchOutcome), PipelineError> {
    let file = File::open(path_ref).await?;
    let mut reader = BufReader::with_capacity(64 * 1024, file);
    let mut line_buf = Vec::with_capacity(4 * 1024);

    let sem = Arc::new(Semaphore::new(cfg.max_in_flight_batches));
    let mut join_set: JoinSet<Result<BulkBatchOutcome, PipelineError>> = JoinSet::new();

    let mut seen_ids = HashSet::new();
    let mut pending_batch: Vec<BulkDocEntry> = Vec::with_capacity(cfg.batch_docs);
    let mut pending_bytes = 0usize;
    let mut total_docs = 0usize;
    let mut batches = 0usize;
    let mut outcome = BulkBatchOutcome::default();
    let mut line_no = 0usize;
    let mut first_error: Option<PipelineError> = None;

    loop {
        if *cancel_rx.borrow() {
            first_error = Some(PipelineError::Cancelled(
                "ingestion cancelled by shutdown signal".into(),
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
                "line {line_no}: JSONL line exceeds maximum size ({MAX_JSONL_LINE_BYTES} bytes)"
            )));
            break;
        }

        let raw_str = match std::str::from_utf8(&line_buf) {
            Ok(s) => s,
            Err(_) => {
                first_error = Some(PipelineError::Validation(format!(
                    "line {line_no}: JSONL line is not valid UTF-8"
                )));
                break;
            }
        };
        let trimmed = raw_str.trim();
        if trimmed.is_empty() {
            continue;
        }

        let raw_rec: RawArxivJsonlLine = match serde_json::from_str(trimmed) {
            Ok(r) => r,
            Err(err) => {
                first_error = Some(PipelineError::Validation(format!(
                    "line {line_no}: invalid JSON: {err}"
                )));
                break;
            }
        };
        let doc = match raw_rec.into_document(line_no) {
            Ok(d) => d,
            Err(err) => {
                first_error = Some(err);
                break;
            }
        };
        if !seen_ids.insert(doc.arxiv_id.clone()) {
            first_error = Some(PipelineError::Validation(format!(
                "line {line_no}: duplicate arxiv_id '{}' in corpus stream",
                doc.arxiv_id
            )));
            break;
        }
        let entry = match BulkDocEntry::from_paper(&doc) {
            Ok(e) => e,
            Err(err) => {
                first_error = Some(err);
                break;
            }
        };

        let doc_ndjson_bytes = entry.id.len() + entry.source_line.len() + 32;
        if !pending_batch.is_empty()
            && (pending_batch.len() >= cfg.batch_docs
                || pending_bytes + doc_ndjson_bytes > cfg.max_batch_bytes)
        {
            let batch = std::mem::replace(&mut pending_batch, Vec::with_capacity(cfg.batch_docs));
            pending_bytes = 0;
            batches += 1;
            let target = BulkDispatchTarget {
                client: client.clone(),
                index: index.clone(),
                require_alias,
            };
            if let Err(err) = spawn_bulk_batch(
                &sem,
                &mut join_set,
                target,
                batch,
                cfg,
                &mut cancel_rx,
            )
            .await
            {
                first_error = Some(err);
                break;
            }
            if let Err(err) = reap_finished_tasks(&mut join_set, &mut outcome) {
                first_error = Some(err);
                break;
            }
        }

        pending_bytes += doc_ndjson_bytes;
        pending_batch.push(entry);
        total_docs += 1;
    }

    if first_error.is_none() && !pending_batch.is_empty() {
        if *cancel_rx.borrow() {
            first_error = Some(PipelineError::Cancelled(
                "ingestion cancelled before flushing final pending batch".into(),
            ));
        } else {
            batches += 1;
            let target = BulkDispatchTarget {
                client: client.clone(),
                index: index.clone(),
                require_alias,
            };
            if let Err(err) = spawn_bulk_batch(
                &sem,
                &mut join_set,
                target,
                pending_batch,
                cfg,
                &mut cancel_rx,
            )
            .await
            {
                first_error = Some(err);
            }
        }
    }

    // Always wait for already-spawned in-flight requests/permits to finish before returning.
    while let Some(res) = join_set.join_next().await {
        match map_join_result(res) {
            Ok(batch_out) => outcome.add_assign(batch_out),
            Err(err) => {
                if first_error.is_none() {
                    first_error = Some(err);
                }
            }
        }
    }

    if let Some(err) = first_error {
        return Err(err);
    }

    Ok((total_docs, batches, outcome))
}

pub(crate) async fn wait_for_cancel(rx: &mut watch::Receiver<bool>) {
    loop {
        if *rx.borrow() {
            return;
        }
        if rx.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

struct BulkDispatchTarget {
    client: OpenSearchClient,
    index: IndexName,
    require_alias: bool,
}

async fn spawn_bulk_batch(
    sem: &Arc<Semaphore>,
    join_set: &mut JoinSet<Result<BulkBatchOutcome, PipelineError>>,
    target: BulkDispatchTarget,
    batch: Vec<BulkDocEntry>,
    cfg: &BulkIngestConfig,
    cancel_rx: &mut watch::Receiver<bool>,
) -> Result<(), PipelineError> {
    if *cancel_rx.borrow() {
        return Err(PipelineError::Cancelled(
            "ingestion cancelled before acquiring permit".into(),
        ));
    }

    let permit = tokio::select! {
        () = wait_for_cancel(cancel_rx) => {
            return Err(PipelineError::Cancelled(
                "ingestion cancelled while waiting for bulk concurrency permit".into(),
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
        target
            .client
            .send_bulk_with_retry_cancel_opts(
                &target.index,
                batch,
                target.require_alias,
                max_retries,
                initial_backoff_ms,
                Some(task_cancel_rx),
            )
            .await
    });
    Ok(())
}

fn reap_finished_tasks(
    join_set: &mut JoinSet<Result<BulkBatchOutcome, PipelineError>>,
    outcome: &mut BulkBatchOutcome,
) -> Result<(), PipelineError> {
    while let Some(res) = join_set.try_join_next() {
        outcome.add_assign(map_join_result(res)?);
    }
    Ok(())
}

fn map_join_result(
    res: Result<Result<BulkBatchOutcome, PipelineError>, tokio::task::JoinError>,
) -> Result<BulkBatchOutcome, PipelineError> {
    match res {
        Ok(inner) => inner,
        Err(join_err) => Err(PipelineError::Config(format!(
            "bulk worker task failed: {join_err}"
        ))),
    }
}

/// Reads peak resident high-water mark (`VmHWM`) in KiB on Linux (`/proc/self/status`).
pub fn read_process_vm_hwm_kib() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmHWM:") {
            let num_str = rest.split_whitespace().next()?;
            return num_str.parse::<u64>().ok();
        }
    }
    None
}
