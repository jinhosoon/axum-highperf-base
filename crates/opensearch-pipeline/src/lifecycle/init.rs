//! Initial alias creation and corpus ingestion (`init`).

use std::path::Path;

use serde::{Deserialize, Serialize};
use tokio::sync::watch;

use crate::bulk::{ingest_jsonl_file_with_cancel, open_file_with_cancel, BulkIngestStats};
use crate::client::OpenSearchClient;
use crate::config::{BulkIngestConfig, IndexName};
use crate::error::PipelineError;

use super::{annotate_leftover_index, generate_backing_index_name};

/// Output returned by [`init_alias_from_file`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InitAliasResult {
    pub alias: String,
    pub index: String,
    pub stats: BulkIngestStats,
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
    let mut init_cancel_rx = cancel_rx.clone();
    let _probe = open_file_with_cancel(path_ref, &mut init_cancel_rx, "init")
        .await
        .map_err(|err| match err {
            PipelineError::Io(io_err) => PipelineError::Io(std::io::Error::new(
                io_err.kind(),
                format!("cannot open init file '{}': {io_err}", path_ref.display()),
            )),
            other => other,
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
