//! Alias-based OpenSearch lifecycle commands (`init`, `upsert`, `delete`, `status`, `rebuild`, `unlock`).

mod init;
mod rebuild;
mod status;
mod write;

use jiff::{tz::TimeZone, Timestamp};
use uuid::Uuid;

use crate::client::OpenSearchClient;
use crate::config::IndexName;
use crate::error::PipelineError;

pub use init::{init_alias_from_file, InitAliasResult};
pub use rebuild::{
    rebuild_alias, rebuild_alias_with_poll, unlock_alias_write, RebuildAliasResult,
    UnlockAliasResult,
};
pub use status::{alias_status, AliasStatus};
pub use write::{delete_ids_from_alias, upsert_jsonl_to_alias, DeleteAliasResult, UpsertAliasResult};

/// Default operational alias name for scientific papers.
pub const DEFAULT_ALIAS_NAME: &str = "papers";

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

pub(super) fn annotate_leftover_index(err: PipelineError, index: &IndexName) -> PipelineError {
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
