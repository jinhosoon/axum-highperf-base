//! Read-only operational alias status inspection (`status`).

use serde::{Deserialize, Serialize};

use crate::client::OpenSearchClient;
use crate::config::IndexName;
use crate::error::PipelineError;

use super::require_single_alias_target;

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
