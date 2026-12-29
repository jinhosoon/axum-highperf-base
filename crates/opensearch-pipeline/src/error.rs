//! Typed, sanitized error hierarchy for the OpenSearch pipeline crate.

use thiserror::Error;

/// Maximum UTF-8 bytes kept from upstream OpenSearch HTTP error bodies.
pub const MAX_UPSTREAM_BODY_PREVIEW_BYTES: usize = 512;

/// Errors returned by OpenSearch configuration, validation, streaming ingestion, and search.
#[derive(Debug, Error)]
pub enum PipelineError {
    #[error("configuration error: {0}")]
    Config(String),

    #[error("validation error: {0}")]
    Validation(String),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("HTTP transport error: {0}")]
    Http(String),

    #[error("operation cancelled: {0}")]
    Cancelled(String),

    #[error(
        "upstream response exceeded limit ({observed_bytes} bytes > {limit_bytes} bytes limit)"
    )]
    ResponseTooLarge {
        limit_bytes: usize,
        observed_bytes: u64,
    },

    #[error(
        "post-ingest document count mismatch: expected {expected_min}..={expected_max} document(s), actual {actual}"
    )]
    DocumentCountMismatch {
        expected_min: u64,
        expected_max: u64,
        actual: u64,
    },

    #[error("upstream OpenSearch returned HTTP {status}: {body_preview}")]
    UpstreamStatus { status: u16, body_preview: String },

    #[error(
        "bulk partial failure on {failed_docs} document(s); first doc '{first_doc_id}' status {first_status}: {first_reason}"
    )]
    BulkPartialFailure {
        failed_docs: usize,
        first_doc_id: String,
        first_status: u16,
        first_reason: String,
    },

    #[error(
        "색인 교체 중이거나 잠금이 남아 있음. status로 확인 (doc '{doc_id}': {reason})"
    )]
    WriteBlocked { doc_id: String, reason: String },
}

impl PipelineError {
    /// Converts a `reqwest::Error` while stripping any request URL to avoid leaking secrets.
    pub fn from_reqwest(err: reqwest::Error) -> Self {
        Self::Http(err.without_url().to_string())
    }

    /// Builds an [`UpstreamStatus`](Self::UpstreamStatus) error with a bounded UTF-8 preview.
    pub fn upstream(status: u16, body: &str) -> Self {
        Self::UpstreamStatus {
            status,
            body_preview: truncate_utf8_preview(body, MAX_UPSTREAM_BODY_PREVIEW_BYTES),
        }
    }
}

const TRUNCATION_SUFFIX: &str = "...(truncated)";

/// Truncates `text` to at most `max_bytes` along a valid UTF-8 scalar boundary.
pub fn truncate_utf8_preview(text: &str, max_bytes: usize) -> String {
    let trimmed = text.trim();
    if trimmed.len() <= max_bytes {
        return trimmed.to_string();
    }
    if max_bytes <= TRUNCATION_SUFFIX.len() {
        let mut end = max_bytes;
        while end > 0 && !trimmed.is_char_boundary(end) {
            end -= 1;
        }
        return trimmed[..end].to_string();
    }
    let mut end = max_bytes - TRUNCATION_SUFFIX.len();
    while end > 0 && !trimmed.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}{TRUNCATION_SUFFIX}", &trimmed[..end])
}
