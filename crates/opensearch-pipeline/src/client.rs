//! Async HTTP client for OpenSearch index management, `_analyze`, `_bulk`, `_search`, and `_explain`.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use reqwest::header::{AUTHORIZATION, CONTENT_TYPE};
use reqwest::{Method, RequestBuilder, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::sync::watch;

use crate::bulk::{
    build_ndjson_payload, extract_retryable_failures, is_retryable_status, BulkBatchOutcome,
    BulkDocEntry, BulkResponseBody,
};
use crate::config::{AuthConfig, IndexName, OpenSearchConfig, MAX_BULK_RETRIES};
use crate::error::{PipelineError, MAX_UPSTREAM_BODY_PREVIEW_BYTES};
use crate::mapping::build_scientific_index_definition;
use crate::model::{encode_doc_id_for_path, PaperDocument};
use crate::query::{
    build_explain_body, build_scientific_search_body, AnalyzeResponse, ExplainNode,
    ExplainResponse, MultiMatchType, ScientificSearchHit, ScientificSearchRequest,
    ScientificSearchResponse,
};

const MAX_BACKOFF_MS: u64 = 5_000;
const ERROR_READ_CAP_BYTES: usize = MAX_UPSTREAM_BODY_PREVIEW_BYTES + 64;

static JITTER_SEED: AtomicU64 = AtomicU64::new(0x9E37_79B9_7F4A_7C15);

fn equal_jitter_backoff_ms(attempt: u32, initial_backoff_ms: u64) -> u64 {
    let base = initial_backoff_ms
        .saturating_mul(1u64 << attempt.min(10))
        .min(MAX_BACKOFF_MS);
    let half = (base / 2).max(1);
    let mut x = JITTER_SEED.fetch_add(0x9E37_79B9_7F4A_7C15, Ordering::Relaxed);
    x ^= x >> 30;
    x = x.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^= x >> 31;
    half + (x % half.max(1))
}

/// Minimal cluster health response from `GET /_cluster/health`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterHealth {
    pub cluster_name: String,
    pub status: String,
    pub number_of_nodes: u32,
}

/// Reusable async OpenSearch HTTP client wrapping a pooled `reqwest::Client`.
#[derive(Clone, Debug)]
pub struct OpenSearchClient {
    http: reqwest::Client,
    config: OpenSearchConfig,
}

impl OpenSearchClient {
    /// Builds a connection-pooled client after enforcing [`OpenSearchConfig::validate`].
    pub fn new(config: OpenSearchConfig) -> Result<Self, PipelineError> {
        config.validate()?;
        let http = reqwest::Client::builder()
            .timeout(config.request_timeout())
            .connect_timeout(config.connect_timeout())
            .pool_max_idle_per_host(config.pool_max_idle_per_host())
            .tcp_nodelay(true)
            .build()
            .map_err(PipelineError::from_reqwest)?;

        Ok(Self { http, config })
    }

    pub fn config(&self) -> &OpenSearchConfig {
        &self.config
    }

    fn request(&self, method: Method, path: &str) -> RequestBuilder {
        let url = format!("{}{}", self.config.base_url(), path);
        let builder = self.http.request(method, url);
        match self.config.auth() {
            AuthConfig::None => builder,
            AuthConfig::Basic { username, password } => {
                builder.basic_auth(username, Some(password))
            }
            AuthConfig::ApiKey(key) => builder.header(AUTHORIZATION, format!("ApiKey {key}")),
        }
    }

    /// Queries cluster health (`GET /_cluster/health`).
    pub async fn cluster_health(&self) -> Result<ClusterHealth, PipelineError> {
        self.send_json(Method::GET, "/_cluster/health", None::<&()>)
            .await
    }

    /// Checks whether an index exists (`HEAD /{index}`).
    pub async fn index_exists(&self, index: &IndexName) -> Result<bool, PipelineError> {
        let (status, body) = self
            .send_bounded(self.request(Method::HEAD, &format!("/{index}")))
            .await?;

        match status {
            s if s.is_success() => Ok(true),
            StatusCode::NOT_FOUND => Ok(false),
            other => Err(PipelineError::upstream(
                other.as_u16(),
                &String::from_utf8_lossy(&body),
            )),
        }
    }

    /// Deletes an index if present (`DELETE /{index}`), returning `false` on `404`.
    pub async fn delete_index(&self, index: &IndexName) -> Result<bool, PipelineError> {
        let (status, body) = self
            .send_bounded(self.request(Method::DELETE, &format!("/{index}")))
            .await?;

        match status {
            s if s.is_success() => Ok(true),
            StatusCode::NOT_FOUND => Ok(false),
            other => Err(PipelineError::upstream(
                other.as_u16(),
                &String::from_utf8_lossy(&body),
            )),
        }
    }

    /// Creates a new scientific paper index with `scientific_paper_analyzer` and `dynamic: "strict"`.
    ///
    /// Fails if the index already exists rather than silently overwriting live data.
    pub async fn create_scientific_index(
        &self,
        index: &IndexName,
        number_of_shards: u32,
        number_of_replicas: u32,
    ) -> Result<(), PipelineError> {
        if !(1..=64).contains(&number_of_shards) {
            return Err(PipelineError::Validation(
                "number_of_shards must be within 1..=64".into(),
            ));
        }
        if number_of_replicas > 16 {
            return Err(PipelineError::Validation(
                "number_of_replicas must be within 0..=16".into(),
            ));
        }
        let body = build_scientific_index_definition(number_of_shards, number_of_replicas, "1s")?;
        let _: serde_json::Value = self
            .send_json(Method::PUT, &format!("/{index}"), Some(&body))
            .await?;
        Ok(())
    }

    /// Updates `index.refresh_interval` (`PUT /{index}/_settings`).
    pub async fn set_refresh_interval(
        &self,
        index: &IndexName,
        interval: &str,
    ) -> Result<(), PipelineError> {
        let clean = interval.trim();
        if clean.is_empty() {
            return Err(PipelineError::Validation(
                "refresh_interval must not be empty".into(),
            ));
        }
        let body = json!({ "index": { "refresh_interval": clean } });
        let _: serde_json::Value = self
            .send_json(Method::PUT, &format!("/{index}/_settings"), Some(&body))
            .await?;
        Ok(())
    }

    /// Triggers an explicit index refresh (`POST /{index}/_refresh`) making bulk docs searchable.
    pub async fn refresh_index(&self, index: &IndexName) -> Result<(), PipelineError> {
        let _: serde_json::Value = self
            .send_json(Method::POST, &format!("/{index}/_refresh"), None::<&()>)
            .await?;
        Ok(())
    }

    /// Returns indexed document count (`GET /{index}/_count`).
    pub async fn count(&self, index: &IndexName) -> Result<u64, PipelineError> {
        #[derive(Deserialize)]
        struct CountResp {
            count: u64,
        }
        let resp: CountResp = self
            .send_json(Method::GET, &format!("/{index}/_count"), None::<&()>)
            .await?;
        Ok(resp.count)
    }

    /// Runs OpenSearch `_analyze` using the specified index analyzer (`scientific_paper_analyzer`).
    pub async fn analyze(
        &self,
        index: &IndexName,
        analyzer: &str,
        text: &str,
    ) -> Result<AnalyzeResponse, PipelineError> {
        let body = json!({
            "analyzer": analyzer,
            "text": text,
        });
        self.send_json(Method::POST, &format!("/{index}/_analyze"), Some(&body))
            .await
    }

    /// Sends one raw NDJSON `_bulk` payload (`POST /{index}/_bulk`).
    pub async fn send_bulk_ndjson(
        &self,
        index: &IndexName,
        payload: Vec<u8>,
    ) -> Result<BulkResponseBody, PipelineError> {
        let req = self
            .request(Method::POST, &format!("/{index}/_bulk"))
            .header(CONTENT_TYPE, "application/x-ndjson")
            .body(payload);
        let (status, bytes) = self.send_bounded(req).await?;
        if !status.is_success() {
            return Err(PipelineError::upstream(
                status.as_u16(),
                &String::from_utf8_lossy(&bytes),
            ));
        }
        serde_json::from_slice(&bytes).map_err(PipelineError::from)
    }

    /// Sends a batch of documents to `_bulk`, retrying only transient `429`/`502`/`503`/`504` items
    /// (or transient HTTP/transport failures) up to `max_retries` times with jittered exponential backoff.
    pub async fn send_bulk_with_retry(
        &self,
        index: &IndexName,
        entries: Vec<BulkDocEntry>,
        max_retries: u32,
        initial_backoff_ms: u64,
    ) -> Result<BulkBatchOutcome, PipelineError> {
        self.send_bulk_with_retry_cancel(index, entries, max_retries, initial_backoff_ms, None)
            .await
    }

    /// Cancellation-aware variant of [`send_bulk_with_retry`](Self::send_bulk_with_retry).
    pub async fn send_bulk_with_retry_cancel(
        &self,
        index: &IndexName,
        entries: Vec<BulkDocEntry>,
        max_retries: u32,
        initial_backoff_ms: u64,
        mut cancel_rx: Option<watch::Receiver<bool>>,
    ) -> Result<BulkBatchOutcome, PipelineError> {
        if entries.is_empty() {
            return Ok(BulkBatchOutcome::default());
        }
        if max_retries > MAX_BULK_RETRIES {
            return Err(PipelineError::Config(format!(
                "max_retries must be <= {MAX_BULK_RETRIES}"
            )));
        }

        let mut pending = entries;
        let mut outcome = BulkBatchOutcome::default();

        for attempt in 0..=max_retries {
            if cancel_rx.as_ref().is_some_and(|rx| *rx.borrow()) {
                return Err(PipelineError::Cancelled(
                    "bulk retry aborted before request due to shutdown signal".into(),
                ));
            }

            let payload = build_ndjson_payload(&pending)?;
            match self.send_bulk_ndjson(index, payload).await {
                Ok(bulk_resp) => {
                    let extracted = extract_retryable_failures(&pending, &bulk_resp)?;
                    outcome.created_docs += extracted.created_docs;
                    outcome.updated_docs += extracted.updated_docs;
                    if extracted.retry_entries.is_empty() {
                        return Ok(outcome);
                    }
                    if attempt == max_retries {
                        return Err(PipelineError::BulkPartialFailure {
                            failed_docs: extracted.retry_entries.len(),
                            first_doc_id: extracted.first_doc_id,
                            first_status: extracted.first_status,
                            first_reason: extracted.first_reason,
                        });
                    }
                    outcome.retried_docs += extracted.retry_entries.len();
                    pending = extracted.retry_entries;
                }
                Err(PipelineError::UpstreamStatus {
                    status,
                    body_preview,
                }) if is_retryable_status(status) && attempt < max_retries => {
                    tracing::warn!(
                        attempt,
                        status,
                        docs = pending.len(),
                        preview = %body_preview,
                        "Transient HTTP status during _bulk; backing off"
                    );
                    outcome.retried_docs += pending.len();
                }
                Err(PipelineError::Http(msg)) if attempt < max_retries => {
                    tracing::warn!(
                        attempt,
                        docs = pending.len(),
                        error = %msg,
                        "Transient transport error during _bulk; backing off"
                    );
                    outcome.retried_docs += pending.len();
                }
                Err(err) => return Err(err),
            }

            let delay_ms = equal_jitter_backoff_ms(attempt, initial_backoff_ms);
            if let Some(rx) = cancel_rx.as_mut() {
                tokio::select! {
                    _ = rx.changed() => {
                        return Err(PipelineError::Cancelled(
                            "bulk retry sleep interrupted by shutdown signal".into(),
                        ));
                    }
                    _ = tokio::time::sleep(Duration::from_millis(delay_ms)) => {}
                }
            } else {
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            }
        }

        unreachable!("loop returns on success, exhaustion, cancellation, or non-retryable error")
    }

    /// Executes BM25 multi-field search (`POST /{index}/_search`).
    pub async fn search_bm25(
        &self,
        index: &IndexName,
        req: &ScientificSearchRequest,
    ) -> Result<ScientificSearchResponse, PipelineError> {
        let body = build_scientific_search_body(req);
        let raw: RawSearchResponse = self
            .send_json(Method::POST, &format!("/{index}/_search"), Some(&body))
            .await?;

        let hits = raw
            .hits
            .hits
            .into_iter()
            .map(|h| ScientificSearchHit {
                arxiv_id: h.id,
                score: h.score.unwrap_or(0.0),
                title: h.source.title,
                content: h.source.content,
                categories: h.source.categories,
            })
            .collect();

        Ok(ScientificSearchResponse {
            took_ms: raw.took,
            timed_out: raw.timed_out,
            hits,
        })
    }

    /// Executes Lucene score breakdown (`POST /{index}/_explain/{doc_id}`).
    pub async fn explain_paper(
        &self,
        index: &IndexName,
        doc_id: &str,
        query: &str,
        match_type: MultiMatchType,
    ) -> Result<ExplainResponse, PipelineError> {
        let encoded_id = encode_doc_id_for_path(doc_id)?;
        let body = build_explain_body(query, match_type)?;
        let raw: RawExplainResponse = self
            .send_json(
                Method::POST,
                &format!("/{index}/_explain/{encoded_id}"),
                Some(&body),
            )
            .await?;

        Ok(ExplainResponse {
            matched: raw.matched,
            explanation: raw.explanation,
        })
    }

    async fn send_json<B: Serialize + ?Sized, R: for<'de> Deserialize<'de>>(
        &self,
        method: Method,
        path: &str,
        body: Option<&B>,
    ) -> Result<R, PipelineError> {
        let mut req = self.request(method, path);
        if let Some(payload) = body {
            req = req.json(payload);
        }
        let (status, bytes) = self.send_bounded(req).await?;
        if !status.is_success() {
            return Err(PipelineError::upstream(
                status.as_u16(),
                &String::from_utf8_lossy(&bytes),
            ));
        }
        serde_json::from_slice(&bytes).map_err(PipelineError::from)
    }

    /// Sends a request and streams the response body within both `request_timeout` and `max_response_bytes`.
    async fn send_bounded(
        &self,
        req: RequestBuilder,
    ) -> Result<(StatusCode, Vec<u8>), PipelineError> {
        let limit_bytes = self.config.max_response_bytes();
        let timeout = self.config.request_timeout();

        let fut = async move {
            let mut resp = req.send().await.map_err(PipelineError::from_reqwest)?;
            let status = resp.status();
            let cap = if status.is_success() {
                limit_bytes
            } else {
                ERROR_READ_CAP_BYTES
            };

            if status.is_success() {
                if let Some(len) = resp.content_length() {
                    if len > cap as u64 {
                        return Err(PipelineError::ResponseTooLarge {
                            limit_bytes: cap,
                            observed_bytes: len,
                        });
                    }
                }
            }

            let initial_cap = resp
                .content_length()
                .map(|l| (l as usize).min(cap).min(64 * 1024))
                .unwrap_or(0);
            let mut buf = Vec::with_capacity(initial_cap);

            while let Some(chunk) = resp.chunk().await.map_err(PipelineError::from_reqwest)? {
                let new_len = buf.len() + chunk.len();
                if new_len > cap {
                    if status.is_success() {
                        return Err(PipelineError::ResponseTooLarge {
                            limit_bytes: cap,
                            observed_bytes: new_len as u64,
                        });
                    }
                    let take = cap.saturating_sub(buf.len());
                    buf.extend_from_slice(&chunk[..take]);
                    break;
                }
                buf.extend_from_slice(&chunk);
            }

            Ok((status, buf))
        };

        tokio::time::timeout(timeout, fut).await.map_err(|_| {
            PipelineError::Http(format!(
                "request and body read exceeded timeout ({} ms)",
                timeout.as_millis()
            ))
        })?
    }
}

#[derive(Deserialize)]
struct RawSearchResponse {
    took: u64,
    timed_out: bool,
    hits: RawHitsContainer,
}

#[derive(Deserialize)]
struct RawHitsContainer {
    hits: Vec<RawHitEntry>,
}

#[derive(Deserialize)]
struct RawHitEntry {
    #[serde(rename = "_id")]
    id: String,
    #[serde(rename = "_score")]
    score: Option<f64>,
    #[serde(rename = "_source")]
    source: RawPaperSource,
}

#[derive(Deserialize)]
struct RawPaperSource {
    title: String,
    content: String,
    #[serde(default)]
    categories: Vec<String>,
}

#[derive(Deserialize)]
struct RawExplainResponse {
    matched: bool,
    explanation: ExplainNode,
}

/// Convenience helper for small in-memory batches (e.g. integration test seeding).
pub fn documents_to_bulk_entries(docs: &[PaperDocument]) -> Result<Vec<BulkDocEntry>, PipelineError> {
    docs.iter().map(BulkDocEntry::from_paper).collect()
}
