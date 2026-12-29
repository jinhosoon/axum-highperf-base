//! Async HTTP client for OpenSearch index management, `_analyze`, `_bulk`, `_search`, and `_explain`.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use reqwest::header::{AUTHORIZATION, CONTENT_TYPE};
use reqwest::{Method, RequestBuilder, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::sync::watch;

use crate::bulk::{
    build_delete_ndjson_payload, build_ndjson_payload, extract_delete_failures,
    extract_retryable_failures, is_retryable_status, wait_for_cancel, BulkBatchOutcome,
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

/// Summary of an index's settings relevant to write lifecycle checks.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexSettingsSummary {
    pub write_blocked: bool,
    pub write_block_active: bool,
    pub read_only: bool,
    pub read_only_allow_delete: bool,
    pub write_blocks: Vec<String>,
    pub refresh_interval: String,
    pub number_of_shards: u32,
    pub number_of_replicas: u32,
}

fn parse_bool_setting(val: Option<&serde_json::Value>) -> bool {
    match val {
        Some(serde_json::Value::Bool(b)) => *b,
        Some(serde_json::Value::String(s)) => s.eq_ignore_ascii_case("true"),
        _ => false,
    }
}

fn is_cluster_block_body(body: &str) -> bool {
    body.contains("cluster_block_exception")
}

/// Active `*reindex` task entry returned by `GET /_tasks?actions=*reindex&detailed=true`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReindexTaskInfo {
    pub task_id: String,
    pub description: String,
}

/// Response status from `GET /_tasks/{task_id}` for an async `_reindex` job.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReindexTaskStatus {
    pub completed: bool,
    pub version_conflicts: u64,
    pub created: u64,
    pub failures: Vec<String>,
    pub error: Option<String>,
}

/// Outcome of an atomic single-shot alias swap request (`POST /_aliases`).
#[derive(Debug)]
pub enum SwapAliasError {
    /// Definitive HTTP `4xx` rejection from OpenSearch (safe to unlock if alias still points to `old`).
    Definitive4xx { status: u16, body: String },
    /// Uncertain outcome (timeout, transport error, `5xx`, or unacknowledged): MUST NOT unlock `old`.
    Uncertain(PipelineError),
}

/// Hard-coded client timeout for atomic alias swap requests (independent of `OPENSEARCH_TIMEOUT_SECS`).
pub const ALIAS_SWAP_CLIENT_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Deserialize)]
struct ShardsMeta {
    #[serde(default)]
    failed: u64,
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
        self.create_scientific_index_with_refresh(index, number_of_shards, number_of_replicas, "1s")
            .await
    }

    /// Creates a new scientific paper index with an explicit initial `refresh_interval`.
    pub async fn create_scientific_index_with_refresh(
        &self,
        index: &IndexName,
        number_of_shards: u32,
        number_of_replicas: u32,
        refresh_interval: &str,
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
        let body =
            build_scientific_index_definition(number_of_shards, number_of_replicas, refresh_interval)?;
        let _: serde_json::Value = self
            .send_json(Method::PUT, &format!("/{index}"), Some(&body))
            .await?;
        Ok(())
    }

    /// Blocks writes on an index via `PUT /{index}/_block/write`.
    ///
    /// Requires both `acknowledged` and `shards_acknowledged` to be `true`.
    pub async fn block_index_write(&self, index: &IndexName) -> Result<(), PipelineError> {
        #[derive(Deserialize)]
        struct BlockResp {
            #[serde(default)]
            acknowledged: bool,
            #[serde(default)]
            shards_acknowledged: bool,
        }
        let resp: BlockResp = self
            .send_json(Method::PUT, &format!("/{index}/_block/write"), None::<&()>)
            .await?;
        if !resp.acknowledged || !resp.shards_acknowledged {
            return Err(PipelineError::upstream(
                502,
                &format!(
                    "_block/write on '{index}' incomplete: acknowledged={}, shards_acknowledged={}",
                    resp.acknowledged, resp.shards_acknowledged
                ),
            ));
        }
        Ok(())
    }

    /// Reads primary shard `max_seq_no` values (`-1` for empty shards) via `_stats?level=shards`.
    pub async fn get_primary_max_seq_nos(
        &self,
        index: &IndexName,
    ) -> Result<BTreeMap<u32, i64>, PipelineError> {
        let path = format!(
            "/{index}/_stats?level=shards&filter_path=indices.*.shards.*.seq_no,indices.*.shards.*.routing.primary"
        );
        let resp: serde_json::Value = self.send_json(Method::GET, &path, None::<&()>).await?;
        let shards_obj = resp
            .get("indices")
            .and_then(|v| v.get(index.as_str()))
            .and_then(|v| v.get("shards"))
            .and_then(|v| v.as_object())
            .ok_or_else(|| {
                PipelineError::upstream(
                    502,
                    &format!("_stats response for '{index}' missing indices.{index}.shards"),
                )
            })?;

        let mut map = BTreeMap::new();
        for (shard_key, copies) in shards_obj {
            let shard_id: u32 = shard_key.parse().map_err(|_| {
                PipelineError::upstream(
                    502,
                    &format!("invalid shard key '{shard_key}' in _stats for '{index}'"),
                )
            })?;
            let Some(entries) = copies.as_array() else {
                continue;
            };
            for entry in entries {
                let is_primary = entry
                    .get("routing")
                    .and_then(|v| v.get("primary"))
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false);
                if !is_primary {
                    continue;
                }
                let seq_no = entry
                    .get("seq_no")
                    .and_then(|v| v.get("max_seq_no"))
                    .and_then(|v| v.as_i64())
                    .ok_or_else(|| {
                        PipelineError::upstream(
                            502,
                            &format!(
                                "primary shard {shard_id} on '{index}' missing seq_no.max_seq_no"
                            ),
                        )
                    })?;
                map.insert(shard_id, seq_no);
            }
        }
        Ok(map)
    }

    /// Starts an asynchronous `_reindex?wait_for_completion=false` copy with `op_type: "create"`.
    pub async fn start_reindex_async(
        &self,
        source: &IndexName,
        dest: &IndexName,
    ) -> Result<String, PipelineError> {
        #[derive(Deserialize)]
        struct StartReindexResp {
            task: String,
        }
        let body = json!({
            "source": { "index": source.as_str() },
            "dest": { "index": dest.as_str(), "op_type": "create" }
        });
        let resp: StartReindexResp = self
            .send_json(
                Method::POST,
                "/_reindex?wait_for_completion=false",
                Some(&body),
            )
            .await?;
        if resp.task.trim().is_empty() {
            return Err(PipelineError::upstream(
                502,
                "_reindex response returned an empty task id",
            ));
        }
        Ok(resp.task)
    }

    /// Fetches status of an async `_reindex` task (`GET /_tasks/{task_id}`).
    pub async fn get_task_status(
        &self,
        task_id: &str,
    ) -> Result<ReindexTaskStatus, PipelineError> {
        let resp: serde_json::Value = self
            .send_json(Method::GET, &format!("/_tasks/{task_id}"), None::<&()>)
            .await?;
        let completed = resp
            .get("completed")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let error = resp.get("error").map(|v| v.to_string());
        let response_obj = resp.get("response");
        let version_conflicts = response_obj
            .and_then(|r| r.get("version_conflicts"))
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        let created = response_obj
            .and_then(|r| r.get("created"))
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        let failures = response_obj
            .and_then(|r| r.get("failures"))
            .and_then(|v| v.as_array())
            .map(|arr| arr.iter().map(|v| v.to_string()).collect())
            .unwrap_or_default();

        Ok(ReindexTaskStatus {
            completed,
            version_conflicts,
            created,
            failures,
            error,
        })
    }

    /// Best-effort cancellation of a running task (`POST /_tasks/{task_id}/_cancel`).
    ///
    /// Note: OpenSearch returns HTTP `200` with `node_failures` (`resource_not_found_exception`)
    /// when a task has already completed.
    pub async fn cancel_task(&self, task_id: &str) -> Result<(), PipelineError> {
        let _: serde_json::Value = self
            .send_json(
                Method::POST,
                &format!("/_tasks/{task_id}/_cancel"),
                None::<&()>,
            )
            .await?;
        Ok(())
    }

    /// Atomically swaps `alias` from `old_index` to `new_index` in a single non-retried request.
    ///
    /// Always uses [`ALIAS_SWAP_CLIENT_TIMEOUT`] (`30s`) regardless of `OPENSEARCH_TIMEOUT_SECS`.
    pub async fn swap_alias_atomic(
        &self,
        alias: &IndexName,
        old_index: &IndexName,
        new_index: &IndexName,
    ) -> Result<(), SwapAliasError> {
        let body = json!({
            "actions": [
                {
                    "remove": {
                        "index": old_index.as_str(),
                        "alias": alias.as_str(),
                        "must_exist": true
                    }
                },
                {
                    "add": {
                        "index": new_index.as_str(),
                        "alias": alias.as_str(),
                        "is_write_index": true
                    }
                }
            ]
        });
        let req = self
            .request(
                Method::POST,
                "/_aliases?cluster_manager_timeout=10s&timeout=10s",
            )
            .timeout(ALIAS_SWAP_CLIENT_TIMEOUT)
            .json(&body);

        let (status, bytes) = self
            .send_bounded_with_timeout(req, ALIAS_SWAP_CLIENT_TIMEOUT)
            .await
            .map_err(SwapAliasError::Uncertain)?;

        if status.is_client_error() {
            return Err(SwapAliasError::Definitive4xx {
                status: status.as_u16(),
                body: String::from_utf8_lossy(&bytes).into_owned(),
            });
        }
        if !status.is_success() {
            return Err(SwapAliasError::Uncertain(PipelineError::upstream(
                status.as_u16(),
                &String::from_utf8_lossy(&bytes),
            )));
        }

        #[derive(Deserialize)]
        struct AliasesResp {
            #[serde(default)]
            acknowledged: bool,
        }
        let resp: AliasesResp = serde_json::from_slice(&bytes)
            .map_err(|e| SwapAliasError::Uncertain(PipelineError::from(e)))?;
        if !resp.acknowledged {
            return Err(SwapAliasError::Uncertain(PipelineError::upstream(
                502,
                &format!("alias swap '{alias}': '{old_index}' -> '{new_index}' not acknowledged"),
            )));
        }
        Ok(())
    }

    /// Clears `index.blocks.write` only (`PUT /{index}/_settings`).
    ///
    /// Intentionally leaves `read_only` and `read_only_allow_delete` untouched because those
    /// are typically applied by cluster disk watermarks or operators for other reasons.
    pub async fn unlock_index_write(&self, index: &IndexName) -> Result<(), PipelineError> {
        let body = json!({ "index": { "blocks": { "write": false } } });
        let _: serde_json::Value = self
            .send_json(Method::PUT, &format!("/{index}/_settings"), Some(&body))
            .await?;
        Ok(())
    }

    /// Lists currently running `*reindex` tasks (`GET /_tasks?actions=*reindex&detailed=true`).
    pub async fn list_active_reindex_tasks(&self) -> Result<Vec<ReindexTaskInfo>, PipelineError> {
        let resp: serde_json::Value = self
            .send_json(
                Method::GET,
                "/_tasks?actions=*reindex&detailed=true",
                None::<&()>,
            )
            .await?;
        for field in ["node_failures", "task_failures"] {
            if let Some(arr) = resp.get(field).and_then(|v| v.as_array()) {
                if !arr.is_empty() {
                    return Err(PipelineError::upstream(
                        502,
                        &format!(
                            "_tasks response reported {} entry/entries in '{field}'",
                            arr.len()
                        ),
                    ));
                }
            }
        }
        let mut tasks = Vec::new();
        if let Some(nodes) = resp.get("nodes").and_then(|v| v.as_object()) {
            for node in nodes.values() {
                if let Some(node_tasks) = node.get("tasks").and_then(|v| v.as_object()) {
                    for (task_id, detail) in node_tasks {
                        let description = detail
                            .get("description")
                            .and_then(|v| v.as_str())
                            .unwrap_or_default()
                            .to_string();
                        tasks.push(ReindexTaskInfo {
                            task_id: task_id.clone(),
                            description,
                        });
                    }
                }
            }
        }
        tasks.sort_by(|a, b| a.task_id.cmp(&b.task_id));
        Ok(tasks)
    }

    /// Checks whether any `index-aliases` task is queued in `GET /_cluster/pending_tasks`.
    pub async fn has_pending_alias_tasks(&self) -> Result<bool, PipelineError> {
        let resp: serde_json::Value = self
            .send_json(Method::GET, "/_cluster/pending_tasks", None::<&()>)
            .await?;
        let Some(tasks) = resp.get("tasks").and_then(|v| v.as_array()) else {
            return Err(PipelineError::upstream(
                502,
                "_cluster/pending_tasks response missing 'tasks' array",
            ));
        };
        Ok(tasks.iter().any(|t| {
            t.get("source")
                .and_then(|v| v.as_str())
                .is_some_and(|s| s.contains("index-aliases"))
        }))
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
    ///
    /// Fails if `_shards.failed > 0` even when HTTP status is `200`.
    pub async fn refresh_index(&self, index: &IndexName) -> Result<(), PipelineError> {
        #[derive(Deserialize)]
        struct RefreshResp {
            #[serde(rename = "_shards")]
            shards: Option<ShardsMeta>,
        }
        let resp: RefreshResp = self
            .send_json(Method::POST, &format!("/{index}/_refresh"), None::<&()>)
            .await?;
        if let Some(shards) = resp.shards {
            if shards.failed > 0 {
                return Err(PipelineError::upstream(
                    502,
                    &format!("_refresh on '{index}' reported {} failed shard(s)", shards.failed),
                ));
            }
        }
        Ok(())
    }

    /// Returns indexed document count (`GET /{index}/_count`).
    ///
    /// Fails if `_shards.failed > 0` even when HTTP status is `200`.
    pub async fn count(&self, index: &IndexName) -> Result<u64, PipelineError> {
        #[derive(Deserialize)]
        struct CountResp {
            count: u64,
            #[serde(rename = "_shards")]
            shards: Option<ShardsMeta>,
        }
        let resp: CountResp = self
            .send_json(Method::GET, &format!("/{index}/_count"), None::<&()>)
            .await?;
        if let Some(shards) = resp.shards {
            if shards.failed > 0 {
                return Err(PipelineError::upstream(
                    502,
                    &format!("_count on '{index}' reported {} failed shard(s)", shards.failed),
                ));
            }
        }
        Ok(resp.count)
    }

    /// Resolves an alias (`GET /_alias/{alias}`), returning sorted backing index names (`Vec::new()` on `404`).
    pub async fn resolve_alias(&self, alias: &IndexName) -> Result<Vec<String>, PipelineError> {
        let (status, bytes) = self
            .send_bounded(self.request(Method::GET, &format!("/_alias/{alias}")))
            .await?;
        if status == StatusCode::NOT_FOUND {
            return Ok(Vec::new());
        }
        if !status.is_success() {
            return Err(PipelineError::upstream(
                status.as_u16(),
                &String::from_utf8_lossy(&bytes),
            ));
        }
        let map: serde_json::Map<String, serde_json::Value> =
            serde_json::from_slice(&bytes).map_err(PipelineError::from)?;
        let mut names: Vec<String> = map.into_iter().map(|(k, _)| k).collect();
        names.sort();
        Ok(names)
    }

    /// Returns sorted alias names attached to a concrete index (`GET /{index}/_alias`).
    pub async fn get_index_aliases(&self, index: &IndexName) -> Result<Vec<String>, PipelineError> {
        let (status, bytes) = self
            .send_bounded(self.request(Method::GET, &format!("/{index}/_alias")))
            .await?;
        if status == StatusCode::NOT_FOUND {
            return Ok(Vec::new());
        }
        if !status.is_success() {
            return Err(PipelineError::upstream(
                status.as_u16(),
                &String::from_utf8_lossy(&bytes),
            ));
        }
        let map: serde_json::Map<String, serde_json::Value> =
            serde_json::from_slice(&bytes).map_err(PipelineError::from)?;
        let mut aliases = Vec::new();
        if let Some(obj) = map
            .get(index.as_str())
            .and_then(|v| v.get("aliases"))
            .and_then(|v| v.as_object())
        {
            aliases.extend(obj.keys().cloned());
        }
        aliases.sort();
        Ok(aliases)
    }

    /// Adds an alias pointing to `index` with `is_write_index: true` (`POST /_aliases`).
    pub async fn add_alias(
        &self,
        alias: &IndexName,
        index: &IndexName,
    ) -> Result<(), PipelineError> {
        #[derive(Deserialize)]
        struct AliasesResp {
            #[serde(default)]
            acknowledged: bool,
        }
        let body = json!({
            "actions": [
                {
                    "add": {
                        "index": index.as_str(),
                        "alias": alias.as_str(),
                        "is_write_index": true
                    }
                }
            ]
        });
        let resp: AliasesResp = match self
            .send_json(Method::POST, "/_aliases", Some(&body))
            .await
        {
            Ok(r) => r,
            Err(PipelineError::UpstreamStatus {
                status: 500,
                body_preview,
            }) if body_preview.contains("illegal_state_exception")
                && body_preview.contains("more than one write index") =>
            {
                return Err(PipelineError::UpstreamStatus {
                    status: 500,
                    body_preview: format!(
                        "다른 init이 먼저 끝남 (alias '{alias}' write index conflict): {body_preview}"
                    ),
                });
            }
            Err(err) => return Err(err),
        };
        if !resp.acknowledged {
            return Err(PipelineError::upstream(
                502,
                &format!("add alias '{alias}' -> '{index}' was not acknowledged"),
            ));
        }
        Ok(())
    }

    /// Reads `index.blocks.*`, `index.refresh_interval`, and shard/replica counts (`GET /{index}/_settings`).
    pub async fn get_index_settings_summary(
        &self,
        index: &IndexName,
    ) -> Result<IndexSettingsSummary, PipelineError> {
        let resp: serde_json::Value = self
            .send_json(Method::GET, &format!("/{index}/_settings"), None::<&()>)
            .await?;
        let idx_settings = resp
            .get(index.as_str())
            .and_then(|v| v.get("settings"))
            .and_then(|v| v.get("index"));

        let blocks = idx_settings.and_then(|v| v.get("blocks"));
        let write_block_active = parse_bool_setting(blocks.and_then(|v| v.get("write")));
        let read_only = parse_bool_setting(blocks.and_then(|v| v.get("read_only")));
        let read_only_allow_delete =
            parse_bool_setting(blocks.and_then(|v| v.get("read_only_allow_delete")));

        let mut write_blocks = Vec::new();
        if write_block_active {
            write_blocks.push("write".to_string());
        }
        if read_only {
            write_blocks.push("read_only".to_string());
        }
        if read_only_allow_delete {
            write_blocks.push("read_only_allow_delete".to_string());
        }

        let refresh_interval = idx_settings
            .and_then(|v| v.get("refresh_interval"))
            .and_then(|v| v.as_str())
            .unwrap_or("1s")
            .to_string();

        let parse_u32 = |key: &str, default: u32| -> u32 {
            idx_settings
                .and_then(|v| v.get(key))
                .and_then(|v| {
                    v.as_u64()
                        .or_else(|| v.as_str().and_then(|s| s.parse::<u64>().ok()))
                })
                .and_then(|n| u32::try_from(n).ok())
                .unwrap_or(default)
        };
        let number_of_shards = parse_u32("number_of_shards", 1);
        let number_of_replicas = parse_u32("number_of_replicas", 0);

        Ok(IndexSettingsSummary {
            write_blocked: !write_blocks.is_empty(),
            write_block_active,
            read_only,
            read_only_allow_delete,
            write_blocks,
            refresh_interval,
            number_of_shards,
            number_of_replicas,
        })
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
        self.send_bulk_ndjson_with_query(index, payload, false).await
    }

    /// Sends one raw NDJSON `_bulk` payload, optionally enforcing `?require_alias=true`.
    pub async fn send_bulk_ndjson_with_query(
        &self,
        target: &IndexName,
        payload: Vec<u8>,
        require_alias: bool,
    ) -> Result<BulkResponseBody, PipelineError> {
        let path = if require_alias {
            format!("/{target}/_bulk?require_alias=true")
        } else {
            format!("/{target}/_bulk")
        };
        let req = self
            .request(Method::POST, &path)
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
        self.send_bulk_with_retry_cancel_opts(
            index,
            entries,
            false,
            max_retries,
            initial_backoff_ms,
            None,
        )
        .await
    }

    /// Cancellation-aware variant of [`send_bulk_with_retry`](Self::send_bulk_with_retry).
    pub async fn send_bulk_with_retry_cancel(
        &self,
        index: &IndexName,
        entries: Vec<BulkDocEntry>,
        max_retries: u32,
        initial_backoff_ms: u64,
        cancel_rx: Option<watch::Receiver<bool>>,
    ) -> Result<BulkBatchOutcome, PipelineError> {
        self.send_bulk_with_retry_cancel_opts(
            index,
            entries,
            false,
            max_retries,
            initial_backoff_ms,
            cancel_rx,
        )
        .await
    }

    /// Cancellation-aware `_bulk` index call with optional `?require_alias=true`.
    pub async fn send_bulk_with_retry_cancel_opts(
        &self,
        target: &IndexName,
        entries: Vec<BulkDocEntry>,
        require_alias: bool,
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
            match self
                .send_bulk_ndjson_with_query(target, payload, require_alias)
                .await
            {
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
                    status: 403,
                    body_preview,
                }) if is_cluster_block_body(&body_preview) => {
                    return Err(PipelineError::WriteBlocked {
                        doc_id: pending
                            .first()
                            .map(|e| e.id.clone())
                            .unwrap_or_default(),
                        reason: body_preview,
                    });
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
                    () = wait_for_cancel(rx) => {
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

    /// Cancellation-aware `_bulk` delete call with optional `?require_alias=true`.
    ///
    /// Counts `result == "not_found"` `404` responses as `not_found_docs`; fails on missing index/alias `404`
    /// and fails immediately without retry on `403` write blocks.
    pub async fn send_bulk_delete_with_retry_cancel(
        &self,
        target: &IndexName,
        ids: Vec<String>,
        require_alias: bool,
        max_retries: u32,
        initial_backoff_ms: u64,
        mut cancel_rx: Option<watch::Receiver<bool>>,
    ) -> Result<BulkBatchOutcome, PipelineError> {
        if ids.is_empty() {
            return Ok(BulkBatchOutcome::default());
        }
        if max_retries > MAX_BULK_RETRIES {
            return Err(PipelineError::Config(format!(
                "max_retries must be <= {MAX_BULK_RETRIES}"
            )));
        }

        let mut pending = ids;
        let mut outcome = BulkBatchOutcome::default();

        for attempt in 0..=max_retries {
            if cancel_rx.as_ref().is_some_and(|rx| *rx.borrow()) {
                return Err(PipelineError::Cancelled(
                    "bulk delete retry aborted before request due to shutdown signal".into(),
                ));
            }

            let payload = build_delete_ndjson_payload(&pending)?;
            match self
                .send_bulk_ndjson_with_query(target, payload, require_alias)
                .await
            {
                Ok(bulk_resp) => {
                    let extracted = extract_delete_failures(&pending, &bulk_resp)?;
                    outcome.deleted_docs += extracted.deleted_docs;
                    outcome.not_found_docs += extracted.not_found_docs;
                    if extracted.retry_ids.is_empty() {
                        return Ok(outcome);
                    }
                    if attempt == max_retries {
                        return Err(PipelineError::BulkPartialFailure {
                            failed_docs: extracted.retry_ids.len(),
                            first_doc_id: extracted.first_doc_id,
                            first_status: extracted.first_status,
                            first_reason: extracted.first_reason,
                        });
                    }
                    outcome.retried_docs += extracted.retry_ids.len();
                    pending = extracted.retry_ids;
                }
                Err(PipelineError::UpstreamStatus {
                    status: 403,
                    body_preview,
                }) if is_cluster_block_body(&body_preview) => {
                    return Err(PipelineError::WriteBlocked {
                        doc_id: pending.first().cloned().unwrap_or_default(),
                        reason: body_preview,
                    });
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
                        "Transient HTTP status during _bulk delete; backing off"
                    );
                    outcome.retried_docs += pending.len();
                }
                Err(PipelineError::Http(msg)) if attempt < max_retries => {
                    tracing::warn!(
                        attempt,
                        docs = pending.len(),
                        error = %msg,
                        "Transient transport error during _bulk delete; backing off"
                    );
                    outcome.retried_docs += pending.len();
                }
                Err(err) => return Err(err),
            }

            let delay_ms = equal_jitter_backoff_ms(attempt, initial_backoff_ms);
            if let Some(rx) = cancel_rx.as_mut() {
                tokio::select! {
                    () = wait_for_cancel(rx) => {
                        return Err(PipelineError::Cancelled(
                            "bulk delete retry sleep interrupted by shutdown signal".into(),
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
        self.send_bounded_with_timeout(req, self.config.request_timeout())
            .await
    }

    async fn send_bounded_with_timeout(
        &self,
        req: RequestBuilder,
        timeout: Duration,
    ) -> Result<(StatusCode, Vec<u8>), PipelineError> {
        let limit_bytes = self.config.max_response_bytes();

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
