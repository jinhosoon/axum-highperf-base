mod common;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{get, head, post};
use axum::{Json, Router};
use opensearch_pipeline::bulk::ingest_jsonl_file;
use opensearch_pipeline::cli::{run_from_args, CliCommand};
use opensearch_pipeline::config::{BulkIngestConfig, IndexName, OpenSearchConfig};
use opensearch_pipeline::error::{truncate_utf8_preview, PipelineError};
use opensearch_pipeline::lifecycle::{
    alias_status, delete_ids_from_alias, init_alias_from_file, upsert_jsonl_to_alias,
};
use serde_json::{json, Value};
use test_support::fixtures::fixture_paper_lines;
use test_support::temp::TempFile;
use tokio::net::TcpListener;
use tokio::sync::{watch, Mutex};

#[derive(Default)]
struct LifecycleMockState {
    aliases: HashMap<String, Vec<String>>,
    indices: HashMap<String, HashMap<String, Value>>,
    write_blocked: HashMap<String, bool>,
    refresh_intervals: Vec<(String, String)>,
    bulk_queries: Vec<(String, Option<String>)>,
    bulk_call_count: usize,
    count_override: Option<u64>,
    refresh_shards_failed: u64,
    count_shards_failed: u64,
    fail_restore_1s: bool,
    delay_bulk_ms: u64,
    missing_index_404_on_delete_bulk: bool,
    return_http_403_on_bulk: bool,
    return_item_403_on_bulk: bool,
    fail_delete_429_once: bool,
    did_fail_delete_429: bool,
    head_index_calls: usize,
    put_index_calls: usize,
    settings_ack_override: Option<Value>,
    restore_unack_remaining: usize,
}

async fn spawn_lifecycle_mock(
    state: Arc<Mutex<LifecycleMockState>>,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let app = Router::new()
        .route("/_alias/{alias}", get(handle_get_alias))
        .route("/_aliases", post(handle_post_aliases))
        .route("/{index}", head(handle_head_index).put(handle_put_index))
        .route("/{index}/_alias", get(handle_get_index_aliases))
        .route(
            "/{index}/_settings",
            get(handle_get_settings).put(handle_put_settings),
        )
        .route("/{index}/_refresh", post(handle_refresh))
        .route("/{index}/_count", get(handle_count))
        .route("/{target}/_bulk", post(handle_bulk))
        .with_state(state);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (addr, handle)
}

async fn handle_get_alias(
    State(state): State<Arc<Mutex<LifecycleMockState>>>,
    Path(alias): Path<String>,
) -> impl IntoResponse {
    let s = state.lock().await;
    match s.aliases.get(&alias) {
        Some(indices) if !indices.is_empty() => {
            let mut body = serde_json::Map::new();
            for idx in indices {
                body.insert(idx.clone(), json!({ "aliases": { alias.clone(): {} } }));
            }
            (StatusCode::OK, Json(Value::Object(body))).into_response()
        }
        _ => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "alias_not_found" })),
        )
            .into_response(),
    }
}

async fn handle_post_aliases(
    State(state): State<Arc<Mutex<LifecycleMockState>>>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let mut s = state.lock().await;
    if let Some(actions) = body["actions"].as_array() {
        for act in actions {
            if let Some(add) = act.get("add") {
                let alias = add["alias"].as_str().unwrap().to_string();
                let index = add["index"].as_str().unwrap().to_string();
                let list = s.aliases.entry(alias).or_default();
                if !list.contains(&index) {
                    list.push(index);
                }
            }
        }
    }
    Json(json!({ "acknowledged": true }))
}

async fn handle_head_index(
    State(state): State<Arc<Mutex<LifecycleMockState>>>,
    Path(index): Path<String>,
) -> StatusCode {
    let mut s = state.lock().await;
    s.head_index_calls += 1;
    if s.indices.contains_key(&index) {
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    }
}

async fn handle_put_index(
    State(state): State<Arc<Mutex<LifecycleMockState>>>,
    Path(index): Path<String>,
    Json(_body): Json<Value>,
) -> impl IntoResponse {
    let mut s = state.lock().await;
    s.put_index_calls += 1;
    s.indices.entry(index).or_default();
    (StatusCode::OK, Json(json!({ "acknowledged": true }))).into_response()
}

async fn handle_get_index_aliases(
    State(state): State<Arc<Mutex<LifecycleMockState>>>,
    Path(index): Path<String>,
) -> impl IntoResponse {
    let s = state.lock().await;
    if !s.indices.contains_key(&index) {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "index_not_found" })),
        )
            .into_response();
    }
    let mut attached = serde_json::Map::new();
    for (alias, targets) in &s.aliases {
        if targets.contains(&index) {
            attached.insert(alias.clone(), json!({}));
        }
    }
    let mut resp = serde_json::Map::new();
    resp.insert(index, json!({ "aliases": Value::Object(attached) }));
    (StatusCode::OK, Json(Value::Object(resp))).into_response()
}

async fn handle_get_settings(
    State(state): State<Arc<Mutex<LifecycleMockState>>>,
    Path(index): Path<String>,
) -> impl IntoResponse {
    let s = state.lock().await;
    let blocked = s.write_blocked.get(&index).copied().unwrap_or(false);
    let interval = s
        .refresh_intervals
        .iter()
        .rev()
        .find(|(idx, _)| idx == &index)
        .map(|(_, iv)| iv.clone())
        .unwrap_or_else(|| "1s".to_string());
    Json(json!({
        index: {
            "settings": {
                "index": {
                    "refresh_interval": interval,
                    "blocks": {
                        "write": if blocked { "true" } else { "false" }
                    }
                }
            }
        }
    }))
}

async fn handle_put_settings(
    State(state): State<Arc<Mutex<LifecycleMockState>>>,
    Path(index): Path<String>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let mut s = state.lock().await;
    if let Some(override_body) = s.settings_ack_override.clone() {
        return (StatusCode::OK, Json(override_body)).into_response();
    }
    if let Some(iv) = body["index"]["refresh_interval"].as_str() {
        s.refresh_intervals.push((index, iv.to_string()));
        if iv == "1s" && s.fail_restore_1s {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": "simulated_restore_failure" })),
            )
                .into_response();
        }
        if iv == "1s" && s.restore_unack_remaining > 0 {
            s.restore_unack_remaining -= 1;
            return (StatusCode::OK, Json(json!({ "acknowledged": false }))).into_response();
        }
    }
    (StatusCode::OK, Json(json!({ "acknowledged": true }))).into_response()
}

async fn handle_refresh(
    State(state): State<Arc<Mutex<LifecycleMockState>>>,
    Path(_index): Path<String>,
) -> impl IntoResponse {
    let failed = state.lock().await.refresh_shards_failed;
    Json(json!({
        "_shards": { "total": 1, "successful": 1 - failed.min(1), "failed": failed }
    }))
}

async fn handle_count(
    State(state): State<Arc<Mutex<LifecycleMockState>>>,
    Path(index): Path<String>,
) -> impl IntoResponse {
    let s = state.lock().await;
    let count = s.count_override.unwrap_or_else(|| {
        s.indices
            .get(&index)
            .map(|m| m.len() as u64)
            .unwrap_or(0)
    });
    let failed = s.count_shards_failed;
    Json(json!({
        "count": count,
        "_shards": { "total": 1, "successful": 1 - failed.min(1), "failed": failed }
    }))
}

async fn handle_bulk(
    State(state): State<Arc<Mutex<LifecycleMockState>>>,
    Path(target): Path<String>,
    Query(query): Query<HashMap<String, String>>,
    body: Bytes,
) -> impl IntoResponse {
    let require_alias = query.get("require_alias").cloned();
    let (delay_ms, return_http_403, return_item_403, missing_404) = {
        let mut s = state.lock().await;
        s.bulk_queries.push((target.clone(), require_alias.clone()));
        s.bulk_call_count += 1;
        (
            s.delay_bulk_ms,
            s.return_http_403_on_bulk,
            s.return_item_403_on_bulk,
            s.missing_index_404_on_delete_bulk,
        )
    };

    if delay_ms > 0 {
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
    }

    if return_http_403 {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "error": { "type": "cluster_block_exception", "reason": "index read-only" } })),
        )
            .into_response();
    }

    let text = String::from_utf8_lossy(&body);
    let lines: Vec<&str> = text.lines().collect();
    let mut s = state.lock().await;
    let backing_name = if let Some(list) = s.aliases.get(&target) {
        if list.len() == 1 {
            list[0].clone()
        } else {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "alias_targets_multiple" })),
            )
                .into_response();
        }
    } else if require_alias.as_deref() == Some("true") {
        // Simulate require_alias=true rejecting non-alias target
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": { "type": "index_not_found_exception" } })),
        )
            .into_response();
    } else {
        target.clone()
    };

    let mut items = Vec::new();
    let mut i = 0usize;
    while i < lines.len() {
        let action: Value = serde_json::from_str(lines[i]).unwrap();
        if let Some(meta) = action.get("index") {
            let id = meta["_id"].as_str().unwrap().to_string();
            let doc: Value = serde_json::from_str(lines[i + 1]).unwrap();
            i += 2;
            if return_item_403 {
                items.push(json!({
                    "index": {
                        "_id": id,
                        "status": 403,
                        "error": { "type": "cluster_block_exception", "reason": "index write blocked" }
                    }
                }));
                continue;
            }
            let docs = s.indices.entry(backing_name.clone()).or_default();
            if docs.insert(id.clone(), doc).is_some() {
                items.push(json!({ "index": { "_id": id, "status": 200, "result": "updated" } }));
            } else {
                items.push(json!({ "index": { "_id": id, "status": 201, "result": "created" } }));
            }
        } else if let Some(meta) = action.get("delete") {
            let id = meta["_id"].as_str().unwrap().to_string();
            i += 1;
            if missing_404 {
                items.push(json!({
                    "delete": {
                        "_id": id,
                        "status": 404,
                        "error": { "type": "index_not_found_exception", "reason": "no such index" }
                    }
                }));
                continue;
            }
            if return_item_403 {
                items.push(json!({
                    "delete": {
                        "_id": id,
                        "status": 403,
                        "error": { "type": "cluster_block_exception", "reason": "index write blocked" }
                    }
                }));
                continue;
            }
            if s.fail_delete_429_once && !s.did_fail_delete_429 {
                s.did_fail_delete_429 = true;
                items.push(json!({
                    "delete": {
                        "_id": id,
                        "status": 429,
                        "error": { "type": "es_rejected_execution_exception", "reason": "busy" }
                    }
                }));
                continue;
            }
            let docs = s.indices.entry(backing_name.clone()).or_default();
            if docs.remove(&id).is_some() {
                items.push(json!({ "delete": { "_id": id, "status": 200, "result": "deleted" } }));
            } else {
                items.push(json!({ "delete": { "_id": id, "status": 404, "result": "not_found" } }));
            }
        } else {
            panic!("unexpected bulk action line: {}", lines[i]);
        }
    }

    Json(json!({ "took": 1, "errors": false, "items": items })).into_response()
}

fn write_papers_jsonl(count: usize, tag: &str) -> TempFile {
    TempFile::from_lines(
        &format!("pr41_{tag}"),
        "jsonl",
        fixture_paper_lines(count, ["hep-ph"]),
    )
}

#[tokio::test]
async fn init_refuses_existing_alias_count_mismatch_and_cancel_leaves_no_alias() {
    let state = Arc::new(Mutex::new(LifecycleMockState::default()));
    let (addr, handle) = spawn_lifecycle_mock(state.clone()).await;
    let client = common::make_client(addr, None);
    let alias = IndexName::try_new("papers").unwrap();
    let jsonl = write_papers_jsonl(2, "init");

    // 1. Existing alias -> init refused
    state
        .lock()
        .await
        .aliases
        .insert("papers".into(), vec!["papers-old".into()]);
    let (_, rx) = watch::channel(false);
    let err = init_alias_from_file(
        &client,
        &alias,
        &jsonl,
        1,
        0,
        &BulkIngestConfig::default(),
        rx,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, PipelineError::Validation(_)));

    // 2. Count mismatch -> alias NOT created, leftover index hint present
    {
        let mut s = state.lock().await;
        s.aliases.clear();
        s.count_override = Some(99);
    }
    let (_, rx) = watch::channel(false);
    let mismatch = init_alias_from_file(
        &client,
        &alias,
        &jsonl,
        1,
        0,
        &BulkIngestConfig::default(),
        rx,
    )
    .await
    .unwrap_err();
    assert!(mismatch.to_string().contains("NOT auto-deleted"));
    assert!(!state.lock().await.aliases.contains_key("papers"));

    // 3. Cancellation during init -> no alias added
    {
        let mut s = state.lock().await;
        s.count_override = None;
        s.delay_bulk_ms = 120;
        s.bulk_call_count = 0;
    }
    let (cancel_tx, cancel_rx) = watch::channel(false);
    let cancel_state = state.clone();
    tokio::spawn(async move {
        for _ in 0..40 {
            if cancel_state.lock().await.bulk_call_count > 0 {
                let _ = cancel_tx.send(true);
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    });
    let cancelled = init_alias_from_file(
        &client,
        &alias,
        &jsonl,
        1,
        0,
        &BulkIngestConfig {
            batch_docs: 1,
            max_in_flight_batches: 1,
            ..Default::default()
        },
        cancel_rx,
    )
    .await
    .unwrap_err();
    assert!(matches!(cancelled, PipelineError::Cancelled(_)));
    assert!(!state.lock().await.aliases.contains_key("papers"));

    // 4. Clean init succeeds and status reports read-only state
    state.lock().await.delay_bulk_ms = 0;
    let (_, rx) = watch::channel(false);
    let init_res = init_alias_from_file(
        &client,
        &alias,
        &jsonl,
        1,
        0,
        &BulkIngestConfig::default(),
        rx,
    )
    .await
    .unwrap();
    assert_eq!(init_res.alias, "papers");
    assert_eq!(init_res.stats.verified_count, Some(2));
    assert_eq!(
        state.lock().await.aliases.get("papers"),
        Some(&vec![init_res.index.clone()])
    );

    let status = alias_status(&client, &alias).await.unwrap();
    assert_eq!(status.index, init_res.index);
    assert_eq!(status.doc_count, 2);
    assert!(!status.write_blocked);
    assert_eq!(status.refresh_interval, "1s");

    handle.abort();
}

#[tokio::test]
async fn upsert_and_delete_require_single_alias_use_require_alias_and_keep_refresh() {
    let state = Arc::new(Mutex::new(LifecycleMockState::default()));
    let (addr, handle) = spawn_lifecycle_mock(state.clone()).await;
    let client = common::make_client(addr, None);
    let alias = IndexName::try_new("papers").unwrap();
    let jsonl = write_papers_jsonl(2, "upsert");
    let ids_path = TempFile::new("pr41_ids", "txt", "0704.0001\n0704.9999\n");

    // Missing alias -> both refused
    let (_, rx) = watch::channel(false);
    assert!(upsert_jsonl_to_alias(&client, &alias, &jsonl, &BulkIngestConfig::default(), rx)
        .await
        .is_err());
    let (_, rx) = watch::channel(false);
    assert!(delete_ids_from_alias(&client, &alias, &ids_path, &BulkIngestConfig::default(), rx)
        .await
        .is_err());

    // Alias pointing to 2 indices -> both refused
    state
        .lock()
        .await
        .aliases
        .insert("papers".into(), vec!["idx-a".into(), "idx-b".into()]);
    let (_, rx) = watch::channel(false);
    assert!(upsert_jsonl_to_alias(&client, &alias, &jsonl, &BulkIngestConfig::default(), rx)
        .await
        .is_err());
    let (_, rx) = watch::channel(false);
    assert!(delete_ids_from_alias(&client, &alias, &ids_path, &BulkIngestConfig::default(), rx)
        .await
        .is_err());

    // Single alias target -> upsert sends require_alias=true and never touches refresh_interval
    {
        let mut s = state.lock().await;
        s.aliases.insert("papers".into(), vec!["papers-v1".into()]);
        s.indices.insert("papers-v1".into(), HashMap::new());
    }
    let (_, rx) = watch::channel(false);
    let up = upsert_jsonl_to_alias(&client, &alias, &jsonl, &BulkIngestConfig::default(), rx)
        .await
        .unwrap();
    assert_eq!(up.created_docs, 2);
    assert_eq!(up.updated_docs, 0);
    {
        let s = state.lock().await;
        assert!(s.refresh_intervals.is_empty(), "upsert must not modify refresh_interval");
        assert_eq!(s.bulk_queries.last(), Some(&("papers".into(), Some("true".into()))));
    }

    // Delete counts 1 deleted + 1 not_found (not an error) and sends require_alias=true
    let (_, rx) = watch::channel(false);
    let del = delete_ids_from_alias(&client, &alias, &ids_path, &BulkIngestConfig::default(), rx)
        .await
        .unwrap();
    assert_eq!(del.deleted_docs, 1);
    assert_eq!(del.not_found_docs, 1);
    assert_eq!(
        state.lock().await.bulk_queries.last(),
        Some(&("papers".into(), Some("true".into())))
    );

    // Missing-index 404 (without result=="not_found") on delete MUST error
    state.lock().await.missing_index_404_on_delete_bulk = true;
    let (_, rx) = watch::channel(false);
    let missing_err =
        delete_ids_from_alias(&client, &alias, &ids_path, &BulkIngestConfig::default(), rx)
            .await
            .unwrap_err();
    assert!(matches!(missing_err, PipelineError::BulkPartialFailure { first_status: 404, .. }));

    handle.abort();
}

#[tokio::test]
async fn write_block_403_never_retries_and_ingest_refuses_aliased_targets() {
    let state = Arc::new(Mutex::new(LifecycleMockState::default()));
    let (addr, handle) = spawn_lifecycle_mock(state.clone()).await;
    let client = common::make_client(addr, None);
    let alias = IndexName::try_new("papers").unwrap();
    let jsonl = write_papers_jsonl(1, "block");
    let cfg = BulkIngestConfig {
        max_retries: 3,
        initial_backoff_ms: 5,
        ..Default::default()
    };

    {
        let mut s = state.lock().await;
        s.aliases.insert("papers".into(), vec!["papers-v1".into()]);
        s.indices.insert("papers-v1".into(), HashMap::new());
        s.return_item_403_on_bulk = true;
    }
    let (_, rx) = watch::channel(false);
    let err = upsert_jsonl_to_alias(&client, &alias, &jsonl, &cfg, rx)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("status로 확인"));
    assert_eq!(state.lock().await.bulk_call_count, 1, "403 must never retry");

    // Ingest refuses both alias name and backing index with an alias attached
    let os_cfg = OpenSearchConfig::new_insecure_http(format!("http://{addr}")).unwrap();
    let alias_ingest = run_from_args(
        ["bin", "ingest", "--index", "papers", "--file", jsonl.to_str().unwrap()],
        os_cfg.clone(),
    )
    .await
    .unwrap_err();
    assert!(alias_ingest.to_string().contains("alias"));

    let backing_ingest = run_from_args(
        ["bin", "ingest", "--index", "papers-v1", "--file", jsonl.to_str().unwrap()],
        os_cfg,
    )
    .await
    .unwrap_err();
    assert!(backing_ingest.to_string().contains("alias"));

    handle.abort();
}

#[tokio::test]
async fn shards_failed_on_refresh_count_and_restore_1s_retries_three_times() {
    let state = Arc::new(Mutex::new(LifecycleMockState::default()));
    let (addr, handle) = spawn_lifecycle_mock(state.clone()).await;
    let client = common::make_client(addr, None);
    let idx = IndexName::try_new("raw_idx").unwrap();
    state.lock().await.indices.insert("raw_idx".into(), HashMap::new());

    // _refresh with _shards.failed > 0 must error
    state.lock().await.refresh_shards_failed = 1;
    assert!(client.refresh_index(&idx).await.is_err());
    state.lock().await.refresh_shards_failed = 0;

    // _count with _shards.failed > 0 must error
    state.lock().await.count_shards_failed = 1;
    assert!(client.count(&idx).await.is_err());
    state.lock().await.count_shards_failed = 0;

    // "1s" restore retries up to 3 times and reports index name + recovery command
    let jsonl = write_papers_jsonl(1, "restore");
    state.lock().await.fail_restore_1s = true;
    let err = ingest_jsonl_file(&client, &idx, &jsonl, &BulkIngestConfig::default())
        .await
        .unwrap_err();

    let msg = err.to_string();
    assert!(msg.contains("raw_idx"), "missing index name: {msg}");
    assert!(msg.contains("_settings"), "missing recovery command: {msg}");
    let restore_attempts = state
        .lock()
        .await
        .refresh_intervals
        .iter()
        .filter(|(name, iv)| name == "raw_idx" && iv == "1s")
        .count();
    assert!(
        restore_attempts >= 3,
        "expected at least 3 restore attempts, got {restore_attempts}"
    );

    handle.abort();
}

#[test]
fn help_and_print_query_dsl_succeed_with_invalid_env_and_truncation_fits_cap() {
    let bin = env!("CARGO_BIN_EXE_opensearch-pipeline");
    for args in [
        vec!["--help"],
        vec!["print-query-dsl", "--query", "quantum"],
    ] {
        let out = Command::new(bin)
            .args(&args)
            .env("OPENSEARCH_URL", "   ")
            .env("OPENSEARCH_TIMEOUT_SECS", "not-a-number")
            .output()
            .expect("run binary with invalid env");
        assert!(out.status.success(), "args={args:?} stderr={}", String::from_utf8_lossy(&out.stderr));
    }

    for max_bytes in [0usize, 5, 14, 20, 64] {
        let preview = truncate_utf8_preview("양자역학 quantum chromodynamics long error message", max_bytes);
        assert!(
            preview.len() <= max_bytes,
            "preview len {} > max_bytes {max_bytes}: {preview:?}",
            preview.len()
        );
    }
}

#[tokio::test]
async fn cli_lifecycle_end_to_end_and_delete_validation_and_retries() {
    let state = Arc::new(Mutex::new(LifecycleMockState::default()));
    let (addr, handle) = spawn_lifecycle_mock(state.clone()).await;
    let os_cfg = OpenSearchConfig::new_insecure_http(format!("http://{addr}")).unwrap();
    let client = common::make_client(addr, None);
    let alias = IndexName::try_new("papers").unwrap();

    let init_file = write_papers_jsonl(2, "cli_init");
    let upsert_file = write_papers_jsonl(3, "cli_upsert");
    let ids_file = TempFile::new("pr41_cli_ids", "txt", "0704.0001\n\n0704.0002\n0704.9999\n");

    // CLI init -> status -> upsert -> delete
    let init_out = run_from_args(
        [
            "bin",
            "init",
            "--alias",
            "papers",
            "--file",
            init_file.to_str().unwrap(),
            "--shards",
            "1",
            "--replicas",
            "0",
            "--batch-docs",
            "2",
            "--max-batch-mb",
            "1",
            "--concurrency",
            "1",
            "--max-retries",
            "2",
        ],
        os_cfg.clone(),
    )
    .await
    .unwrap();
    assert!(init_out.contains("\"alias\": \"papers\""));

    let status_out = run_from_args(["bin", "status", "--alias", "papers"], os_cfg.clone())
        .await
        .unwrap();
    assert!(status_out.contains("\"doc_count\": 2"));
    assert!(status_out.contains("\"write_blocked\": false"));

    let upsert_out = run_from_args(
        [
            "bin",
            "upsert",
            "--alias",
            "papers",
            "--file",
            upsert_file.to_str().unwrap(),
            "--batch-docs",
            "2",
            "--max-batch-mb",
            "1",
            "--concurrency",
            "1",
            "--max-retries",
            "2",
        ],
        os_cfg.clone(),
    )
    .await
    .unwrap();
    assert!(upsert_out.contains("\"created_docs\": 1"));
    assert!(upsert_out.contains("\"updated_docs\": 2"));

    // Enable one transient 429 retry on multi-batch delete
    state.lock().await.fail_delete_429_once = true;
    let delete_out = run_from_args(
        [
            "bin",
            "delete",
            "--alias",
            "papers",
            "--ids-file",
            ids_file.to_str().unwrap(),
            "--batch-docs",
            "1",
            "--max-batch-mb",
            "1",
            "--concurrency",
            "1",
            "--max-retries",
            "2",
        ],
        os_cfg.clone(),
    )
    .await
    .unwrap();
    assert!(delete_out.contains("\"deleted_docs\": 2"));
    assert!(delete_out.contains("\"not_found_docs\": 1"));
    assert!(delete_out.contains("\"retried_docs\": 1"));

    // Duplicate ID and invalid ID in delete file must error
    let dup_ids = TempFile::new("pr41_dup_ids", "txt", "0704.0001\n0704.0001\n");
    let (_, rx) = watch::channel(false);
    assert!(delete_ids_from_alias(&client, &alias, &dup_ids, &BulkIngestConfig::default(), rx)
        .await
        .unwrap_err()
        .to_string()
        .contains("duplicate"));

    let bad_ids = TempFile::new("pr41_bad_ids", "txt", "0704%2F0001\n");
    let (_, rx) = watch::channel(false);
    assert!(delete_ids_from_alias(&client, &alias, &bad_ids, &BulkIngestConfig::default(), rx)
        .await
        .is_err());

    // HTTP-level 403 on bulk delete & upsert must return WriteBlocked without retry
    {
        let mut s = state.lock().await;
        s.return_http_403_on_bulk = true;
        s.bulk_call_count = 0;
    }
    let (_, rx) = watch::channel(false);
    let err_up = upsert_jsonl_to_alias(
        &client,
        &alias,
        &init_file,
        &BulkIngestConfig {
            max_retries: 3,
            initial_backoff_ms: 5,
            ..Default::default()
        },
        rx,
    )
    .await
    .unwrap_err();
    assert!(matches!(err_up, PipelineError::WriteBlocked { .. }));
    assert_eq!(state.lock().await.bulk_call_count, 1);

    state.lock().await.bulk_call_count = 0;
    let (_, rx) = watch::channel(false);
    let err_del = delete_ids_from_alias(
        &client,
        &alias,
        &ids_file,
        &BulkIngestConfig {
            max_retries: 3,
            initial_backoff_ms: 5,
            ..Default::default()
        },
        rx,
    )
    .await
    .unwrap_err();
    assert!(matches!(err_del, PipelineError::WriteBlocked { .. }));
    assert_eq!(state.lock().await.bulk_call_count, 1);

    // Invalid CLI flag coverage
    for bad_args in [
        vec!["bin", "init"],
        vec!["bin", "init", "--file", "a.jsonl", "--bogus"],
        vec!["bin", "upsert"],
        vec!["bin", "upsert", "--file", "a.jsonl", "--bogus"],
        vec!["bin", "delete"],
        vec!["bin", "delete", "--ids-file", "a.txt", "--bogus"],
        vec!["bin", "status", "--bogus"],
    ] {
        assert!(CliCommand::parse(bad_args.clone()).is_err(), "expected err for {bad_args:?}");
    }

    handle.abort();
}

#[cfg(unix)]
async fn assert_init_writerless_fifo_exits_on_signal(sig: &str) {
    use std::process::Stdio;

    let state = Arc::new(Mutex::new(LifecycleMockState::default()));
    let (addr, handle) = spawn_lifecycle_mock(state.clone()).await;

    let fifo_path = std::env::temp_dir().join(format!(
        "a1_init_fifo_{}_{}.fifo",
        sig.to_ascii_lowercase(),
        uuid::Uuid::new_v4().simple()
    ));
    let mkfifo_status = Command::new("mkfifo")
        .arg(&fifo_path)
        .status()
        .expect("create FIFO");
    assert!(mkfifo_status.success());

    let bin = env!("CARGO_BIN_EXE_opensearch-pipeline");
    let mut child = Command::new(bin)
        .args([
            "init",
            "--alias",
            "papers",
            "--file",
            fifo_path.to_str().unwrap(),
        ])
        .env("OPENSEARCH_ALLOW_INSECURE", "1")
        .env("OPENSEARCH_URL", format!("http://{addr}"))
        .env_remove("OPENSEARCH_API_KEY")
        .env_remove("OPENSEARCH_USER")
        .env_remove("OPENSEARCH_PASSWORD")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn opensearch-pipeline init FIFO child");

    // Wait until HEAD /{alias} completes (init is now entering pre-check File::open on the FIFO).
    for _ in 0..100 {
        if state.lock().await.head_index_calls > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert!(
        state.lock().await.head_index_calls > 0,
        "init child did not reach pre-check File::open"
    );

    tokio::time::sleep(Duration::from_millis(60)).await;

    let pid = child.id().to_string();
    let kill_status = Command::new("kill")
        .args(["-s", sig, &pid])
        .status()
        .expect("send signal to init FIFO child");
    assert!(kill_status.success());

    let mut exited = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while tokio::time::Instant::now() < deadline {
        if child.try_wait().expect("try_wait init child").is_some() {
            exited = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    if !exited {
        let _ = child.kill();
        let _ = child.wait();
        let _ = std::fs::remove_file(&fifo_path);
        handle.abort();
        panic!("init FIFO process did not exit within 3s after SIG{sig}");
    }

    let output = child.wait_with_output().expect("collect init FIFO output");
    let _ = std::fs::remove_file(&fifo_path);

    assert!(
        !output.status.success(),
        "SIG{sig} cancelled init FIFO must exit non-zero"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("cancelled"),
        "expected cancellation error in stderr, got: {stderr}"
    );
    let s = state.lock().await;
    assert_eq!(s.put_index_calls, 0, "cancelled init must not create any index");
    assert!(s.indices.is_empty());

    handle.abort();
}

#[cfg(unix)]
#[tokio::test]
async fn cli_init_writerless_fifo_exits_on_sigint_without_creating_index() {
    assert_init_writerless_fifo_exits_on_signal("INT").await;
}

#[cfg(unix)]
#[tokio::test]
async fn cli_init_writerless_fifo_exits_on_sigterm_without_creating_index() {
    assert_init_writerless_fifo_exits_on_signal("TERM").await;
}

#[tokio::test]
async fn set_refresh_interval_and_restore_reject_and_retry_unacknowledged() {
    let state = Arc::new(Mutex::new(LifecycleMockState::default()));
    let (addr, handle) = spawn_lifecycle_mock(state.clone()).await;
    let client = common::make_client(addr, None);
    let idx = IndexName::try_new("raw_ack").unwrap();
    state
        .lock()
        .await
        .indices
        .insert("raw_ack".into(), HashMap::new());

    // acknowledged=false and missing acknowledged must fail
    for body in [json!({ "acknowledged": false }), json!({})] {
        state.lock().await.settings_ack_override = Some(body.clone());
        let err = client
            .set_refresh_interval(&idx, "1s")
            .await
            .expect_err(&format!("expected error for {body}"));
        assert!(
            matches!(err, PipelineError::UpstreamStatus { status: 502, .. }),
            "expected 502 UpstreamStatus for {body}, got {err:?}"
        );
    }
    state.lock().await.settings_ack_override = None;

    // 2 unacknowledged restores followed by ack=true -> retries and succeeds
    let jsonl = write_papers_jsonl(1, "ack_retry");
    state.lock().await.restore_unack_remaining = 2;
    ingest_jsonl_file(&client, &idx, &jsonl, &BulkIngestConfig::default())
        .await
        .expect("restore should succeed on 3rd attempt after 2 unacknowledged responses");
    let restore_attempts = state
        .lock()
        .await
        .refresh_intervals
        .iter()
        .filter(|(name, iv)| name == "raw_ack" && iv == "1s")
        .count();
    assert_eq!(restore_attempts, 3);

    // 3 unacknowledged restores -> fails after 3 attempts with manual recovery command
    state.lock().await.refresh_intervals.clear();
    state.lock().await.restore_unack_remaining = 5;
    let err = ingest_jsonl_file(&client, &idx, &jsonl, &BulkIngestConfig::default())
        .await
        .unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("raw_ack"), "missing index name: {msg}");
    assert!(msg.contains("_settings"), "missing recovery hint: {msg}");
    let failed_attempts = state
        .lock()
        .await
        .refresh_intervals
        .iter()
        .filter(|(name, iv)| name == "raw_ack" && iv == "1s")
        .count();
    assert_eq!(failed_attempts, 3);

    handle.abort();
}
