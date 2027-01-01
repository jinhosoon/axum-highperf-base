mod common;

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{get, head, post, put};
use axum::{Json, Router};
use opensearch_pipeline::cli::{run_from_args, CliCommand};
use opensearch_pipeline::config::{BulkIngestConfig, IndexName, OpenSearchConfig};
use opensearch_pipeline::error::PipelineError;
use opensearch_pipeline::lifecycle::{
    alias_status, init_alias_from_file, rebuild_alias_with_poll, unlock_alias_write,
    upsert_jsonl_to_alias,
};
use serde_json::{json, Value};
use test_support::fixtures::fixture_paper_lines;
use test_support::temp::TempFile;
use tokio::net::TcpListener;
use tokio::sync::{watch, Mutex, Notify};

#[derive(Default)]
struct RebuildMockState {
    aliases: HashMap<String, Vec<String>>,
    indices: HashMap<String, u64>,
    shards: u32,
    replicas: u32,
    write_blocked: bool,
    read_only: bool,
    read_only_allow_delete: bool,
    seq_nos: BTreeMap<u32, i64>,
    seq_nos_after_poll: Option<BTreeMap<u32, i64>>,
    seq_nos_after_swap: Option<BTreeMap<u32, i64>>,
    refresh_interval: String,

    fail_create_index: bool,
    create_index_delay_ms: u64,
    block_shards_ack_false: bool,
    block_delay_ms: u64,
    unlock_calls: usize,
    block_calls: usize,

    start_reindex_fails: bool,
    active_reindex_tasks: Vec<(String, String)>,
    tasks_endpoint_500: bool,
    tasks_node_failures: bool,
    tasks_task_failures: bool,
    pending_tasks_500: bool,
    pending_alias_task: bool,
    cancel_calls: Vec<String>,
    cancel_returns_500: bool,

    poll_count: usize,
    poll_complete_after: usize,
    poll_failures: Vec<Value>,
    poll_version_conflicts: u64,
    new_count_override: Option<u64>,
    poll_started: Option<Arc<Notify>>,
    poll_delay_ms: u64,

    swap_calls: usize,
    swap_status: u16,
    swap_applies_despite_error: bool,
    swap_delay_ms: u64,
    swap_started: Option<Arc<Notify>>,
    fail_stats_after_swap: bool,
    swapped: bool,

    add_alias_status: u16,
    add_alias_timeout_ms: u64,
    add_alias_applies_despite_error: bool,
    resolve_alias_fails_after_add: bool,
    add_alias_called: bool,

    bulk_security_403_http: bool,
    bulk_security_403_item: bool,
    bulk_calls: usize,
    unlock_ack_override: Option<Value>,
    unlock_unack_remaining: usize,
    swap_unack: bool,
    add_alias_unack: bool,
    pending_tasks_missing_array: bool,
    start_reindex_empty_task: bool,
    stats_missing_max_seq_no: bool,
}

impl RebuildMockState {
    fn seeded(shards: u32) -> Self {
        let mut aliases = HashMap::new();
        aliases.insert("papers".to_string(), vec!["papers-old".to_string()]);
        let mut indices = HashMap::new();
        indices.insert("papers-old".to_string(), 5);
        let mut seq_nos = BTreeMap::new();
        for s in 0..shards {
            seq_nos.insert(s, if s == 0 { 4 } else { -1 });
        }
        Self {
            aliases,
            indices,
            shards,
            replicas: 0,
            seq_nos,
            refresh_interval: "1s".to_string(),
            poll_complete_after: 1,
            swap_status: 200,
            add_alias_status: 200,
            ..Default::default()
        }
    }
}

async fn spawn_rebuild_mock(
    state: Arc<Mutex<RebuildMockState>>,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let app = Router::new()
        .route("/_alias/{alias}", get(handle_get_alias))
        .route("/_aliases", post(handle_post_aliases))
        .route("/_cluster/pending_tasks", get(handle_pending_tasks))
        .route("/_reindex", post(handle_start_reindex))
        .route("/_tasks", get(handle_list_tasks))
        .route("/_tasks/{id}", get(handle_get_task))
        .route("/_tasks/{id}/_cancel", post(handle_cancel_task))
        .route("/{index}", head(handle_head_index).put(handle_put_index))
        .route("/{index}/_block/write", put(handle_block_write))
        .route("/{index}/_settings", get(handle_get_settings).put(handle_put_settings))
        .route("/{index}/_refresh", post(handle_refresh))
        .route("/{index}/_count", get(handle_count))
        .route("/{index}/_stats", get(handle_stats))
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
    State(state): State<Arc<Mutex<RebuildMockState>>>,
    Path(alias): Path<String>,
) -> impl IntoResponse {
    let s = state.lock().await;
    if s.resolve_alias_fails_after_add && s.add_alias_called {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": "alias_lookup_failed" })),
        )
            .into_response();
    }
    match s.aliases.get(&alias) {
        Some(indices) if !indices.is_empty() => {
            let mut body = serde_json::Map::new();
            for idx in indices {
                body.insert(idx.clone(), json!({ "aliases": { alias.clone(): {} } }));
            }
            (StatusCode::OK, Json(Value::Object(body))).into_response()
        }
        _ => (StatusCode::NOT_FOUND, Json(json!({ "error": "not_found" }))).into_response(),
    }
}

async fn handle_post_aliases(
    State(state): State<Arc<Mutex<RebuildMockState>>>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let actions = body["actions"].as_array().cloned().unwrap_or_default();
    let is_swap = actions.iter().any(|a| a.get("remove").is_some());

    if is_swap {
        let (status, swap_unack, applies_anyway, delay_ms, notify) = {
            let mut s = state.lock().await;
            s.swap_calls += 1;
            let status = s.swap_status;
            let swap_unack = s.swap_unack;
            let applies_anyway = s.swap_applies_despite_error;
            if !swap_unack && (status == 200 || applies_anyway) {
                for act in &actions {
                    if let Some(rm) = act.get("remove") {
                        let a = rm["alias"].as_str().unwrap();
                        let idx = rm["index"].as_str().unwrap();
                        if let Some(list) = s.aliases.get_mut(a) {
                            list.retain(|x| x != idx);
                        }
                    }
                    if let Some(add) = act.get("add") {
                        let a = add["alias"].as_str().unwrap();
                        let idx = add["index"].as_str().unwrap().to_string();
                        s.aliases.entry(a.to_string()).or_default().push(idx);
                    }
                }
                if let Some(after) = s.seq_nos_after_swap.clone() {
                    s.seq_nos = after;
                }
                s.swapped = true;
            }
            (status, swap_unack, applies_anyway, s.swap_delay_ms, s.swap_started.clone())
        };
        if let Some(n) = notify {
            n.notify_one();
        }
        if delay_ms > 0 {
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        }
        let _ = applies_anyway;
        if swap_unack {
            return (StatusCode::OK, Json(json!({ "acknowledged": false }))).into_response();
        }
        return match status {
            200 => (StatusCode::OK, Json(json!({ "acknowledged": true }))).into_response(),
            code => (
                StatusCode::from_u16(code).unwrap(),
                Json(json!({ "error": "simulated_swap_error" })),
            )
                .into_response(),
        };
    }

    // add_alias path (init)
    let (status, add_alias_unack, timeout_ms, applies_anyway) = {
        let mut s = state.lock().await;
        s.add_alias_called = true;
        if !s.add_alias_unack && (s.add_alias_status == 200 || s.add_alias_applies_despite_error) {
            for act in &actions {
                if let Some(add) = act.get("add") {
                    let a = add["alias"].as_str().unwrap();
                    let idx = add["index"].as_str().unwrap().to_string();
                    s.aliases.entry(a.to_string()).or_default().push(idx);
                }
            }
        }
        (
            s.add_alias_status,
            s.add_alias_unack,
            s.add_alias_timeout_ms,
            s.add_alias_applies_despite_error,
        )
    };
    let _ = applies_anyway;
    if timeout_ms > 0 {
        tokio::time::sleep(Duration::from_millis(timeout_ms)).await;
    }
    if add_alias_unack {
        return (StatusCode::OK, Json(json!({ "acknowledged": false }))).into_response();
    }
    if status == 200 {
        (StatusCode::OK, Json(json!({ "acknowledged": true }))).into_response()
    } else if status == 500 {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({
                "error": {
                    "type": "illegal_state_exception",
                    "reason": "alias [papers] has more than one write index [a,b]"
                }
            })),
        )
            .into_response()
    } else {
        (
            StatusCode::from_u16(status).unwrap(),
            Json(json!({ "error": "simulated_add_alias_error" })),
        )
            .into_response()
    }
}

async fn handle_head_index(
    State(state): State<Arc<Mutex<RebuildMockState>>>,
    Path(index): Path<String>,
) -> StatusCode {
    if state.lock().await.indices.contains_key(&index) {
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    }
}

async fn handle_put_index(
    State(state): State<Arc<Mutex<RebuildMockState>>>,
    Path(index): Path<String>,
) -> impl IntoResponse {
    let (fail, delay_ms) = {
        let mut s = state.lock().await;
        if s.fail_create_index {
            (true, 0)
        } else {
            s.indices.insert(index, 0);
            (false, s.create_index_delay_ms)
        }
    };
    if fail {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": "create_index_failed" })),
        )
            .into_response();
    }
    if delay_ms > 0 {
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
    }
    (StatusCode::OK, Json(json!({ "acknowledged": true }))).into_response()
}

async fn handle_block_write(
    State(state): State<Arc<Mutex<RebuildMockState>>>,
    Path(_index): Path<String>,
) -> impl IntoResponse {
    let (delay_ms, shards_ack_false) = {
        let mut s = state.lock().await;
        s.block_calls += 1;
        s.write_blocked = true;
        (s.block_delay_ms, s.block_shards_ack_false)
    };
    if delay_ms > 0 {
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
    }
    Json(json!({
        "acknowledged": true,
        "shards_acknowledged": !shards_ack_false
    }))
}

async fn handle_get_settings(
    State(state): State<Arc<Mutex<RebuildMockState>>>,
    Path(index): Path<String>,
) -> impl IntoResponse {
    let s = state.lock().await;
    Json(json!({
        index: {
            "settings": {
                "index": {
                    "number_of_shards": s.shards.to_string(),
                    "number_of_replicas": s.replicas.to_string(),
                    "refresh_interval": s.refresh_interval,
                    "blocks": {
                        "write": s.write_blocked.to_string(),
                        "read_only": s.read_only.to_string(),
                        "read_only_allow_delete": s.read_only_allow_delete.to_string()
                    }
                }
            }
        }
    }))
}

async fn handle_put_settings(
    State(state): State<Arc<Mutex<RebuildMockState>>>,
    Path(_index): Path<String>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let mut s = state.lock().await;
    if let Some(override_body) = s.unlock_ack_override.clone() {
        return Json(override_body);
    }
    if let Some(iv) = body["index"]["refresh_interval"].as_str() {
        s.refresh_interval = iv.to_string();
    }
    if let Some(w) = body["index"]["blocks"]["write"].as_bool() {
        if !w {
            s.unlock_calls += 1;
            if s.unlock_unack_remaining > 0 {
                s.unlock_unack_remaining -= 1;
                return Json(json!({ "acknowledged": false }));
            }
            s.write_blocked = false;
        }
    }
    Json(json!({ "acknowledged": true }))
}

async fn handle_refresh() -> impl IntoResponse {
    Json(json!({ "_shards": { "total": 1, "successful": 1, "failed": 0 } }))
}

async fn handle_count(
    State(state): State<Arc<Mutex<RebuildMockState>>>,
    Path(index): Path<String>,
) -> impl IntoResponse {
    let s = state.lock().await;
    let count = if index != "papers-old" {
        s.new_count_override.unwrap_or_else(|| s.indices.get(&index).copied().unwrap_or(0))
    } else {
        s.indices.get(&index).copied().unwrap_or(0)
    };
    Json(json!({ "count": count, "_shards": { "total": 1, "successful": 1, "failed": 0 } }))
}

async fn handle_stats(
    State(state): State<Arc<Mutex<RebuildMockState>>>,
    Path(index): Path<String>,
    Query(_q): Query<HashMap<String, String>>,
) -> impl IntoResponse {
    let s = state.lock().await;
    if s.fail_stats_after_swap && s.swapped {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": "stats_failed_after_swap" })),
        )
            .into_response();
    }
    let mut shards = serde_json::Map::new();
    for (&shard_id, &max_seq_no) in &s.seq_nos {
        let entry = if s.stats_missing_max_seq_no {
            json!([{ "routing": { "primary": true } }])
        } else {
            json!([{ "routing": { "primary": true }, "seq_no": { "max_seq_no": max_seq_no } }])
        };
        shards.insert(shard_id.to_string(), entry);
    }
    (
        StatusCode::OK,
        Json(json!({ "indices": { index: { "shards": Value::Object(shards) } } })),
    )
        .into_response()
}

async fn handle_start_reindex(
    State(state): State<Arc<Mutex<RebuildMockState>>>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let mut s = state.lock().await;
    let src = body["source"]["index"].as_str().unwrap_or("").to_string();
    let dest = body["dest"]["index"].as_str().unwrap_or("").to_string();
    if s.start_reindex_fails {
        s.active_reindex_tasks
            .push(("node1:777".into(), format!("reindex from [{src}] to [{dest}]")));
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": "reindex_start_failed" })),
        )
            .into_response();
    }
    if s.start_reindex_empty_task {
        return (StatusCode::OK, Json(json!({ "task": "   " }))).into_response();
    }
    let count = s.indices.get(&src).copied().unwrap_or(0);
    s.indices.insert(dest, count);
    (StatusCode::OK, Json(json!({ "task": "node1:100" }))).into_response()
}

async fn handle_list_tasks(
    State(state): State<Arc<Mutex<RebuildMockState>>>,
) -> impl IntoResponse {
    let s = state.lock().await;
    if s.tasks_endpoint_500 {
        return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": "boom" }))).into_response();
    }
    if s.tasks_node_failures {
        return (
            StatusCode::OK,
            Json(json!({ "nodes": {}, "node_failures": [{ "type": "failed_node_exception" }] })),
        )
            .into_response();
    }
    if s.tasks_task_failures {
        return (
            StatusCode::OK,
            Json(json!({ "nodes": {}, "task_failures": [{ "type": "task_failure" }] })),
        )
            .into_response();
    }
    if s.active_reindex_tasks.is_empty() {
        return (StatusCode::OK, Json(json!({ "nodes": {} }))).into_response();
    }
    let mut tasks = serde_json::Map::new();
    for (id, desc) in &s.active_reindex_tasks {
        tasks.insert(id.clone(), json!({ "description": desc }));
    }
    (
        StatusCode::OK,
        Json(json!({ "nodes": { "node1": { "tasks": Value::Object(tasks) } } })),
    )
        .into_response()
}

async fn handle_get_task(
    State(state): State<Arc<Mutex<RebuildMockState>>>,
    Path(_id): Path<String>,
) -> impl IntoResponse {
    let (notify, delay_ms, completed, failures, conflicts) = {
        let mut s = state.lock().await;
        s.poll_count += 1;
        let completed = s.poll_count >= s.poll_complete_after;
        if completed {
            if let Some(after) = s.seq_nos_after_poll.clone() {
                s.seq_nos = after;
            }
        }
        (
            s.poll_started.clone(),
            s.poll_delay_ms,
            completed,
            s.poll_failures.clone(),
            s.poll_version_conflicts,
        )
    };
    if let Some(n) = notify {
        n.notify_one();
    }
    if delay_ms > 0 {
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
    }
    Json(json!({
        "completed": completed,
        "response": {
            "created": 5,
            "version_conflicts": conflicts,
            "failures": failures
        }
    }))
}

async fn handle_cancel_task(
    State(state): State<Arc<Mutex<RebuildMockState>>>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    let mut s = state.lock().await;
    s.cancel_calls.push(id);
    if s.cancel_returns_500 {
        return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": "cancel_failed" }))).into_response();
    }
    (StatusCode::OK, Json(json!({ "node_failures": [] }))).into_response()
}

async fn handle_pending_tasks(
    State(state): State<Arc<Mutex<RebuildMockState>>>,
) -> impl IntoResponse {
    let s = state.lock().await;
    if s.pending_tasks_500 {
        return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": "boom" }))).into_response();
    }
    if s.pending_tasks_missing_array {
        return (StatusCode::OK, Json(json!({}))).into_response();
    }
    let tasks = if s.pending_alias_task {
        json!([{ "source": "index-aliases" }])
    } else {
        json!([])
    };
    (StatusCode::OK, Json(json!({ "tasks": tasks }))).into_response()
}

async fn handle_bulk(
    State(state): State<Arc<Mutex<RebuildMockState>>>,
    Path(target): Path<String>,
) -> impl IntoResponse {
    let mut s = state.lock().await;
    s.bulk_calls += 1;
    if s.bulk_security_403_http {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "error": { "type": "security_exception", "reason": "no permissions" } })),
        )
            .into_response();
    }
    if s.bulk_security_403_item {
        return (
            StatusCode::OK,
            Json(json!({
                "errors": true,
                "items": [{
                    "index": {
                        "_id": "0704.0001",
                        "status": 403,
                        "error": { "type": "security_exception", "reason": "no permissions" }
                    }
                }]
            })),
        )
            .into_response();
    }
    *s.indices.entry(target).or_insert(0) += 1;
    (
        StatusCode::OK,
        Json(json!({
            "errors": false,
            "items": [{ "index": { "_id": "0704.0001", "status": 201, "result": "created" } }]
        })),
    )
        .into_response()
}

fn make_client(addr: SocketAddr, timeout_ms: u64) -> opensearch_pipeline::client::OpenSearchClient {
    common::make_client(addr, Some(timeout_ms))
}

fn write_one_paper() -> TempFile {
    TempFile::from_lines("pr42_one", "jsonl", fixture_paper_lines(1, ["hep-ph"]))
}

#[tokio::test]
async fn rebuild_refuses_already_locked_and_unlocks_on_step_failures() {
    let alias = IndexName::try_new("papers").unwrap();

    // 1. Already locked -> refused immediately
    let s1 = Arc::new(Mutex::new(RebuildMockState::seeded(1)));
    s1.lock().await.write_blocked = true;
    let (addr, h) = spawn_rebuild_mock(s1).await;
    let (_tx, rx) = watch::channel(false);
    let err = rebuild_alias_with_poll(&make_client(addr, 5000), &alias, rx, Duration::from_millis(10))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("unlock"));
    h.abort();

    // 2. Create index failure -> alias unchanged, no block called
    let s2 = Arc::new(Mutex::new(RebuildMockState::seeded(1)));
    s2.lock().await.fail_create_index = true;
    let (addr, h) = spawn_rebuild_mock(s2.clone()).await;
    let (_tx, rx) = watch::channel(false);
    assert!(rebuild_alias_with_poll(&make_client(addr, 5000), &alias, rx, Duration::from_millis(10))
        .await
        .is_err());
    assert_eq!(s2.lock().await.block_calls, 0);
    h.abort();

    // 3. shards_acknowledged=false -> unlocks old
    let s3 = Arc::new(Mutex::new(RebuildMockState::seeded(1)));
    s3.lock().await.block_shards_ack_false = true;
    let (addr, h) = spawn_rebuild_mock(s3.clone()).await;
    let (_tx, rx) = watch::channel(false);
    assert!(rebuild_alias_with_poll(&make_client(addr, 5000), &alias, rx, Duration::from_millis(10))
        .await
        .is_err());
    assert!(!s3.lock().await.write_blocked);
    h.abort();

    // 4. _block/write timeout -> still unlocks old
    let s4 = Arc::new(Mutex::new(RebuildMockState::seeded(1)));
    s4.lock().await.block_delay_ms = 300;
    let (addr, h) = spawn_rebuild_mock(s4.clone()).await;
    let (_tx, rx) = watch::channel(false);
    assert!(rebuild_alias_with_poll(&make_client(addr, 100), &alias, rx, Duration::from_millis(10))
        .await
        .is_err());
    assert!(!s4.lock().await.write_blocked);
    h.abort();

    // 5. _reindex failure + version conflict -> unlocks old
    let s5 = Arc::new(Mutex::new(RebuildMockState::seeded(1)));
    s5.lock().await.poll_version_conflicts = 1;
    let (addr, h) = spawn_rebuild_mock(s5.clone()).await;
    let (_tx, rx) = watch::channel(false);
    assert!(rebuild_alias_with_poll(&make_client(addr, 5000), &alias, rx, Duration::from_millis(10))
        .await
        .is_err());
    assert!(!s5.lock().await.write_blocked);
    assert_eq!(s5.lock().await.aliases["papers"], vec!["papers-old"]);
    h.abort();

    // 6. doc count mismatch -> unlocks old
    let s6 = Arc::new(Mutex::new(RebuildMockState::seeded(1)));
    s6.lock().await.new_count_override = Some(999);
    let (addr, h) = spawn_rebuild_mock(s6.clone()).await;
    let (_tx, rx) = watch::channel(false);
    assert!(rebuild_alias_with_poll(&make_client(addr, 5000), &alias, rx, Duration::from_millis(10))
        .await
        .is_err());
    assert!(!s6.lock().await.write_blocked);
    assert_eq!(s6.lock().await.aliases["papers"], vec!["papers-old"]);
    h.abort();

    // 7. 3-shard index: 1 empty (-1) shard seq_no changed -> aborts & unlocks old
    let s7 = Arc::new(Mutex::new(RebuildMockState::seeded(3)));
    let mut changed = s7.lock().await.seq_nos.clone();
    changed.insert(2, 0);
    s7.lock().await.seq_nos_after_poll = Some(changed);
    let (addr, h) = spawn_rebuild_mock(s7.clone()).await;
    let (_tx, rx) = watch::channel(false);
    assert!(rebuild_alias_with_poll(&make_client(addr, 5000), &alias, rx, Duration::from_millis(10))
        .await
        .is_err());
    assert!(!s7.lock().await.write_blocked);
    assert_eq!(s7.lock().await.aliases["papers"], vec!["papers-old"]);
    h.abort();
}

#[tokio::test]
async fn rebuild_handles_swap_outcomes_post_swap_seqno_and_cancel_failure() {
    let alias = IndexName::try_new("papers").unwrap();

    // Branch A: 503 swap, alias switched to new -> SUCCESS, old left LOCKED, sent ONCE
    let s1 = Arc::new(Mutex::new(RebuildMockState::seeded(3)));
    {
        let mut s = s1.lock().await;
        s.swap_status = 503;
        s.swap_applies_despite_error = true;
    }
    let (addr, h) = spawn_rebuild_mock(s1.clone()).await;
    let (_tx, rx) = watch::channel(false);
    let ok = rebuild_alias_with_poll(&make_client(addr, 5000), &alias, rx, Duration::from_millis(10))
        .await
        .unwrap();
    assert_eq!(s1.lock().await.swap_calls, 1);
    assert!(s1.lock().await.write_blocked, "old index must remain locked on success");
    assert_eq!(s1.lock().await.aliases["papers"], vec![ok.new_index]);
    h.abort();

    // Branch B: 503 swap, alias still on old -> ERROR and old stays LOCKED
    let s2 = Arc::new(Mutex::new(RebuildMockState::seeded(1)));
    s2.lock().await.swap_status = 503;
    let (addr, h) = spawn_rebuild_mock(s2.clone()).await;
    let (_tx, rx) = watch::channel(false);
    let err = rebuild_alias_with_poll(&make_client(addr, 5000), &alias, rx, Duration::from_millis(10))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("unlock"));
    assert_eq!(s2.lock().await.swap_calls, 1);
    assert!(s2.lock().await.write_blocked, "503 uncertain outcome must keep old locked");
    h.abort();

    // Branch C: 400 swap, alias still on old -> ERROR and old UNLOCKED
    let s3 = Arc::new(Mutex::new(RebuildMockState::seeded(1)));
    s3.lock().await.swap_status = 400;
    let (addr, h) = spawn_rebuild_mock(s3.clone()).await;
    let (_tx, rx) = watch::channel(false);
    assert!(rebuild_alias_with_poll(&make_client(addr, 5000), &alias, rx, Duration::from_millis(10))
        .await
        .is_err());
    assert_eq!(s3.lock().await.swap_calls, 1);
    assert!(!s3.lock().await.write_blocked, "definitive 4xx must unlock old");
    h.abort();

    // Post-swap old seq_no changed -> CRITICAL error
    let s4 = Arc::new(Mutex::new(RebuildMockState::seeded(1)));
    let mut after = BTreeMap::new();
    after.insert(0, 99);
    s4.lock().await.seq_nos_after_swap = Some(after);
    let (addr, h) = spawn_rebuild_mock(s4.clone()).await;
    let (_tx, rx) = watch::channel(false);
    let crit = rebuild_alias_with_poll(&make_client(addr, 5000), &alias, rx, Duration::from_millis(10))
        .await
        .unwrap_err();
    assert!(crit.to_string().contains("CRITICAL"));
    assert!(s4.lock().await.write_blocked);
    h.abort();

    // _cancel failure (500) still unlocks old
    let s5 = Arc::new(Mutex::new(RebuildMockState::seeded(1)));
    {
        let mut s = s5.lock().await;
        s.poll_complete_after = 50;
        s.poll_delay_ms = 50;
        s.cancel_returns_500 = true;
    }
    let (addr, h) = spawn_rebuild_mock(s5.clone()).await;
    let (tx, rx) = watch::channel(false);
    let notify = Arc::new(Notify::new());
    s5.lock().await.poll_started = Some(notify.clone());
    let task_tx = tx.clone();
    tokio::spawn(async move {
        notify.notified().await;
        let _ = task_tx.send(true);
    });
    let cancelled = rebuild_alias_with_poll(&make_client(addr, 5000), &alias, rx, Duration::from_millis(10))
        .await
        .unwrap_err();
    assert!(matches!(cancelled, PipelineError::Cancelled(_)));
    assert!(!s5.lock().await.cancel_calls.is_empty());
    assert!(!s5.lock().await.write_blocked);
    h.abort();

    // start_reindex failure looks up active task, cancels matching, unlocks old
    let s6 = Arc::new(Mutex::new(RebuildMockState::seeded(1)));
    s6.lock().await.start_reindex_fails = true;
    let (addr, h) = spawn_rebuild_mock(s6.clone()).await;
    let (_tx, rx) = watch::channel(false);
    assert!(rebuild_alias_with_poll(&make_client(addr, 5000), &alias, rx, Duration::from_millis(10))
        .await
        .is_err());
    assert_eq!(s6.lock().await.cancel_calls, vec!["node1:777"]);
    assert!(!s6.lock().await.write_blocked);
    h.abort();
}

#[tokio::test]
async fn rebuild_drop_unlocks_before_swap_and_keeps_locked_during_swap() {
    let alias = IndexName::try_new("papers").unwrap();

    // Drop during polling (steps 3..7) -> guard unlocks old in background
    let s1 = Arc::new(Mutex::new(RebuildMockState::seeded(1)));
    let poll_notify = Arc::new(Notify::new());
    {
        let mut s = s1.lock().await;
        s.poll_complete_after = 10;
        s.poll_delay_ms = 200;
        s.poll_started = Some(poll_notify.clone());
    }
    let (addr, h) = spawn_rebuild_mock(s1.clone()).await;
    let client = make_client(addr, 5000);
    let (_tx, rx) = watch::channel(false);
    tokio::select! {
        res = rebuild_alias_with_poll(&client, &alias, rx, Duration::from_millis(10)) => {
            panic!("expected drop during poll, got {res:?}");
        }
        () = poll_notify.notified() => {}
    }
    for _ in 0..40 {
        if !s1.lock().await.write_blocked {
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert!(!s1.lock().await.write_blocked, "drop before swap must unlock old");
    h.abort();

    // Drop during swap (step 8+) -> guard disarmed, old stays LOCKED
    let s2 = Arc::new(Mutex::new(RebuildMockState::seeded(1)));
    let swap_notify = Arc::new(Notify::new());
    {
        let mut s = s2.lock().await;
        s.swap_delay_ms = 200;
        s.swap_started = Some(swap_notify.clone());
    }
    let (addr, h) = spawn_rebuild_mock(s2.clone()).await;
    let client = make_client(addr, 5000);
    let (_tx, rx) = watch::channel(false);
    tokio::select! {
        res = rebuild_alias_with_poll(&client, &alias, rx, Duration::from_millis(10)) => {
            panic!("expected drop during swap, got {res:?}");
        }
        () = swap_notify.notified() => {}
    }
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(s2.lock().await.write_blocked, "drop after disarming for swap must NOT unlock old");
    h.abort();
}

#[tokio::test]
async fn unlock_guards_reindex_pending_aliases_and_query_errors() {
    let alias = IndexName::try_new("papers").unwrap();
    let s = Arc::new(Mutex::new(RebuildMockState::seeded(1)));
    s.lock().await.write_blocked = true;
    let (addr, h) = spawn_rebuild_mock(s.clone()).await;
    let client = make_client(addr, 5000);

    // Active _reindex -> refused
    s.lock()
        .await
        .active_reindex_tasks
        .push(("n1:1".into(), "reindex".into()));
    assert!(unlock_alias_write(&client, &alias).await.is_err());
    assert!(s.lock().await.write_blocked);

    // Pending index-aliases -> refused
    {
        let mut st = s.lock().await;
        st.active_reindex_tasks.clear();
        st.pending_alias_task = true;
    }
    assert!(unlock_alias_write(&client, &alias).await.is_err());
    assert!(s.lock().await.write_blocked);

    // Either check failing (500) -> refused
    {
        let mut st = s.lock().await;
        st.pending_alias_task = false;
        st.tasks_endpoint_500 = true;
    }
    assert!(unlock_alias_write(&client, &alias).await.is_err());
    {
        let mut st = s.lock().await;
        st.tasks_endpoint_500 = false;
        st.pending_tasks_500 = true;
    }
    assert!(unlock_alias_write(&client, &alias).await.is_err());

    // Clear -> unlocks via CLI
    s.lock().await.pending_tasks_500 = false;
    let os_cfg = OpenSearchConfig::new_insecure_http(format!("http://{addr}")).unwrap();
    let out = run_from_args(["bin", "unlock", "--alias", "papers"], os_cfg.clone())
        .await
        .unwrap();
    assert!(out.contains("\"unlocked\": true"));
    assert!(!s.lock().await.write_blocked);
    assert!(CliCommand::parse(["bin", "rebuild", "--alias", "papers"]).is_ok());
    assert!(CliCommand::parse(["bin", "rebuild", "--bad"]).is_err());
    assert!(CliCommand::parse(["bin", "unlock", "--bad"]).is_err());

    h.abort();
}

#[tokio::test]
async fn commit1_security_403_init_guards_and_status_readonly_blocks() {
    let alias = IndexName::try_new("papers").unwrap();
    let jsonl = write_one_paper();

    // security_exception 403 (HTTP & item) must NOT become WriteBlocked and must NOT retry
    let s = Arc::new(Mutex::new(RebuildMockState::seeded(1)));
    s.lock().await.bulk_security_403_http = true;
    let (addr, h) = spawn_rebuild_mock(s.clone()).await;
    let client = make_client(addr, 5000);
    let (_tx, rx) = watch::channel(false);
    let err_http = upsert_jsonl_to_alias(
        &client,
        &alias,
        &jsonl,
        &BulkIngestConfig {
            max_retries: 3,
            initial_backoff_ms: 5,
            ..Default::default()
        },
        rx,
    )
    .await
    .unwrap_err();
    assert!(matches!(err_http, PipelineError::UpstreamStatus { status: 403, .. }));
    assert_eq!(s.lock().await.bulk_calls, 1);

    {
        let mut st = s.lock().await;
        st.bulk_security_403_http = false;
        st.bulk_security_403_item = true;
        st.bulk_calls = 0;
    }
    let (_tx, rx) = watch::channel(false);
    let err_item = upsert_jsonl_to_alias(
        &client,
        &alias,
        &jsonl,
        &BulkIngestConfig {
            max_retries: 3,
            initial_backoff_ms: 5,
            ..Default::default()
        },
        rx,
    )
    .await
    .unwrap_err();
    assert!(matches!(err_item, PipelineError::BulkPartialFailure { first_status: 403, .. }));
    assert_eq!(s.lock().await.bulk_calls, 1);

    // status includes read_only and read_only_allow_delete blocks
    {
        let mut st = s.lock().await;
        st.read_only = true;
        st.read_only_allow_delete = true;
    }
    let st_info = alias_status(&client, &alias).await.unwrap();
    assert!(st_info.write_blocked);
    assert!(st_info.write_blocks.contains(&"read_only".to_string()));
    assert!(st_info.write_blocks.contains(&"read_only_allow_delete".to_string()));
    h.abort();

    // init refuses concrete index sharing alias name before loading
    let s2 = Arc::new(Mutex::new(RebuildMockState::default()));
    s2.lock().await.indices.insert("papers".into(), 0);
    let (addr, h) = spawn_rebuild_mock(s2).await;
    let (_tx, rx) = watch::channel(false);
    let err_concrete = init_alias_from_file(
        &make_client(addr, 5000),
        &alias,
        &jsonl,
        1,
        0,
        &BulkIngestConfig::default(),
        rx,
    )
    .await
    .unwrap_err();
    assert!(err_concrete.to_string().contains("concrete index"));
    h.abort();

    // init refuses missing file BEFORE creating new index
    let s3 = Arc::new(Mutex::new(RebuildMockState::default()));
    let (addr, h) = spawn_rebuild_mock(s3.clone()).await;
    let (_tx, rx) = watch::channel(false);
    let err_io = init_alias_from_file(
        &make_client(addr, 5000),
        &alias,
        "/nonexistent/missing_init.jsonl",
        1,
        0,
        &BulkIngestConfig::default(),
        rx,
    )
    .await
    .unwrap_err();
    assert!(matches!(err_io, PipelineError::Io(_)));
    assert!(s3.lock().await.indices.is_empty(), "missing file must not leave an empty index");
    h.abort();

    // init concurrent write_index conflict (500 illegal_state_exception)
    let s4 = Arc::new(Mutex::new(RebuildMockState::default()));
    s4.lock().await.add_alias_status = 500;
    let (addr, h) = spawn_rebuild_mock(s4).await;
    let (_tx, rx) = watch::channel(false);
    let err_race = init_alias_from_file(
        &make_client(addr, 5000),
        &alias,
        &jsonl,
        1,
        0,
        &BulkIngestConfig::default(),
        rx,
    )
    .await
    .unwrap_err();
    assert!(err_race.to_string().contains("다른 init이 먼저 끝남"));
    h.abort();

    // init add_alias timeout that actually succeeded -> returns Ok
    let s5 = Arc::new(Mutex::new(RebuildMockState::default()));
    {
        let mut st = s5.lock().await;
        st.add_alias_timeout_ms = 300;
        st.add_alias_applies_despite_error = true;
    }
    let (addr, h) = spawn_rebuild_mock(s5).await;
    let (_tx, rx) = watch::channel(false);
    let ok_recovered = init_alias_from_file(
        &make_client(addr, 100),
        &alias,
        &jsonl,
        1,
        0,
        &BulkIngestConfig::default(),
        rx,
    )
    .await
    .unwrap();
    assert_eq!(ok_recovered.alias, "papers");
    h.abort();

    // init add_alias uncertain and re-check fails -> advises status (NOT DELETE)
    let s6 = Arc::new(Mutex::new(RebuildMockState::default()));
    {
        let mut st = s6.lock().await;
        st.add_alias_status = 503;
        st.resolve_alias_fails_after_add = true;
    }
    let (addr, h) = spawn_rebuild_mock(s6).await;
    let (_tx, rx) = watch::channel(false);
    let err_uncertain = init_alias_from_file(
        &make_client(addr, 5000),
        &alias,
        &jsonl,
        1,
        0,
        &BulkIngestConfig::default(),
        rx,
    )
    .await
    .unwrap_err();
    let msg = err_uncertain.to_string();
    assert!(msg.contains("status"));
    assert!(!msg.contains("DELETE"));
    h.abort();
}

#[tokio::test]
async fn create_index_timeout_uncertain_empty_alias_and_post_swap_stats_failure_messages() {
    let alias = IndexName::try_new("papers").unwrap();
    let jsonl = write_one_paper();

    // 1a. init create_scientific_index timeout -> names new index & warns it may have been created
    let s_init = Arc::new(Mutex::new(RebuildMockState::default()));
    s_init.lock().await.create_index_delay_ms = 300;
    let (addr, h) = spawn_rebuild_mock(s_init).await;
    let (_tx, rx) = watch::channel(false);
    let err_init_create = init_alias_from_file(
        &make_client(addr, 100),
        &alias,
        &jsonl,
        1,
        0,
        &BulkIngestConfig::default(),
        rx,
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(err_init_create.contains("papers-"), "{err_init_create}");
    assert!(err_init_create.contains("생성됐을 수 있음"), "{err_init_create}");
    h.abort();

    // 1b. rebuild create_scientific_index_with_refresh timeout -> names new index & warns it may have been created
    let s_rb = Arc::new(Mutex::new(RebuildMockState::seeded(1)));
    s_rb.lock().await.create_index_delay_ms = 300;
    let (addr, h) = spawn_rebuild_mock(s_rb).await;
    let (_tx, rx) = watch::channel(false);
    let err_rb_create = rebuild_alias_with_poll(
        &make_client(addr, 100),
        &alias,
        rx,
        Duration::from_millis(10),
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(err_rb_create.contains("papers-"), "{err_rb_create}");
    assert!(err_rb_create.contains("생성됐을 수 있음"), "{err_rb_create}");
    h.abort();

    // 2. init add_alias uncertain (503) and re-check returns empty -> no DELETE, advise status later
    let s_empty = Arc::new(Mutex::new(RebuildMockState::default()));
    s_empty.lock().await.add_alias_status = 503;
    let (addr, h) = spawn_rebuild_mock(s_empty).await;
    let (_tx, rx) = watch::channel(false);
    let err_empty = init_alias_from_file(
        &make_client(addr, 5000),
        &alias,
        &jsonl,
        1,
        0,
        &BulkIngestConfig::default(),
        rx,
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(err_empty.contains("잠시 뒤 status로 확인"), "{err_empty}");
    assert!(!err_empty.contains("DELETE"), "{err_empty}");
    h.abort();

    // 3. rebuild swap succeeds, then final _stats fails -> states swap succeeded, names both indices, advises check before deleting old
    let s_post = Arc::new(Mutex::new(RebuildMockState::seeded(1)));
    s_post.lock().await.fail_stats_after_swap = true;
    let (addr, h) = spawn_rebuild_mock(s_post).await;
    let (_tx, rx) = watch::channel(false);
    let err_post = rebuild_alias_with_poll(
        &make_client(addr, 5000),
        &alias,
        rx,
        Duration::from_millis(10),
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(
        err_post.contains("alias는 새 색인으로 교체됨, 마지막 확인만 실패"),
        "{err_post}"
    );
    assert!(err_post.contains("papers-old"), "{err_post}");
    assert!(err_post.contains("new='papers-"), "{err_post}");
    assert!(err_post.contains("옛 색인을 지우기 전에 확인"), "{err_post}");
    h.abort();
}

#[tokio::test]
async fn cancel_during_final_task_poll_aborts_before_swap_and_unlock_rejects_task_failures() {
    let alias = IndexName::try_new("papers").unwrap();

    // 1. Cancellation received during the final (completed=true) task poll -> no swap, alias unchanged, old unlocked
    let s1 = Arc::new(Mutex::new(RebuildMockState::seeded(1)));
    let poll_notify = Arc::new(Notify::new());
    {
        let mut s = s1.lock().await;
        s.poll_complete_after = 1;
        s.poll_delay_ms = 120;
        s.poll_started = Some(poll_notify.clone());
    }
    let (addr, h) = spawn_rebuild_mock(s1.clone()).await;
    let (tx, rx) = watch::channel(false);
    tokio::spawn(async move {
        poll_notify.notified().await;
        let _ = tx.send(true);
    });
    let err = rebuild_alias_with_poll(
        &make_client(addr, 5000),
        &alias,
        rx,
        Duration::from_millis(10),
    )
    .await
    .unwrap_err();
    assert!(matches!(err, PipelineError::Cancelled(_)), "got {err:?}");
    {
        let st = s1.lock().await;
        assert_eq!(st.swap_calls, 0, "swap must not be sent after cancel");
        assert_eq!(st.aliases["papers"], vec!["papers-old"]);
        assert!(!st.write_blocked, "old index must be unlocked");
    }
    h.abort();

    // 2. HTTP 200 _tasks with node_failures / task_failures -> unlock refused and lock kept
    for is_node_failure in [true, false] {
        let s2 = Arc::new(Mutex::new(RebuildMockState::seeded(1)));
        {
            let mut st = s2.lock().await;
            st.write_blocked = true;
            if is_node_failure {
                st.tasks_node_failures = true;
            } else {
                st.tasks_task_failures = true;
            }
        }
        let (addr, h) = spawn_rebuild_mock(s2.clone()).await;
        let res = unlock_alias_write(&make_client(addr, 5000), &alias).await;
        assert!(res.is_err(), "expected unlock error (node_failure={is_node_failure})");
        assert!(
            s2.lock().await.write_blocked,
            "lock must remain intact (node_failure={is_node_failure})"
        );
        h.abort();
    }
}

#[tokio::test]
async fn unlock_index_write_and_rebuild_cleanup_reject_and_retry_unacknowledged() {
    let alias = IndexName::try_new("papers").unwrap();
    let old_idx = IndexName::try_new("papers-old").unwrap();

    // Direct unlock_index_write rejects acknowledged=false and missing acknowledged
    let s1 = Arc::new(Mutex::new(RebuildMockState::seeded(1)));
    let (addr, h) = spawn_rebuild_mock(s1.clone()).await;
    let client = make_client(addr, 5000);
    for body in [json!({ "acknowledged": false }), json!({})] {
        s1.lock().await.unlock_ack_override = Some(body.clone());
        let err = client
            .unlock_index_write(&old_idx)
            .await
            .expect_err(&format!("expected error for {body}"));
        assert!(
            matches!(err, PipelineError::UpstreamStatus { status: 502, .. }),
            "expected 502 UpstreamStatus for {body}, got {err:?}"
        );
    }
    h.abort();

    // Rebuild failure cleanup retries unacknowledged unlocks and succeeds on 3rd attempt
    let s2 = Arc::new(Mutex::new(RebuildMockState::seeded(1)));
    {
        let mut st = s2.lock().await;
        st.poll_version_conflicts = 1;
        st.unlock_unack_remaining = 2;
    }
    let (addr, h) = spawn_rebuild_mock(s2.clone()).await;
    let (_tx, rx) = watch::channel(false);
    let err = rebuild_alias_with_poll(
        &make_client(addr, 5000),
        &alias,
        rx,
        Duration::from_millis(10),
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("version_conflict"), "{err}");
    {
        let st = s2.lock().await;
        assert_eq!(st.unlock_calls, 3);
        assert!(!st.write_blocked);
    }
    h.abort();
}

#[tokio::test]
async fn client_and_lifecycle_fail_closed_on_malformed_or_unacknowledged_responses() {
    let alias = IndexName::try_new("papers").unwrap();
    let old_idx = IndexName::try_new("papers-old").unwrap();
    let new_idx = IndexName::try_new("papers-new").unwrap();
    let jsonl = write_one_paper();

    // 1. Blank refresh_interval rejected before sending HTTP
    let s1 = Arc::new(Mutex::new(RebuildMockState::seeded(1)));
    let (addr, h) = spawn_rebuild_mock(s1.clone()).await;
    let client = make_client(addr, 5000);
    assert!(matches!(
        client.set_refresh_interval(&old_idx, "   ").await,
        Err(PipelineError::Validation(_))
    ));

    // 2. Malformed /_cluster/pending_tasks (missing `tasks`) -> 502 and unlock refused
    {
        let mut st = s1.lock().await;
        st.write_blocked = true;
        st.pending_tasks_missing_array = true;
    }
    assert!(matches!(
        client.has_pending_alias_tasks().await,
        Err(PipelineError::UpstreamStatus { status: 502, .. })
    ));
    assert!(unlock_alias_write(&client, &alias).await.is_err());
    assert!(s1.lock().await.write_blocked);

    // 3. Empty _reindex task id -> 502
    s1.lock().await.start_reindex_empty_task = true;
    assert!(matches!(
        client.start_reindex_async(&old_idx, &new_idx).await,
        Err(PipelineError::UpstreamStatus { status: 502, .. })
    ));

    // 4. Primary shard missing seq_no.max_seq_no -> 502
    s1.lock().await.stats_missing_max_seq_no = true;
    assert!(matches!(
        client.get_primary_max_seq_nos(&old_idx).await,
        Err(PipelineError::UpstreamStatus { status: 502, .. })
    ));
    h.abort();

    // 5. Swap returning HTTP 200 acknowledged=false -> Uncertain, old index stays LOCKED
    let s2 = Arc::new(Mutex::new(RebuildMockState::seeded(1)));
    s2.lock().await.swap_unack = true;
    let (addr, h) = spawn_rebuild_mock(s2.clone()).await;
    let (_tx, rx) = watch::channel(false);
    let swap_err = rebuild_alias_with_poll(
        &make_client(addr, 5000),
        &alias,
        rx,
        Duration::from_millis(10),
    )
    .await
    .unwrap_err();
    assert!(swap_err.to_string().contains("unlock"), "{swap_err}");
    assert_eq!(s2.lock().await.swap_calls, 1);
    assert!(s2.lock().await.write_blocked, "unacknowledged swap must keep old locked");
    h.abort();

    // 6. add_alias returning HTTP 200 acknowledged=false -> error pointing to leftover index (no DELETE)
    let s3 = Arc::new(Mutex::new(RebuildMockState::default()));
    s3.lock().await.add_alias_unack = true;
    let (addr, h) = spawn_rebuild_mock(s3).await;
    let (_tx, rx) = watch::channel(false);
    let add_err = init_alias_from_file(
        &make_client(addr, 5000),
        &alias,
        &jsonl,
        1,
        0,
        &BulkIngestConfig::default(),
        rx,
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(add_err.contains("status"), "{add_err}");
    assert!(!add_err.contains("DELETE"), "{add_err}");
    h.abort();
}
