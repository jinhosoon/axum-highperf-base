mod common;

use std::net::SocketAddr;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{get, head, post, put};
use axum::{Json, Router};
use opensearch_pipeline::bulk::{ingest_jsonl_file, ingest_jsonl_file_with_cancel};
use opensearch_pipeline::cli::run_from_args;
use opensearch_pipeline::client::OpenSearchClient;
use opensearch_pipeline::config::{BulkIngestConfig, IndexName, OpenSearchConfig};
use opensearch_pipeline::error::{PipelineError, MAX_UPSTREAM_BODY_PREVIEW_BYTES};
use opensearch_pipeline::query::{MultiMatchType, ScientificSearchRequest};
use serde_json::{json, Value};
use test_support::fixtures::{fixture_paper_lines, paper_jsonl_line, REAL_ARXIV_PAPERS};
use test_support::temp::TempFile;
use tokio::net::TcpListener;
use tokio::sync::Mutex;

#[derive(Default)]
struct MockState {
    index_created: bool,
    refresh_intervals: Vec<String>,
    refresh_calls: usize,
    bulk_requests: Vec<Vec<String>>,
    injected_docs: Vec<(String, Value)>,
    count_override: Option<u64>,
    fail_item_429_once: bool,
    did_fail_429: bool,
    fail_item_400: bool,
    return_huge_500_on_search: bool,
    return_oversized_200_on_search: bool,
    stall_body_ms: u64,
    delay_bulk_ms: u64,
    fail_settings_disable_500: bool,
    delay_restore_ms: u64,
    restore_started: Option<Arc<tokio::sync::Notify>>,
    last_explain_id: Option<String>,
    last_search_body: Option<Value>,
}

async fn spawn_mock_opensearch(
    state: Arc<Mutex<MockState>>,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let app = Router::new()
        .route("/_cluster/health", get(handle_cluster_health))
        .route(
            "/{index}",
            head(handle_index_head)
                .put(handle_index_put)
                .delete(handle_index_delete),
        )
        .route("/{index}/_settings", put(handle_settings_put))
        .route("/{index}/_refresh", post(handle_refresh))
        .route("/{index}/_count", get(handle_count))
        .route("/{index}/_analyze", post(handle_analyze))
        .route("/{index}/_bulk", post(handle_bulk))
        .route("/{index}/_search", post(handle_search))
        .route("/{index}/_explain/{id}", post(handle_explain))
        .with_state(state);

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral mock listener");
    let addr = listener.local_addr().expect("mock local_addr");
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (addr, handle)
}

async fn handle_cluster_health() -> impl IntoResponse {
    Json(json!({
        "cluster_name": "mock-opensearch",
        "status": "green",
        "number_of_nodes": 1
    }))
}

async fn handle_index_head(
    State(state): State<Arc<Mutex<MockState>>>,
    Path(_index): Path<String>,
) -> StatusCode {
    if state.lock().await.index_created {
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    }
}

async fn handle_index_put(
    State(state): State<Arc<Mutex<MockState>>>,
    Path(_index): Path<String>,
    Json(_body): Json<Value>,
) -> impl IntoResponse {
    let mut s = state.lock().await;
    if s.index_created {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "resource_already_exists_exception" })),
        )
            .into_response();
    }
    s.index_created = true;
    (StatusCode::OK, Json(json!({ "acknowledged": true }))).into_response()
}

async fn handle_index_delete(
    State(state): State<Arc<Mutex<MockState>>>,
    Path(_index): Path<String>,
) -> impl IntoResponse {
    let mut s = state.lock().await;
    if s.index_created {
        s.index_created = false;
        (StatusCode::OK, Json(json!({ "acknowledged": true }))).into_response()
    } else {
        (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "index_not_found" })),
        )
            .into_response()
    }
}

async fn handle_settings_put(
    State(state): State<Arc<Mutex<MockState>>>,
    Path(_index): Path<String>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let mut fail_disable = false;
    let mut delay_restore_ms = 0;
    let mut notify = None;
    if let Some(interval) = body["index"]["refresh_interval"].as_str() {
        let mut s = state.lock().await;
        s.refresh_intervals.push(interval.to_string());
        if interval == "-1" && s.fail_settings_disable_500 {
            fail_disable = true;
        } else if interval == "1s" {
            delay_restore_ms = s.delay_restore_ms;
            notify = s.restore_started.clone();
        }
    }
    if let Some(n) = notify {
        n.notify_one();
    }
    if delay_restore_ms > 0 {
        tokio::time::sleep(Duration::from_millis(delay_restore_ms)).await;
    }
    if fail_disable {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": "simulated_disable_failure_after_apply" })),
        )
            .into_response();
    }
    (StatusCode::OK, Json(json!({ "acknowledged": true }))).into_response()
}

async fn handle_refresh(
    State(state): State<Arc<Mutex<MockState>>>,
    Path(_index): Path<String>,
) -> impl IntoResponse {
    state.lock().await.refresh_calls += 1;
    Json(json!({ "_shards": { "total": 1, "successful": 1, "failed": 0 } }))
}

async fn handle_count(
    State(state): State<Arc<Mutex<MockState>>>,
    Path(_index): Path<String>,
) -> impl IntoResponse {
    let s = state.lock().await;
    let count = s.count_override.unwrap_or(s.injected_docs.len() as u64);
    Json(json!({ "count": count }))
}

async fn handle_analyze(Path(_index): Path<String>, Json(body): Json<Value>) -> impl IntoResponse {
    let text = body["text"].as_str().unwrap_or_default();
    let tokens: Vec<Value> = text
        .split_whitespace()
        .enumerate()
        .map(|(i, tok)| {
            json!({
                "token": tok.to_ascii_lowercase(),
                "start_offset": i,
                "end_offset": i + tok.len(),
                "type": "word",
                "position": i
            })
        })
        .collect();
    Json(json!({ "tokens": tokens }))
}

async fn handle_bulk(
    State(state): State<Arc<Mutex<MockState>>>,
    Path(_index): Path<String>,
    body: Bytes,
) -> impl IntoResponse {
    let text = String::from_utf8_lossy(&body);
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len() % 2, 0, "NDJSON must have paired action/source lines");

    let delay_ms = {
        let mut s = state.lock().await;
        let mut ids = Vec::with_capacity(lines.len() / 2);
        for pair in lines.as_chunks::<2>().0 {
            let meta: Value = serde_json::from_str(pair[0]).expect("valid action JSON");
            ids.push(meta["index"]["_id"].as_str().unwrap().to_string());
        }
        s.bulk_requests.push(ids);
        s.delay_bulk_ms
    };

    if delay_ms > 0 {
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
    }

    let mut s = state.lock().await;
    let mut items = Vec::new();
    let mut any_errors = false;

    for (doc_idx, pair) in lines.as_chunks::<2>().0.iter().enumerate() {
        let meta: Value = serde_json::from_str(pair[0]).expect("valid action JSON");
        let doc: Value = serde_json::from_str(pair[1]).expect("valid source JSON");
        let id = meta["index"]["_id"].as_str().unwrap().to_string();

        if s.fail_item_400 && doc_idx == 0 {
            any_errors = true;
            items.push(json!({
                "index": {
                    "_id": id,
                    "status": 400,
                    "error": {
                        "type": "strict_dynamic_mapping_exception",
                        "reason": "mapping set to strict"
                    }
                }
            }));
        } else if s.fail_item_429_once && !s.did_fail_429 && doc_idx == 1 {
            any_errors = true;
            s.did_fail_429 = true;
            items.push(json!({
                "index": {
                    "_id": id,
                    "status": 429,
                    "error": {
                        "type": "es_rejected_execution_exception",
                        "reason": "rejected execution of bulk"
                    }
                }
            }));
        } else if let Some((_, existing)) = s.injected_docs.iter_mut().find(|(k, _)| k == &id) {
            *existing = doc;
            items.push(json!({
                "index": {
                    "_id": id,
                    "status": 200,
                    "result": "updated"
                }
            }));
        } else {
            s.injected_docs.push((id.clone(), doc));
            items.push(json!({
                "index": {
                    "_id": id,
                    "status": 201,
                    "result": "created"
                }
            }));
        }
    }

    Json(json!({
        "took": 4,
        "errors": any_errors,
        "items": items
    }))
}

async fn handle_search(
    State(state): State<Arc<Mutex<MockState>>>,
    Path(_index): Path<String>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let (huge_500, oversized_200, stall_ms, hits_payload) = {
        let mut s = state.lock().await;
        s.last_search_body = Some(body);
        let hits: Vec<Value> = s
            .injected_docs
            .iter()
            .take(2)
            .map(|(id, doc)| {
                json!({
                    "_id": id,
                    "_score": 12.34,
                    "_source": {
                        "title": doc["title"],
                        "content": doc["content"],
                        "categories": doc["categories"]
                    }
                })
            })
            .collect();
        (
            s.return_huge_500_on_search,
            s.return_oversized_200_on_search,
            s.stall_body_ms,
            json!({
                "took": 2,
                "timed_out": false,
                "hits": { "hits": hits }
            }),
        )
    };

    if huge_500 {
        let huge = "E".repeat(1_200);
        return (StatusCode::INTERNAL_SERVER_ERROR, huge).into_response();
    }
    if oversized_200 {
        let big = format!(r#"{{"took":1,"timed_out":false,"pad":"{}"}}"#, "x".repeat(12 * 1024));
        return (StatusCode::OK, big).into_response();
    }
    let _ = stall_ms;

    Json(hits_payload).into_response()
}

async fn handle_explain(
    State(state): State<Arc<Mutex<MockState>>>,
    Path((_index, id)): Path<(String, String)>,
    Json(_body): Json<Value>,
) -> impl IntoResponse {
    state.lock().await.last_explain_id = Some(id);
    Json(json!({
        "matched": true,
        "explanation": {
            "value": 8.75,
            "description": "sum of:",
            "details": [
                {
                    "value": 8.75,
                    "description": "weight(title:quantum in 0) [PerFieldSimilarity]",
                    "details": []
                }
            ]
        }
    }))
}

async fn spawn_stalled_body_server(stall_ms: u64) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    use tokio::io::AsyncWriteExt;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        if let Ok((mut stream, _)) = listener.accept().await {
            let mut drain = [0u8; 1024];
            let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut drain).await;
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n{\"took\":1")
                .await;
            let _ = stream.flush().await;
            tokio::time::sleep(Duration::from_millis(stall_ms)).await;
        }
    });
    (addr, handle)
}

#[tokio::test]
async fn mock_index_lifecycle_search_explain_legacy_id_and_bounds() {
    let state = Arc::new(Mutex::new(MockState::default()));
    let (addr, server_handle) = spawn_mock_opensearch(state.clone()).await;

    let cfg = OpenSearchConfig::new_insecure_http(format!("http://{addr}"))
        .unwrap()
        .with_max_response_bytes(4096)
        .unwrap();
    let client = OpenSearchClient::new(cfg).unwrap();
    let index = IndexName::try_new("arxiv_mock").unwrap();

    let health = client.cluster_health().await.unwrap();
    assert_eq!(health.status, "green");

    assert!(!client.index_exists(&index).await.unwrap());
    client.create_scientific_index(&index, 1, 0).await.unwrap();
    assert!(client.index_exists(&index).await.unwrap());
    // Creating an existing index again fails rather than silently recreating
    assert!(client.create_scientific_index(&index, 1, 0).await.is_err());

    let analyzed = client
        .analyze(&index, "scientific_paper_analyzer", "C++ quantum")
        .await
        .unwrap();
    assert_eq!(analyzed.tokens.len(), 2);

    // Huge 500 error body -> sanitized & bounded UpstreamStatus
    state.lock().await.return_huge_500_on_search = true;
    let search_req = ScientificSearchRequest::try_new(
        "quantum",
        Some(5),
        vec!["quant-ph".into()],
        MultiMatchType::MostFields,
        false,
    )
    .unwrap();
    let err = client.search_bm25(&index, &search_req).await.unwrap_err();
    match err {
        PipelineError::UpstreamStatus {
            status,
            body_preview,
        } => {
            assert_eq!(status, 500);
            assert!(body_preview.len() <= MAX_UPSTREAM_BODY_PREVIEW_BYTES + 20);
        }
        other => panic!("unexpected error variant: {other:?}"),
    }

    // Oversized 200 response exceeding max_response_bytes (4096 B) -> ResponseTooLarge
    {
        let mut s = state.lock().await;
        s.return_huge_500_on_search = false;
        s.return_oversized_200_on_search = true;
    }
    let too_large = client.search_bm25(&index, &search_req).await.unwrap_err();
    assert!(matches!(
        too_large,
        PipelineError::ResponseTooLarge {
            limit_bytes: 4096,
            ..
        }
    ));

    // Normal search
    state.lock().await.return_oversized_200_on_search = false;
    let search_res = client.search_bm25(&index, &search_req).await.unwrap();
    assert_eq!(search_res.took_ms, 2);
    assert!(!search_res.timed_out);
    assert!(state.lock().await.last_search_body.is_some());

    // Legacy arXiv ID with '/' gets path-encoded properly
    let explain = client
        .explain_paper(&index, "hep-th/9901001", "quantum", MultiMatchType::MostFields)
        .await
        .unwrap();
    assert!(explain.matched);
    assert!((explain.explanation.value - 8.75).abs() < 1e-6);
    assert_eq!(
        state.lock().await.last_explain_id.as_deref(),
        Some("hep-th/9901001")
    );

    // Body read timeout when server stalls mid-body
    let (stall_addr, stall_handle) = spawn_stalled_body_server(350).await;
    let stall_client = common::make_client(stall_addr, Some(100));
    let timeout_err = stall_client
        .search_bm25(&index, &search_req)
        .await
        .unwrap_err();
    assert!(matches!(timeout_err, PipelineError::Http(_)));
    stall_handle.abort();

    assert!(client.delete_index(&index).await.unwrap());
    assert!(!client.delete_index(&index).await.unwrap());

    server_handle.abort();
}

#[tokio::test]
async fn mock_ingest_retries_only_429_verifies_count_and_detects_mismatch_or_duplicates() {
    let state = Arc::new(Mutex::new(MockState {
        index_created: true,
        fail_item_429_once: true,
        ..Default::default()
    }));
    let (addr, server_handle) = spawn_mock_opensearch(state.clone()).await;

    let tmp_path = TempFile::from_lines(
        "step2a_mock_ingest",
        "jsonl",
        fixture_paper_lines(REAL_ARXIV_PAPERS.len(), "['hep-ph quant-ph']"),
    );

    let client = common::make_client(addr, None);
    let index = IndexName::try_new("arxiv_retry_test").unwrap();

    let bulk_cfg = BulkIngestConfig {
        batch_docs: 3,
        max_batch_bytes: 5 * 1024 * 1024,
        max_in_flight_batches: 1,
        max_retries: 2,
        initial_backoff_ms: 5,
        disable_refresh_during_ingest: true,
        verify_document_count: true,
    };

    let stats = ingest_jsonl_file(&client, &index, &tmp_path, &bulk_cfg)
        .await
        .expect("partial 429 retry and count check should succeed");
    assert_eq!(stats.total_docs, 5);
    assert_eq!(stats.batches, 2);
    assert_eq!(stats.created_docs, 5);
    assert_eq!(stats.updated_docs, 0);
    assert_eq!(stats.retried_docs, 1);
    assert_eq!(stats.verified_count, Some(5));

    {
        let s = state.lock().await;
        assert_eq!(s.refresh_intervals, vec!["-1", "1s"]);
        assert_eq!(s.refresh_calls, 1);
        assert_eq!(s.injected_docs.len(), 5);
        assert_eq!(s.bulk_requests.len(), 3);
        assert_eq!(s.bulk_requests[1], vec!["0704.0002"]);
    }

    // Count mismatch must fail cleanly (before=3, file_docs=5 -> expected 5..=8, actual=3)
    state.lock().await.count_override = Some(3);
    let mismatch_err = ingest_jsonl_file(&client, &index, &tmp_path, &bulk_cfg)
        .await
        .unwrap_err();
    assert!(matches!(
        mismatch_err,
        PipelineError::DocumentCountMismatch {
            expected_min: 5,
            expected_max: 8,
            actual: 3
        }
    ));
    // Duplicate arxiv_id in corpus stream must fail before completing
    let dup_line = paper_jsonl_line(
        "0704.0001",
        "['hep-ph']",
        REAL_ARXIV_PAPERS[0].0,
        REAL_ARXIV_PAPERS[0].1,
    );
    let dup_path = TempFile::from_lines("step2a_mock_dup", "jsonl", [&dup_line, &dup_line]);
    let dup_err = ingest_jsonl_file(&client, &index, &dup_path, &bulk_cfg)
        .await
        .unwrap_err();
    assert!(dup_err.to_string().contains("line 2: duplicate arxiv_id"));

    server_handle.abort();
}

#[tokio::test]
async fn mock_ingest_restores_refresh_on_fatal_400_and_oversized_line() {
    let state = Arc::new(Mutex::new(MockState {
        index_created: true,
        fail_item_400: true,
        ..Default::default()
    }));
    let (addr, server_handle) = spawn_mock_opensearch(state.clone()).await;

    let tmp_bad_doc = TempFile::from_lines(
        "step2a_mock_400",
        "jsonl",
        fixture_paper_lines(1, "['hep-ph']"),
    );

    let client = common::make_client(addr, None);
    let index = IndexName::try_new("arxiv_400_test").unwrap();

    let err = ingest_jsonl_file(&client, &index, &tmp_bad_doc, &BulkIngestConfig::default())
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        PipelineError::BulkPartialFailure {
            failed_docs: 1,
            ref first_doc_id,
            first_status: 400,
            ..
        } if first_doc_id == "0704.0001"
    ));
    assert_eq!(state.lock().await.refresh_intervals, vec!["-1", "1s"]);

    let tmp_oom = TempFile::new("step2a_mock_oom", "jsonl", "a".repeat(140 * 1024));
    let oom_err = ingest_jsonl_file(&client, &index, &tmp_oom, &BulkIngestConfig::default())
        .await
        .unwrap_err();
    assert!(matches!(oom_err, PipelineError::Validation(_)));
    assert_eq!(
        state.lock().await.refresh_intervals,
        vec!["-1", "1s", "-1", "1s"]
    );

    server_handle.abort();
}

#[tokio::test]
async fn mock_ingest_cancellation_restores_refresh_interval_on_drop() {
    let state = Arc::new(Mutex::new(MockState {
        index_created: true,
        delay_bulk_ms: 200,
        ..Default::default()
    }));
    let (addr, server_handle) = spawn_mock_opensearch(state.clone()).await;

    let tmp_path = TempFile::from_lines(
        "step2a_mock_cancel",
        "jsonl",
        fixture_paper_lines(1, "['hep-ph']"),
    );

    let client = common::make_client(addr, None);
    let index = IndexName::try_new("arxiv_cancel_test").unwrap();

    let timed = tokio::time::timeout(
        Duration::from_millis(30),
        ingest_jsonl_file(&client, &index, &tmp_path, &BulkIngestConfig::default()),
    )
    .await;
    assert!(timed.is_err(), "ingest future should time out and drop");

    for _ in 0..30 {
        if state.lock().await.refresh_intervals == vec!["-1", "1s"] {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(state.lock().await.refresh_intervals, vec!["-1", "1s"]);

    server_handle.abort();
}

#[tokio::test]
async fn cli_runner_executes_subcommands_end_to_end() {
    let state = Arc::new(Mutex::new(MockState::default()));
    let (addr, server_handle) = spawn_mock_opensearch(state.clone()).await;
    let cfg = OpenSearchConfig::new_insecure_http(format!("http://{addr}")).unwrap();

    let help_out = run_from_args(["bin", "--help"], cfg.clone()).await.unwrap();
    assert!(help_out.contains("Usage: opensearch-pipeline"));

    let dsl_out = run_from_args(
        ["bin", "print-query-dsl", "--query", "quantum", "--limit", "3"],
        cfg.clone(),
    )
    .await
    .unwrap();
    assert!(dsl_out.contains("title^2.0"));

    let create_out = run_from_args(
        ["bin", "create-index", "--index", "arxiv_cli"],
        cfg.clone(),
    )
    .await
    .unwrap();
    assert!(create_out.contains("created"));

    let tmp_path = TempFile::from_lines(
        "step2a_cli_ingest",
        "jsonl",
        fixture_paper_lines(1, "['hep-ph']"),
    );

    let ingest_out = run_from_args(
        [
            "bin",
            "ingest",
            "--index",
            "arxiv_cli",
            "--file",
            tmp_path.to_str().unwrap(),
        ],
        cfg.clone(),
    )
    .await
    .unwrap();
    assert!(ingest_out.contains("\"total_docs\": 1"));
    assert!(ingest_out.contains("\"verified_count\": 1"));

    let analyze_out = run_from_args(
        ["bin", "analyze", "--index", "arxiv_cli", "--text", "quantum"],
        cfg.clone(),
    )
    .await
    .unwrap();
    assert!(analyze_out.contains("quantum"));

    let search_out = run_from_args(
        ["bin", "search", "--index", "arxiv_cli", "--query", "quantum"],
        cfg.clone(),
    )
    .await
    .unwrap();
    assert!(search_out.contains("0704.0001"));

    let explain_out = run_from_args(
        [
            "bin",
            "explain",
            "--index",
            "arxiv_cli",
            "--id",
            "0704.0001",
            "--query",
            "quantum",
        ],
        cfg,
    )
    .await
    .unwrap();
    assert!(explain_out.contains("\"matched\": true"));

    server_handle.abort();
}

#[cfg(unix)]
#[tokio::test]
async fn cli_ingest_sigterm_subprocess_cancels_cleanly_and_restores_refresh() {
    let state = Arc::new(Mutex::new(MockState {
        index_created: true,
        delay_bulk_ms: 800,
        ..Default::default()
    }));
    let (addr, server_handle) = spawn_mock_opensearch(state.clone()).await;

    let tmp_path = TempFile::from_lines(
        "step2a_sigterm",
        "jsonl",
        fixture_paper_lines(REAL_ARXIV_PAPERS.len(), "['hep-ph']"),
    );

    let bin = env!("CARGO_BIN_EXE_opensearch-pipeline");
    let child = Command::new(bin)
        .args([
            "ingest",
            "--index",
            "arxiv_sigterm",
            "--file",
            tmp_path.to_str().unwrap(),
            "--batch-docs",
            "2",
            "--concurrency",
            "1",
        ])
        .env("OPENSEARCH_ALLOW_INSECURE", "1")
        .env("OPENSEARCH_URL", format!("http://{addr}"))
        .env_remove("OPENSEARCH_API_KEY")
        .env_remove("OPENSEARCH_USER")
        .env_remove("OPENSEARCH_PASSWORD")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn opensearch-pipeline binary");

    // Wait until refresh_interval "-1" and first _bulk request reach mock server
    for _ in 0..100 {
        let s = state.lock().await;
        if !s.refresh_intervals.is_empty() && !s.bulk_requests.is_empty() {
            break;
        }
        drop(s);
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    let pid = child.id().to_string();
    let kill_status = Command::new("kill")
        .args(["-s", "TERM", &pid])
        .status()
        .expect("send SIGTERM");
    assert!(kill_status.success());

    let output = tokio::task::spawn_blocking(move || child.wait_with_output())
        .await
        .expect("join wait_with_output")
        .expect("wait_with_output");

    assert!(
        !output.status.success(),
        "SIGTERM cancelled ingest must exit non-zero"
    );
    assert_eq!(state.lock().await.refresh_intervals, vec!["-1", "1s"]);
    assert_eq!(state.lock().await.refresh_calls, 0);

    server_handle.abort();
}

#[tokio::test]
async fn mock_reingest_same_file_twice_and_resume_after_cancel_succeed() {
    let state = Arc::new(Mutex::new(MockState {
        index_created: true,
        ..Default::default()
    }));
    let (addr, server_handle) = spawn_mock_opensearch(state.clone()).await;

    let tmp_path = TempFile::from_lines(
        "step2a_reingest",
        "jsonl",
        fixture_paper_lines(REAL_ARXIV_PAPERS.len(), "['hep-ph']"),
    );

    let client = common::make_client(addr, None);
    let index = IndexName::try_new("arxiv_reingest").unwrap();
    let bulk_cfg = BulkIngestConfig {
        batch_docs: 2,
        max_in_flight_batches: 1,
        disable_refresh_during_ingest: true,
        verify_document_count: true,
        ..Default::default()
    };

    // 1. Same file twice -> 1st creates all 5, 2nd updates all 5, count stays 5
    let first = ingest_jsonl_file(&client, &index, &tmp_path, &bulk_cfg)
        .await
        .unwrap();
    assert_eq!(first.created_docs, 5);
    assert_eq!(first.updated_docs, 0);
    assert_eq!(first.verified_count, Some(5));

    let second = ingest_jsonl_file(&client, &index, &tmp_path, &bulk_cfg)
        .await
        .unwrap();
    assert_eq!(second.created_docs, 0);
    assert_eq!(second.updated_docs, 5);
    assert_eq!(second.verified_count, Some(5));

    // 2. Partial cancel on fresh index, then re-ingest remaining+existing docs -> succeeds
    {
        let mut s = state.lock().await;
        s.injected_docs.clear();
        s.bulk_requests.clear();
        s.delay_bulk_ms = 120;
    }
    let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
    let cancel_state = state.clone();
    tokio::spawn(async move {
        for _ in 0..50 {
            if !cancel_state.lock().await.injected_docs.is_empty() {
                let _ = cancel_tx.send(true);
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    });

    let cancel_err =
        ingest_jsonl_file_with_cancel(&client, &index, &tmp_path, &bulk_cfg, cancel_rx)
            .await
            .unwrap_err();
    assert!(matches!(cancel_err, PipelineError::Cancelled(_)));
    let partial_len = state.lock().await.injected_docs.len();
    assert!((1..5).contains(&partial_len), "partial_len={partial_len}");

    state.lock().await.delay_bulk_ms = 0;
    let resumed = ingest_jsonl_file(&client, &index, &tmp_path, &bulk_cfg)
        .await
        .expect("re-ingesting after partial cancel must succeed");

    assert_eq!(resumed.total_docs, 5);
    assert_eq!(resumed.created_docs + resumed.updated_docs, 5);
    assert_eq!(resumed.updated_docs, partial_len);
    assert_eq!(resumed.created_docs, 5 - partial_len);
    assert_eq!(resumed.verified_count, Some(5));

    server_handle.abort();
}

#[cfg(unix)]
#[tokio::test]
async fn mock_ingest_cancelled_at_eof_with_unsent_pending_batch_returns_cancelled() {
    use tokio::io::AsyncWriteExt;

    let state = Arc::new(Mutex::new(MockState {
        index_created: true,
        ..Default::default()
    }));
    let (addr, server_handle) = spawn_mock_opensearch(state.clone()).await;

    let fifo_path = std::env::temp_dir().join(format!(
        "step2a_eof_cancel_{}.fifo",
        uuid::Uuid::new_v4().simple()
    ));
    let mkfifo_status = Command::new("mkfifo")
        .arg(&fifo_path)
        .status()
        .expect("create FIFO");
    assert!(mkfifo_status.success());

    let client = common::make_client(addr, None);
    let index = IndexName::try_new("arxiv_eof_cancel").unwrap();
    let bulk_cfg = BulkIngestConfig {
        batch_docs: 10,
        disable_refresh_during_ingest: true,
        verify_document_count: false,
        ..Default::default()
    };

    let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
    let ingest_path = fifo_path.clone();
    let ingest_handle = tokio::spawn(async move {
        ingest_jsonl_file_with_cancel(&client, &index, &ingest_path, &bulk_cfg, cancel_rx).await
    });

    let rec = paper_jsonl_line(
        "0704.0001",
        "['hep-ph']",
        REAL_ARXIV_PAPERS[0].0,
        REAL_ARXIV_PAPERS[0].1,
    );
    let mut writer = tokio::fs::OpenOptions::new()
        .write(true)
        .open(&fifo_path)
        .await
        .expect("open FIFO for write");
    writer
        .write_all(format!("{rec}\n").as_bytes())
        .await
        .expect("write single line");
    writer.flush().await.expect("flush FIFO");

    // Allow reader to buffer the single line into `pending_batch` and block awaiting next line/EOF
    tokio::time::sleep(Duration::from_millis(50)).await;
    let _ = cancel_tx.send(true);
    drop(writer);

    let res = ingest_handle.await.expect("join ingest task");
    let _ = std::fs::remove_file(&fifo_path);

    assert!(
        matches!(res, Err(PipelineError::Cancelled(_))),
        "expected Cancelled on unsent pending_batch at EOF, got {res:?}"
    );
    let s = state.lock().await;
    assert!(s.bulk_requests.is_empty());
    assert_eq!(s.refresh_intervals, vec!["-1", "1s"]);
    assert_eq!(s.refresh_calls, 0);

    server_handle.abort();
}

#[tokio::test]
async fn mock_ingest_restores_refresh_when_disable_fails_after_apply() {
    let state = Arc::new(Mutex::new(MockState {
        index_created: true,
        fail_settings_disable_500: true,
        ..Default::default()
    }));
    let (addr, server_handle) = spawn_mock_opensearch(state.clone()).await;

    let tmp_path = TempFile::from_lines(
        "step2a_disable_fail",
        "jsonl",
        fixture_paper_lines(1, "['hep-ph']"),
    );

    let client = common::make_client(addr, None);
    let index = IndexName::try_new("arxiv_disable_fail").unwrap();

    let err = ingest_jsonl_file(&client, &index, &tmp_path, &BulkIngestConfig::default())
        .await
        .unwrap_err();

    assert!(matches!(
        err,
        PipelineError::UpstreamStatus { status: 500, .. }
    ));
    let s = state.lock().await;
    assert_eq!(s.refresh_intervals, vec!["-1", "1s"]);
    assert!(s.bulk_requests.is_empty());

    server_handle.abort();
}

#[tokio::test]
async fn mock_ingest_retries_refresh_restore_when_dropped_during_restore() {
    let notify = Arc::new(tokio::sync::Notify::new());
    let state = Arc::new(Mutex::new(MockState {
        index_created: true,
        delay_restore_ms: 200,
        restore_started: Some(notify.clone()),
        ..Default::default()
    }));
    let (addr, server_handle) = spawn_mock_opensearch(state.clone()).await;

    let tmp_path = TempFile::from_lines(
        "step2a_drop_restore",
        "jsonl",
        fixture_paper_lines(1, "['hep-ph']"),
    );

    let client = common::make_client(addr, None);
    let index = IndexName::try_new("arxiv_drop_restore").unwrap();

    let bulk_cfg = BulkIngestConfig::default();
    tokio::select! {
        res = ingest_jsonl_file(&client, &index, &tmp_path, &bulk_cfg) => {
            panic!("expected future to be dropped while restore is in flight, got {res:?}");
        }
        () = notify.notified() => {}
    }

    for _ in 0..50 {
        if state.lock().await.refresh_intervals == vec!["-1", "1s", "1s"] {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(state.lock().await.refresh_intervals, vec!["-1", "1s", "1s"]);

    server_handle.abort();
}

#[cfg(unix)]
async fn assert_fifo_ingest_exits_on_signal(sig: &str, open_writer: bool) {
    use tokio::io::AsyncWriteExt;

    let state = Arc::new(Mutex::new(MockState {
        index_created: true,
        ..Default::default()
    }));
    let (addr, server_handle) = spawn_mock_opensearch(state.clone()).await;

    let fifo_path = std::env::temp_dir().join(format!(
        "a1_fifo_{}_{}.fifo",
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
            "ingest",
            "--index",
            "arxiv_fifo",
            "--file",
            fifo_path.to_str().unwrap(),
            "--batch-docs",
            "10",
            "--concurrency",
            "1",
        ])
        .env("OPENSEARCH_ALLOW_INSECURE", "1")
        .env("OPENSEARCH_URL", format!("http://{addr}"))
        .env_remove("OPENSEARCH_API_KEY")
        .env_remove("OPENSEARCH_USER")
        .env_remove("OPENSEARCH_PASSWORD")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn opensearch-pipeline FIFO child");

    // Wait until refresh_interval "-1" is applied (child is entering open/read on FIFO)
    for _ in 0..100 {
        if !state.lock().await.refresh_intervals.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert_eq!(state.lock().await.refresh_intervals, vec!["-1"]);

    let writer_guard = if open_writer {
        let mut writer = tokio::time::timeout(
            Duration::from_secs(2),
            tokio::fs::OpenOptions::new()
                .write(true)
                .open(&fifo_path),
        )
        .await
        .expect("writer open timed out")
        .expect("open FIFO writer");
        let rec = paper_jsonl_line(
            "0704.0001",
            "['hep-ph']",
            REAL_ARXIV_PAPERS[0].0,
            REAL_ARXIV_PAPERS[0].1,
        );
        writer
            .write_all(format!("{rec}\n").as_bytes())
            .await
            .expect("write one line to FIFO");
        writer.flush().await.expect("flush FIFO");
        // Keep writer alive until after the child process exits so read_until stays stalled.
        Some(writer)
    } else {
        None
    };

    tokio::time::sleep(Duration::from_millis(60)).await;

    let pid = child.id().to_string();
    let kill_status = Command::new("kill")
        .args(["-s", sig, &pid])
        .status()
        .expect("send signal to FIFO child");
    assert!(kill_status.success());

    let mut exited = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while tokio::time::Instant::now() < deadline {
        if child.try_wait().expect("try_wait child").is_some() {
            exited = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    if !exited {
        let _ = child.kill();
        let _ = child.wait();
        drop(writer_guard);
        let _ = std::fs::remove_file(&fifo_path);
        server_handle.abort();
        panic!("FIFO ingest process did not exit within 3s after SIG{sig} (open_writer={open_writer})");
    }

    let output = child.wait_with_output().expect("collect FIFO child output");
    drop(writer_guard);
    let _ = std::fs::remove_file(&fifo_path);

    assert!(
        !output.status.success(),
        "SIG{sig} cancelled FIFO ingest must exit non-zero"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("cancelled"),
        "expected cancellation error in stderr, got: {stderr}"
    );
    let s = state.lock().await;
    assert_eq!(s.refresh_intervals, vec!["-1", "1s"]);
    assert!(s.bulk_requests.is_empty());

    server_handle.abort();
}

#[cfg(unix)]
#[tokio::test]
async fn cli_ingest_writerless_fifo_exits_on_sigint_and_restores_refresh() {
    assert_fifo_ingest_exits_on_signal("INT", false).await;
}

#[cfg(unix)]
#[tokio::test]
async fn cli_ingest_writerless_fifo_exits_on_sigterm_and_restores_refresh() {
    assert_fifo_ingest_exits_on_signal("TERM", false).await;
}

#[cfg(unix)]
#[tokio::test]
async fn cli_ingest_stalled_fifo_exits_on_sigint_and_restores_refresh() {
    assert_fifo_ingest_exits_on_signal("INT", true).await;
}

#[cfg(unix)]
#[tokio::test]
async fn cli_ingest_stalled_fifo_exits_on_sigterm_and_restores_refresh() {
    assert_fifo_ingest_exits_on_signal("TERM", true).await;
}
