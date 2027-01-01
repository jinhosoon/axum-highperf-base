use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use http_body_util::BodyExt;
use rust_api::{
    create_router,
    domain::error::AppError,
    grpc_service::pb::{
        item_service_client::ItemServiceClient, CreateItemRequest, GetItemRequest,
        SearchItemsRequest,
    },
    load_corpus_jsonl, serve_unified, AppConfig, ItemRepo, WritePolicy,
};
use serde_json::{json, Value};
use test_support::fixtures::REAL_ARXIV_PAPERS;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tonic::Request as GrpcRequest;
use tower::ServiceExt;

fn temp_jsonl_path(tag: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
        "rust_api_step1b_{tag}_{}.jsonl",
        uuid::Uuid::new_v4()
    ))
}

fn write_real_arxiv_jsonl(path: &std::path::Path) {
    let mut out = String::new();
    for (idx, (title, content)) in REAL_ARXIV_PAPERS.iter().enumerate() {
        let line = json!({
            "arxiv_id": format!("0704.000{}", idx + 1),
            "title": title,
            "content": content,
        });
        out.push_str(&line.to_string());
        out.push('\n');
    }
    out.push_str("   \n"); // empty trailing whitespace line should be skipped cleanly
    std::fs::write(path, out).unwrap();
}

#[tokio::test]
async fn readiness_gate_returns_503_while_warming_up_and_200_after_jsonl_load() {
    let repo = ItemRepo::in_memory();
    repo.set_ready(false);

    let cfg = AppConfig {
        host: "127.0.0.1".to_string(),
        port: 0,
        grpc_host: "127.0.0.1".to_string(),
        grpc_port: None,
        grpc_max_connections: 32,
        grpc_max_concurrent_streams: 16,
        initial_corpus_jsonl: None,
        allowed_origins: vec![],
        api_key: None,
        allow_unauthenticated_writes: false,
        max_concurrency: 64,
        max_in_memory_items: 1_000,
        request_timeout_secs: 5,
        shutdown_drain_timeout: Duration::from_secs(15),
    };
    let app = create_router(repo.clone(), &cfg, WritePolicy::AllowAll);

    // 1. 워밍업 중: /health는 200 OK, /ready는 503 warming_up 반환
    let health_res = app
        .clone()
        .oneshot(Request::builder().uri("/health").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(health_res.status(), StatusCode::OK);

    let warming_res = app
        .clone()
        .oneshot(Request::builder().uri("/ready").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(warming_res.status(), StatusCode::SERVICE_UNAVAILABLE);
    let warming_bytes = warming_res.into_body().collect().await.unwrap().to_bytes();
    let warming_json: Value = serde_json::from_slice(&warming_bytes).unwrap();
    assert_eq!(warming_json["status"], "warming_up");
    assert_eq!(warming_json["indexed_items"], 0);

    // 2. 스트리밍 JSONL 로더 완료 후 /ready -> 200 ready + indexed_items=5
    let path = temp_jsonl_path("warmup");
    write_real_arxiv_jsonl(&path);
    let stats = load_corpus_jsonl(&repo, &path, 2).await.unwrap();
    let _ = std::fs::remove_file(&path);

    assert_eq!(stats.loaded_docs, 5);
    assert_eq!(stats.batches, 3);
    assert!(repo.is_ready());

    let ready_res = app
        .oneshot(Request::builder().uri("/ready").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(ready_res.status(), StatusCode::OK);
    let ready_bytes = ready_res.into_body().collect().await.unwrap().to_bytes();
    let ready_json: Value = serde_json::from_slice(&ready_bytes).unwrap();
    assert_eq!(ready_json["status"], "ready");
    assert_eq!(ready_json["indexed_items"], 5);
}

#[tokio::test]
async fn load_corpus_jsonl_keeps_ready_false_on_missing_malformed_or_oversized_input() {
    // 1. 존재하지 않는 파일 -> Internal 에러 & ready=false 유지
    let repo_missing = ItemRepo::in_memory();
    let missing_err = load_corpus_jsonl(&repo_missing, "/nonexistent/corpus.jsonl", 10)
        .await
        .unwrap_err();
    assert!(matches!(missing_err, AppError::Internal(_)));
    assert!(!repo_missing.is_ready());

    // 2. 깨진 JSON 라인 -> BadRequest & ready=false 유지
    let bad_path = temp_jsonl_path("malformed");
    std::fs::write(&bad_path, "{not valid json}\n").unwrap();
    let repo_bad = ItemRepo::in_memory();
    let bad_err = load_corpus_jsonl(&repo_bad, &bad_path, 10)
        .await
        .unwrap_err();
    let _ = std::fs::remove_file(&bad_path);
    assert!(matches!(bad_err, AppError::BadRequest(_)));
    assert!(!repo_bad.is_ready());

    // 3. 비정상 초대형 단일 라인 (> 128 KiB) -> BadRequest OOM 방어 & ready=false 유지
    let huge_path = temp_jsonl_path("oversized");
    let huge_line = format!(
        "{{\"title\":\"t\",\"content\":\"{}\"}}\n",
        "a".repeat(140 * 1024)
    );
    std::fs::write(&huge_path, huge_line).unwrap();
    let repo_huge = ItemRepo::in_memory();
    let huge_err = load_corpus_jsonl(&repo_huge, &huge_path, 10)
        .await
        .unwrap_err();
    let _ = std::fs::remove_file(&huge_path);
    assert!(matches!(huge_err, AppError::BadRequest(_)));
    assert!(!repo_huge.is_ready());

    // 4. 개행('\n')이 없는 512 KiB 파일 -> take(MAX+1)로 읽기 도중 즉시 BadRequest 반환
    let no_nl_path = temp_jsonl_path("oversized_no_newline");
    let no_nl_payload = "x".repeat(512 * 1024);
    std::fs::write(&no_nl_path, no_nl_payload).unwrap();
    let repo_no_nl = ItemRepo::in_memory();
    let no_nl_err = load_corpus_jsonl(&repo_no_nl, &no_nl_path, 10)
        .await
        .unwrap_err();
    let _ = std::fs::remove_file(&no_nl_path);
    assert!(matches!(no_nl_err, AppError::BadRequest(_)));
    assert!(!repo_no_nl.is_ready());
}

#[tokio::test]
async fn unified_single_process_shares_search_engine_across_rest_and_grpc() {
    let corpus_path = temp_jsonl_path("unified");
    write_real_arxiv_jsonl(&corpus_path);

    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = http_listener.local_addr().unwrap();
    let grpc_addr = grpc_listener.local_addr().unwrap();

    let cfg = AppConfig {
        host: "127.0.0.1".to_string(),
        port: http_addr.port(),
        grpc_host: "127.0.0.1".to_string(),
        grpc_port: Some(grpc_addr.port()),
        grpc_max_connections: 32,
        grpc_max_concurrent_streams: 16,
        initial_corpus_jsonl: Some(corpus_path.clone()),
        allowed_origins: vec![],
        api_key: Some(Arc::from("unified-secret")),
        allow_unauthenticated_writes: false,
        max_concurrency: 128,
        max_in_memory_items: 1_000,
        request_timeout_secs: 5,
        shutdown_drain_timeout: Duration::from_secs(15),
    };

    let repo = ItemRepo::in_memory_with_max_items(cfg.max_in_memory_items);
    // Pre-arm warm-up gate before spawning so polling never sees the default pre-spawn `true`
    repo.set_ready(false);
    let watch_repo = repo.clone();
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

    let server_cfg = cfg.clone();
    let server_handle = tokio::spawn(async move {
        serve_unified(http_listener, Some(grpc_listener), repo, &server_cfg, async move {
            let _ = shutdown_rx.await;
        })
        .await
        .unwrap();
    });

    // Wait for background JSONL warm-up to flip readiness gate
    for _ in 0..100 {
        if watch_repo.is_ready() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = std::fs::remove_file(&corpus_path);
    assert!(watch_repo.is_ready());
    assert_eq!(watch_repo.len(), 5);

    // 1. gRPC 클라이언트로 새 논문 생성 (`API_KEY` 인증 포함)
    let mut grpc_client = ItemServiceClient::connect(format!("http://{grpc_addr}"))
        .await
        .unwrap();
    let mut create_req = GrpcRequest::new(CreateItemRequest {
        title: "COVID-19 C++ Unified Dual-Port Paper".to_string(),
        content: "Shared in-memory SearchEngine across Axum REST and Tonic gRPC".to_string(),
    });
    create_req
        .metadata_mut()
        .insert("x-api-key", "unified-secret".parse().unwrap());
    let created_via_grpc = grpc_client
        .create_item(create_req)
        .await
        .unwrap()
        .into_inner();

    // 2. 동일 프로세스의 REST 라우터(또는 공유 repo)에서 방금 gRPC로 넣은 문서가 즉시 조회·BM25 검색되는지 검증
    let rest_item = watch_repo
        .find_by_id(uuid::Uuid::parse_str(&created_via_grpc.id).unwrap())
        .await
        .unwrap()
        .expect("item written via gRPC must exist in shared REST repository");
    assert_eq!(rest_item.title, "COVID-19 C++ Unified Dual-Port Paper");

    // 3. 반대로 REST를 통해 넣은 문서를 gRPC `GetItem` 및 `SearchItemsStream`에서 즉시 읽는지 검증
    let router = create_router(watch_repo.clone(), &cfg, cfg.write_policy());
    let rest_post = router
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/items")
                .header("content-type", "application/json")
                .header("x-api-key", "unified-secret")
                .body(Body::from(
                    json!({
                        "title": "Quark-Antiquark Energies via REST",
                        "content": " immediately visible to gRPC SearchItemsStream "
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rest_post.status(), StatusCode::CREATED);
    let rest_created_bytes = rest_post.into_body().collect().await.unwrap().to_bytes();
    let rest_created_json: Value = serde_json::from_slice(&rest_created_bytes).unwrap();
    let rest_created_id = rest_created_json["id"].as_str().unwrap().to_string();

    let fetched_via_grpc = grpc_client
        .get_item(GrpcRequest::new(GetItemRequest {
            id: rest_created_id.clone(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(fetched_via_grpc.title, "Quark-Antiquark Energies via REST");

    let mut stream = grpc_client
        .search_items_stream(GrpcRequest::new(SearchItemsRequest {
            query: "antiquark energy".to_string(),
            limit: 5,
        }))
        .await
        .unwrap()
        .into_inner();
    let mut streamed_ids = Vec::new();
    while let Some(hit) = stream.message().await.unwrap() {
        streamed_ids.push(hit.item.unwrap().id);
    }
    assert!(
        streamed_ids.contains(&rest_created_id),
        "gRPC stream must see REST-created document as well as JSONL corpus"
    );
    assert!(
        streamed_ids.len() >= 2,
        "expected both REST doc and 0704.0001 diphoton paper to match 'antiquark energy'"
    );

    // 4. 단일 shutdown 시그널로 REST + gRPC 모두 우아하게 종료되는지 검증
    let _ = shutdown_tx.send(());
    tokio::time::timeout(Duration::from_secs(5), server_handle)
        .await
        .expect("unified server should shut down within timeout")
        .unwrap();
}

#[tokio::test]
async fn unified_server_shares_single_load_tracker_across_rest_and_grpc() {
    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = http_listener.local_addr().unwrap();
    let grpc_addr = grpc_listener.local_addr().unwrap();

    let cfg = AppConfig {
        host: "127.0.0.1".to_string(),
        port: http_addr.port(),
        grpc_host: "127.0.0.1".to_string(),
        grpc_port: Some(grpc_addr.port()),
        grpc_max_connections: 32,
        grpc_max_concurrent_streams: 16,
        initial_corpus_jsonl: None,
        allowed_origins: vec![],
        api_key: None,
        allow_unauthenticated_writes: true,
        max_concurrency: 16,
        max_in_memory_items: 100,
        request_timeout_secs: 5,
        shutdown_drain_timeout: Duration::from_secs(15),
    };

    let repo = ItemRepo::in_memory_with_max_items(cfg.max_in_memory_items);
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let server_cfg = cfg.clone();
    let server_handle = tokio::spawn(async move {
        serve_unified(http_listener, Some(grpc_listener), repo, &server_cfg, async move {
            let _ = shutdown_rx.await;
        })
        .await
        .unwrap();
    });

    // Send 1 gRPC write and 1 gRPC read, then verify REST /internal/probe reflects both
    let mut grpc_client = ItemServiceClient::connect(format!("http://{grpc_addr}"))
        .await
        .unwrap();
    let created = grpc_client
        .create_item(GrpcRequest::new(CreateItemRequest {
            title: REAL_ARXIV_PAPERS[0].0.to_string(),
            content: REAL_ARXIV_PAPERS[0].1.to_string(),
        }))
        .await
        .unwrap()
        .into_inner();
    let _ = grpc_client
        .get_item(GrpcRequest::new(GetItemRequest { id: created.id }))
        .await
        .unwrap();

    // Query /internal/probe over the live unified HTTP listener
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = tokio::net::TcpStream::connect(http_addr).await.unwrap();
    stream
        .write_all(
            format!("GET /internal/probe HTTP/1.1\r\nHost: {http_addr}\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await
        .unwrap();
    let mut raw = String::new();
    stream.read_to_string(&mut raw).await.unwrap();
    let body = raw.split("\r\n\r\n").nth(1).unwrap();
    let snap: Value = serde_json::from_str(body).unwrap();
    assert_eq!(snap["max_rif"].as_u64().unwrap(), 16);
    assert_eq!(snap["completed_total"].as_u64().unwrap(), 2);
    assert_eq!(snap["rif"].as_u64().unwrap(), 0);

    let _ = shutdown_tx.send(());
    tokio::time::timeout(Duration::from_secs(5), server_handle)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn warmup_write_gate_rejects_only_writes_and_keeps_reads_and_health_open() {
    let repo = ItemRepo::in_memory();
    // Seed 1 paper before entering warm-up mode so reads can verify it
    let seeded = repo
        .create(rust_api::domain::model::CreateItem {
            title: REAL_ARXIV_PAPERS[0].0.to_string(),
            content: REAL_ARXIV_PAPERS[0].1.to_string(),
        })
        .await
        .unwrap();
    repo.set_ready(false);

    let cfg = AppConfig {
        host: "127.0.0.1".to_string(),
        port: 0,
        grpc_host: "127.0.0.1".to_string(),
        grpc_port: None,
        grpc_max_connections: 32,
        grpc_max_concurrent_streams: 16,
        initial_corpus_jsonl: None,
        allowed_origins: vec![],
        api_key: Some(Arc::from("gate-secret")),
        allow_unauthenticated_writes: false,
        max_concurrency: 64,
        max_in_memory_items: 100,
        request_timeout_secs: 5,
        shutdown_drain_timeout: Duration::from_secs(15),
    };
    let app = create_router(repo.clone(), &cfg, cfg.write_policy());

    // 1. Unauthenticated write still fails 401 before warm-up gate
    let unauth = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/items")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"title": "t", "content": "c"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    // 2. Authenticated REST writes return 503 + Retry-After: 5
    for (method, uri, body) in [
        (
            "POST",
            "/api/items".to_string(),
            Body::from(json!({"title": "t", "content": "c"}).to_string()),
        ),
        (
            "PUT",
            format!("/api/items/{}", seeded.id),
            Body::from(json!({"title": "new"}).to_string()),
        ),
        ("DELETE", format!("/api/items/{}", seeded.id), Body::empty()),
    ] {
        let mut req = Request::builder()
            .method(method)
            .uri(&uri)
            .header("x-api-key", "gate-secret");
        if method != "DELETE" {
            req = req.header("content-type", "application/json");
        }
        let res = app.clone().oneshot(req.body(body).unwrap()).await.unwrap();
        assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE, "{method}");
        assert_eq!(
            res.headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok()),
            Some("5"),
            "missing Retry-After on {method}"
        );
    }

    // 3. REST reads & /health remain 200 OK
    for uri in ["/health", "/api/items", "/api/items/search?q=diphoton"] {
        let res = app
            .clone()
            .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK, "uri={uri}");
    }

    // 4. gRPC writes return Unavailable while reads remain open
    let (grpc_addr, grpc_handle) = rust_api::grpc_service::spawn_grpc_server(
        repo.as_search_engine().clone(),
        WritePolicy::AllowAll,
    )
    .await
    .unwrap();
    let mut grpc_client = ItemServiceClient::connect(format!("http://{grpc_addr}"))
        .await
        .unwrap();

    let create_err = grpc_client
        .create_item(GrpcRequest::new(CreateItemRequest {
            title: "blocked".to_string(),
            content: "warming up".to_string(),
        }))
        .await
        .expect_err("gRPC CreateItem blocked during warm-up");
    assert_eq!(create_err.code(), tonic::Code::Unavailable);

    let del_err = grpc_client
        .delete_item(GrpcRequest::new(
            rust_api::grpc_service::pb::DeleteItemRequest {
                id: seeded.id.to_string(),
            },
        ))
        .await
        .expect_err("gRPC DeleteItem blocked during warm-up");
    assert_eq!(del_err.code(), tonic::Code::Unavailable);

    let fetched = grpc_client
        .get_item(GrpcRequest::new(GetItemRequest {
            id: seeded.id.to_string(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(fetched.id, seeded.id.to_string());

    let mut stream = grpc_client
        .search_items_stream(GrpcRequest::new(SearchItemsRequest {
            query: "diphoton".to_string(),
            limit: 5,
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(stream.message().await.unwrap().is_some());

    grpc_handle.abort();
}

#[tokio::test]
async fn serve_unified_returns_err_and_closes_both_listeners_on_loader_failure() {
    let bad_corpus = temp_jsonl_path("bad_failfast");
    std::fs::write(&bad_corpus, "{invalid json line}\n").unwrap();

    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = http_listener.local_addr().unwrap();
    let grpc_addr = grpc_listener.local_addr().unwrap();

    let cfg = AppConfig {
        host: "127.0.0.1".to_string(),
        port: http_addr.port(),
        grpc_host: "127.0.0.1".to_string(),
        grpc_port: Some(grpc_addr.port()),
        grpc_max_connections: 32,
        grpc_max_concurrent_streams: 16,
        initial_corpus_jsonl: Some(bad_corpus.clone()),
        allowed_origins: vec![],
        api_key: None,
        allow_unauthenticated_writes: false,
        max_concurrency: 64,
        max_in_memory_items: 100,
        request_timeout_secs: 5,
        shutdown_drain_timeout: Duration::from_secs(15),
    };

    let repo = ItemRepo::in_memory();
    let res = tokio::time::timeout(
        Duration::from_secs(5),
        serve_unified(
            http_listener,
            Some(grpc_listener),
            repo,
            &cfg,
            std::future::pending(),
        ),
    )
    .await
    .expect("serve_unified must terminate quickly on corpus failure");
    let _ = std::fs::remove_file(&bad_corpus);

    assert!(res.is_err(), "loader failure must return Err from serve_unified");
    assert!(
        tokio::net::TcpStream::connect(http_addr).await.is_err(),
        "HTTP listener must be closed after fail-fast shutdown"
    );
    assert!(
        tokio::net::TcpStream::connect(grpc_addr).await.is_err(),
        "gRPC listener must be closed after fail-fast shutdown"
    );
}

#[tokio::test]
async fn serve_unified_aborts_in_progress_loader_and_returns_ok_on_shutdown() {
    // Use real arXiv papers repeated in a local temp file so loader stays active long enough
    // for the shutdown signal to cancel it mid-flight (no synthetic text invented).
    let corpus_path = temp_jsonl_path("abort_on_shutdown");
    let mut chunk = String::new();
    for (idx, (title, content)) in REAL_ARXIV_PAPERS.iter().enumerate() {
        let line = json!({
            "arxiv_id": format!("0704.000{}", idx + 1),
            "title": title,
            "content": content,
        });
        chunk.push_str(&line.to_string());
        chunk.push('\n');
    }
    let repeated = chunk.repeat(400); // 2,000 real records
    std::fs::write(&corpus_path, repeated).unwrap();

    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cfg = AppConfig {
        host: "127.0.0.1".to_string(),
        port: http_listener.local_addr().unwrap().port(),
        grpc_host: "127.0.0.1".to_string(),
        grpc_port: None,
        grpc_max_connections: 32,
        grpc_max_concurrent_streams: 16,
        initial_corpus_jsonl: Some(corpus_path.clone()),
        allowed_origins: vec![],
        api_key: None,
        allow_unauthenticated_writes: false,
        max_concurrency: 64,
        max_in_memory_items: 5_000,
        request_timeout_secs: 5,
        shutdown_drain_timeout: Duration::from_secs(15),
    };

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let repo = ItemRepo::in_memory_with_max_items(cfg.max_in_memory_items);
    let _ = shutdown_tx.send(());

    let res = tokio::time::timeout(
        Duration::from_secs(5),
        serve_unified(http_listener, None, repo, &cfg, async move {
            let _ = shutdown_rx.await;
        }),
    )
    .await
    .expect("serve_unified exits cleanly on shutdown signal");
    let _ = std::fs::remove_file(&corpus_path);

    assert!(
        res.is_ok(),
        "external shutdown during warm-up must return Ok(()), got: {res:?}"
    );
}

#[tokio::test]
async fn serve_unified_from_config_fails_when_grpc_port_is_occupied() {
    let occupied_grpc = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let occupied_port = occupied_grpc.local_addr().unwrap().port();
    let http_probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_port = http_probe.local_addr().unwrap().port();
    drop(http_probe);

    let cfg = AppConfig {
        host: "127.0.0.1".to_string(),
        port: http_port,
        grpc_host: "127.0.0.1".to_string(),
        grpc_port: Some(occupied_port),
        grpc_max_connections: 32,
        grpc_max_concurrent_streams: 16,
        initial_corpus_jsonl: None,
        allowed_origins: vec![],
        api_key: None,
        allow_unauthenticated_writes: false,
        max_concurrency: 64,
        max_in_memory_items: 100,
        request_timeout_secs: 5,
        shutdown_drain_timeout: Duration::from_secs(15),
    };

    let res = rust_api::serve_unified_from_config(
        ItemRepo::in_memory(),
        &cfg,
        std::future::pending(),
    )
    .await;
    assert!(
        res.is_err(),
        "occupied gRPC port must fail serve_unified_from_config"
    );
    assert!(
        tokio::net::TcpStream::connect(("127.0.0.1", http_port))
            .await
            .is_err(),
        "HTTP listener must be released when gRPC bind fails"
    );
    drop(occupied_grpc);
}

#[tokio::test]
async fn serve_unified_propagates_early_grpc_error_and_closes_http_listener() {
    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = http_listener.local_addr().unwrap();

    let cfg = AppConfig {
        host: "127.0.0.1".to_string(),
        port: http_addr.port(),
        grpc_host: "127.0.0.1".to_string(),
        grpc_port: None,
        grpc_max_connections: 32,
        grpc_max_concurrent_streams: 16,
        initial_corpus_jsonl: None,
        allowed_origins: vec![],
        api_key: None,
        allow_unauthenticated_writes: false,
        max_concurrency: 64,
        max_in_memory_items: 100,
        request_timeout_secs: 5,
        shutdown_drain_timeout: Duration::from_secs(15),
    };

    // Custom incoming stream yields a fatal IO error after a brief delay so HTTP is already serving
    let (err_tx, err_rx) =
        tokio::sync::mpsc::channel::<std::io::Result<tokio::net::TcpStream>>(1);
    let failing_incoming = rust_api::grpc_service::tokio_stream::wrappers::ReceiverStream::new(err_rx);

    let server_handle = tokio::spawn(async move {
        rust_api::serve_unified_with_incoming(
            http_listener,
            Some(failing_incoming),
            ItemRepo::in_memory(),
            &cfg,
            std::future::pending(),
        )
        .await
    });

    // Wait until HTTP listener is actually up
    let mut ready = false;
    for _ in 0..50 {
        if tokio::net::TcpStream::connect(http_addr).await.is_ok() {
            ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(ready, "HTTP server should be listening before gRPC fails");

    // Inject fatal gRPC accept error by closing incoming stream (early unexpected gRPC exit)
    drop(err_tx);

    let res = tokio::time::timeout(Duration::from_secs(5), server_handle)
        .await
        .expect("serve_unified_with_incoming must exit quickly when gRPC ends early")
        .unwrap();
    assert!(
        res.is_err(),
        "early gRPC termination must return Err from serve_unified_with_incoming"
    );
    assert!(
        tokio::net::TcpStream::connect(http_addr).await.is_err(),
        "HTTP listener must be closed after early gRPC termination"
    );
}

async fn query_probe_json(http_addr: std::net::SocketAddr) -> Value {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = tokio::net::TcpStream::connect(http_addr).await.unwrap();
    stream
        .write_all(
            format!("GET /internal/probe HTTP/1.1\r\nHost: {http_addr}\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await
        .unwrap();
    let mut raw = String::new();
    stream.read_to_string(&mut raw).await.unwrap();
    let body = raw.split("\r\n\r\n").nth(1).unwrap();
    serde_json::from_str(body).unwrap()
}

async fn seed_real_arxiv(repo: &ItemRepo) {
    for (title, content) in REAL_ARXIV_PAPERS {
        repo.create(rust_api::domain::model::CreateItem {
            title: (*title).to_string(),
            content: (*content).to_string(),
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn serve_unified_drain_timeout_returns_ok_on_external_shutdown_with_stalled_grpc_client() {
    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = http_listener.local_addr().unwrap();
    let grpc_addr = grpc_listener.local_addr().unwrap();

    let repo = ItemRepo::in_memory_with_max_items(100);
    seed_real_arxiv(&repo).await;

    let drain_timeout = Duration::from_millis(250);
    let cfg = AppConfig {
        host: "127.0.0.1".to_string(),
        port: http_addr.port(),
        grpc_host: "127.0.0.1".to_string(),
        grpc_port: Some(grpc_addr.port()),
        grpc_max_connections: 32,
        grpc_max_concurrent_streams: 16,
        initial_corpus_jsonl: None,
        allowed_origins: vec![],
        api_key: None,
        allow_unauthenticated_writes: true,
        max_concurrency: 16,
        max_in_memory_items: 100,
        request_timeout_secs: 10,
        shutdown_drain_timeout: drain_timeout,
    };

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let server_handle = tokio::spawn(async move {
        serve_unified(http_listener, Some(grpc_listener), repo, &cfg, async move {
            let _ = shutdown_rx.await;
        })
        .await
    });

    // Shrink HTTP/2 stream/connection windows so the real arXiv stream stalls deterministically
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{grpc_addr}"))
        .unwrap()
        .initial_stream_window_size(Some(256))
        .initial_connection_window_size(Some(512))
        .connect()
        .await
        .unwrap();
    let mut client = ItemServiceClient::new(channel);
    let _stalled_stream = client
        .search_items_stream(GrpcRequest::new(SearchItemsRequest {
            query: "quantum graph cubes".to_string(),
            limit: 10,
        }))
        .await
        .unwrap()
        .into_inner();

    // Assert the stream is genuinely stalled on the server before triggering shutdown
    tokio::time::sleep(Duration::from_millis(60)).await;
    let probe = query_probe_json(http_addr).await;
    assert_eq!(
        probe["rif"].as_u64().unwrap(),
        1,
        "stalled gRPC stream must hold RIF == 1 before shutdown"
    );

    let shutdown_started = std::time::Instant::now();
    let _ = shutdown_tx.send(());
    let res = tokio::time::timeout(Duration::from_secs(3), server_handle)
        .await
        .expect("serve_unified must finish within drain timeout even with stalled client")
        .unwrap();
    let elapsed = shutdown_started.elapsed();

    assert!(
        res.is_ok(),
        "external shutdown exceeding drain timeout must still return Ok(()), got: {res:?}"
    );
    assert!(
        elapsed >= Duration::from_millis(200) && elapsed < Duration::from_secs(2),
        "expected drain to hit ~250ms timeout bound, elapsed={elapsed:?}"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn serve_unified_drain_timeout_preserves_err_on_loader_failure_with_stalled_grpc_client() {
    let fifo_path = temp_jsonl_path("stalled_loader_fifo");
    let status = std::process::Command::new("mkfifo")
        .arg(&fifo_path)
        .status()
        .expect("mkfifo must succeed on unix");
    assert!(status.success());

    // Open FIFO read+write so open() does not block and loader blocks waiting for input
    let mut fifo_writer = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&fifo_path)
        .unwrap();

    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = http_listener.local_addr().unwrap();
    let grpc_addr = grpc_listener.local_addr().unwrap();

    let repo = ItemRepo::in_memory_with_max_items(100);
    seed_real_arxiv(&repo).await;

    let drain_timeout = Duration::from_millis(250);
    let cfg = AppConfig {
        host: "127.0.0.1".to_string(),
        port: http_addr.port(),
        grpc_host: "127.0.0.1".to_string(),
        grpc_port: Some(grpc_addr.port()),
        grpc_max_connections: 32,
        grpc_max_concurrent_streams: 16,
        initial_corpus_jsonl: Some(fifo_path.clone()),
        allowed_origins: vec![],
        api_key: None,
        allow_unauthenticated_writes: true,
        max_concurrency: 16,
        max_in_memory_items: 100,
        request_timeout_secs: 10,
        shutdown_drain_timeout: drain_timeout,
    };

    let server_handle = tokio::spawn(async move {
        serve_unified(
            http_listener,
            Some(grpc_listener),
            repo,
            &cfg,
            std::future::pending(),
        )
        .await
    });

    // Attach a stalled gRPC reader while the corpus loader is waiting on the FIFO
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{grpc_addr}"))
        .unwrap()
        .initial_stream_window_size(Some(256))
        .initial_connection_window_size(Some(512))
        .connect()
        .await
        .unwrap();
    let mut client = ItemServiceClient::new(channel);
    let _stalled_stream = client
        .search_items_stream(GrpcRequest::new(SearchItemsRequest {
            query: "quantum graph cubes".to_string(),
            limit: 10,
        }))
        .await
        .unwrap()
        .into_inner();

    tokio::time::sleep(Duration::from_millis(60)).await;
    let probe = query_probe_json(http_addr).await;
    assert_eq!(
        probe["rif"].as_u64().unwrap(),
        1,
        "stalled gRPC stream must hold RIF == 1 before loader failure"
    );

    // Trigger deterministic corpus parse failure now that the gRPC client is stalled
    let fail_started = std::time::Instant::now();
    {
        use std::io::Write;
        fifo_writer.write_all(b"{invalid json}\n").unwrap();
        fifo_writer.flush().unwrap();
    }
    drop(fifo_writer);

    let res = tokio::time::timeout(Duration::from_secs(3), server_handle)
        .await
        .expect("serve_unified must finish within drain timeout on loader failure")
        .unwrap();
    let elapsed = fail_started.elapsed();
    let _ = std::fs::remove_file(&fifo_path);

    let err = res.expect_err("loader failure must preserve original Err even after drain timeout");
    assert!(
        err.to_string().contains("Invalid JSON"),
        "expected original loader BadRequest error, got: {err}"
    );
    assert!(
        elapsed >= Duration::from_millis(200) && elapsed < Duration::from_secs(2),
        "expected drain to hit ~250ms timeout bound, elapsed={elapsed:?}"
    );
}

#[tokio::test]
async fn serve_unified_exits_immediately_without_waiting_for_drain_timeout_when_idle() {
    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = http_listener.local_addr().unwrap();
    let grpc_addr = grpc_listener.local_addr().unwrap();

    let cfg = AppConfig {
        host: "127.0.0.1".to_string(),
        port: http_addr.port(),
        grpc_host: "127.0.0.1".to_string(),
        grpc_port: Some(grpc_addr.port()),
        grpc_max_connections: 32,
        grpc_max_concurrent_streams: 16,
        initial_corpus_jsonl: None,
        allowed_origins: vec![],
        api_key: None,
        allow_unauthenticated_writes: true,
        max_concurrency: 16,
        max_in_memory_items: 100,
        request_timeout_secs: 10,
        shutdown_drain_timeout: Duration::from_secs(10),
    };

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let server_handle = tokio::spawn(async move {
        serve_unified(
            http_listener,
            Some(grpc_listener),
            ItemRepo::in_memory(),
            &cfg,
            async move {
                let _ = shutdown_rx.await;
            },
        )
        .await
    });

    // Verify server is up and then close client cleanly so no stalled connections remain
    let probe = query_probe_json(http_addr).await;
    assert_eq!(probe["rif"].as_u64().unwrap(), 0);

    let started = std::time::Instant::now();
    let _ = shutdown_tx.send(());
    let res = tokio::time::timeout(Duration::from_secs(3), server_handle)
        .await
        .expect("idle server must exit quickly")
        .unwrap();
    let elapsed = started.elapsed();

    assert!(res.is_ok());
    assert!(
        elapsed < Duration::from_secs(2),
        "idle server must not wait for 10s drain timeout, elapsed={elapsed:?}"
    );
}

#[tokio::test]
async fn serve_unified_from_config_binds_localhost_hostname() {
    let http_probe = TcpListener::bind("localhost:0").await.unwrap();
    let http_port = http_probe.local_addr().unwrap().port();
    drop(http_probe);

    let grpc_probe = TcpListener::bind("localhost:0").await.unwrap();
    let grpc_port = grpc_probe.local_addr().unwrap().port();
    drop(grpc_probe);

    let cfg = AppConfig {
        host: "localhost".to_string(),
        port: http_port,
        grpc_host: "localhost".to_string(),
        grpc_port: Some(grpc_port),
        grpc_max_connections: 32,
        grpc_max_concurrent_streams: 16,
        initial_corpus_jsonl: None,
        allowed_origins: vec![],
        api_key: None,
        allow_unauthenticated_writes: true,
        max_concurrency: 16,
        max_in_memory_items: 100,
        request_timeout_secs: 5,
        shutdown_drain_timeout: Duration::from_secs(5),
    };

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let server_cfg = cfg.clone();
    let server_handle = tokio::spawn(async move {
        rust_api::serve_unified_from_config(ItemRepo::in_memory(), &server_cfg, async move {
            let _ = shutdown_rx.await;
        })
        .await
    });

    let mut grpc_client = None;
    for _ in 0..50 {
        if let Ok(c) = ItemServiceClient::connect(format!("http://localhost:{grpc_port}")).await {
            grpc_client = Some(c);
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let mut grpc_client = grpc_client.expect("gRPC client connects to localhost");
    let grpc_err = grpc_client
        .get_item(GrpcRequest::new(GetItemRequest {
            id: "00000000-0000-0000-0000-000000000000".to_string(),
        }))
        .await
        .expect_err("NotFound expected");
    assert_eq!(grpc_err.code(), tonic::Code::NotFound);

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut http_stream = tokio::net::TcpStream::connect(("localhost", http_port))
        .await
        .unwrap();
    http_stream
        .write_all(
            format!("GET /health HTTP/1.1\r\nHost: localhost:{http_port}\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await
        .unwrap();
    let mut raw = String::new();
    http_stream.read_to_string(&mut raw).await.unwrap();
    assert!(raw.starts_with("HTTP/1.1 200 OK"));

    let _ = shutdown_tx.send(());
    tokio::time::timeout(Duration::from_secs(3), server_handle)
        .await
        .expect("localhost unified server must shut down cleanly")
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn load_corpus_without_arxiv_id_is_deterministic_across_reloads() {
    let path = temp_jsonl_path("no_arxiv_id");
    let mut out = String::new();
    for (title, content) in REAL_ARXIV_PAPERS {
        let line = json!({
            "title": title,
            "content": content,
        });
        out.push_str(&line.to_string());
        out.push('\n');
    }
    std::fs::write(&path, out).unwrap();

    let repo_a = ItemRepo::in_memory();
    let repo_b = ItemRepo::in_memory();
    let stats_a = load_corpus_jsonl(&repo_a, &path, 2).await.unwrap();
    let stats_b = load_corpus_jsonl(&repo_b, &path, 4).await.unwrap();
    let _ = std::fs::remove_file(&path);

    assert_eq!(stats_a.loaded_docs, 5);
    assert_eq!(stats_b.loaded_docs, 5);

    let page_a = repo_a
        .find_page(rust_api::domain::model::PageQuery::try_new(Some(10), None).unwrap())
        .await
        .unwrap();
    let page_b = repo_b
        .find_page(rust_api::domain::model::PageQuery::try_new(Some(10), None).unwrap())
        .await
        .unwrap();
    let ids_a: Vec<uuid::Uuid> = page_a.items.iter().map(|it| it.id).collect();
    let ids_b: Vec<uuid::Uuid> = page_b.items.iter().map(|it| it.id).collect();
    assert_eq!(ids_a, ids_b);
    assert!(page_a
        .items
        .iter()
        .all(|it| it.created_at == jiff::Timestamp::UNIX_EPOCH));
}

#[tokio::test]
async fn load_corpus_reports_batch_line_range_and_id_on_duplicate() {
    let path = temp_jsonl_path("dup_err");
    let dup_id = "0704.0001";
    let expected_uuid = uuid::Uuid::new_v5(
        &uuid::Uuid::NAMESPACE_URL,
        format!("https://arxiv.org/abs/{dup_id}").as_bytes(),
    );
    let mut out = String::new();
    for (idx, (title, content)) in REAL_ARXIV_PAPERS[..2].iter().enumerate() {
        let line = json!({
            "arxiv_id": format!("0704.000{}", idx + 1),
            "title": title,
            "content": content,
        });
        out.push_str(&line.to_string());
        out.push('\n');
    }
    let dup_line = json!({
        "arxiv_id": dup_id,
        "title": REAL_ARXIV_PAPERS[0].0,
        "content": REAL_ARXIV_PAPERS[0].1,
    });
    out.push_str(&dup_line.to_string());
    out.push('\n');
    std::fs::write(&path, out).unwrap();

    let repo = ItemRepo::in_memory();
    let err = load_corpus_jsonl(&repo, &path, 2).await.unwrap_err();
    let _ = std::fs::remove_file(&path);

    let msg = err.to_string();
    assert!(msg.contains("3..=3"), "expected line range 3..=3, got: {msg}");
    assert!(
        msg.contains(&expected_uuid.to_string()),
        "expected duplicate UUID {expected_uuid}, got: {msg}"
    );
    assert_eq!(repo.len(), 2);
    assert!(!repo.is_ready());
}

#[tokio::test]
async fn corpus_load_then_api_create_and_delete_reflect_in_search() {
    let path = temp_jsonl_path("crud_search");
    write_real_arxiv_jsonl(&path);

    let repo = ItemRepo::in_memory();
    let stats = load_corpus_jsonl(&repo, &path, 2).await.unwrap();
    let _ = std::fs::remove_file(&path);
    assert_eq!(stats.loaded_docs, 5);

    let cfg = AppConfig {
        host: "127.0.0.1".to_string(),
        port: 0,
        grpc_host: "127.0.0.1".to_string(),
        grpc_port: None,
        grpc_max_connections: 32,
        grpc_max_concurrent_streams: 16,
        initial_corpus_jsonl: None,
        allowed_origins: vec![],
        api_key: None,
        allow_unauthenticated_writes: false,
        max_concurrency: 64,
        max_in_memory_items: 1_000,
        request_timeout_secs: 5,
        shutdown_drain_timeout: Duration::from_secs(15),
    };
    let app = create_router(repo, &cfg, WritePolicy::AllowAll);

    // Pick a corpus doc matching "diphoton" to delete
    let corpus_id = uuid::Uuid::new_v5(
        &uuid::Uuid::NAMESPACE_URL,
        b"https://arxiv.org/abs/0704.0001",
    );
    let del_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("DELETE")
                .uri(format!("/api/items/{corpus_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(del_res.status(), StatusCode::NO_CONTENT);

    // Add a new paper via REST API with unique searchable token
    let create_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/items")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "title": REAL_ARXIV_PAPERS[0].0,
                        "content": REAL_ARXIV_PAPERS[0].1
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(create_res.status(), StatusCode::CREATED);
    let created_bytes = create_res.into_body().collect().await.unwrap().to_bytes();
    let created_json: Value = serde_json::from_slice(&created_bytes).unwrap();
    let new_id = created_json["id"].as_str().unwrap().to_string();

    // Search for "diphoton": deleted corpus doc must be absent, new API doc must be present
    let search_res = app
        .oneshot(
            Request::builder()
                .uri("/api/items/search?q=diphoton&limit=10")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(search_res.status(), StatusCode::OK);
    let search_bytes = search_res.into_body().collect().await.unwrap().to_bytes();
    let search_json: Value = serde_json::from_slice(&search_bytes).unwrap();
    let hit_ids: Vec<&str> = search_json
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h["item"]["id"].as_str().unwrap())
        .collect();
    assert!(!hit_ids.contains(&corpus_id.to_string().as_str()));
    assert!(hit_ids.contains(&new_id.as_str()));
}

#[cfg(unix)]
#[test]
fn rust_api_binary_exits_zero_on_sigint_and_sigterm() {
    use std::io::{BufRead, BufReader};
    use std::process::{Child, Command, Stdio};

    struct KillOnDrop(Option<Child>);
    impl Drop for KillOnDrop {
        fn drop(&mut self) {
            if let Some(mut c) = self.0.take() {
                let _ = c.kill();
                let _ = c.wait();
            }
        }
    }

    let bin = env!("CARGO_BIN_EXE_rust-api");
    for sig in ["INT", "TERM"] {
        let mut child = Command::new(bin)
            .env("HOST", "127.0.0.1")
            .env("PORT", "0")
            .env("GRPC_PORT", "0")
            .env("RUST_LOG", "rust_api=info")
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn rust-api binary");
        let pid = child.id().to_string();
        let stdout = child.stdout.take().expect("piped stdout");
        let mut guard = KillOnDrop(Some(child));

        let mut ready = false;
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        while reader.read_line(&mut line).expect("read stdout") > 0 {
            if line.contains("HTTP server listening on") {
                ready = true;
                break;
            }
            line.clear();
        }
        assert!(ready, "rust-api did not become ready before SIG{sig}");

        let kill_status = Command::new("kill")
            .args(["-s", sig, &pid])
            .status()
            .expect("send signal");
        assert!(kill_status.success());

        let child_ref = guard.0.as_mut().unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        let status = loop {
            if let Some(st) = child_ref.try_wait().expect("try_wait") {
                guard.0.take();
                break st;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "rust-api did not exit within 5s after SIG{sig}"
            );
            std::thread::sleep(Duration::from_millis(25));
        };
        assert_eq!(status.code(), Some(0), "expected exit 0 on SIG{sig}, got {status:?}");
    }
}
