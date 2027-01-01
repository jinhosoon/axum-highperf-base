use std::sync::Arc;
use std::time::Duration;

use domain::{error::AppError, LoadTracker, WritePolicy};
use grpc_service::{
    app_error_to_status, pb, pb::item_service_client::ItemServiceClient, serve_grpc,
    serve_grpc_with_listener, spawn_grpc_server, spawn_grpc_server_with_config, GrpcServerConfig,
    MAX_GRPC_MESSAGE_BYTES,
};
use search_core::SearchEngine;
use test_support::fixtures::REAL_ARXIV_PAPERS;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tonic::{metadata::MetadataValue, transport::Endpoint, Code};

struct AbortOnDrop(JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn connect_test_client() -> (ItemServiceClient<tonic::transport::Channel>, AbortOnDrop) {
    let (addr, handle) = spawn_grpc_server(SearchEngine::new(), WritePolicy::AllowAll)
        .await
        .expect("gRPC server binds");
    let client = ItemServiceClient::connect(format!("http://{addr}"))
        .await
        .expect("gRPC client connects");
    (client, AbortOnDrop(handle))
}

#[tokio::test]
async fn grpc_unary_crud_and_not_found_work() {
    let (mut client, _server) = connect_test_client().await;

    let created = client
        .create_item(pb::CreateItemRequest {
            title: "Tonic Paper".to_string(),
            content: "Unary CRUD over HTTP/2 Protobuf".to_string(),
        })
        .await
        .expect("create succeeds")
        .into_inner();
    assert_eq!(created.title, "Tonic Paper");

    let fetched = client
        .get_item(pb::GetItemRequest {
            id: created.id.clone(),
        })
        .await
        .expect("get succeeds")
        .into_inner();
    assert_eq!(fetched.id, created.id);
    assert_eq!(fetched.content, "Unary CRUD over HTTP/2 Protobuf");

    let deleted = client
        .delete_item(pb::DeleteItemRequest {
            id: created.id.clone(),
        })
        .await
        .expect("delete succeeds")
        .into_inner();
    assert!(deleted.deleted);

    let err = client
        .get_item(pb::GetItemRequest { id: created.id })
        .await
        .expect_err("deleted item returns NotFound");
    assert_eq!(err.code(), Code::NotFound);

    let delete_missing_err = client
        .delete_item(pb::DeleteItemRequest {
            id: "00000000-0000-0000-0000-000000000000".to_string(),
        })
        .await
        .expect_err("deleting nonexistent item returns NotFound");
    assert_eq!(delete_missing_err.code(), Code::NotFound);
}

#[tokio::test]
async fn grpc_validation_errors_map_to_invalid_argument() {
    let (mut client, _server) = connect_test_client().await;

    let empty_title_err = client
        .create_item(pb::CreateItemRequest {
            title: "   ".to_string(),
            content: "Valid content".to_string(),
        })
        .await
        .expect_err("empty title rejected");
    assert_eq!(empty_title_err.code(), Code::InvalidArgument);

    let bad_uuid_err = client
        .get_item(pb::GetItemRequest {
            id: "not-a-uuid".to_string(),
        })
        .await
        .expect_err("malformed UUID rejected");
    assert_eq!(bad_uuid_err.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn grpc_bm25_server_streaming_returns_ranked_results() {
    let (mut client, _server) = connect_test_client().await;

    let docs = [
        (
            "Autonomous Science gRPC BM25 Engine",
            "Okapi BM25 ranking streamed via tonic server streaming",
        ),
        (
            "General Backend Study",
            "Passing note mentioning grpc once without deep focus",
        ),
        (
            "Kubernetes Argo CD Notes",
            "GitOps deployment manifests and HPA scaling",
        ),
    ];

    for (title, content) in docs {
        client
            .create_item(pb::CreateItemRequest {
                title: title.to_string(),
                content: content.to_string(),
            })
            .await
            .expect("seed create succeeds");
    }

    let mut stream = client
        .search_items_stream(pb::SearchItemsRequest {
            query: "grpc bm25".to_string(),
            limit: 5,
        })
        .await
        .expect("stream opens")
        .into_inner();

    let mut hits = Vec::new();
    while let Some(reply) = stream.message().await.expect("stream item reads") {
        hits.push(reply);
    }

    assert_eq!(hits.len(), 2);
    let top_title = hits[0]
        .item
        .as_ref()
        .expect("item field present")
        .title
        .as_str();
    assert_eq!(top_title, "Autonomous Science gRPC BM25 Engine");
    assert!(hits[0].score > hits[1].score);

    let empty_q_err = client
        .search_items_stream(pb::SearchItemsRequest {
            query: "   ".to_string(),
            limit: 5,
        })
        .await
        .expect_err("empty search query returns InvalidArgument");
    assert_eq!(empty_q_err.code(), Code::InvalidArgument);
}

#[test]
fn app_error_to_status_maps_all_variants_and_masks_internal() {
    assert_eq!(
        app_error_to_status(AppError::BadRequest("bad".into())).code(),
        Code::InvalidArgument
    );
    assert_eq!(
        app_error_to_status(AppError::NotFound("missing".into())).code(),
        Code::NotFound
    );
    assert_eq!(
        app_error_to_status(AppError::Unauthorized("unauth".into())).code(),
        Code::Unauthenticated
    );
    assert_eq!(
        app_error_to_status(AppError::TooManyRequests("busy".into())).code(),
        Code::ResourceExhausted
    );
    let internal = app_error_to_status(AppError::Internal("db secret leaked".into()));
    assert_eq!(internal.code(), Code::Internal);
    assert_eq!(internal.message(), "Internal server error");
}

#[tokio::test]
async fn serve_grpc_handles_requests_and_graceful_shutdown() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral port");
    let addr = listener.local_addr().unwrap();

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let cfg = GrpcServerConfig::new(WritePolicy::AllowAll, LoadTracker::new(64));
    let server_handle = tokio::spawn(async move {
        serve_grpc_with_listener(listener, SearchEngine::new(), cfg, async move {
            let _ = shutdown_rx.await;
        })
        .await
        .expect("serve_grpc_with_listener exits cleanly on shutdown");
    });

    let mut client = None;
    for _ in 0..20 {
        if let Ok(c) = ItemServiceClient::connect(format!("http://{addr}")).await {
            client = Some(c);
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    let mut client = client.expect("connect to serve_grpc endpoint");
    let created = client
        .create_item(pb::CreateItemRequest {
            title: REAL_ARXIV_PAPERS[4].0.to_string(),
            content: REAL_ARXIV_PAPERS[4].1.to_string(),
        })
        .await
        .expect("create over serve_grpc succeeds")
        .into_inner();
    assert_eq!(created.title, REAL_ARXIV_PAPERS[4].0);

    let _ = shutdown_tx.send(());
    server_handle.await.expect("serve_grpc task joins cleanly");
}

#[tokio::test]
async fn grpc_write_rpcs_enforce_require_key_deny_all_and_allow_all() {
    // 1. RequireKey policy
    let (addr, handle) = spawn_grpc_server(
        SearchEngine::new(),
        WritePolicy::RequireKey(Arc::from("grpc-secret-key")),
    )
    .await
    .expect("gRPC server binds");
    let _server = AbortOnDrop(handle);
    let mut client = ItemServiceClient::connect(format!("http://{addr}"))
        .await
        .expect("gRPC client connects");

    let missing_err = client
        .create_item(pb::CreateItemRequest {
            title: "Unauthorized Write".to_string(),
            content: "Must be rejected without API key".to_string(),
        })
        .await
        .expect_err("create without API key must fail");
    assert_eq!(missing_err.code(), Code::Unauthenticated);

    let mut wrong_req = tonic::Request::new(pb::CreateItemRequest {
        title: "Wrong Key Write".to_string(),
        content: "Must be rejected with wrong key".to_string(),
    });
    wrong_req
        .metadata_mut()
        .insert("x-api-key", MetadataValue::from_static("wrong-key"));
    let wrong_err = client
        .create_item(wrong_req)
        .await
        .expect_err("create with wrong API key must fail");
    assert_eq!(wrong_err.code(), Code::Unauthenticated);

    let mut valid_create = tonic::Request::new(pb::CreateItemRequest {
        title: REAL_ARXIV_PAPERS[0].0.to_string(),
        content: REAL_ARXIV_PAPERS[0].1.to_string(),
    });
    valid_create
        .metadata_mut()
        .insert("x-api-key", MetadataValue::from_static("grpc-secret-key"));
    let created = client
        .create_item(valid_create)
        .await
        .expect("create with valid x-api-key succeeds")
        .into_inner();

    let fetched = client
        .get_item(pb::GetItemRequest {
            id: created.id.clone(),
        })
        .await
        .expect("get_item works without API key")
        .into_inner();
    assert_eq!(fetched.id, created.id);

    let mut stream = client
        .search_items_stream(pb::SearchItemsRequest {
            query: "diphoton".to_string(),
            limit: 5,
        })
        .await
        .expect("search_items_stream works without API key")
        .into_inner();
    let first_hit = stream
        .message()
        .await
        .expect("stream reply")
        .expect("search hit present");
    assert_eq!(first_hit.item.unwrap().id, created.id);

    let del_missing = client
        .delete_item(pb::DeleteItemRequest {
            id: created.id.clone(),
        })
        .await
        .expect_err("delete without API key must fail");
    assert_eq!(del_missing.code(), Code::Unauthenticated);

    let mut valid_delete = tonic::Request::new(pb::DeleteItemRequest {
        id: created.id.clone(),
    });
    valid_delete.metadata_mut().insert(
        "authorization",
        MetadataValue::from_static("Bearer grpc-secret-key"),
    );
    let deleted = client
        .delete_item(valid_delete)
        .await
        .expect("delete with Bearer API key succeeds")
        .into_inner();
    assert!(deleted.deleted);

    // 2. DenyAll policy (even on loopback 127.0.0.1:0)
    let (deny_addr, deny_handle) = spawn_grpc_server(SearchEngine::new(), WritePolicy::DenyAll)
        .await
        .expect("deny-all gRPC server binds");
    let _deny_server = AbortOnDrop(deny_handle);
    let mut deny_client = ItemServiceClient::connect(format!("http://{deny_addr}"))
        .await
        .expect("connect deny-all server");

    let deny_create = deny_client
        .create_item(pb::CreateItemRequest {
            title: "Blocked".to_string(),
            content: "Loopback must still fail closed under DenyAll".to_string(),
        })
        .await
        .expect_err("DenyAll rejects CreateItem");
    assert_eq!(deny_create.code(), Code::Unauthenticated);

    let deny_delete = deny_client
        .delete_item(pb::DeleteItemRequest {
            id: "00000000-0000-0000-0000-000000000000".to_string(),
        })
        .await
        .expect_err("DenyAll rejects DeleteItem");
    assert_eq!(deny_delete.code(), Code::Unauthenticated);

    // Read RPCs remain allowed under DenyAll
    let read_missing = deny_client
        .get_item(pb::GetItemRequest {
            id: "00000000-0000-0000-0000-000000000000".to_string(),
        })
        .await
        .expect_err("read reaches store and returns NotFound");
    assert_eq!(read_missing.code(), Code::NotFound);
}

#[tokio::test]
async fn grpc_enforces_64kib_decode_limit_and_rif_admission() {
    let engine = SearchEngine::new();
    let (addr, handle) = spawn_grpc_server(engine.clone(), WritePolicy::AllowAll)
        .await
        .expect("gRPC server binds");
    let _server = AbortOnDrop(handle);
    let mut client = ItemServiceClient::connect(format!("http://{addr}"))
        .await
        .expect("connect");

    // 1. >64 KiB request message rejected by tonic max_decoding_message_size
    let oversized_err = client
        .create_item(pb::CreateItemRequest {
            title: "Oversized".to_string(),
            content: "x".repeat(MAX_GRPC_MESSAGE_BYTES + 1024),
        })
        .await
        .expect_err("oversized protobuf message must be rejected");
    assert_eq!(oversized_err.code(), Code::OutOfRange);

    // 2. Saturated LoadTracker (max_rif = 0) rejects with ResourceExhausted
    let saturated_tracker = LoadTracker::new(0);
    let cfg = GrpcServerConfig::new(WritePolicy::AllowAll, saturated_tracker.clone());
    let (sat_addr, sat_handle) = spawn_grpc_server_with_config(SearchEngine::new(), cfg)
        .await
        .expect("saturated server binds");
    let _sat_server = AbortOnDrop(sat_handle);
    let mut sat_client = ItemServiceClient::connect(format!("http://{sat_addr}"))
        .await
        .expect("connect saturated");

    let shed_err = sat_client
        .get_item(pb::GetItemRequest {
            id: "00000000-0000-0000-0000-000000000000".to_string(),
        })
        .await
        .expect_err("saturated RIF must shed");
    assert_eq!(shed_err.code(), Code::ResourceExhausted);
    assert!(saturated_tracker.snapshot().shed_total >= 1);
}

#[tokio::test]
async fn grpc_global_connection_semaphore_caps_concurrent_connections() {
    let tracker = LoadTracker::new(16);
    let mut cfg = GrpcServerConfig::new(WritePolicy::AllowAll, tracker);
    cfg.max_connections = 1;
    let (addr, handle) = spawn_grpc_server_with_config(SearchEngine::new(), cfg)
        .await
        .expect("bounded-conn gRPC server binds");
    let _server = AbortOnDrop(handle);

    let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
    let ch1 = endpoint.connect().await.expect("first connection accepted");
    let mut c1 = ItemServiceClient::new(ch1.clone());
    let _ = c1
        .get_item(pb::GetItemRequest {
            id: "00000000-0000-0000-0000-000000000000".to_string(),
        })
        .await;

    // Second client connects into OS backlog; RPC cannot complete while ch1 holds the sole permit
    let mut c2 = ItemServiceClient::new(endpoint.connect_lazy());
    let blocked = tokio::time::timeout(
        Duration::from_millis(150),
        c2.get_item(pb::GetItemRequest {
            id: "00000000-0000-0000-0000-000000000000".to_string(),
        }),
    )
    .await;
    assert!(
        blocked.is_err(),
        "second connection should wait in listen backlog while max_connections=1 is occupied"
    );

    // Dropping the first connection releases the permit and unblocks the second client
    drop(c1);
    drop(ch1);
    let after_release = tokio::time::timeout(
        Duration::from_secs(2),
        c2.get_item(pb::GetItemRequest {
            id: "00000000-0000-0000-0000-000000000000".to_string(),
        }),
    )
    .await
    .expect("second connection completes after permit release")
    .expect_err("returns NotFound once admitted");
    assert_eq!(after_release.code(), Code::NotFound);
}

#[tokio::test]
async fn grpc_stalled_search_stream_releases_rif_and_emits_deadline_exceeded() {
    let engine = SearchEngine::new();
    for (title, content) in REAL_ARXIV_PAPERS {
        domain::port::ItemRepository::create(
            &engine,
            domain::model::CreateItem {
                title: (*title).to_string(),
                content: (*content).to_string(),
            },
        )
        .await
        .expect("seed real arxiv paper");
    }

    let tracker = LoadTracker::new(8);
    let mut cfg = GrpcServerConfig::new(WritePolicy::AllowAll, tracker.clone());
    cfg.request_timeout = Duration::from_millis(250);
    let (addr, handle) = spawn_grpc_server_with_config(engine, cfg)
        .await
        .expect("deadline server binds");
    let _server = AbortOnDrop(handle);

    // Shrink client HTTP/2 windows so real arXiv papers (~5 KiB) deterministically stall flow control
    let channel = Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .initial_stream_window_size(Some(256))
        .initial_connection_window_size(Some(512))
        .connect()
        .await
        .expect("connect with tiny h2 window");
    let mut client = ItemServiceClient::new(channel);

    let mut stream = client
        .search_items_stream(pb::SearchItemsRequest {
            query: "quantum graph cubes".to_string(),
            limit: 10,
        })
        .await
        .expect("stream headers received")
        .into_inner();

    // ① Before deadline: flow-control stall keeps GuardedSearchStream alive (rif == 1)
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert_eq!(
        tracker.snapshot().rif,
        1,
        "stalled stream must hold its RIF slot before deadline"
    );

    // ② After deadline (without client reading): watcher timer releases RIF back to 0
    tokio::time::sleep(Duration::from_millis(320)).await;
    assert_eq!(
        tracker.snapshot().rif,
        0,
        "deadline watcher must release RIF slot even while client stops reading"
    );

    // ③ When client finally drains, it receives DeadlineExceeded instead of silent EOF
    let mut saw_deadline = false;
    while let Some(res) = stream.message().await.transpose() {
        match res {
            Ok(_) => {}
            Err(status) => {
                assert_eq!(status.code(), Code::DeadlineExceeded);
                saw_deadline = true;
                break;
            }
        }
    }
    assert!(
        saw_deadline,
        "truncated stream must surface DeadlineExceeded rather than normal EOF"
    );
    assert_eq!(tracker.snapshot().rif, 0);
}

#[tokio::test]
async fn grpc_completed_stream_does_not_false_positive_deadline_after_last_item() {
    let engine = SearchEngine::new();
    domain::port::ItemRepository::create(
        &engine,
        domain::model::CreateItem {
            title: REAL_ARXIV_PAPERS[0].0.to_string(),
            content: REAL_ARXIV_PAPERS[0].1.to_string(),
        },
    )
    .await
    .expect("seed 1 paper");

    let tracker = LoadTracker::new(8);
    let mut cfg = GrpcServerConfig::new(WritePolicy::AllowAll, tracker.clone());
    cfg.request_timeout = Duration::from_millis(180);
    let (addr, handle) = spawn_grpc_server_with_config(engine, cfg)
        .await
        .expect("server binds");
    let _server = AbortOnDrop(handle);

    let mut client = ItemServiceClient::connect(format!("http://{addr}"))
        .await
        .expect("connect");

    let mut stream = client
        .search_items_stream(pb::SearchItemsRequest {
            query: "diphoton".to_string(),
            limit: 5,
        })
        .await
        .expect("stream opens")
        .into_inner();

    let first = stream.message().await.expect("first item ok");
    assert!(first.is_some());
    // Wait past deadline before reading EOF
    tokio::time::sleep(Duration::from_millis(250)).await;
    let eof = stream
        .message()
        .await
        .expect("EOF after all items delivered must not report DeadlineExceeded");
    assert!(eof.is_none());
    assert_eq!(tracker.snapshot().rif, 0);
}

#[tokio::test]
async fn serve_grpc_with_listener_bounds_drain_timeout_with_stalled_client() {
    let engine = SearchEngine::new();
    for (title, content) in REAL_ARXIV_PAPERS {
        domain::port::ItemRepository::create(
            &engine,
            domain::model::CreateItem {
                title: (*title).to_string(),
                content: (*content).to_string(),
            },
        )
        .await
        .expect("seed real arxiv paper");
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let tracker = LoadTracker::new(8);
    let mut cfg = GrpcServerConfig::new(WritePolicy::AllowAll, tracker.clone());
    cfg.request_timeout = Duration::from_secs(10);
    cfg.shutdown_drain_timeout = Duration::from_millis(250);

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let server_handle = tokio::spawn(async move {
        serve_grpc_with_listener(listener, engine, cfg, async move {
            let _ = shutdown_rx.await;
        })
        .await
    });

    let channel = Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .initial_stream_window_size(Some(256))
        .initial_connection_window_size(Some(512))
        .connect()
        .await
        .expect("connect with tiny h2 window");
    let mut client = ItemServiceClient::new(channel);
    let _stalled = client
        .search_items_stream(pb::SearchItemsRequest {
            query: "quantum graph cubes".to_string(),
            limit: 10,
        })
        .await
        .expect("stream headers received")
        .into_inner();

    tokio::time::sleep(Duration::from_millis(60)).await;
    assert_eq!(
        tracker.snapshot().rif,
        1,
        "stalled stream must hold RIF == 1 before standalone gRPC shutdown"
    );

    let started = std::time::Instant::now();
    let _ = shutdown_tx.send(());
    let res = tokio::time::timeout(Duration::from_secs(3), server_handle)
        .await
        .expect("standalone gRPC server must finish within drain timeout")
        .unwrap();
    let elapsed = started.elapsed();

    assert!(res.is_ok(), "standalone drain timeout must return Ok(()), got: {res:?}");
    assert!(
        elapsed >= Duration::from_millis(200) && elapsed < Duration::from_secs(2),
        "expected ~250ms drain bound, elapsed={elapsed:?}"
    );
}

#[tokio::test]
async fn grpc_max_connection_age_reclaims_stalled_connection_slot() {
    let engine = SearchEngine::new();
    for (title, content) in REAL_ARXIV_PAPERS {
        domain::port::ItemRepository::create(
            &engine,
            domain::model::CreateItem {
                title: (*title).to_string(),
                content: (*content).to_string(),
            },
        )
        .await
        .expect("seed real arxiv paper");
    }

    let tracker = LoadTracker::new(8);
    let mut cfg = GrpcServerConfig::new(WritePolicy::AllowAll, tracker.clone());
    cfg.max_connections = 1;
    cfg.max_connection_age = Duration::from_millis(120);
    cfg.max_connection_age_grace = Duration::from_millis(80);
    cfg.request_timeout = Duration::from_secs(10);

    let (addr, handle) = spawn_grpc_server_with_config(engine, cfg)
        .await
        .expect("bounded-age server binds");
    let _server = AbortOnDrop(handle);

    let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
    let ch1 = endpoint
        .clone()
        .initial_stream_window_size(Some(256))
        .initial_connection_window_size(Some(512))
        .connect()
        .await
        .expect("client1 connects");
    let mut c1 = ItemServiceClient::new(ch1.clone());
    let _stalled = c1
        .search_items_stream(pb::SearchItemsRequest {
            query: "quantum graph cubes".to_string(),
            limit: 10,
        })
        .await
        .expect("stream headers received")
        .into_inner();

    tokio::time::sleep(Duration::from_millis(40)).await;
    assert_eq!(
        tracker.snapshot().rif,
        1,
        "client1 must hold both RIF slot and the sole connection permit"
    );

    // Without dropping client1, client2 succeeds once age + grace (~200ms) force-closes client1
    let mut c2 = ItemServiceClient::new(endpoint.connect_lazy());
    let err = tokio::time::timeout(
        Duration::from_secs(2),
        c2.get_item(pb::GetItemRequest {
            id: "00000000-0000-0000-0000-000000000000".to_string(),
        }),
    )
    .await
    .expect("client2 must succeed after max_connection_age + grace reclaims permit")
    .expect_err("returns NotFound once admitted");
    assert_eq!(err.code(), Code::NotFound);
}

#[tokio::test]
async fn serve_grpc_binds_localhost_hostname() {
    let probe = TcpListener::bind("localhost:0").await.unwrap();
    let port = probe.local_addr().unwrap().port();
    drop(probe);

    let cfg = GrpcServerConfig::new(WritePolicy::AllowAll, LoadTracker::new(8));
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let bind_addr = format!("localhost:{port}");
    let handle = tokio::spawn(async move {
        serve_grpc(bind_addr, SearchEngine::new(), cfg, async move {
            let _ = shutdown_rx.await;
        })
        .await
    });

    let mut client = None;
    for _ in 0..50 {
        if let Ok(c) = ItemServiceClient::connect(format!("http://localhost:{port}")).await {
            client = Some(c);
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let mut client = client.expect("connect to gRPC bound with localhost hostname");
    let err = client
        .get_item(pb::GetItemRequest {
            id: "00000000-0000-0000-0000-000000000000".to_string(),
        })
        .await
        .expect_err("NotFound expected");
    assert_eq!(err.code(), Code::NotFound);

    let _ = shutdown_tx.send(());
    tokio::time::timeout(Duration::from_secs(3), handle)
        .await
        .expect("localhost gRPC shuts down cleanly")
        .unwrap()
        .unwrap();
}

#[cfg(unix)]
#[test]
fn grpc_service_binary_exits_zero_on_sigint_and_sigterm() {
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

    let bin = env!("CARGO_BIN_EXE_grpc-service");
    for sig in ["INT", "TERM"] {
        let mut child = Command::new(bin)
            .env("GRPC_HOST", "127.0.0.1")
            .env("GRPC_PORT", "0")
            .env("RUST_LOG", "grpc_service=info")
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn grpc-service binary");
        let pid = child.id().to_string();
        let stdout = child.stdout.take().expect("piped stdout");
        let mut guard = KillOnDrop(Some(child));

        let mut ready = false;
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        while reader.read_line(&mut line).expect("read stdout") > 0 {
            if line.contains("gRPC server listening") {
                ready = true;
                break;
            }
            line.clear();
        }
        assert!(ready, "grpc-service did not become ready before SIG{sig}");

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
                "grpc-service did not exit within 5s after SIG{sig}"
            );
            std::thread::sleep(Duration::from_millis(25));
        };
        assert_eq!(status.code(), Some(0), "expected exit 0 on SIG{sig}, got {status:?}");
    }
}
