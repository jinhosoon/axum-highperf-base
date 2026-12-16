use grpc_service::{
    app_error_to_status, pb, pb::item_service_client::ItemServiceClient,
    serve_grpc_with_listener, spawn_grpc_server,
};
use rust_api::{
    domain::{
        error::AppError,
        model::{CreateItem, PageQuery, UpdateItem},
    },
    AppConfig, ItemRepo,
};
use test_support::{fixtures::REAL_ARXIV_PAPERS, postgres::with_isolated_schema};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tonic::Code;

struct AbortOnDrop(JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn connect_test_client() -> (ItemServiceClient<tonic::transport::Channel>, AbortOnDrop) {
    let (addr, handle) = spawn_grpc_server(ItemRepo::in_memory())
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
    let top_title = hits[0].item.as_ref().expect("item field present").title.as_str();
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
    let server_handle = tokio::spawn(async move {
        serve_grpc_with_listener(listener, ItemRepo::in_memory(), async move {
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
        tokio::time::sleep(std::time::Duration::from_millis(15)).await;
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
#[ignore = "requires live PostgreSQL instance configured via DATABASE_URL"]
async fn live_postgres_rest_to_grpc_shared_storage_roundtrip() {
    with_isolated_schema(|schema| async move {
        let rest_config = AppConfig {
            host: "127.0.0.1".to_string(),
            port: 0,
            allowed_origins: vec![],
            api_key: None,
            max_concurrency: 128,
            max_in_memory_items: 50_000,
            request_timeout_secs: 5,
            database_url: Some(schema.database_url.clone()),
            db_max_connections: 4,
            db_statement_timeout_ms: 5_000,
            db_search_max_concurrency: 2,
            db_statement_cache_capacity: 100,
            db_run_migrations: true,
        };
        let mut grpc_config = rest_config.clone();
        grpc_config.db_run_migrations = false;

        let rest_repo = ItemRepo::from_config(&rest_config)
            .await
            .expect("rest_repo connects to isolated postgres schema");
        if let ItemRepo::Postgres(ref pg) = rest_repo {
            schema.register_pool(pg.pool().clone());
        }

        let grpc_repo = ItemRepo::from_config(&grpc_config)
            .await
            .expect("grpc_repo connects to isolated postgres schema");
        if let ItemRepo::Postgres(ref pg) = grpc_repo {
            schema.register_pool(pg.pool().clone());
        }

        assert_eq!(rest_repo.backend_name(), "PostgreSQL");
        assert_eq!(grpc_repo.backend_name(), "PostgreSQL");
        let initial_page = rest_repo
            .find_page(PageQuery::try_new(Some(10), None).unwrap())
            .await
            .expect("initial empty");
        assert!(initial_page.items.is_empty() && !initial_page.has_more);

        let (title, content) = REAL_ARXIV_PAPERS[0];
        let created = rest_repo
            .create(CreateItem {
                title: title.to_string(),
                content: content.to_string(),
            })
            .await
            .expect("REST repo creates real arXiv item in PostgreSQL");
        let seeded_page = rest_repo
            .find_page(PageQuery::try_new(Some(10), None).unwrap())
            .await
            .expect("one row created");
        assert_eq!(seeded_page.items.len(), 1);
        assert!(!seeded_page.has_more);

        let (addr, server_handle) = spawn_grpc_server(grpc_repo)
            .await
            .expect("gRPC server binds");
        let _server = AbortOnDrop(server_handle);
        let mut client = ItemServiceClient::connect(format!("http://{addr}"))
            .await
            .expect("gRPC client connects");

        let updated = rest_repo
            .update(
                created.id,
                UpdateItem {
                    title: Some(format!("{} (v2)", title)),
                    content: None,
                },
            )
            .await
            .expect("REST repo updates item in PostgreSQL");
        assert!(updated.title.ends_with("(v2)"));

        let fetched = client
            .get_item(pb::GetItemRequest {
                id: created.id.to_string(),
            })
            .await
            .expect("gRPC GetItem sees item updated via REST adapter")
            .into_inner();
        assert_eq!(fetched.id, created.id.to_string());
        assert_eq!(fetched.title, updated.title.as_str());
        assert_eq!(fetched.content, content);

        let mut stream = client
            .search_items_stream(pb::SearchItemsRequest {
                query: "diphoton".to_string(),
                limit: 10,
            })
            .await
            .expect("gRPC SearchItemsStream succeeds against isolated PostgreSQL")
            .into_inner();
        let mut hits = Vec::new();
        while let Some(reply) = stream.message().await.expect("stream reply") {
            if let Some(item) = reply.item {
                hits.push(item.id);
            }
        }
        assert_eq!(hits, vec![created.id.to_string()]);

        rest_repo
            .delete(created.id)
            .await
            .expect("REST repo deletes item from PostgreSQL");
        let empty_page = rest_repo
            .find_page(PageQuery::try_new(Some(10), None).unwrap())
            .await
            .expect("empty after delete");
        assert!(empty_page.items.is_empty() && !empty_page.has_more);

        let missing_err = client
            .get_item(pb::GetItemRequest {
                id: created.id.to_string(),
            })
            .await
            .expect_err("gRPC GetItem sees deletion from REST adapter");
        assert_eq!(missing_err.code(), Code::NotFound);
    })
    .await;
}
