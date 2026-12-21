use std::sync::Arc;

use domain::error::AppError;
use grpc_service::{
    app_error_to_status, pb, pb::item_service_client::ItemServiceClient,
    serve_grpc_with_listener, spawn_grpc_server, spawn_grpc_server_with_api_key,
};
use search_core::SearchEngine;
use test_support::fixtures::REAL_ARXIV_PAPERS;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tonic::{metadata::MetadataValue, Code};

struct AbortOnDrop(JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn connect_test_client() -> (ItemServiceClient<tonic::transport::Channel>, AbortOnDrop) {
    let (addr, handle) = spawn_grpc_server(SearchEngine::new())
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
        serve_grpc_with_listener(listener, SearchEngine::new(), None, async move {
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
async fn grpc_write_rpcs_enforce_api_key_authentication() {
    let (addr, handle) = spawn_grpc_server_with_api_key(
        SearchEngine::new(),
        Some(Arc::from("grpc-secret-key")),
    )
    .await
    .expect("gRPC server binds");
    let _server = AbortOnDrop(handle);
    let mut client = ItemServiceClient::connect(format!("http://{addr}"))
        .await
        .expect("gRPC client connects");

    // 1. CreateItem without key -> Unauthenticated
    let missing_err = client
        .create_item(pb::CreateItemRequest {
            title: "Unauthorized Write".to_string(),
            content: "Must be rejected without API key".to_string(),
        })
        .await
        .expect_err("create without API key must fail");
    assert_eq!(missing_err.code(), Code::Unauthenticated);

    // 2. CreateItem with wrong x-api-key -> Unauthenticated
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

    // 3. CreateItem with valid x-api-key -> succeeds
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

    // 4. Read RPCs remain open without API key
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

    // 5. DeleteItem without API key -> Unauthenticated
    let del_missing = client
        .delete_item(pb::DeleteItemRequest {
            id: created.id.clone(),
        })
        .await
        .expect_err("delete without API key must fail");
    assert_eq!(del_missing.code(), Code::Unauthenticated);

    // 6. DeleteItem with authorization: Bearer -> succeeds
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
}
