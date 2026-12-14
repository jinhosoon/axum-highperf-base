use grpc_service::{pb, pb::item_service_client::ItemServiceClient, spawn_grpc_server};
use rust_api::{
    domain::model::{CreateItem, PageQuery},
    AppConfig, ItemRepo,
};
use test_support::{fixtures::REAL_ARXIV_PAPERS, postgres::with_isolated_schema};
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
}

#[tokio::test]
#[ignore = "requires live PostgreSQL instance configured via DATABASE_URL"]
async fn live_postgres_rest_to_grpc_shared_storage_roundtrip() {
    with_isolated_schema(|schema| async move {
        let config = AppConfig {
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
        };

        let rest_repo = ItemRepo::from_config(&config)
            .await
            .expect("rest_repo connects to isolated postgres schema");
        if let ItemRepo::Postgres(ref pg) = rest_repo {
            schema.register_pool(pg.pool().clone());
        }

        let grpc_repo = ItemRepo::from_config(&config)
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

        let fetched = client
            .get_item(pb::GetItemRequest {
                id: created.id.to_string(),
            })
            .await
            .expect("gRPC GetItem sees item created via REST adapter")
            .into_inner();
        assert_eq!(fetched.id, created.id.to_string());
        assert_eq!(fetched.title, title);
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
