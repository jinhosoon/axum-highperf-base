use std::error::Error;
use std::net::SocketAddr;
use std::sync::Arc;

use rust_api::domain::{
    error::AppError,
    model::{CreateItem, Item, ScoredItem, SearchQuery},
};
use rust_api::store::ItemRepo;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tokio_stream::StreamExt;
use tonic::{transport::Server, Request, Response, Status};
use uuid::Uuid;

pub mod pb {
    tonic::include_proto!("items.v1");
}

use pb::item_service_server::{ItemService, ItemServiceServer};

/// Maps domain `AppError` variants onto semantic gRPC `tonic::Status` codes.
pub fn app_error_to_status(err: AppError) -> Status {
    match err {
        AppError::BadRequest(msg) => Status::invalid_argument(msg),
        AppError::NotFound(msg) => Status::not_found(msg),
        AppError::Unauthorized(msg) => Status::unauthenticated(msg),
        AppError::TooManyRequests(msg) => Status::resource_exhausted(msg),
    }
}

/// Converts a reference-counted domain `Item` into a Protobuf `ItemReply`.
pub fn item_to_reply(item: &Arc<Item>) -> pb::ItemReply {
    pb::ItemReply {
        id: item.id.to_string(),
        title: item.title.as_str().to_string(),
        content: item.content.as_str().to_string(),
        created_at: item.created_at.to_string(),
    }
}

/// Converts a BM25 `ScoredItem` into a Protobuf `ScoredItemReply`.
pub fn scored_to_reply(scored: ScoredItem) -> pb::ScoredItemReply {
    pb::ScoredItemReply {
        item: Some(item_to_reply(&scored.item)),
        score: scored.score,
    }
}

fn parse_uuid(raw: &str) -> Result<Uuid, Status> {
    Uuid::parse_str(raw.trim()).map_err(|_| Status::invalid_argument("Invalid item UUID format"))
}

/// Tonic gRPC inbound adapter reusing `rust-api`'s `ItemRepo` and BM25 engine.
#[derive(Debug, Clone)]
pub struct GrpcItemService {
    repo: ItemRepo,
}

impl GrpcItemService {
    pub fn new(repo: impl Into<ItemRepo>) -> Self {
        Self { repo: repo.into() }
    }
}

#[tonic::async_trait]
impl ItemService for GrpcItemService {
    type SearchItemsStreamStream = ReceiverStream<Result<pb::ScoredItemReply, Status>>;

    async fn create_item(
        &self,
        request: Request<pb::CreateItemRequest>,
    ) -> Result<Response<pb::ItemReply>, Status> {
        let req = request.into_inner();
        let item = self
            .repo
            .create(CreateItem {
                title: req.title,
                content: req.content,
            })
            .await
            .map_err(app_error_to_status)?;

        Ok(Response::new(item_to_reply(&item)))
    }

    async fn get_item(
        &self,
        request: Request<pb::GetItemRequest>,
    ) -> Result<Response<pb::ItemReply>, Status> {
        let id = parse_uuid(&request.into_inner().id)?;
        let item = self
            .repo
            .find_by_id(id)
            .await
            .map_err(app_error_to_status)?
            .ok_or_else(|| Status::not_found(format!("Item with id '{id}' not found")))?;

        Ok(Response::new(item_to_reply(&item)))
    }

    async fn delete_item(
        &self,
        request: Request<pb::DeleteItemRequest>,
    ) -> Result<Response<pb::DeleteItemReply>, Status> {
        let id = parse_uuid(&request.into_inner().id)?;
        self.repo.delete(id).await.map_err(app_error_to_status)?;
        Ok(Response::new(pb::DeleteItemReply { deleted: true }))
    }

    async fn search_items_stream(
        &self,
        request: Request<pb::SearchItemsRequest>,
    ) -> Result<Response<Self::SearchItemsStreamStream>, Status> {
        let req = request.into_inner();
        let limit = (req.limit > 0).then_some(req.limit as usize);
        let query = SearchQuery::try_new(&req.query, limit).map_err(app_error_to_status)?;
        let results = self.repo.search(query).await.map_err(app_error_to_status)?;

        let (tx, rx) = mpsc::channel(32);
        tokio::spawn(async move {
            for hit in results {
                if tx.send(Ok(scored_to_reply(hit))).await.is_err() {
                    break;
                }
            }
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

fn nodelay_incoming(
    listener: TcpListener,
) -> impl tokio_stream::Stream<Item = std::io::Result<tokio::net::TcpStream>> {
    // `serve_with_incoming*` ignores Server::tcp_nodelay, so set TCP_NODELAY explicitly
    // on accepted sockets to avoid 40ms Linux Delayed ACK + Nagle stalls on HTTP/2 frames.
    TcpListenerStream::new(listener).map(|res| {
        res.inspect(|stream| {
            let _ = stream.set_nodelay(true);
        })
    })
}

/// Runs the gRPC server on `bind_addr` with `TCP_NODELAY` and graceful shutdown.
pub async fn serve_grpc<F>(
    bind_addr: SocketAddr,
    repo: impl Into<ItemRepo>,
    shutdown: F,
) -> Result<(), Box<dyn Error + Send + Sync>>
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    let listener = TcpListener::bind(bind_addr).await?;
    let local_addr = listener.local_addr()?;
    let service = ItemServiceServer::new(GrpcItemService::new(repo));

    tracing::info!("🚀 gRPC server listening on {local_addr}");
    Server::builder()
        .add_service(service)
        .serve_with_incoming_shutdown(nodelay_incoming(listener), shutdown)
        .await?;
    Ok(())
}

/// Spawns a live gRPC server on an ephemeral loopback port (`127.0.0.1:0`) with `TCP_NODELAY`.
pub async fn spawn_grpc_server(
    repo: impl Into<ItemRepo>,
) -> Result<(SocketAddr, JoinHandle<()>), Box<dyn Error + Send + Sync>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let service = ItemServiceServer::new(GrpcItemService::new(repo));
    let incoming = nodelay_incoming(listener);

    let handle = tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(service)
            .serve_with_incoming(incoming)
            .await;
    });

    Ok((addr, handle))
}

#[cfg(test)]
mod tests {
    use super::*;
    use pb::item_service_client::ItemServiceClient;
    use tonic::Code;

    async fn connect_test_client() -> (ItemServiceClient<tonic::transport::Channel>, JoinHandle<()>)
    {
        let (addr, handle) = spawn_grpc_server(ItemRepo::in_memory())
            .await
            .expect("gRPC server binds");
        let client = ItemServiceClient::connect(format!("http://{addr}"))
            .await
            .expect("gRPC client connects");
        (client, handle)
    }

    #[tokio::test]
    async fn grpc_unary_crud_and_not_found_work() {
        let (mut client, server) = connect_test_client().await;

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

        server.abort();
    }

    #[tokio::test]
    async fn grpc_validation_errors_map_to_invalid_argument() {
        let (mut client, server) = connect_test_client().await;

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

        server.abort();
    }

    #[tokio::test]
    async fn grpc_bm25_server_streaming_returns_ranked_results() {
        let (mut client, server) = connect_test_client().await;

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

        server.abort();
    }
}
