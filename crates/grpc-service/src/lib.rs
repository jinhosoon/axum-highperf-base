use std::error::Error;
use std::net::SocketAddr;
use std::sync::Arc;

use rust_api::domain::{
    error::AppError,
    model::{CreateItem, Item, ScoredItem, SearchQuery},
};
use rust_api::http::middleware::constant_time_eq;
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
        AppError::Internal(msg) => {
            tracing::error!(error = %msg, "internal storage or server error");
            Status::internal("Internal server error")
        }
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
    api_key: Option<Arc<str>>,
}

impl GrpcItemService {
    pub fn new(repo: impl Into<ItemRepo>) -> Self {
        Self::with_api_key(repo, None)
    }

    pub fn with_api_key(repo: impl Into<ItemRepo>, api_key: Option<Arc<str>>) -> Self {
        Self {
            repo: repo.into(),
            api_key: api_key.filter(|k| !k.is_empty()),
        }
    }

    fn authorize_write(&self, metadata: &tonic::metadata::MetadataMap) -> Result<(), Status> {
        if let Some(expected) = self.api_key.as_deref() {
            let provided = metadata
                .get("x-api-key")
                .and_then(|v| v.to_str().ok())
                .or_else(|| {
                    metadata
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .and_then(|v| v.strip_prefix("Bearer "))
                });

            let is_valid = provided
                .map(|p| constant_time_eq(p.as_bytes(), expected.as_bytes()))
                .unwrap_or(false);

            if !is_valid {
                return Err(Status::unauthenticated("Invalid or missing API key"));
            }
        }
        Ok(())
    }
}

#[tonic::async_trait]
impl ItemService for GrpcItemService {
    type SearchItemsStreamStream = ReceiverStream<Result<pb::ScoredItemReply, Status>>;

    async fn create_item(
        &self,
        request: Request<pb::CreateItemRequest>,
    ) -> Result<Response<pb::ItemReply>, Status> {
        self.authorize_write(request.metadata())?;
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
        self.authorize_write(request.metadata())?;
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

/// Runs the gRPC server on an already-bound `listener` with `TCP_NODELAY`,
/// optional `API_KEY` write protection, and graceful shutdown.
pub async fn serve_grpc_with_listener<F>(
    listener: TcpListener,
    repo: impl Into<ItemRepo>,
    api_key: Option<Arc<str>>,
    shutdown: F,
) -> Result<(), Box<dyn Error + Send + Sync>>
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    let local_addr = listener.local_addr()?;
    let service = ItemServiceServer::new(GrpcItemService::with_api_key(repo, api_key));

    tracing::info!("🚀 gRPC server listening on {local_addr}");
    Server::builder()
        .add_service(service)
        .serve_with_incoming_shutdown(nodelay_incoming(listener), shutdown)
        .await?;
    Ok(())
}

/// Runs the gRPC server on `bind_addr` with `TCP_NODELAY`, optional `API_KEY`
/// write protection, and graceful shutdown.
pub async fn serve_grpc<F>(
    bind_addr: SocketAddr,
    repo: impl Into<ItemRepo>,
    api_key: Option<Arc<str>>,
    shutdown: F,
) -> Result<(), Box<dyn Error + Send + Sync>>
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    let listener = TcpListener::bind(bind_addr).await?;
    serve_grpc_with_listener(listener, repo, api_key, shutdown).await
}

/// Spawns a live gRPC server on an ephemeral loopback port (`127.0.0.1:0`) with `TCP_NODELAY`.
pub async fn spawn_grpc_server(
    repo: impl Into<ItemRepo>,
) -> Result<(SocketAddr, JoinHandle<()>), Box<dyn Error + Send + Sync>> {
    spawn_grpc_server_with_api_key(repo, None).await
}

/// Spawns a live gRPC server on an ephemeral loopback port (`127.0.0.1:0`) with `TCP_NODELAY`
/// and optional `API_KEY` write protection.
pub async fn spawn_grpc_server_with_api_key(
    repo: impl Into<ItemRepo>,
    api_key: Option<Arc<str>>,
) -> Result<(SocketAddr, JoinHandle<()>), Box<dyn Error + Send + Sync>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let service = ItemServiceServer::new(GrpcItemService::with_api_key(repo, api_key));
    let incoming = nodelay_incoming(listener);

    let handle = tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(service)
            .serve_with_incoming(incoming)
            .await;
    });

    Ok((addr, handle))
}
