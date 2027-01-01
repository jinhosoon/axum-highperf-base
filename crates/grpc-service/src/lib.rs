use std::error::Error;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use domain::{
    error::AppError,
    model::{CreateItem, Item, ScoredItem, SearchQuery},
    port::ItemRepository,
    LoadTracker, RifGuard, WritePolicy,
};
use search_core::SearchEngine;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::{AbortHandle, JoinHandle};
use tokio::time::Instant;
use tokio_stream::Stream;
use tonic::{
    metadata::MetadataMap,
    transport::{server::Connected, server::TcpConnectInfo, Server},
    Request, Response, Status,
};
use uuid::Uuid;

pub use tokio_stream;
pub use tonic;

pub mod pb {
    tonic::include_proto!("items.v1");
}

use pb::item_service_server::{ItemService, ItemServiceServer};

/// gRPC 요청 디코딩 메시지 최대 크기 (REST `MAX_BODY_SIZE = 64 KiB`와 일치)
pub const MAX_GRPC_MESSAGE_BYTES: usize = 64 * 1024;

/// gRPC 기본 요청/스트림 본문 데드라인 (REST `request_timeout_secs = 10s`와 일치)
pub const DEFAULT_GRPC_TIMEOUT: Duration = Duration::from_secs(10);

/// gRPC 기본 전역 최대 동시 TCP 연결 수 (`C = 32`, 초과 연결은 OS `listen` backlog 대기)
pub const DEFAULT_GRPC_MAX_CONNECTIONS: usize = 32;

/// gRPC 기본 연결당 최대 동시 HTTP/2 스트림 수 (`M = 16`, Hyper 기본 `200`에서 축소)
pub const DEFAULT_GRPC_MAX_CONCURRENT_STREAMS: u32 = 16;

/// gRPC 기본 전역 RIF 상한 (단독 실행 시 기본값; 통합 모드에서는 REST와 단일 `LoadTracker` 공유)
pub const DEFAULT_GRPC_MAX_CONCURRENCY: usize = 1024;

/// gRPC Graceful shutdown drain 기본 시간 상한 (요청 타임아웃 10s 초과, K8s `terminationGracePeriodSeconds: 30` 미만)
pub const DEFAULT_GRPC_SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(15);

/// gRPC 연결 최대 수명 기본값 (`300초`; `max_connection_age_grace`와 함께 설정 시 `age + grace` 후 강제 종료)
pub const DEFAULT_GRPC_MAX_CONNECTION_AGE: Duration = Duration::from_secs(300);

/// gRPC 연결 최대 수명 유예 기본값 (`30초`; tonic 0.14.9는 `age` 시점 GOAWAY 없이 `age + grace`에서 즉시 끊음)
pub const DEFAULT_GRPC_MAX_CONNECTION_AGE_GRACE: Duration = Duration::from_secs(30);

const ACCEPT_ERROR_BACKOFF_INITIAL: Duration = Duration::from_millis(10);
const ACCEPT_ERROR_BACKOFF_MAX: Duration = Duration::from_secs(1);

const SECONDS_IN_HOUR: u64 = 60 * 60;
const SECONDS_IN_MINUTE: u64 = 60;
const MAX_GRPC_TIMEOUT_VALUE_DIGITS: usize = 8;

/// gRPC 서버 통합 보안·리소스 제한 설정
#[derive(Debug, Clone)]
pub struct GrpcServerConfig {
    pub write_policy: WritePolicy,
    pub load_tracker: LoadTracker,
    pub request_timeout: Duration,
    pub shutdown_drain_timeout: Duration,
    pub max_connection_age: Duration,
    pub max_connection_age_grace: Duration,
    pub max_decoding_message_size: usize,
    pub max_connections: usize,
    pub max_concurrent_streams: u32,
}

impl GrpcServerConfig {
    pub fn new(write_policy: WritePolicy, load_tracker: LoadTracker) -> Self {
        Self {
            write_policy,
            load_tracker,
            request_timeout: DEFAULT_GRPC_TIMEOUT,
            shutdown_drain_timeout: DEFAULT_GRPC_SHUTDOWN_DRAIN_TIMEOUT,
            max_connection_age: DEFAULT_GRPC_MAX_CONNECTION_AGE,
            max_connection_age_grace: DEFAULT_GRPC_MAX_CONNECTION_AGE_GRACE,
            max_decoding_message_size: MAX_GRPC_MESSAGE_BYTES,
            max_connections: DEFAULT_GRPC_MAX_CONNECTIONS,
            max_concurrent_streams: DEFAULT_GRPC_MAX_CONCURRENT_STREAMS,
        }
    }
}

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

/// Parses gRPC wire `grpc-timeout` metadata header (`<= 8` ASCII digits + `H|M|S|m|u|n`).
fn parse_grpc_timeout(metadata: &MetadataMap) -> Option<Duration> {
    let raw = metadata.get("grpc-timeout")?.to_str().ok()?.trim();
    if raw.len() < 2 {
        return None;
    }
    let (digits, unit) = raw.split_at(raw.len() - 1);
    if digits.is_empty()
        || digits.len() > MAX_GRPC_TIMEOUT_VALUE_DIGITS
        || !digits.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let value: u64 = digits.parse().ok()?;
    match unit {
        "H" => Some(Duration::from_secs(value.saturating_mul(SECONDS_IN_HOUR))),
        "M" => Some(Duration::from_secs(value.saturating_mul(SECONDS_IN_MINUTE))),
        "S" => Some(Duration::from_secs(value)),
        "m" => Some(Duration::from_millis(value)),
        "u" => Some(Duration::from_micros(value)),
        "n" => Some(Duration::from_nanos(value)),
        _ => None,
    }
}

/// 무채널(producer 태스크 없는) `SearchItemsStream` 응답 래퍼.
///
/// - `RifGuard`와 데드라인 감시 타이머를 함께 보유합니다.
/// - Hyper `PipeToSendStream`이 HTTP/2 송신 윈도우 고갈로 `poll_next` 호출을 멈추더라도
///   감시 타이머가 데드라인 도래 시 즉시 `guard_slot.take()`를 수행해 공유 RIF 슬롯을 회수합니다.
/// - 미전송 데이터가 남아 있는 상태에서만 `Status::deadline_exceeded`를 1회 반환해
///   정상 완료 직후의 오탐(`2-d`)을 방지합니다.
pub struct GuardedSearchStream {
    items: std::vec::IntoIter<ScoredItem>,
    deadline: Instant,
    guard_slot: Arc<Mutex<Option<RifGuard>>>,
    watcher_abort: AbortHandle,
    needs_yield: bool,
    finished: bool,
}

impl GuardedSearchStream {
    fn new(results: Vec<ScoredItem>, guard: RifGuard, deadline: Instant) -> Self {
        let guard_slot = Arc::new(Mutex::new(Some(guard)));
        let watcher_slot = Arc::clone(&guard_slot);
        let watcher = tokio::spawn(async move {
            tokio::time::sleep_until(deadline).await;
            if let Ok(mut slot) = watcher_slot.lock() {
                slot.take();
            }
        });
        Self {
            items: results.into_iter(),
            deadline,
            guard_slot,
            watcher_abort: watcher.abort_handle(),
            needs_yield: false,
            finished: false,
        }
    }

    fn release_guard(&mut self) {
        self.watcher_abort.abort();
        if let Ok(mut slot) = self.guard_slot.lock() {
            slot.take();
        }
    }
}

impl Stream for GuardedSearchStream {
    type Item = Result<pb::ScoredItemReply, Status>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.finished {
            return Poll::Ready(None);
        }

        // 모든 데이터를 이미 반환한 뒤 데드라인이 지난 경우에는 정상 EOF 반환 (`2-d` 오탐 방지)
        if this.items.as_slice().is_empty() {
            this.finished = true;
            this.release_guard();
            return Poll::Ready(None);
        }

        // Tonic `EncodedBytes`가 32 KiB까지 전체 결과를 선점 버퍼링하지 않도록 아이템 1건마다 양보해
        // 백프레셔/데드라인 검사가 실제 HTTP/2 송신 윈도우 정지에 반응하도록 보장
        if this.needs_yield {
            this.needs_yield = false;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }

        if Instant::now() >= this.deadline {
            this.finished = true;
            this.items = Vec::new().into_iter();
            this.release_guard();
            return Poll::Ready(Some(Err(Status::deadline_exceeded(
                "Search stream deadline exceeded",
            ))));
        }

        match this.items.next() {
            Some(hit) => {
                this.needs_yield = !this.items.as_slice().is_empty();
                Poll::Ready(Some(Ok(scored_to_reply(hit))))
            }
            None => {
                this.finished = true;
                this.release_guard();
                Poll::Ready(None)
            }
        }
    }
}

impl Drop for GuardedSearchStream {
    fn drop(&mut self) {
        self.release_guard();
    }
}

/// Tonic gRPC inbound adapter wrapping the standalone `search-core` `SearchEngine`.
#[derive(Debug, Clone)]
pub struct GrpcItemService {
    engine: SearchEngine,
    write_policy: WritePolicy,
    load_tracker: LoadTracker,
    request_timeout: Duration,
}

impl GrpcItemService {
    pub fn new(
        engine: SearchEngine,
        write_policy: WritePolicy,
        load_tracker: LoadTracker,
        request_timeout: Duration,
    ) -> Self {
        Self {
            engine,
            write_policy,
            load_tracker,
            request_timeout,
        }
    }

    fn acquire_admission(&self) -> Result<RifGuard, Status> {
        self.load_tracker
            .try_acquire()
            .ok_or_else(|| Status::resource_exhausted("Service overloaded: max in-flight limit reached"))
    }

    fn authorize_write(&self, metadata: &MetadataMap) -> Result<(), Status> {
        let provided = metadata
            .get("x-api-key")
            .and_then(|v| v.to_str().ok())
            .or_else(|| {
                metadata
                    .get("authorization")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.strip_prefix("Bearer "))
            });

        if !self.write_policy.is_authorized(provided) {
            return Err(Status::unauthenticated("Invalid or missing API key"));
        }
        Ok(())
    }

    fn ensure_ready_for_write(&self) -> Result<(), Status> {
        if !self.engine.is_ready() {
            return Err(Status::unavailable(
                "Search engine corpus warm-up in progress",
            ));
        }
        Ok(())
    }

    fn effective_deadline(&self, started_at: Instant, metadata: &MetadataMap) -> Instant {
        let budget = match parse_grpc_timeout(metadata) {
            Some(client_timeout) => client_timeout.min(self.request_timeout),
            None => self.request_timeout,
        };
        started_at + budget
    }
}

#[tonic::async_trait]
impl ItemService for GrpcItemService {
    type SearchItemsStreamStream = GuardedSearchStream;

    async fn create_item(
        &self,
        request: Request<pb::CreateItemRequest>,
    ) -> Result<Response<pb::ItemReply>, Status> {
        let _guard = self.acquire_admission()?;
        self.authorize_write(request.metadata())?;
        self.ensure_ready_for_write()?;
        let req = request.into_inner();
        let item = self
            .engine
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
        let _guard = self.acquire_admission()?;
        let id = parse_uuid(&request.into_inner().id)?;
        let item = self
            .engine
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
        let _guard = self.acquire_admission()?;
        self.authorize_write(request.metadata())?;
        self.ensure_ready_for_write()?;
        let id = parse_uuid(&request.into_inner().id)?;
        self.engine.delete(id).await.map_err(app_error_to_status)?;
        Ok(Response::new(pb::DeleteItemReply { deleted: true }))
    }

    async fn search_items_stream(
        &self,
        request: Request<pb::SearchItemsRequest>,
    ) -> Result<Response<Self::SearchItemsStreamStream>, Status> {
        let started_at = Instant::now();
        let guard = self.acquire_admission()?;
        let deadline = self.effective_deadline(started_at, request.metadata());
        let req = request.into_inner();
        let limit = (req.limit > 0).then_some(req.limit as usize);
        let query = SearchQuery::try_new(&req.query, limit).map_err(app_error_to_status)?;
        let results = self.engine.search(query).await.map_err(app_error_to_status)?;

        Ok(Response::new(GuardedSearchStream::new(
            results, guard, deadline,
        )))
    }
}

/// 전역 연결 수 `Semaphore` 퍼밋을 소켓 수명과 함께 보유하는 `TcpStream` 래퍼
pub struct PermittedTcpStream {
    inner: TcpStream,
    _permit: OwnedSemaphorePermit,
}

impl Connected for PermittedTcpStream {
    type ConnectInfo = TcpConnectInfo;

    fn connect_info(&self) -> Self::ConnectInfo {
        self.inner.connect_info()
    }
}

impl AsyncRead for PermittedTcpStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for PermittedTcpStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

/// `accept()` 전에 전역 연결 수 `Semaphore` 퍼밋을 먼저 획득해 CPU 스핀 없이 상한을 강제합니다.
/// 상한 도달 시 초과 연결은 커널 `listen` backlog에서 대기하며, 연결 종료 시 `Drop`으로 퍼밋이 자동 반납됩니다.
/// `serve_with_incoming*`는 `Server::tcp_nodelay`를 무시하므로 수락 소켓에 `TCP_NODELAY`를 직접 설정합니다.
/// 스트림 드롭 시 백그라운드 `accept` 태스크를 즉시 `abort()`하여 `TcpListener` 소켓을 동기적으로 닫습니다.
pub struct BoundedNodelayIncoming {
    rx: tokio_stream::wrappers::ReceiverStream<io::Result<PermittedTcpStream>>,
    accept_abort: AbortHandle,
}

impl Stream for BoundedNodelayIncoming {
    type Item = io::Result<PermittedTcpStream>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.rx).poll_next(cx)
    }
}

impl Drop for BoundedNodelayIncoming {
    fn drop(&mut self) {
        self.accept_abort.abort();
    }
}

pub fn bounded_nodelay_incoming(
    listener: TcpListener,
    max_connections: usize,
) -> BoundedNodelayIncoming {
    bounded_nodelay_incoming_with_handle(listener, max_connections).0
}

pub fn bounded_nodelay_incoming_with_handle(
    listener: TcpListener,
    max_connections: usize,
) -> (BoundedNodelayIncoming, JoinHandle<()>) {
    let semaphore = Arc::new(Semaphore::new(max_connections.max(1)));
    let (tx, rx) = tokio::sync::mpsc::channel(1);
    let task = tokio::spawn(async move {
        let mut backoff = ACCEPT_ERROR_BACKOFF_INITIAL;
        loop {
            let slot = tokio::select! {
                biased;
                _ = tx.closed() => break,
                res = tx.reserve() => match res {
                    Ok(slot) => slot,
                    Err(_) => break,
                }
            };
            let permit = tokio::select! {
                biased;
                _ = tx.closed() => break,
                res = Arc::clone(&semaphore).acquire_owned() => match res {
                    Ok(permit) => permit,
                    Err(_) => break,
                }
            };
            let accepted = tokio::select! {
                biased;
                _ = tx.closed() => break,
                res = listener.accept() => res,
            };
            match accepted {
                Ok((stream, _addr)) => {
                    backoff = ACCEPT_ERROR_BACKOFF_INITIAL;
                    let _ = stream.set_nodelay(true);
                    slot.send(Ok(PermittedTcpStream {
                        inner: stream,
                        _permit: permit,
                    }));
                }
                Err(err) => {
                    drop(permit);
                    slot.send(Err(err));
                    tokio::select! {
                        biased;
                        _ = tx.closed() => break,
                        _ = tokio::time::sleep(backoff) => {}
                    }
                    backoff = (backoff * 2).min(ACCEPT_ERROR_BACKOFF_MAX);
                }
            }
        }
    });
    let abort_handle = task.abort_handle();
    (
        BoundedNodelayIncoming {
            rx: tokio_stream::wrappers::ReceiverStream::new(rx),
            accept_abort: abort_handle,
        },
        task,
    )
}

/// Runs the gRPC server on an already-bound `listener` with explicit `WritePolicy`,
/// shared `LoadTracker`, `64 KiB` decode cap, timeouts, global connection cap, and graceful shutdown.
pub async fn serve_grpc_with_listener<F>(
    listener: TcpListener,
    engine: SearchEngine,
    config: GrpcServerConfig,
    shutdown: F,
) -> Result<(), Box<dyn Error + Send + Sync>>
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    let local_addr = listener.local_addr()?;
    let (incoming, accept_task) =
        bounded_nodelay_incoming_with_handle(listener, config.max_connections);
    tracing::info!(
        addr = %local_addr,
        max_connections = config.max_connections,
        max_concurrent_streams = config.max_concurrent_streams,
        max_decoding_bytes = config.max_decoding_message_size,
        timeout_ms = config.request_timeout.as_millis() as u64,
        "🚀 gRPC server listening"
    );
    let result = serve_grpc_with_incoming(incoming, engine, config, shutdown).await;
    // `incoming` is dropped inside `serve_grpc_with_incoming`, aborting the accept loop.
    // Await its completion so the OS listening socket is guaranteed closed before returning.
    let _ = accept_task.await;
    result
}

/// Parses a boolean opt-in env flag (`"1"` or case-insensitive `"true"` only).
pub fn parse_bool_flag(raw: Option<&str>) -> bool {
    raw.map(str::trim)
        .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"))
}

/// Parses an integer env value within `1..=max`, falling back to `default`.
pub fn parse_bounded_usize(raw: Option<&str>, default: usize, max: usize) -> usize {
    raw.map(str::trim)
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| (1..=max).contains(&n))
        .unwrap_or(default)
}

fn build_grpc_router(
    engine: SearchEngine,
    config: &GrpcServerConfig,
) -> tonic::transport::server::Router {
    let max_streams = config.max_concurrent_streams.max(1);
    let service = ItemServiceServer::new(GrpcItemService::new(
        engine,
        config.write_policy.clone(),
        config.load_tracker.clone(),
        config.request_timeout,
    ))
    .max_decoding_message_size(config.max_decoding_message_size);

    Server::builder()
        .timeout(config.request_timeout)
        .max_connection_age(config.max_connection_age)
        .max_connection_age_grace(config.max_connection_age_grace)
        .max_concurrent_streams(Some(max_streams))
        .concurrency_limit_per_connection(max_streams as usize)
        .add_service(service)
}

/// Runs the gRPC server over a custom incoming stream (used by `serve_grpc_with_listener` and failure-propagation tests).
pub async fn serve_grpc_with_incoming<I, IO, IE, F>(
    incoming: I,
    engine: SearchEngine,
    config: GrpcServerConfig,
    shutdown: F,
) -> Result<(), Box<dyn Error + Send + Sync>>
where
    I: Stream<Item = Result<IO, IE>>,
    IO: AsyncRead + AsyncWrite + Connected + Unpin + Send + 'static,
    IE: Into<Box<dyn Error + Send + Sync>>,
    F: std::future::Future<Output = ()> + Send + 'static,
{
    let drain_timeout = config.shutdown_drain_timeout;
    let router = build_grpc_router(engine, &config);

    let (shutdown_tx, mut shutdown_rx) = tokio::sync::watch::channel(false);
    let server_fut = router.serve_with_incoming_shutdown(incoming, async move {
        if !*shutdown_rx.borrow() {
            let _ = shutdown_rx.changed().await;
        }
    });
    tokio::pin!(server_fut);
    tokio::pin!(shutdown);

    tokio::select! {
        res = &mut server_fut => {
            res?;
            return Ok(());
        }
        _ = &mut shutdown => {
            let _ = shutdown_tx.send(true);
        }
    }

    match tokio::time::timeout(drain_timeout, &mut server_fut).await {
        Ok(res) => {
            res?;
            Ok(())
        }
        Err(_) => {
            tracing::warn!(
                drain_timeout_ms = drain_timeout.as_millis() as u64,
                "gRPC graceful shutdown drain timed out; aborting remaining server future"
            );
            // `server_fut`가 드롭되면서 accept 루프는 정리되지만, tonic 내부에서 별도로 spawn된
            // 개별 연결 태스크는 abort/drop으로 즉시 죽지 않으며 `main` 반환 시 런타임과 함께 정리됩니다.
            Ok(())
        }
    }
}

/// Runs the gRPC server on `bind_addr` (host:port or `SocketAddr`) with explicit `GrpcServerConfig` and graceful shutdown.
pub async fn serve_grpc<A, F>(
    bind_addr: A,
    engine: SearchEngine,
    config: GrpcServerConfig,
    shutdown: F,
) -> Result<(), Box<dyn Error + Send + Sync>>
where
    A: tokio::net::ToSocketAddrs,
    F: std::future::Future<Output = ()> + Send + 'static,
{
    let listener = TcpListener::bind(bind_addr).await?;
    serve_grpc_with_listener(listener, engine, config, shutdown).await
}

/// Spawns a live gRPC server on `127.0.0.1:0` with explicit `WritePolicy` and default limits.
pub async fn spawn_grpc_server(
    engine: SearchEngine,
    write_policy: WritePolicy,
) -> Result<(SocketAddr, JoinHandle<()>), Box<dyn Error + Send + Sync>> {
    let config = GrpcServerConfig::new(write_policy, LoadTracker::new(DEFAULT_GRPC_MAX_CONCURRENCY));
    spawn_grpc_server_with_config(engine, config).await
}

/// Spawns a live gRPC server on `127.0.0.1:0` with explicit `GrpcServerConfig`.
pub async fn spawn_grpc_server_with_config(
    engine: SearchEngine,
    config: GrpcServerConfig,
) -> Result<(SocketAddr, JoinHandle<()>), Box<dyn Error + Send + Sync>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let incoming = bounded_nodelay_incoming(listener, config.max_connections);
    let router = build_grpc_router(engine, &config);

    let handle = tokio::spawn(async move {
        let _ = router.serve_with_incoming(incoming).await;
    });

    Ok((addr, handle))
}

/// Registers `SIGINT` and `SIGTERM` immediately when called and returns a future that waits for either.
///
/// Eager registration prevents signals arriving between bind/listen and the first poll from killing the process with the default OS action.
/// If registering either signal handler fails (or if a signal stream closes unexpectedly),
/// logs the error and abandons only that signal while continuing to wait for the remaining signal
/// rather than panicking or exiting immediately.
pub fn shutdown_signal() -> impl std::future::Future<Output = ()> + Send + 'static {
    #[cfg(unix)]
    let sigint = match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt()) {
        Ok(sig) => Some(sig),
        Err(err) => {
            tracing::error!(error = %err, "Failed to install SIGINT signal handler");
            None
        }
    };
    #[cfg(unix)]
    let sigterm = match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
        Ok(sig) => Some(sig),
        Err(err) => {
            tracing::error!(error = %err, "Failed to install SIGTERM signal handler");
            None
        }
    };

    #[cfg(unix)]
    async fn wait_unix_signal(mut sig: Option<tokio::signal::unix::Signal>, name: &str) {
        match sig.as_mut() {
            Some(stream) => {
                if stream.recv().await.is_none() {
                    tracing::error!("{name} signal stream closed unexpectedly");
                    std::future::pending::<()>().await;
                }
            }
            None => std::future::pending::<()>().await,
        }
    }

    async move {
        #[cfg(unix)]
        let ctrl_c = wait_unix_signal(sigint, "SIGINT");
        #[cfg(not(unix))]
        let ctrl_c = async {
            if let Err(err) = tokio::signal::ctrl_c().await {
                tracing::error!(error = %err, "Failed to install CTRL+C signal handler");
                std::future::pending::<()>().await;
            }
        };

        #[cfg(unix)]
        let terminate = wait_unix_signal(sigterm, "SIGTERM");
        #[cfg(not(unix))]
        let terminate = std::future::pending::<()>();

        tokio::select! {
            _ = ctrl_c => {},
            _ = terminate => {},
        }

        tracing::info!("Shutdown signal received, finishing in-flight requests...");
    }
}
