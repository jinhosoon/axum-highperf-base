use std::error::Error;
use std::future::Future;
use std::io;
use std::time::Duration;

use domain::LoadTracker;
use grpc_service::{
    bounded_nodelay_incoming_with_handle, serve_grpc_with_incoming, tokio_stream,
    tonic::transport::server::Connected, GrpcServerConfig,
};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_stream::Stream;

use crate::config::AppConfig;
use crate::http::create_router_with_tracker;
use crate::loader::{load_corpus_jsonl, DEFAULT_LOADER_BATCH_SIZE};
use crate::store::ItemRepo;

async fn wait_for_shutdown(mut rx: watch::Receiver<bool>) {
    if !*rx.borrow() {
        let _ = rx.changed().await;
    }
}

/// `AppConfig`에 지정된 HTTP 및 선택적 gRPC 주소를 바인딩하여 통합 서버를 구동합니다.
/// gRPC 바인딩 실패 시 이미 열린 HTTP 리스너는 즉시 드롭됩니다.
pub async fn serve_unified_from_config<F>(
    repo: ItemRepo,
    config: &AppConfig,
    shutdown: F,
) -> Result<(), Box<dyn Error + Send + Sync>>
where
    F: Future<Output = ()> + Send + 'static,
{
    let http_listener = TcpListener::bind(config.bind_addr()).await?;
    let grpc_listener = match config.grpc_socket_addr() {
        Some(Ok(addr)) => Some(TcpListener::bind(addr).await?),
        Some(Err(err)) => return Err(Box::new(err)),
        None => None,
    };

    serve_unified(http_listener, grpc_listener, repo, config, shutdown).await
}

/// 단일 프로세스 안에서 REST(`http_listener`)와 선택적 gRPC(`grpc_listener`, A안 `GRPC_PORT` 설정 시)를
/// **동일한 `ItemRepo`(`SearchEngine`) · `WritePolicy` · `LoadTracker` 예산**으로 동시 구동합니다.
///
/// - 라이브러리 함수이므로 `std::process::exit`를 호출하지 않습니다.
/// - `INITIAL_CORPUS_JSONL` 적재 실패/패닉 또는 HTTP/gRPC 중 한쪽 서버의 조기 실패 시
///   즉시 `shutdown` 신호를 브로드캐스트해 두 리스너를 모두 닫고 `Err`를 반환합니다.
/// - 외부 `shutdown` 신호가 먼저 도달하면 진행 중인 로더를 `abort()`하고 `Cancelled`를 무시한 뒤 `Ok(())`를 반환합니다.
pub async fn serve_unified<F>(
    http_listener: TcpListener,
    grpc_listener: Option<TcpListener>,
    repo: ItemRepo,
    config: &AppConfig,
    shutdown: F,
) -> Result<(), Box<dyn Error + Send + Sync>>
where
    F: Future<Output = ()> + Send + 'static,
{
    match grpc_listener {
        Some(g_listener) => {
            let g_addr = g_listener.local_addr()?;
            let (incoming, accept_task) =
                bounded_nodelay_incoming_with_handle(g_listener, config.grpc_max_connections);
            tracing::info!(
                addr = %g_addr,
                max_connections = config.grpc_max_connections,
                max_concurrent_streams = config.grpc_max_concurrent_streams,
                timeout_secs = config.request_timeout_secs,
                "🚀 gRPC server listening"
            );
            let res =
                serve_unified_with_incoming(http_listener, Some(incoming), repo, config, shutdown)
                    .await;
            let _ = accept_task.await;
            res
        }
        None => {
            serve_unified_with_incoming(
                http_listener,
                Option::<tokio_stream::Empty<io::Result<tokio::net::TcpStream>>>::None,
                repo,
                config,
                shutdown,
            )
            .await
        }
    }
}

/// 커스텀 gRPC incoming 스트림을 받는 통합 서버 실행 함수 (테스트에서 조기 accept 에러 전파 검증에 사용).
pub async fn serve_unified_with_incoming<I, IO, IE, F>(
    http_listener: TcpListener,
    grpc_incoming: Option<I>,
    repo: ItemRepo,
    config: &AppConfig,
    shutdown: F,
) -> Result<(), Box<dyn Error + Send + Sync>>
where
    I: Stream<Item = Result<IO, IE>> + Send + 'static,
    IO: AsyncRead + AsyncWrite + Connected + Unpin + Send + 'static,
    IE: Into<Box<dyn Error + Send + Sync>> + Send + 'static,
    F: Future<Output = ()> + Send + 'static,
{
    let (shutdown_tx, shutdown_rx_http) = watch::channel(false);
    let shutdown_rx_grpc = shutdown_tx.subscribe();

    let (mut loader_handle, loader_abort) = match config.initial_corpus_jsonl.clone() {
        Some(corpus_path) => {
            repo.set_ready(false);
            let loader_repo = repo.clone();
            let handle = tokio::spawn(async move {
                load_corpus_jsonl(&loader_repo, &corpus_path, DEFAULT_LOADER_BATCH_SIZE).await
            });
            let abort = handle.abort_handle();
            (Some(handle), Some(abort))
        }
        None => (None, None),
    };

    let write_policy = config.write_policy();
    let max_rif = config
        .max_concurrency
        .min(tokio::sync::Semaphore::MAX_PERMITS);
    let shared_tracker = LoadTracker::new(max_rif);

    let app = create_router_with_tracker(
        repo.clone(),
        config,
        write_policy.clone(),
        shared_tracker.clone(),
    );
    tracing::info!("🚀 HTTP server listening on {}", http_listener.local_addr()?);

    let mut http_task = tokio::spawn(async move {
        axum::serve(http_listener, app)
            .with_graceful_shutdown(wait_for_shutdown(shutdown_rx_http))
            .await
            .map_err(|e| Box::new(e) as Box<dyn Error + Send + Sync>)
    });

    let mut grpc_task = grpc_incoming.map(|incoming| {
        let engine = repo.as_search_engine().clone();
        let mut grpc_cfg = GrpcServerConfig::new(write_policy, shared_tracker);
        grpc_cfg.request_timeout = Duration::from_secs(config.request_timeout_secs);
        grpc_cfg.shutdown_drain_timeout = config.shutdown_drain_timeout;
        grpc_cfg.max_connections = config.grpc_max_connections;
        grpc_cfg.max_concurrent_streams = config.grpc_max_concurrent_streams;
        tokio::spawn(async move {
            serve_grpc_with_incoming(
                incoming,
                engine,
                grpc_cfg,
                wait_for_shutdown(shutdown_rx_grpc),
            )
            .await
        })
    });

    tokio::pin!(shutdown);
    let mut loader_done = loader_handle.is_none();
    let mut http_done = false;
    let mut grpc_done = grpc_task.is_none();
    let mut failure: Option<Box<dyn Error + Send + Sync>> = None;

    loop {
        tokio::select! {
            biased;
            // 1. 외부 SIGTERM/Ctrl+C가 항상 최우선 (로더/서버 에러와 동시 발생 시 정상 종료 우선)
            _ = &mut shutdown => {
                if let Some(abort) = &loader_abort {
                    abort.abort();
                }
                let _ = shutdown_tx.send(true);
                break;
            }
            // 2. 코퍼스 로더 감시 (성공 시 pending으로 전환되어 서버 계속 구동; 실패/패닉 시 fail-fast 전파)
            loader_res = async {
                match loader_handle.as_mut() {
                    Some(handle) => handle.await,
                    None => std::future::pending().await,
                }
            }, if !loader_done => {
                loader_done = true;
                match loader_res {
                    Ok(Ok(_stats)) => {}
                    Ok(Err(err)) => {
                        tracing::error!(
                            error = %err,
                            "Initial corpus load failed; initiating fail-fast server shutdown"
                        );
                        failure = Some(Box::new(err));
                        let _ = shutdown_tx.send(true);
                        break;
                    }
                    Err(join_err) if join_err.is_cancelled() => {
                        let _ = shutdown_tx.send(true);
                        break;
                    }
                    Err(join_err) => {
                        tracing::error!(
                            error = %join_err,
                            "Initial corpus loader panicked; initiating fail-fast server shutdown"
                        );
                        failure = Some(Box::new(join_err));
                        let _ = shutdown_tx.send(true);
                        break;
                    }
                }
            }
            // 3. HTTP 서버 조기 종료/에러 감시 -> 즉시 gRPC 리스너 닫고 Err 반환
            http_res = &mut http_task, if !http_done => {
                http_done = true;
                let _ = shutdown_tx.send(true);
                match http_res {
                    Ok(Ok(())) => {
                        failure = Some("HTTP server exited unexpectedly before shutdown".into());
                    }
                    Ok(Err(err)) => {
                        tracing::error!(error = %err, "HTTP server failed; stopping gRPC server");
                        failure = Some(err);
                    }
                    Err(join_err) => {
                        tracing::error!(error = %join_err, "HTTP server task panicked; stopping gRPC server");
                        failure = Some(Box::new(join_err));
                    }
                }
                break;
            }
            // 4. gRPC 서버 조기 종료/에러 감시 -> 즉시 HTTP 리스너 닫고 Err 반환
            grpc_res = async {
                match grpc_task.as_mut() {
                    Some(task) => task.await,
                    None => std::future::pending().await,
                }
            }, if !grpc_done => {
                grpc_done = true;
                let _ = shutdown_tx.send(true);
                match grpc_res {
                    Ok(Ok(())) => {
                        failure = Some("gRPC server exited unexpectedly before shutdown".into());
                    }
                    Ok(Err(err)) => {
                        tracing::error!(error = %err, "gRPC server failed; stopping HTTP server");
                        failure = Some(err);
                    }
                    Err(join_err) => {
                        tracing::error!(error = %join_err, "gRPC server task panicked; stopping HTTP server");
                        failure = Some(Box::new(join_err));
                    }
                }
                break;
            }
        }
    }

    if !loader_done {
        if let Some(abort) = loader_abort {
            abort.abort();
        }
        if let Some(handle) = loader_handle {
            if let Ok(Err(err)) = handle.await {
                tracing::debug!(error = %err, "Loader ended with error during shutdown");
            }
        }
    }

    let drain_timeout = config.shutdown_drain_timeout;
    let http_abort = http_task.abort_handle();
    let grpc_abort = grpc_task.as_ref().map(|t| t.abort_handle());

    // HTTP와 gRPC를 병렬로 함께 기다리며 둘을 합친 전체 drain 대기에 단일 시간 상한을 적용합니다.
    let drain_fut = async {
        let http_fut = async {
            if !http_done {
                Some(http_task.await)
            } else {
                None
            }
        };
        let grpc_fut = async {
            if !grpc_done {
                match grpc_task {
                    Some(task) => Some(task.await),
                    None => None,
                }
            } else {
                None
            }
        };
        tokio::join!(http_fut, grpc_fut)
    };

    match tokio::time::timeout(drain_timeout, drain_fut).await {
        Ok((http_res, grpc_res)) => {
            if let Some(res) = http_res {
                match res {
                    Ok(Ok(())) => {}
                    Ok(Err(err)) => {
                        if failure.is_none() {
                            failure = Some(err);
                        }
                    }
                    Err(join_err) => {
                        if failure.is_none() {
                            failure = Some(Box::new(join_err));
                        }
                    }
                }
            }
            if let Some(res) = grpc_res {
                match res {
                    Ok(Ok(())) => {}
                    Ok(Err(err)) => {
                        if failure.is_none() {
                            failure = Some(err);
                        }
                    }
                    Err(join_err) => {
                        if failure.is_none() {
                            failure = Some(Box::new(join_err));
                        }
                    }
                }
            }
        }
        Err(_) => {
            tracing::warn!(
                drain_timeout_ms = drain_timeout.as_millis() as u64,
                "Graceful shutdown drain timed out; aborting remaining server tasks"
            );
            if !http_done {
                http_abort.abort();
            }
            if !grpc_done {
                if let Some(abort) = grpc_abort {
                    abort.abort();
                }
            }
            // 참고: axum/tonic 내부에서 연결 태스크는 별도로 spawn되어 서버 태스크 abort()로
            // 즉시 죽지 않지만, `main`이 반환되면 Tokio 런타임과 함께 정리됩니다.
        }
    }

    match failure {
        Some(err) => Err(err),
        None => Ok(()),
    }
}
