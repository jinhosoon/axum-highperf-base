use std::error::Error;
use std::future::Future;
use std::time::Duration;

use domain::LoadTracker;
use grpc_service::{serve_grpc_with_listener, GrpcServerConfig};
use tokio::net::TcpListener;
use tokio::sync::watch;

use crate::config::AppConfig;
use crate::http::create_router_with_tracker;
use crate::loader::{load_corpus_jsonl, DEFAULT_LOADER_BATCH_SIZE};
use crate::store::ItemRepo;

async fn wait_for_shutdown(mut rx: watch::Receiver<bool>) {
    if !*rx.borrow() {
        let _ = rx.changed().await;
    }
}

/// 단일 프로세스 안에서 REST(`http_listener`)와 선택적 gRPC(`grpc_listener`, A안 `GRPC_PORT` 설정 시)를
/// **동일한 `ItemRepo`(`SearchEngine`) · `WritePolicy` · `LoadTracker` 예산**으로 동시 구동합니다.
///
/// - 라이브러리 함수이므로 `std::process::exit`를 호출하지 않습니다.
/// - `INITIAL_CORPUS_JSONL` 적재 실패/패닉 시 `shutdown` 신호를 브로드캐스트하여 두 리스너를 모두 닫고 `Err`를 반환합니다.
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

    let http_task = tokio::spawn(async move {
        axum::serve(http_listener, app)
            .with_graceful_shutdown(wait_for_shutdown(shutdown_rx_http))
            .await
            .map_err(|e| Box::new(e) as Box<dyn Error + Send + Sync>)
    });

    let grpc_task = grpc_listener.map(|g_listener| {
        let engine = repo.as_search_engine().clone();
        let mut grpc_cfg = GrpcServerConfig::new(write_policy, shared_tracker);
        grpc_cfg.request_timeout = Duration::from_secs(config.request_timeout_secs);
        grpc_cfg.max_connections = config.grpc_max_connections;
        grpc_cfg.max_concurrent_streams = config.grpc_max_concurrent_streams;
        tokio::spawn(async move {
            serve_grpc_with_listener(
                g_listener,
                engine,
                grpc_cfg,
                wait_for_shutdown(shutdown_rx_grpc),
            )
            .await
        })
    });

    tokio::pin!(shutdown);
    let mut loader_done = loader_handle.is_none();

    let failure: Option<Box<dyn Error + Send + Sync>> = tokio::select! {
        biased;
        // 외부 SIGTERM/Ctrl+C가 항상 최우선 (로더 에러와 동시 발생 시 정상 종료 우선)
        _ = &mut shutdown => {
            if let Some(abort) = &loader_abort {
                abort.abort();
            }
            let _ = shutdown_tx.send(true);
            None
        }
        loader_res = async {
            if let Some(handle) = loader_handle.as_mut() {
                handle.await
            } else {
                std::future::pending().await
            }
        }, if !loader_done => {
            loader_done = true;
            match loader_res {
                Ok(Ok(_stats)) => {
                    // 로더 성공 시에는 셧다운을 트리거하지 않고 외부 종료 신호까지 계속 서빙
                    shutdown.await;
                    let _ = shutdown_tx.send(true);
                    None
                }
                Ok(Err(err)) => {
                    tracing::error!(
                        error = %err,
                        "Initial corpus load failed; initiating fail-fast server shutdown"
                    );
                    let _ = shutdown_tx.send(true);
                    Some(Box::new(err))
                }
                Err(join_err) if join_err.is_cancelled() => {
                    let _ = shutdown_tx.send(true);
                    None
                }
                Err(join_err) => {
                    tracing::error!(
                        error = %join_err,
                        "Initial corpus loader panicked; initiating fail-fast server shutdown"
                    );
                    let _ = shutdown_tx.send(true);
                    Some(Box::new(join_err))
                }
            }
        }
    };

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

    let http_res = http_task.await;
    let grpc_res = match grpc_task {
        Some(task) => Some(task.await),
        None => None,
    };

    if let Some(err) = failure {
        return Err(err);
    }
    match http_res {
        Ok(Ok(())) => {}
        Ok(Err(e)) => return Err(e),
        Err(join_err) => return Err(Box::new(join_err)),
    }
    if let Some(res) = grpc_res {
        match res {
            Ok(Ok(())) => {}
            Ok(Err(e)) => return Err(e),
            Err(join_err) => return Err(Box::new(join_err)),
        }
    }

    Ok(())
}
