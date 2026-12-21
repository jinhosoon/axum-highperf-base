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

/// 단일 프로세스 안에서 REST(`http_listener`)와 선택적 gRPC(`grpc_listener`, A안 `GRPC_PORT` 설정 시)를
/// **동일한 `ItemRepo`(`SearchEngine`) · `WritePolicy` · `LoadTracker` 예산**으로 동시 구동합니다.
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
    if let Some(corpus_path) = config.initial_corpus_jsonl.clone() {
        repo.set_ready(false);
        let loader_repo = repo.clone();
        tokio::spawn(async move {
            if let Err(err) =
                load_corpus_jsonl(&loader_repo, &corpus_path, DEFAULT_LOADER_BATCH_SIZE).await
            {
                tracing::error!(
                    path = %corpus_path.display(),
                    error = %err,
                    "Initial corpus load failed; keeping /ready in 503 warming_up state"
                );
            }
        });
    }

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

    let (shutdown_tx, shutdown_rx_http) = watch::channel(false);
    let mut shutdown_rx_grpc = shutdown_tx.subscribe();

    tokio::spawn(async move {
        shutdown.await;
        let _ = shutdown_tx.send(true);
    });

    let http_shutdown = async move {
        let mut rx = shutdown_rx_http;
        if !*rx.borrow() {
            let _ = rx.changed().await;
        }
    };

    match grpc_listener {
        Some(g_listener) => {
            let engine = repo.as_search_engine().clone();
            let mut grpc_cfg = GrpcServerConfig::new(write_policy, shared_tracker);
            grpc_cfg.request_timeout = Duration::from_secs(config.request_timeout_secs);
            grpc_cfg.max_connections = config.grpc_max_connections;
            grpc_cfg.max_concurrent_streams = config.grpc_max_concurrent_streams;
            let grpc_shutdown = async move {
                if !*shutdown_rx_grpc.borrow() {
                    let _ = shutdown_rx_grpc.changed().await;
                }
            };

            let (http_res, grpc_res) = tokio::join!(
                axum::serve(http_listener, app).with_graceful_shutdown(http_shutdown),
                serve_grpc_with_listener(g_listener, engine, grpc_cfg, grpc_shutdown),
            );
            http_res?;
            grpc_res?;
        }
        None => {
            axum::serve(http_listener, app)
                .with_graceful_shutdown(http_shutdown)
                .await?;
        }
    }

    Ok(())
}
