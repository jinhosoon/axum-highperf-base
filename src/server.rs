use std::error::Error;
use std::future::Future;

use grpc_service::serve_grpc_with_listener;
use tokio::net::TcpListener;
use tokio::sync::watch;

use crate::config::AppConfig;
use crate::http::create_router;
use crate::loader::{load_corpus_jsonl, DEFAULT_LOADER_BATCH_SIZE};
use crate::store::ItemRepo;

/// 단일 프로세스 안에서 REST(`http_listener`)와 선택적 gRPC(`grpc_listener`, A안 `GRPC_PORT` 설정 시)를
/// **동일한 `ItemRepo`(`SearchEngine`) 인스턴스**로 동시 구동하고, 하나의 `shutdown` 신호로 우아하게 종료합니다.
///
/// - `config.initial_corpus_jsonl`이 설정된 경우 서버는 즉시 TCP 수락을 시작(`/health` → `200`, `/ready` → `503 warming_up`)하고,
///   백그라운드 스트리밍 로더가 적재를 완료하면 `/ready`가 자동으로 `200 ready`로 전환됩니다.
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

    let app = create_router(repo.clone(), config);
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
            let api_key = config.api_key.clone();
            let grpc_shutdown = async move {
                if !*shutdown_rx_grpc.borrow() {
                    let _ = shutdown_rx_grpc.changed().await;
                }
            };

            let (http_res, grpc_res) = tokio::join!(
                axum::serve(http_listener, app).with_graceful_shutdown(http_shutdown),
                serve_grpc_with_listener(g_listener, engine, api_key, grpc_shutdown),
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
