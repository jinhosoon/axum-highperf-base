use std::net::SocketAddr;
use std::sync::Arc;

use search_core::{SearchEngine, DEFAULT_MAX_ITEMS};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

fn init_tracing() {
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "grpc_service=info".into()),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();
}

async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("Failed to install CTRL+C signal handler");
    };

    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("Failed to install SIGTERM signal handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }

    tracing::info!("Shutdown signal received, stopping gRPC server...");
}

#[tokio::main]
async fn main() {
    init_tracing();

    let host = std::env::var("GRPC_HOST").unwrap_or_else(|_| "0.0.0.0".to_string());
    let port: u16 = std::env::var("GRPC_PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(50051);
    let addr: SocketAddr = format!("{host}:{port}")
        .parse()
        .expect("Valid GRPC_HOST:GRPC_PORT socket address");

    let api_key: Option<Arc<str>> = std::env::var("API_KEY")
        .ok()
        .filter(|k| !k.is_empty())
        .map(Arc::from);
    let max_items = std::env::var("MAX_IN_MEMORY_ITEMS")
        .ok()
        .and_then(|raw| raw.trim().parse::<usize>().ok())
        .filter(|&n| n >= 1)
        .unwrap_or(DEFAULT_MAX_ITEMS);

    let engine = SearchEngine::with_max_items(max_items);
    let api_key_protected = api_key.is_some();
    tracing::info!(
        max_items,
        api_key_protected,
        "gRPC search engine initialized"
    );

    grpc_service::serve_grpc(addr, engine, api_key, shutdown_signal())
        .await
        .expect("gRPC server exited with error");
}
