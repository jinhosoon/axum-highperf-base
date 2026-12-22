use std::net::SocketAddr;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use domain::{LoadTracker, WritePolicy};
use grpc_service::{
    GrpcServerConfig, DEFAULT_GRPC_MAX_CONCURRENCY, DEFAULT_GRPC_MAX_CONCURRENT_STREAMS,
    DEFAULT_GRPC_MAX_CONNECTIONS, DEFAULT_GRPC_SHUTDOWN_DRAIN_TIMEOUT,
};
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

fn parse_bool_flag(raw: Option<&str>) -> bool {
    raw.map(str::trim)
        .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"))
}

fn parse_bounded_usize(raw: Option<&str>, default: usize, max: usize) -> usize {
    raw.map(str::trim)
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| (1..=max).contains(&n))
        .unwrap_or(default)
}

async fn shutdown_signal() {
    let ctrl_c = async {
        if let Err(err) = tokio::signal::ctrl_c().await {
            tracing::error!(error = %err, "Failed to install CTRL+C signal handler");
        }
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sig) => {
                sig.recv().await;
            }
            Err(err) => {
                tracing::error!(error = %err, "Failed to install SIGTERM signal handler");
                std::future::pending::<()>().await;
            }
        }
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
async fn main() -> ExitCode {
    init_tracing();

    let host = std::env::var("GRPC_HOST").unwrap_or_else(|_| "0.0.0.0".to_string());
    let port: u16 = std::env::var("GRPC_PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(50051);
    let addr: SocketAddr = match format!("{host}:{port}").parse() {
        Ok(addr) => addr,
        Err(err) => {
            tracing::error!(host = %host, port, error = %err, "Invalid GRPC_HOST:GRPC_PORT socket address");
            return ExitCode::FAILURE;
        }
    };

    let api_key: Option<Arc<str>> = std::env::var("API_KEY")
        .ok()
        .filter(|k| !k.is_empty())
        .map(Arc::from);
    let allow_unauthenticated_writes =
        parse_bool_flag(std::env::var("ALLOW_UNAUTHENTICATED_WRITES").ok().as_deref());
    let write_policy = WritePolicy::from_config(api_key, allow_unauthenticated_writes);
    if matches!(write_policy, WritePolicy::AllowAll) {
        tracing::warn!(
            "ALLOW_UNAUTHENTICATED_WRITES is enabled without API_KEY; gRPC writes are open"
        );
    }

    let max_items = parse_bounded_usize(
        std::env::var("MAX_IN_MEMORY_ITEMS").ok().as_deref(),
        DEFAULT_MAX_ITEMS,
        usize::MAX,
    );
    let max_concurrency = parse_bounded_usize(
        std::env::var("MAX_CONCURRENCY").ok().as_deref(),
        DEFAULT_GRPC_MAX_CONCURRENCY,
        tokio::sync::Semaphore::MAX_PERMITS,
    );
    let max_connections = parse_bounded_usize(
        std::env::var("GRPC_MAX_CONNECTIONS").ok().as_deref(),
        DEFAULT_GRPC_MAX_CONNECTIONS,
        4_096,
    );
    let max_concurrent_streams = parse_bounded_usize(
        std::env::var("GRPC_MAX_CONCURRENT_STREAMS").ok().as_deref(),
        DEFAULT_GRPC_MAX_CONCURRENT_STREAMS as usize,
        1_024,
    ) as u32;
    let shutdown_drain_timeout_secs = parse_bounded_usize(
        std::env::var("SHUTDOWN_DRAIN_TIMEOUT_SECS").ok().as_deref(),
        DEFAULT_GRPC_SHUTDOWN_DRAIN_TIMEOUT.as_secs() as usize,
        300,
    ) as u64;

    let engine = SearchEngine::with_max_items(max_items);
    let mut grpc_cfg = GrpcServerConfig::new(write_policy.clone(), LoadTracker::new(max_concurrency));
    grpc_cfg.max_connections = max_connections;
    grpc_cfg.max_concurrent_streams = max_concurrent_streams;
    grpc_cfg.shutdown_drain_timeout = Duration::from_secs(shutdown_drain_timeout_secs);

    tracing::info!(
        max_items,
        max_concurrency,
        max_connections,
        max_concurrent_streams,
        write_policy = ?match &write_policy {
            WritePolicy::RequireKey(_) => "RequireKey",
            WritePolicy::DenyAll => "DenyAll",
            WritePolicy::AllowAll => "AllowAll",
        },
        "gRPC search engine initialized"
    );

    if let Err(err) = grpc_service::serve_grpc(addr, engine, grpc_cfg, shutdown_signal()).await {
        tracing::error!(error = %err, "gRPC server exited with error");
        return ExitCode::FAILURE;
    }

    ExitCode::SUCCESS
}
