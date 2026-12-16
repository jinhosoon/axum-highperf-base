use std::net::SocketAddr;

use rust_api::{telemetry, AppConfig, ItemRepo};

#[tokio::main]
async fn main() {
    telemetry::init_tracing();

    let config = AppConfig::from_env();
    let host = std::env::var("GRPC_HOST").unwrap_or_else(|_| "0.0.0.0".to_string());
    let port: u16 = std::env::var("GRPC_PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(50051);
    let addr: SocketAddr = format!("{host}:{port}")
        .parse()
        .expect("Valid GRPC_HOST:GRPC_PORT socket address");

    let repo = ItemRepo::from_config(&config)
        .await
        .expect("Failed to initialize item repository");
    let api_key_protected = config.api_key.as_deref().is_some_and(|k| !k.is_empty());
    tracing::info!(
        backend = repo.backend_name(),
        api_key_protected,
        "gRPC storage adapter initialized"
    );
    grpc_service::serve_grpc(addr, repo, config.api_key, telemetry::shutdown_signal())
        .await
        .expect("gRPC server exited with error");
}
