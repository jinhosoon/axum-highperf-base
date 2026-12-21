use rust_api::{run_healthcheck, serve_unified, telemetry, AppConfig, ItemRepo};
use tokio::net::TcpListener;

#[tokio::main]
async fn main() {
    let config = AppConfig::from_env();

    // ── 컨테이너 HEALTHCHECK 모드 (`rust-api --healthcheck`) ──
    if std::env::args().any(|arg| arg == "--healthcheck") {
        std::process::exit(if run_healthcheck(config.port) { 0 } else { 1 });
    }

    // ── 로깅 초기화 ──
    telemetry::init_tracing();

    // ── 의존성 주입 (Outbound SearchEngine → Unified HTTP + optional gRPC Server) ──
    let repository = ItemRepo::from_config(&config)
        .await
        .expect("Failed to initialize item repository");
    tracing::info!(
        backend = repository.backend_name(),
        max_items = config.max_in_memory_items,
        grpc_port = ?config.grpc_port,
        initial_corpus = ?config.initial_corpus_jsonl,
        "Storage adapter initialized"
    );

    let http_listener = TcpListener::bind(config.bind_addr())
        .await
        .expect("Failed to bind HTTP TCP listener");

    let grpc_listener = match config.grpc_socket_addr() {
        Some(Ok(addr)) => Some(
            TcpListener::bind(addr)
                .await
                .expect("Failed to bind gRPC TCP listener"),
        ),
        Some(Err(err)) => panic!("Invalid GRPC_HOST:GRPC_PORT socket address: {err}"),
        None => None,
    };

    serve_unified(
        http_listener,
        grpc_listener,
        repository,
        &config,
        telemetry::shutdown_signal(),
    )
    .await
    .expect("Unified server exited with error");
}
