use std::process::ExitCode;

use rust_api::{run_healthcheck, serve_unified, telemetry, AppConfig, ItemRepo, WritePolicy};
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> ExitCode {
    let config = AppConfig::from_env();

    // ── 컨테이너 HEALTHCHECK 모드 (`rust-api --healthcheck`) ──
    if std::env::args().any(|arg| arg == "--healthcheck") {
        return if run_healthcheck(config.port) {
            ExitCode::SUCCESS
        } else {
            ExitCode::FAILURE
        };
    }

    // ── 로깅 초기화 ──
    telemetry::init_tracing();

    let write_policy = config.write_policy();
    if matches!(write_policy, WritePolicy::AllowAll) {
        tracing::warn!(
            "ALLOW_UNAUTHENTICATED_WRITES is enabled without API_KEY; REST/gRPC writes are open"
        );
    }

    // ── 의존성 주입 (Outbound SearchEngine → Unified HTTP + optional gRPC Server) ──
    let repository = match ItemRepo::from_config(&config).await {
        Ok(repo) => repo,
        Err(err) => {
            tracing::error!(error = %err, "Failed to initialize item repository");
            return ExitCode::FAILURE;
        }
    };
    tracing::info!(
        backend = repository.backend_name(),
        max_items = config.max_in_memory_items,
        grpc_port = ?config.grpc_port,
        grpc_max_connections = config.grpc_max_connections,
        grpc_max_concurrent_streams = config.grpc_max_concurrent_streams,
        initial_corpus = ?config.initial_corpus_jsonl,
        write_policy = match &write_policy {
            WritePolicy::RequireKey(_) => "RequireKey",
            WritePolicy::DenyAll => "DenyAll",
            WritePolicy::AllowAll => "AllowAll",
        },
        "Storage adapter initialized"
    );

    let http_listener = match TcpListener::bind(config.bind_addr()).await {
        Ok(listener) => listener,
        Err(err) => {
            tracing::error!(addr = %config.bind_addr(), error = %err, "Failed to bind HTTP TCP listener");
            return ExitCode::FAILURE;
        }
    };

    let grpc_listener = match config.grpc_socket_addr() {
        Some(Ok(addr)) => match TcpListener::bind(addr).await {
            Ok(listener) => Some(listener),
            Err(err) => {
                tracing::error!(addr = %addr, error = %err, "Failed to bind gRPC TCP listener");
                return ExitCode::FAILURE;
            }
        },
        Some(Err(err)) => {
            tracing::error!(error = %err, "Invalid GRPC_HOST:GRPC_PORT socket address");
            return ExitCode::FAILURE;
        }
        None => None,
    };

    if let Err(err) = serve_unified(
        http_listener,
        grpc_listener,
        repository,
        &config,
        telemetry::shutdown_signal(),
    )
    .await
    {
        tracing::error!(error = %err, "Unified server exited with error");
        return ExitCode::FAILURE;
    }

    ExitCode::SUCCESS
}
