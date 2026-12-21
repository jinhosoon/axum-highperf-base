use std::process::ExitCode;

use rust_api::{run_healthcheck, serve_unified_from_config, telemetry, AppConfig, ItemRepo, WritePolicy};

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

    if let Err(err) =
        serve_unified_from_config(repository, &config, telemetry::shutdown_signal()).await
    {
        tracing::error!(error = %err, "Unified server exited with error");
        return ExitCode::FAILURE;
    }

    ExitCode::SUCCESS
}
