use std::process::ExitCode;
use std::time::Duration;

use opensearch_pipeline::cli::{run_command, run_offline_command, CliCommand};
use opensearch_pipeline::config::OpenSearchConfig;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};

/// Upper bound when shutting down Tokio after `run_command` finishes.
/// Prevents a cancelled `std::fs` FIFO open/read worker thread from hanging process exit.
const RUNTIME_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(1);

fn main() -> ExitCode {
    tracing_subscriber::registry()
        .with(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("opensearch_pipeline=info")),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();

    let cmd = match CliCommand::parse(std::env::args()) {
        Ok(cmd) => cmd,
        Err(err) => {
            eprintln!("Error: {err}");
            return ExitCode::FAILURE;
        }
    };

    match run_offline_command(&cmd) {
        Ok(Some(output)) => {
            println!("{output}");
            return ExitCode::SUCCESS;
        }
        Ok(None) => {}
        Err(err) => {
            eprintln!("Error: {err}");
            return ExitCode::FAILURE;
        }
    }

    let cfg = match OpenSearchConfig::from_env() {
        Ok(cfg) => cfg,
        Err(err) => {
            eprintln!("Configuration error: {err}");
            return ExitCode::FAILURE;
        }
    };

    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(err) => {
            eprintln!("Failed to initialize runtime: {err}");
            return ExitCode::FAILURE;
        }
    };

    let result = runtime.block_on(run_command(cmd, cfg));
    // All in-flight batch draining, refresh restore, and unlock calls complete before `run_command` returns.
    runtime.shutdown_timeout(RUNTIME_SHUTDOWN_TIMEOUT);

    match result {
        Ok(output) => {
            println!("{output}");
            ExitCode::SUCCESS
        }
        Err(err) => {
            eprintln!("Error: {err}");
            ExitCode::FAILURE
        }
    }
}
