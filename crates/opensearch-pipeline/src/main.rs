use std::process::ExitCode;

use opensearch_pipeline::cli::run_from_args;
use opensearch_pipeline::config::OpenSearchConfig;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::registry()
        .with(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("opensearch_pipeline=info")),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();

    let cfg = match OpenSearchConfig::from_env() {
        Ok(cfg) => cfg,
        Err(err) => {
            eprintln!("Configuration error: {err}");
            return ExitCode::FAILURE;
        }
    };

    match run_from_args(std::env::args(), cfg).await {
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
