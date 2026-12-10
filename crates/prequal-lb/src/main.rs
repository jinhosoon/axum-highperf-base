use prequal_lb::{serve_proxy, PrequalConfig};
use rust_api::telemetry;

#[tokio::main]
async fn main() {
    telemetry::init_tracing();

    let config = PrequalConfig::from_env();
    serve_proxy(config, telemetry::shutdown_signal())
        .await
        .expect("Prequal proxy exited with error");
}
