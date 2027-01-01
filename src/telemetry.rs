use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

pub use grpc_service::shutdown_signal;

/// 구조화 로깅(Tracing) 초기화
pub fn init_tracing() {
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "rust_api=debug,grpc_service=info,tower_http=debug".into()),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();
}
