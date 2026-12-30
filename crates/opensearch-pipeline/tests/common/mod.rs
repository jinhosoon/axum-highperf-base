use std::net::SocketAddr;
use std::time::Duration;

use opensearch_pipeline::client::OpenSearchClient;
use opensearch_pipeline::config::OpenSearchConfig;

/// Creates an insecure HTTP `OpenSearchClient` targeting a local mock server, with optional request timeout (ms).
pub fn make_client(addr: SocketAddr, timeout_ms: Option<u64>) -> OpenSearchClient {
    let mut cfg = OpenSearchConfig::new_insecure_http(format!("http://{addr}")).unwrap();
    if let Some(ms) = timeout_ms {
        cfg = cfg.with_request_timeout(Duration::from_millis(ms)).unwrap();
    }
    OpenSearchClient::new(cfg).unwrap()
}
