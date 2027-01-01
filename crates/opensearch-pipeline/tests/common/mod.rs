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

#[cfg(unix)]
#[allow(dead_code)]
pub mod fifo {
    use std::ops::Deref;
    use std::path::{Path, PathBuf};
    use std::process::Command;

    /// RAII named pipe (FIFO) removed automatically on drop.
    pub struct TestFifo(PathBuf);

    impl TestFifo {
        pub fn create(prefix: &str) -> Self {
            let path = std::env::temp_dir().join(format!(
                "{prefix}_{}.fifo",
                uuid::Uuid::new_v4().simple()
            ));
            let status = Command::new("mkfifo")
                .arg(&path)
                .status()
                .expect("create FIFO");
            assert!(status.success(), "mkfifo failed for {}", path.display());
            Self(path)
        }

        /// Opens the FIFO with `O_RDWR` so opening never blocks even without a peer reader/writer.
        pub fn open_read_write(&self) -> std::fs::File {
            std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&self.0)
                .expect("open FIFO read+write")
        }
    }

    impl Deref for TestFifo {
        type Target = Path;

        fn deref(&self) -> &Self::Target {
            &self.0
        }
    }

    impl Drop for TestFifo {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }
}
