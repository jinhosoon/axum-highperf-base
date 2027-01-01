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
    use std::process::{Child, Command, Output};
    use std::time::Duration;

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

    /// RAII child process guard that kills and reaps the child if dropped before exiting.
    pub struct ChildGuard(Option<Child>);

    impl ChildGuard {
        pub fn spawn(cmd: &mut Command) -> Self {
            Self(Some(cmd.spawn().expect("spawn test child process")))
        }

        pub async fn send_signal_and_wait_exit(
            mut self,
            sig: &str,
            timeout: Duration,
            context: &str,
        ) -> Output {
            let child = self.0.as_mut().expect("child still owned");
            let pid = child.id().to_string();
            let kill_status = Command::new("kill")
                .args(["-s", sig, &pid])
                .status()
                .expect("send signal to child");
            assert!(kill_status.success(), "kill -s {sig} {pid} failed");

            let deadline = tokio::time::Instant::now() + timeout;
            while tokio::time::Instant::now() < deadline {
                if child.try_wait().expect("try_wait child").is_some() {
                    let exited = self.0.take().expect("child still owned");
                    return exited.wait_with_output().expect("collect child output");
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            panic!(
                "{context} did not exit within {}s after SIG{sig}",
                timeout.as_secs()
            );
        }
    }

    impl Drop for ChildGuard {
        fn drop(&mut self) {
            if let Some(mut child) = self.0.take() {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
    }
}
