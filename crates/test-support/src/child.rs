use std::io::{BufRead, BufReader};
use std::process::{Child, ChildStdout, Command, Output};
use std::time::Duration;

/// RAII child process guard that kills and reaps the child if dropped before exiting.
pub struct ChildGuard {
    child: Option<Child>,
    stdout: Option<BufReader<ChildStdout>>,
}

impl ChildGuard {
    pub fn spawn(cmd: &mut Command) -> Self {
        Self {
            child: Some(cmd.spawn().expect("spawn test child process")),
            stdout: None,
        }
    }

    /// Reads piped stdout until a line contains `needle`, bounded by `timeout`.
    ///
    /// Keeps the `BufReader` alive on the guard afterward so the child never hits `SIGPIPE`
    /// when logging during shutdown.
    pub async fn wait_for_stdout_line(&mut self, needle: &str, timeout: Duration, context: &str) {
        let mut reader = self.stdout.take().unwrap_or_else(|| {
            let stdout = self
                .child
                .as_mut()
                .expect("child still owned")
                .stdout
                .take()
                .expect("child stdout must be piped");
            BufReader::new(stdout)
        });
        let needle_owned = needle.to_string();

        let res = tokio::time::timeout(
            timeout,
            tokio::task::spawn_blocking(move || {
                let mut line = String::new();
                while reader.read_line(&mut line).expect("read child stdout") > 0 {
                    if line.contains(&needle_owned) {
                        return (true, reader);
                    }
                    line.clear();
                }
                (false, reader)
            }),
        )
        .await;

        match res {
            Ok(Ok((found, reader))) => {
                self.stdout = Some(reader);
                assert!(found, "{context} exited stdout before logging '{needle}'");
            }
            Ok(Err(join_err)) => panic!("{context} stdout reader task failed: {join_err}"),
            Err(_) => panic!(
                "{context} did not log '{needle}' within {}s",
                timeout.as_secs()
            ),
        }
    }

    /// Sends `sig` via `kill -s <sig>` and asynchronously waits up to `timeout` for exit.
    ///
    /// Async sleeping allows in-process mock servers running on the same Tokio runtime to respond
    /// while waiting for the child process to drain and exit.
    pub async fn send_signal_and_wait_exit(
        mut self,
        sig: &str,
        timeout: Duration,
        context: &str,
    ) -> Output {
        let child = self.child.as_mut().expect("child still owned");
        let pid = child.id().to_string();
        let kill_status = Command::new("kill")
            .args(["-s", sig, &pid])
            .status()
            .expect("send signal to child");
        assert!(kill_status.success(), "kill -s {sig} {pid} failed");

        let deadline = tokio::time::Instant::now() + timeout;
        while tokio::time::Instant::now() < deadline {
            if child.try_wait().expect("try_wait child").is_some() {
                let exited = self.child.take().expect("child still owned");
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
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}
