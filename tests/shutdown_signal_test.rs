#[cfg(unix)]
#[tokio::test]
async fn rust_api_binary_exits_zero_on_sigint_and_sigterm() {
    use std::process::{Command, Stdio};
    use std::time::Duration;
    use test_support::child::ChildGuard;

    let bin = env!("CARGO_BIN_EXE_rust-api");
    for sig in ["INT", "TERM"] {
        let mut cmd = Command::new(bin);
        cmd.env("HOST", "127.0.0.1")
            .env("PORT", "0")
            .env("GRPC_PORT", "0")
            .env("RUST_LOG", "rust_api=info")
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        let mut guard = ChildGuard::spawn(&mut cmd);
        guard
            .wait_for_stdout_line("HTTP server listening on", Duration::from_secs(5), "rust-api")
            .await;
        let output = guard
            .send_signal_and_wait_exit(sig, Duration::from_secs(5), "rust-api")
            .await;
        assert_eq!(
            output.status.code(),
            Some(0),
            "expected exit 0 on SIG{sig}, got {:?}",
            output.status
        );
    }
}
