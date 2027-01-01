use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::put;
use axum::{Json, Router};
use serde_json::json;
use tokio::net::TcpListener;

use super::WriteBlockGuard;
use crate::client::OpenSearchClient;
use crate::config::{IndexName, OpenSearchConfig};

#[derive(Clone, Default)]
struct BufWriter(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for BufWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for BufWriter {
    type Writer = BufWriter;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

#[test]
fn write_block_guard_drop_outside_runtime_logs_recovery_and_unlocks() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();

    let (server, unlocked, guard) = rt.block_on(async {
        let unlocked = Arc::new(Mutex::new(0usize));
        let unlocked_srv = unlocked.clone();
        let app = Router::new().route(
            "/{index}/_settings",
            put(move |Json(body): Json<serde_json::Value>| {
                let unlocked_srv = unlocked_srv.clone();
                async move {
                    if body["index"]["blocks"]["write"].as_bool() == Some(false) {
                        *unlocked_srv.lock().unwrap() += 1;
                    }
                    (StatusCode::OK, Json(json!({ "acknowledged": true }))).into_response()
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let cfg = OpenSearchConfig::new_insecure_http(format!("http://{addr}")).unwrap();
        let client = OpenSearchClient::new(cfg).unwrap();
        let index = IndexName::try_new("idx_guard_write").unwrap();
        let guard = WriteBlockGuard::new(client, index);
        (server, unlocked, guard)
    });

    // Drop on a plain non-Tokio thread while `rt` is still alive: Handle::try_current() is Err here.
    let logs = BufWriter::default();
    let logs_thread = logs.clone();
    std::thread::spawn(move || {
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(logs_thread)
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            drop(guard);
        });
    })
    .join()
    .unwrap();

    let log_text = String::from_utf8_lossy(&logs.0.lock().unwrap()).to_string();
    assert!(
        log_text.contains("idx_guard_write") && log_text.contains("unlock"),
        "expected index name and recovery command in warning, got: {log_text}"
    );

    rt.block_on(async {
        for _ in 0..40 {
            if *unlocked.lock().unwrap() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        assert_eq!(*unlocked.lock().unwrap(), 1);
        server.abort();
    });
}
