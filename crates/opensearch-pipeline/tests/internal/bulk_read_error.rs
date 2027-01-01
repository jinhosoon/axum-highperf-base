use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::post;
use axum::{Json, Router};
use serde_json::json;
use test_support::fixtures::fixture_paper_lines;
use tokio::io::{AsyncBufRead, AsyncRead, ReadBuf};
use tokio::net::TcpListener;
use tokio::sync::watch;

use super::{stream_bulk_reader, IndexBulkOp};
use crate::client::OpenSearchClient;
use crate::config::{BulkIngestConfig, IndexName, OpenSearchConfig};
use crate::error::PipelineError;

/// Yields two valid paper lines (triggering dispatch of batch 1 on line 2), then returns an `io::Error`.
struct FailAfterSecondLine {
    lines: Vec<String>,
    idx: usize,
    pos: usize,
    failed_once: bool,
}

impl AsyncRead for FailAfterSecondLine {
    fn poll_read(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        _buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

impl AsyncBufRead for FailAfterSecondLine {
    fn poll_fill_buf(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<&[u8]>> {
        let this = self.get_mut();
        if this.idx >= this.lines.len() {
            if this.failed_once {
                return Poll::Ready(Ok(&[]));
            }
            this.failed_once = true;
            return Poll::Ready(Err(io::Error::other("simulated input read error")));
        }
        let line = this.lines[this.idx].as_bytes();
        Poll::Ready(Ok(&line[this.pos..]))
    }

    fn consume(mut self: Pin<&mut Self>, amt: usize) {
        if self.idx >= self.lines.len() {
            return;
        }
        self.pos += amt;
        if self.pos >= self.lines[self.idx].len() {
            self.idx += 1;
            self.pos = 0;
        }
    }
}

#[tokio::test]
async fn read_error_waits_for_in_flight_batch_before_returning_io_error() {
    let completed = Arc::new(AtomicBool::new(false));
    let completed_srv = completed.clone();

    let app = Router::new().route(
        "/{index}/_bulk",
        post(move || {
            let completed_srv = completed_srv.clone();
            async move {
                tokio::time::sleep(Duration::from_millis(120)).await;
                completed_srv.store(true, Ordering::SeqCst);
                (
                    StatusCode::OK,
                    Json(json!({
                        "took": 1,
                        "errors": false,
                        "items": [
                            { "index": { "_id": "0704.0001", "status": 201, "result": "created" } }
                        ]
                    })),
                )
                    .into_response()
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
    let index = IndexName::try_new("arxiv_read_err").unwrap();
    let bulk_cfg = BulkIngestConfig {
        batch_docs: 1,
        max_in_flight_batches: 1,
        disable_refresh_during_ingest: false,
        verify_document_count: false,
        ..Default::default()
    };

    let lines: Vec<String> = fixture_paper_lines(2, ["hep-ph"])
        .into_iter()
        .map(|l| format!("{l}\n"))
        .collect();
    let reader = FailAfterSecondLine {
        lines,
        idx: 0,
        pos: 0,
        failed_once: false,
    };

    let (_tx, rx) = watch::channel(false);
    let err = stream_bulk_reader::<IndexBulkOp, _>(&client, &index, reader, &bulk_cfg, false, rx)
        .await
        .unwrap_err();

    assert!(matches!(err, PipelineError::Io(_)), "expected Io error, got {err:?}");
    assert!(
        completed.load(Ordering::SeqCst),
        "in-flight batch must finish before read error returns"
    );

    server.abort();
}

#[derive(Clone, Default)]
struct BufWriter(Arc<std::sync::Mutex<Vec<u8>>>);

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
fn refresh_guard_drop_outside_runtime_logs_recovery_and_restores() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();

    let (addr, server, seen, guard) = rt.block_on(async {
        let seen = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let seen_srv = seen.clone();
        let app = Router::new().route(
            "/{index}/_settings",
            axum::routing::put(move |axum::Json(body): axum::Json<serde_json::Value>| {
                let seen_srv = seen_srv.clone();
                async move {
                    if let Some(iv) = body["index"]["refresh_interval"].as_str() {
                        seen_srv.lock().unwrap().push(iv.to_string());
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
        let index = IndexName::try_new("idx_guard_refresh").unwrap();
        let guard = super::RefreshRestoreGuard::new(client, index);
        (addr, server, seen, guard)
    });
    let _ = addr;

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
        log_text.contains("idx_guard_refresh") && log_text.contains("_settings"),
        "expected index name and recovery command in warning, got: {log_text}"
    );

    rt.block_on(async {
        for _ in 0..40 {
            if seen.lock().unwrap().as_slice() == ["1s"] {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        assert_eq!(seen.lock().unwrap().as_slice(), ["1s"]);
        server.abort();
    });
}
