use std::path::Path;
use std::time::Instant;

use domain::{error::AppError, model::CorpusItemInput};
use serde::Deserialize;
use tokio::fs::File;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};

use crate::store::ItemRepo;

/// 스트리밍 JSONL 적재 기본 배치 크기 (`186 MB` 파일을 한 번에 버퍼링하지 않고 줄 단위로 색인)
pub const DEFAULT_LOADER_BATCH_SIZE: usize = 2_000;

/// 단일 JSONL 라인 최대 허용 바이트 수 (`128 KiB` — 비정상 초대형 단일 라인 OOM 방어)
pub const MAX_JSONL_LINE_BYTES: usize = 128 * 1024;

#[derive(Debug, Deserialize)]
struct CorpusJsonlRecord {
    #[serde(default)]
    arxiv_id: Option<String>,
    title: String,
    content: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CorpusLoadStats {
    pub loaded_docs: usize,
    pub batches: usize,
    pub elapsed_ms: u128,
}

fn attach_batch_line_range(err: AppError, start_line: usize, end_line: usize) -> AppError {
    match err {
        AppError::BadRequest(msg) => AppError::BadRequest(format!(
            "Corpus JSONL batch lines {start_line}..={end_line}: {msg}"
        )),
        AppError::TooManyRequests(msg) => AppError::TooManyRequests(format!(
            "Corpus JSONL batch lines {start_line}..={end_line}: {msg}"
        )),
        AppError::Internal(msg) => AppError::Internal(format!(
            "Corpus JSONL batch lines {start_line}..={end_line}: {msg}"
        )),
        other => other,
    }
}

/// JSONL 논문 코퍼스(`{"arxiv_id"?: "...", "title": "...", "content": "..."}`)를 줄 단위로 스트리밍 적재하고
/// 완료 시에만 `repo.set_ready(true)`로 `/ready` 워밍업 게이트를 개방합니다.
///
/// - 코퍼스 문서 ID는 `UUID v5`로 결정론적이며(`arxiv_id` 기반 또는 길이 포함 `title`/`content` 기반),
///   `created_at`은 `YYMM.NNNN`/`YYMM.NNNNN`이면 해당 월 1일 00:00 UTC, 그 외·미지정이면 `UNIX_EPOCH`입니다.
/// - 적재 실패(파일 미존재, 잘못된 JSON, 중복 ID, 용량 초과 등) 시 `ready`는 `false`(`503`)로 유지되어
///   불완전한 인덱스에 프로덕션 트래픽이 유입되는 것을 차단합니다.
pub async fn load_corpus_jsonl(
    repo: &ItemRepo,
    path: impl AsRef<Path>,
    batch_size: usize,
) -> Result<CorpusLoadStats, AppError> {
    let path_ref = path.as_ref();
    let effective_batch = batch_size.max(1);
    repo.set_ready(false);

    let started = Instant::now();
    let file = File::open(path_ref).await.map_err(|err| {
        AppError::Internal(format!(
            "Failed to open corpus JSONL '{}': {err}",
            path_ref.display()
        ))
    })?;

    let mut reader = BufReader::with_capacity(64 * 1024, file);
    let mut line_buf = Vec::with_capacity(4 * 1024);
    let mut batch = Vec::with_capacity(effective_batch);
    let mut batch_start_line: Option<usize> = None;
    let mut batch_end_line = 0usize;
    let mut loaded_docs = 0usize;
    let mut batches = 0usize;
    let mut line_no = 0usize;

    loop {
        line_buf.clear();
        // `take(MAX + 1)`로 읽기 상한을 먼저 걸어 개행 없는 초대형 라인의 선점 메모리 버퍼링(OOM)을 차단
        let bytes_read = (&mut reader)
            .take((MAX_JSONL_LINE_BYTES as u64) + 1)
            .read_until(b'\n', &mut line_buf)
            .await
            .map_err(|err| {
                AppError::Internal(format!(
                    "Failed reading corpus JSONL '{}' at line {}: {err}",
                    path_ref.display(),
                    line_no + 1
                ))
            })?;
        if bytes_read == 0 {
            break;
        }
        line_no += 1;

        if line_buf.len() > MAX_JSONL_LINE_BYTES {
            return Err(AppError::BadRequest(format!(
                "Corpus JSONL line {line_no} exceeds maximum size ({MAX_JSONL_LINE_BYTES} bytes)"
            )));
        }

        let raw_str = std::str::from_utf8(&line_buf).map_err(|_| {
            AppError::BadRequest(format!("Corpus JSONL line {line_no} is not valid UTF-8"))
        })?;
        let trimmed = raw_str.trim();
        if trimmed.is_empty() {
            continue;
        }

        let rec: CorpusJsonlRecord = serde_json::from_str(trimmed).map_err(|err| {
            AppError::BadRequest(format!("Invalid JSON at corpus line {line_no}: {err}"))
        })?;

        if batch_start_line.is_none() {
            batch_start_line = Some(line_no);
        }
        batch_end_line = line_no;
        batch.push(CorpusItemInput {
            arxiv_id: rec.arxiv_id,
            title: rec.title,
            content: rec.content,
        });

        if batch.len() >= effective_batch {
            let chunk = std::mem::replace(&mut batch, Vec::with_capacity(effective_batch));
            let start_line = batch_start_line.take().unwrap_or(line_no);
            let end_line = batch_end_line;
            loaded_docs += repo
                .index_corpus_batch(chunk)
                .await
                .map_err(|err| attach_batch_line_range(err, start_line, end_line))?;
            batches += 1;
            tokio::task::yield_now().await;
        }
    }

    if !batch.is_empty() {
        let start_line = batch_start_line.unwrap_or(line_no);
        let end_line = batch_end_line;
        loaded_docs += repo
            .index_corpus_batch(batch)
            .await
            .map_err(|err| attach_batch_line_range(err, start_line, end_line))?;
        batches += 1;
    }

    repo.set_ready(true);
    let elapsed_ms = started.elapsed().as_millis();
    tracing::info!(
        path = %path_ref.display(),
        loaded_docs,
        batches,
        elapsed_ms,
        "Initial scientific corpus loaded; readiness gate opened"
    );

    Ok(CorpusLoadStats {
        loaded_docs,
        batches,
        elapsed_ms,
    })
}
