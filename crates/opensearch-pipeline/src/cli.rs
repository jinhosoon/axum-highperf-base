//! Subcommand parser and OS signal-aware runner for the standalone `opensearch-pipeline` binary.

use std::path::PathBuf;

use serde_json::json;
use tokio::sync::watch;

use crate::bulk::ingest_jsonl_file_with_cancel;
use crate::client::OpenSearchClient;
use crate::config::{
    BulkIngestConfig, IndexName, OpenSearchConfig, MAX_BULK_RETRIES, MAX_IN_FLIGHT_BATCHES_LIMIT,
};
use crate::error::PipelineError;
use crate::model::MAX_SEARCH_LIMIT;
use crate::query::{build_scientific_search_body, MultiMatchType, ScientificSearchRequest};

/// Parsed CLI subcommand for `opensearch-pipeline`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CliCommand {
    Help,
    CreateIndex {
        index: IndexName,
        shards: u32,
        replicas: u32,
    },
    Analyze {
        index: IndexName,
        analyzer: String,
        text: String,
    },
    Ingest {
        index: IndexName,
        file: PathBuf,
        bulk_cfg: BulkIngestConfig,
    },
    Search {
        index: IndexName,
        query: String,
        limit: Option<usize>,
        categories: Vec<String>,
        match_type: MultiMatchType,
        track_total_hits: bool,
    },
    Explain {
        index: IndexName,
        id: String,
        query: String,
        match_type: MultiMatchType,
    },
    PrintQueryDsl {
        query: String,
        limit: Option<usize>,
        categories: Vec<String>,
        match_type: MultiMatchType,
        track_total_hits: bool,
    },
}

const HELP_TEXT: &str = "\
Usage: opensearch-pipeline <COMMAND> [OPTIONS]

Commands:
  create-index    --index <name> [--shards 1..64] [--replicas 0..16]
  analyze         --index <name> --text <text> [--analyzer scientific_paper_analyzer]
  ingest          --index <name> --file <jsonl> [--batch-docs 1..20000] [--max-batch-mb 1..5] [--concurrency 1..8] [--max-retries 0..5] [--no-count-check]
  search          --index <name> --query <q> [--limit 1..100] [--category <cat>]... [--mode most|best|cross]
  explain         --index <name> --id <arxiv_id> --query <q> [--mode most|best|cross]
  print-query-dsl --query <q> [--limit 1..100] [--category <cat>]... [--mode most|best|cross]
";

impl CliCommand {
    /// Parses CLI arguments starting at `args[1]` (skipping executable name) with strict bounds.
    pub fn parse<I, S>(args: I) -> Result<Self, PipelineError>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let mut iter = args.into_iter().map(Into::into);
        let _bin = iter.next();
        let Some(sub) = iter.next() else {
            return Ok(Self::Help);
        };
        if matches!(sub.as_str(), "-h" | "--help" | "help") {
            return Ok(Self::Help);
        }

        let rest: Vec<String> = iter.collect();
        match sub.as_str() {
            "create-index" => parse_create_index(&rest),
            "analyze" => parse_analyze(&rest),
            "ingest" => parse_ingest(&rest),
            "search" => parse_search(&rest),
            "explain" => parse_explain(&rest),
            "print-query-dsl" => parse_print_query_dsl(&rest),
            other => Err(PipelineError::Validation(format!(
                "unknown subcommand '{other}'\n{HELP_TEXT}"
            ))),
        }
    }
}

/// Executes a CLI invocation using the supplied [`OpenSearchConfig`] and returns JSON/text stdout.
pub async fn run_from_args<I, S>(args: I, cfg: OpenSearchConfig) -> Result<String, PipelineError>
where
    I: IntoIterator<Item = S>,
    S: Into<String>,
{
    let cmd = CliCommand::parse(args)?;
    match cmd {
        CliCommand::Help => Ok(HELP_TEXT.to_string()),
        CliCommand::PrintQueryDsl {
            query,
            limit,
            categories,
            match_type,
            track_total_hits,
        } => {
            let req = ScientificSearchRequest::try_new(
                query,
                limit,
                categories,
                match_type,
                track_total_hits,
            )?;
            let dsl = build_scientific_search_body(&req);
            Ok(serde_json::to_string(&dsl)?)
        }
        CliCommand::CreateIndex {
            index,
            shards,
            replicas,
        } => {
            let client = OpenSearchClient::new(cfg)?;
            client
                .create_scientific_index(&index, shards, replicas)
                .await?;
            Ok(serde_json::to_string_pretty(&json!({
                "status": "created",
                "index": index.as_str(),
                "shards": shards,
                "replicas": replicas,
            }))?)
        }
        CliCommand::Analyze {
            index,
            analyzer,
            text,
        } => {
            let client = OpenSearchClient::new(cfg)?;
            let resp = client.analyze(&index, &analyzer, &text).await?;
            Ok(serde_json::to_string_pretty(&resp)?)
        }
        CliCommand::Ingest {
            index,
            file,
            bulk_cfg,
        } => {
            let client = OpenSearchClient::new(cfg)?;
            let (cancel_tx, cancel_rx) = watch::channel(false);
            let signal_handle = spawn_termination_signal_watcher(cancel_tx);
            let res = ingest_jsonl_file_with_cancel(&client, &index, file, &bulk_cfg, cancel_rx)
                .await;
            signal_handle.abort();
            let stats = res?;
            Ok(serde_json::to_string_pretty(&stats)?)
        }
        CliCommand::Search {
            index,
            query,
            limit,
            categories,
            match_type,
            track_total_hits,
        } => {
            let req = ScientificSearchRequest::try_new(
                query,
                limit,
                categories,
                match_type,
                track_total_hits,
            )?;
            let client = OpenSearchClient::new(cfg)?;
            let resp = client.search_bm25(&index, &req).await?;
            Ok(serde_json::to_string_pretty(&resp)?)
        }
        CliCommand::Explain {
            index,
            id,
            query,
            match_type,
        } => {
            let client = OpenSearchClient::new(cfg)?;
            let resp = client.explain_paper(&index, &id, &query, match_type).await?;
            Ok(serde_json::to_string_pretty(&resp)?)
        }
    }
}

fn spawn_termination_signal_watcher(cancel_tx: watch::Sender<bool>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        #[cfg(unix)]
        {
            match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
                Ok(mut sigterm) => {
                    tokio::select! {
                        _ = tokio::signal::ctrl_c() => {}
                        _ = sigterm.recv() => {}
                    }
                }
                Err(_) => {
                    let _ = tokio::signal::ctrl_c().await;
                }
            }
        }
        #[cfg(not(unix))]
        {
            let _ = tokio::signal::ctrl_c().await;
        }
        let _ = cancel_tx.send(true);
    })
}

fn next_value(args: &[String], i: &mut usize, flag: &str) -> Result<String, PipelineError> {
    *i += 1;
    args.get(*i)
        .cloned()
        .ok_or_else(|| PipelineError::Validation(format!("missing value for {flag}")))
}

fn parse_u32_range(
    args: &[String],
    i: &mut usize,
    flag: &str,
    min: u32,
    max: u32,
) -> Result<u32, PipelineError> {
    let raw = next_value(args, i, flag)?;
    let val: u32 = raw
        .parse()
        .map_err(|_| PipelineError::Validation(format!("invalid integer for {flag}: '{raw}'")))?;
    if val < min || val > max {
        return Err(PipelineError::Validation(format!(
            "{flag} must be within {min}..={max}; got {val}"
        )));
    }
    Ok(val)
}

fn parse_usize_range(
    args: &[String],
    i: &mut usize,
    flag: &str,
    min: usize,
    max: usize,
) -> Result<usize, PipelineError> {
    let raw = next_value(args, i, flag)?;
    let val: usize = raw
        .parse()
        .map_err(|_| PipelineError::Validation(format!("invalid integer for {flag}: '{raw}'")))?;
    if val < min || val > max {
        return Err(PipelineError::Validation(format!(
            "{flag} must be within {min}..={max}; got {val}"
        )));
    }
    Ok(val)
}

fn parse_create_index(args: &[String]) -> Result<CliCommand, PipelineError> {
    let mut index: Option<IndexName> = None;
    let mut shards = 1u32;
    let mut replicas = 0u32;
    let mut i = 0usize;

    while i < args.len() {
        match args[i].as_str() {
            "--index" => index = Some(IndexName::try_new(next_value(args, &mut i, "--index")?)?),
            "--shards" => shards = parse_u32_range(args, &mut i, "--shards", 1, 64)?,
            "--replicas" => replicas = parse_u32_range(args, &mut i, "--replicas", 0, 16)?,
            other => {
                return Err(PipelineError::Validation(format!(
                    "unexpected flag '{other}' for create-index"
                )));
            }
        }
        i += 1;
    }

    let index =
        index.ok_or_else(|| PipelineError::Validation("--index is required".to_string()))?;
    Ok(CliCommand::CreateIndex {
        index,
        shards,
        replicas,
    })
}

fn parse_analyze(args: &[String]) -> Result<CliCommand, PipelineError> {
    let mut index: Option<IndexName> = None;
    let mut analyzer = "scientific_paper_analyzer".to_string();
    let mut text: Option<String> = None;
    let mut i = 0usize;

    while i < args.len() {
        match args[i].as_str() {
            "--index" => index = Some(IndexName::try_new(next_value(args, &mut i, "--index")?)?),
            "--analyzer" => analyzer = next_value(args, &mut i, "--analyzer")?,
            "--text" => text = Some(next_value(args, &mut i, "--text")?),
            other => {
                return Err(PipelineError::Validation(format!(
                    "unexpected flag '{other}' for analyze"
                )));
            }
        }
        i += 1;
    }

    Ok(CliCommand::Analyze {
        index: index.ok_or_else(|| PipelineError::Validation("--index is required".into()))?,
        analyzer,
        text: text.ok_or_else(|| PipelineError::Validation("--text is required".into()))?,
    })
}

fn parse_ingest(args: &[String]) -> Result<CliCommand, PipelineError> {
    let mut index: Option<IndexName> = None;
    let mut file: Option<PathBuf> = None;
    let mut bulk_cfg = BulkIngestConfig::default();
    let mut i = 0usize;

    while i < args.len() {
        match args[i].as_str() {
            "--index" => index = Some(IndexName::try_new(next_value(args, &mut i, "--index")?)?),
            "--file" => file = Some(PathBuf::from(next_value(args, &mut i, "--file")?)),
            "--batch-docs" => {
                bulk_cfg.batch_docs = parse_usize_range(args, &mut i, "--batch-docs", 1, 20_000)?
            }
            "--max-batch-mb" => {
                let mb = parse_usize_range(args, &mut i, "--max-batch-mb", 1, 5)?;
                bulk_cfg.max_batch_bytes = mb.saturating_mul(1024 * 1024);
            }
            "--concurrency" => {
                bulk_cfg.max_in_flight_batches =
                    parse_usize_range(args, &mut i, "--concurrency", 1, MAX_IN_FLIGHT_BATCHES_LIMIT)?
            }
            "--max-retries" => {
                bulk_cfg.max_retries =
                    parse_u32_range(args, &mut i, "--max-retries", 0, MAX_BULK_RETRIES)?
            }
            "--keep-refresh" => bulk_cfg.disable_refresh_during_ingest = false,
            "--no-count-check" => bulk_cfg.verify_document_count = false,
            other => {
                return Err(PipelineError::Validation(format!(
                    "unexpected flag '{other}' for ingest"
                )));
            }
        }
        i += 1;
    }

    bulk_cfg.validate()?;
    Ok(CliCommand::Ingest {
        index: index.ok_or_else(|| PipelineError::Validation("--index is required".into()))?,
        file: file.ok_or_else(|| PipelineError::Validation("--file is required".into()))?,
        bulk_cfg,
    })
}

fn parse_search(args: &[String]) -> Result<CliCommand, PipelineError> {
    let mut index: Option<IndexName> = None;
    let mut query: Option<String> = None;
    let mut limit: Option<usize> = None;
    let mut categories = Vec::new();
    let mut match_type = MultiMatchType::default();
    let mut track_total_hits = false;
    let mut i = 0usize;

    while i < args.len() {
        match args[i].as_str() {
            "--index" => index = Some(IndexName::try_new(next_value(args, &mut i, "--index")?)?),
            "--query" => query = Some(next_value(args, &mut i, "--query")?),
            "--limit" => {
                limit = Some(parse_usize_range(
                    args,
                    &mut i,
                    "--limit",
                    1,
                    MAX_SEARCH_LIMIT,
                )?)
            }
            "--category" => categories.push(next_value(args, &mut i, "--category")?),
            "--mode" => {
                match_type = MultiMatchType::from_cli_str(&next_value(args, &mut i, "--mode")?)?
            }
            "--track-total-hits" => track_total_hits = true,
            other => {
                return Err(PipelineError::Validation(format!(
                    "unexpected flag '{other}' for search"
                )));
            }
        }
        i += 1;
    }

    Ok(CliCommand::Search {
        index: index.ok_or_else(|| PipelineError::Validation("--index is required".into()))?,
        query: query.ok_or_else(|| PipelineError::Validation("--query is required".into()))?,
        limit,
        categories,
        match_type,
        track_total_hits,
    })
}

fn parse_explain(args: &[String]) -> Result<CliCommand, PipelineError> {
    let mut index: Option<IndexName> = None;
    let mut id: Option<String> = None;
    let mut query: Option<String> = None;
    let mut match_type = MultiMatchType::default();
    let mut i = 0usize;

    while i < args.len() {
        match args[i].as_str() {
            "--index" => index = Some(IndexName::try_new(next_value(args, &mut i, "--index")?)?),
            "--id" => id = Some(next_value(args, &mut i, "--id")?),
            "--query" => query = Some(next_value(args, &mut i, "--query")?),
            "--mode" => {
                match_type = MultiMatchType::from_cli_str(&next_value(args, &mut i, "--mode")?)?
            }
            other => {
                return Err(PipelineError::Validation(format!(
                    "unexpected flag '{other}' for explain"
                )));
            }
        }
        i += 1;
    }

    Ok(CliCommand::Explain {
        index: index.ok_or_else(|| PipelineError::Validation("--index is required".into()))?,
        id: id.ok_or_else(|| PipelineError::Validation("--id is required".into()))?,
        query: query.ok_or_else(|| PipelineError::Validation("--query is required".into()))?,
        match_type,
    })
}

fn parse_print_query_dsl(args: &[String]) -> Result<CliCommand, PipelineError> {
    let mut query: Option<String> = None;
    let mut limit: Option<usize> = None;
    let mut categories = Vec::new();
    let mut match_type = MultiMatchType::default();
    let mut track_total_hits = false;
    let mut i = 0usize;

    while i < args.len() {
        match args[i].as_str() {
            "--query" => query = Some(next_value(args, &mut i, "--query")?),
            "--limit" => {
                limit = Some(parse_usize_range(
                    args,
                    &mut i,
                    "--limit",
                    1,
                    MAX_SEARCH_LIMIT,
                )?)
            }
            "--category" => categories.push(next_value(args, &mut i, "--category")?),
            "--mode" => {
                match_type = MultiMatchType::from_cli_str(&next_value(args, &mut i, "--mode")?)?
            }
            "--track-total-hits" => track_total_hits = true,
            other => {
                return Err(PipelineError::Validation(format!(
                    "unexpected flag '{other}' for print-query-dsl"
                )));
            }
        }
        i += 1;
    }

    Ok(CliCommand::PrintQueryDsl {
        query: query.ok_or_else(|| PipelineError::Validation("--query is required".into()))?,
        limit,
        categories,
        match_type,
        track_total_hits,
    })
}
