//! BM25 Multi-field Query DSL builders and `_analyze` / `_search` / `_explain` response types.

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::error::PipelineError;
use crate::model::{
    DEFAULT_SEARCH_LIMIT, MAX_CATEGORIES, MAX_CATEGORY_BYTES, MAX_QUERY_CHARS, MAX_SEARCH_LIMIT,
};

/// Closed multi-field scoring strategy mapped to OpenSearch `multi_match.type`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MultiMatchType {
    #[default]
    MostFields,
    BestFields,
    CrossFields,
}

impl MultiMatchType {
    /// Parses CLI mode strings (`most`, `best`, `cross`, or full OpenSearch names).
    pub fn from_cli_str(raw: &str) -> Result<Self, PipelineError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "most" | "most_fields" => Ok(Self::MostFields),
            "best" | "best_fields" => Ok(Self::BestFields),
            "cross" | "cross_fields" => Ok(Self::CrossFields),
            other => Err(PipelineError::Validation(format!(
                "invalid match mode '{other}'; expected most, best, or cross"
            ))),
        }
    }

    pub fn as_opensearch_str(self) -> &'static str {
        match self {
            Self::MostFields => "most_fields",
            Self::BestFields => "best_fields",
            Self::CrossFields => "cross_fields",
        }
    }
}

/// Validated BM25 query parameters targeting `title^2.0` + `content` and optional category filters.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScientificSearchRequest {
    pub query: String,
    pub limit: usize,
    pub categories: Vec<String>,
    pub match_type: MultiMatchType,
    pub track_total_hits: bool,
}

impl ScientificSearchRequest {
    /// Validates query bounds (`domain::model`), limit bounds, and category filter tags.
    pub fn try_new(
        query: impl AsRef<str>,
        limit: Option<usize>,
        categories: Vec<String>,
        match_type: MultiMatchType,
        track_total_hits: bool,
    ) -> Result<Self, PipelineError> {
        let clean_query = validate_query_text(query.as_ref())?;
        let effective_limit = limit.unwrap_or(DEFAULT_SEARCH_LIMIT);
        if effective_limit == 0 || effective_limit > MAX_SEARCH_LIMIT {
            return Err(PipelineError::Validation(format!(
                "limit must be within 1..={MAX_SEARCH_LIMIT}"
            )));
        }
        if categories.len() > MAX_CATEGORIES {
            return Err(PipelineError::Validation(format!(
                "categories filter exceeds {MAX_CATEGORIES}"
            )));
        }
        let mut clean_cats = Vec::with_capacity(categories.len());
        for c in categories {
            let trimmed = c.trim();
            if trimmed.is_empty() || trimmed.len() > MAX_CATEGORY_BYTES {
                return Err(PipelineError::Validation(format!(
                    "category filter tag must be 1..={MAX_CATEGORY_BYTES} bytes"
                )));
            }
            clean_cats.push(trimmed.to_string());
        }

        Ok(Self {
            query: clean_query.to_string(),
            limit: effective_limit,
            categories: clean_cats,
            match_type,
            track_total_hits,
        })
    }
}

fn validate_query_text(raw: &str) -> Result<&str, PipelineError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(PipelineError::Validation("query must not be empty".into()));
    }
    if trimmed.chars().count() > MAX_QUERY_CHARS {
        return Err(PipelineError::Validation(format!(
            "query exceeds {MAX_QUERY_CHARS} characters"
        )));
    }
    Ok(trimmed)
}

/// Builds the OpenSearch `_search` request JSON body (`title^2.0`, `content`, `_source` excludes `embedding`).
pub fn build_scientific_search_body(req: &ScientificSearchRequest) -> Value {
    let multi_match = json!({
        "multi_match": {
            "query": req.query,
            "fields": ["title^2.0", "content"],
            "type": req.match_type.as_opensearch_str()
        }
    });

    let query_obj = if req.categories.is_empty() {
        multi_match
    } else {
        json!({
            "bool": {
                "must": [multi_match],
                "filter": [
                    {
                        "terms": {
                            "categories": req.categories
                        }
                    }
                ]
            }
        })
    };

    json!({
        "size": req.limit,
        "track_total_hits": req.track_total_hits,
        "_source": {
            "excludes": ["embedding"]
        },
        "query": query_obj
    })
}

/// Builds the OpenSearch `_explain` request JSON body for a given query string and match strategy.
pub fn build_explain_body(
    query: &str,
    match_type: MultiMatchType,
) -> Result<Value, PipelineError> {
    let clean_query = validate_query_text(query)?;
    Ok(json!({
        "query": {
            "multi_match": {
                "query": clean_query,
                "fields": ["title^2.0", "content"],
                "type": match_type.as_opensearch_str()
            }
        }
    }))
}

/// Single token produced by OpenSearch `_analyze`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AnalyzeToken {
    pub token: String,
    pub start_offset: usize,
    pub end_offset: usize,
    #[serde(rename = "type")]
    pub token_type: String,
    pub position: usize,
}

/// Parsed response from `POST /{index}/_analyze`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AnalyzeResponse {
    pub tokens: Vec<AnalyzeToken>,
}

/// Single search hit returned by [`crate::client::OpenSearchClient::search_bm25`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ScientificSearchHit {
    pub arxiv_id: String,
    pub score: f64,
    pub title: String,
    pub content: String,
    pub categories: Vec<String>,
}

/// Parsed search response returned by [`crate::client::OpenSearchClient::search_bm25`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ScientificSearchResponse {
    pub took_ms: u64,
    pub timed_out: bool,
    pub hits: Vec<ScientificSearchHit>,
}

/// Recursive Lucene scoring explanation node from `POST /{index}/_explain/{id}`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ExplainNode {
    pub value: f64,
    pub description: String,
    #[serde(default)]
    pub details: Vec<ExplainNode>,
}

/// Parsed response from `POST /{index}/_explain/{id}`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ExplainResponse {
    pub matched: bool,
    pub explanation: ExplainNode,
}
