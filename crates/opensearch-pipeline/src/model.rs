//! Native OpenSearch scientific-paper document schema and strict JSONL line validation.

use std::collections::HashSet;

use serde::{Deserialize, Serialize};

use crate::error::PipelineError;

/// Maximum UTF-8 byte length allowed for a document `arxiv_id` (`_id`).
pub const MAX_DOC_ID_BYTES: usize = 128;
/// Maximum title length shared with `domain::model::MAX_TITLE_LEN`.
pub const MAX_TITLE_CHARS: usize = domain::model::MAX_TITLE_LEN;
/// Maximum abstract/content length shared with `domain::model::MAX_CONTENT_LEN`.
pub const MAX_CONTENT_CHARS: usize = domain::model::MAX_CONTENT_LEN;
/// Maximum number of arXiv category tags per paper.
pub const MAX_CATEGORIES: usize = 32;
/// Maximum UTF-8 byte length per individual category tag.
pub const MAX_CATEGORY_BYTES: usize = 64;
/// Maximum search query length shared with `domain::model::MAX_QUERY_LEN`.
pub const MAX_QUERY_CHARS: usize = domain::model::MAX_QUERY_LEN;
/// Default search hit limit shared with `domain::model::DEFAULT_SEARCH_LIMIT`.
pub const DEFAULT_SEARCH_LIMIT: usize = domain::model::DEFAULT_SEARCH_LIMIT;
/// Maximum search hit limit shared with `domain::model::MAX_SEARCH_LIMIT`.
pub const MAX_SEARCH_LIMIT: usize = domain::model::MAX_SEARCH_LIMIT;
/// Maximum byte length allowed per JSONL line (`128 KiB`) before refusing the line.
pub const MAX_JSONL_LINE_BYTES: usize = 128 * 1024;

/// Validates a canonical arXiv document identifier (modern `YYMM.NNNNN` or legacy `arch/YYMMNNN`).
pub fn validate_doc_id(raw: &str) -> Result<String, PipelineError> {
    let id = raw.trim();
    if id.is_empty() || id.len() > MAX_DOC_ID_BYTES {
        return Err(PipelineError::Validation(format!(
            "arxiv_id must be 1..={MAX_DOC_ID_BYTES} ASCII bytes"
        )));
    }
    if !id
        .as_bytes()
        .iter()
        .all(|&b| b.is_ascii_graphic() && !matches!(b, b'?' | b'#' | b'\\' | b'%' | b'"'))
    {
        return Err(PipelineError::Validation(
            "arxiv_id contains forbidden whitespace, control, quote, percent, or URL query/fragment characters"
                .into(),
        ));
    }
    if id.starts_with('/') || id.ends_with('/') || id.contains("//") || id.contains("..") {
        return Err(PipelineError::Validation(
            "arxiv_id contains forbidden path traversal or leading/trailing '/'".into(),
        ));
    }
    if id.bytes().filter(|&b| b == b'/').count() > 1 {
        return Err(PipelineError::Validation(
            "arxiv_id may contain at most one '/' separator (e.g. hep-th/9901001)".into(),
        ));
    }
    Ok(id.to_string())
}

/// Validates and URL-path-encodes `doc_id` (encoding `/` as `%2F` for legacy arXiv IDs).
pub fn encode_doc_id_for_path(doc_id: &str) -> Result<String, PipelineError> {
    let validated = validate_doc_id(doc_id)?;
    Ok(validated.replace('/', "%2F"))
}

/// Validated scientific paper document indexed into OpenSearch (`_id` = `arxiv_id`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PaperDocument {
    pub arxiv_id: String,
    pub title: String,
    pub content: String,
    #[serde(default)]
    pub categories: Vec<String>,
}

impl PaperDocument {
    /// Validates document bounds against `domain::model` limits, `_id` safety, and categories.
    pub fn try_new(
        arxiv_id: impl AsRef<str>,
        title: impl AsRef<str>,
        content: impl AsRef<str>,
        categories: Vec<String>,
    ) -> Result<Self, PipelineError> {
        let id = validate_doc_id(arxiv_id.as_ref())?;

        let clean_title = title.as_ref().trim();
        if clean_title.is_empty() {
            return Err(PipelineError::Validation("title must not be empty".into()));
        }
        if clean_title.chars().count() > MAX_TITLE_CHARS {
            return Err(PipelineError::Validation(format!(
                "title exceeds {MAX_TITLE_CHARS} characters"
            )));
        }

        let clean_content = content.as_ref().trim();
        if clean_content.chars().count() > MAX_CONTENT_CHARS {
            return Err(PipelineError::Validation(format!(
                "content exceeds {MAX_CONTENT_CHARS} characters"
            )));
        }

        let validated_cats = validate_category_slice(&categories)?;

        Ok(Self {
            arxiv_id: id,
            title: clean_title.to_string(),
            content: clean_content.to_string(),
            categories: validated_cats,
        })
    }
}

fn validate_category_slice(raw_items: &[String]) -> Result<Vec<String>, PipelineError> {
    if raw_items.len() > MAX_CATEGORIES {
        return Err(PipelineError::Validation(format!(
            "categories count exceeds {MAX_CATEGORIES}"
        )));
    }
    let mut validated = Vec::with_capacity(raw_items.len());
    let mut seen = HashSet::with_capacity(raw_items.len());
    for item in raw_items {
        for tag in item.split_whitespace() {
            validate_single_category_tag(tag)?;
            if seen.insert(tag.to_string()) {
                validated.push(tag.to_string());
                if validated.len() > MAX_CATEGORIES {
                    return Err(PipelineError::Validation(format!(
                        "categories count exceeds {MAX_CATEGORIES}"
                    )));
                }
            }
        }
    }
    if !raw_items.is_empty() && validated.is_empty() {
        return Err(PipelineError::Validation(
            "categories list contains only empty strings".into(),
        ));
    }
    Ok(validated)
}

fn validate_single_category_tag(tag: &str) -> Result<(), PipelineError> {
    if tag.is_empty() || tag.len() > MAX_CATEGORY_BYTES {
        return Err(PipelineError::Validation(format!(
            "category tag must be 1..={MAX_CATEGORY_BYTES} bytes"
        )));
    }
    if !tag
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
    {
        return Err(PipelineError::Validation(format!(
            "invalid arXiv category tag '{tag}'"
        )));
    }
    Ok(())
}

/// Accepts either strict stringified Python list (`"['math.CO cs.CG']"`) or JSON string array.
#[derive(Clone, Debug, Deserialize)]
#[serde(untagged)]
pub enum CategoriesField {
    Text(String),
    List(Vec<String>),
}

/// Strict JSONL record representation compatible with `local-labs/datasets/arxiv-200k.jsonl`.
#[derive(Clone, Debug, Deserialize)]
pub struct RawArxivJsonlLine {
    pub arxiv_id: Option<String>,
    pub categories: Option<CategoriesField>,
    pub title: String,
    pub content: String,
}

impl RawArxivJsonlLine {
    /// Converts a raw JSONL record into a validated [`PaperDocument`], attributing errors to `line_no`.
    pub fn into_document(self, line_no: usize) -> Result<PaperDocument, PipelineError> {
        let arxiv_id = self
            .arxiv_id
            .filter(|id| !id.trim().is_empty())
            .ok_or_else(|| {
                PipelineError::Validation(format!("line {line_no}: missing required 'arxiv_id'"))
            })?;

        let categories = match self.categories {
            None => Vec::new(),
            Some(CategoriesField::Text(raw)) => parse_strict_arxiv_categories(&raw)
                .map_err(|e| prefix_line_error(line_no, e))?,
            Some(CategoriesField::List(list)) => list,
        };

        PaperDocument::try_new(arxiv_id, self.title, self.content, categories)
            .map_err(|e| prefix_line_error(line_no, e))
    }
}

fn prefix_line_error(line_no: usize, err: PipelineError) -> PipelineError {
    match err {
        PipelineError::Validation(msg) => PipelineError::Validation(format!("line {line_no}: {msg}")),
        other => other,
    }
}

/// Strictly parses arXiv Python-list category strings such as `"['hep-ph']"`,
/// `"['math.CO cs.CG']"`, or `"['hep-ph', 'quant-ph']"`.
///
/// Malformed strings (missing brackets, unquoted items, unclosed quotes, trailing commas,
/// or unexpected characters) return an explicit [`PipelineError::Validation`].
pub fn parse_strict_arxiv_categories(raw: &str) -> Result<Vec<String>, PipelineError> {
    let trimmed = raw.trim();
    let inner = trimmed
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .ok_or_else(|| {
            PipelineError::Validation(format!(
                "categories string must be enclosed in '[...]'; got '{trimmed}'"
            ))
        })?
        .trim();

    if inner.is_empty() {
        return Ok(Vec::new());
    }

    let mut out = Vec::new();
    let mut seen = HashSet::new();
    let bytes = inner.as_bytes();
    let mut i = 0usize;

    while i < bytes.len() {
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        let quote = bytes.get(i).copied().ok_or_else(|| {
            PipelineError::Validation("trailing comma in categories list".into())
        })?;
        if quote != b'\'' && quote != b'"' {
            return Err(PipelineError::Validation(format!(
                "categories list element must be quoted; got '{trimmed}'"
            )));
        }
        i += 1;
        let start = i;
        while i < bytes.len() && bytes[i] != quote {
            i += 1;
        }
        if i >= bytes.len() {
            return Err(PipelineError::Validation(format!(
                "unclosed quote in categories string '{trimmed}'"
            )));
        }
        let element = inner[start..i].trim();
        if element.is_empty() {
            return Err(PipelineError::Validation(format!(
                "empty element in categories string '{trimmed}'"
            )));
        }
        i += 1; // skip closing quote

        for tag in element.split_whitespace() {
            validate_single_category_tag(tag)?;
            if seen.insert(tag.to_string()) {
                out.push(tag.to_string());
                if out.len() > MAX_CATEGORIES {
                    return Err(PipelineError::Validation(format!(
                        "categories count exceeds {MAX_CATEGORIES}"
                    )));
                }
            }
        }

        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i < bytes.len() {
            if bytes[i] != b',' {
                return Err(PipelineError::Validation(format!(
                    "expected ',' between categories elements in '{trimmed}'"
                )));
            }
            i += 1;
            if inner[i..].trim().is_empty() {
                return Err(PipelineError::Validation(format!(
                    "trailing comma in categories string '{trimmed}'"
                )));
            }
        }
    }

    Ok(out)
}
