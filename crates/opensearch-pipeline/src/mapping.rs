//! Scientific paper custom OpenSearch analyzer (`scientific_paper_analyzer`) and `strict` mapping.

use serde_json::{json, Value};

use crate::error::PipelineError;

/// Exact 73 English academic stopwords matched with `crates/search-core/src/analyzer.rs`.
pub const ENGLISH_STOPWORDS_73: [&str; 73] = [
    "a", "about", "also", "an", "and", "are", "as", "at", "be", "been", "between", "both", "but",
    "by", "can", "each", "for", "from", "had", "has", "have", "here", "however", "if", "in",
    "into", "is", "it", "its", "may", "more", "most", "no", "not", "of", "on", "only", "or",
    "other", "our", "out", "over", "same", "some", "such", "than", "that", "the", "their", "them",
    "then", "there", "these", "they", "this", "those", "through", "to", "under", "up", "was", "we",
    "were", "what", "when", "where", "which", "while", "who", "with", "within", "without", "would",
];

/// Builds the full index settings + strict mapping definition for arXiv scientific papers.
///
/// Key design properties:
/// - `char_filter`: protects standalone whitelisted tech identifiers (`c++`, `g++`, `c#`, `f#`)
///   using zero-width alphanumeric lookarounds so `c++11` splits into `["c", "11"]` while `C++`
///   and `C#` survive punctuation stripping.
/// - `tokenizer` + `word_delimiter_graph`: splits punctuation and hyphenated/underscored scientific
///   compounds (`quark-antiquark`, `COVID-19`) while preserving the compound token.
/// - `stop` + `porter_stem`: filters the 73 academic stopwords before Porter stemming, then restores
///   protected `++`/`#` symbols after lowercasing & stemming.
/// - `mappings`: `dynamic: "strict"` guarantees unexpected fields fail fast instead of mutating schema.
pub fn build_scientific_index_definition(
    number_of_shards: u32,
    number_of_replicas: u32,
    refresh_interval: &str,
) -> Result<Value, PipelineError> {
    if number_of_shards == 0 {
        return Err(PipelineError::Validation(
            "number_of_shards must be >= 1".into(),
        ));
    }
    let clean_refresh = refresh_interval.trim();
    if clean_refresh.is_empty() {
        return Err(PipelineError::Validation(
            "refresh_interval must not be empty".into(),
        ));
    }

    Ok(json!({
        "settings": {
            "index": {
                "number_of_shards": number_of_shards,
                "number_of_replicas": number_of_replicas,
                "refresh_interval": clean_refresh
            },
            "analysis": {
                "char_filter": {
                    "tech_plusplus_protect": {
                        "type": "pattern_replace",
                        "pattern": "(?<![A-Za-z0-9])([cCgG])\\+\\+(?![A-Za-z0-9])",
                        "replacement": "$1qqppqq"
                    },
                    "tech_sharp_protect": {
                        "type": "pattern_replace",
                        "pattern": "(?<![A-Za-z0-9])([cCfF])#(?![A-Za-z0-9])",
                        "replacement": "$1qqshqq"
                    }
                },
                "tokenizer": {
                    "scientific_pattern_tokenizer": {
                        "type": "pattern",
                        "pattern": "[^\\p{L}\\p{N}_-]+"
                    }
                },
                "filter": {
                    "scientific_word_delimiter": {
                        "type": "word_delimiter_graph",
                        "generate_word_parts": true,
                        "generate_number_parts": true,
                        "preserve_original": true,
                        "catenate_words": false,
                        "catenate_numbers": false,
                        "catenate_all": false,
                        "split_on_case_change": false,
                        "split_on_numerics": false,
                        "stem_english_possessive": false
                    },
                    "scientific_stop": {
                        "type": "stop",
                        "stopwords": ENGLISH_STOPWORDS_73.as_slice()
                    },
                    "scientific_porter_stem": {
                        "type": "porter_stem"
                    },
                    "tech_plusplus_restore": {
                        "type": "pattern_replace",
                        "pattern": "^([cg])qqppqq$",
                        "replacement": "$1++"
                    },
                    "tech_sharp_restore": {
                        "type": "pattern_replace",
                        "pattern": "^([cf])qqshqq$",
                        "replacement": "$1#"
                    }
                },
                "analyzer": {
                    "scientific_paper_analyzer": {
                        "type": "custom",
                        "char_filter": [
                            "tech_plusplus_protect",
                            "tech_sharp_protect"
                        ],
                        "tokenizer": "scientific_pattern_tokenizer",
                        "filter": [
                            "lowercase",
                            "scientific_word_delimiter",
                            "scientific_stop",
                            "scientific_porter_stem",
                            "tech_plusplus_restore",
                            "tech_sharp_restore"
                        ]
                    }
                }
            }
        },
        "mappings": {
            "dynamic": "strict",
            "properties": {
                "arxiv_id": {
                    "type": "keyword"
                },
                "categories": {
                    "type": "keyword"
                },
                "title": {
                    "type": "text",
                    "analyzer": "scientific_paper_analyzer"
                },
                "content": {
                    "type": "text",
                    "analyzer": "scientific_paper_analyzer"
                }
            }
        }
    }))
}
