use opensearch_pipeline::bulk::{build_ndjson_payload, BulkDocEntry};
use opensearch_pipeline::cli::CliCommand;
use opensearch_pipeline::config::{AuthConfig, BulkIngestConfig, IndexName, OpenSearchConfig};
use opensearch_pipeline::error::{truncate_utf8_preview, PipelineError};
use opensearch_pipeline::mapping::{build_scientific_index_definition, ENGLISH_STOPWORDS_73};
use opensearch_pipeline::model::{
    encode_doc_id_for_path, parse_strict_arxiv_categories, PaperDocument, RawArxivJsonlLine,
    MAX_CONTENT_CHARS, MAX_QUERY_CHARS, MAX_TITLE_CHARS,
};
use opensearch_pipeline::query::{
    build_explain_body, build_scientific_search_body, MultiMatchType, ScientificSearchRequest,
};

#[test]
fn index_name_validation_enforces_strict_bounds() {
    assert!(IndexName::try_new("arxiv_v1").is_ok());
    assert!(IndexName::try_new("0-test_idx").is_ok());

    for bad in [
        "",
        "Arxiv",
        "arxiv.v1",
        "../secret",
        "arxiv/docs",
        "arxiv?pretty",
        "arxiv#frag",
        "-leading-hyphen",
        "_leading_underscore",
    ] {
        assert!(IndexName::try_new(bad).is_err(), "expected err for {bad:?}");
    }

    let too_long = "a".repeat(129);
    assert!(IndexName::try_new(too_long).is_err());
}

#[test]
fn config_requires_https_by_default_and_forbids_credentials_over_http() {
    // Default rejects plaintext http://
    assert!(OpenSearchConfig::new("http://127.0.0.1:9200").is_err());
    assert!(OpenSearchConfig::new_insecure_http("http://127.0.0.1:9200").is_ok());

    // Even with OPENSEARCH_ALLOW_INSECURE=1, Basic password and API key over http:// are forbidden
    let err_basic = OpenSearchConfig::from_env_lookup(|k| match k {
        "OPENSEARCH_ALLOW_INSECURE" => Some("1".into()),
        "OPENSEARCH_URL" => Some("http://127.0.0.1:9200".into()),
        "OPENSEARCH_USER" => Some("admin".into()),
        "OPENSEARCH_PASSWORD" => Some("pw".into()),
        _ => None,
    })
    .unwrap_err();
    assert!(matches!(err_basic, PipelineError::Config(_)));

    let err_apikey = OpenSearchConfig::from_env_lookup(|k| match k {
        "OPENSEARCH_ALLOW_INSECURE" => Some("1".into()),
        "OPENSEARCH_URL" => Some("http://127.0.0.1:9200".into()),
        "OPENSEARCH_API_KEY" => Some("key-123".into()),
        _ => None,
    })
    .unwrap_err();
    assert!(matches!(err_apikey, PipelineError::Config(_)));

    // Programmatic with_auth on http:// must also fail
    let http_cfg = OpenSearchConfig::new_insecure_http("http://127.0.0.1:9200").unwrap();
    assert!(http_cfg
        .clone()
        .with_auth(AuthConfig::ApiKey("k".into()))
        .is_err());
    assert!(http_cfg
        .with_auth(AuthConfig::Basic {
            username: "u".into(),
            password: "p".into()
        })
        .is_err());

    // https:// allows credentials and redacts secrets in Debug output
    let https_cfg = OpenSearchConfig::from_env_lookup(|k| match k {
        "OPENSEARCH_URL" => Some("https://search.internal:9200/".into()),
        "OPENSEARCH_API_KEY" => Some("secret-api-key-123".into()),
        "OPENSEARCH_TIMEOUT_SECS" => Some("15".into()),
        "OPENSEARCH_MAX_RESPONSE_BYTES" => Some("8192".into()),
        _ => None,
    })
    .expect("valid https api key config");
    assert_eq!(https_cfg.base_url(), "https://search.internal:9200");
    assert_eq!(https_cfg.request_timeout().as_secs(), 15);
    assert_eq!(https_cfg.max_response_bytes(), 8192);
    assert_eq!(
        https_cfg.auth(),
        &AuthConfig::ApiKey("secret-api-key-123".into())
    );
    let dbg = format!("{https_cfg:?}");
    assert!(dbg.contains("<REDACTED>"));
    assert!(!dbg.contains("secret-api-key-123"));

    // Invalid env values must error rather than falling back to defaults
    for (k, v) in [
        ("OPENSEARCH_ALLOW_INSECURE", "maybe"),
        ("OPENSEARCH_URL", "   "),
        ("OPENSEARCH_TIMEOUT_SECS", "0"),
        ("OPENSEARCH_TIMEOUT_SECS", "not-a-num"),
        ("OPENSEARCH_MAX_RESPONSE_BYTES", "128"),
    ] {
        assert!(
            OpenSearchConfig::from_env_lookup(|key| if key == k { Some(v.into()) } else { None })
                .is_err(),
            "expected invalid env {k}={v} to fail"
        );
    }

    assert!(BulkIngestConfig::default().validate().is_ok());
    assert!(BulkIngestConfig {
        batch_docs: 0,
        ..Default::default()
    }
    .validate()
    .is_err());
    assert!(BulkIngestConfig {
        max_batch_bytes: 5 * 1024 * 1024 + 1,
        ..Default::default()
    }
    .validate()
    .is_err());
    assert!(BulkIngestConfig {
        max_in_flight_batches: 9,
        ..Default::default()
    }
    .validate()
    .is_err());
    assert!(BulkIngestConfig {
        max_retries: 6,
        ..Default::default()
    }
    .validate()
    .is_err());
}

#[test]
fn paper_document_legacy_ids_and_strict_categories_validation_work() {
    assert_eq!(
        parse_strict_arxiv_categories("['hep-ph']").unwrap(),
        vec!["hep-ph"]
    );
    assert_eq!(
        parse_strict_arxiv_categories("['math.CO cs.CG']").unwrap(),
        vec!["math.CO", "cs.CG"]
    );
    assert_eq!(
        parse_strict_arxiv_categories("['hep-ph', 'quant-ph', 'hep-ph']").unwrap(),
        vec!["hep-ph", "quant-ph"]
    );
    assert!(parse_strict_arxiv_categories("[]").unwrap().is_empty());

    // Malformed categories strings must fail strictly
    for bad in [
        "hep-ph",
        "['hep-ph'",
        "[hep-ph]",
        "['']",
        "['hep-ph',]",
        "['hep$ph']",
    ] {
        assert!(
            parse_strict_arxiv_categories(bad).is_err(),
            "expected parse error for {bad:?}"
        );
    }

    // Legacy ID with single '/' is accepted and path-encoded
    let legacy = PaperDocument::try_new(
        "hep-th/9901001",
        "Dualities",
        "Abstract body",
        vec!["hep-th".into()],
    )
    .expect("legacy arXiv id should be accepted");
    assert_eq!(legacy.arxiv_id, "hep-th/9901001");
    assert_eq!(
        encode_doc_id_for_path(&legacy.arxiv_id).unwrap(),
        "hep-th%2F9901001"
    );

    // Raw JSONL requires arxiv_id and strict categories and includes line number in errors
    let bad_line: RawArxivJsonlLine = serde_json::from_str(
        r#"{"categories":"['hep-ph']","title":"Quantum Bio","content":"Abstract body"}"#,
    )
    .unwrap();
    let missing_id_err = bad_line.into_document(7).unwrap_err().to_string();
    assert!(missing_id_err.contains("line 7"), "{missing_id_err}");

    let bad_cats_line: RawArxivJsonlLine = serde_json::from_str(
        r#"{"arxiv_id":"0704.0001","categories":"not-a-list","title":"T","content":"B"}"#,
    )
    .unwrap();
    assert!(bad_cats_line
        .into_document(9)
        .unwrap_err()
        .to_string()
        .contains("line 9"));

    // Reject path traversal, double slashes, percent/quote/query/fragment/backslash, empty title, or limits exceeding domain::model
    for bad_id in [
        "../evil",
        "a//b",
        "hep-th%2F9901001",
        "0704\"0001",
        "0704?a",
        "0704#b",
        "0704\\c",
    ] {
        assert!(
            PaperDocument::try_new(bad_id, "Title", "Body", vec![]).is_err(),
            "expected error for bad doc id {bad_id:?}"
        );
        assert!(
            encode_doc_id_for_path(bad_id).is_err(),
            "expected encode error for bad doc id {bad_id:?}"
        );
    }
    assert!(PaperDocument::try_new("0704.0001", "   ", "Body", vec![]).is_err());
    assert!(PaperDocument::try_new(
        "0704.0001",
        "t".repeat(MAX_TITLE_CHARS + 1),
        "Body",
        vec![]
    )
    .is_err());
    assert!(PaperDocument::try_new(
        "0704.0001",
        "Title",
        "c".repeat(MAX_CONTENT_CHARS + 1),
        vec![]
    )
    .is_err());
}

#[test]
fn scientific_mapping_has_strict_schema_and_73_stopwords_parity() {
    assert_eq!(ENGLISH_STOPWORDS_73.len(), 73);
    assert_eq!(ENGLISH_STOPWORDS_73[0], "a");
    assert_eq!(ENGLISH_STOPWORDS_73[72], "would");
    for pair in ENGLISH_STOPWORDS_73.windows(2) {
        assert!(pair[0] < pair[1], "stopwords out of order: {:?}", pair);
    }

    assert!(build_scientific_index_definition(0, 0, "1s").is_err());
    assert!(build_scientific_index_definition(1, 0, "  ").is_err());

    let def = build_scientific_index_definition(1, 0, "1s").expect("valid index definition");
    assert_eq!(def["mappings"]["dynamic"], "strict");
    assert_eq!(def["settings"]["index"]["number_of_shards"], 1);
    assert_eq!(
        def["mappings"]["properties"]["title"]["analyzer"],
        "scientific_paper_analyzer"
    );
    assert_eq!(
        def["mappings"]["properties"]["categories"]["type"],
        "keyword"
    );
    assert_eq!(def["mappings"]["properties"]["arxiv_id"]["type"], "keyword");
    assert_eq!(
        def["settings"]["analysis"]["filter"]["scientific_stop"]["stopwords"]
            .as_array()
            .expect("stopwords array")
            .len(),
        73
    );
}

#[test]
fn query_dsl_explain_ndjson_and_error_truncation_behave_as_specified() {
    assert_eq!(
        MultiMatchType::from_cli_str("most").unwrap(),
        MultiMatchType::MostFields
    );
    assert_eq!(
        MultiMatchType::from_cli_str("best_fields").unwrap(),
        MultiMatchType::BestFields
    );
    assert_eq!(
        MultiMatchType::from_cli_str("cross").unwrap(),
        MultiMatchType::CrossFields
    );
    assert!(MultiMatchType::from_cli_str("fuzzy").is_err());

    assert!(ScientificSearchRequest::try_new(
        "   ",
        None,
        vec![],
        MultiMatchType::MostFields,
        false
    )
    .is_err());
    assert!(ScientificSearchRequest::try_new(
        "q".repeat(MAX_QUERY_CHARS + 1),
        None,
        vec![],
        MultiMatchType::MostFields,
        false
    )
    .is_err());
    assert!(ScientificSearchRequest::try_new(
        "quantum",
        Some(0),
        vec![],
        MultiMatchType::MostFields,
        false
    )
    .is_err());
    assert!(ScientificSearchRequest::try_new(
        "quantum",
        Some(101),
        vec![],
        MultiMatchType::MostFields,
        false
    )
    .is_err());

    let plain_req = ScientificSearchRequest::try_new(
        "quark-antiquark energies",
        Some(10),
        vec![],
        MultiMatchType::MostFields,
        false,
    )
    .unwrap();
    let plain_dsl = build_scientific_search_body(&plain_req);
    assert_eq!(plain_dsl["size"], 10);
    assert_eq!(plain_dsl["track_total_hits"], false);
    assert_eq!(
        plain_dsl["_source"]["excludes"],
        serde_json::json!(["embedding"])
    );
    assert_eq!(
        plain_dsl["query"]["multi_match"]["fields"],
        serde_json::json!(["title^2.0", "content"])
    );

    let filtered_req = ScientificSearchRequest::try_new(
        "quantum",
        Some(5),
        vec!["hep-ph".into(), "quant-ph".into()],
        MultiMatchType::CrossFields,
        true,
    )
    .unwrap();
    let filtered_dsl = build_scientific_search_body(&filtered_req);
    assert_eq!(filtered_dsl["track_total_hits"], true);
    assert_eq!(
        filtered_dsl["query"]["bool"]["filter"][0]["terms"]["categories"],
        serde_json::json!(["hep-ph", "quant-ph"])
    );

    let explain = build_explain_body("quantum", MultiMatchType::BestFields).unwrap();
    assert_eq!(explain["query"]["multi_match"]["type"], "best_fields");

    let long_ko = "가나다라마".repeat(60);
    let preview = truncate_utf8_preview(&long_ko, 32);
    assert!(preview.ends_with("...(truncated)"));
    assert!(preview.len() <= 32 + "...(truncated)".len());

    let ok_entry = BulkDocEntry {
        id: "0704.0001".into(),
        source_line: r#"{"arxiv_id":"0704.0001","title":"T","content":"C","categories":[]}"#
            .into(),
    };
    let payload = build_ndjson_payload(&[ok_entry]).unwrap();
    let text = String::from_utf8(payload).unwrap();
    assert_eq!(text.lines().count(), 2);

    let bad_entry = BulkDocEntry {
        id: "0704.0001".into(),
        source_line: "{\"a\":1}\n{\"b\":2}".into(),
    };
    assert!(matches!(
        build_ndjson_payload(&[bad_entry]),
        Err(PipelineError::Validation(_))
    ));
}

#[test]
fn cli_parser_supports_all_commands_rejects_recreate_and_out_of_range_values() {
    assert_eq!(CliCommand::parse(["bin"]).unwrap(), CliCommand::Help);
    assert_eq!(
        CliCommand::parse(["bin", "--help"]).unwrap(),
        CliCommand::Help
    );
    assert!(matches!(
        CliCommand::parse(["bin", "create-index", "--index", "arxiv_v1", "--shards", "2"])
            .unwrap(),
        CliCommand::CreateIndex {
            shards: 2,
            replicas: 0,
            ..
        }
    ));
    assert!(matches!(
        CliCommand::parse([
            "bin",
            "analyze",
            "--index",
            "arxiv_v1",
            "--text",
            "C++ quantum"
        ])
        .unwrap(),
        CliCommand::Analyze { .. }
    ));
    assert!(matches!(
        CliCommand::parse([
            "bin",
            "ingest",
            "--index",
            "arxiv_v1",
            "--file",
            "/tmp/a.jsonl",
            "--batch-docs",
            "500",
            "--max-batch-mb",
            "2",
            "--concurrency",
            "2",
            "--max-retries",
            "1",
            "--keep-refresh",
            "--no-count-check",
        ])
        .unwrap(),
        CliCommand::Ingest { .. }
    ));
    assert!(matches!(
        CliCommand::parse([
            "bin",
            "search",
            "--index",
            "arxiv_v1",
            "--query",
            "quantum",
            "--limit",
            "5",
            "--category",
            "hep-ph",
            "--mode",
            "cross",
            "--track-total-hits"
        ])
        .unwrap(),
        CliCommand::Search {
            limit: Some(5),
            track_total_hits: true,
            ..
        }
    ));
    assert!(matches!(
        CliCommand::parse([
            "bin",
            "explain",
            "--index",
            "arxiv_v1",
            "--id",
            "hep-th/9901001",
            "--query",
            "quantum"
        ])
        .unwrap(),
        CliCommand::Explain { .. }
    ));
    assert!(matches!(
        CliCommand::parse(["bin", "print-query-dsl", "--query", "quantum"]).unwrap(),
        CliCommand::PrintQueryDsl { .. }
    ));

    // --recreate is intentionally removed and must fail
    assert!(
        CliCommand::parse(["bin", "create-index", "--index", "arxiv_v1", "--recreate"]).is_err()
    );
    // Numeric range guards
    assert!(
        CliCommand::parse(["bin", "create-index", "--index", "arxiv_v1", "--shards", "0"]).is_err()
    );
    assert!(CliCommand::parse([
        "bin",
        "ingest",
        "--index",
        "arxiv_v1",
        "--file",
        "/tmp/a.jsonl",
        "--max-batch-mb",
        "6"
    ])
    .is_err());
    assert!(CliCommand::parse([
        "bin",
        "ingest",
        "--index",
        "arxiv_v1",
        "--file",
        "/tmp/a.jsonl",
        "--concurrency",
        "9"
    ])
    .is_err());
    assert!(CliCommand::parse([
        "bin",
        "ingest",
        "--index",
        "arxiv_v1",
        "--file",
        "/tmp/a.jsonl",
        "--max-retries",
        "6"
    ])
    .is_err());
    assert!(CliCommand::parse([
        "bin",
        "search",
        "--index",
        "arxiv_v1",
        "--query",
        "quantum",
        "--limit",
        "101"
    ])
    .is_err());
    assert!(CliCommand::parse(["bin", "unknown"]).is_err());
    assert!(CliCommand::parse(["bin", "search", "--index", "arxiv_v1"]).is_err());
}
