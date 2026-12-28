use std::future::Future;

use opensearch_pipeline::bulk::{ingest_jsonl_file, BulkDocEntry, BulkIngestStats};
use opensearch_pipeline::client::{documents_to_bulk_entries, OpenSearchClient};
use opensearch_pipeline::config::{BulkIngestConfig, IndexName, OpenSearchConfig};
use opensearch_pipeline::error::PipelineError;
use opensearch_pipeline::model::PaperDocument;
use opensearch_pipeline::query::{MultiMatchType, ScientificSearchRequest};
use test_support::fixtures::REAL_ARXIV_PAPERS;

async fn with_isolated_index<F, Fut>(test_fn: F)
where
    F: FnOnce(OpenSearchClient, IndexName) -> Fut,
    Fut: Future<Output = ()> + Send + 'static,
{
    let cfg = OpenSearchConfig::from_env().expect("valid OpenSearchConfig from env");
    let client = OpenSearchClient::new(cfg).expect("create OpenSearchClient");
    let index = IndexName::try_new(format!("arxiv-test-{}", uuid::Uuid::new_v4().simple()))
        .expect("valid ephemeral index name");

    client
        .create_scientific_index(&index, 1, 0)
        .await
        .expect("create isolated test index");

    let run_index = index.clone();
    let join_res = tokio::spawn(test_fn(client.clone(), run_index)).await;

    let _ = client.delete_index(&index).await;

    if let Err(join_err) = join_res {
        if join_err.is_panic() {
            std::panic::resume_unwind(join_err.into_panic());
        }
        panic!("isolated live OpenSearch test task failed: {join_err}");
    }
}

async fn analyze_tokens(client: &OpenSearchClient, index: &IndexName, text: &str) -> Vec<String> {
    client
        .analyze(index, "scientific_paper_analyzer", text)
        .await
        .expect("analyze request succeeds")
        .tokens
        .into_iter()
        .map(|t| t.token)
        .collect()
}

#[tokio::test]
#[ignore = "requires a running local OpenSearch 3.10.1 instance (deploy/opensearch-local/compose.yaml)"]
async fn live_analyze_preserves_tech_tokens_and_splits_scientific_compounds() {
    with_isolated_index(|client, index| async move {
        assert_eq!(
            analyze_tokens(&client, &index, "C++ C# F# G++").await,
            vec!["c++", "c#", "f#", "g++"]
        );
        assert_eq!(
            analyze_tokens(&client, &index, "c++11").await,
            vec!["c", "11"]
        );
        assert_eq!(
            analyze_tokens(&client, &index, "x+y n+1 a+b").await,
            vec!["x", "y", "n", "1", "b"]
        );

        let quark_tokens = analyze_tokens(&client, &index, "quark-antiquark energies").await;
        assert!(
            quark_tokens.iter().any(|t| t == "quark"),
            "missing 'quark' in {quark_tokens:?}"
        );
        assert!(
            quark_tokens.iter().any(|t| t == "antiquark"),
            "missing 'antiquark' in {quark_tokens:?}"
        );
        assert!(
            quark_tokens.iter().any(|t| t == "energi"),
            "missing stemmed 'energi' in {quark_tokens:?}"
        );

        let compound_tokens = analyze_tokens(&client, &index, "COVID-19 quantum_field").await;
        assert!(
            compound_tokens.iter().any(|t| t == "covid-19")
                && compound_tokens.iter().any(|t| t == "covid")
                && compound_tokens.iter().any(|t| t == "19"),
            "unexpected COVID-19 tokens: {compound_tokens:?}"
        );
        assert!(
            compound_tokens.iter().any(|t| t == "quantum")
                && compound_tokens.iter().any(|t| t == "field"),
            "unexpected quantum_field tokens: {compound_tokens:?}"
        );
    })
    .await;
}

#[tokio::test]
#[ignore = "requires a running local OpenSearch 3.10.1 instance (deploy/opensearch-local/compose.yaml)"]
async fn live_bulk_ingest_search_filter_explain_and_strict_mapping() {
    with_isolated_index(|client, index| async move {
        let categories_for_fixture = [
            vec!["hep-ph".to_string()],
            vec!["math.CO".to_string(), "cs.CG".to_string()],
            vec!["quant-ph".to_string(), "gr-qc".to_string()],
            vec!["math.CO".to_string()],
            vec!["q-bio.PE".to_string(), "quant-ph".to_string()],
        ];
        let ids = [
            "0704.0001",
            "0704.0002",
            "0704.0007",
            "0704.0010",
            "0704.0034",
        ];

        let docs: Vec<PaperDocument> = REAL_ARXIV_PAPERS
            .iter()
            .enumerate()
            .map(|(i, (title, content))| {
                PaperDocument::try_new(ids[i], *title, *content, categories_for_fixture[i].clone())
                    .expect("valid real arxiv fixture doc")
            })
            .collect();

        let entries = documents_to_bulk_entries(&docs).unwrap();
        let outcome = client
            .send_bulk_with_retry(&index, entries, 2, 50)
            .await
            .expect("live _bulk succeed");
        assert_eq!(outcome.retried_docs, 0);
        assert_eq!(outcome.created_docs, 5);
        assert_eq!(outcome.updated_docs, 0);
        client.refresh_index(&index).await.unwrap();

        assert_eq!(client.count(&index).await.unwrap(), 5);

        let req = ScientificSearchRequest::try_new(
            "quark-antiquark energies",
            Some(5),
            vec![],
            MultiMatchType::MostFields,
            false,
        )
        .unwrap();
        let res = client.search_bm25(&index, &req).await.unwrap();
        assert!(!res.hits.is_empty());
        assert_eq!(res.hits[0].arxiv_id, "0704.0001");

        let filtered_req = ScientificSearchRequest::try_new(
            "quantum",
            Some(5),
            vec!["quant-ph".into()],
            MultiMatchType::MostFields,
            false,
        )
        .unwrap();
        let filtered = client.search_bm25(&index, &filtered_req).await.unwrap();
        assert!(!filtered.hits.is_empty());
        assert!(filtered
            .hits
            .iter()
            .all(|h| h.categories.iter().any(|c| c == "quant-ph")));

        let explain = client
            .explain_paper(
                &index,
                "0704.0001",
                "quark-antiquark energies",
                MultiMatchType::MostFields,
            )
            .await
            .unwrap();
        assert!(explain.matched);
        assert!(explain.explanation.value > 0.0);

        let strict_entry = BulkDocEntry {
            id: "bad-strict-doc".into(),
            source_line: r#"{"arxiv_id":"bad-strict-doc","title":"Strict","content":"Body","categories":[],"unexpected_field":123}"#.into(),
        };
        let strict_err = client
            .send_bulk_with_retry(&index, vec![strict_entry], 0, 10)
            .await
            .unwrap_err();
        assert!(matches!(
            strict_err,
            PipelineError::BulkPartialFailure {
                failed_docs: 1,
                first_status: 400,
                ..
            }
        ));

        let tmp_path = std::env::temp_dir().join(format!(
            "live_ingest_{}.jsonl",
            uuid::Uuid::new_v4().simple()
        ));
        let mut jsonl = String::new();
        for (i, doc) in docs.iter().enumerate() {
            let line = serde_json::json!({
                "arxiv_id": format!("file-{}", ids[i]),
                "categories": categories_for_fixture[i],
                "title": doc.title,
                "content": doc.content
            });
            jsonl.push_str(&line.to_string());
            jsonl.push('\n');
        }
        std::fs::write(&tmp_path, jsonl).unwrap();
        let stats: BulkIngestStats =
            ingest_jsonl_file(&client, &index, &tmp_path, &BulkIngestConfig::default())
                .await
                .unwrap();
        assert_eq!(stats.total_docs, 5);
        assert_eq!(stats.created_docs, 5);
        assert_eq!(stats.updated_docs, 0);
        assert_eq!(stats.verified_count, Some(10));

        // Re-ingesting the exact same file succeeds and reports updated_docs == 5
        let stats_again: BulkIngestStats =
            ingest_jsonl_file(&client, &index, &tmp_path, &BulkIngestConfig::default())
                .await
                .unwrap();
        let _ = std::fs::remove_file(&tmp_path);
        assert_eq!(stats_again.total_docs, 5);
        assert_eq!(stats_again.created_docs, 0);
        assert_eq!(stats_again.updated_docs, 5);
        assert_eq!(stats_again.verified_count, Some(10));
        assert_eq!(client.count(&index).await.unwrap(), 10);
    })
    .await;
}
