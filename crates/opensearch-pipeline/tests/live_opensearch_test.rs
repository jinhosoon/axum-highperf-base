use std::future::Future;

use opensearch_pipeline::bulk::{ingest_jsonl_file, BulkDocEntry, BulkIngestStats};
use opensearch_pipeline::client::{documents_to_bulk_entries, OpenSearchClient};
use opensearch_pipeline::config::{BulkIngestConfig, IndexName, OpenSearchConfig};
use opensearch_pipeline::error::PipelineError;
use opensearch_pipeline::lifecycle::{
    alias_status, delete_ids_from_alias, init_alias_from_file, rebuild_alias,
    upsert_jsonl_to_alias,
};
use opensearch_pipeline::model::PaperDocument;
use opensearch_pipeline::query::{MultiMatchType, ScientificSearchRequest};
use test_support::fixtures::REAL_ARXIV_PAPERS;
use tokio::sync::watch;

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

#[tokio::test]
#[ignore = "requires a running local OpenSearch 3.10.1 instance (deploy/opensearch-local/compose.yaml)"]
async fn live_alias_lifecycle_init_upsert_delete_and_status() {
    let cfg = OpenSearchConfig::from_env().expect("valid OpenSearchConfig from env");
    let client = OpenSearchClient::new(cfg).expect("create OpenSearchClient");
    let alias = IndexName::try_new(format!("papers-test-{}", &uuid::Uuid::new_v4().simple().to_string()[..8]))
        .expect("valid ephemeral alias name");

    let init_path = std::env::temp_dir().join(format!(
        "live_init_{}.jsonl",
        uuid::Uuid::new_v4().simple()
    ));
    let upsert_path = std::env::temp_dir().join(format!(
        "live_upsert_{}.jsonl",
        uuid::Uuid::new_v4().simple()
    ));
    let delete_path = std::env::temp_dir().join(format!(
        "live_delete_{}.txt",
        uuid::Uuid::new_v4().simple()
    ));

    let init_jsonl = format!(
        "{}\n{}\n",
        serde_json::json!({
            "arxiv_id": "0704.0001",
            "categories": ["hep-ph"],
            "title": REAL_ARXIV_PAPERS[0].0,
            "content": REAL_ARXIV_PAPERS[0].1
        }),
        serde_json::json!({
            "arxiv_id": "0704.0002",
            "categories": ["math.CO", "cs.CG"],
            "title": REAL_ARXIV_PAPERS[1].0,
            "content": REAL_ARXIV_PAPERS[1].1
        })
    );
    let upsert_jsonl = format!(
        "{}\n{}\n",
        serde_json::json!({
            "arxiv_id": "0704.0002",
            "categories": ["math.CO", "cs.CG"],
            "title": REAL_ARXIV_PAPERS[1].0,
            "content": REAL_ARXIV_PAPERS[2].1
        }),
        serde_json::json!({
            "arxiv_id": "0704.0007",
            "categories": ["quant-ph"],
            "title": REAL_ARXIV_PAPERS[2].0,
            "content": REAL_ARXIV_PAPERS[2].1
        })
    );
    std::fs::write(&init_path, init_jsonl).unwrap();
    std::fs::write(&upsert_path, upsert_jsonl).unwrap();
    std::fs::write(&delete_path, "0704.0001\n0704.9999\n").unwrap();

    let created_index = std::sync::Arc::new(tokio::sync::Mutex::new(None::<IndexName>));
    let created_index_task = created_index.clone();
    let client_task = client.clone();
    let alias_task = alias.clone();
    let init_path_task = init_path.clone();
    let upsert_path_task = upsert_path.clone();
    let delete_path_task = delete_path.clone();

    let join_res = tokio::spawn(async move {
        let (_, rx) = watch::channel(false);
        let init_res = init_alias_from_file(
            &client_task,
            &alias_task,
            &init_path_task,
            1,
            0,
            &BulkIngestConfig::default(),
            rx,
        )
        .await
        .expect("init alias succeeds");
        *created_index_task.lock().await = Some(IndexName::try_new(&init_res.index).unwrap());
        assert_eq!(init_res.stats.total_docs, 2);
        assert_eq!(init_res.stats.verified_count, Some(2));

        let (_, rx) = watch::channel(false);
        let upsert_res = upsert_jsonl_to_alias(
            &client_task,
            &alias_task,
            &upsert_path_task,
            &BulkIngestConfig::default(),
            rx,
        )
        .await
        .expect("upsert succeeds");
        assert_eq!(upsert_res.created_docs, 1);
        assert_eq!(upsert_res.updated_docs, 1);

        let (_, rx) = watch::channel(false);
        let del_res = delete_ids_from_alias(
            &client_task,
            &alias_task,
            &delete_path_task,
            &BulkIngestConfig::default(),
            rx,
        )
        .await
        .expect("delete succeeds");
        assert_eq!(del_res.deleted_docs, 1);
        assert_eq!(del_res.not_found_docs, 1);

        let status = alias_status(&client_task, &alias_task)
            .await
            .expect("status succeeds");
        assert_eq!(status.index, init_res.index);
        assert_eq!(status.doc_count, 2);
        assert!(!status.write_blocked);
        assert_eq!(status.refresh_interval, "1s");

        let hits = client_task
            .search_bm25(
                &alias_task,
                &ScientificSearchRequest::try_new(
                    "polymer",
                    Some(10),
                    vec![],
                    MultiMatchType::MostFields,
                    false,
                )
                .unwrap(),
            )
            .await
            .expect("search via alias succeeds");
        let hit_ids: Vec<&str> = hits.hits.iter().map(|h| h.arxiv_id.as_str()).collect();
        assert!(hit_ids.contains(&"0704.0002"), "updated doc missing: {hit_ids:?}");
        assert!(hit_ids.contains(&"0704.0007"), "added doc missing: {hit_ids:?}");
        assert!(!hit_ids.contains(&"0704.0001"), "deleted doc still present: {hit_ids:?}");
    })
    .await;

    let _ = std::fs::remove_file(&init_path);
    let _ = std::fs::remove_file(&upsert_path);
    let _ = std::fs::remove_file(&delete_path);
    if let Some(idx) = created_index.lock().await.clone() {
        let _ = client.delete_index(&idx).await;
    }

    if let Err(join_err) = join_res {
        if join_err.is_panic() {
            std::panic::resume_unwind(join_err.into_panic());
        }
        panic!("live alias lifecycle test task failed: {join_err}");
    }
}

#[tokio::test]
#[ignore = "requires a running local OpenSearch 3.10.1 instance (deploy/opensearch-local/compose.yaml)"]
async fn live_concurrent_two_inits_only_one_succeeds() {
    let cfg = OpenSearchConfig::from_env().expect("valid OpenSearchConfig from env");
    let client = OpenSearchClient::new(cfg).expect("create OpenSearchClient");
    let prefix = format!("papers-race-{}", &uuid::Uuid::new_v4().simple().to_string()[..8]);
    let alias = IndexName::try_new(&prefix).expect("valid ephemeral alias");

    let idx_a = IndexName::try_new(format!("{prefix}-a")).unwrap();
    let idx_b = IndexName::try_new(format!("{prefix}-b")).unwrap();
    client.create_scientific_index(&idx_a, 1, 0).await.unwrap();
    client.create_scientific_index(&idx_b, 1, 0).await.unwrap();

    let c1 = client.clone();
    let a1 = alias.clone();
    let ia = idx_a.clone();
    let c2 = client.clone();
    let a2 = alias.clone();
    let ib = idx_b.clone();

    let (r1, r2) = tokio::join!(
        tokio::spawn(async move { c1.add_alias(&a1, &ia).await }),
        tokio::spawn(async move { c2.add_alias(&a2, &ib).await }),
    );
    let res1 = r1.unwrap();
    let res2 = r2.unwrap();
    let winners = usize::from(res1.is_ok()) + usize::from(res2.is_ok());

    let resolved = client.resolve_alias(&alias).await.unwrap_or_default();
    let _ = client.delete_index(&idx_a).await;
    let _ = client.delete_index(&idx_b).await;

    assert_eq!(winners, 1, "expected exactly 1 winner: r1={res1:?}, r2={res2:?}");
    assert_eq!(resolved.len(), 1, "alias must point to exactly 1 index: {resolved:?}");
}

#[tokio::test]
#[ignore = "requires a running local OpenSearch 3.10.1 instance (deploy/opensearch-local/compose.yaml)"]
async fn live_rebuild_preserves_adds_deletes_and_handles_three_shards() {
    let cfg = OpenSearchConfig::from_env().expect("valid OpenSearchConfig from env");
    let client = OpenSearchClient::new(cfg).expect("create OpenSearchClient");
    let alias = IndexName::try_new(format!(
        "papers-rb-{}",
        &uuid::Uuid::new_v4().simple().to_string()[..8]
    ))
    .unwrap();

    let init_path = std::env::temp_dir().join(format!("live_rb_init_{}.jsonl", uuid::Uuid::new_v4().simple()));
    let upsert_path = std::env::temp_dir().join(format!("live_rb_up_{}.jsonl", uuid::Uuid::new_v4().simple()));
    let del_path = std::env::temp_dir().join(format!("live_rb_del_{}.txt", uuid::Uuid::new_v4().simple()));
    let after_path = std::env::temp_dir().join(format!("live_rb_after_{}.jsonl", uuid::Uuid::new_v4().simple()));

    std::fs::write(
        &init_path,
        format!(
            "{}\n{}\n",
            serde_json::json!({
                "arxiv_id": "0704.0001",
                "categories": ["hep-ph"],
                "title": REAL_ARXIV_PAPERS[0].0,
                "content": REAL_ARXIV_PAPERS[0].1
            }),
            serde_json::json!({
                "arxiv_id": "0704.0002",
                "categories": ["math.CO"],
                "title": REAL_ARXIV_PAPERS[1].0,
                "content": REAL_ARXIV_PAPERS[1].1
            })
        ),
    )
    .unwrap();
    std::fs::write(
        &upsert_path,
        format!(
            "{}\n",
            serde_json::json!({
                "arxiv_id": "0704.0007",
                "categories": ["quant-ph"],
                "title": REAL_ARXIV_PAPERS[2].0,
                "content": REAL_ARXIV_PAPERS[2].1
            })
        ),
    )
    .unwrap();
    std::fs::write(&del_path, "0704.0001\n").unwrap();
    std::fs::write(
        &after_path,
        format!(
            "{}\n",
            serde_json::json!({
                "arxiv_id": "0704.0010",
                "categories": ["math.CO"],
                "title": REAL_ARXIV_PAPERS[3].0,
                "content": REAL_ARXIV_PAPERS[3].1
            })
        ),
    )
    .unwrap();

    let created_indices = std::sync::Arc::new(tokio::sync::Mutex::new(Vec::<IndexName>::new()));
    let ci_task = created_indices.clone();
    let client_task = client.clone();
    let alias_task = alias.clone();
    let init_t = init_path.clone();
    let up_t = upsert_path.clone();
    let del_t = del_path.clone();
    let after_t = after_path.clone();

    let join_res = tokio::spawn(async move {
        // Use 3 shards with 2 initial docs so at least 1 primary shard starts at max_seq_no == -1
        let (_tx, rx) = watch::channel(false);
        let init = init_alias_from_file(
            &client_task,
            &alias_task,
            &init_t,
            3,
            0,
            &BulkIngestConfig::default(),
            rx,
        )
        .await
        .expect("init 3-shard alias");
        let old_idx = IndexName::try_new(&init.index).unwrap();
        ci_task.lock().await.push(old_idx.clone());

        let seqs_before = client_task.get_primary_max_seq_nos(&old_idx).await.unwrap();
        assert_eq!(seqs_before.len(), 3);

        let (_tx, rx) = watch::channel(false);
        upsert_jsonl_to_alias(&client_task, &alias_task, &up_t, &BulkIngestConfig::default(), rx)
            .await
            .unwrap();
        let (_tx, rx) = watch::channel(false);
        delete_ids_from_alias(&client_task, &alias_task, &del_t, &BulkIngestConfig::default(), rx)
            .await
            .unwrap();

        let (_tx, rx) = watch::channel(false);
        let rb = rebuild_alias(&client_task, &alias_task, rx)
            .await
            .expect("rebuild 3-shard alias succeeds");
        let new_idx = IndexName::try_new(&rb.new_index).unwrap();
        ci_task.lock().await.push(new_idx.clone());
        assert_eq!(rb.shards, 3);
        assert_eq!(rb.doc_count, 2);

        // Old index stays write-blocked after swap (write directly to concrete index)
        let old_settings = client_task.get_index_settings_summary(&old_idx).await.unwrap();
        assert!(old_settings.write_block_active);
        let probe_doc = PaperDocument::try_new(
            "0704.0010",
            REAL_ARXIV_PAPERS[3].0,
            REAL_ARXIV_PAPERS[3].1,
            vec!["math.CO".to_string()],
        )
        .unwrap();
        let probe_entries = documents_to_bulk_entries(&[probe_doc]).unwrap();
        let blocked_write = client_task
            .send_bulk_with_retry(&old_idx, probe_entries, 0, 10)
            .await;
        assert!(
            matches!(blocked_write, Err(PipelineError::WriteBlocked { .. })),
            "expected WriteBlocked on concrete old index, got {blocked_write:?}"
        );

        // Search reflects preserved add + permanent delete
        let hits = client_task
            .search_bm25(
                &alias_task,
                &ScientificSearchRequest::try_new(
                    "quantum",
                    Some(10),
                    vec![],
                    MultiMatchType::MostFields,
                    false,
                )
                .unwrap(),
            )
            .await
            .unwrap();
        let hit_ids: Vec<&str> = hits.hits.iter().map(|h| h.arxiv_id.as_str()).collect();
        assert!(hit_ids.contains(&"0704.0007"), "added doc missing: {hit_ids:?}");
        assert!(!hit_ids.contains(&"0704.0001"), "deleted doc reappeared: {hit_ids:?}");

        // Writes succeed through swapped alias
        let (_tx, rx) = watch::channel(false);
        let after_up = upsert_jsonl_to_alias(
            &client_task,
            &alias_task,
            &after_t,
            &BulkIngestConfig::default(),
            rx,
        )
        .await
        .expect("write succeeds after swap");
        assert_eq!(after_up.created_docs, 1);
        assert_eq!(alias_status(&client_task, &alias_task).await.unwrap().doc_count, 3);
    })
    .await;

    let _ = std::fs::remove_file(&init_path);
    let _ = std::fs::remove_file(&upsert_path);
    let _ = std::fs::remove_file(&del_path);
    let _ = std::fs::remove_file(&after_path);
    for idx in created_indices.lock().await.drain(..) {
        let _ = client.delete_index(&idx).await;
    }

    if let Err(join_err) = join_res {
        if join_err.is_panic() {
            std::panic::resume_unwind(join_err.into_panic());
        }
        panic!("live rebuild test task failed: {join_err}");
    }
}
