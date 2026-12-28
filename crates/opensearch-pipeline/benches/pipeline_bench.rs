use std::hint::black_box;

use criterion::{criterion_group, criterion_main, Criterion};
use opensearch_pipeline::bulk::build_ndjson_payload;
use opensearch_pipeline::client::documents_to_bulk_entries;
use opensearch_pipeline::model::{parse_strict_arxiv_categories, PaperDocument};
use opensearch_pipeline::query::{
    build_scientific_search_body, MultiMatchType, ScientificSearchRequest,
};
use test_support::fixtures::REAL_ARXIV_PAPERS;

fn bench_categories_and_dsl(c: &mut Criterion) {
    c.bench_function("parse_strict_arxiv_categories", |b| {
        b.iter(|| {
            parse_strict_arxiv_categories(black_box("['math.CO cs.CG', 'quant-ph hep-ph']"))
                .expect("valid categories")
        });
    });

    let req = ScientificSearchRequest::try_new(
        "quark-antiquark energies",
        Some(10),
        vec!["hep-ph".into()],
        MultiMatchType::MostFields,
        false,
    )
    .expect("valid request");
    c.bench_function("build_scientific_search_body", |b| {
        b.iter(|| build_scientific_search_body(black_box(&req)));
    });
}

fn bench_ndjson_bulk_framing(c: &mut Criterion) {
    let docs: Vec<PaperDocument> = REAL_ARXIV_PAPERS
        .iter()
        .enumerate()
        .map(|(i, (title, content))| {
            PaperDocument::try_new(
                format!("0704.000{}", i + 1),
                *title,
                *content,
                vec!["hep-ph".into()],
            )
            .expect("valid fixture paper")
        })
        .collect();
    let entries = documents_to_bulk_entries(&docs).expect("serialize fixture papers");

    c.bench_function("build_ndjson_payload_5_real_arxiv", |b| {
        b.iter(|| build_ndjson_payload(black_box(&entries)).expect("build NDJSON"));
    });
}

criterion_group!(
    opensearch_pipeline_benches,
    bench_categories_and_dsl,
    bench_ndjson_bulk_framing
);
criterion_main!(opensearch_pipeline_benches);
