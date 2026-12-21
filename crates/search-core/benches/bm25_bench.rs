use criterion::{black_box, criterion_group, criterion_main, Criterion};
use domain::{
    model::{CreateItem, PageQuery, SearchQuery},
    port::ItemRepository,
};
use search_core::{tokenize, SearchEngine};
use test_support::fixtures::REAL_ARXIV_PAPERS;

fn seed_engine(rt: &tokio::runtime::Runtime) -> SearchEngine {
    let engine = SearchEngine::new();
    rt.block_on(async {
        for (title, content) in REAL_ARXIV_PAPERS {
            engine
                .create(CreateItem {
                    title: (*title).to_string(),
                    content: (*content).to_string(),
                })
                .await
                .expect("seed real arxiv paper");
        }
    });
    engine
}

fn bench_tokenize(c: &mut Criterion) {
    c.bench_function("tokenize_real_arxiv_abstracts", |b| {
        b.iter(|| {
            let mut total = 0usize;
            for (title, content) in REAL_ARXIV_PAPERS {
                total += tokenize(black_box(title)).len();
                total += tokenize(black_box(content)).len();
            }
            black_box(total)
        });
    });
}

fn bench_indexing(c: &mut Criterion) {
    let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
    c.bench_function("index_real_arxiv_papers", |b| {
        b.iter(|| {
            rt.block_on(async {
                let engine = SearchEngine::new();
                for (title, content) in REAL_ARXIV_PAPERS {
                    engine
                        .create(CreateItem {
                            title: (*title).to_string(),
                            content: (*content).to_string(),
                        })
                        .await
                        .expect("index real arxiv paper");
                }
                black_box(engine.len())
            })
        });
    });

    c.bench_function("index_batch_real_arxiv_papers", |b| {
        b.iter(|| {
            rt.block_on(async {
                let engine = SearchEngine::new();
                let batch: Vec<CreateItem> = REAL_ARXIV_PAPERS
                    .iter()
                    .map(|(title, content)| CreateItem {
                        title: (*title).to_string(),
                        content: (*content).to_string(),
                    })
                    .collect();
                let n = engine.index_batch(batch).await.expect("batch index");
                black_box(n)
            })
        });
    });
}

fn bench_search_and_keyset(c: &mut Criterion) {
    let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
    let engine = seed_engine(&rt);
    let single_query = SearchQuery::try_new("quantum", Some(10)).expect("single term query");
    let multi_query =
        SearchQuery::try_new("quantum graph cubes", Some(10)).expect("multi term query");
    let first_page_query = PageQuery::try_new(Some(2), None).expect("first page query");

    c.bench_function("search_bm25_single_term_quantum", |b| {
        b.iter(|| {
            rt.block_on(async {
                let hits = engine
                    .search(black_box(single_query.clone()))
                    .await
                    .expect("single-term search");
                black_box(hits.len())
            })
        });
    });

    c.bench_function("search_bm25_multi_term_quantum_graph_cubes", |b| {
        b.iter(|| {
            rt.block_on(async {
                let hits = engine
                    .search(black_box(multi_query.clone()))
                    .await
                    .expect("multi-term search");
                black_box(hits.len())
            })
        });
    });

    c.bench_function("keyset_find_page", |b| {
        b.iter(|| {
            rt.block_on(async {
                let page = engine
                    .find_page(black_box(first_page_query.clone()))
                    .await
                    .expect("keyset find_page");
                black_box(page.items.len())
            })
        });
    });
}

criterion_group!(
    benches,
    bench_tokenize,
    bench_indexing,
    bench_search_and_keyset
);
criterion_main!(benches);
