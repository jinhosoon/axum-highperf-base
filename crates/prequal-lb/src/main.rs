use std::fs;
use std::path::Path;
use std::sync::Arc;

use prequal_lb::{
    build_seeded_repos, run_strategy_benchmark, spawn_backend_node, Lab4Report, LbStrategy,
    StrategyBenchmarkResult,
};
use rust_api::ItemRepo;

const NODE_COUNT: usize = 4;
const DOCS_PER_NODE: usize = 3_000;
const BURNER_THREADS: usize = 6;
const TOTAL_REQUESTS: usize = 2_000;
const CONCURRENCY: usize = 12;

async fn bench_with_fresh_cluster(
    strategy: LbStrategy,
    repos: &[ItemRepo],
    schedule: Option<(usize, usize, usize)>,
) -> StrategyBenchmarkResult {
    let mut handles = Vec::with_capacity(repos.len());
    for (idx, repo) in repos.iter().cloned().enumerate() {
        handles.push(Arc::new(
            spawn_backend_node(idx, idx, repo, 256)
                .await
                .expect("backend server must bind"),
        ));
    }
    let backends = Arc::new(handles);
    let result = run_strategy_benchmark(
        strategy,
        Arc::clone(&backends),
        TOTAL_REQUESTS,
        CONCURRENCY,
        schedule,
    )
    .await;
    for b in backends.iter() {
        b.shutdown();
    }
    result
}

#[tokio::main]
async fn main() {
    let repos = build_seeded_repos(NODE_COUNT, DOCS_PER_NODE).await;

    // Real hardware CPU contention schedule (no sleep()):
    // - Nodes 0..3 are OS-pinned onto physical cores 0..3 via sched_setaffinity.
    // - First half (requests 0..1000): 6 real spinning threads contend on Core 3.
    // - Second half (requests 1000..2000): spinning threads shift to Core 1.
    let schedule = Some((3usize, BURNER_THREADS, 1usize));

    let strategies = vec![
        bench_with_fresh_cluster(LbStrategy::RoundRobin, &repos, schedule).await,
        bench_with_fresh_cluster(
            LbStrategy::DelayedCpuWeighted {
                scrape_interval_ms: 500,
            },
            &repos,
            schedule,
        )
        .await,
        bench_with_fresh_cluster(
            LbStrategy::Prequal {
                hot_quantile_pct: 75,
            },
            &repos,
            schedule,
        )
        .await,
    ];

    println!("==========================================================================");
    println!(" Phase 4 Benchmark: Real Core-Pinned BM25 + /proc/stat + CPU Antagonist");
    println!(
        " Pinned Cores [0..3], {} docs/node, {} real burner threads: Core 3 -> Core 1",
        DOCS_PER_NODE, BURNER_THREADS
    );
    println!("==========================================================================\n");
    println!(
        "{:<28} | {:>7} | {:>7} | {:>7} | {:>7} | {:>7} | {:>19}",
        "Strategy", "QPS", "p50 ms", "p95 ms", "p99 ms", "MaxRIF", "Nodes [0,1,2,3]"
    );
    println!(
        "{:-<28}-+-{:-<7}-+-{:-<7}-+-{:-<7}-+-{:-<7}-+-{:-<7}-+-{:-<19}",
        "", "", "", "", "", "", ""
    );
    for row in &strategies {
        let dist = format!(
            "[{},{},{},{}]",
            row.backend_counts[0],
            row.backend_counts[1],
            row.backend_counts[2],
            row.backend_counts[3]
        );
        println!(
            "{:<28} | {:>7.1} | {:>7.2} | {:>7.2} | {:>7.2} | {:>7} | {:>19}",
            row.strategy, row.qps, row.p50_ms, row.p95_ms, row.p99_ms, row.max_rif, dist
        );
    }

    let report = Lab4Report {
        strategies,
        docs_per_node: DOCS_PER_NODE,
        burner_threads: BURNER_THREADS,
        core_pins: (0..NODE_COUNT).collect(),
        node_count: NODE_COUNT,
    };
    let out_dir = Path::new("target");
    fs::create_dir_all(out_dir).expect("target directory exists");
    let out_path = out_dir.join("lab4-results.json");
    let json = serde_json::to_string_pretty(&report).expect("serializes report");
    fs::write(&out_path, json).expect("writes target/lab4-results.json");
    println!("\nSaved metrics JSON -> {}", out_path.display());
}
