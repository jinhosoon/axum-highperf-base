use std::fs;
use std::path::Path;
use std::sync::Arc;

use prequal_lb::{
    build_seeded_repos, run_strategy_benchmark, spawn_backend_node, Lab4Report, LbStrategy,
    StrategyBenchmarkResult,
};
use rust_api::ItemRepo;

const NODE_COUNT: usize = 4;
const DOCS_PER_NODE: usize = 500;
const BASE_DELAY_US: u64 = 6_000;
const ANTAGONIST_DELAY_MS: u64 = 45;
const TOTAL_REQUESTS: usize = 2_400;
const CONCURRENCY: usize = 16;

async fn bench_with_fresh_cluster(
    strategy: LbStrategy,
    repos: &[ItemRepo],
    schedule: Option<(usize, u64, usize)>,
) -> StrategyBenchmarkResult {
    let mut handles = Vec::with_capacity(repos.len());
    for (idx, repo) in repos.iter().cloned().enumerate() {
        handles.push(Arc::new(
            spawn_backend_node(idx, repo, 256, BASE_DELAY_US)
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

    // Dynamic Antagonist schedule:
    // - First half (requests 0..1200): Node 3 suffers +45ms Antagonist interference.
    // - Second half (requests 1200..2400): Antagonist shifts dynamically to Node 1 (+45ms).
    let schedule = Some((3usize, ANTAGONIST_DELAY_MS, 1usize));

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
    println!(" Phase 4 Benchmark: Google NSDI 2024 Prequal Load Balancer (4 Live Nodes)");
    println!(" Dynamic Antagonist (+{}ms): Node 3 (first half) -> Node 1 (second half)", ANTAGONIST_DELAY_MS);
    println!("==========================================================================\n");
    println!(
        "{:<28} | {:>7} | {:>7} | {:>7} | {:>7} | {:>7} | {:>19}",
        "Strategy", "QPS", "p50 ms", "p95 ms", "p99 ms", "MaxRIF", "Nodes [0,1,2,3]"
    );
    println!("{:-<28}-+-{:-<7}-+-{:-<7}-+-{:-<7}-+-{:-<7}-+-{:-<7}-+-{:-<19}", "", "", "", "", "", "", "");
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
        antagonist_delay_ms: ANTAGONIST_DELAY_MS,
        base_delay_us: BASE_DELAY_US,
        node_count: NODE_COUNT,
    };
    let out_dir = Path::new("target");
    fs::create_dir_all(out_dir).expect("target directory exists");
    let out_path = out_dir.join("lab4-results.json");
    let json = serde_json::to_string_pretty(&report).expect("serializes report");
    fs::write(&out_path, json).expect("writes target/lab4-results.json");
    println!("\nSaved metrics JSON -> {}", out_path.display());
}
