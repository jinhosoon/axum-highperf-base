use std::fs;
use std::hint::black_box;
use std::path::Path;
use std::time::Instant;

use async_solver_lab::{
    run_cpu_blocking_on_async, run_cpu_offloaded_spawn_blocking, run_io_bound_sync_pool,
    run_io_bound_tokio, AsyncTraitBoxRepo, AsyncTraitRepo, ClosedRepo, CountingAlloc, FastStore,
    Lab1Report, ManualRpititRepo, ManualRpititStructRepo, SyncRepo, SyncRepoTrait,
    TraitBenchResult,
};
use uuid::Uuid;

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc::new();

const DISPATCH_ITERS: usize = 100_000;
const WARMUP_ITERS: usize = 2_000;

fn bench_sync_dispatch(repo: &dyn SyncRepoTrait, ids: &[Uuid]) -> TraitBenchResult {
    for i in 0..WARMUP_ITERS {
        black_box(black_box(repo).get_len(ids[i % ids.len()]));
    }
    ALLOC.reset();
    let start = Instant::now();
    for i in 0..DISPATCH_ITERS {
        black_box(black_box(repo).get_len(ids[i % ids.len()]));
    }
    let elapsed = start.elapsed();
    let stats = ALLOC.snapshot();
    TraitBenchResult {
        pattern: "1. Sync Trait (&dyn)".to_string(),
        iterations: DISPATCH_ITERS,
        total_ms: elapsed.as_secs_f64() * 1000.0,
        ns_per_op: elapsed.as_nanos() as f64 / DISPATCH_ITERS as f64,
        alloc_calls: stats.calls,
        alloc_bytes: stats.bytes,
    }
}

fn bench_async_trait_dispatch(
    rt: &tokio::runtime::Runtime,
    repo: &dyn AsyncTraitRepo,
    ids: &[Uuid],
) -> TraitBenchResult {
    rt.block_on(async {
        for i in 0..WARMUP_ITERS {
            black_box(black_box(repo).get_len(ids[i % ids.len()]).await);
        }
        ALLOC.reset();
        let start = Instant::now();
        for i in 0..DISPATCH_ITERS {
            black_box(black_box(repo).get_len(ids[i % ids.len()]).await);
        }
        let elapsed = start.elapsed();
        let stats = ALLOC.snapshot();
        TraitBenchResult {
            pattern: "2. #[async_trait] (&dyn)".to_string(),
            iterations: DISPATCH_ITERS,
            total_ms: elapsed.as_secs_f64() * 1000.0,
            ns_per_op: elapsed.as_nanos() as f64 / DISPATCH_ITERS as f64,
            alloc_calls: stats.calls,
            alloc_bytes: stats.bytes,
        }
    })
}

fn bench_manual_rpitit_dispatch<R: ManualRpititRepo>(
    rt: &tokio::runtime::Runtime,
    repo: &R,
    ids: &[Uuid],
) -> TraitBenchResult {
    rt.block_on(async {
        for i in 0..WARMUP_ITERS {
            black_box(black_box(repo).get_len(ids[i % ids.len()]).await);
        }
        ALLOC.reset();
        let start = Instant::now();
        for i in 0..DISPATCH_ITERS {
            black_box(black_box(repo).get_len(ids[i % ids.len()]).await);
        }
        let elapsed = start.elapsed();
        let stats = ALLOC.snapshot();
        TraitBenchResult {
            pattern: "3. Manual RPITIT (+ Send)".to_string(),
            iterations: DISPATCH_ITERS,
            total_ms: elapsed.as_secs_f64() * 1000.0,
            ns_per_op: elapsed.as_nanos() as f64 / DISPATCH_ITERS as f64,
            alloc_calls: stats.calls,
            alloc_bytes: stats.bytes,
        }
    })
}

fn bench_closed_enum_dispatch(
    rt: &tokio::runtime::Runtime,
    repo: &ClosedRepo,
    ids: &[Uuid],
) -> TraitBenchResult {
    rt.block_on(async {
        for i in 0..WARMUP_ITERS {
            black_box(black_box(repo).get_len(ids[i % ids.len()]).await);
        }
        ALLOC.reset();
        let start = Instant::now();
        for i in 0..DISPATCH_ITERS {
            black_box(black_box(repo).get_len(ids[i % ids.len()]).await);
        }
        let elapsed = start.elapsed();
        let stats = ALLOC.snapshot();
        TraitBenchResult {
            pattern: "4. Closed Enum (ItemRepo)".to_string(),
            iterations: DISPATCH_ITERS,
            total_ms: elapsed.as_secs_f64() * 1000.0,
            ns_per_op: elapsed.as_nanos() as f64 / DISPATCH_ITERS as f64,
            alloc_calls: stats.calls,
            alloc_bytes: stats.bytes,
        }
    })
}

fn main() {
    let (store, ids) = FastStore::with_sample_data(1_000);
    let sync_repo = SyncRepo(store.clone());
    let async_trait_repo = AsyncTraitBoxRepo(store.clone());
    let manual_repo = ManualRpititStructRepo(store.clone());
    let closed_repo = ClosedRepo::InMemory(store);

    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("current_thread runtime must build");

    let trait_patterns = vec![
        bench_sync_dispatch(&sync_repo, &ids),
        bench_async_trait_dispatch(&rt, &async_trait_repo, &ids),
        bench_manual_rpitit_dispatch(&rt, &manual_repo, &ids),
        bench_closed_enum_dispatch(&rt, &closed_repo, &ids),
    ];

    let io_comparison = vec![
        run_io_bound_sync_pool(4, 200, 5),
        run_io_bound_tokio(4, 200, 5),
    ];

    let cpu_starvation = vec![
        run_cpu_blocking_on_async(4, 8, 25),
        run_cpu_offloaded_spawn_blocking(4, 8, 25),
    ];

    println!("==================================================================");
    println!(" Phase 1 Benchmark: Async/Sync & Next-Gen Trait Solver (#164209)");
    println!("==================================================================");
    println!("\n[1] Repository Dispatch Patterns ({DISPATCH_ITERS} calls)");
    println!(
        "{:<28} | {:>9} | {:>11} | {:>12}",
        "Pattern", "ns / op", "Alloc Calls", "Alloc Bytes"
    );
    println!("{:-<28}-+-{:-<9}-+-{:-<11}-+-{:-<12}", "", "", "", "");
    for row in &trait_patterns {
        println!(
            "{:<28} | {:>9.2} | {:>11} | {:>12}",
            row.pattern, row.ns_per_op, row.alloc_calls, row.alloc_bytes
        );
    }

    println!("\n[2] I/O-Bound Concurrency (4 workers, 200 tasks x 5ms sleep)");
    for row in &io_comparison {
        println!(
            "  - {:<22}: {:>8.2} ms ({:>9.1} req/s)",
            row.runtime, row.total_ms, row.throughput_rps
        );
    }

    println!("\n[3] CPU-Bound Runtime Starvation (4 workers, 8 x 25ms CPU tasks, 2ms probes)");
    for row in &cpu_starvation {
        println!(
            "  - {:<22}: p50={:>6.2}ms  p95={:>6.2}ms  p99={:>6.2}ms  max={:>6.2}ms",
            row.mode, row.p50_ms, row.p95_ms, row.p99_ms, row.max_ms
        );
    }

    let report = Lab1Report {
        trait_patterns,
        io_comparison,
        cpu_starvation,
    };
    let out_dir = Path::new("target");
    fs::create_dir_all(out_dir).expect("target directory should exist");
    let out_path = out_dir.join("lab1-results.json");
    let json = serde_json::to_string_pretty(&report).expect("report serializes to JSON");
    fs::write(&out_path, json).expect("writes target/lab1-results.json");
    println!("\nSaved metrics JSON -> {}", out_path.display());
}
