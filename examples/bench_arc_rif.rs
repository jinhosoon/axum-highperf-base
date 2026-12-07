use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::HashMap;
use std::fs;
use std::hint::black_box;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rust_api::domain::model::{CreateItem, Item};
use rust_api::domain::port::ItemRepository;
use rust_api::{InMemoryItemRepository, LoadTracker};
use serde::Serialize;
use tokio::sync::Barrier;
use uuid::Uuid;

struct CountingAlloc {
    calls: AtomicUsize,
    bytes: AtomicUsize,
}

impl CountingAlloc {
    const fn new() -> Self {
        Self {
            calls: AtomicUsize::new(0),
            bytes: AtomicUsize::new(0),
        }
    }

    fn reset(&self) {
        self.calls.store(0, Ordering::SeqCst);
        self.bytes.store(0, Ordering::SeqCst);
    }

    fn snapshot(&self) -> (usize, usize) {
        (
            self.calls.load(Ordering::SeqCst),
            self.bytes.load(Ordering::SeqCst),
        )
    }
}

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.bytes.fetch_add(layout.size(), Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.bytes.fetch_add(layout.size(), Ordering::Relaxed);
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.bytes.fetch_add(new_size, Ordering::Relaxed);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc::new();

const ITEM_COUNT: usize = 1_000;
const READ_ITERS: usize = 100_000;
const WARMUP_ITERS: usize = 2_000;
const BURST_TOTAL: usize = 64;
const BURST_MAX_RIF: usize = 16;

#[derive(Debug, Serialize)]
struct ReadHeapBench {
    strategy: String,
    reads: usize,
    total_ms: f64,
    ns_per_op: f64,
    alloc_calls: usize,
    alloc_bytes: usize,
}

#[derive(Debug, Serialize)]
struct BurstControlBench {
    total_requests: usize,
    max_rif: usize,
    handler_delay_ms: u64,
    admitted: usize,
    shed_503: usize,
    peak_rif: usize,
    final_rif: usize,
    admitted_avg_ms: f64,
    shed_avg_ms: f64,
    ema_latency_us: u64,
}

#[derive(Debug, Serialize)]
struct Lab2Report {
    heap_reads: Vec<ReadHeapBench>,
    burst_control: BurstControlBench,
}

fn make_paper_input(i: usize) -> CreateItem {
    CreateItem {
        title: format!("Autonomous Science Benchmark Paper #{i:04}"),
        content: format!(
            "Evaluating atomic reference counting and lock-free RIF backpressure for item {i:04} \
             across zero-copy read paths and bounded-queue HTTP middleware stacks in Rust Axum."
        ),
    }
}

fn run_heap_read_comparison() -> Vec<ReadHeapBench> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("current_thread runtime must build");

    let repo = InMemoryItemRepository::new();
    let mut legacy_map: HashMap<Uuid, Item> = HashMap::with_capacity(ITEM_COUNT);
    let mut ids = Vec::with_capacity(ITEM_COUNT);

    rt.block_on(async {
        for i in 0..ITEM_COUNT {
            let arc_item = repo
                .create(make_paper_input(i))
                .await
                .expect("item creation succeeds");
            ids.push(arc_item.id);
            legacy_map.insert(arc_item.id, (*arc_item).clone());
        }
    });

    // 1. Legacy HashMap<Uuid, Item> (deep clones ItemTitle + ItemContent strings on every read)
    for i in 0..WARMUP_ITERS {
        let id = ids[i % ids.len()];
        black_box(black_box(&legacy_map).get(&id).cloned());
    }
    ALLOC.reset();
    let legacy_start = Instant::now();
    for i in 0..READ_ITERS {
        let id = ids[i % ids.len()];
        black_box(black_box(&legacy_map).get(&id).cloned());
    }
    let legacy_elapsed = legacy_start.elapsed();
    let (legacy_calls, legacy_bytes) = ALLOC.snapshot();

    // 2. Phase 2 InMemoryItemRepository (HashMap<Uuid, Arc<Item>> -> atomic refcount bump only)
    let (arc_elapsed, arc_calls, arc_bytes) = rt.block_on(async {
        for i in 0..WARMUP_ITERS {
            let id = ids[i % ids.len()];
            black_box(black_box(&repo).find_by_id(id).await.ok().flatten());
        }
        ALLOC.reset();
        let start = Instant::now();
        for i in 0..READ_ITERS {
            let id = ids[i % ids.len()];
            black_box(black_box(&repo).find_by_id(id).await.ok().flatten());
        }
        let elapsed = start.elapsed();
        let (calls, bytes) = ALLOC.snapshot();
        (elapsed, calls, bytes)
    });

    vec![
        ReadHeapBench {
            strategy: "Legacy Item::clone()".to_string(),
            reads: READ_ITERS,
            total_ms: legacy_elapsed.as_secs_f64() * 1000.0,
            ns_per_op: legacy_elapsed.as_nanos() as f64 / READ_ITERS as f64,
            alloc_calls: legacy_calls,
            alloc_bytes: legacy_bytes,
        },
        ReadHeapBench {
            strategy: "Phase 2 Arc<Item> RefCount".to_string(),
            reads: READ_ITERS,
            total_ms: arc_elapsed.as_secs_f64() * 1000.0,
            ns_per_op: arc_elapsed.as_nanos() as f64 / READ_ITERS as f64,
            alloc_calls: arc_calls,
            alloc_bytes: arc_bytes,
        },
    ]
}

fn run_burst_admission_control() -> BurstControlBench {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_time()
        .build()
        .expect("multi_thread runtime must build");

    let handler_delay_ms = 20u64;
    let tracker = LoadTracker::new(BURST_MAX_RIF);
    let barrier = Arc::new(Barrier::new(BURST_TOTAL));
    let peak_rif = Arc::new(AtomicUsize::new(0));

    let outcomes = rt.block_on(async {
        let mut handles = Vec::with_capacity(BURST_TOTAL);
        for _ in 0..BURST_TOTAL {
            let tr = tracker.clone();
            let b = Arc::clone(&barrier);
            let peak = Arc::clone(&peak_rif);
            handles.push(tokio::spawn(async move {
                b.wait().await;
                let t0 = Instant::now();
                let Some(_guard) = tr.try_acquire() else {
                    return (false, t0.elapsed().as_secs_f64() * 1000.0);
                };
                let cur_rif = tr.snapshot().rif;
                peak.fetch_max(cur_rif, Ordering::Relaxed);
                tokio::time::sleep(Duration::from_millis(handler_delay_ms)).await;
                (true, t0.elapsed().as_secs_f64() * 1000.0)
            }));
        }

        let mut list = Vec::with_capacity(BURST_TOTAL);
        for h in handles {
            list.push(h.await.expect("burst task joins"));
        }
        list
    });

    let mut admitted_lats = Vec::new();
    let mut shed_lats = Vec::new();
    for (admitted, ms) in outcomes {
        if admitted {
            admitted_lats.push(ms);
        } else {
            shed_lats.push(ms);
        }
    }

    let avg = |xs: &[f64]| -> f64 {
        if xs.is_empty() {
            0.0
        } else {
            xs.iter().sum::<f64>() / xs.len() as f64
        }
    };

    let snap = tracker.snapshot();
    BurstControlBench {
        total_requests: BURST_TOTAL,
        max_rif: BURST_MAX_RIF,
        handler_delay_ms,
        admitted: admitted_lats.len(),
        shed_503: shed_lats.len(),
        peak_rif: peak_rif.load(Ordering::Relaxed),
        final_rif: snap.rif,
        admitted_avg_ms: avg(&admitted_lats),
        shed_avg_ms: avg(&shed_lats),
        ema_latency_us: snap.latency_ema_us,
    }
}

fn main() {
    let heap_reads = run_heap_read_comparison();
    let burst_control = run_burst_admission_control();

    println!("==================================================================");
    println!(" Phase 2 Benchmark: Arc<Item> Reference Counting & RIF Admission");
    println!("==================================================================");
    println!("\n[1] 100,000 Reads Heap Allocation Comparison (~220B payloads)");
    println!(
        "{:<28} | {:>9} | {:>11} | {:>12}",
        "Strategy", "ns / op", "Alloc Calls", "Alloc Bytes"
    );
    println!("{:-<28}-+-{:-<9}-+-{:-<11}-+-{:-<12}", "", "", "", "");
    for row in &heap_reads {
        println!(
            "{:<28} | {:>9.2} | {:>11} | {:>12}",
            row.strategy, row.ns_per_op, row.alloc_calls, row.alloc_bytes
        );
    }

    println!(
        "\n[2] Burst Admission Control ({} concurrent requests, max_rif = {}, delay = {}ms)",
        burst_control.total_requests, burst_control.max_rif, burst_control.handler_delay_ms
    );
    println!(
        "  - Admitted (200) : {} reqs | avg latency = {:.2} ms",
        burst_control.admitted, burst_control.admitted_avg_ms
    );
    println!(
        "  - Shed (503)     : {} reqs | avg fail-fast = {:.4} ms",
        burst_control.shed_503, burst_control.shed_avg_ms
    );
    println!(
        "  - RIF telemetry  : peak_rif={} (cap {}) | final_rif={} | latency_ema_us={}",
        burst_control.peak_rif,
        burst_control.max_rif,
        burst_control.final_rif,
        burst_control.ema_latency_us
    );

    let report = Lab2Report {
        heap_reads,
        burst_control,
    };
    let out_dir = Path::new("target");
    fs::create_dir_all(out_dir).expect("target dir exists");
    let out_path = out_dir.join("lab2-results.json");
    let json = serde_json::to_string_pretty(&report).expect("serializes report");
    fs::write(&out_path, json).expect("writes target/lab2-results.json");
    println!("\nSaved metrics JSON -> {}", out_path.display());
}
