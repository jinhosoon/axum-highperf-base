use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::HashMap;
use std::future::Future;
use std::hint::black_box;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rust_api::domain::model::CreateItem;
use serde::Serialize;
use uuid::Uuid;

/// Snapshot of recorded heap allocations.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct AllocStats {
    pub calls: usize,
    pub bytes: usize,
}

/// Global allocator wrapper counting allocation calls and requested bytes.
pub struct CountingAlloc {
    alloc_calls: AtomicUsize,
    alloc_bytes: AtomicUsize,
}

impl Default for CountingAlloc {
    fn default() -> Self {
        Self::new()
    }
}

impl CountingAlloc {
    pub const fn new() -> Self {
        Self {
            alloc_calls: AtomicUsize::new(0),
            alloc_bytes: AtomicUsize::new(0),
        }
    }

    /// Resets allocation counters to zero before a benchmark section.
    pub fn reset(&self) {
        self.alloc_calls.store(0, Ordering::SeqCst);
        self.alloc_bytes.store(0, Ordering::SeqCst);
    }

    /// Reads the current allocation call and byte counts.
    pub fn snapshot(&self) -> AllocStats {
        AllocStats {
            calls: self.alloc_calls.load(Ordering::SeqCst),
            bytes: self.alloc_bytes.load(Ordering::SeqCst),
        }
    }
}

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        self.alloc_calls.fetch_add(1, Ordering::Relaxed);
        self.alloc_bytes.fetch_add(layout.size(), Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        self.alloc_calls.fetch_add(1, Ordering::Relaxed);
        self.alloc_bytes.fetch_add(layout.size(), Ordering::Relaxed);
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        self.alloc_calls.fetch_add(1, Ordering::Relaxed);
        self.alloc_bytes.fetch_add(new_size, Ordering::Relaxed);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

/// Shared lightweight in-memory dataset backing all four trait dispatch patterns.
#[derive(Debug, Clone)]
pub struct FastStore {
    items: HashMap<Uuid, String>,
}

impl FastStore {
    /// Generates deterministic sample payloads reusing `rust-api`'s `CreateItem`.
    pub fn with_sample_data(count: usize) -> (Self, Vec<Uuid>) {
        let mut items = HashMap::with_capacity(count);
        let mut ids = Vec::with_capacity(count);
        for i in 0..count {
            let input = CreateItem {
                title: format!("Paper #{i}"),
                content: format!("Solver benchmark payload index {i} length calibration"),
            };
            let id = Uuid::new_v4();
            items.insert(id, format!("{}: {}", input.title, input.content));
            ids.push(id);
        }
        (Self { items }, ids)
    }

    /// Returns stored payload byte length without allocating on the heap.
    #[inline]
    pub fn get_len_sync(&self, id: Uuid) -> Option<usize> {
        self.items.get(&id).map(String::len)
    }
}

/// Pattern 1: Pure synchronous trait.
pub trait SyncRepoTrait: Send + Sync {
    fn get_len(&self, id: Uuid) -> Option<usize>;
}

/// Wrapper implementing `SyncRepoTrait`.
#[derive(Debug, Clone)]
pub struct SyncRepo(pub FastStore);

impl SyncRepoTrait for SyncRepo {
    #[inline]
    fn get_len(&self, id: Uuid) -> Option<usize> {
        self.0.get_len_sync(id)
    }
}

/// Pattern 2: Dynamic async trait via `#[async_trait]` (`Pin<Box<dyn Future>>` per call).
#[async_trait::async_trait]
pub trait AsyncTraitRepo: Send + Sync {
    async fn get_len(&self, id: Uuid) -> Option<usize>;
}

/// Wrapper implementing `AsyncTraitRepo`.
#[derive(Debug, Clone)]
pub struct AsyncTraitBoxRepo(pub FastStore);

#[async_trait::async_trait]
impl AsyncTraitRepo for AsyncTraitBoxRepo {
    async fn get_len(&self, id: Uuid) -> Option<usize> {
        self.0.get_len_sync(id)
    }
}

/// Pattern 3: Manual RPITIT with explicit `+ Send` bound.
///
/// Mirrors `rust_api::domain::port::ItemRepository`: before `-Znext-solver` and RTN,
/// trait signatures must explicitly spell out `impl Future<...> + Send` for `tokio::spawn`.
pub trait ManualRpititRepo: Send + Sync {
    fn get_len(&self, id: Uuid) -> impl Future<Output = Option<usize>> + Send + '_;
}

/// Wrapper implementing `ManualRpititRepo`.
#[derive(Debug, Clone)]
pub struct ManualRpititStructRepo(pub FastStore);

impl ManualRpititRepo for ManualRpititStructRepo {
    async fn get_len(&self, id: Uuid) -> Option<usize> {
        self.0.get_len_sync(id)
    }
}

/// Proves `tokio::spawn` requires the explicit `+ Send` bound on generic trait futures.
pub fn spawn_generic_rpitit<R>(repo: Arc<R>, id: Uuid) -> tokio::task::JoinHandle<Option<usize>>
where
    R: ManualRpititRepo + Send + Sync + 'static,
{
    tokio::spawn(async move { repo.get_len(id).await })
}

/// Pattern 4: Closed enum static dispatch (same architecture as `rust_api::ItemRepo`).
#[derive(Debug, Clone)]
pub enum ClosedRepo {
    InMemory(FastStore),
}

impl ClosedRepo {
    /// Dispatches statically across closed backend variants with zero heap boxing.
    pub async fn get_len(&self, id: Uuid) -> Option<usize> {
        match self {
            Self::InMemory(store) => store.get_len_sync(id),
        }
    }
}

/// Measured dispatch cost and heap allocation metrics for one trait pattern.
#[derive(Debug, Clone, Serialize)]
pub struct TraitBenchResult {
    pub pattern: String,
    pub iterations: usize,
    pub total_ms: f64,
    pub ns_per_op: f64,
    pub alloc_calls: usize,
    pub alloc_bytes: usize,
}

/// Measured throughput and elapsed wall time for an I/O-bound concurrency test.
#[derive(Debug, Clone, Serialize)]
pub struct IoBenchResult {
    pub runtime: String,
    pub workers: usize,
    pub tasks: usize,
    pub delay_ms: u64,
    pub total_ms: f64,
    pub throughput_rps: f64,
}

/// Measured wakeup latency percentiles for probe tasks during CPU load.
#[derive(Debug, Clone, Serialize)]
pub struct CpuStarvationResult {
    pub mode: String,
    pub workers: usize,
    pub cpu_tasks: usize,
    pub cpu_ms_per_task: u64,
    pub target_probe_ms: f64,
    pub probe_count: usize,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub p99_ms: f64,
    pub max_ms: f64,
}

/// Complete JSON output schema written by the Phase 1 benchmark binary.
#[derive(Debug, Clone, Serialize)]
pub struct Lab1Report {
    pub trait_patterns: Vec<TraitBenchResult>,
    pub io_comparison: Vec<IoBenchResult>,
    pub cpu_starvation: Vec<CpuStarvationResult>,
}

/// Computes nearest-rank percentile on a pre-sorted slice.
pub fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

/// Runs an I/O-bound sleep workload using a fixed pool of blocking OS threads.
pub fn run_io_bound_sync_pool(workers: usize, tasks: usize, delay_ms: u64) -> IoBenchResult {
    let next_task = AtomicUsize::new(0);
    let delay = Duration::from_millis(delay_ms);
    let start = Instant::now();

    std::thread::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(|| {
                while next_task.fetch_add(1, Ordering::Relaxed) < tasks {
                    std::thread::sleep(delay);
                }
            });
        }
    });

    let total_ms = start.elapsed().as_secs_f64() * 1000.0;
    let throughput_rps = tasks as f64 / (total_ms / 1000.0).max(1e-9);
    IoBenchResult {
        runtime: "Sync OS ThreadPool".to_string(),
        workers,
        tasks,
        delay_ms,
        total_ms,
        throughput_rps,
    }
}

/// Runs the identical I/O-bound sleep workload concurrently on a Tokio runtime.
pub fn run_io_bound_tokio(workers: usize, tasks: usize, delay_ms: u64) -> IoBenchResult {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .enable_time()
        .build()
        .expect("tokio multi-thread runtime must build");

    let delay = Duration::from_millis(delay_ms);
    let start = Instant::now();

    rt.block_on(async {
        let mut handles = Vec::with_capacity(tasks);
        for _ in 0..tasks {
            handles.push(tokio::spawn(async move {
                tokio::time::sleep(delay).await;
            }));
        }
        for h in handles {
            let _ = h.await;
        }
    });

    let total_ms = start.elapsed().as_secs_f64() * 1000.0;
    let throughput_rps = tasks as f64 / (total_ms / 1000.0).max(1e-9);
    IoBenchResult {
        runtime: "Tokio Async Runtime".to_string(),
        workers,
        tasks,
        delay_ms,
        total_ms,
        throughput_rps,
    }
}

/// Deterministic CPU-bound xorshift/FNV mixing loop lasting `target_ms` without yielding.
pub fn burn_cpu_ms(seed: u64, target_ms: u64) -> u64 {
    let start = Instant::now();
    let target = Duration::from_millis(target_ms);
    let mut state = seed ^ 0x9e37_79b9_7f4a_7c15;

    while start.elapsed() < target {
        for _ in 0..10_000 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state = state.wrapping_mul(0x1000_0000_01b3);
        }
    }
    black_box(state)
}

fn run_cpu_starvation_experiment(
    mode: &str,
    offload_blocking: bool,
    workers: usize,
    cpu_tasks: usize,
    cpu_ms_per_task: u64,
) -> CpuStarvationResult {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .enable_time()
        .build()
        .expect("tokio runtime must build");

    let probe_batches = 15usize;
    let probes_per_batch = 4usize;
    let batch_interval = Duration::from_millis(3);
    let probe_sleep = Duration::from_millis(2);
    let handle = rt.handle();

    let mut cpu_handles = Vec::with_capacity(cpu_tasks);
    for i in 0..cpu_tasks {
        let seed = (i as u64) + 1;
        if offload_blocking {
            cpu_handles.push(handle.spawn_blocking(move || burn_cpu_ms(seed, cpu_ms_per_task)));
        } else {
            cpu_handles.push(handle.spawn(async move { burn_cpu_ms(seed, cpu_ms_per_task) }));
        }
    }

    let mut probe_handles = Vec::with_capacity(probe_batches * probes_per_batch);
    for _ in 0..probe_batches {
        std::thread::sleep(batch_interval);
        for _ in 0..probes_per_batch {
            probe_handles.push(handle.spawn(async move {
                let queued_at = Instant::now();
                tokio::time::sleep(probe_sleep).await;
                queued_at.elapsed().as_secs_f64() * 1000.0
            }));
        }
    }

    let mut probe_latencies_ms = rt.block_on(async {
        for h in cpu_handles {
            let _ = h.await;
        }
        let mut latencies = Vec::with_capacity(probe_handles.len());
        for h in probe_handles {
            if let Ok(ms) = h.await {
                latencies.push(ms);
            }
        }
        latencies
    });

    probe_latencies_ms.sort_by(f64::total_cmp);
    CpuStarvationResult {
        mode: mode.to_string(),
        workers,
        cpu_tasks,
        cpu_ms_per_task,
        target_probe_ms: probe_sleep.as_secs_f64() * 1000.0,
        probe_count: probe_latencies_ms.len(),
        p50_ms: percentile(&probe_latencies_ms, 0.50),
        p95_ms: percentile(&probe_latencies_ms, 0.95),
        p99_ms: percentile(&probe_latencies_ms, 0.99),
        max_ms: probe_latencies_ms.last().copied().unwrap_or(0.0),
    }
}

/// Measures event-loop probe latency when CPU loops block Tokio async worker threads directly.
pub fn run_cpu_blocking_on_async(
    workers: usize,
    cpu_tasks: usize,
    cpu_ms_per_task: u64,
) -> CpuStarvationResult {
    run_cpu_starvation_experiment(
        "Direct Async Blocking",
        false,
        workers,
        cpu_tasks,
        cpu_ms_per_task,
    )
}

/// Measures event-loop probe latency when CPU loops are offloaded via `tokio::task::spawn_blocking`.
pub fn run_cpu_offloaded_spawn_blocking(
    workers: usize,
    cpu_tasks: usize,
    cpu_ms_per_task: u64,
) -> CpuStarvationResult {
    run_cpu_starvation_experiment(
        "spawn_blocking Offload",
        true,
        workers,
        cpu_tasks,
        cpu_ms_per_task,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn all_four_repo_patterns_match() {
        let (store, ids) = FastStore::with_sample_data(32);
        let existing_id = ids[5];
        let missing_id = Uuid::new_v4();
        let expected_len = store.get_len_sync(existing_id);
        assert!(expected_len.is_some());

        let sync_repo = SyncRepo(store.clone());
        let box_repo = AsyncTraitBoxRepo(store.clone());
        let rpitit_repo = ManualRpititStructRepo(store.clone());
        let enum_repo = ClosedRepo::InMemory(store);

        assert_eq!(sync_repo.get_len(existing_id), expected_len);
        assert_eq!(sync_repo.get_len(missing_id), None);

        assert_eq!(box_repo.get_len(existing_id).await, expected_len);
        assert_eq!(box_repo.get_len(missing_id).await, None);

        assert_eq!(rpitit_repo.get_len(existing_id).await, expected_len);
        assert_eq!(rpitit_repo.get_len(missing_id).await, None);

        assert_eq!(enum_repo.get_len(existing_id).await, expected_len);
        assert_eq!(enum_repo.get_len(missing_id).await, None);
    }

    #[tokio::test]
    async fn generic_rpitit_with_send_spawns_on_tokio() {
        let (store, ids) = FastStore::with_sample_data(8);
        let expected = store.get_len_sync(ids[0]);
        let repo = Arc::new(ManualRpititStructRepo(store));

        let joined = spawn_generic_rpitit(repo, ids[0]).await.expect("task joins");
        assert_eq!(joined, expected);
    }

    #[test]
    fn tokio_outperforms_sync_pool_on_io_bound_work() {
        let sync_res = run_io_bound_sync_pool(4, 40, 10);
        let tokio_res = run_io_bound_tokio(4, 40, 10);

        assert!(
            tokio_res.total_ms < sync_res.total_ms * 0.5,
            "expected tokio ({:.2}ms) to beat sync pool ({:.2}ms) by >2x",
            tokio_res.total_ms,
            sync_res.total_ms
        );
    }

    #[test]
    fn spawn_blocking_prevents_probe_p99_starvation() {
        let blocked = run_cpu_blocking_on_async(4, 16, 30);
        let offloaded = run_cpu_offloaded_spawn_blocking(4, 16, 30);

        assert!(
            offloaded.p99_ms < blocked.p99_ms,
            "expected spawn_blocking p99 ({:.2}ms) < direct async blocking p99 ({:.2}ms)",
            offloaded.p99_ms,
            blocked.p99_ms
        );
    }
}
