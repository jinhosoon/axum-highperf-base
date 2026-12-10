use std::error::Error;
use std::fs;
use std::hint::black_box;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle as ThreadJoinHandle;
use std::time::{Duration, Instant};

use axum::{body::Body, extract::State, routing::get, Json, Router};
use http_body_util::BodyExt;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use rust_api::config::AppConfig;
use rust_api::http::handler::{
    create_item, delete_item, get_item, health_check, list_items, search_items, update_item,
};
use rust_api::http::probe::{probe_handler, rif_load_shedding, LoadTracker};
use rust_api::ItemRepo;
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::sleep;

/// Pins the calling OS thread to a specific Linux logical CPU core via `sched_setaffinity`.
#[cfg(target_os = "linux")]
pub fn pin_current_thread_to_core(core_id: usize) -> bool {
    let available = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    let target = core_id % available;
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_ZERO(&mut set);
        libc::CPU_SET(target, &mut set);
        libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set) == 0
    }
}

#[cfg(not(target_os = "linux"))]
pub fn pin_current_thread_to_core(_core_id: usize) -> bool {
    false
}

/// Real per-core CPU reading read from Linux `/proc/stat` for the delayed-CPU baseline.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CpuSnapshot {
    pub core_id: usize,
    pub cpu_pct: f64,
}

#[derive(Debug)]
struct ProcStatCpuReader {
    core_id: usize,
    prev: Mutex<(u64, u64)>,
}

impl ProcStatCpuReader {
    fn new(core_id: usize) -> Self {
        let initial = Self::read_raw(core_id).unwrap_or((0, 0));
        Self {
            core_id,
            prev: Mutex::new(initial),
        }
    }

    fn read_raw(core_id: usize) -> Option<(u64, u64)> {
        let stat = fs::read_to_string("/proc/stat").ok()?;
        let prefix = format!("cpu{core_id} ");
        let line = stat.lines().find(|l| l.starts_with(&prefix))?;
        let mut vals = line
            .split_whitespace()
            .skip(1)
            .filter_map(|s| s.parse::<u64>().ok());

        let user = vals.next()?;
        let nice = vals.next()?;
        let system = vals.next()?;
        let idle = vals.next()?;
        let iowait = vals.next().unwrap_or(0);
        let irq = vals.next().unwrap_or(0);
        let softirq = vals.next().unwrap_or(0);
        let steal = vals.next().unwrap_or(0);

        let idle_all = idle.saturating_add(iowait);
        let total = user
            .saturating_add(nice)
            .saturating_add(system)
            .saturating_add(idle_all)
            .saturating_add(irq)
            .saturating_add(softirq)
            .saturating_add(steal);
        Some((idle_all, total))
    }

    fn sample_cpu_pct(&self) -> f64 {
        let Some((idle, total)) = Self::read_raw(self.core_id) else {
            return 0.0;
        };
        let mut prev = self.prev.lock().expect("proc stat lock");
        let delta_total = total.saturating_sub(prev.1);
        let delta_idle = idle.saturating_sub(prev.0);
        *prev = (idle, total);

        if delta_total == 0 {
            0.0
        } else {
            let busy = delta_total.saturating_sub(delta_idle);
            ((busy as f64 / delta_total as f64) * 100.0).clamp(0.0, 100.0)
        }
    }
}

type BurnerGroup = (Arc<AtomicBool>, Vec<ThreadJoinHandle<()>>);

/// Manages real OS CPU-burning Antagonist threads pinned onto a target backend core.
#[derive(Debug, Default)]
pub struct AntagonistCluster {
    active: Mutex<Option<BurnerGroup>>,
}

impl AntagonistCluster {
    pub fn new() -> Self {
        Self::default()
    }

    /// Stops any active burner threads and optionally starts `burner_threads` on `core_id`.
    pub fn set_noisy_core(&self, core_id: Option<usize>, burner_threads: usize) {
        let old = self.active.lock().expect("antagonist lock").take();
        if let Some((stop, handles)) = old {
            stop.store(true, Ordering::Release);
            for h in handles {
                let _ = h.join();
            }
        }

        if let Some(target_core) = core_id {
            let stop = Arc::new(AtomicBool::new(false));
            let mut handles = Vec::with_capacity(burner_threads);
            for t in 0..burner_threads {
                let stop_flag = Arc::clone(&stop);
                handles.push(std::thread::spawn(move || {
                    pin_current_thread_to_core(target_core);
                    let mut state = (t as u64).wrapping_add(0x9e37_79b9_7f4a_7c15);
                    while !stop_flag.load(Ordering::Relaxed) {
                        for _ in 0..4_096 {
                            state ^= state << 13;
                            state ^= state >> 7;
                            state ^= state << 17;
                            state = state.wrapping_mul(0x1000_0000_01b3);
                        }
                        black_box(state);
                    }
                }));
            }
            *self.active.lock().expect("antagonist lock") = Some((stop, handles));
        }
    }
}

impl Drop for AntagonistCluster {
    fn drop(&mut self) {
        self.set_noisy_core(None, 0);
    }
}

/// Handle to one live local `rust-api` backend server pinned to a dedicated physical CPU core.
#[derive(Debug)]
pub struct BackendHandle {
    pub index: usize,
    pub core_id: usize,
    pub addr: SocketAddr,
    pub tracker: LoadTracker,
    shutdown_tx: Mutex<Option<oneshot::Sender<()>>>,
    thread_handle: Mutex<Option<ThreadJoinHandle<()>>>,
}

impl BackendHandle {
    pub fn probe_url(&self) -> String {
        format!("http://{}/internal/probe", self.addr)
    }

    pub fn cpu_url(&self) -> String {
        format!("http://{}/internal/cpu", self.addr)
    }

    pub fn search_url(&self, query: &str, limit: usize) -> String {
        format!(
            "http://{}/api/items/search?q={}&limit={}",
            self.addr, query, limit
        )
    }

    pub fn shutdown(&self) {
        if let Some(tx) = self.shutdown_tx.lock().expect("shutdown lock").take() {
            let _ = tx.send(());
        }
        if let Some(th) = self.thread_handle.lock().expect("thread lock").take() {
            let _ = th.join();
        }
    }
}

impl Drop for BackendHandle {
    fn drop(&mut self) {
        self.shutdown();
    }
}

async fn real_cpu_handler(State(reader): State<Arc<ProcStatCpuReader>>) -> Json<CpuSnapshot> {
    Json(CpuSnapshot {
        core_id: reader.core_id,
        cpu_pct: reader.sample_cpu_pct(),
    })
}

/// Spawns a live core-pinned `rust-api` backend node with zero synthetic request delays.
pub async fn spawn_backend_node(
    index: usize,
    core_id: usize,
    repo: impl Into<ItemRepo>,
    max_concurrency: usize,
) -> Result<BackendHandle, Box<dyn Error + Send + Sync>> {
    let tracker = LoadTracker::new(max_concurrency);
    let repo: ItemRepo = repo.into();
    let tracker_srv = tracker.clone();
    let cpu_reader = Arc::new(ProcStatCpuReader::new(core_id));

    let (addr_tx, addr_rx) = oneshot::channel();
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

    let thread_handle = std::thread::Builder::new()
        .name(format!("backend-node-{index}-core-{core_id}"))
        .spawn(move || {
            pin_current_thread_to_core(core_id);
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("single-thread node runtime builds");

            rt.block_on(async move {
                let api_routes = Router::new()
                    .route("/api/items", get(list_items).post(create_item))
                    .route("/api/items/search", get(search_items))
                    .route(
                        "/api/items/{id}",
                        get(get_item).put(update_item).delete(delete_item),
                    )
                    .route_layer(axum::middleware::from_fn_with_state(
                        tracker_srv.clone(),
                        rif_load_shedding,
                    ));

                let internal_routes = Router::new()
                    .route(
                        "/internal/probe",
                        get(probe_handler).with_state(tracker_srv),
                    )
                    .route(
                        "/internal/cpu",
                        get(real_cpu_handler).with_state(cpu_reader),
                    );

                let app = Router::new()
                    .route("/health", get(health_check))
                    .merge(api_routes)
                    .with_state(repo)
                    .merge(internal_routes);

                let listener = TcpListener::bind("127.0.0.1:0")
                    .await
                    .expect("backend TcpListener binds");
                let bound_addr = listener.local_addr().expect("local_addr available");
                let _ = addr_tx.send(bound_addr);

                let _ = axum::serve(listener, app)
                    .with_graceful_shutdown(async {
                        let _ = shutdown_rx.await;
                    })
                    .await;
            });
        })?;

    let addr = addr_rx.await?;
    Ok(BackendHandle {
        index,
        core_id,
        addr,
        tracker,
        shutdown_tx: Mutex::new(Some(shutdown_tx)),
        thread_handle: Mutex::new(Some(thread_handle)),
    })
}

/// Cached probe response held in the Prequal probe pool.
#[derive(Debug, Clone)]
pub struct ProbeEntry {
    pub backend_idx: usize,
    pub rif: usize,
    pub latency_us: u64,
    pub fetched_at: Instant,
    pub uses: usize,
}

/// Bounded asynchronous probe cache implementing Google NSDI 2024 Prequal's HCL selection.
#[derive(Debug)]
pub struct ProbePool {
    entries: Vec<ProbeEntry>,
    capacity: usize,
    max_reuse: usize,
    max_age: Duration,
}

impl ProbePool {
    pub fn new(capacity: usize, max_reuse: usize, max_age: Duration) -> Self {
        Self {
            entries: Vec::with_capacity(capacity),
            capacity: capacity.max(1),
            max_reuse: max_reuse.max(1),
            max_age,
        }
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    fn prune(&mut self) {
        let max_reuse = self.max_reuse;
        let max_age = self.max_age;
        self.entries
            .retain(|e| e.uses < max_reuse && e.fetched_at.elapsed() <= max_age);
    }

    /// Inserts or refreshes a backend probe sample, evicting the oldest entry if full.
    pub fn insert(&mut self, entry: ProbeEntry) {
        self.prune();
        self.entries.retain(|e| e.backend_idx != entry.backend_idx);
        if self.entries.len() >= self.capacity {
            if let Some((oldest_idx, _)) = self
                .entries
                .iter()
                .enumerate()
                .min_by_key(|(_, e)| e.fetched_at)
            {
                self.entries.swap_remove(oldest_idx);
            }
        }
        self.entries.push(entry);
    }

    /// Piggybacks an observed response latency and RIF directly into the cached probe entry.
    pub fn update_latency(&mut self, backend_idx: usize, latency_us: u64, rif: usize) {
        self.prune();
        if let Some(entry) = self
            .entries
            .iter_mut()
            .find(|e| e.backend_idx == backend_idx)
        {
            entry.latency_us = if entry.latency_us == 0 {
                latency_us
            } else {
                (entry.latency_us.saturating_mul(3).saturating_add(latency_us)) / 4
            };
            entry.rif = rif;
            entry.fetched_at = Instant::now();
            entry.uses = 0;
        } else {
            self.insert(ProbeEntry {
                backend_idx,
                rif,
                latency_us,
                fetched_at: Instant::now(),
                uses: 0,
            });
        }
    }

    /// Hot-Cold Lexicographic (HCL) rule:
    /// - Classify top `(1 - hot_quantile)` highest-RIF candidates as Hot; others as Cold.
    /// - Incorporate active `inflight_age_us` so stalled backends are caught before completion.
    /// - If Cold candidates exist, pick the Cold candidate with lowest effective latency.
    /// - Otherwise (all Hot), pick the candidate with lowest effective `rif` (tie-break latency).
    pub fn select_hcl(
        &mut self,
        hot_quantile: f64,
        local_rif: &[AtomicUsize],
        inflight_age_us: &[u64],
    ) -> Option<usize> {
        self.prune();
        if self.entries.is_empty() {
            return None;
        }

        let eff_rif = |e: &ProbeEntry| -> usize {
            let local = local_rif
                .get(e.backend_idx)
                .map(|c| c.load(Ordering::Relaxed))
                .unwrap_or(0);
            e.rif.max(local)
        };
        let eff_lat = |e: &ProbeEntry| -> u64 {
            let active_age = inflight_age_us.get(e.backend_idx).copied().unwrap_or(0);
            e.latency_us.max(active_age)
        };

        let mut sorted_rifs: Vec<usize> = self.entries.iter().map(eff_rif).collect();
        sorted_rifs.sort_unstable();
        let cold_count = ((sorted_rifs.len() as f64) * hot_quantile).floor() as usize;

        let cold_best = if cold_count > 0 {
            let cutoff_rif = sorted_rifs[cold_count - 1];
            self.entries
                .iter()
                .enumerate()
                .filter(|(_, e)| eff_rif(e) <= cutoff_rif)
                .min_by_key(|(_, e)| (eff_lat(e), eff_rif(e)))
                .map(|(i, _)| i)
        } else {
            None
        };

        let chosen_pos = cold_best.or_else(|| {
            self.entries
                .iter()
                .enumerate()
                .min_by_key(|(_, e)| (eff_rif(e), eff_lat(e)))
                .map(|(i, _)| i)
        })?;

        let backend_idx = self.entries[chosen_pos].backend_idx;
        self.entries[chosen_pos].uses += 1;
        if self.entries[chosen_pos].uses >= self.max_reuse {
            self.entries.swap_remove(chosen_pos);
        }
        Some(backend_idx)
    }
}

/// Supported load balancing algorithms compared in Phase 4.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LbStrategy {
    RoundRobin,
    DelayedCpuWeighted { scrape_interval_ms: u64 },
    Prequal { hot_quantile_pct: u8 },
}

impl LbStrategy {
    pub fn display_name(&self) -> String {
        match self {
            Self::RoundRobin => "Round-Robin".to_string(),
            Self::DelayedCpuWeighted { .. } => "Delayed CPU Weighted".to_string(),
            Self::Prequal { .. } => "Prequal (RIF + Latency HCL)".to_string(),
        }
    }
}

async fn fetch_probe(
    client: &Client<HttpConnector, Body>,
    url: &str,
) -> Option<rust_api::ProbeSnapshot> {
    let res = client
        .request(hyper::Request::get(url).body(Body::empty()).ok()?)
        .await
        .ok()?;
    let bytes = res.into_body().collect().await.ok()?.to_bytes();
    serde_json::from_slice(&bytes).ok()
}

async fn fetch_cpu(client: &Client<HttpConnector, Body>, url: &str) -> Option<f64> {
    let res = client
        .request(hyper::Request::get(url).body(Body::empty()).ok()?)
        .await
        .ok()?;
    let bytes = res.into_body().collect().await.ok()?.to_bytes();
    let snap: CpuSnapshot = serde_json::from_slice(&bytes).ok()?;
    Some(snap.cpu_pct)
}

type InflightBucket = Mutex<Vec<(u64, Instant)>>;

/// Multi-strategy L7 HTTP load balancer coordinating backend routing and background probing.
pub struct LoadBalancer {
    strategy: LbStrategy,
    backends: Arc<Vec<Arc<BackendHandle>>>,
    client: Client<HttpConnector, Body>,
    rr_cursor: AtomicUsize,
    local_rif: Arc<Vec<AtomicUsize>>,
    inflight_starts: Arc<Vec<InflightBucket>>,
    next_req_token: AtomicU64,
    cpu_weights: Arc<Vec<AtomicUsize>>,
    probe_pool: Arc<Mutex<ProbePool>>,
    bg_tasks: Vec<JoinHandle<()>>,
}

impl LoadBalancer {
    /// Initializes a load balancer over live backend nodes and starts required background tasks.
    pub async fn start(
        strategy: LbStrategy,
        backends: Arc<Vec<Arc<BackendHandle>>>,
        client: Client<HttpConnector, Body>,
    ) -> Self {
        let n = backends.len().max(1);
        let local_rif: Arc<Vec<AtomicUsize>> =
            Arc::new((0..n).map(|_| AtomicUsize::new(0)).collect());
        let inflight_starts: Arc<Vec<InflightBucket>> =
            Arc::new((0..n).map(|_| Mutex::new(Vec::new())).collect());
        let cpu_weights: Arc<Vec<AtomicUsize>> =
            Arc::new((0..n).map(|_| AtomicUsize::new(50)).collect());
        let probe_pool = Arc::new(Mutex::new(ProbePool::new(
            (n * 4).max(8),
            8,
            Duration::from_millis(150),
        )));

        let mut bg_tasks = Vec::new();
        match strategy {
            LbStrategy::RoundRobin => {}
            LbStrategy::DelayedCpuWeighted { scrape_interval_ms } => {
                // Prime baseline /proc/stat delta snapshot before starting periodic trailing scrape.
                for backend in backends.iter() {
                    let _ = fetch_cpu(&client, &backend.cpu_url()).await;
                }
                let b = Arc::clone(&backends);
                let c = client.clone();
                let w = Arc::clone(&cpu_weights);
                bg_tasks.push(tokio::spawn(async move {
                    loop {
                        sleep(Duration::from_millis(scrape_interval_ms)).await;
                        for (idx, backend) in b.iter().enumerate() {
                            if let Some(cpu) = fetch_cpu(&c, &backend.cpu_url()).await {
                                let weight = ((100.0 - cpu).round() as usize).max(5);
                                w[idx].store(weight, Ordering::Relaxed);
                            }
                        }
                    }
                }));
            }
            LbStrategy::Prequal { .. } => {
                for (idx, backend) in backends.iter().enumerate() {
                    if let Some(snap) = fetch_probe(&client, &backend.probe_url()).await {
                        let mut pool = probe_pool.lock().expect("probe pool lock");
                        pool.insert(ProbeEntry {
                            backend_idx: idx,
                            rif: snap.rif,
                            latency_us: snap.latency_ema_us,
                            fetched_at: Instant::now(),
                            uses: 0,
                        });
                    }
                }
                let b = Arc::clone(&backends);
                let c = client.clone();
                let pool_ref = Arc::clone(&probe_pool);
                bg_tasks.push(tokio::spawn(async move {
                    loop {
                        let d = 2.min(b.len());
                        for _ in 0..d {
                            let idx = fastrand::usize(..b.len());
                            if let Some(snap) = fetch_probe(&c, &b[idx].probe_url()).await {
                                let mut pool = pool_ref.lock().expect("probe pool lock");
                                pool.insert(ProbeEntry {
                                    backend_idx: idx,
                                    rif: snap.rif,
                                    latency_us: snap.latency_ema_us,
                                    fetched_at: Instant::now(),
                                    uses: 0,
                                });
                            }
                        }
                        sleep(Duration::from_millis(4)).await;
                    }
                }));
            }
        }

        Self {
            strategy,
            backends,
            client,
            rr_cursor: AtomicUsize::new(0),
            local_rif,
            inflight_starts,
            next_req_token: AtomicU64::new(1),
            cpu_weights,
            probe_pool,
            bg_tasks,
        }
    }

    fn oldest_inflight_ages_us(&self) -> Vec<u64> {
        self.inflight_starts
            .iter()
            .map(|bucket| {
                let guard = bucket.lock().expect("inflight bucket lock");
                guard.first().map_or(0, |(_, started)| {
                    started.elapsed().as_micros().min(u64::MAX as u128) as u64
                })
            })
            .collect()
    }

    fn spawn_async_probe(&self) {
        let idx = fastrand::usize(..self.backends.len());
        let url = self.backends[idx].probe_url();
        let client = self.client.clone();
        let pool_ref = Arc::clone(&self.probe_pool);
        tokio::spawn(async move {
            if let Some(snap) = fetch_probe(&client, &url).await {
                let mut pool = pool_ref.lock().expect("probe pool lock");
                pool.insert(ProbeEntry {
                    backend_idx: idx,
                    rif: snap.rif,
                    latency_us: snap.latency_ema_us,
                    fetched_at: Instant::now(),
                    uses: 0,
                });
            }
        });
    }

    /// Selects a backend index and returns an RAII guard tracking local in-flight RIF & age.
    pub fn acquire_backend(&self) -> (usize, LocalRifGuard) {
        let idx = match self.strategy {
            LbStrategy::RoundRobin => {
                self.rr_cursor.fetch_add(1, Ordering::Relaxed) % self.backends.len()
            }
            LbStrategy::DelayedCpuWeighted { .. } => {
                let weights: Vec<usize> = self
                    .cpu_weights
                    .iter()
                    .map(|w| w.load(Ordering::Relaxed))
                    .collect();
                let total: usize = weights.iter().sum();
                if total == 0 {
                    0
                } else {
                    let mut pick = fastrand::usize(..total);
                    let mut chosen = weights.len() - 1;
                    for (i, &w) in weights.iter().enumerate() {
                        if pick < w {
                            chosen = i;
                            break;
                        }
                        pick -= w;
                    }
                    chosen
                }
            }
            LbStrategy::Prequal { hot_quantile_pct } => {
                for _ in 0..2 {
                    self.spawn_async_probe();
                }
                let ages = self.oldest_inflight_ages_us();
                let selected = {
                    let mut pool = self.probe_pool.lock().expect("probe pool lock");
                    pool.select_hcl(
                        f64::from(hot_quantile_pct) / 100.0,
                        &self.local_rif,
                        &ages,
                    )
                };
                selected.unwrap_or_else(|| {
                    let a = fastrand::usize(..self.backends.len());
                    let b = fastrand::usize(..self.backends.len());
                    if self.local_rif[a].load(Ordering::Relaxed)
                        <= self.local_rif[b].load(Ordering::Relaxed)
                    {
                        a
                    } else {
                        b
                    }
                })
            }
        };

        let token = self.next_req_token.fetch_add(1, Ordering::Relaxed);
        self.local_rif[idx].fetch_add(1, Ordering::AcqRel);
        self.inflight_starts[idx]
            .lock()
            .expect("inflight bucket lock")
            .push((token, Instant::now()));
        (
            idx,
            LocalRifGuard {
                counter: Arc::clone(&self.local_rif),
                inflight_starts: Arc::clone(&self.inflight_starts),
                idx,
                token,
            },
        )
    }

    /// Piggybacks completed HTTP response latency into Prequal's probe pool immediately.
    pub fn record_response(&self, backend_idx: usize, elapsed_us: u64) {
        if matches!(self.strategy, LbStrategy::Prequal { .. }) {
            let rif = self.local_rif[backend_idx].load(Ordering::Relaxed);
            let mut pool = self.probe_pool.lock().expect("probe pool lock");
            pool.update_latency(backend_idx, elapsed_us, rif);
        }
    }

    pub fn stop(&self) {
        for h in &self.bg_tasks {
            h.abort();
        }
    }
}

/// RAII drop guard releasing local load-balancer RIF counter and timestamp on completion/drop.
pub struct LocalRifGuard {
    counter: Arc<Vec<AtomicUsize>>,
    inflight_starts: Arc<Vec<InflightBucket>>,
    idx: usize,
    token: u64,
}

impl Drop for LocalRifGuard {
    fn drop(&mut self) {
        self.counter[self.idx].fetch_sub(1, Ordering::AcqRel);
        let mut bucket = self.inflight_starts[self.idx]
            .lock()
            .expect("inflight bucket lock");
        if let Some(pos) = bucket.iter().position(|(t, _)| *t == self.token) {
            bucket.remove(pos);
        }
    }
}

/// Nearest-rank percentile helper (`f64`).
pub fn percentile_f64(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

/// Nearest-rank percentile helper (`usize`).
pub fn percentile_usize(sorted: &[usize], p: f64) -> usize {
    if sorted.is_empty() {
        return 0;
    }
    let idx = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

/// Aggregated metrics produced by a single load-balancing strategy benchmark run.
#[derive(Debug, Clone, Serialize)]
pub struct StrategyBenchmarkResult {
    pub strategy: String,
    pub total_requests: usize,
    pub concurrency: usize,
    pub elapsed_ms: f64,
    pub qps: f64,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub p99_ms: f64,
    pub max_ms: f64,
    pub tail_rif_p99: usize,
    pub max_rif: usize,
    pub backend_counts: Vec<usize>,
}

/// Complete JSON output schema written by the Phase 4 benchmark binary.
#[derive(Debug, Clone, Serialize)]
pub struct Lab4Report {
    pub strategies: Vec<StrategyBenchmarkResult>,
    pub docs_per_node: usize,
    pub burner_threads: usize,
    pub core_pins: Vec<usize>,
    pub node_count: usize,
}

/// Sends `total_requests` real HTTP BM25 search calls through `lb`, driving real CPU
/// scheduler contention on victim nodes via `AntagonistCluster`.
pub async fn run_strategy_benchmark(
    strategy: LbStrategy,
    backends: Arc<Vec<Arc<BackendHandle>>>,
    total_requests: usize,
    concurrency: usize,
    antagonist_schedule: Option<(usize, usize, usize)>,
) -> StrategyBenchmarkResult {
    let client: Client<HttpConnector, Body> = Client::builder(TokioExecutor::new()).build_http();
    let antagonist = Arc::new(AntagonistCluster::new());

    // Warmup connection pools cleanly and establish baseline BM25 latency without Antagonists.
    for b in backends.iter() {
        for _ in 0..8 {
            let url = b.search_url("autonomous%20discovery%20bm25%20routing", 10);
            let _ = client
                .request(hyper::Request::get(&url).body(Body::empty()).unwrap())
                .await;
        }
    }

    let lb = Arc::new(LoadBalancer::start(strategy, Arc::clone(&backends), client.clone()).await);

    if let Some((first_noisy, burner_threads, _second_noisy)) = antagonist_schedule {
        antagonist.set_noisy_core(Some(backends[first_noisy].core_id), burner_threads);
    }

    let rif_samples = Arc::new(Mutex::new(Vec::<usize>::with_capacity(512)));
    let sampling_done = Arc::new(AtomicUsize::new(0));
    let sampler_backends = Arc::clone(&backends);
    let sampler_vec = Arc::clone(&rif_samples);
    let sampler_flag = Arc::clone(&sampling_done);
    let sampler_handle = tokio::spawn(async move {
        while sampler_flag.load(Ordering::Acquire) == 0 {
            let peak_now = sampler_backends
                .iter()
                .map(|b| b.tracker.snapshot().rif)
                .max()
                .unwrap_or(0);
            sampler_vec.lock().expect("rif samples").push(peak_now);
            sleep(Duration::from_millis(2)).await;
        }
    });

    let next_req = Arc::new(AtomicUsize::new(0));
    let shifted = Arc::new(AtomicUsize::new(0));
    let midpoint = total_requests / 2;
    let backend_counts: Arc<Vec<AtomicUsize>> = Arc::new(
        (0..backends.len())
            .map(|_| AtomicUsize::new(0))
            .collect(),
    );

    let t_start = Instant::now();
    let mut workers = Vec::with_capacity(concurrency);

    for _ in 0..concurrency {
        let lb_w = Arc::clone(&lb);
        let b_w = Arc::clone(&backends);
        let c_w = client.clone();
        let next_w = Arc::clone(&next_req);
        let shifted_w = Arc::clone(&shifted);
        let counts_w = Arc::clone(&backend_counts);
        let ant_w = Arc::clone(&antagonist);

        workers.push(tokio::spawn(async move {
            let mut local_lats = Vec::with_capacity(total_requests / concurrency + 8);
            loop {
                let req_idx = next_w.fetch_add(1, Ordering::Relaxed);
                if req_idx >= total_requests {
                    break;
                }
                if let Some((_first_noisy, burner_threads, second_noisy)) = antagonist_schedule {
                    if req_idx >= midpoint
                        && shifted_w
                            .compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire)
                            .is_ok()
                    {
                        ant_w.set_noisy_core(Some(b_w[second_noisy].core_id), burner_threads);
                    }
                }

                let (node_idx, _guard) = lb_w.acquire_backend();
                counts_w[node_idx].fetch_add(1, Ordering::Relaxed);
                let url = b_w[node_idx].search_url("autonomous%20discovery%20bm25%20routing", 10);

                let t0 = Instant::now();
                if let Ok(res) = c_w
                    .request(hyper::Request::get(&url).body(Body::empty()).unwrap())
                    .await
                {
                    let _ = res.into_body().collect().await;
                }
                let elapsed = t0.elapsed();
                lb_w.record_response(node_idx, elapsed.as_micros().min(u64::MAX as u128) as u64);
                local_lats.push(elapsed.as_secs_f64() * 1000.0);
            }
            local_lats
        }));
    }

    let mut latencies_ms = Vec::with_capacity(total_requests);
    for w in workers {
        latencies_ms.extend(w.await.expect("worker task joins"));
    }
    let elapsed_ms = t_start.elapsed().as_secs_f64() * 1000.0;

    sampling_done.store(1, Ordering::Release);
    let _ = sampler_handle.await;
    lb.stop();
    antagonist.set_noisy_core(None, 0);

    latencies_ms.sort_by(f64::total_cmp);
    let mut rifs = rif_samples.lock().expect("rif samples").clone();
    rifs.sort_unstable();

    let counts_vec: Vec<usize> = backend_counts
        .iter()
        .map(|c| c.load(Ordering::Relaxed))
        .collect();

    StrategyBenchmarkResult {
        strategy: strategy.display_name(),
        total_requests,
        concurrency,
        elapsed_ms,
        qps: total_requests as f64 / (elapsed_ms / 1000.0).max(1e-9),
        p50_ms: percentile_f64(&latencies_ms, 0.50),
        p95_ms: percentile_f64(&latencies_ms, 0.95),
        p99_ms: percentile_f64(&latencies_ms, 0.99),
        max_ms: latencies_ms.last().copied().unwrap_or(0.0),
        tail_rif_p99: percentile_usize(&rifs, 0.99),
        max_rif: rifs.last().copied().unwrap_or(0),
        backend_counts: counts_vec,
    }
}

/// Seeds `rust-api` in-memory scientific paper repositories for real BM25 scoring.
pub async fn build_seeded_repos(node_count: usize, docs_per_node: usize) -> Vec<ItemRepo> {
    use rust_api::domain::model::CreateItem;
    use rust_api::domain::port::ItemRepository;
    use rust_api::InMemoryItemRepository;

    let mut repos = Vec::with_capacity(node_count);
    for _ in 0..node_count {
        let mem = InMemoryItemRepository::new();
        for i in 0..docs_per_node {
            let rare = if i.is_multiple_of(50) {
                " quantum-annealing superconductor"
            } else {
                ""
            };
            mem.create(CreateItem {
                title: format!("Scientific Paper #{i}{rare}"),
                content: format!(
                    "Autonomous discovery study {i} benchmarking BM25 search and Prequal routing.{rare}"
                ),
            })
            .await
            .expect("seed create succeeds");
        }
        repos.push(ItemRepo::from(mem));
    }
    repos
}

/// Unused-config sanity helper so `AppConfig` remains visibly integrated in tests.
pub fn default_bench_config() -> AppConfig {
    AppConfig {
        host: "127.0.0.1".to_string(),
        port: 0,
        allowed_origins: vec![],
        api_key: None,
        max_concurrency: 128,
        request_timeout_secs: 10,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_probe(idx: usize, rif: usize, latency_us: u64) -> ProbeEntry {
        ProbeEntry {
            backend_idx: idx,
            rif,
            latency_us,
            fetched_at: Instant::now(),
            uses: 0,
        }
    }

    #[test]
    fn hcl_selects_lowest_latency_cold_probe() {
        let local_rif: Vec<AtomicUsize> = (0..3).map(|_| AtomicUsize::new(0)).collect();
        let mut pool = ProbePool::new(8, 2, Duration::from_secs(1));

        pool.insert(mk_probe(0, 1, 9_000));
        pool.insert(mk_probe(1, 2, 4_000));
        pool.insert(mk_probe(2, 8, 1_000));

        let picked = pool.select_hcl(0.67, &local_rif, &[0; 3]);
        assert_eq!(picked, Some(1));
    }

    #[test]
    fn hcl_falls_back_to_lowest_rif_when_all_hot() {
        let local_rif: Vec<AtomicUsize> = (0..3).map(|_| AtomicUsize::new(0)).collect();
        let mut pool = ProbePool::new(8, 2, Duration::from_secs(1));

        pool.insert(mk_probe(0, 6, 10_000));
        pool.insert(mk_probe(1, 3, 15_000));
        pool.insert(mk_probe(2, 9, 1_000));

        let picked = pool.select_hcl(0.0, &local_rif, &[0; 3]);
        assert_eq!(picked, Some(1));
    }

    #[test]
    fn probe_pool_enforces_reuse_cap_and_expiry() {
        let local_rif: Vec<AtomicUsize> = (0..2).map(|_| AtomicUsize::new(0)).collect();
        let mut pool = ProbePool::new(4, 2, Duration::from_millis(15));

        pool.insert(mk_probe(0, 1, 3_000));
        assert_eq!(pool.select_hcl(0.8, &local_rif, &[0; 2]), Some(0));
        assert_eq!(pool.select_hcl(0.8, &local_rif, &[0; 2]), Some(0));
        assert_eq!(pool.select_hcl(0.8, &local_rif, &[0; 2]), None);

        pool.insert(mk_probe(1, 0, 2_000));
        std::thread::sleep(Duration::from_millis(25));
        assert_eq!(pool.select_hcl(0.8, &local_rif, &[0; 2]), None);
    }

    #[test]
    fn hcl_avoids_stalled_node_via_inflight_age() {
        let local_rif: Vec<AtomicUsize> = (0..2).map(|_| AtomicUsize::new(0)).collect();
        let mut pool = ProbePool::new(4, 2, Duration::from_secs(1));

        pool.insert(mk_probe(0, 1, 1_000));
        pool.insert(mk_probe(1, 1, 2_000));

        let picked = pool.select_hcl(0.8, &local_rif, &[25_000, 0]);
        assert_eq!(picked, Some(1));
    }

    #[tokio::test]
    async fn prequal_beats_round_robin_under_real_cpu_antagonist() {
        let repos = build_seeded_repos(4, 1_500).await;

        let mut rr_handles = Vec::with_capacity(4);
        for (idx, repo) in repos.iter().cloned().enumerate() {
            rr_handles.push(Arc::new(
                spawn_backend_node(idx, idx, repo, 128)
                    .await
                    .expect("backend spawns"),
            ));
        }
        let rr_backends = Arc::new(rr_handles);
        let rr = run_strategy_benchmark(
            LbStrategy::RoundRobin,
            Arc::clone(&rr_backends),
            400,
            8,
            Some((3, 6, 3)),
        )
        .await;
        for b in rr_backends.iter() {
            b.shutdown();
        }

        let mut pq_handles = Vec::with_capacity(4);
        for (idx, repo) in repos.into_iter().enumerate() {
            pq_handles.push(Arc::new(
                spawn_backend_node(idx, idx, repo, 128)
                    .await
                    .expect("backend spawns"),
            ));
        }
        let pq_backends = Arc::new(pq_handles);
        let prequal = run_strategy_benchmark(
            LbStrategy::Prequal {
                hot_quantile_pct: 75,
            },
            Arc::clone(&pq_backends),
            400,
            8,
            Some((3, 6, 3)),
        )
        .await;
        for b in pq_backends.iter() {
            b.shutdown();
        }

        assert!(
            prequal.p99_ms < rr.p99_ms,
            "expected prequal p99 ({:.2}ms) < rr p99 ({:.2}ms); pq={:?}, rr={:?}",
            prequal.p99_ms,
            rr.p99_ms,
            prequal.backend_counts,
            rr.backend_counts
        );
        assert!(
            prequal.backend_counts[3] < rr.backend_counts[3],
            "expected prequal to route fewer requests to contended core 3 ({} vs {})",
            prequal.backend_counts[3],
            rr.backend_counts[3]
        );
    }
}
