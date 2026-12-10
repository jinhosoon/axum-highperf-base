use std::error::Error;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::{
    body::Body,
    extract::{Request, State},
    middleware::{from_fn_with_state, Next},
    response::Response,
    routing::get,
    Json, Router,
};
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
use tokio::task::JoinHandle;
use tokio::time::sleep;

/// Simulated CPU reading exposed by `GET /internal/cpu` for the trailing-CPU baseline.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CpuSnapshot {
    pub cpu_pct: f64,
}

/// Handle to one live local `rust-api` backend HTTP server.
#[derive(Debug)]
pub struct BackendHandle {
    pub index: usize,
    pub addr: SocketAddr,
    pub tracker: LoadTracker,
    antagonist_delay_ms: Arc<AtomicU64>,
    server_handle: JoinHandle<()>,
}

impl BackendHandle {
    /// Dynamically adjusts injected Antagonist noisy-neighbor delay (ms).
    pub fn set_antagonist_delay_ms(&self, ms: u64) {
        self.antagonist_delay_ms.store(ms, Ordering::Release);
    }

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
        self.server_handle.abort();
    }
}

async fn antagonist_delay_middleware(
    State((antagonist_ms, base_delay_us)): State<(Arc<AtomicU64>, u64)>,
    req: Request,
    next: Next,
) -> Response {
    let extra_ms = antagonist_ms.load(Ordering::Acquire);
    let total_us = base_delay_us.saturating_add(extra_ms.saturating_mul(1_000));
    if total_us > 0 {
        sleep(Duration::from_micros(total_us)).await;
    }
    next.run(req).await
}

async fn cpu_handler(
    State((tracker, antagonist_ms)): State<(LoadTracker, Arc<AtomicU64>)>,
) -> Json<CpuSnapshot> {
    let rif = tracker.snapshot().rif as f64;
    let noisy = if antagonist_ms.load(Ordering::Acquire) > 0 {
        65.0
    } else {
        0.0
    };
    let cpu_pct = (12.0 + rif * 6.0 + noisy).min(100.0);
    Json(CpuSnapshot { cpu_pct })
}

/// Spawns a live loopback `rust-api` backend node exposing `/api/items*` and `/internal/probe`.
pub async fn spawn_backend_node(
    index: usize,
    repo: impl Into<ItemRepo>,
    max_concurrency: usize,
    base_delay_us: u64,
) -> Result<BackendHandle, Box<dyn Error + Send + Sync>> {
    let tracker = LoadTracker::new(max_concurrency);
    let antagonist_delay_ms = Arc::new(AtomicU64::new(0));

    let api_routes = Router::new()
        .route("/api/items", get(list_items).post(create_item))
        .route("/api/items/search", get(search_items))
        .route(
            "/api/items/{id}",
            get(get_item).put(update_item).delete(delete_item),
        )
        .route_layer(from_fn_with_state(
            (Arc::clone(&antagonist_delay_ms), base_delay_us),
            antagonist_delay_middleware,
        ))
        .route_layer(from_fn_with_state(tracker.clone(), rif_load_shedding));

    let internal_routes = Router::new()
        .route(
            "/internal/probe",
            get(probe_handler).with_state(tracker.clone()),
        )
        .route(
            "/internal/cpu",
            get(cpu_handler).with_state((tracker.clone(), Arc::clone(&antagonist_delay_ms))),
        );

    let app = Router::new()
        .route("/health", get(health_check))
        .merge(api_routes)
        .with_state(repo.into())
        .merge(internal_routes);

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;

    let server_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    Ok(BackendHandle {
        index,
        addr,
        tracker,
        antagonist_delay_ms,
        server_handle,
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
                // Seed initial probes across all nodes before traffic starts.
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
                guard
                    .first()
                    .map(|(_, started)| started.elapsed().as_micros().min(u64::MAX as u128) as u64)
                    .unwrap_or(0)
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
                // Non-blocking async probing (r_probe=2) keeps the pool fresh at arrival rate.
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
                    // Fallback: power-of-2 random choices by local RIF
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
    pub antagonist_delay_ms: u64,
    pub base_delay_us: u64,
    pub node_count: usize,
}

/// Sends `total_requests` real HTTP BM25 search calls through `lb`, optionally shifting
/// Antagonist noisy-neighbor delay at the midpoint request index.
pub async fn run_strategy_benchmark(
    strategy: LbStrategy,
    backends: Arc<Vec<Arc<BackendHandle>>>,
    total_requests: usize,
    concurrency: usize,
    antagonist_schedule: Option<(usize, u64, usize)>,
) -> StrategyBenchmarkResult {
    let client: Client<HttpConnector, Body> = Client::builder(TokioExecutor::new()).build_http();

    for b in backends.iter() {
        b.set_antagonist_delay_ms(0);
    }

    // Warmup connection pools cleanly before starting timed window.
    for b in backends.iter() {
        for _ in 0..4 {
            let url = b.search_url("quantum%20superconductor", 5);
            let _ = client
                .request(hyper::Request::get(&url).body(Body::empty()).unwrap())
                .await;
        }
    }

    let lb = Arc::new(LoadBalancer::start(strategy, Arc::clone(&backends), client.clone()).await);

    if let Some((first_noisy, delay_ms, _second_noisy)) = antagonist_schedule {
        backends[first_noisy].set_antagonist_delay_ms(delay_ms);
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

        workers.push(tokio::spawn(async move {
            let mut local_lats = Vec::with_capacity(total_requests / concurrency + 8);
            loop {
                let req_idx = next_w.fetch_add(1, Ordering::Relaxed);
                if req_idx >= total_requests {
                    break;
                }
                if let Some((first_noisy, delay_ms, second_noisy)) = antagonist_schedule {
                    if req_idx >= midpoint
                        && shifted_w
                            .compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire)
                            .is_ok()
                    {
                        b_w[first_noisy].set_antagonist_delay_ms(0);
                        b_w[second_noisy].set_antagonist_delay_ms(delay_ms);
                    }
                }

                let (node_idx, _guard) = lb_w.acquire_backend();
                counts_w[node_idx].fetch_add(1, Ordering::Relaxed);
                let url = b_w[node_idx].search_url("quantum%20superconductor", 5);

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

    for b in backends.iter() {
        b.set_antagonist_delay_ms(0);
    }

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

/// Helper seeding `rust-api` in-memory scientific paper repositories cleanly.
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

        pool.insert(mk_probe(0, 1, 9_000)); // Cold, slower
        pool.insert(mk_probe(1, 2, 4_000)); // Cold, fastest among Cold!
        pool.insert(mk_probe(2, 8, 1_000)); // Hot (high RIF masks low latency!)

        let picked = pool.select_hcl(0.67, &local_rif, &[0; 3]);
        assert_eq!(picked, Some(1));
    }

    #[test]
    fn hcl_falls_back_to_lowest_rif_when_all_hot() {
        let local_rif: Vec<AtomicUsize> = (0..3).map(|_| AtomicUsize::new(0)).collect();
        let mut pool = ProbePool::new(8, 2, Duration::from_secs(1));

        pool.insert(mk_probe(0, 6, 10_000));
        pool.insert(mk_probe(1, 3, 15_000)); // Highest latency, but lowest RIF!
        pool.insert(mk_probe(2, 9, 1_000));

        // hot_quantile=0.0 classifies every probe as Hot -> selects lowest RIF (backend 1).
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
        // Exhausted after max_reuse=2 uses
        assert_eq!(pool.select_hcl(0.8, &local_rif, &[0; 2]), None);

        pool.insert(mk_probe(1, 0, 2_000));
        std::thread::sleep(Duration::from_millis(25));
        // Expired past max_age=15ms
        assert_eq!(pool.select_hcl(0.8, &local_rif, &[0; 2]), None);
    }

    #[test]
    fn hcl_avoids_stalled_node_via_inflight_age() {
        let local_rif: Vec<AtomicUsize> = (0..2).map(|_| AtomicUsize::new(0)).collect();
        let mut pool = ProbePool::new(4, 2, Duration::from_secs(1));

        // Node 0 reports a stale low completed EMA (1ms) but holds a 25ms active stall!
        pool.insert(mk_probe(0, 1, 1_000));
        pool.insert(mk_probe(1, 1, 2_000));

        let picked = pool.select_hcl(0.8, &local_rif, &[25_000, 0]);
        assert_eq!(picked, Some(1));
    }

    #[tokio::test]
    async fn prequal_beats_round_robin_p99_under_antagonist() {
        let repos = build_seeded_repos(4, 50).await;

        let mut rr_handles = Vec::with_capacity(4);
        for (idx, repo) in repos.iter().cloned().enumerate() {
            rr_handles.push(Arc::new(
                spawn_backend_node(idx, repo, 128, 1_500)
                    .await
                    .expect("backend spawns"),
            ));
        }
        let rr_backends = Arc::new(rr_handles);
        let rr = run_strategy_benchmark(
            LbStrategy::RoundRobin,
            Arc::clone(&rr_backends),
            600,
            8,
            Some((3, 30, 3)),
        )
        .await;
        for b in rr_backends.iter() {
            b.shutdown();
        }

        let mut pq_handles = Vec::with_capacity(4);
        for (idx, repo) in repos.into_iter().enumerate() {
            pq_handles.push(Arc::new(
                spawn_backend_node(idx, repo, 128, 1_500)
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
            600,
            8,
            Some((3, 30, 3)),
        )
        .await;
        for b in pq_backends.iter() {
            b.shutdown();
        }

        assert!(
            prequal.p99_ms < rr.p99_ms * 0.6,
            "expected prequal p99 ({:.2}ms) < 0.6 * rr p99 ({:.2}ms)",
            prequal.p99_ms,
            rr.p99_ms
        );
        assert!(
            prequal.backend_counts[3] < rr.backend_counts[3],
            "expected prequal to route fewer requests to degraded node 3 ({} vs {})",
            prequal.backend_counts[3],
            rr.backend_counts[3]
        );
    }
}
