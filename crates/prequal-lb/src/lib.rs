use std::collections::HashSet;
use std::error::Error;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::{
    body::Body,
    extract::{Request, State},
    http::{
        header::{self, HeaderName, HeaderValue},
        uri::InvalidUri,
        HeaderMap, StatusCode, Uri,
    },
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use http_body_util::BodyExt;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use serde::Serialize;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

const PROBE_REQUEST_TIMEOUT: Duration = Duration::from_millis(500);
const HEADER_PREQUAL_UPSTREAM: HeaderName = HeaderName::from_static("x-prequal-upstream");

/// Validated upstream HTTP base URL target (e.g., `http://127.0.0.1:8080`).
#[derive(Debug, Clone)]
pub struct Upstream {
    base_url: String,
}

impl Upstream {
    pub fn new(raw: impl Into<String>) -> Result<Self, String> {
        let normalized = raw.into().trim().trim_end_matches('/').to_string();
        if !normalized.starts_with("http://") {
            return Err(format!(
                "Invalid upstream '{normalized}': must start with http://"
            ));
        }
        let probe = format!("{normalized}/internal/probe");
        let uri: Uri = probe
            .parse()
            .map_err(|err| format!("Invalid upstream URI '{normalized}': {err}"))?;
        if uri.authority().is_none() {
            return Err(format!(
                "Invalid upstream '{normalized}': missing host/authority"
            ));
        }
        Ok(Self {
            base_url: normalized,
        })
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    pub fn probe_url(&self) -> String {
        format!("{}/internal/probe", self.base_url)
    }

    pub fn forward_uri(&self, path_and_query: &str) -> Result<Uri, InvalidUri> {
        if path_and_query.starts_with('/') {
            format!("{}{}", self.base_url, path_and_query).parse()
        } else {
            format!("{}/{}", self.base_url, path_and_query).parse()
        }
    }
}

/// Runtime configuration for the Prequal L7 reverse proxy.
#[derive(Debug, Clone)]
pub struct PrequalConfig {
    pub host: String,
    pub port: u16,
    pub upstreams: Vec<String>,
    pub hot_quantile: f64,
    pub probe_pool_max_reuse: usize,
    pub probe_max_age: Duration,
    pub probe_interval: Duration,
    pub probe_fanout: usize,
    pub upstream_timeout: Duration,
}

impl Default for PrequalConfig {
    fn default() -> Self {
        Self {
            host: "0.0.0.0".to_string(),
            port: 8000,
            upstreams: vec!["http://127.0.0.1:8080".to_string()],
            hot_quantile: 0.75,
            probe_pool_max_reuse: 8,
            probe_max_age: Duration::from_millis(500),
            probe_interval: Duration::from_millis(50),
            probe_fanout: 2,
            upstream_timeout: Duration::from_secs(10),
        }
    }
}

impl PrequalConfig {
    /// Loads proxy configuration once from environment variables at startup.
    pub fn from_env() -> Self {
        let mut cfg = Self::default();

        if let Ok(host) = std::env::var("LB_HOST") {
            let trimmed = host.trim();
            if !trimmed.is_empty() {
                cfg.host = trimmed.to_string();
            }
        }
        if let Some(port) = std::env::var("LB_PORT").ok().and_then(|v| v.parse().ok()) {
            cfg.port = port;
        }
        if let Ok(raw_upstreams) = std::env::var("UPSTREAMS") {
            let parsed: Vec<String> = raw_upstreams
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect();
            if !parsed.is_empty() {
                cfg.upstreams = parsed;
            }
        }
        if let Some(q) = std::env::var("PREQUAL_HOT_QUANTILE")
            .ok()
            .and_then(|v| v.parse::<f64>().ok())
            .filter(|v| v.is_finite())
        {
            cfg.hot_quantile = q.clamp(0.0, 1.0);
        }

        cfg
    }

    pub fn bind_addr(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }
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

    /// Removes any cached probe sample for an upstream that failed or timed out.
    pub fn evict(&mut self, backend_idx: usize) {
        self.entries.retain(|e| e.backend_idx != backend_idx);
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

type InflightBucket = Mutex<Vec<(u64, Instant)>>;

struct ProbeSlotGuard {
    counter: Arc<AtomicUsize>,
}

impl Drop for ProbeSlotGuard {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::AcqRel);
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

async fn fetch_probe(
    client: &Client<HttpConnector, Body>,
    url: &str,
) -> Option<rust_api::ProbeSnapshot> {
    let req = hyper::Request::get(url).body(Body::empty()).ok()?;
    let res = timeout(PROBE_REQUEST_TIMEOUT, client.request(req))
        .await
        .ok()?
        .ok()?;
    if !res.status().is_success() {
        return None;
    }
    let bytes = timeout(PROBE_REQUEST_TIMEOUT, res.into_body().collect())
        .await
        .ok()?
        .ok()?
        .to_bytes();
    serde_json::from_slice(&bytes).ok()
}

async fn probe_and_record(
    client: &Client<HttpConnector, Body>,
    pool: &Mutex<ProbePool>,
    idx: usize,
    url: &str,
) {
    if let Some(snap) = fetch_probe(client, url).await {
        let mut guard = pool.lock().expect("probe pool lock");
        guard.insert(ProbeEntry {
            backend_idx: idx,
            rif: snap.rif,
            latency_us: snap.latency_ema_us,
            fetched_at: Instant::now(),
            uses: 0,
        });
    }
}

/// Production L7 HTTP reverse proxy implementing Google NSDI 2024 Prequal routing.
pub struct PrequalBalancer {
    upstreams: Arc<Vec<Upstream>>,
    client: Client<HttpConnector, Body>,
    local_rif: Arc<Vec<AtomicUsize>>,
    inflight_starts: Arc<Vec<InflightBucket>>,
    next_req_token: AtomicU64,
    probe_pool: Arc<Mutex<ProbePool>>,
    inflight_probes: Arc<AtomicUsize>,
    max_inflight_probes: usize,
    hot_quantile: f64,
    probe_fanout: usize,
    upstream_timeout: Duration,
    bg_task: Mutex<Option<JoinHandle<()>>>,
}

impl PrequalBalancer {
    /// Initializes upstream targets, seeds initial `/internal/probe` samples,
    /// and starts the background asynchronous probing loop.
    pub async fn start(config: &PrequalConfig) -> Result<Arc<Self>, Box<dyn Error + Send + Sync>> {
        if config.upstreams.is_empty() {
            return Err("At least one upstream URL must be configured via UPSTREAMS".into());
        }

        let mut parsed_upstreams = Vec::with_capacity(config.upstreams.len());
        for raw in &config.upstreams {
            parsed_upstreams.push(Upstream::new(raw).map_err(std::io::Error::other)?);
        }

        let upstreams = Arc::new(parsed_upstreams);
        let n = upstreams.len();
        let client: Client<HttpConnector, Body> =
            Client::builder(TokioExecutor::new()).build_http();

        let local_rif: Arc<Vec<AtomicUsize>> =
            Arc::new((0..n).map(|_| AtomicUsize::new(0)).collect());
        let inflight_starts: Arc<Vec<InflightBucket>> =
            Arc::new((0..n).map(|_| Mutex::new(Vec::new())).collect());
        let probe_pool = Arc::new(Mutex::new(ProbePool::new(
            (n * 4).max(8),
            config.probe_pool_max_reuse,
            config.probe_max_age,
        )));

        // Prime initial probe cache (non-fatal if a backend is temporarily unreachable).
        for (idx, upstream) in upstreams.iter().enumerate() {
            probe_and_record(&client, &probe_pool, idx, &upstream.probe_url()).await;
        }

        let bg_upstreams = Arc::clone(&upstreams);
        let bg_client = client.clone();
        let bg_pool = Arc::clone(&probe_pool);
        let interval = config.probe_interval.max(Duration::from_millis(5));
        let fanout = config.probe_fanout.max(1).min(n);

        let handle = tokio::spawn(async move {
            loop {
                for _ in 0..fanout {
                    let idx = fastrand::usize(..bg_upstreams.len());
                    probe_and_record(&bg_client, &bg_pool, idx, &bg_upstreams[idx].probe_url())
                        .await;
                }
                sleep(interval).await;
            }
        });

        Ok(Arc::new(Self {
            upstreams,
            client,
            local_rif,
            inflight_starts,
            next_req_token: AtomicU64::new(1),
            probe_pool,
            inflight_probes: Arc::new(AtomicUsize::new(0)),
            max_inflight_probes: (n * 2).max(4),
            hot_quantile: config.hot_quantile,
            probe_fanout: config.probe_fanout,
            upstream_timeout: config.upstream_timeout,
            bg_task: Mutex::new(Some(handle)),
        }))
    }

    fn try_acquire_probe_slot(&self) -> Option<ProbeSlotGuard> {
        let mut current = self.inflight_probes.load(Ordering::Relaxed);
        loop {
            if current >= self.max_inflight_probes {
                return None;
            }
            match self.inflight_probes.compare_exchange_weak(
                current,
                current + 1,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    return Some(ProbeSlotGuard {
                        counter: Arc::clone(&self.inflight_probes),
                    });
                }
                Err(actual) => current = actual,
            }
        }
    }

    fn spawn_async_probe(&self) {
        let Some(slot_guard) = self.try_acquire_probe_slot() else {
            return;
        };
        let idx = fastrand::usize(..self.upstreams.len());
        let url = self.upstreams[idx].probe_url();
        let client = self.client.clone();
        let pool_ref = Arc::clone(&self.probe_pool);
        tokio::spawn(async move {
            let _slot = slot_guard;
            probe_and_record(&client, &pool_ref, idx, &url).await;
        });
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

    /// Selects an upstream index using Prequal HCL (with P2C local-RIF fallback)
    /// and returns an RAII guard tracking live in-flight count and age.
    pub fn acquire_backend(&self) -> (usize, LocalRifGuard) {
        let count = self.probe_fanout.min(self.upstreams.len());
        for _ in 0..count {
            self.spawn_async_probe();
        }

        let ages = self.oldest_inflight_ages_us();
        let selected = {
            let mut pool = self.probe_pool.lock().expect("probe pool lock");
            pool.select_hcl(self.hot_quantile, &self.local_rif, &ages)
        };

        let idx = selected.unwrap_or_else(|| {
            let n = self.upstreams.len();
            if n <= 1 {
                0
            } else {
                let a = fastrand::usize(..n);
                let b = fastrand::usize(..n);
                if self.local_rif[a].load(Ordering::Relaxed)
                    <= self.local_rif[b].load(Ordering::Relaxed)
                {
                    a
                } else {
                    b
                }
            }
        });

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

    /// Piggybacks completed response latency directly into the Prequal probe pool.
    pub fn record_response(&self, backend_idx: usize, elapsed_us: u64) {
        let rif = self.local_rif[backend_idx].load(Ordering::Relaxed);
        let mut pool = self.probe_pool.lock().expect("probe pool lock");
        pool.update_latency(backend_idx, elapsed_us, rif);
    }

    /// Evicts a failing or unreachable upstream from cached probes.
    pub fn record_failure(&self, backend_idx: usize) {
        let mut pool = self.probe_pool.lock().expect("probe pool lock");
        pool.evict(backend_idx);
    }

    pub fn local_rif_snapshot(&self) -> Vec<usize> {
        self.local_rif
            .iter()
            .map(|c| c.load(Ordering::Relaxed))
            .collect()
    }

    pub fn cached_probes(&self) -> usize {
        self.probe_pool.lock().expect("probe pool lock").len()
    }

    pub fn upstream_count(&self) -> usize {
        self.upstreams.len()
    }

    pub fn stop(&self) {
        if let Some(handle) = self.bg_task.lock().expect("bg_task lock").take() {
            handle.abort();
        }
    }
}

impl Drop for PrequalBalancer {
    fn drop(&mut self) {
        self.stop();
    }
}

#[derive(Serialize)]
struct ProxyHealth {
    status: &'static str,
    upstreams: usize,
    cached_probes: usize,
}

fn is_hop_by_hop(name: &str) -> bool {
    matches!(
        name,
        "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailers"
            | "transfer-encoding"
            | "upgrade"
    )
}

fn copy_headers(src: &HeaderMap, dst: &mut HeaderMap, strip_host: bool) {
    let mut dynamic_hop_headers: HashSet<String> = HashSet::new();
    for val in src.get_all(header::CONNECTION) {
        if let Ok(s) = val.to_str() {
            for token in s.split(',') {
                let lower = token.trim().to_ascii_lowercase();
                if !lower.is_empty() {
                    dynamic_hop_headers.insert(lower);
                }
            }
        }
    }

    for (name, value) in src.iter() {
        let lower = name.as_str().to_ascii_lowercase();
        if is_hop_by_hop(&lower)
            || dynamic_hop_headers.contains(&lower)
            || (strip_host && lower == "host")
        {
            continue;
        }
        dst.append(name.clone(), value.clone());
    }
}

async fn proxy_health_handler(State(balancer): State<Arc<PrequalBalancer>>) -> impl IntoResponse {
    (
        StatusCode::OK,
        Json(ProxyHealth {
            status: "ok",
            upstreams: balancer.upstream_count(),
            cached_probes: balancer.cached_probes(),
        }),
    )
}

async fn proxy_handler(State(balancer): State<Arc<PrequalBalancer>>, req: Request) -> Response {
    let (backend_idx, _rif_guard) = balancer.acquire_backend();
    let upstream = &balancer.upstreams[backend_idx];

    let path_and_query = req
        .uri()
        .path_and_query()
        .map(|pq| pq.as_str())
        .unwrap_or("/");
    let Ok(target_uri) = upstream.forward_uri(path_and_query) else {
        return (StatusCode::BAD_REQUEST, "invalid request target URI").into_response();
    };

    let (parts, body) = req.into_parts();
    let mut upstream_req = Request::builder().method(parts.method).uri(target_uri);
    if let Some(headers) = upstream_req.headers_mut() {
        copy_headers(&parts.headers, headers, true);
    }
    let Ok(upstream_req) = upstream_req.body(body) else {
        return (StatusCode::BAD_REQUEST, "failed to construct upstream request").into_response();
    };

    let t0 = Instant::now();
    match timeout(balancer.upstream_timeout, balancer.client.request(upstream_req)).await {
        Ok(Ok(upstream_resp)) => {
            let elapsed_us = t0.elapsed().as_micros().min(u64::MAX as u128) as u64;
            let status = upstream_resp.status();
            if status.is_server_error() {
                balancer.record_failure(backend_idx);
            } else {
                balancer.record_response(backend_idx, elapsed_us);
            }

            let (resp_parts, resp_body) = upstream_resp.into_parts();
            let mut client_resp = Response::builder().status(status);
            if let Some(headers) = client_resp.headers_mut() {
                copy_headers(&resp_parts.headers, headers, false);
                if let Ok(val) = HeaderValue::from_str(&backend_idx.to_string()) {
                    headers.insert(HEADER_PREQUAL_UPSTREAM, val);
                }
            }
            client_resp
                .body(Body::new(resp_body))
                .unwrap_or_else(|_| {
                    (StatusCode::INTERNAL_SERVER_ERROR, "response build error").into_response()
                })
        }
        Ok(Err(err)) => {
            balancer.record_failure(backend_idx);
            tracing::warn!(backend_idx, upstream = %upstream.base_url(), error = %err, "Upstream request failed");
            (StatusCode::BAD_GATEWAY, "upstream request failed").into_response()
        }
        Err(_) => {
            balancer.record_failure(backend_idx);
            tracing::warn!(backend_idx, upstream = %upstream.base_url(), "Upstream request timed out");
            (StatusCode::GATEWAY_TIMEOUT, "upstream request timed out").into_response()
        }
    }
}

/// Builds the Axum reverse proxy router backed by Prequal HCL load balancing.
pub fn create_proxy_router(balancer: Arc<PrequalBalancer>) -> Router {
    Router::new()
        .route("/health", get(proxy_health_handler))
        .fallback(proxy_handler)
        .with_state(balancer)
}

/// Starts the production Prequal L7 reverse proxy server until `shutdown` resolves.
pub async fn serve_proxy<F>(
    config: PrequalConfig,
    shutdown: F,
) -> Result<(), Box<dyn Error + Send + Sync>>
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    let addr: SocketAddr = config.bind_addr().parse()?;
    let balancer = PrequalBalancer::start(&config).await?;
    let app = create_proxy_router(Arc::clone(&balancer));

    let listener = TcpListener::bind(addr).await?;
    let local_addr = listener.local_addr()?;
    tracing::info!(
        "🚀 Prequal reverse proxy listening on {local_addr} (upstreams={:?})",
        config.upstreams
    );

    let res = axum::serve(listener, app)
        .with_graceful_shutdown(shutdown)
        .await;
    balancer.stop();
    res?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_api::domain::model::CreateItem;
    use rust_api::domain::port::ItemRepository;
    use rust_api::{create_router, AppConfig, InMemoryItemRepository, ItemRepo};
    use serde_json::Value;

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

    async fn spawn_rust_api_backend(seed_title: Option<&str>) -> (SocketAddr, JoinHandle<()>) {
        let mem = InMemoryItemRepository::new();
        if let Some(title) = seed_title {
            mem.create(CreateItem {
                title: title.to_string(),
                content: "Prequal L7 reverse proxy integration item".to_string(),
            })
            .await
            .expect("seed item creates");
        }
        let cfg = AppConfig {
            host: "127.0.0.1".to_string(),
            port: 0,
            allowed_origins: vec![],
            api_key: None,
            max_concurrency: 128,
            request_timeout_secs: 10,
        };
        let app = create_router(ItemRepo::from(mem), &cfg);
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("backend binds");
        let addr = listener.local_addr().expect("local_addr");
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (addr, handle)
    }

    #[tokio::test]
    async fn proxy_forwards_crud_and_search_end_to_end() {
        let (addr_a, h_a) = spawn_rust_api_backend(Some("Prequal Discovery Paper")).await;
        let (addr_b, h_b) = spawn_rust_api_backend(Some("Prequal Discovery Paper")).await;

        let config = PrequalConfig {
            host: "127.0.0.1".to_string(),
            port: 0,
            upstreams: vec![format!("http://{addr_a}"), format!("http://{addr_b}")],
            ..PrequalConfig::default()
        };
        let balancer = PrequalBalancer::start(&config)
            .await
            .expect("balancer starts");

        let proxy_listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("proxy binds");
        let proxy_addr = proxy_listener.local_addr().expect("proxy addr");
        let proxy_app = create_proxy_router(Arc::clone(&balancer));
        let proxy_handle = tokio::spawn(async move {
            let _ = axum::serve(proxy_listener, proxy_app).await;
        });

        let client: Client<HttpConnector, Body> =
            Client::builder(TokioExecutor::new()).build_http();

        // 1. Proxy health check
        let health_res = client
            .request(
                hyper::Request::get(format!("http://{proxy_addr}/health"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("health succeeds");
        assert_eq!(health_res.status(), StatusCode::OK);
        let health_bytes = health_res
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes();
        let health_json: Value = serde_json::from_slice(&health_bytes).unwrap();
        assert_eq!(health_json["status"], "ok");
        assert_eq!(health_json["upstreams"], 2);

        // 2. Forward POST /api/items
        let create_res = client
            .request(
                hyper::Request::post(format!("http://{proxy_addr}/api/items"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        r#"{"title":"Created via Proxy","content":"Forwarded end-to-end"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .expect("POST forwards");
        assert_eq!(create_res.status(), StatusCode::CREATED);
        assert!(create_res.headers().contains_key(&HEADER_PREQUAL_UPSTREAM));

        // 3. Forward GET /api/items/search?q=prequal
        let search_res = client
            .request(
                hyper::Request::get(format!("http://{proxy_addr}/api/items/search?q=prequal"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("search forwards");
        assert_eq!(search_res.status(), StatusCode::OK);
        assert!(search_res.headers().contains_key(&HEADER_PREQUAL_UPSTREAM));
        let search_bytes = search_res
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes();
        let hits: Value = serde_json::from_slice(&search_bytes).unwrap();
        assert!(!hits.as_array().expect("search array").is_empty());

        // 4. Verify RAII RIF guards released cleanly
        assert_eq!(balancer.local_rif_snapshot(), vec![0, 0]);

        balancer.stop();
        proxy_handle.abort();
        h_a.abort();
        h_b.abort();
    }

    #[tokio::test]
    async fn proxy_returns_bad_gateway_and_releases_rif_when_upstream_down() {
        let closed_listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("ephemeral binds");
        let closed_addr = closed_listener.local_addr().expect("closed addr");
        drop(closed_listener);

        let config = PrequalConfig {
            host: "127.0.0.1".to_string(),
            port: 0,
            upstreams: vec![format!("http://{closed_addr}")],
            ..PrequalConfig::default()
        };
        let balancer = PrequalBalancer::start(&config)
            .await
            .expect("balancer starts with offline upstream");

        let proxy_listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("proxy binds");
        let proxy_addr = proxy_listener.local_addr().expect("proxy addr");
        let proxy_app = create_proxy_router(Arc::clone(&balancer));
        let proxy_handle = tokio::spawn(async move {
            let _ = axum::serve(proxy_listener, proxy_app).await;
        });

        let client: Client<HttpConnector, Body> =
            Client::builder(TokioExecutor::new()).build_http();
        let res = client
            .request(
                hyper::Request::get(format!("http://{proxy_addr}/api/items"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("proxy responds cleanly even when upstream closed");
        assert_eq!(res.status(), StatusCode::BAD_GATEWAY);
        assert_eq!(balancer.local_rif_snapshot(), vec![0]);

        balancer.stop();
        proxy_handle.abort();
    }
}
