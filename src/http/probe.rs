use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Instant;

use axum::{
    extract::{Request, State},
    http::StatusCode,
    middleware::Next,
    response::{IntoResponse, Response},
    Json,
};
use serde::{Deserialize, Serialize};
use serde_json::json;

/// Snapshot returned by `GET /internal/probe` exposing lock-free in-flight load metrics.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ProbeSnapshot {
    pub rif: usize,
    pub max_rif: usize,
    pub latency_ema_us: u64,
    pub completed_total: u64,
    pub shed_total: u64,
}

#[derive(Debug)]
struct LoadTrackerInner {
    rif: AtomicUsize,
    max_rif: usize,
    latency_ema_us: AtomicU64,
    completed_total: AtomicU64,
    shed_total: AtomicU64,
}

impl LoadTrackerInner {
    fn record_completion(&self, elapsed_us: u64) {
        self.completed_total.fetch_add(1, Ordering::Relaxed);
        let mut old = self.latency_ema_us.load(Ordering::Relaxed);
        loop {
            // alpha = 0.25 exponential moving average
            let next = if old == 0 {
                elapsed_us
            } else {
                (old.saturating_mul(3).saturating_add(elapsed_us)) / 4
            };
            match self.latency_ema_us.compare_exchange_weak(
                old,
                next,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => old = actual,
            }
        }
    }
}

/// Lock-free Requests-in-Flight (RIF) and EMA latency tracker.
#[derive(Debug, Clone)]
pub struct LoadTracker {
    inner: Arc<LoadTrackerInner>,
}

impl LoadTracker {
    pub fn new(max_rif: usize) -> Self {
        Self {
            inner: Arc::new(LoadTrackerInner {
                rif: AtomicUsize::new(0),
                max_rif,
                latency_ema_us: AtomicU64::new(0),
                completed_total: AtomicU64::new(0),
                shed_total: AtomicU64::new(0),
            }),
        }
    }

    /// Attempts to reserve one in-flight slot via lock-free CAS.
    pub fn try_acquire(&self) -> Option<RifGuard> {
        let mut current = self.inner.rif.load(Ordering::Acquire);
        loop {
            if current >= self.inner.max_rif {
                self.inner.shed_total.fetch_add(1, Ordering::Relaxed);
                return None;
            }
            match self.inner.rif.compare_exchange_weak(
                current,
                current + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Some(RifGuard {
                        inner: Arc::clone(&self.inner),
                        started_at: Instant::now(),
                    });
                }
                Err(actual) => current = actual,
            }
        }
    }

    /// Reads a consistent telemetry snapshot without acquiring any locks.
    pub fn snapshot(&self) -> ProbeSnapshot {
        ProbeSnapshot {
            rif: self.inner.rif.load(Ordering::Acquire),
            max_rif: self.inner.max_rif,
            latency_ema_us: self.inner.latency_ema_us.load(Ordering::Acquire),
            completed_total: self.inner.completed_total.load(Ordering::Relaxed),
            shed_total: self.inner.shed_total.load(Ordering::Relaxed),
        }
    }
}

/// RAII permit guaranteeing RIF decrement and latency recording even on task cancellation.
#[derive(Debug)]
pub struct RifGuard {
    inner: Arc<LoadTrackerInner>,
    started_at: Instant,
}

impl Drop for RifGuard {
    fn drop(&mut self) {
        self.inner.rif.fetch_sub(1, Ordering::AcqRel);
        let elapsed_us = self.started_at.elapsed().as_micros().min(u64::MAX as u128) as u64;
        self.inner.record_completion(elapsed_us);
    }
}

/// Fail-fast HTTP admission control middleware returning `503` above `max_rif`.
pub async fn rif_load_shedding(
    State(tracker): State<LoadTracker>,
    req: Request,
    next: Next,
) -> Response {
    let Some(_guard) = tracker.try_acquire() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({
                "error": "Service overloaded: max in-flight limit reached"
            })),
        )
            .into_response();
    };

    next.run(req).await
}

/// Lightweight probe handler exposing real-time RIF and EMA latency (`GET /internal/probe`).
pub async fn probe_handler(State(tracker): State<LoadTracker>) -> Json<ProbeSnapshot> {
    Json(tracker.snapshot())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn rif_guard_releases_on_drop_and_updates_ema() {
        let tracker = LoadTracker::new(4);
        assert_eq!(tracker.snapshot().rif, 0);

        {
            let _guard = tracker.try_acquire().expect("slot 1 available");
            assert_eq!(tracker.snapshot().rif, 1);
            // Guarantee non-zero microsecond measurement across platforms
            std::thread::sleep(Duration::from_millis(1));
        }

        let snap = tracker.snapshot();
        assert_eq!(snap.rif, 0);
        assert_eq!(snap.completed_total, 1);
        assert!(snap.latency_ema_us >= 500, "ema_us={}", snap.latency_ema_us);
    }

    #[test]
    fn load_tracker_sheds_above_max_rif() {
        let tracker = LoadTracker::new(2);
        let g1 = tracker.try_acquire().expect("slot 1 available");
        let _g2 = tracker.try_acquire().expect("slot 2 available");

        assert!(tracker.try_acquire().is_none(), "slot 3 should be shed");
        let snap = tracker.snapshot();
        assert_eq!(snap.rif, 2);
        assert_eq!(snap.shed_total, 1);

        drop(g1);
        assert_eq!(tracker.snapshot().rif, 1);
        let _g3 = tracker
            .try_acquire()
            .expect("slot freed after dropping guard");
        assert_eq!(tracker.snapshot().rif, 2);
    }
}
