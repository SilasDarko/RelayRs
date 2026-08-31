//! Structured tracing helpers and in-process metrics.
//!
//! Per-stage latency is stored as an HDR histogram protected by a mutex.
//! Counters are atomics so the hot path does not take the histogram lock
//! except when recording a duration.

use hdrhistogram::Histogram;
use parking_lot::Mutex;
use serde::Serialize;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tracing_subscriber::{fmt, EnvFilter};

pub fn init_tracing(json: bool) {
    init_tracing_with("info", json);
}

pub fn init_tracing_with(default_filter: &str, json: bool) {
    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(default_filter));
    let builder = fmt().with_env_filter(filter).with_target(true);
    if json {
        let _ = builder.json().try_init();
    } else {
        let _ = builder.try_init();
    }
}

pub struct Metrics {
    stages: Mutex<BTreeMap<String, Histogram<u64>>>,
    pub sandbox_invocations: AtomicU64,
    pub sandbox_fuel_traps: AtomicU64,
    pub context_promotions: AtomicU64,
    pub context_evictions: AtomicU64,
    pub context_retrievals: AtomicU64,
    pub transport_enqueue: AtomicU64,
    pub transport_dequeue: AtomicU64,
    pub transport_blocked_ns: AtomicU64,
    pub transport_dropped: AtomicU64,
    pub infer_calls: AtomicU64,
    pub ticks: AtomicU64,
    pub replay_events: AtomicU64,
}

impl Metrics {
    pub fn new() -> Self {
        Self {
            stages: Mutex::new(BTreeMap::new()),
            sandbox_invocations: AtomicU64::new(0),
            sandbox_fuel_traps: AtomicU64::new(0),
            context_promotions: AtomicU64::new(0),
            context_evictions: AtomicU64::new(0),
            context_retrievals: AtomicU64::new(0),
            transport_enqueue: AtomicU64::new(0),
            transport_dequeue: AtomicU64::new(0),
            transport_blocked_ns: AtomicU64::new(0),
            transport_dropped: AtomicU64::new(0),
            infer_calls: AtomicU64::new(0),
            ticks: AtomicU64::new(0),
            replay_events: AtomicU64::new(0),
        }
    }

    pub fn record_stage(&self, name: &str, nanos: u64) {
        let mut stages = self.stages.lock();
        let hist = stages.entry(name.to_string()).or_insert_with(|| {
            Histogram::new_with_bounds(1, 60_000_000_000, 3).expect("histogram bounds")
        });
        let _ = hist.record(nanos.max(1));
    }

    pub fn snapshot(&self) -> MetricsSnapshot {
        let stages = self.stages.lock();
        let mut stage_snaps = BTreeMap::new();
        for (name, hist) in stages.iter() {
            stage_snaps.insert(
                name.clone(),
                StageSnapshot {
                    count: hist.len(),
                    p50_ns: percentile(hist, 50.0),
                    p95_ns: percentile(hist, 95.0),
                    p99_ns: percentile(hist, 99.0),
                    max_ns: hist.max(),
                    mean_ns: hist.mean(),
                },
            );
        }
        MetricsSnapshot {
            stages: stage_snaps,
            sandbox_invocations: self.sandbox_invocations.load(Ordering::Relaxed),
            sandbox_fuel_traps: self.sandbox_fuel_traps.load(Ordering::Relaxed),
            context_promotions: self.context_promotions.load(Ordering::Relaxed),
            context_evictions: self.context_evictions.load(Ordering::Relaxed),
            context_retrievals: self.context_retrievals.load(Ordering::Relaxed),
            transport_enqueue: self.transport_enqueue.load(Ordering::Relaxed),
            transport_dequeue: self.transport_dequeue.load(Ordering::Relaxed),
            transport_blocked_ns: self.transport_blocked_ns.load(Ordering::Relaxed),
            transport_dropped: self.transport_dropped.load(Ordering::Relaxed),
            infer_calls: self.infer_calls.load(Ordering::Relaxed),
            ticks: self.ticks.load(Ordering::Relaxed),
            replay_events: self.replay_events.load(Ordering::Relaxed),
        }
    }
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

fn percentile(hist: &Histogram<u64>, q: f64) -> u64 {
    if hist.is_empty() {
        0
    } else {
        hist.value_at_percentile(q)
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct StageSnapshot {
    pub count: u64,
    pub p50_ns: u64,
    pub p95_ns: u64,
    pub p99_ns: u64,
    pub max_ns: u64,
    pub mean_ns: f64,
}

#[derive(Clone, Debug, Serialize)]
pub struct MetricsSnapshot {
    pub stages: BTreeMap<String, StageSnapshot>,
    pub sandbox_invocations: u64,
    pub sandbox_fuel_traps: u64,
    pub context_promotions: u64,
    pub context_evictions: u64,
    pub context_retrievals: u64,
    pub transport_enqueue: u64,
    pub transport_dequeue: u64,
    pub transport_blocked_ns: u64,
    pub transport_dropped: u64,
    pub infer_calls: u64,
    pub ticks: u64,
    pub replay_events: u64,
}

impl MetricsSnapshot {
    pub fn render(&self) -> String {
        serde_json::to_string_pretty(self).unwrap_or_else(|_| "{}".into())
    }
}

pub fn rss_bytes() -> u64 {
    let Ok(status) = std::fs::read_to_string("/proc/self/status") else {
        return 0;
    };
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            let kb: u64 = rest
                .split_whitespace()
                .next()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
            return kb * 1024;
        }
    }
    0
}

/// Serve a blocking JSON snapshot on `bind` (e.g. `127.0.0.1:43181`).
/// Runs until the listener errors; intended for `relayrs run --metrics-bind`.
pub fn serve_metrics(bind: &str, metrics: Arc<Metrics>) -> std::io::Result<()> {
    let listener = std::net::TcpListener::bind(bind)?;
    tracing::info!(%bind, "metrics endpoint listening");
    for incoming in listener.incoming() {
        let Ok(mut stream) = incoming else { continue };
        let body = metrics.snapshot().render();
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        );
        let _ = std::io::Write::write_all(&mut stream, resp.as_bytes());
    }
    Ok(())
}
