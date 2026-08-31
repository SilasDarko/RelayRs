//! Shared histogram helpers for the validation suite.

use hdrhistogram::Histogram;
use serde::Serialize;

#[derive(Clone, Debug, Serialize)]
pub struct Percentiles {
    pub count: u64,
    pub p50_ns: u64,
    pub p95_ns: u64,
    pub p99_ns: u64,
    pub mean_ns: f64,
    pub min_ns: u64,
    pub max_ns: u64,
}

impl Percentiles {
    pub fn from_hist(h: &Histogram<u64>) -> Self {
        if h.is_empty() {
            return Self {
                count: 0,
                p50_ns: 0,
                p95_ns: 0,
                p99_ns: 0,
                mean_ns: 0.0,
                min_ns: 0,
                max_ns: 0,
            };
        }
        Self {
            count: h.len(),
            p50_ns: h.value_at_percentile(50.0),
            p95_ns: h.value_at_percentile(95.0),
            p99_ns: h.value_at_percentile(99.0),
            mean_ns: h.mean(),
            min_ns: h.min(),
            max_ns: h.max(),
        }
    }

    pub fn p50_us(&self) -> f64 {
        self.p50_ns as f64 / 1_000.0
    }
    pub fn p95_us(&self) -> f64 {
        self.p95_ns as f64 / 1_000.0
    }
    pub fn p99_us(&self) -> f64 {
        self.p99_ns as f64 / 1_000.0
    }
}

pub fn hist() -> Histogram<u64> {
    Histogram::new_with_bounds(1, 60_000_000_000, 3).expect("hist")
}

pub fn record(h: &mut Histogram<u64>, ns: u64) {
    let _ = h.record(ns.max(1));
}
