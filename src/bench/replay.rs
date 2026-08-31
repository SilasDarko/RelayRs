//! Replay by event count. Virtual duration is reported separately and is
//! not the headline metric.

use crate::config::ReplayMode;
use crate::error::Result;
use crate::observe::Metrics;
use crate::replay::{self, event_fingerprint, journal_sha256, read_journal, synthesize_n_events};
use serde::Serialize;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Clone, Debug, Serialize)]
pub struct ReplayReport {
    pub by_event_count: Vec<EventCountRow>,
    pub virtual_48h_reference: VirtualRef,
    pub notes: Vec<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct EventCountRow {
    pub target_events: u64,
    pub actual_events: usize,
    pub journal_bytes: u64,
    pub journal_sha256: String,
    pub fingerprint: u64,
    pub fingerprint_repeat_match: bool,
    pub mismatches: usize,
    pub wall_sec: f64,
    pub events_per_sec: f64,
    pub virt_span_ns: u64,
    pub virt_span_hours: f64,
}

#[derive(Clone, Debug, Serialize)]
pub struct VirtualRef {
    pub description: &'static str,
    pub agents: u32,
    pub virt_hours: f64,
    pub tick_every_sec: u64,
    pub events: usize,
    pub wall_sec: f64,
    pub events_per_sec: f64,
}

pub fn run() -> Result<ReplayReport> {
    let mut rows = Vec::new();
    for n in [10_000u64, 100_000, 250_000, 1_000_000] {
        eprintln!("[replay] {n} events…");
        match bench_n(n) {
            Ok(row) => rows.push(row),
            Err(e) => {
                tracing::warn!(error = %e, events = n, "event-count replay skipped");
            }
        }
    }
    eprintln!("[replay] 48h virtual-time journal (reference only)…");
    let vref = virtual_48h()?;
    Ok(ReplayReport {
        by_event_count: rows,
        virtual_48h_reference: vref,
        notes: vec![
            "Replay walks a postcard journal in Inject mode. It does not re-execute Wasm or call a model.".into(),
            "Virtual-time span is a field in the journal, not wall time of a live session.".into(),
            "Do not describe this as 'replayed a 48-hour session in X seconds' without saying the timeline is synthetic and sleeps are skipped.".into(),
            "A defensible headline is event count, journal size, events/sec, and checksum match.".into(),
        ],
    })
}

fn bench_n(n: u64) -> Result<EventCountRow> {
    let path = std::env::temp_dir().join(format!("relayrs-ev-{n}-{}.journal", std::process::id()));
    let syn = synthesize_n_events(&path, 8, n, Duration::from_millis(1))?;
    let sha = journal_sha256(&path)?;
    let events = read_journal(&path)?;
    let fp1 = event_fingerprint(&events);
    let t0 = Instant::now();
    let report = replay::replay(&path, ReplayMode::Inject, Arc::new(Metrics::new()))?;
    let wall = t0.elapsed().as_secs_f64();
    let events2 = read_journal(&path)?;
    let fp2 = event_fingerprint(&events2);
    let _ = std::fs::remove_file(&path);
    Ok(EventCountRow {
        target_events: n,
        actual_events: report.events,
        journal_bytes: syn.bytes,
        journal_sha256: sha,
        fingerprint: fp1,
        fingerprint_repeat_match: fp1 == fp2,
        mismatches: report.mismatches.len(),
        wall_sec: wall,
        events_per_sec: if wall > 0.0 {
            report.events as f64 / wall
        } else {
            0.0
        },
        virt_span_ns: report.virt_span_ns,
        virt_span_hours: report.virt_span_ns as f64 / 1e9 / 3600.0,
    })
}

fn virtual_48h() -> Result<VirtualRef> {
    let path = std::env::temp_dir().join(format!("relayrs-v48h-{}.journal", std::process::id()));
    replay::synthesize_session(
        &path,
        8,
        Duration::from_secs(48 * 3600),
        Duration::from_secs(30),
    )?;
    let t0 = Instant::now();
    let report = replay::replay(&path, ReplayMode::Inject, Arc::new(Metrics::new()))?;
    let wall = t0.elapsed().as_secs_f64();
    let _ = std::fs::remove_file(&path);
    Ok(VirtualRef {
        description: "Synthetic journal: 8 agents, 48 virtual hours, 1 tick / 30 virtual seconds. Not a live 48-hour workload.",
        agents: 8,
        virt_hours: report.virt_span_ns as f64 / 1e9 / 3600.0,
        tick_every_sec: 30,
        events: report.events,
        wall_sec: wall,
        events_per_sec: if wall > 0.0 {
            report.events as f64 / wall
        } else {
            0.0
        },
    })
}
