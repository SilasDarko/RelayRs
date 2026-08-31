//! Journal record / replay.

use relayrs::config::ReplayMode;
use relayrs::observe::Metrics;
use relayrs::replay::{read_journal, replay, synthesize_session, TraceEvent};
use std::sync::Arc;
use std::time::Duration;
use tempfile::tempdir;

#[test]
fn synthesized_48_minute_session_replays() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("session.journal");
    let ticks = synthesize_session(
        &path,
        4,
        Duration::from_secs(48 * 60),
        Duration::from_secs(30),
    )
    .unwrap();
    assert!(ticks > 0);
    let events = read_journal(&path).unwrap();
    assert!(matches!(
        events.first(),
        Some(TraceEvent::SessionStart { .. })
    ));
    assert!(events
        .iter()
        .any(|e| matches!(e, TraceEvent::Sampling { .. })));
    assert!(events
        .iter()
        .any(|e| matches!(e, TraceEvent::ToolInvoke { .. })));
    assert!(events
        .iter()
        .any(|e| matches!(e, TraceEvent::Message { .. })));
    assert!(events
        .iter()
        .any(|e| matches!(e, TraceEvent::Retrieval { .. })));
    let report = replay(&path, ReplayMode::Inject, Arc::new(Metrics::new())).unwrap();
    assert!(report.mismatches.is_empty());
    assert_eq!(report.events, events.len());
    assert!(report.wall_ns > 0);
}
