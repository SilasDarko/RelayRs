//! End-to-end in-process runtime.

use relayrs::config::{IsolationMode, RuntimeConfig};
use relayrs::observe::rss_bytes;
use relayrs::runtime::{AgentSpec, Runtime};
use tempfile::tempdir;

#[test]
fn eight_agents_produce_a_journal() {
    let dir = tempdir().unwrap();
    let mut cfg = RuntimeConfig::default();
    cfg.context.max_agents = 8;
    cfg.context.cold_dir = dir.path().join("cold");
    cfg.replay.journal_path = dir.path().join("run.journal");
    cfg.isolation.mode = IsolationMode::Off;
    let rt = Runtime::bootstrap(cfg).unwrap();
    for i in 0..8 {
        rt.spawn(AgentSpec {
            name: format!("a{i}"),
            persona: format!("persona {i}").into_bytes(),
        })
        .unwrap();
    }
    let report = rt.run(5).unwrap();
    assert_eq!(report.agents, 8);
    assert_eq!(report.ticks, 40);
    assert!(std::path::Path::new(&report.journal).exists());
    assert!(report.metrics.ticks >= 40);
    assert!(rss_bytes() > 0);
}
