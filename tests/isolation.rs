//! Seccomp compile + fallback.

use relayrs::config::IsolationMode;
use relayrs::isolation::{apply_current_thread, compile_filter, IsolationStatus};

#[test]
fn bpf_programs_compile() {
    compile_filter(IsolationMode::DenyDangerous).unwrap();
    compile_filter(IsolationMode::Allowlist).unwrap();
}

#[test]
fn apply_never_panics() {
    let off = apply_current_thread(IsolationMode::Off);
    assert_eq!(off.status, IsolationStatus::Disabled);
    let report = apply_current_thread(IsolationMode::DenyDangerous);
    assert!(
        report.status == IsolationStatus::Applied || report.status == IsolationStatus::Fallback
    );
}
