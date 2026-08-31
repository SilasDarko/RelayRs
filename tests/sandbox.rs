//! Integration tests for the Wasmtime sandbox.

use relayrs::config::{IsolationMode, SandboxConfig};
use relayrs::observe::Metrics;
use relayrs::sandbox::{invoke_with_caps, Capabilities, Sandbox, ToolRequest};
use relayrs::AgentId;
use std::sync::Arc;

fn sandbox(mode: IsolationMode) -> Sandbox {
    Sandbox::new(SandboxConfig::default(), mode, Arc::new(Metrics::new())).unwrap()
}

#[test]
fn echo_tool_round_trips() {
    let sb = sandbox(IsolationMode::Off);
    let result = sb
        .invoke(&ToolRequest {
            agent: AgentId(1),
            tool: "echo".into(),
            input: b"hello".to_vec(),
            caps: Capabilities::tool_default(),
        })
        .unwrap();
    assert_eq!(result.output, b"hello");
    assert_eq!(result.logs, vec![b"hello".to_vec()]);
    assert!(result.fuel_remaining.unwrap() < 5_000_000);
}

#[test]
fn denied_capability_fails() {
    let sb = sandbox(IsolationMode::Off);
    let err = invoke_with_caps(&sb, Capabilities::none(), b"x").unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("capability") || msg.contains("denied") || msg.contains("-1"),
        "unexpected error: {msg}"
    );
}

#[test]
fn instantiate_ns_is_finite() {
    let sb = sandbox(IsolationMode::Off);
    let ns = sb.instantiate_ns().unwrap();
    assert!(ns > 0);
    assert!(ns < 1_000_000_000, "cold start {ns} ns looks stuck");
}

#[test]
fn seccomp_worker_does_not_break_control_plane() {
    let sb = sandbox(IsolationMode::DenyDangerous);
    let result = sb
        .invoke(&ToolRequest {
            agent: AgentId(1),
            tool: "echo".into(),
            input: b"iso".to_vec(),
            caps: Capabilities::tool_default(),
        })
        .unwrap();
    assert_eq!(result.output, b"iso");
    // Control plane can still touch the filesystem after the invoke.
    std::fs::write(std::env::temp_dir().join("relayrs-iso-check"), b"ok").unwrap();
}
