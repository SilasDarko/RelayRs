//! Shared-memory transport vs Unix-socket baseline.

use relayrs::config::TransportConfig;
use relayrs::observe::Metrics;
use relayrs::transport::{socket_baseline, Envelope, ShmMesh, ShmQueue};
use relayrs::{AgentId, MsgId};
use std::os::unix::net::UnixStream;
use std::sync::Arc;
use std::time::Duration;

fn env(id: u64, payload: &[u8]) -> Envelope {
    Envelope {
        msg_id: MsgId::from_raw(id),
        seq: 0,
        src: AgentId(1),
        dst: AgentId(2),
        payload: payload.to_vec(),
    }
}

#[test]
fn spsc_round_trip_and_sequence() {
    let q =
        ShmQueue::create_anonymous(&TransportConfig::default(), Arc::new(Metrics::new())).unwrap();
    for i in 0..16u64 {
        q.push(&env(i + 1, &[i as u8]), 1_000_000).unwrap();
    }
    for i in 0..16u64 {
        let got = q.pop().expect("slot");
        assert_eq!(got.seq, i);
        assert_eq!(got.payload, vec![i as u8]);
        assert_eq!(got.msg_id.0, i + 1);
    }
    assert!(q.pop().is_none());
    let stats = q.stats();
    assert_eq!(stats.enqueue_ok, 16);
    assert_eq!(stats.dequeue_ok, 16);
    assert_eq!(stats.depth, 0);
}

#[test]
fn backpressure_on_full_queue() {
    let cfg = TransportConfig {
        slots_per_queue: 8,
        slot_bytes: 128,
        ..Default::default()
    };
    let q = ShmQueue::create_anonymous(&cfg, Arc::new(Metrics::new())).unwrap();
    for i in 0..8 {
        q.push(&env(i + 1, b"x"), 0).unwrap();
    }
    let err = q.push(&env(99, b"y"), 0).unwrap_err();
    match err {
        relayrs::Error::Backpressure { .. } => {}
        other => panic!("expected backpressure, got {other}"),
    }
    assert!(q.stats().dropped >= 1);
}

#[test]
fn mesh_delivers_to_inbox() {
    let mesh = ShmMesh::new(4, &TransportConfig::default(), Arc::new(Metrics::new())).unwrap();
    mesh.send(env(1, b"ping")).unwrap();
    let got = mesh.recv(AgentId(2), Duration::from_millis(200)).unwrap();
    assert_eq!(got.payload, b"ping");
}

#[test]
fn socket_baseline_round_trip() {
    let (mut a, mut b) = UnixStream::pair().unwrap();
    let sent = env(7, b"socket");
    socket_baseline::send(&mut a, &sent).unwrap();
    let got = socket_baseline::recv(&mut b).unwrap();
    assert_eq!(got.payload, b"socket");
    assert_eq!(got.msg_id.0, 7);
}

#[test]
fn file_backed_open_sees_producer_writes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ring.bin");
    let cfg = TransportConfig {
        slot_bytes: 128,
        slots_per_queue: 16,
        ..Default::default()
    };
    let prod = ShmQueue::create_file(&path, &cfg, Arc::new(Metrics::new())).unwrap();
    let cons = ShmQueue::open_file(&path, &cfg, Arc::new(Metrics::new())).unwrap();
    prod.push(&env(1, b"ipc"), 1_000_000).unwrap();
    let got = cons.pop().expect("cross-map pop");
    assert_eq!(got.payload, b"ipc");
}
