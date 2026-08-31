//! DRAM / filesystem-backed context tiering.

use relayrs::config::ContextConfig;
use relayrs::context::{BlockKind, ContextStore, MemoryBlock};
use relayrs::observe::Metrics;
use relayrs::AgentId;
use std::sync::Arc;
use tempfile::tempdir;

fn store_with_quota(hot: usize) -> (ContextStore, tempfile::TempDir) {
    let dir = tempdir().unwrap();
    let cfg = ContextConfig {
        cold_dir: dir.path().to_path_buf(),
        hot_quota_per_agent_bytes: hot,
        ..Default::default()
    };
    (
        ContextStore::open(cfg, Arc::new(Metrics::new())).unwrap(),
        dir,
    )
}

#[test]
fn dozens_of_agents_accounted() {
    let (store, _dir) = store_with_quota(64 * 1024);
    for i in 1..=48 {
        let agent = AgentId(i);
        store
            .insert(MemoryBlock::new(agent, BlockKind::Core, vec![1; 128]))
            .unwrap();
        store
            .insert(MemoryBlock::new(agent, BlockKind::Archival, vec![2; 256]))
            .unwrap();
        store
            .insert(MemoryBlock::new(agent, BlockKind::Recall, vec![3; 256]))
            .unwrap();
    }
    assert_eq!(store.agent_count(), 48);
    assert!(store.global_hot_bytes() > 0);
    assert!(store.global_cold_bytes() > 0);
    let s = store.stats(AgentId(1));
    assert_eq!(s.blocks_hot, 2); // core + recall
    assert_eq!(s.blocks_cold, 1);
}

#[test]
fn retrieve_promotes_archival() {
    let (store, _dir) = store_with_quota(8 * 1024);
    let agent = AgentId(3);
    store
        .insert(MemoryBlock::new(
            agent,
            BlockKind::Archival,
            b"the secret fact lives here".to_vec(),
        ))
        .unwrap();
    let hits = store.retrieve(agent, b"secret fact").unwrap();
    assert_eq!(hits.len(), 1);
    assert!(store.stats(agent).promotions >= 1);
}

#[test]
fn lru_eviction_under_quota() {
    let (store, _dir) = store_with_quota(1024);
    let agent = AgentId(4);
    for i in 0..20 {
        store
            .insert(MemoryBlock::new(agent, BlockKind::Recall, vec![i; 200]))
            .unwrap();
    }
    let stats = store.stats(agent);
    assert!(stats.evictions >= 1);
    assert!(stats.hot_bytes <= 1024);
}
