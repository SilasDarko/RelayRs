//! DRAM hit, cold-tier read, promote, evict — named separately.

use super::env::{self, StorageInfo};
use super::stats::{hist, record, Percentiles};
use crate::config::ContextConfig;
use crate::context::{BlockKind, ContextStore, MemoryBlock};
use crate::error::Result;
use crate::ids::AgentId;
use crate::observe::Metrics;
use serde::Serialize;
use std::sync::Arc;
use std::time::Instant;

#[derive(Clone, Debug, Serialize)]
pub struct TieringReport {
    pub storage: StorageInfo,
    pub storage_is_nvme: bool,
    pub storage_label: String,
    pub dram_hit: Op,
    pub cold_sequential: Op,
    pub cold_random: Op,
    pub promote: Op,
    pub evict: Op,
    pub promotions: u64,
    pub evictions: u64,
    pub hot_bytes: u64,
    pub cold_bytes: u64,
    pub notes: Vec<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct Op {
    pub name: &'static str,
    pub what: &'static str,
    pub count: u32,
    pub latencies: Percentiles,
    pub ops_per_sec: f64,
}

pub fn run() -> Result<TieringReport> {
    let dir = std::env::current_dir()
        .unwrap_or_else(|_| std::env::temp_dir())
        .join(".relayrs/bench-cold");
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir)?;
    let storage = env::detect_storage(&dir);
    let is_nvme = storage.classified_as == "nvme";
    let label = storage.classified_as.clone();

    let mut cfg = ContextConfig::default();
    cfg.cold_dir = dir;
    cfg.hot_quota_per_agent_bytes = 32 * 1024;
    cfg.fsync = false;
    let metrics = Arc::new(Metrics::new());
    let store = ContextStore::open(cfg, metrics)?;
    let agent = AgentId(1);

    // DRAM hit: one recall block that stays hot.
    let hot_id = store.insert(MemoryBlock::new(
        agent,
        BlockKind::Core,
        vec![1u8; 512],
    ))?;
    let _ = store.get(agent, hot_id)?;
    let dram = time_op(8_000, || {
        store.get(agent, hot_id).map(|_| ())
    })?;

    // Sequential cold: archival blocks, first get is cold+promote.
    let mut cold_ids = Vec::new();
    for i in 0..256 {
        let id = store.insert(MemoryBlock::new(
            agent,
            BlockKind::Archival,
            {
                let mut b = vec![2u8; 1024];
                b[0..8].copy_from_slice(&(i as u64).to_le_bytes());
                b
            },
        ))?;
        cold_ids.push(id);
    }
    let seq = time_op(cold_ids.len() as u32, || {
        static IDX: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        // Can't use static across runs cleanly; use a cell instead.
        let _ = IDX;
        Ok(())
    });
    let _ = seq;
    let mut seq_h = hist();
    let t_seq0 = Instant::now();
    for id in &cold_ids {
        let t0 = Instant::now();
        let _ = store.get(agent, *id)?;
        record(&mut seq_h, t0.elapsed().as_nanos() as u64);
    }
    let seq_wall = t_seq0.elapsed().as_secs_f64().max(1e-9);
    let sequential = Op {
        name: "filesystem sequential cold get",
        what: "get() of archival blocks in insert order. Each call reads the cold log and promotes into DRAM (and may evict under quota).",
        count: cold_ids.len() as u32,
        latencies: Percentiles::from_hist(&seq_h),
        ops_per_sec: cold_ids.len() as f64 / seq_wall,
    };

    // Fresh store for random cold so we don't measure already-hot blocks.
    let dir2 = std::env::current_dir()
        .unwrap_or_else(|_| std::env::temp_dir())
        .join(".relayrs/bench-cold-rand");
    let _ = std::fs::remove_dir_all(&dir2);
    std::fs::create_dir_all(&dir2)?;
    let mut cfg2 = ContextConfig::default();
    cfg2.cold_dir = dir2;
    cfg2.hot_quota_per_agent_bytes = 32 * 1024;
    let store2 = ContextStore::open(cfg2, Arc::new(Metrics::new()))?;
    let mut ids2 = Vec::new();
    for i in 0..256 {
        ids2.push(store2.insert(MemoryBlock::new(
            agent,
            BlockKind::Archival,
            vec![(i % 251) as u8; 1024],
        ))?);
    }
    // LCG shuffle
    let mut order: Vec<usize> = (0..ids2.len()).collect();
    let mut s = 0x9E3779B97F4A7C15u64;
    for i in (1..order.len()).rev() {
        s = s.wrapping_mul(6364136223846793005).wrapping_add(1);
        let j = (s as usize) % (i + 1);
        order.swap(i, j);
    }
    let mut rnd_h = hist();
    let t_r0 = Instant::now();
    for i in order {
        let t0 = Instant::now();
        let _ = store2.get(agent, ids2[i])?;
        record(&mut rnd_h, t0.elapsed().as_nanos() as u64);
    }
    let rnd_wall = t_r0.elapsed().as_secs_f64().max(1e-9);
    let random = Op {
        name: "filesystem random cold get",
        what: "get() of archival blocks in shuffled order on a fresh cold log.",
        count: ids2.len() as u32,
        latencies: Percentiles::from_hist(&rnd_h),
        ops_per_sec: ids2.len() as f64 / rnd_wall,
    };

    // Promote: insert archival, time get() which is the promotion path.
    let mut promo_h = hist();
    let t_p0 = Instant::now();
    let promo_n = 128u32;
    for i in 0..promo_n {
        let id = store.insert(MemoryBlock::new(
            agent,
            BlockKind::Archival,
            vec![9u8; 256 + (i as usize % 17)],
        ))?;
        let t0 = Instant::now();
        let _ = store.get(agent, id)?;
        record(&mut promo_h, t0.elapsed().as_nanos() as u64);
    }
    let promo_wall = t_p0.elapsed().as_secs_f64().max(1e-9);
    let promote = Op {
        name: "promotion cold→hot",
        what: "insert archival then get(); the get() is the promotion.",
        count: promo_n,
        latencies: Percentiles::from_hist(&promo_h),
        ops_per_sec: promo_n as f64 / promo_wall,
    };

    // Evict: insert recall larger than quota.
    let mut ev_h = hist();
    let t_e0 = Instant::now();
    let ev_n = 256u32;
    for i in 0..ev_n {
        let t0 = Instant::now();
        store.insert(MemoryBlock::new(
            agent,
            BlockKind::Recall,
            vec![(i % 200) as u8; 1024],
        ))?;
        record(&mut ev_h, t0.elapsed().as_nanos() as u64);
    }
    let ev_wall = t_e0.elapsed().as_secs_f64().max(1e-9);
    let evict = Op {
        name: "admit-hot under quota (eviction path)",
        what: "insert 1 KiB recall blocks against a 32 KiB hot quota. After the working set fills, each insert evicts to the cold log.",
        count: ev_n,
        latencies: Percentiles::from_hist(&ev_h),
        ops_per_sec: ev_n as f64 / ev_wall,
    };

    let dram_hit = Op {
        name: "DRAM hit",
        what: "repeated get() of a core block that never leaves DRAM.",
        count: 8_000,
        latencies: dram,
        ops_per_sec: 8_000.0 / 1.0, // replaced below
    };
    let dram_hit = {
        let mut d = dram_hit;
        let mean = d.latencies.mean_ns.max(1.0);
        d.ops_per_sec = 1_000_000_000.0 / mean;
        d
    };

    let stats = store.stats(agent);
    Ok(TieringReport {
        storage,
        storage_is_nvme: is_nvme,
        storage_label: label.clone(),
        dram_hit,
        cold_sequential: sequential,
        cold_random: random,
        promote,
        evict,
        promotions: stats.promotions,
        evictions: stats.evictions,
        hot_bytes: store.global_hot_bytes(),
        cold_bytes: store.global_cold_bytes(),
        notes: vec![
            format!("Cold tier path was classified as `{label}`, not assumed to be NVMe."),
            "fsync is off (ContextConfig default for benches), so persist latency is buffered writes.".into(),
            "Sequential/random cold gets include promotion into DRAM and possible eviction; they are not raw pread() microbenchmarks.".into(),
        ],
    })
}

fn time_op(n: u32, mut f: impl FnMut() -> Result<()>) -> Result<Percentiles> {
    let mut h = hist();
    for _ in 0..n {
        let t0 = Instant::now();
        f()?;
        record(&mut h, t0.elapsed().as_nanos() as u64);
    }
    Ok(Percentiles::from_hist(&h))
}
