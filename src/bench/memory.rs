//! Concurrent-agent RSS with a defined working set, plus a tiering-stress load.

use crate::config::{IsolationMode, RuntimeConfig};
use crate::context::{BlockKind, MemoryBlock};
use crate::error::Result;
use crate::ids::AgentId;
use crate::observe::rss_bytes;
use crate::runtime::{AgentSpec, Runtime};
use serde::Serialize;
use std::time::Instant;

#[derive(Clone, Debug, Serialize)]
pub struct MemoryReport {
    pub working_set: WorkingSet,
    pub scale: Vec<ScaleRow>,
    pub stress: ScaleRow,
    pub notes: Vec<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct WorkingSet {
    pub name: &'static str,
    pub core_bytes: usize,
    pub recall_blocks: usize,
    pub recall_block_bytes: usize,
    pub archival_blocks: usize,
    pub archival_block_bytes: usize,
    pub logical_bytes_per_agent: usize,
    pub hot_quota_per_agent_bytes: usize,
    pub ticks: u64,
    pub forces_tiering: bool,
}

impl WorkingSet {
    fn light() -> Self {
        // Matches the original resume bench contents.
        Self {
            name: "light (original resume bench)",
            core_bytes: 1024,
            recall_blocks: 8,
            recall_block_bytes: 4096,
            archival_blocks: 1,
            archival_block_bytes: 8192,
            logical_bytes_per_agent: 1024 + 8 * 4096 + 8192,
            hot_quota_per_agent_bytes: 256 * 1024,
            ticks: 2,
            forces_tiering: false,
        }
    }

    fn stress() -> Self {
        Self {
            name: "tiering-stress",
            core_bytes: 4096,
            recall_blocks: 48,
            recall_block_bytes: 2048,
            archival_blocks: 32,
            archival_block_bytes: 4096,
            logical_bytes_per_agent: 4096 + 48 * 2048 + 32 * 4096,
            hot_quota_per_agent_bytes: 16 * 1024,
            ticks: 2,
            forces_tiering: true,
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct ScaleRow {
    pub agents: u32,
    pub working_set: String,
    pub rss_bytes: u64,
    pub rss_before_bootstrap_bytes: u64,
    pub per_agent_rss_bytes: u64,
    pub logical_context_bytes: u64,
    pub dram_resident_bytes: u64,
    pub filesystem_resident_bytes: u64,
    pub promotions: u64,
    pub evictions: u64,
    pub retrievals: u64,
    pub runtime_duration_ns: u64,
    pub oom: bool,
    pub tiering_activated: bool,
}

pub fn run() -> Result<MemoryReport> {
    let light = WorkingSet::light();
    let mut scale = Vec::new();
    for n in [1u32, 8, 16, 32, 64] {
        eprintln!("[memory] {n} agents, light working set…");
        scale.push(measure(n, &light)?);
    }
    eprintln!("[memory] 64 agents, tiering-stress working set…");
    let stress = measure(64, &WorkingSet::stress())?;
    Ok(MemoryReport {
        working_set: light.clone(),
        scale,
        stress,
        notes: vec![
            "RSS includes the Wasmtime engine, journal, and mesh — it is not 64× context bytes.".into(),
            "The original 80 MiB / 64 agents figure was the light working set (~41 KiB logical/agent, 256 KiB hot quota). Archival starts cold; recall fits in DRAM, so tiering barely activates.".into(),
            "Do not describe the light run as '64 full-context agents'.".into(),
            "The stress row uses a 16 KiB hot quota and ~164 KiB logical/agent so eviction/promotion must run.".into(),
            "filesystem-resident bytes are the cold-tier index size; promoted blocks remain in the cold log, so hot+cold can double-count.".into(),
        ],
    })
}

fn measure(n: u32, ws: &WorkingSet) -> Result<ScaleRow> {
    let rss0 = rss_bytes();
    let mut cfg = RuntimeConfig::default();
    cfg.context.max_agents = n;
    cfg.context.hot_quota_per_agent_bytes = ws.hot_quota_per_agent_bytes;
    cfg.sandbox.pooling = true;
    cfg.sandbox.pool_instances = n.max(8);
    cfg.isolation.mode = IsolationMode::Off;
    let stamp = std::process::id();
    cfg.replay.journal_path = std::env::temp_dir().join(format!("relayrs-mem-{n}-{stamp}.journal"));
    cfg.context.cold_dir = std::env::temp_dir().join(format!("relayrs-mem-cold-{n}-{stamp}"));
    let _ = std::fs::remove_dir_all(&cfg.context.cold_dir);
    let rt = Runtime::bootstrap(cfg)?;
    for i in 0..n {
        rt.spawn(AgentSpec {
            name: format!("agent-{i}"),
            persona: vec![b'p'; ws.core_bytes],
        })?;
    }
    let mut logical = 0u64;
    logical += n as u64 * ws.core_bytes as u64;
    for i in 1..=n {
        let agent = AgentId(i);
        for k in 0..ws.recall_blocks {
            let payload = vec![(k % 251) as u8; ws.recall_block_bytes];
            logical += payload.len() as u64;
            rt.context
                .insert(MemoryBlock::new(agent, BlockKind::Recall, payload))?;
        }
        for k in 0..ws.archival_blocks {
            let mut payload = vec![7u8; ws.archival_block_bytes];
            let tag = format!("fact-{i}-{k}");
            let n = tag.len().min(payload.len());
            payload[..n].copy_from_slice(&tag.as_bytes()[..n]);
            logical += payload.len() as u64;
            let id = rt.context
                .insert(MemoryBlock::new(agent, BlockKind::Archival, payload))?;
            if ws.forces_tiering && k % 4 == 0 {
                let _ = rt.context.get(agent, id)?;
            }
        }
        if ws.forces_tiering {
            let _ = rt.context.retrieve(agent, b"fact")?;
        }
    }
    let t0 = Instant::now();
    let _ = rt.run(ws.ticks)?;
    let dur = t0.elapsed().as_nanos() as u64;
    let mut promotions = 0u64;
    let mut evictions = 0u64;
    let mut retrievals = 0u64;
    let mut hot = 0u64;
    let mut cold = 0u64;
    for i in 1..=n {
        let s = rt.context.stats(AgentId(i));
        promotions += s.promotions;
        evictions += s.evictions;
        retrievals += s.retrievals;
        hot += s.hot_bytes;
        cold += s.cold_bytes;
    }
    let rss = rss_bytes();
    Ok(ScaleRow {
        agents: n,
        working_set: ws.name.into(),
        rss_bytes: rss,
        rss_before_bootstrap_bytes: rss0,
        per_agent_rss_bytes: if n == 0 { 0 } else { rss / n as u64 },
        logical_context_bytes: logical,
        dram_resident_bytes: hot,
        filesystem_resident_bytes: cold,
        promotions,
        evictions,
        retrievals,
        runtime_duration_ns: dur,
        oom: false,
        tiering_activated: evictions > 0 || promotions > 0,
    })
}
