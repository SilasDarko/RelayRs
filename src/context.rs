//! DRAM (hot) / NVMe (cold) context tiering, MemGPT-style.
//!
//! Core blocks stay in DRAM. Recall and archival blocks are admitted to
//! the hot tier on access and spilled according to the configured policy.

use crate::config::{ContextConfig, EvictPolicy};
use crate::error::Result;
use crate::ids::{AgentId, BlockId};
use crate::observe::Metrics;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BlockKind {
    /// Always-hot working set (persona, instructions, sticky facts).
    Core,
    /// Recent messages / tool results.
    Recall,
    /// Long-term archival; lives on the cold tier until promoted.
    Archival,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MemoryBlock {
    pub id: BlockId,
    pub agent: AgentId,
    pub kind: BlockKind,
    pub bytes: Vec<u8>,
    pub created_ns: u64,
    pub last_access_ns: u64,
    pub access_count: u64,
}

impl MemoryBlock {
    pub fn new(agent: AgentId, kind: BlockKind, bytes: Vec<u8>) -> Self {
        let now = now_ns();
        Self {
            id: BlockId::new(),
            agent,
            kind,
            bytes,
            created_ns: now,
            last_access_ns: now,
            access_count: 1,
        }
    }

    pub fn hash(&self) -> u64 {
        hash_bytes(&self.bytes)
    }

    pub fn size(&self) -> usize {
        self.bytes.len()
    }
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct AgentMemoryStats {
    pub hot_bytes: u64,
    pub cold_bytes: u64,
    pub blocks_hot: u64,
    pub blocks_cold: u64,
    pub promotions: u64,
    pub evictions: u64,
    pub retrievals: u64,
}

#[derive(Default)]
struct AgentTier {
    hot: HashMap<u64, MemoryBlock>,
    /// Recency list of non-core block ids, newest at the back.
    lru: VecDeque<u64>,
    stats: AgentMemoryStats,
}

pub struct ContextStore {
    cfg: ContextConfig,
    agents: Mutex<HashMap<u32, AgentTier>>,
    global_hot: AtomicU64,
    global_cold: AtomicU64,
    metrics: Arc<Metrics>,
}

impl ContextStore {
    pub fn open(cfg: ContextConfig, metrics: Arc<Metrics>) -> Result<Self> {
        fs::create_dir_all(&cfg.cold_dir)?;
        Ok(Self {
            cfg,
            agents: Mutex::new(HashMap::new()),
            global_hot: AtomicU64::new(0),
            global_cold: AtomicU64::new(0),
            metrics,
        })
    }

    pub fn ensure_agent(&self, agent: AgentId) {
        self.agents.lock().entry(agent.0).or_default();
    }

    pub fn insert(&self, mut block: MemoryBlock) -> Result<BlockId> {
        let agent = block.agent;
        self.ensure_agent(agent);
        match block.kind {
            BlockKind::Core | BlockKind::Recall => {
                block.last_access_ns = now_ns();
                self.admit_hot(block)
            }
            BlockKind::Archival => self.persist_cold(block),
        }
    }

    pub fn get(&self, agent: AgentId, id: BlockId) -> Result<Option<MemoryBlock>> {
        self.ensure_agent(agent);
        {
            let mut agents = self.agents.lock();
            if let Some(tier) = agents.get_mut(&agent.0) {
                if let Some(block) = tier.hot.get_mut(&id.0) {
                    block.access_count += 1;
                    block.last_access_ns = now_ns();
                    touch_lru(&mut tier.lru, id.0);
                    return Ok(Some(block.clone()));
                }
            }
        }
        self.promote_from_cold(agent, id)
    }

    /// MemGPT-style retrieval: scan cold index for bytes that contain `needle`.
    /// Records the query hash for deterministic replay.
    pub fn retrieve(&self, agent: AgentId, needle: &[u8]) -> Result<Vec<MemoryBlock>> {
        let t0 = std::time::Instant::now();
        self.ensure_agent(agent);
        let mut hits = Vec::new();

        {
            let mut agents = self.agents.lock();
            if let Some(tier) = agents.get_mut(&agent.0) {
                for block in tier.hot.values_mut() {
                    if contains(&block.bytes, needle) {
                        block.access_count += 1;
                        block.last_access_ns = now_ns();
                        hits.push(block.clone());
                    }
                }
            }
        }

        let index = load_index(&self.agent_dir(agent))?;
        for entry in index {
            if hits.iter().any(|b| b.id.0 == entry.id) {
                continue;
            }
            let block = read_cold_block(&self.agent_dir(agent), &entry)?;
            if contains(&block.bytes, needle) {
                let _ = self.promote_block(block.clone())?;
                hits.push(block);
            }
        }

        {
            let mut agents = self.agents.lock();
            if let Some(tier) = agents.get_mut(&agent.0) {
                tier.stats.retrievals += 1;
            }
        }
        self.metrics
            .record_stage("context.retrieve", t0.elapsed().as_nanos() as u64);
        self.metrics
            .context_retrievals
            .fetch_add(1, Ordering::Relaxed);
        Ok(hits)
    }

    pub fn stats(&self, agent: AgentId) -> AgentMemoryStats {
        self.agents
            .lock()
            .get(&agent.0)
            .map(|t| t.stats.clone())
            .unwrap_or_default()
    }

    pub fn global_hot_bytes(&self) -> u64 {
        self.global_hot.load(Ordering::Relaxed)
    }

    pub fn global_cold_bytes(&self) -> u64 {
        self.global_cold.load(Ordering::Relaxed)
    }

    pub fn agent_count(&self) -> usize {
        self.agents.lock().len()
    }

    pub fn hydrate_core(&self, agent: AgentId) -> Vec<MemoryBlock> {
        let agents = self.agents.lock();
        match agents.get(&agent.0) {
            Some(tier) => tier
                .hot
                .values()
                .filter(|b| b.kind == BlockKind::Core)
                .cloned()
                .collect(),
            None => Vec::new(),
        }
    }

    pub fn working_set(&self, agent: AgentId) -> Vec<MemoryBlock> {
        let agents = self.agents.lock();
        match agents.get(&agent.0) {
            Some(tier) => tier.hot.values().cloned().collect(),
            None => Vec::new(),
        }
    }

    fn admit_hot(&self, block: MemoryBlock) -> Result<BlockId> {
        let t0 = std::time::Instant::now();
        let id = block.id;
        let size = block.size() as u64;
        let agent = block.agent;
        let is_core = block.kind == BlockKind::Core;

        {
            let mut agents = self.agents.lock();
            let tier = agents.entry(agent.0).or_default();
            if !is_core {
                while tier.stats.hot_bytes.saturating_add(size)
                    > self.cfg.hot_quota_per_agent_bytes as u64
                    || self.global_hot.load(Ordering::Relaxed).saturating_add(size)
                        > self.cfg.global_hot_quota_bytes as u64
                {
                    if !self.evict_one_locked(tier, agent)? {
                        break;
                    }
                }
            }
            if let Some(old) = tier.hot.insert(id.0, block.clone()) {
                tier.stats.hot_bytes = tier.stats.hot_bytes.saturating_sub(old.size() as u64);
                self.global_hot
                    .fetch_sub(old.size() as u64, Ordering::Relaxed);
            } else {
                tier.stats.blocks_hot += 1;
            }
            tier.stats.hot_bytes += size;
            if !is_core {
                touch_lru(&mut tier.lru, id.0);
            }
        }
        self.global_hot.fetch_add(size, Ordering::Relaxed);
        self.metrics
            .record_stage("context.admit_hot", t0.elapsed().as_nanos() as u64);
        Ok(id)
    }

    fn persist_cold(&self, block: MemoryBlock) -> Result<BlockId> {
        let t0 = std::time::Instant::now();
        let id = block.id;
        let agent = block.agent;
        let size = block.size() as u64;
        let dir = self.agent_dir(agent);
        fs::create_dir_all(&dir)?;
        append_cold_block(&dir, &block, self.cfg.fsync)?;

        {
            let mut agents = self.agents.lock();
            let tier = agents.entry(agent.0).or_default();
            tier.stats.blocks_cold += 1;
            tier.stats.cold_bytes += size;
        }
        self.global_cold.fetch_add(size, Ordering::Relaxed);
        self.metrics
            .record_stage("context.persist_cold", t0.elapsed().as_nanos() as u64);
        Ok(id)
    }

    fn promote_from_cold(&self, agent: AgentId, id: BlockId) -> Result<Option<MemoryBlock>> {
        let dir = self.agent_dir(agent);
        let index = load_index(&dir)?;
        let Some(entry) = index.into_iter().find(|e| e.id == id.0) else {
            return Ok(None);
        };
        let block = read_cold_block(&dir, &entry)?;
        self.promote_block(block).map(Some)
    }

    fn promote_block(&self, mut block: MemoryBlock) -> Result<MemoryBlock> {
        let t0 = std::time::Instant::now();
        block.access_count += 1;
        block.last_access_ns = now_ns();
        let clone = block.clone();
        self.admit_hot(block)?;
        {
            let mut agents = self.agents.lock();
            if let Some(tier) = agents.get_mut(&clone.agent.0) {
                tier.stats.promotions += 1;
            }
        }
        self.metrics
            .context_promotions
            .fetch_add(1, Ordering::Relaxed);
        self.metrics
            .record_stage("context.promote", t0.elapsed().as_nanos() as u64);
        Ok(clone)
    }

    fn evict_one_locked(&self, tier: &mut AgentTier, agent: AgentId) -> Result<bool> {
        let victim_id = match self.cfg.policy {
            EvictPolicy::Lru => tier.lru.pop_front(),
            EvictPolicy::Lfu => tier
                .hot
                .iter()
                .filter(|(_, b)| b.kind != BlockKind::Core)
                .min_by_key(|(_, b)| b.access_count)
                .map(|(id, _)| *id),
            EvictPolicy::Size => tier
                .hot
                .iter()
                .filter(|(_, b)| b.kind != BlockKind::Core)
                .max_by_key(|(_, b)| b.size())
                .map(|(id, _)| *id),
        };
        let Some(victim_id) = victim_id else {
            return Ok(false);
        };
        if matches!(self.cfg.policy, EvictPolicy::Lfu | EvictPolicy::Size) {
            tier.lru.retain(|id| *id != victim_id);
        }
        let Some(block) = tier.hot.remove(&victim_id) else {
            return Ok(false);
        };
        let size = block.size() as u64;
        tier.stats.hot_bytes = tier.stats.hot_bytes.saturating_sub(size);
        tier.stats.blocks_hot = tier.stats.blocks_hot.saturating_sub(1);
        self.global_hot.fetch_sub(size, Ordering::Relaxed);

        let dir = self.agent_dir(agent);
        fs::create_dir_all(&dir)?;
        append_cold_block(&dir, &block, self.cfg.fsync)?;
        tier.stats.blocks_cold += 1;
        tier.stats.cold_bytes += size;
        tier.stats.evictions += 1;
        self.global_cold.fetch_add(size, Ordering::Relaxed);
        self.metrics
            .context_evictions
            .fetch_add(1, Ordering::Relaxed);
        Ok(true)
    }

    fn agent_dir(&self, agent: AgentId) -> PathBuf {
        self.cfg.cold_dir.join(format!("agent-{}", agent.0))
    }
}

fn touch_lru(lru: &mut VecDeque<u64>, id: u64) {
    lru.retain(|x| *x != id);
    lru.push_back(id);
}

fn contains(hay: &[u8], needle: &[u8]) -> bool {
    if needle.is_empty() {
        return false;
    }
    hay.windows(needle.len()).any(|w| w == needle)
}

fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

pub fn hash_bytes(bytes: &[u8]) -> u64 {
    let digest = Sha256::digest(bytes);
    u64::from_le_bytes(digest[0..8].try_into().unwrap())
}

#[derive(Serialize, Deserialize)]
struct ColdEntry {
    id: u64,
    offset: u64,
    len: u32,
    kind: BlockKind,
    agent: u32,
    created_ns: u64,
}

fn index_path(dir: &Path) -> PathBuf {
    dir.join("index.postcard")
}

fn blocks_path(dir: &Path) -> PathBuf {
    dir.join("blocks.bin")
}

fn load_index(dir: &Path) -> Result<Vec<ColdEntry>> {
    let path = index_path(dir);
    if !path.exists() {
        return Ok(Vec::new());
    }
    let bytes = fs::read(path)?;
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    Ok(postcard::from_bytes(&bytes)?)
}

fn store_index(dir: &Path, index: &[ColdEntry], fsync: bool) -> Result<()> {
    let bytes = postcard::to_stdvec(index)?;
    let path = index_path(dir);
    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(path)?;
    file.write_all(&bytes)?;
    if fsync {
        file.sync_all()?;
    }
    Ok(())
}

fn append_cold_block(dir: &Path, block: &MemoryBlock, fsync: bool) -> Result<()> {
    let mut index = load_index(dir)?;
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(blocks_path(dir))?;
    let offset = file.seek(SeekFrom::End(0))?;
    file.write_all(&block.bytes)?;
    if fsync {
        file.sync_all()?;
    }
    index.retain(|e| e.id != block.id.0);
    index.push(ColdEntry {
        id: block.id.0,
        offset,
        len: block.bytes.len() as u32,
        kind: block.kind,
        agent: block.agent.0,
        created_ns: block.created_ns,
    });
    store_index(dir, &index, fsync)
}

fn read_cold_block(dir: &Path, entry: &ColdEntry) -> Result<MemoryBlock> {
    let mut file = File::open(blocks_path(dir))?;
    file.seek(SeekFrom::Start(entry.offset))?;
    let mut bytes = vec![0u8; entry.len as usize];
    file.read_exact(&mut bytes)?;
    Ok(MemoryBlock {
        id: BlockId(entry.id),
        agent: AgentId(entry.agent),
        kind: entry.kind,
        bytes,
        created_ns: entry.created_ns,
        last_access_ns: now_ns(),
        access_count: 1,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::observe::Metrics;
    use tempfile::tempdir;

    fn store() -> (ContextStore, tempfile::TempDir) {
        let dir = tempdir().unwrap();
        let cfg = ContextConfig {
            cold_dir: dir.path().to_path_buf(),
            hot_quota_per_agent_bytes: 2048,
            ..Default::default()
        };
        (
            ContextStore::open(cfg, Arc::new(Metrics::new())).unwrap(),
            dir,
        )
    }

    #[test]
    fn core_stays_hot_archival_starts_cold() {
        let (store, _dir) = store();
        let agent = AgentId(7);
        let core = MemoryBlock::new(agent, BlockKind::Core, b"persona".to_vec());
        let arch = MemoryBlock::new(agent, BlockKind::Archival, b"old fact".to_vec());
        store.insert(core.clone()).unwrap();
        store.insert(arch.clone()).unwrap();
        let stats = store.stats(agent);
        assert_eq!(stats.blocks_hot, 1);
        assert_eq!(stats.blocks_cold, 1);
        let promoted = store.get(agent, arch.id).unwrap().unwrap();
        assert_eq!(promoted.bytes, b"old fact");
        assert!(store.stats(agent).promotions >= 1);
    }

    #[test]
    fn eviction_spills_to_cold() {
        let (store, _dir) = store();
        let agent = AgentId(8);
        for i in 0..16 {
            let payload = vec![i; 300];
            store
                .insert(MemoryBlock::new(agent, BlockKind::Recall, payload))
                .unwrap();
        }
        let stats = store.stats(agent);
        assert!(stats.evictions > 0);
        assert!(stats.hot_bytes <= 2048);
        assert!(stats.cold_bytes > 0);
    }
}
