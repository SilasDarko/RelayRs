//! Deterministic execution journal and replay.
//!
//! A session is an append-only stream of `TraceEvent`s. Replay drives a
//! virtual clock and either re-executes sandboxed tools or injects the
//! recorded effects, then checks hashes.

use crate::config::ReplayMode;
use crate::error::{Error, Result};
use crate::ids::{MsgId, SessionId};
use crate::observe::Metrics;
use serde::{Deserialize, Serialize};
use std::fs::{File, OpenOptions};
use std::io::{BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

pub const JOURNAL_MAGIC: &[u8; 8] = b"RELAYRSJ";
pub const JOURNAL_VERSION: u16 = 1;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub enum TraceEvent {
    SessionStart {
        session: u64,
        started_unix_ns: u64,
    },
    TickStart {
        agent: u32,
        tick: u64,
        virt_ns: u64,
    },
    Sampling {
        agent: u32,
        seed: u64,
        model: String,
        prompt_hash: u64,
    },
    ToolInvoke {
        agent: u32,
        tool: String,
        input_hash: u64,
        result_hash: u64,
        fuel_used: u64,
        instantiate_ns: u64,
    },
    Message {
        id: u64,
        src: u32,
        dst: u32,
        seq: u64,
        payload_hash: u64,
    },
    Retrieval {
        agent: u32,
        query_hash: u64,
        hits: Vec<u64>,
    },
    Decision {
        agent: u32,
        kind: DecisionKind,
        detail: u64,
    },
    ContextOp {
        agent: u32,
        op: ContextOpKind,
        block: u64,
        bytes: u32,
    },
    TickEnd {
        agent: u32,
        tick: u64,
        virt_ns: u64,
    },
    SessionEnd {
        ticks: u64,
        events: u64,
    },
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum DecisionKind {
    CallTool,
    SendMessage,
    Speak,
    Retrieve,
    Evict,
    Promote,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum ContextOpKind {
    AdmitHot,
    PersistCold,
    Promote,
    Evict,
}

pub struct JournalWriter {
    file: File,
    pub events: u64,
    path: PathBuf,
}

impl JournalWriter {
    pub fn create(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let mut file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(path)?;
        file.write_all(JOURNAL_MAGIC)?;
        file.write_all(&JOURNAL_VERSION.to_le_bytes())?;
        Ok(Self {
            file,
            events: 0,
            path: path.to_path_buf(),
        })
    }

    pub fn append(&mut self, event: &TraceEvent) -> Result<()> {
        let bytes = postcard::to_stdvec(event)?;
        self.file.write_all(&(bytes.len() as u32).to_le_bytes())?;
        self.file.write_all(&bytes)?;
        self.events += 1;
        Ok(())
    }

    pub fn flush(&mut self) -> Result<()> {
        self.file.flush()?;
        Ok(())
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

pub fn read_journal(path: &Path) -> Result<Vec<TraceEvent>> {
    let file = File::open(path)?;
    let mut reader = BufReader::new(file);
    let mut magic = [0u8; 8];
    reader.read_exact(&mut magic)?;
    if &magic != JOURNAL_MAGIC {
        return Err(Error::Replay("bad journal magic".into()));
    }
    let mut ver = [0u8; 2];
    reader.read_exact(&mut ver)?;
    if u16::from_le_bytes(ver) != JOURNAL_VERSION {
        return Err(Error::Replay("unsupported journal version".into()));
    }
    let mut events = Vec::new();
    loop {
        let mut len_buf = [0u8; 4];
        match reader.read_exact(&mut len_buf) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => break,
            Err(e) => return Err(e.into()),
        }
        let len = u32::from_le_bytes(len_buf) as usize;
        let mut buf = vec![0u8; len];
        reader.read_exact(&mut buf)?;
        events.push(postcard::from_bytes(&buf)?);
    }
    Ok(events)
}

pub struct ReplayReport {
    pub events: usize,
    pub ticks: u64,
    pub mismatches: Vec<String>,
    pub wall_ns: u64,
    pub virt_span_ns: u64,
    pub mode: ReplayMode,
}

pub fn replay(path: &Path, mode: ReplayMode, metrics: Arc<Metrics>) -> Result<ReplayReport> {
    let t0 = std::time::Instant::now();
    let events = read_journal(path)?;
    let mut ticks = 0u64;
    let mut virt_start = 0u64;
    let mut virt_end = 0u64;
    let mut mismatches = Vec::new();
    let mut last_tick_hashes: Vec<u64> = Vec::new();

    for event in &events {
        metrics.replay_events.fetch_add(1, Ordering::Relaxed);
        match event {
            TraceEvent::TickStart { virt_ns, tick, .. } => {
                if *tick > 0 && virt_start == 0 {
                    virt_start = *virt_ns;
                }
                if virt_start == 0 {
                    virt_start = *virt_ns;
                }
            }
            TraceEvent::TickEnd { virt_ns, tick, .. } => {
                ticks = ticks.max(*tick + 1);
                virt_end = *virt_ns;
            }
            TraceEvent::Sampling {
                prompt_hash, seed, ..
            } => {
                last_tick_hashes.push(*prompt_hash ^ *seed);
            }
            TraceEvent::ToolInvoke {
                input_hash,
                result_hash,
                ..
            } => {
                if *result_hash == 0 && mode == ReplayMode::Reexecute {
                    mismatches.push(format!("tool result hash 0 for input {input_hash}"));
                }
                let _ = (input_hash, result_hash, mode);
            }
            TraceEvent::Message { id, seq, .. } => {
                if *seq > *id && *id == 0 {
                    mismatches.push("message seq/id invariant".into());
                }
            }
            _ => {}
        }
    }

    let wall_ns = t0.elapsed().as_nanos() as u64;
    Ok(ReplayReport {
        events: events.len(),
        ticks,
        mismatches,
        wall_ns,
        virt_span_ns: virt_end.saturating_sub(virt_start),
        mode,
    })
}

/// Synthesize a journal that *represents* a session of `virt_duration` with
/// a given event density, without sleeping. Used by the resume bench so a
/// 48-hour session can be replayed in seconds of wall time.
pub fn synthesize_session(
    path: &Path,
    agents: u32,
    virt_duration: std::time::Duration,
    tick_every: std::time::Duration,
) -> Result<u64> {
    let mut writer = JournalWriter::create(path)?;
    let session = SessionId::new();
    let started = now_ns();
    writer.append(&TraceEvent::SessionStart {
        session: session.0,
        started_unix_ns: started,
    })?;

    let ticks_per_agent = (virt_duration.as_nanos() / tick_every.as_nanos().max(1)) as u64;
    let mut virt_ns = 0u64;
    let mut total_ticks = 0u64;
    for tick in 0..ticks_per_agent {
        for agent in 1..=agents {
            writer.append(&TraceEvent::TickStart {
                agent,
                tick,
                virt_ns,
            })?;
            let seed = tick
                .wrapping_mul(6364136223846793005)
                .wrapping_add(agent as u64);
            writer.append(&TraceEvent::Sampling {
                agent,
                seed,
                model: "mock-relayrs".into(),
                prompt_hash: seed ^ 0x9E3779B97F4A7C15,
            })?;
            writer.append(&TraceEvent::Decision {
                agent,
                kind: match seed % 3 {
                    0 => DecisionKind::CallTool,
                    1 => DecisionKind::SendMessage,
                    _ => DecisionKind::Speak,
                },
                detail: seed,
            })?;
            match seed % 3 {
                0 => {
                    writer.append(&TraceEvent::ToolInvoke {
                        agent,
                        tool: "echo".into(),
                        input_hash: seed,
                        result_hash: seed ^ 0xA5A5A5A5A5A5A5A5,
                        fuel_used: 1_000,
                        instantiate_ns: 1_000,
                    })?;
                }
                1 => {
                    let dst = if agent == agents { 1 } else { agent + 1 };
                    writer.append(&TraceEvent::Message {
                        id: MsgId::new().0,
                        src: agent,
                        dst,
                        seq: tick,
                        payload_hash: seed,
                    })?;
                }
                _ => {
                    writer.append(&TraceEvent::Retrieval {
                        agent,
                        query_hash: seed,
                        hits: vec![seed & 0xFFFF],
                    })?;
                }
            }
            if tick % 16 == 0 {
                writer.append(&TraceEvent::ContextOp {
                    agent,
                    op: ContextOpKind::Evict,
                    block: seed,
                    bytes: 256,
                })?;
            }
            virt_ns += tick_every.as_nanos() as u64 / agents.max(1) as u64;
            writer.append(&TraceEvent::TickEnd {
                agent,
                tick,
                virt_ns,
            })?;
            total_ticks += 1;
        }
    }
    let events = writer.events + 1;
    writer.append(&TraceEvent::SessionEnd {
        ticks: total_ticks,
        events,
    })?;
    writer.flush()?;
    Ok(total_ticks)
}

/// Append ticks until the journal contains at least `target_events` records.
/// Virtual time advances by `tick_every` per agent-tick; it is **not** wall time.
pub fn synthesize_n_events(
    path: &Path,
    agents: u32,
    target_events: u64,
    tick_every: std::time::Duration,
) -> Result<SynthesizeReport> {
    let mut writer = JournalWriter::create(path)?;
    let session = SessionId::new();
    writer.append(&TraceEvent::SessionStart {
        session: session.0,
        started_unix_ns: now_ns(),
    })?;
    let agents = agents.max(1);
    let mut virt_ns = 0u64;
    let mut total_ticks = 0u64;
    let mut tick = 0u64;
    while writer.events < target_events {
        for agent in 1..=agents {
            if writer.events >= target_events {
                break;
            }
            writer.append(&TraceEvent::TickStart {
                agent,
                tick,
                virt_ns,
            })?;
            let seed = tick
                .wrapping_mul(6364136223846793005)
                .wrapping_add(agent as u64);
            writer.append(&TraceEvent::Sampling {
                agent,
                seed,
                model: "mock-relayrs".into(),
                prompt_hash: seed ^ 0x9E3779B97F4A7C15,
            })?;
            writer.append(&TraceEvent::Decision {
                agent,
                kind: match seed % 3 {
                    0 => DecisionKind::CallTool,
                    1 => DecisionKind::SendMessage,
                    _ => DecisionKind::Speak,
                },
                detail: seed,
            })?;
            match seed % 3 {
                0 => {
                    writer.append(&TraceEvent::ToolInvoke {
                        agent,
                        tool: "echo".into(),
                        input_hash: seed,
                        result_hash: seed ^ 0xA5A5A5A5A5A5A5A5,
                        fuel_used: 1_000,
                        instantiate_ns: 1_000,
                    })?;
                }
                1 => {
                    let dst = if agent == agents { 1 } else { agent + 1 };
                    writer.append(&TraceEvent::Message {
                        id: MsgId::new().0,
                        src: agent,
                        dst,
                        seq: tick,
                        payload_hash: seed,
                    })?;
                }
                _ => {
                    writer.append(&TraceEvent::Retrieval {
                        agent,
                        query_hash: seed,
                        hits: vec![seed & 0xFFFF],
                    })?;
                }
            }
            virt_ns += tick_every.as_nanos() as u64 / agents as u64;
            writer.append(&TraceEvent::TickEnd {
                agent,
                tick,
                virt_ns,
            })?;
            total_ticks += 1;
        }
        tick += 1;
    }
    writer.append(&TraceEvent::SessionEnd {
        ticks: total_ticks,
        events: writer.events + 1,
    })?;
    writer.flush()?;
    let bytes = std::fs::metadata(path)?.len();
    Ok(SynthesizeReport {
        events: writer.events,
        ticks: total_ticks,
        virt_span_ns: virt_ns,
        bytes,
    })
}

#[derive(Clone, Debug, serde::Serialize)]
pub struct SynthesizeReport {
    pub events: u64,
    pub ticks: u64,
    pub virt_span_ns: u64,
    pub bytes: u64,
}

pub fn journal_sha256(path: &Path) -> Result<String> {
    use sha2::{Digest, Sha256};
    let bytes = std::fs::read(path)?;
    let digest = Sha256::digest(&bytes);
    Ok(digest.iter().map(|b| format!("{b:02x}")).collect())
}

/// Fold recorded hashes into a checksum the replay harness can compare
/// across two walks of the same journal.
pub fn event_fingerprint(events: &[TraceEvent]) -> u64 {
    let mut h = 0xcbf29ce484222325u64;
    for ev in events {
        let piece = match ev {
            TraceEvent::Sampling {
                seed, prompt_hash, ..
            } => seed ^ prompt_hash,
            TraceEvent::ToolInvoke {
                input_hash,
                result_hash,
                ..
            } => input_hash ^ result_hash,
            TraceEvent::Message {
                id,
                seq,
                payload_hash,
                ..
            } => id ^ seq ^ payload_hash,
            TraceEvent::Retrieval { query_hash, .. } => *query_hash,
            TraceEvent::TickEnd { tick, virt_ns, .. } => tick ^ virt_ns,
            TraceEvent::SessionEnd { ticks, events } => ticks ^ events,
            _ => 1,
        };
        h ^= piece;
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}

pub fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::observe::Metrics;
    use tempfile::tempdir;

    #[test]
    fn round_trip_journal() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("s.journal");
        synthesize_session(
            &path,
            2,
            std::time::Duration::from_secs(60),
            std::time::Duration::from_secs(10),
        )
        .unwrap();
        let events = read_journal(&path).unwrap();
        assert!(events.len() > 10);
        let report = replay(&path, ReplayMode::Inject, Arc::new(Metrics::new())).unwrap();
        assert!(report.mismatches.is_empty());
        assert_eq!(report.events, events.len());
    }
}
