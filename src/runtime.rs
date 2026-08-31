//! In-process multi-agent runtime. Ray is an optional coarse scheduler
//! (see `crate::ray`); the hot path never leaves this process.

use crate::config::RuntimeConfig;
use crate::context::{BlockKind, ContextStore, MemoryBlock};
use crate::error::{Error, Result};
use crate::ids::{AgentId, MsgId, SessionId};
use crate::infer::{backend_from_config, ChatMessage, ChatRequest, InferAction, InferenceBackend};
use crate::observe::Metrics;
use crate::replay::{DecisionKind, JournalWriter, TraceEvent};
use crate::sandbox::{Capabilities, Sandbox, ToolRequest};
use crate::transport::{Envelope, ShmMesh};
use parking_lot::Mutex;
use serde::Serialize;
use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use tracing::{info, info_span};

pub struct AgentSpec {
    pub name: String,
    pub persona: Vec<u8>,
}

pub struct Runtime {
    pub cfg: RuntimeConfig,
    pub sandbox: Sandbox,
    pub context: ContextStore,
    pub mesh: ShmMesh,
    pub infer: Arc<dyn InferenceBackend>,
    pub metrics: Arc<Metrics>,
    journal: Mutex<JournalWriter>,
    agents: Mutex<HashMap<u32, AgentState>>,
    session: SessionId,
    virt_ns: std::sync::atomic::AtomicU64,
}

struct AgentState {
    id: AgentId,
    #[allow(dead_code)]
    name: String,
    ticks: u64,
}

#[derive(Clone, Debug, Serialize)]
pub struct TickOutcome {
    pub agent: u32,
    pub tick: u64,
    pub decision: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct RunReport {
    pub session: u64,
    pub agents: u32,
    pub ticks: u64,
    pub journal: String,
    pub rss_bytes: u64,
    pub metrics: crate::observe::MetricsSnapshot,
}

impl Runtime {
    pub fn bootstrap(cfg: RuntimeConfig) -> Result<Self> {
        let metrics = Arc::new(Metrics::new());
        let sandbox = Sandbox::new(cfg.sandbox.clone(), cfg.isolation.mode, metrics.clone())?;
        let context = ContextStore::open(cfg.context.clone(), metrics.clone())?;
        let n = cfg.context.max_agents.max(1);
        let mesh = ShmMesh::new(n, &cfg.transport, metrics.clone())?;
        let infer = backend_from_config(&cfg.infer, metrics.clone())?;
        let journal = JournalWriter::create(&cfg.replay.journal_path)?;
        Ok(Self {
            cfg,
            sandbox,
            context,
            mesh,
            infer,
            metrics,
            journal: Mutex::new(journal),
            agents: Mutex::new(HashMap::new()),
            session: SessionId::new(),
            virt_ns: std::sync::atomic::AtomicU64::new(0),
        })
    }

    pub fn spawn(&self, spec: AgentSpec) -> Result<AgentId> {
        let mut agents = self.agents.lock();
        if agents.len() as u32 >= self.cfg.context.max_agents {
            return Err(Error::Runtime(format!(
                "max_agents {} reached",
                self.cfg.context.max_agents
            )));
        }
        let id = AgentId((agents.len() as u32) + 1);
        self.context.ensure_agent(id);
        self.context
            .insert(MemoryBlock::new(id, BlockKind::Core, spec.persona))?;
        agents.insert(
            id.0,
            AgentState {
                id,
                name: spec.name.clone(),
                ticks: 0,
            },
        );
        tracing::info!(agent = id.0, name = %spec.name, "spawned");
        Ok(id)
    }

    pub fn record_session_start(&self) -> Result<()> {
        let mut j = self.journal.lock();
        j.append(&TraceEvent::SessionStart {
            session: self.session.0,
            started_unix_ns: crate::replay::now_ns(),
        })
    }

    pub fn tick(&self, agent: AgentId) -> Result<TickOutcome> {
        let span = info_span!("runtime.tick", agent = agent.0);
        let _g = span.enter();
        let t0 = std::time::Instant::now();

        let tick = {
            let mut agents = self.agents.lock();
            let st = agents
                .get_mut(&agent.0)
                .ok_or(Error::AgentNotFound(agent.0))?;
            let t = st.ticks;
            st.ticks += 1;
            t
        };
        let virt_ns = self.virt_ns.fetch_add(1_000_000, Ordering::Relaxed);

        self.write(&TraceEvent::TickStart {
            agent: agent.0,
            tick,
            virt_ns,
        })?;

        let core = self.context.hydrate_core(agent);
        let mut messages = vec![ChatMessage {
            role: "system".into(),
            content: core
                .iter()
                .map(|b| String::from_utf8_lossy(&b.bytes).into_owned())
                .collect::<Vec<_>>()
                .join("\n"),
        }];
        while let Some(env) = self.mesh.try_recv(agent) {
            messages.push(ChatMessage {
                role: "user".into(),
                content: format!(
                    "from {}: {}",
                    env.src,
                    String::from_utf8_lossy(&env.payload)
                ),
            });
            self.write(&TraceEvent::Message {
                id: env.msg_id.0,
                src: env.src.0,
                dst: env.dst.0,
                seq: env.seq,
                payload_hash: crate::context::hash_bytes(&env.payload),
            })?;
        }

        if tick % 7 == 0 {
            let needle = b"fact";
            let hits = self.context.retrieve(agent, needle)?;
            self.write(&TraceEvent::Retrieval {
                agent: agent.0,
                query_hash: crate::context::hash_bytes(needle),
                hits: hits.iter().map(|b| b.id.0).collect(),
            })?;
            self.write(&TraceEvent::Decision {
                agent: agent.0,
                kind: DecisionKind::Retrieve,
                detail: hits.len() as u64,
            })?;
        }

        let seed = self
            .cfg
            .infer
            .default_seed
            .wrapping_add(tick)
            .wrapping_mul(agent.0 as u64 + 1);
        let req = ChatRequest {
            model: self.cfg.infer.model.clone(),
            messages,
            temperature: self.cfg.infer.temperature,
            max_tokens: self.cfg.infer.max_tokens,
            seed,
        };
        let infer = self.infer.complete(agent, &req)?;
        self.write(&TraceEvent::Sampling {
            agent: agent.0,
            seed: infer.seed,
            model: req.model.clone(),
            prompt_hash: infer.prompt_hash,
        })?;

        let decision = match infer.action {
            InferAction::Tool { name, input } => {
                self.write(&TraceEvent::Decision {
                    agent: agent.0,
                    kind: DecisionKind::CallTool,
                    detail: crate::context::hash_bytes(&input),
                })?;
                let result = self.sandbox.invoke(&ToolRequest {
                    agent,
                    tool: name.clone(),
                    input: input.clone(),
                    caps: Capabilities::tool_default(),
                })?;
                self.write(&TraceEvent::ToolInvoke {
                    agent: agent.0,
                    tool: name,
                    input_hash: crate::context::hash_bytes(&input),
                    result_hash: crate::context::hash_bytes(&result.output),
                    fuel_used: self.cfg.sandbox.fuel - result.fuel_remaining.unwrap_or(0),
                    instantiate_ns: result.instantiate_ns,
                })?;
                self.context.insert(MemoryBlock::new(
                    agent,
                    BlockKind::Recall,
                    result.output.clone(),
                ))?;
                "tool"
            }
            InferAction::Message { dst, payload } => {
                let dst = if dst.0 == 0 || dst.0 > self.cfg.context.max_agents {
                    AgentId(1)
                } else {
                    dst
                };
                let env = Envelope {
                    msg_id: MsgId::new(),
                    seq: 0,
                    src: agent,
                    dst,
                    payload: payload.clone(),
                };
                let seq = self.mesh.send(env.clone()).unwrap_or(0);
                self.write(&TraceEvent::Decision {
                    agent: agent.0,
                    kind: DecisionKind::SendMessage,
                    detail: dst.0 as u64,
                })?;
                self.write(&TraceEvent::Message {
                    id: env.msg_id.0,
                    src: agent.0,
                    dst: dst.0,
                    seq,
                    payload_hash: crate::context::hash_bytes(&payload),
                })?;
                "message"
            }
            InferAction::Speak(text) => {
                self.write(&TraceEvent::Decision {
                    agent: agent.0,
                    kind: DecisionKind::Speak,
                    detail: crate::context::hash_bytes(text.as_bytes()),
                })?;
                self.context.insert(MemoryBlock::new(
                    agent,
                    BlockKind::Recall,
                    text.into_bytes(),
                ))?;
                "speak"
            }
        };

        if tick % 11 == 0 {
            self.context.insert(MemoryBlock::new(
                agent,
                BlockKind::Archival,
                format!("fact-{}-{}", agent.0, tick).into_bytes(),
            ))?;
        }

        self.write(&TraceEvent::TickEnd {
            agent: agent.0,
            tick,
            virt_ns: virt_ns + 1,
        })?;
        self.metrics.ticks.fetch_add(1, Ordering::Relaxed);
        self.metrics
            .record_stage("runtime.tick", t0.elapsed().as_nanos() as u64);

        Ok(TickOutcome {
            agent: agent.0,
            tick,
            decision: decision.into(),
        })
    }

    pub fn run(&self, per_agent_ticks: u64) -> Result<RunReport> {
        self.record_session_start()?;
        let ids: Vec<AgentId> = self.agents.lock().values().map(|a| a.id).collect();
        info!(agents = ids.len(), ticks = per_agent_ticks, "run starting");
        for _ in 0..per_agent_ticks {
            for id in &ids {
                self.tick(*id)?;
            }
        }
        {
            let mut j = self.journal.lock();
            let events = j.events + 1;
            j.append(&TraceEvent::SessionEnd {
                ticks: per_agent_ticks * ids.len() as u64,
                events,
            })?;
            j.flush()?;
        }
        Ok(RunReport {
            session: self.session.0,
            agents: ids.len() as u32,
            ticks: per_agent_ticks * ids.len() as u64,
            journal: self.cfg.replay.journal_path.display().to_string(),
            rss_bytes: crate::observe::rss_bytes(),
            metrics: self.metrics.snapshot(),
        })
    }

    pub fn drain(&self, timeout: Duration) {
        let ids: Vec<AgentId> = self.agents.lock().values().map(|a| a.id).collect();
        for id in ids {
            let _ = self.mesh.recv(id, timeout);
        }
    }

    fn write(&self, event: &TraceEvent) -> Result<()> {
        self.journal.lock().append(event)
    }
}
