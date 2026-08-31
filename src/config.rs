//! Runtime configuration. All resume targets live here as documentation
//! of *goals*, never as values the benches write back.

use crate::error::{Error, Result};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

/// Historical resume *goals*. They are not labels of what the validation
/// suite measures, and they must not be treated as measured results.
pub mod targets {
    /// Historical goal for a Wasmtime instance path. The validation suite
    /// splits this into compile+instantiate / instantiate-only / pooled-instance.
    pub const WASM_COLD_START_P99_US: f64 = 380.0;
    /// Concurrent agents the process should host without OOM.
    pub const CONCURRENT_AGENTS: u32 = 64;
    /// Inter-agent message throughput floor (shared-memory transport).
    pub const MSGS_PER_SEC: f64 = 2_100.0;
    /// Historical wall-clock goal for replaying a 48-hour *virtual* session.
    /// Prefer event-count replay metrics.
    pub const REPLAY_48H_SEC: f64 = 90.0;
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct RuntimeConfig {
    pub sandbox: SandboxConfig,
    pub context: ContextConfig,
    pub transport: TransportConfig,
    pub isolation: IsolationConfig,
    pub infer: InferConfig,
    pub replay: ReplayConfig,
    pub observe: ObserveConfig,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            sandbox: SandboxConfig::default(),
            context: ContextConfig::default(),
            transport: TransportConfig::default(),
            isolation: IsolationConfig::default(),
            infer: InferConfig::default(),
            replay: ReplayConfig::default(),
            observe: ObserveConfig::default(),
        }
    }
}

impl RuntimeConfig {
    pub fn from_path(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path)?;
        toml::from_str(&text).map_err(|e| Error::Config(e.to_string()))
    }

    pub fn load_or_default(path: Option<&Path>) -> Result<Self> {
        match path {
            Some(p) => Self::from_path(p),
            None => Ok(Self::default()),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct SandboxConfig {
    /// Max linear memory per Wasm instance, in bytes.
    pub memory_limit_bytes: usize,
    /// Fuel units granted to each tool invocation (CPU bound).
    pub fuel: u64,
    /// Use Wasmtime's pooling allocator when available.
    pub pooling: bool,
    /// How many pooled instances to reserve.
    pub pool_instances: u32,
    /// Epoch ticks before a store is interrupted (wall-clock backup for fuel).
    pub epoch_deadline: u64,
}

impl Default for SandboxConfig {
    fn default() -> Self {
        Self {
            memory_limit_bytes: 2 * 1024 * 1024,
            fuel: 5_000_000,
            pooling: true,
            pool_instances: 128,
            epoch_deadline: 1,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct ContextConfig {
    /// DRAM budget per agent for hot blocks.
    pub hot_quota_per_agent_bytes: usize,
    /// Global DRAM budget across all agents.
    pub global_hot_quota_bytes: usize,
    /// Directory used as the cold (NVMe) tier.
    pub cold_dir: PathBuf,
    /// Promotion / eviction policy name: `lru`, `lfu`, or `size`.
    pub policy: EvictPolicy,
    /// Accesses in hot tier before an archival block is considered "hot".
    pub promote_after_accesses: u64,
    /// fsync cold-tier writes (durability vs. bench throughput).
    pub fsync: bool,
    /// Maximum concurrent agents the store is sized for.
    pub max_agents: u32,
}

impl Default for ContextConfig {
    fn default() -> Self {
        Self {
            hot_quota_per_agent_bytes: 2 * 1024 * 1024,
            global_hot_quota_bytes: 256 * 1024 * 1024,
            cold_dir: PathBuf::from(".relayrs/cold"),
            policy: EvictPolicy::Lru,
            promote_after_accesses: 1,
            fsync: false,
            max_agents: 64,
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum EvictPolicy {
    Lru,
    Lfu,
    Size,
}

impl Default for EvictPolicy {
    fn default() -> Self {
        Self::Lru
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct TransportConfig {
    pub slot_bytes: usize,
    pub slots_per_queue: usize,
    /// Nanoseconds a producer waits before returning backpressure.
    pub backpressure_ns: u64,
    /// Optional file-backed mapping for multi-process. Empty = anonymous mmap.
    pub shm_path: Option<PathBuf>,
}

impl Default for TransportConfig {
    fn default() -> Self {
        Self {
            slot_bytes: 1024,
            slots_per_queue: 1024,
            backpressure_ns: 1_000_000,
            shm_path: None,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct IsolationConfig {
    pub mode: IsolationMode,
}

impl Default for IsolationConfig {
    fn default() -> Self {
        Self {
            mode: IsolationMode::DenyDangerous,
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum IsolationMode {
    /// Do not apply seccomp.
    Off,
    /// Default-allow; block exec, sockets, ptrace, mounts, modules.
    DenyDangerous,
    /// Default-deny allowlist of syscalls Wasmtime needs after engine setup.
    Allowlist,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct InferConfig {
    /// `mock` or an OpenAI/vLLM-compatible base URL such as `http://127.0.0.1:8000/v1`.
    pub backend: String,
    pub model: String,
    pub timeout_ms: u64,
    pub default_seed: u64,
    pub max_tokens: u32,
    pub temperature: f32,
}

impl Default for InferConfig {
    fn default() -> Self {
        Self {
            backend: "mock".into(),
            model: "mock-relayrs".into(),
            timeout_ms: 10_000,
            default_seed: 1,
            max_tokens: 256,
            temperature: 0.0,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct ReplayConfig {
    pub journal_path: PathBuf,
    pub mode: ReplayMode,
}

impl Default for ReplayConfig {
    fn default() -> Self {
        Self {
            journal_path: PathBuf::from(".relayrs/session.journal"),
            mode: ReplayMode::Inject,
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum ReplayMode {
    /// Re-run sandboxed tools; inject recorded inference and retrieval.
    Reexecute,
    /// Inject every recorded effect. Fastest, still checks hashes.
    Inject,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct ObserveConfig {
    pub json_logs: bool,
    /// Optional `host:port` for the JSON metrics endpoint.
    pub metrics_bind: Option<String>,
}

impl Default for ObserveConfig {
    fn default() -> Self {
        Self {
            json_logs: false,
            metrics_bind: None,
        }
    }
}
