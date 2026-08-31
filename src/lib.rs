//! RelayRS — low-latency multi-agent runtime.
//!
//! Subsystems: Wasmtime sandbox, DRAM/NVMe context tiering, shared-memory
//! transport, deterministic replay, and structured observability. Inference
//! speaks the vLLM OpenAI-compatible schema. Ray Core is an optional
//! coarse-grained session placer, not part of the hot path.

pub mod bench;
pub mod config;
pub mod context;
pub mod error;
pub mod ids;
pub mod infer;
pub mod isolation;
pub mod observe;
pub mod ray;
pub mod replay;
pub mod runtime;
pub mod sandbox;
pub mod transport;

pub use config::RuntimeConfig;
pub use error::{Error, Result};
pub use ids::{AgentId, BlockId, MsgId, SessionId};
pub use runtime::{AgentSpec, Runtime};
