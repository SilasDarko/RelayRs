//! RelayRS error types.

use thiserror::Error;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Error)]
pub enum Error {
    #[error("sandbox: {0}")]
    Sandbox(String),

    #[error("isolation: {0}")]
    Isolation(String),

    #[error("context: {0}")]
    Context(String),

    #[error("transport: {0}")]
    Transport(String),

    #[error("replay: {0}")]
    Replay(String),

    #[error("inference: {0}")]
    Infer(String),

    #[error("runtime: {0}")]
    Runtime(String),

    #[error("config: {0}")]
    Config(String),

    #[error("io: {0}")]
    Io(#[from] std::io::Error),

    #[error("json: {0}")]
    Json(#[from] serde_json::Error),

    #[error("postcard: {0}")]
    Postcard(#[from] postcard::Error),

    #[error("wasmtime: {0}")]
    Wasmtime(#[from] wasmtime::Error),

    #[error("http: {0}")]
    Http(String),

    #[error("backpressure: queue {queue} is full after {waited_ns} ns")]
    Backpressure { queue: u32, waited_ns: u64 },

    #[error("capability denied: {0}")]
    CapabilityDenied(&'static str),

    #[error("fuel exhausted")]
    FuelExhausted,

    #[error("agent {0} not found")]
    AgentNotFound(u32),
}

impl Error {
    pub fn http(err: ureq::Error) -> Self {
        Self::Http(err.to_string())
    }
}
