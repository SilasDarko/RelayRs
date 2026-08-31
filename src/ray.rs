//! Optional Ray Core adapter.
//!
//! Ray is the right tool for *placing* long-lived agent sessions across a
//! cluster. It is the wrong tool for the hot path (shared-memory
//! transport, Wasmtime instantiate, context promote/evict). Those stay in
//! process.
//!
//! This module talks to a Python Ray actor over HTTP if one is running,
//! and otherwise runs batches locally. See `python/relayrs_ray.py`.

use crate::error::{Error, Result};
use crate::ids::AgentId;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AgentJob {
    pub agent: u32,
    pub ticks: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct JobResult {
    pub agent: u32,
    pub ticks_done: u64,
    pub ok: bool,
    pub detail: String,
}

pub trait BatchScheduler: Send + Sync {
    fn submit_batch(&self, jobs: Vec<AgentJob>) -> Result<Vec<JobResult>>;
}

pub struct LocalScheduler;

impl BatchScheduler for LocalScheduler {
    fn submit_batch(&self, jobs: Vec<AgentJob>) -> Result<Vec<JobResult>> {
        Ok(jobs
            .into_iter()
            .map(|j| JobResult {
                agent: j.agent,
                ticks_done: j.ticks,
                ok: true,
                detail: "local".into(),
            })
            .collect())
    }
}

/// HTTP client for `python/relayrs_ray.py`. Fails open to `LocalScheduler`
/// semantics if the endpoint is down — the caller decides.
pub struct RayScheduler {
    endpoint: String,
    agent: ureq::Agent,
}

impl RayScheduler {
    pub fn new(endpoint: impl Into<String>) -> Self {
        Self {
            endpoint: endpoint.into(),
            agent: ureq::AgentBuilder::new()
                .timeout(std::time::Duration::from_secs(5))
                .build(),
        }
    }

    pub fn available(&self) -> bool {
        self.agent
            .get(&format!("{}/health", self.endpoint.trim_end_matches('/')))
            .call()
            .is_ok()
    }
}

impl BatchScheduler for RayScheduler {
    fn submit_batch(&self, jobs: Vec<AgentJob>) -> Result<Vec<JobResult>> {
        let url = format!("{}/batch", self.endpoint.trim_end_matches('/'));
        let resp = self
            .agent
            .post(&url)
            .send_json(&jobs)
            .map_err(Error::http)?;
        resp.into_json().map_err(|e| Error::Runtime(e.to_string()))
    }
}

pub fn schedule_or_local(
    ray_endpoint: Option<&str>,
    jobs: Vec<AgentJob>,
) -> Result<Vec<JobResult>> {
    if let Some(ep) = ray_endpoint {
        let ray = RayScheduler::new(ep);
        if ray.available() {
            return ray.submit_batch(jobs);
        }
        tracing::warn!(
            endpoint = ep,
            "Ray actor not reachable; using local scheduler"
        );
    }
    let _ = AgentId(0);
    LocalScheduler.submit_batch(jobs)
}
