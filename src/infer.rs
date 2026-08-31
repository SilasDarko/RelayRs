//! vLLM-compatible inference client plus a deterministic mock.
//!
//! The live backend speaks the OpenAI Chat Completions schema that vLLM
//! exposes at `/v1/chat/completions`. Sampling seeds are always recorded
//! so a session can be replayed without the GPU.

use crate::config::InferConfig;
use crate::error::{Error, Result};
use crate::ids::AgentId;
use crate::observe::Metrics;
use serde::{Deserialize, Serialize};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ChatMessage {
    pub role: String,
    pub content: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ChatRequest {
    pub model: String,
    pub messages: Vec<ChatMessage>,
    pub temperature: f32,
    pub max_tokens: u32,
    pub seed: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum InferAction {
    Speak(String),
    Tool { name: String, input: Vec<u8> },
    Message { dst: AgentId, payload: Vec<u8> },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct InferResult {
    pub text: String,
    pub action: InferAction,
    pub seed: u64,
    pub latency_ns: u64,
    pub prompt_hash: u64,
}

pub trait InferenceBackend: Send + Sync {
    fn complete(&self, agent: AgentId, req: &ChatRequest) -> Result<InferResult>;
}

pub fn backend_from_config(
    cfg: &InferConfig,
    metrics: Arc<Metrics>,
) -> Result<Arc<dyn InferenceBackend>> {
    if cfg.backend == "mock" || cfg.backend.starts_with("mock") {
        Ok(Arc::new(MockBackend {
            metrics,
            cfg: cfg.clone(),
        }))
    } else {
        Ok(Arc::new(VllmBackend::new(cfg.clone(), metrics)?))
    }
}

pub struct MockBackend {
    metrics: Arc<Metrics>,
    cfg: InferConfig,
}

impl InferenceBackend for MockBackend {
    fn complete(&self, agent: AgentId, req: &ChatRequest) -> Result<InferResult> {
        let t0 = std::time::Instant::now();
        let prompt_hash =
            crate::context::hash_bytes(&req.messages.iter().fold(Vec::new(), |mut acc, m| {
                acc.extend_from_slice(m.content.as_bytes());
                acc
            }));
        let seed = req.seed;
        let action = match seed % 3 {
            0 => InferAction::Tool {
                name: "echo".into(),
                input: format!("tick-{seed}").into_bytes(),
            },
            1 => InferAction::Message {
                dst: AgentId(((agent.0) % 64).max(1)),
                payload: format!("hello-from-{}", agent.0).into_bytes(),
            },
            _ => InferAction::Speak(format!("ack {seed}")),
        };
        let text = match &action {
            InferAction::Speak(s) => s.clone(),
            InferAction::Tool { name, .. } => format!("tool:{name}"),
            InferAction::Message { dst, .. } => format!("msg:{}", dst.0),
        };
        let latency_ns = t0.elapsed().as_nanos() as u64;
        self.metrics.infer_calls.fetch_add(1, Ordering::Relaxed);
        self.metrics.record_stage("infer.complete", latency_ns);
        let _ = &self.cfg;
        Ok(InferResult {
            text,
            action,
            seed,
            latency_ns,
            prompt_hash,
        })
    }
}

/// OpenAI-compatible client aimed at vLLM (`/v1/chat/completions`).
pub struct VllmBackend {
    cfg: InferConfig,
    metrics: Arc<Metrics>,
    agent: ureq::Agent,
}

impl VllmBackend {
    pub fn new(cfg: InferConfig, metrics: Arc<Metrics>) -> Result<Self> {
        let agent = ureq::AgentBuilder::new()
            .timeout(Duration::from_millis(cfg.timeout_ms))
            .build();
        Ok(Self {
            cfg,
            metrics,
            agent,
        })
    }
}

#[derive(Serialize)]
struct VllmChatBody<'a> {
    model: &'a str,
    messages: &'a [ChatMessage],
    temperature: f32,
    max_tokens: u32,
    seed: u64,
}

#[derive(Deserialize)]
struct VllmChatResponse {
    choices: Vec<VllmChoice>,
}

#[derive(Deserialize)]
struct VllmChoice {
    message: ChatMessage,
}

impl InferenceBackend for VllmBackend {
    fn complete(&self, agent: AgentId, req: &ChatRequest) -> Result<InferResult> {
        let t0 = std::time::Instant::now();
        let url = format!(
            "{}/chat/completions",
            self.cfg.backend.trim_end_matches('/')
        );
        let body = VllmChatBody {
            model: &req.model,
            messages: &req.messages,
            temperature: req.temperature,
            max_tokens: req.max_tokens,
            seed: req.seed,
        };
        let resp: VllmChatResponse = self
            .agent
            .post(&url)
            .send_json(&body)
            .map_err(Error::http)?
            .into_json()
            .map_err(|e| Error::Infer(e.to_string()))?;
        let text = resp
            .choices
            .first()
            .map(|c| c.message.content.clone())
            .ok_or_else(|| Error::Infer("vLLM returned no choices".into()))?;
        let action = parse_action(agent, &text);
        let prompt_hash = crate::context::hash_bytes(text.as_bytes());
        let latency_ns = t0.elapsed().as_nanos() as u64;
        self.metrics.infer_calls.fetch_add(1, Ordering::Relaxed);
        self.metrics.record_stage("infer.complete", latency_ns);
        Ok(InferResult {
            text,
            action,
            seed: req.seed,
            latency_ns,
            prompt_hash,
        })
    }
}

fn parse_action(agent: AgentId, text: &str) -> InferAction {
    if let Some(rest) = text.strip_prefix("TOOL ") {
        let mut parts = rest.splitn(2, ' ');
        let name = parts.next().unwrap_or("echo").to_string();
        let input = parts.next().unwrap_or("").as_bytes().to_vec();
        return InferAction::Tool { name, input };
    }
    if let Some(rest) = text.strip_prefix("MSG ") {
        let mut parts = rest.splitn(2, ' ');
        let dst = parts.next().and_then(|s| s.parse().ok()).unwrap_or(agent.0);
        let payload = parts.next().unwrap_or("").as_bytes().to_vec();
        return InferAction::Message {
            dst: AgentId(dst),
            payload,
        };
    }
    InferAction::Speak(text.to_string())
}
