//! Three Wasmtime startup paths. None of these is named "cold start".

use super::stats::{hist, record, Percentiles};
use crate::config::SandboxConfig;
use crate::error::Result;
use crate::observe::Metrics;
use crate::sandbox::{self, Capabilities, Sandbox, ECHO_TOOL_WAT};
use serde::Serialize;
use std::sync::Arc;
use std::time::Instant;
use wasmtime::{Engine, Instance, Linker, Module};

const WASMTIME_VERSION: &str = "26.0.1";

#[derive(Clone, Debug, Serialize)]
pub struct WasmReport {
    pub wasmtime_version: String,
    pub module_wat_bytes: usize,
    pub module_wasm_bytes: usize,
    pub pooling: PoolingRecord,
    pub warmup: Warmup,
    pub compile_instantiate: NamedPath,
    pub instantiate_only: NamedPath,
    pub pooled_instance_startup: NamedPath,
}

#[derive(Clone, Debug, Serialize)]
pub struct PoolingRecord {
    pub enabled_for_pooled_path: bool,
    pub pool_instances: u32,
    pub memory_limit_bytes: usize,
    pub fuel: u64,
}

#[derive(Clone, Debug, Serialize)]
pub struct Warmup {
    pub compile_instantiate_warmup: u32,
    pub instantiate_only_warmup: u32,
    pub pooled_warmup: u32,
}

#[derive(Clone, Debug, Serialize)]
pub struct NamedPath {
    pub name: &'static str,
    pub what: &'static str,
    pub iters: u32,
    pub latencies: Percentiles,
}

pub fn run() -> Result<WasmReport> {
    let wasm = wat::parse_str(ECHO_TOOL_WAT).map_err(|e| {
        crate::error::Error::Sandbox(format!("wat parse: {e}"))
    })?;
    let cfg = SandboxConfig::default();

    let compile = bench_compile_instantiate(&wasm, &cfg, 4, 80)?;
    let instantiate = bench_instantiate_only(&wasm, &cfg, 64, 2_000)?;
    let pooled = bench_pooled(&cfg, 64, 2_000)?;

    Ok(WasmReport {
        wasmtime_version: WASMTIME_VERSION.into(),
        module_wat_bytes: ECHO_TOOL_WAT.len(),
        module_wasm_bytes: wasm.len(),
        pooling: PoolingRecord {
            enabled_for_pooled_path: true,
            pool_instances: cfg.pool_instances,
            memory_limit_bytes: cfg.memory_limit_bytes,
            fuel: cfg.fuel,
        },
        warmup: Warmup {
            compile_instantiate_warmup: 4,
            instantiate_only_warmup: 64,
            pooled_warmup: 64,
        },
        compile_instantiate: NamedPath {
            name: "compile+instantiate",
            what: "new Engine (on-demand), Module::new from wasm bytes, Linker, Store, instantiate, call export `run`",
            iters: 80,
            latencies: compile,
        },
        instantiate_only: NamedPath {
            name: "instantiate-only",
            what: "Engine+Module already compiled (pooling off). New Store, instantiate, call export `run`",
            iters: 2_000,
            latencies: instantiate,
        },
        pooled_instance_startup: NamedPath {
            name: "pooled-instance startup",
            what: "Pooling allocator Engine+Module already compiled. New Store, instantiate from pool, call export `run`. This is NOT a cold start.",
            iters: 2_000,
            latencies: pooled,
        },
    })
}

fn engine_on_demand(cfg: &SandboxConfig) -> Result<Engine> {
    let mut c = cfg.clone();
    c.pooling = false;
    Ok(sandbox::build_engine(&c)?.0)
}

fn one_shot_from_bytes(wasm: &[u8], cfg: &SandboxConfig) -> Result<()> {
    let engine = engine_on_demand(cfg)?;
    let module = Module::new(&engine, wasm)?;
    let mut linker = Linker::new(&engine);
    sandbox::register_host(&mut linker)?;
    let mut store = sandbox::store_for(&engine, cfg)?;
    let instance: Instance = linker.instantiate(&mut store, &module)?;
    sandbox::call_run(&mut store, instance, b"x")?;
    Ok(())
}

fn bench_compile_instantiate(
    wasm: &[u8],
    cfg: &SandboxConfig,
    warmup: u32,
    iters: u32,
) -> Result<Percentiles> {
    for _ in 0..warmup {
        one_shot_from_bytes(wasm, cfg)?;
    }
    let mut h = hist();
    for _ in 0..iters {
        let t0 = Instant::now();
        one_shot_from_bytes(wasm, cfg)?;
        record(&mut h, t0.elapsed().as_nanos() as u64);
    }
    Ok(Percentiles::from_hist(&h))
}

fn bench_instantiate_only(
    wasm: &[u8],
    cfg: &SandboxConfig,
    warmup: u32,
    iters: u32,
) -> Result<Percentiles> {
    let engine = engine_on_demand(cfg)?;
    let module = Module::new(&engine, wasm)?;
    let mut linker = Linker::new(&engine);
    sandbox::register_host(&mut linker)?;
    let run_once = |linker: &Linker<sandbox::HostState>| -> Result<()> {
        let mut store = sandbox::store_for(&engine, cfg)?;
        let instance = linker.instantiate(&mut store, &module)?;
        sandbox::call_run(&mut store, instance, b"x")?;
        Ok(())
    };
    for _ in 0..warmup {
        run_once(&linker)?;
    }
    let mut h = hist();
    for _ in 0..iters {
        let t0 = Instant::now();
        run_once(&linker)?;
        record(&mut h, t0.elapsed().as_nanos() as u64);
    }
    Ok(Percentiles::from_hist(&h))
}

fn bench_pooled(cfg: &SandboxConfig, warmup: u32, iters: u32) -> Result<Percentiles> {
    let mut pooled = cfg.clone();
    pooled.pooling = true;
    let metrics = Arc::new(Metrics::new());
    let sandbox = Sandbox::new(pooled, crate::config::IsolationMode::Off, metrics)?;
    if !sandbox.pooling_enabled() {
        tracing::warn!("pooling allocator did not engage; pooled-instance path used on-demand");
    }
    let req = crate::sandbox::ToolRequest {
        agent: crate::ids::AgentId(1),
        tool: "echo".into(),
        input: b"x".to_vec(),
        caps: Capabilities::tool_default(),
    };
    for _ in 0..warmup {
        let _ = sandbox.invoke(&req)?;
    }
    let mut h = hist();
    for _ in 0..iters {
        let t0 = Instant::now();
        let _ = sandbox.invoke(&req)?;
        record(&mut h, t0.elapsed().as_nanos() as u64);
    }
    Ok(Percentiles::from_hist(&h))
}
