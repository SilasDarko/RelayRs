//! Wasmtime sandbox: isolated tool execution with capability-based host
//! functions and configurable CPU / memory limits.

use crate::config::{IsolationMode, SandboxConfig};
use crate::error::{Error, Result};
use crate::ids::AgentId;
use crate::isolation::{self, IsolationReport};
use crate::observe::Metrics;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Instant;
use wasmtime::{
    Caller, Config, Engine, Instance, InstanceAllocationStrategy, Linker, Module, OptLevel,
    PoolingAllocationConfig, Store, StoreLimits, StoreLimitsBuilder, Strategy,
};

/// Guest tool shipped with the runtime. Echoes its input through `host_log`
/// and `host_emit` so capability checks are exercised on the hot path.
pub const ECHO_TOOL_WAT: &str = r#"
(module
  (import "relay" "host_log" (func $host_log (param i32 i32)))
  (import "relay" "host_emit" (func $host_emit (param i32 i32) (result i32)))
  (import "relay" "host_clock" (func $host_clock (result i64)))
  (memory (export "memory") 1)
  (func (export "run") (param $ptr i32) (param $len i32) (result i32)
    (call $host_log (local.get $ptr) (local.get $len))
    (drop (call $host_clock))
    (call $host_emit (local.get $ptr) (local.get $len)))
)
"#;

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Capabilities {
    pub log: bool,
    pub emit: bool,
    pub clock: bool,
    pub context_read: bool,
    pub context_write: bool,
}

impl Capabilities {
    pub fn none() -> Self {
        Self::default()
    }

    pub fn tool_default() -> Self {
        Self {
            log: true,
            emit: true,
            clock: true,
            context_read: false,
            context_write: false,
        }
    }

    pub fn all() -> Self {
        Self {
            log: true,
            emit: true,
            clock: true,
            context_read: true,
            context_write: true,
        }
    }
}

#[derive(Clone, Debug)]
pub struct ToolRequest {
    pub agent: AgentId,
    pub tool: String,
    pub input: Vec<u8>,
    pub caps: Capabilities,
}

#[derive(Clone, Debug)]
pub struct ToolResult {
    pub output: Vec<u8>,
    pub logs: Vec<Vec<u8>>,
    pub fuel_remaining: Option<u64>,
    pub instantiate_ns: u64,
    pub execute_ns: u64,
    pub isolation: IsolationReport,
}

pub(crate) struct HostState {
    caps: Capabilities,
    logs: Vec<Vec<u8>>,
    emitted: Option<Vec<u8>>,
    denied: Option<&'static str>,
    limits: StoreLimits,
}

impl HostState {
    pub(crate) fn new(caps: Capabilities, memory_limit: usize) -> Self {
        Self {
            caps,
            logs: Vec::new(),
            emitted: None,
            denied: None,
            limits: StoreLimitsBuilder::new()
                .memory_size(memory_limit)
                .instances(1)
                .tables(2)
                .memories(1)
                .trap_on_grow_failure(true)
                .build(),
        }
    }
}

pub struct Sandbox {
    engine: Engine,
    module: Module,
    linker: Linker<HostState>,
    config: SandboxConfig,
    pooling: bool,
    isolation_mode: crate::config::IsolationMode,
    metrics: Arc<Metrics>,
}

impl Sandbox {
    pub fn new(
        config: SandboxConfig,
        isolation_mode: crate::config::IsolationMode,
        metrics: Arc<Metrics>,
    ) -> Result<Self> {
        let (engine, pooling) = build_engine(&config)?;
        let module = Module::new(&engine, ECHO_TOOL_WAT)?;
        let mut linker = Linker::new(&engine);
        register_host(&mut linker)?;
        Ok(Self {
            engine,
            module,
            linker,
            config,
            pooling,
            isolation_mode,
            metrics,
        })
    }

    pub fn engine(&self) -> &Engine {
        &self.engine
    }

    pub fn pooling_enabled(&self) -> bool {
        self.pooling
    }

    pub fn module(&self) -> &Module {
        &self.module
    }

    fn new_store(&self, caps: Capabilities) -> Result<Store<HostState>> {
        let mut store = Store::new(
            &self.engine,
            HostState::new(caps, self.config.memory_limit_bytes),
        );
        store.limiter(|s| &mut s.limits);
        store.set_fuel(self.config.fuel)?;
        store.set_epoch_deadline(self.config.epoch_deadline);
        Ok(store)
    }

    /// Store construction + instance instantiation of an already-compiled
    /// module. This is **not** a compile-from-bytes cold path; see the
    /// validation benches for the three named measurements.
    pub fn instantiate_ns(&self) -> Result<u64> {
        let t0 = Instant::now();
        let mut store = self.new_store(Capabilities::tool_default())?;
        let _instance: Instance = self.linker.instantiate(&mut store, &self.module)?;
        Ok(t0.elapsed().as_nanos() as u64)
    }

    pub fn invoke(&self, req: &ToolRequest) -> Result<ToolResult> {
        if self.isolation_mode == IsolationMode::Off {
            return self.invoke_inner(req, isolation::apply_current_thread(IsolationMode::Off));
        }
        // Apply seccomp on a scoped worker so the control plane (journal,
        // transport, filesystem) never inherits the filter. Filters are
        // sticky for the worker thread, which exits when the invoke returns.
        std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    let report = isolation::apply_current_thread(self.isolation_mode);
                    self.invoke_inner(req, report)
                })
                .join()
                .map_err(|_| Error::Sandbox("sandbox worker thread panicked".into()))?
        })
    }

    fn invoke_inner(&self, req: &ToolRequest, isolation: IsolationReport) -> Result<ToolResult> {
        let t0 = Instant::now();
        let mut store = self.new_store(req.caps)?;
        let instance: Instance = self.linker.instantiate(&mut store, &self.module)?;
        let instantiate_ns = t0.elapsed().as_nanos() as u64;

        let memory = instance
            .get_memory(&mut store, "memory")
            .ok_or_else(|| Error::Sandbox("guest exported no memory".into()))?;
        let run = instance
            .get_typed_func::<(i32, i32), i32>(&mut store, "run")
            .map_err(|e| Error::Sandbox(format!("export run: {e}")))?;

        let ptr = 64i32;
        if req.input.len() > 1024 {
            return Err(Error::Sandbox("tool input exceeds 1KiB demo ABI".into()));
        }
        memory
            .write(&mut store, ptr as usize, &req.input)
            .map_err(|e| Error::Sandbox(format!("write input: {e}")))?;

        let t1 = Instant::now();
        let call = run.call(&mut store, (ptr, req.input.len() as i32));
        let execute_ns = t1.elapsed().as_nanos() as u64;

        if let Err(err) = call {
            if err.to_string().contains("fuel") {
                self.metrics
                    .sandbox_fuel_traps
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                return Err(Error::FuelExhausted);
            }
            return Err(Error::Sandbox(err.to_string()));
        }

        let fuel_remaining = store.get_fuel().ok();
        let host = store.data();
        if let Some(cap) = host.denied {
            return Err(Error::CapabilityDenied(cap));
        }
        let output = host.emitted.clone().unwrap_or_default();
        let logs = host.logs.clone();

        self.metrics
            .sandbox_invocations
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.metrics
            .record_stage("sandbox.instantiate", instantiate_ns);
        self.metrics.record_stage("sandbox.execute", execute_ns);

        let _ = (req.agent, req.tool.as_str());
        Ok(ToolResult {
            output,
            logs,
            fuel_remaining,
            instantiate_ns,
            execute_ns,
            isolation,
        })
    }
}

pub(crate) fn build_engine(config: &SandboxConfig) -> Result<(Engine, bool)> {
    let mut wt = Config::new();
    wt.strategy(Strategy::Cranelift);
    wt.cranelift_opt_level(OptLevel::Speed);
    wt.consume_fuel(true);
    wt.epoch_interruption(true);
    wt.wasm_simd(false);
    wt.wasm_relaxed_simd(false);
    wt.memory_init_cow(true);

    let mut pooling_on = false;
    if config.pooling {
        match pooling_strategy(config) {
            Ok(strategy) => {
                wt.allocation_strategy(strategy);
                pooling_on = true;
            }
            Err(err) => {
                tracing::warn!(error = %err, "pooling allocator unavailable; using on-demand");
                wt.allocation_strategy(InstanceAllocationStrategy::OnDemand);
            }
        }
    } else {
        wt.allocation_strategy(InstanceAllocationStrategy::OnDemand);
    }

    let engine = Engine::new(&wt)?;
    Ok((engine, pooling_on))
}

fn pooling_strategy(config: &SandboxConfig) -> Result<InstanceAllocationStrategy> {
    let mut pooling = PoolingAllocationConfig::default();
    pooling.total_memories(config.pool_instances);
    pooling.total_tables(config.pool_instances);
    pooling.total_core_instances(config.pool_instances);
    pooling.max_memory_size(config.memory_limit_bytes);
    pooling.table_elements(1024);
    Ok(InstanceAllocationStrategy::Pooling(pooling))
}

pub(crate) fn register_host(linker: &mut Linker<HostState>) -> Result<()> {
    linker.func_wrap(
        "relay",
        "host_log",
        |mut caller: Caller<'_, HostState>, ptr: i32, len: i32| {
            if !caller.data().caps.log {
                caller.data_mut().denied = Some("log");
                return;
            }
            if let Some(bytes) = read_guest(&mut caller, ptr, len) {
                caller.data_mut().logs.push(bytes);
            }
        },
    )?;
    linker.func_wrap(
        "relay",
        "host_emit",
        |mut caller: Caller<'_, HostState>, ptr: i32, len: i32| -> i32 {
            if !caller.data().caps.emit {
                caller.data_mut().denied = Some("emit");
                return -1;
            }
            match read_guest(&mut caller, ptr, len) {
                Some(bytes) => {
                    caller.data_mut().emitted = Some(bytes);
                    0
                }
                None => -2,
            }
        },
    )?;
    linker.func_wrap(
        "relay",
        "host_clock",
        |caller: Caller<'_, HostState>| -> i64 {
            if !caller.data().caps.clock {
                return -1;
            }
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos() as i64)
                .unwrap_or(0)
        },
    )?;
    Ok(())
}

fn read_guest(caller: &mut Caller<'_, HostState>, ptr: i32, len: i32) -> Option<Vec<u8>> {
    if ptr < 0 || len < 0 {
        return None;
    }
    let mem = caller.get_export("memory")?.into_memory()?;
    let mut buf = vec![0u8; len as usize];
    mem.read(&caller, ptr as usize, &mut buf).ok()?;
    Some(buf)
}

/// Compile-only helper used by tests that need a denied-capability trap.
pub fn invoke_with_caps(sandbox: &Sandbox, caps: Capabilities, input: &[u8]) -> Result<ToolResult> {
    sandbox.invoke(&ToolRequest {
        agent: AgentId(1),
        tool: "echo".into(),
        input: input.to_vec(),
        caps,
    })
}

pub(crate) fn store_for(engine: &Engine, cfg: &SandboxConfig) -> Result<Store<HostState>> {
    let mut store = Store::new(
        engine,
        HostState::new(Capabilities::tool_default(), cfg.memory_limit_bytes),
    );
    store.limiter(|s| &mut s.limits);
    store.set_fuel(cfg.fuel)?;
    store.set_epoch_deadline(cfg.epoch_deadline);
    Ok(store)
}

pub(crate) fn call_run(
    store: &mut Store<HostState>,
    instance: Instance,
    input: &[u8],
) -> Result<()> {
    let memory = instance
        .get_memory(&mut *store, "memory")
        .ok_or_else(|| Error::Sandbox("guest exported no memory".into()))?;
    let run = instance
        .get_typed_func::<(i32, i32), i32>(&mut *store, "run")
        .map_err(|e| Error::Sandbox(format!("export run: {e}")))?;
    let ptr = 64i32;
    memory
        .write(&mut *store, ptr as usize, input)
        .map_err(|e| Error::Sandbox(format!("write input: {e}")))?;
    run.call(&mut *store, (ptr, input.len() as i32))
        .map_err(|e| Error::Sandbox(e.to_string()))?;
    Ok(())
}
