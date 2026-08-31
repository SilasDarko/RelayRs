//! Validation harness. Splits measurements that the original `bench resume`
//! suite conflated. Does not change runtime implementations to chase numbers.

pub mod env;
pub mod memory;
pub mod replay;
pub mod seccomp;
pub mod stats;
pub mod tiering;
pub mod transport;
pub mod wasm;

use crate::error::Result;
use serde::Serialize;
use stats::Percentiles;
use std::path::{Path, PathBuf};

pub use stats::Percentiles as BenchPercentiles;

#[derive(Clone, Debug, Serialize)]
pub struct ValidationReport {
    pub artifacts_dir: String,
    pub environment: env::Environment,
    pub wasmtime: wasm::WasmReport,
    pub transport: transport::TransportReport,
    pub memory: memory::MemoryReport,
    pub tiering: tiering::TieringReport,
    pub replay: replay::ReplayReport,
    pub seccomp: seccomp::SeccompReport,
}

impl ValidationReport {
    pub fn render_text(&self) -> String {
        let mut s = String::new();
        s.push_str("RelayRS benchmark validation (measured, not hardcoded)\n");
        s.push_str(&format!("  artifacts        {}\n", self.artifacts_dir));
        s.push_str(&format!(
            "  env              {} / {} / {}  rustc={} wasmtime={} profile={}\n",
            self.environment.os,
            self.environment.cpu_model,
            self.environment.kernel,
            self.environment.rustc,
            self.environment.wasmtime,
            self.environment.build_profile
        ));
        s.push_str(&format!(
            "  storage          {} ({})\n",
            self.environment.storage.classified_as, self.environment.storage.fs_type
        ));
        let w = &self.wasmtime;
        s.push_str("\n  Wasmtime (do not call the pooled number cold-start)\n");
        s.push_str(&format!(
            "    compile+instantiate     p50={:.1}us p95={:.1}us p99={:.1}us  n={}\n",
            w.compile_instantiate.latencies.p50_us(),
            w.compile_instantiate.latencies.p95_us(),
            w.compile_instantiate.latencies.p99_us(),
            w.compile_instantiate.iters
        ));
        s.push_str(&format!(
            "    instantiate-only        p50={:.1}us p95={:.1}us p99={:.1}us  n={}\n",
            w.instantiate_only.latencies.p50_us(),
            w.instantiate_only.latencies.p95_us(),
            w.instantiate_only.latencies.p99_us(),
            w.instantiate_only.iters
        ));
        s.push_str(&format!(
            "    pooled-instance startup p50={:.1}us p95={:.1}us p99={:.1}us  n={}\n",
            w.pooled_instance_startup.latencies.p50_us(),
            w.pooled_instance_startup.latencies.p95_us(),
            w.pooled_instance_startup.latencies.p99_us(),
            w.pooled_instance_startup.iters
        ));
        s.push_str(&format!(
            "    module                 wat={}B wasm={}B  wasmtime {}\n",
            w.module_wat_bytes, w.module_wasm_bytes, w.wasmtime_version
        ));

        s.push_str("\n  Transport (same-process shm one-way vs socket; labeled separately)\n");
        for row in &self.transport.payloads {
            let shm = &row.shm_same_process;
            let ow = shm.one_way.as_ref();
            s.push_str(&format!(
                "    shm {}B one-way p50={}ns p99={}ns  {:.0} msgs/s {:.1} MiB/s\n",
                row.payload_bytes,
                ow.map(|p| p.p50_ns).unwrap_or(0),
                ow.map(|p| p.p99_ns).unwrap_or(0),
                shm.msgs_per_sec,
                shm.mib_per_sec
            ));
            if let Some(xp) = &row.shm_cross_process {
                let xow = xp.one_way.as_ref();
                s.push_str(&format!(
                    "    shm {}B cross-proc one-way p50={}ns p99={}ns  {:.0} msgs/s\n",
                    row.payload_bytes,
                    xow.map(|p| p.p50_ns).unwrap_or(0),
                    xow.map(|p| p.p99_ns).unwrap_or(0),
                    xp.msgs_per_sec
                ));
            }
            let sock = &row.socket_same_process;
            s.push_str(&format!(
                "    sock {}B one-way p50={}ns  RTT p50={}ns  {:.0} msgs/s\n",
                row.payload_bytes,
                sock.one_way.as_ref().map(|p| p.p50_ns).unwrap_or(0),
                sock.rtt.as_ref().map(|p| p.p50_ns).unwrap_or(0),
                sock.msgs_per_sec
            ));
        }

        s.push_str("\n  Agents (RSS is the whole process, not 64× context)\n");
        for row in &self.memory.scale {
            s.push_str(&format!(
                "    n={:<3} rss={} KiB  logical={} KiB  DRAM={} KiB  fs={} KiB  promo={} evict={}  {}\n",
                row.agents,
                row.rss_bytes / 1024,
                row.logical_context_bytes / 1024,
                row.dram_resident_bytes / 1024,
                row.filesystem_resident_bytes / 1024,
                row.promotions,
                row.evictions,
                if row.tiering_activated { "tiering" } else { "no-tiering" }
            ));
        }
        let st = &self.memory.stress;
        s.push_str(&format!(
            "    stress n={} rss={} KiB logical={} KiB DRAM={} KiB fs={} KiB promo={} evict={}\n",
            st.agents,
            st.rss_bytes / 1024,
            st.logical_context_bytes / 1024,
            st.dram_resident_bytes / 1024,
            st.filesystem_resident_bytes / 1024,
            st.promotions,
            st.evictions
        ));

        s.push_str(&format!(
            "\n  Context tiering on {} ({})\n",
            self.tiering.storage_label, self.tiering.storage.fs_type
        ));
        s.push_str(&format!(
            "    DRAM hit            p50={}ns p99={}ns\n",
            self.tiering.dram_hit.latencies.p50_ns, self.tiering.dram_hit.latencies.p99_ns
        ));
        s.push_str(&format!(
            "    cold sequential     p50={}ns p99={}ns\n",
            self.tiering.cold_sequential.latencies.p50_ns,
            self.tiering.cold_sequential.latencies.p99_ns
        ));
        s.push_str(&format!(
            "    cold random         p50={}ns p99={}ns\n",
            self.tiering.cold_random.latencies.p50_ns, self.tiering.cold_random.latencies.p99_ns
        ));
        s.push_str(&format!(
            "    promote             p50={}ns p99={}ns\n",
            self.tiering.promote.latencies.p50_ns, self.tiering.promote.latencies.p99_ns
        ));
        s.push_str(&format!(
            "    evict-path insert   p50={}ns p99={}ns  promo={} evict={}\n",
            self.tiering.evict.latencies.p50_ns,
            self.tiering.evict.latencies.p99_ns,
            self.tiering.promotions,
            self.tiering.evictions
        ));

        s.push_str("\n  Replay (event count, not '48-hour sessions')\n");
        for row in &self.replay.by_event_count {
            s.push_str(&format!(
                "    {} events  {:.4}s  {:.0} ev/s  journal={}B  checksum_ok={} mismatches={}\n",
                row.actual_events,
                row.wall_sec,
                row.events_per_sec,
                row.journal_bytes,
                row.fingerprint_repeat_match && row.mismatches == 0,
                row.mismatches
            ));
        }
        let v = &self.replay.virtual_48h_reference;
        s.push_str(&format!(
            "    virtual-48h ref     {} events, {:.4}s wall, {:.2} virt-hours (synthetic timeline)\n",
            v.events, v.wall_sec, v.virt_hours
        ));

        s.push_str(&format!(
            "\n  seccomp              applied={}  write_ok={:?}  unshare_blocked={:?}\n    {}\n",
            self.seccomp.enforcement.filter_applied,
            self.seccomp.enforcement.allowed_write_succeeded,
            self.seccomp.enforcement.denied_unshare_blocked,
            self.seccomp.claim_allowed
        ));
        s
    }
}

pub fn run_validation(out_root: &Path) -> Result<ValidationReport> {
    let probe = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    let environment = env::capture(&probe);
    let stamp = env::dir_stamp();
    let dir = out_root.join(&stamp);
    std::fs::create_dir_all(&dir)?;

    eprintln!("[validate] wasmtime paths…");
    let wasmtime = wasm::run()?;
    eprintln!("[validate] transport…");
    let transport = transport::run()?;
    eprintln!("[validate] memory scale…");
    let memory = memory::run()?;
    eprintln!("[validate] context tiering…");
    let tiering = tiering::run()?;
    eprintln!("[validate] replay…");
    let replay = replay::run()?;
    eprintln!("[validate] seccomp…");
    let seccomp = seccomp::run();

    write_json(&dir.join("environment.json"), &environment)?;
    write_json(&dir.join("wasmtime.json"), &wasmtime)?;
    write_json(&dir.join("transport.json"), &transport)?;
    write_json(&dir.join("memory.json"), &memory)?;
    write_json(&dir.join("tiering.json"), &tiering)?;
    write_json(&dir.join("replay.json"), &replay)?;
    write_json(&dir.join("seccomp.json"), &seccomp)?;

    let report = ValidationReport {
        artifacts_dir: dir.display().to_string(),
        environment,
        wasmtime,
        transport,
        memory,
        tiering,
        replay,
        seccomp,
    };
    write_json(&dir.join("summary.json"), &report)?;
    Ok(report)
}

fn write_json<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    let bytes = serde_json::to_vec_pretty(value)?;
    std::fs::write(path, bytes)?;
    Ok(())
}

/// Back-compat entry used by `relayrs bench resume` and `cargo bench -p resume`.
pub fn run_resume() -> Result<ValidationReport> {
    run_validation(Path::new("benchmarks/results"))
}

pub fn ipc_worker(
    ring: PathBuf,
    ready: PathBuf,
    samples: PathBuf,
    payload: usize,
    count: u32,
    slot_bytes: usize,
    slots: usize,
) -> Result<()> {
    transport::ipc_worker(ring, ready, samples, payload, count, slot_bytes, slots)
}

// Keep old names compiling for the thin cargo-bench wrappers that still
// exist; they now point at the split measurements.
pub fn bench_wasm_cold_start(iters: u32) -> Result<(Percentiles, bool, String)> {
    let _ = iters;
    let r = wasm::run()?;
    Ok((
        r.pooled_instance_startup.latencies,
        true,
        "see wasmtime.json; pooled-instance startup is not a cold start".into(),
    ))
}

pub fn bench_wasm_instantiate(iters: u32) -> Result<Percentiles> {
    let _ = iters;
    Ok(wasm::run()?.instantiate_only.latencies)
}

pub fn bench_shm(iters: u32, payload: usize) -> Result<(Percentiles, Percentiles, f64)> {
    let _ = (iters, payload);
    let r = transport::run()?;
    let row = r
        .payloads
        .iter()
        .find(|p| p.payload_bytes == 64)
        .or_else(|| r.payloads.first())
        .expect("payloads");
    Ok((
        row.shm_same_process
            .one_way
            .clone()
            .unwrap_or_else(|| Percentiles::from_hist(&stats::hist())),
        row.shm_same_process
            .rtt
            .clone()
            .unwrap_or_else(|| Percentiles::from_hist(&stats::hist())),
        row.shm_same_process.msgs_per_sec,
    ))
}

pub fn bench_socket(iters: u32) -> Result<(Percentiles, f64)> {
    let _ = iters;
    let r = transport::run()?;
    let row = r.payloads.iter().find(|p| p.payload_bytes == 64).unwrap();
    Ok((
        row.socket_same_process
            .rtt
            .clone()
            .unwrap_or_else(|| Percentiles::from_hist(&stats::hist())),
        row.socket_same_process.msgs_per_sec,
    ))
}

pub fn bench_concurrent_agents(n: u32) -> Result<(u64, u64, bool)> {
    let _ = n;
    let r = memory::run()?;
    let row = r.scale.iter().find(|s| s.agents == 64).unwrap_or(&r.stress);
    Ok((row.rss_bytes, row.per_agent_rss_bytes, row.oom))
}

pub fn bench_replay_48h() -> Result<(usize, f64, f64, f64)> {
    let r = replay::run()?;
    let v = r.virtual_48h_reference;
    Ok((v.events, v.wall_sec, v.virt_hours, 0.0))
}

pub fn bench_context_tiers() -> Result<(u64, u64, u64, u64, Percentiles, Percentiles, Percentiles)>
{
    let r = tiering::run()?;
    Ok((
        r.promotions,
        r.evictions,
        r.hot_bytes,
        r.cold_bytes,
        r.promote.latencies,
        r.evict.latencies,
        r.dram_hit.latencies,
    ))
}
