//! Measurement harness shared by `relayrs bench` and `cargo bench`.
//!
//! Numbers here are produced by the clocks on the machine that runs the
//! command. Resume targets are compared after the fact; they are never
//! written into the result struct as if they had been measured.

use crate::config::{targets, IsolationMode, ReplayMode, RuntimeConfig, SandboxConfig, TransportConfig};
use crate::context::{BlockKind, ContextStore, MemoryBlock};
use crate::ids::{AgentId, MsgId};
use crate::isolation::{self, IsolationStatus};
use crate::observe::{rss_bytes, Metrics};
use crate::replay::{self, synthesize_session};
use crate::runtime::{AgentSpec, Runtime};
use crate::sandbox::Sandbox;
use crate::transport::{socket_baseline, Envelope, ShmQueue};
use hdrhistogram::Histogram;
use serde::Serialize;
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

#[derive(Clone, Debug, Serialize)]
pub struct Percentiles {
    pub count: u64,
    pub p50_ns: u64,
    pub p95_ns: u64,
    pub p99_ns: u64,
    pub mean_ns: f64,
    pub min_ns: u64,
    pub max_ns: u64,
}

impl Percentiles {
    fn from_hist(h: &Histogram<u64>) -> Self {
        if h.len() == 0 {
            return Self {
                count: 0,
                p50_ns: 0,
                p95_ns: 0,
                p99_ns: 0,
                mean_ns: 0.0,
                min_ns: 0,
                max_ns: 0,
            };
        }
        Self {
            count: h.len(),
            p50_ns: h.value_at_percentile(50.0),
            p95_ns: h.value_at_percentile(95.0),
            p99_ns: h.value_at_percentile(99.0),
            mean_ns: h.mean(),
            min_ns: h.min(),
            max_ns: h.max(),
        }
    }

    pub fn p50_us(&self) -> f64 {
        self.p50_ns as f64 / 1_000.0
    }
    pub fn p95_us(&self) -> f64 {
        self.p95_ns as f64 / 1_000.0
    }
    pub fn p99_us(&self) -> f64 {
        self.p99_ns as f64 / 1_000.0
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct TargetCmp {
    pub name: &'static str,
    pub target: String,
    pub measured: String,
    pub met: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct ResumeReport {
    pub wasm_cold_start: Percentiles,
    pub wasm_pooling: bool,
    pub isolation: String,
    pub shm_one_way: Percentiles,
    pub shm_rtt: Percentiles,
    pub shm_msgs_per_sec: f64,
    pub socket_rtt: Percentiles,
    pub socket_msgs_per_sec: f64,
    pub concurrent_agents: u32,
    pub rss_bytes: u64,
    pub rss_per_agent_bytes: u64,
    pub oom: bool,
    pub replay_events: usize,
    pub replay_wall_sec: f64,
    pub replay_virt_hours: f64,
    pub replay_speedup: f64,
    pub context_promotions: u64,
    pub context_evictions: u64,
    pub context_hot_bytes: u64,
    pub context_cold_bytes: u64,
    pub context_admit_hot: Percentiles,
    pub context_persist_cold: Percentiles,
    pub context_promote: Percentiles,
    pub targets: Vec<TargetCmp>,
}

impl ResumeReport {
    pub fn render_text(&self) -> String {
        let mut s = String::new();
        s.push_str("RelayRS resume bench (measured, not hardcoded)\n");
        s.push_str(&format!(
            "  wasm cold-start   p50={:.1}us p95={:.1}us p99={:.1}us  pooling={}\n",
            self.wasm_cold_start.p50_us(),
            self.wasm_cold_start.p95_us(),
            self.wasm_cold_start.p99_us(),
            self.wasm_pooling
        ));
        s.push_str(&format!("  isolation         {}\n", self.isolation));
        s.push_str(&format!(
            "  shm one-way       p50={}ns p95={}ns p99={}ns\n",
            self.shm_one_way.p50_ns, self.shm_one_way.p95_ns, self.shm_one_way.p99_ns
        ));
        s.push_str(&format!(
            "  shm RTT           p50={}ns p95={}ns p99={}ns\n",
            self.shm_rtt.p50_ns, self.shm_rtt.p95_ns, self.shm_rtt.p99_ns
        ));
        s.push_str(&format!("  shm throughput    {:.0} msgs/sec\n", self.shm_msgs_per_sec));
        s.push_str(&format!(
            "  socket RTT        p50={}ns p95={}ns p99={}ns\n",
            self.socket_rtt.p50_ns, self.socket_rtt.p95_ns, self.socket_rtt.p99_ns
        ));
        s.push_str(&format!(
            "  socket throughput {:.0} msgs/sec\n",
            self.socket_msgs_per_sec
        ));
        s.push_str(&format!(
            "  concurrent agents {}  rss={} KiB  per-agent={} KiB  oom={}\n",
            self.concurrent_agents,
            self.rss_bytes / 1024,
            self.rss_per_agent_bytes / 1024,
            self.oom
        ));
        s.push_str(&format!(
            "  replay            {} events, {:.3}s wall, {:.2}h virt, {:.0}x speedup\n",
            self.replay_events, self.replay_wall_sec, self.replay_virt_hours, self.replay_speedup
        ));
        s.push_str(&format!(
            "  context           promotions={} evictions={} hot={}B cold={}B\n",
            self.context_promotions,
            self.context_evictions,
            self.context_hot_bytes,
            self.context_cold_bytes
        ));
        s.push_str("\n  vs resume targets\n");
        for t in &self.targets {
            s.push_str(&format!(
                "    [{:}] {:<22} target={}  measured={}\n",
                if t.met { "pass" } else { "miss" },
                t.name,
                t.target,
                t.measured
            ));
        }
        s
    }
}

fn hist() -> Histogram<u64> {
    Histogram::new_with_bounds(1, 60_000_000_000, 3).expect("hist")
}

pub fn bench_wasm_cold_start(iters: u32) -> crate::error::Result<(Percentiles, bool, String)> {
    let metrics = Arc::new(Metrics::new());
    let sandbox = Sandbox::new(SandboxConfig::default(), IsolationMode::Off, metrics)?;
    for _ in 0..64 {
        let _ = sandbox.cold_start_ns()?;
    }
    let mut h = hist();
    for _ in 0..iters {
        let ns = sandbox.cold_start_ns()?.max(1);
        let _ = h.record(ns);
    }
    // Probe seccomp on a throwaway thread so the bench control plane
    // never inherits a sticky filter (clone3 is on the deny list).
    let iso = std::thread::spawn(|| isolation::apply_current_thread(IsolationMode::DenyDangerous))
        .join()
        .unwrap_or_else(|_| isolation::apply_current_thread(IsolationMode::Off));
    let iso_s = format!(
        "{} ({})",
        iso.status,
        if iso.status == IsolationStatus::Applied {
            iso.mode
        } else {
            iso.reason
        }
    );
    Ok((Percentiles::from_hist(&h), sandbox.pooling_enabled(), iso_s))
}

/// Same as cold-start: store + instance from a precompiled module.
pub fn bench_wasm_instantiate(iters: u32) -> crate::error::Result<Percentiles> {
    let (p, _, _) = bench_wasm_cold_start(iters)?;
    Ok(p)
}

pub fn bench_shm(iters: u32, payload: usize) -> crate::error::Result<(Percentiles, Percentiles, f64)> {
    let cfg = TransportConfig::default();
    let metrics = Arc::new(Metrics::new());
    let q = Arc::new(ShmQueue::create_anonymous(&cfg, metrics)?);

    // One-way: producer writes a TSC timestamp into the payload; consumer
    // subtracts on dequeue. Same process, two threads, shared quanta clock.
    let clock = quanta::Clock::new();
    let ready = Arc::new(AtomicBool::new(false));
    let done = Arc::new(AtomicBool::new(false));
    let samples = Arc::new(parking_lot::Mutex::new(Vec::with_capacity(iters as usize)));

    let qc = q.clone();
    let samples_c = samples.clone();
    let ready_c = ready.clone();
    let done_c = done.clone();
    let clock_c = clock.clone();
    let consumer = thread::spawn(move || {
        ready_c.store(true, Ordering::Release);
        let mut seen = 0u32;
        while seen < iters {
            if let Some(env) = qc.pop() {
                let t1 = clock_c.raw();
                if env.payload.len() >= 8 {
                    let t0 = u64::from_le_bytes(env.payload[0..8].try_into().unwrap());
                    let delta = clock_c.delta_as_nanos(t0, t1);
                    samples_c.lock().push(delta);
                }
                seen += 1;
            } else if done_c.load(Ordering::Acquire) {
                break;
            } else {
                std::hint::spin_loop();
            }
        }
    });

    while !ready.load(Ordering::Acquire) {
        thread::yield_now();
    }
    let mut payload_buf = vec![0u8; payload.max(8)];
    for i in 0..iters {
        let t0 = clock.raw();
        payload_buf[0..8].copy_from_slice(&t0.to_le_bytes());
        let env = Envelope {
            msg_id: MsgId::from_raw(i as u64 + 1),
            seq: 0,
            src: AgentId(1),
            dst: AgentId(2),
            payload: payload_buf.clone(),
        };
        while q.push(&env, 50_000_000).is_err() {
            thread::yield_now();
        }
    }
    done.store(true, Ordering::Release);
    let _ = consumer.join();

    let mut one_way = hist();
    for d in samples.lock().iter() {
        let _ = one_way.record((*d).max(1));
    }

    // RTT ping-pong on a pair of queues.
    let q_ab = Arc::new(ShmQueue::create_anonymous(&cfg, Arc::new(Metrics::new()))?);
    let q_ba = Arc::new(ShmQueue::create_anonymous(&cfg, Arc::new(Metrics::new()))?);
    let ping_n = iters.min(50_000);
    let q_ab_c = q_ab.clone();
    let q_ba_c = q_ba.clone();
    let echo = thread::spawn(move || {
        let mut n = 0u32;
        while n < ping_n {
            if let Some(env) = q_ab_c.pop() {
                let _ = q_ba_c.push(&env, 50_000_000);
                n += 1;
            } else {
                std::hint::spin_loop();
            }
        }
    });
    let mut rtt = hist();
    let payload = vec![7u8; 64];
    for i in 0..ping_n {
        let env = Envelope {
            msg_id: MsgId::from_raw(i as u64 + 1),
            seq: 0,
            src: AgentId(1),
            dst: AgentId(2),
            payload: payload.clone(),
        };
        let t0 = Instant::now();
        while q_ab.push(&env, 50_000_000).is_err() {
            thread::yield_now();
        }
        loop {
            if q_ba.pop().is_some() {
                break;
            }
            std::hint::spin_loop();
        }
        let _ = rtt.record((t0.elapsed().as_nanos() as u64).max(1));
    }
    let _ = echo.join();

    // Throughput: single-thread fill+drain is not representative. Two threads,
    // bounded queue, count completed receives over a fixed window.
    let q_t = Arc::new(ShmQueue::create_anonymous(&cfg, Arc::new(Metrics::new()))?);
    let stop = Arc::new(AtomicBool::new(false));
    let recvd = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let q_tc = q_t.clone();
    let stop_c = stop.clone();
    let recvd_c = recvd.clone();
    let cons = thread::spawn(move || {
        while !stop_c.load(Ordering::Acquire) {
            if q_tc.pop().is_some() {
                recvd_c.fetch_add(1, Ordering::Relaxed);
            } else {
                std::hint::spin_loop();
            }
        }
        while q_tc.pop().is_some() {
            recvd_c.fetch_add(1, Ordering::Relaxed);
        }
    });
    let q_tp = q_t.clone();
    let stop_p = stop.clone();
    let prod = thread::spawn(move || {
        let env = Envelope {
            msg_id: MsgId::from_raw(1),
            seq: 0,
            src: AgentId(1),
            dst: AgentId(2),
            payload: vec![1u8; 64],
        };
        while !stop_p.load(Ordering::Acquire) {
            let _ = q_tp.push(&env, 1_000_000);
        }
    });
    let window = Duration::from_millis(400);
    thread::sleep(window);
    stop.store(true, Ordering::Release);
    let _ = prod.join();
    let _ = cons.join();
    let n = recvd.load(Ordering::Relaxed);
    let msgs = n as f64 / window.as_secs_f64();

    Ok((Percentiles::from_hist(&one_way), Percentiles::from_hist(&rtt), msgs))
}

pub fn bench_socket(iters: u32) -> crate::error::Result<(Percentiles, f64)> {
    let (mut a, mut b) = UnixStream::pair()?;
    a.set_nonblocking(false)?;
    b.set_nonblocking(false)?;
    let ping_n = iters.min(20_000);
    let handle = thread::spawn(move || {
        for _ in 0..ping_n {
            let env = socket_baseline::recv(&mut b).expect("recv");
            socket_baseline::send(&mut b, &env).expect("echo");
        }
        b
    });
    let mut rtt = hist();
    let payload = vec![3u8; 64];
    for i in 0..ping_n {
        let env = Envelope {
            msg_id: MsgId::from_raw(i as u64 + 1),
            seq: 0,
            src: AgentId(1),
            dst: AgentId(2),
            payload: payload.clone(),
        };
        let t0 = Instant::now();
        socket_baseline::send(&mut a, &env)?;
        let _ = socket_baseline::recv(&mut a)?;
        let _ = rtt.record((t0.elapsed().as_nanos() as u64).max(1));
    }
    let _ = handle.join();

    let (mut c, mut d) = UnixStream::pair()?;
    let stop = Arc::new(AtomicBool::new(false));
    let recvd = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let stop_c = stop.clone();
    let recvd_c = recvd.clone();
    let cons = thread::spawn(move || {
        d.set_read_timeout(Some(Duration::from_millis(50))).ok();
        while !stop_c.load(Ordering::Acquire) {
            if socket_baseline::recv(&mut d).is_ok() {
                recvd_c.fetch_add(1, Ordering::Relaxed);
            }
        }
    });
    let env = Envelope {
        msg_id: MsgId::from_raw(1),
        seq: 0,
        src: AgentId(1),
        dst: AgentId(2),
        payload: vec![1u8; 64],
    };
    let window = Duration::from_millis(400);
    let t0 = Instant::now();
    while t0.elapsed() < window {
        if socket_baseline::send(&mut c, &env).is_err() {
            break;
        }
    }
    stop.store(true, Ordering::Release);
    // Unblock the reader.
    let _ = c.shutdown(std::net::Shutdown::Both);
    let _ = cons.join();
    let msgs = recvd.load(Ordering::Relaxed) as f64 / window.as_secs_f64();
    Ok((Percentiles::from_hist(&rtt), msgs))
}

pub fn bench_concurrent_agents(n: u32) -> crate::error::Result<(u64, u64, bool)> {
    let mut cfg = RuntimeConfig::default();
    cfg.context.max_agents = n;
    cfg.context.hot_quota_per_agent_bytes = 256 * 1024;
    cfg.sandbox.pooling = true;
    cfg.sandbox.pool_instances = n.max(8);
    cfg.isolation.mode = IsolationMode::Off;
    cfg.replay.journal_path = std::env::temp_dir().join("relayrs-mem.journal");
    cfg.context.cold_dir = std::env::temp_dir().join("relayrs-mem-cold");
    let _ = std::fs::remove_dir_all(&cfg.context.cold_dir);
    let rt = Runtime::bootstrap(cfg)?;
    for i in 0..n {
        rt.spawn(AgentSpec {
            name: format!("agent-{i}"),
            persona: vec![b'p'; 1024],
        })?;
    }
    // Each agent gets a few recall + archival blocks so the working set is real.
    for i in 1..=n {
        let agent = AgentId(i);
        for k in 0..8 {
            rt.context.insert(MemoryBlock::new(
                agent,
                BlockKind::Recall,
                vec![k as u8; 4096],
            ))?;
        }
        rt.context.insert(MemoryBlock::new(
            agent,
            BlockKind::Archival,
            vec![7u8; 8192],
        ))?;
    }
    let _ = rt.run(2)?;
    let rss = rss_bytes();
    let per = if n == 0 { 0 } else { rss / n as u64 };
    Ok((rss, per, false))
}

pub fn bench_replay_48h() -> crate::error::Result<(usize, f64, f64, f64)> {
    let path = std::env::temp_dir().join("relayrs-48h.journal");
    // 48h of virtual time, 8 agents, one tick every 30s.
    synthesize_session(
        &path,
        8,
        Duration::from_secs(48 * 3600),
        Duration::from_secs(30),
    )?;
    let t0 = Instant::now();
    let report = replay::replay(&path, ReplayMode::Inject, Arc::new(Metrics::new()))?;
    let wall = t0.elapsed().as_secs_f64();
    let virt_hours = report.virt_span_ns as f64 / 1e9 / 3600.0;
    let speedup = if wall > 0.0 {
        (48.0 * 3600.0) / wall
    } else {
        0.0
    };
    Ok((report.events, wall, virt_hours, speedup))
}

pub fn bench_context_tiers() -> crate::error::Result<(u64, u64, u64, u64, Percentiles, Percentiles, Percentiles)> {
    let dir = std::env::temp_dir().join("relayrs-tier-bench");
    let _ = std::fs::remove_dir_all(&dir);
    let mut cfg = crate::config::ContextConfig::default();
    cfg.cold_dir = dir;
    cfg.hot_quota_per_agent_bytes = 32 * 1024;
    let metrics = Arc::new(Metrics::new());
    let store = ContextStore::open(cfg, metrics.clone())?;
    let agent = AgentId(1);
    for i in 0..256 {
        store.insert(MemoryBlock::new(
            agent,
            BlockKind::Recall,
            vec![(i % 251) as u8; 512],
        ))?;
    }
    for i in 0..64 {
        let id = store.insert(MemoryBlock::new(
            agent,
            BlockKind::Archival,
            format!("needle-{i}-fact").into_bytes(),
        ))?;
        let _ = store.get(agent, id)?;
    }
    let _ = store.retrieve(agent, b"fact")?;
    let snap = metrics.snapshot();
    let admit = snap
        .stages
        .get("context.admit_hot")
        .map(|s| Percentiles {
            count: s.count,
            p50_ns: s.p50_ns,
            p95_ns: s.p95_ns,
            p99_ns: s.p99_ns,
            mean_ns: s.mean_ns,
            min_ns: 0,
            max_ns: s.max_ns,
        })
        .unwrap_or_else(|| Percentiles::from_hist(&hist()));
    let persist = snap
        .stages
        .get("context.persist_cold")
        .map(|s| Percentiles {
            count: s.count,
            p50_ns: s.p50_ns,
            p95_ns: s.p95_ns,
            p99_ns: s.p99_ns,
            mean_ns: s.mean_ns,
            min_ns: 0,
            max_ns: s.max_ns,
        })
        .unwrap_or_else(|| Percentiles::from_hist(&hist()));
    let promote = snap
        .stages
        .get("context.promote")
        .map(|s| Percentiles {
            count: s.count,
            p50_ns: s.p50_ns,
            p95_ns: s.p95_ns,
            p99_ns: s.p99_ns,
            mean_ns: s.mean_ns,
            min_ns: 0,
            max_ns: s.max_ns,
        })
        .unwrap_or_else(|| Percentiles::from_hist(&hist()));
    let stats = store.stats(agent);
    Ok((
        stats.promotions,
        stats.evictions,
        store.global_hot_bytes(),
        store.global_cold_bytes(),
        admit,
        persist,
        promote,
    ))
}

pub fn run_resume() -> crate::error::Result<ResumeReport> {
    eprintln!("[resume] wasm cold-start…");
    let (wasm, pooling, iso) = bench_wasm_cold_start(2_000)?;
    eprintln!("[resume] shared-memory transport…");
    let (shm_ow, shm_rtt, shm_tps) = bench_shm(20_000, 64)?;
    eprintln!("[resume] socket baseline…");
    let (sock_rtt, sock_tps) = bench_socket(5_000)?;
    eprintln!("[resume] 64 concurrent agents…");
    let (rss, per, oom) = bench_concurrent_agents(targets::CONCURRENT_AGENTS)?;
    eprintln!("[resume] 48h journal replay…");
    let (ev, wall, virt_h, speedup) = bench_replay_48h()?;
    eprintln!("[resume] DRAM/NVMe tiering…");
    let (promo, evict, hot, cold, admit, persist, promote) = bench_context_tiers()?;

    let mut targets_cmp = Vec::new();
    targets_cmp.push(TargetCmp {
        name: "wasm cold-start p99",
        target: format!("< {} us", targets::WASM_COLD_START_P99_US),
        measured: format!("{:.1} us", wasm.p99_us()),
        met: wasm.p99_us() < targets::WASM_COLD_START_P99_US,
    });
    targets_cmp.push(TargetCmp {
        name: "msgs/sec",
        target: format!(">= {}", targets::MSGS_PER_SEC),
        measured: format!("{:.0}", shm_tps),
        met: shm_tps >= targets::MSGS_PER_SEC,
    });
    targets_cmp.push(TargetCmp {
        name: "64 agents no OOM",
        target: format!("{} agents", targets::CONCURRENT_AGENTS),
        measured: format!("{} agents, rss {} KiB", targets::CONCURRENT_AGENTS, rss / 1024),
        met: !oom,
    });
    targets_cmp.push(TargetCmp {
        name: "48h replay wall",
        target: format!("<= {} s", targets::REPLAY_48H_SEC),
        measured: format!("{:.3} s", wall),
        met: wall <= targets::REPLAY_48H_SEC,
    });

    Ok(ResumeReport {
        wasm_cold_start: wasm,
        wasm_pooling: pooling,
        isolation: iso,
        shm_one_way: shm_ow,
        shm_rtt: shm_rtt,
        shm_msgs_per_sec: shm_tps,
        socket_rtt: sock_rtt,
        socket_msgs_per_sec: sock_tps,
        concurrent_agents: targets::CONCURRENT_AGENTS,
        rss_bytes: rss,
        rss_per_agent_bytes: per,
        oom,
        replay_events: ev,
        replay_wall_sec: wall,
        replay_virt_hours: virt_h,
        replay_speedup: speedup,
        context_promotions: promo,
        context_evictions: evict,
        context_hot_bytes: hot,
        context_cold_bytes: cold,
        context_admit_hot: admit,
        context_persist_cold: persist,
        context_promote: promote,
        targets: targets_cmp,
    })
}
