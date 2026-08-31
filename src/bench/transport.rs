//! Shared-memory vs Unix-socket transport, same-process and cross-process.

use super::stats::{hist, record, Percentiles};
use crate::config::TransportConfig;
use crate::error::Result;
use crate::ids::{AgentId, MsgId};
use crate::observe::Metrics;
use crate::transport::{socket_baseline, Envelope, ShmQueue, SLOT_HEADER};
use serde::Serialize;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

const PAYLOADS: &[usize] = &[8, 64, 256, 1024, 4096];
const LATENCY_ITERS: u32 = 20_000;
const THROUGHPUT_WINDOW: Duration = Duration::from_millis(400);

#[derive(Clone, Debug, Serialize)]
pub struct TransportReport {
    pub resume_metric_refers_to: String,
    pub payloads: Vec<PayloadRow>,
    pub notes: Vec<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct PayloadRow {
    pub payload_bytes: usize,
    pub shm_same_process: PathMetrics,
    pub shm_cross_process: Option<PathMetrics>,
    pub socket_same_process: PathMetrics,
}

#[derive(Clone, Debug, Serialize)]
pub struct PathMetrics {
    pub process_model: &'static str,
    pub latency_kind: &'static str,
    pub one_way: Option<Percentiles>,
    pub rtt: Option<Percentiles>,
    pub msgs_per_sec: f64,
    pub mib_per_sec: f64,
    pub producer_cpu_pct: f64,
    pub consumer_cpu_pct: f64,
    pub error: Option<String>,
}

pub fn run() -> Result<TransportReport> {
    let mut rows = Vec::new();
    let mut notes = vec![
        "Shared-memory one-way latency uses a TSC timestamp in the payload (quanta). It is not an RTT.".into(),
        "Unix-socket RTT is a ping-pong; Unix-socket one-way uses the same timestamp method as shm.".into(),
        "Do not compare shm one-way nanoseconds to socket RTT.".into(),
        "Producer/consumer threads busy-poll (spin_loop). CPU% near 100 per thread is expected.".into(),
        "Throughput window is 400 ms of busy-poll SPSC traffic.".into(),
    ];
    for &payload in PAYLOADS {
        eprintln!("[transport] payload {payload} bytes, same-process…");
        let shm_sp = shm_same_process(payload)?;
        eprintln!("[transport] payload {payload} bytes, cross-process…");
        let shm_xp = match shm_cross_process(payload) {
            Ok(m) => Some(m),
            Err(e) => {
                notes.push(format!("cross-process {payload}B failed: {e}"));
                None
            }
        };
        eprintln!("[transport] payload {payload} bytes, socket…");
        let sock = socket_same_process(payload)?;
        rows.push(PayloadRow {
            payload_bytes: payload,
            shm_same_process: shm_sp,
            shm_cross_process: shm_xp,
            socket_same_process: sock,
        });
    }
    Ok(TransportReport {
        resume_metric_refers_to: "Previously published ~638 ns p50 / ~3.07M msgs/s were same-process-thread SPSC ring figures at 64-byte payload on a busy-poll pair. They were not cross-process and not socket-comparable without labels.".into(),
        payloads: rows,
        notes,
    })
}

fn cfg_for(payload: usize) -> TransportConfig {
    let need = payload + SLOT_HEADER + 64;
    TransportConfig {
        slot_bytes: (need + 63) & !63,
        slots_per_queue: 1024,
        backpressure_ns: 50_000_000,
        ..Default::default()
    }
}

fn mib_per_sec(msgs: f64, payload: usize) -> f64 {
    msgs * payload as f64 / (1024.0 * 1024.0)
}

fn shm_same_process(payload: usize) -> Result<PathMetrics> {
    let cfg = cfg_for(payload);
    let metrics = Arc::new(Metrics::new());
    let q = Arc::new(ShmQueue::create_anonymous(&cfg, metrics)?);
    let clock = quanta::Clock::new();
    let ready = Arc::new(AtomicBool::new(false));
    let samples = Arc::new(parking_lot::Mutex::new(Vec::with_capacity(
        LATENCY_ITERS as usize,
    )));
    let cons_cpu = Arc::new(parking_lot::Mutex::new(0.0f64));

    let qc = q.clone();
    let samples_c = samples.clone();
    let ready_c = ready.clone();
    let clock_c = clock.clone();
    let cons_cpu_c = cons_cpu.clone();
    let consumer = thread::spawn(move || {
        let tid = tid();
        let cpu0 = thread_cpu_ticks(tid);
        let wall0 = Instant::now();
        ready_c.store(true, Ordering::Release);
        let mut seen = 0u32;
        while seen < LATENCY_ITERS {
            if let Some(env) = qc.pop() {
                let t1 = clock_c.raw();
                if env.payload.len() >= 8 {
                    let t0 = u64::from_le_bytes(env.payload[0..8].try_into().unwrap());
                    samples_c.lock().push(clock_c.delta_as_nanos(t0, t1));
                }
                seen += 1;
            } else {
                std::hint::spin_loop();
            }
        }
        let wall = wall0.elapsed().as_secs_f64().max(1e-9);
        let cpu1 = thread_cpu_ticks(tid);
        *cons_cpu_c.lock() = cpu_pct(cpu0, cpu1, wall);
    });

    while !ready.load(Ordering::Acquire) {
        thread::yield_now();
    }
    let prod_tid = tid();
    let cpu0 = thread_cpu_ticks(prod_tid);
    let wall0 = Instant::now();
    let mut buf = vec![0u8; payload.max(8)];
    let mut env = Envelope {
        msg_id: MsgId::from_raw(1),
        seq: 0,
        src: AgentId(1),
        dst: AgentId(2),
        payload: buf.clone(),
    };
    for i in 0..LATENCY_ITERS {
        let t0 = clock.raw();
        buf[0..8].copy_from_slice(&t0.to_le_bytes());
        env.msg_id = MsgId::from_raw(i as u64 + 1);
        env.payload.clone_from(&buf);
        while q.push(&env, 50_000_000).is_err() {
            thread::yield_now();
        }
    }
    let prod_wall = wall0.elapsed().as_secs_f64().max(1e-9);
    let prod_cpu = cpu_pct(cpu0, thread_cpu_ticks(prod_tid), prod_wall);
    let _ = consumer.join();

    let mut one_way = hist();
    for d in samples.lock().iter() {
        record(&mut one_way, *d);
    }

    // RTT ping-pong
    let q_ab = Arc::new(ShmQueue::create_anonymous(&cfg, Arc::new(Metrics::new()))?);
    let q_ba = Arc::new(ShmQueue::create_anonymous(&cfg, Arc::new(Metrics::new()))?);
    let ping_n = LATENCY_ITERS.min(20_000);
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
    env.payload = vec![7u8; payload.max(8)];
    for i in 0..ping_n {
        env.msg_id = MsgId::from_raw(i as u64 + 1);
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
        record(&mut rtt, t0.elapsed().as_nanos() as u64);
    }
    let _ = echo.join();

    let (msgs, p_cpu, c_cpu) = shm_throughput_same_process(&cfg, payload)?;

    let cons_cpu_val = *cons_cpu.lock();
    Ok(PathMetrics {
        process_model: "same-process threads, anonymous mmap SPSC ring",
        latency_kind: "one-way (TSC in payload) and RTT (ping-pong) reported separately",
        one_way: Some(Percentiles::from_hist(&one_way)),
        rtt: Some(Percentiles::from_hist(&rtt)),
        msgs_per_sec: msgs,
        mib_per_sec: mib_per_sec(msgs, payload),
        producer_cpu_pct: p_cpu.max(prod_cpu),
        consumer_cpu_pct: c_cpu.max(cons_cpu_val),
        error: None,
    })
}

fn shm_throughput_same_process(cfg: &TransportConfig, payload: usize) -> Result<(f64, f64, f64)> {
    let q = Arc::new(ShmQueue::create_anonymous(cfg, Arc::new(Metrics::new()))?);
    let stop = Arc::new(AtomicBool::new(false));
    let recvd = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let cons_tid = Arc::new(std::sync::atomic::AtomicU32::new(0));
    let q_c = q.clone();
    let stop_c = stop.clone();
    let recvd_c = recvd.clone();
    let cons_tid_c = cons_tid.clone();
    let cons = thread::spawn(move || {
        cons_tid_c.store(tid(), Ordering::Relaxed);
        while !stop_c.load(Ordering::Acquire) {
            if q_c.pop().is_some() {
                recvd_c.fetch_add(1, Ordering::Relaxed);
            } else {
                std::hint::spin_loop();
            }
        }
        while q_c.pop().is_some() {
            recvd_c.fetch_add(1, Ordering::Relaxed);
        }
    });
    let q_p = q.clone();
    let stop_p = stop.clone();
    let prod = thread::spawn(move || {
        let env = Envelope {
            msg_id: MsgId::from_raw(1),
            seq: 0,
            src: AgentId(1),
            dst: AgentId(2),
            payload: vec![1u8; payload.max(8)],
        };
        while !stop_p.load(Ordering::Acquire) {
            let _ = q_p.push(&env, 1_000_000);
        }
    });
    let p_tid = tid();
    let cpu0p = thread_cpu_ticks(p_tid);
    thread::sleep(Duration::from_millis(5));
    let c_tid = cons_tid.load(Ordering::Relaxed);
    let cpu0c = thread_cpu_ticks(c_tid);
    let wall0 = Instant::now();
    thread::sleep(THROUGHPUT_WINDOW);
    let wall = wall0.elapsed().as_secs_f64().max(1e-9);
    stop.store(true, Ordering::Release);
    let _ = prod.join();
    let _ = cons.join();
    let n = recvd.load(Ordering::Relaxed);
    let msgs = n as f64 / wall;
    Ok((
        msgs,
        cpu_pct(cpu0p, thread_cpu_ticks(p_tid), wall),
        cpu_pct(cpu0c, thread_cpu_ticks(c_tid), wall),
    ))
}

fn shm_cross_process(payload: usize) -> Result<PathMetrics> {
    let cfg = cfg_for(payload);
    let dir = std::env::temp_dir().join(format!("relayrs-ipc-{}", std::process::id()));
    let _ = std::fs::create_dir_all(&dir);
    let ring = dir.join("ring.bin");
    let samples_path = dir.join("samples.bin");
    let ready = dir.join("ready");
    let _ = std::fs::remove_file(&ready);
    let _ = std::fs::remove_file(&samples_path);
    let metrics = Arc::new(Metrics::new());
    let q = ShmQueue::create_file(&ring, &cfg, metrics)?;

    let exe = std::env::current_exe()?;
    let mut child = Command::new(&exe)
        .args([
            "ipc-worker",
            "--ring",
            &ring.to_string_lossy(),
            "--ready",
            &ready.to_string_lossy(),
            "--samples",
            &samples_path.to_string_lossy(),
            "--payload",
            &payload.to_string(),
            "--count",
            &LATENCY_ITERS.to_string(),
            "--slot-bytes",
            &cfg.slot_bytes.to_string(),
            "--slots",
            &cfg.slots_per_queue.to_string(),
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;

    let start_wait = Instant::now();
    while !ready.exists() {
        if start_wait.elapsed() > Duration::from_secs(10) {
            let _ = child.kill();
            return Err(crate::error::Error::Transport(
                "ipc worker did not become ready".into(),
            ));
        }
        if let Ok(Some(status)) = child.try_wait() {
            let err = child.wait_with_output().ok();
            return Err(crate::error::Error::Transport(format!(
                "ipc worker exited early {status:?} {err:?}"
            )));
        }
        thread::sleep(Duration::from_millis(1));
    }

    let clock = quanta::Clock::new();
    let mut buf = vec![0u8; payload.max(8)];
    let mut env = Envelope {
        msg_id: MsgId::from_raw(1),
        seq: 0,
        src: AgentId(1),
        dst: AgentId(2),
        payload: buf.clone(),
    };
    let t_prod = Instant::now();
    for i in 0..LATENCY_ITERS {
        let t0 = clock.raw();
        buf[0..8].copy_from_slice(&t0.to_le_bytes());
        env.msg_id = MsgId::from_raw(i as u64 + 1);
        env.payload.clone_from(&buf);
        while q.push(&env, 50_000_000).is_err() {
            thread::yield_now();
        }
    }
    let prod_wall = t_prod.elapsed().as_secs_f64();
    let output = child.wait_with_output()?;
    if !output.status.success() {
        return Err(crate::error::Error::Transport(format!(
            "ipc worker failed: {}",
            String::from_utf8_lossy(&output.stderr)
        )));
    }

    let mut one_way = hist();
    let sample_bytes = std::fs::read(&samples_path).unwrap_or_default();
    for chunk in sample_bytes.chunks_exact(8) {
        let d = u64::from_le_bytes(chunk.try_into().unwrap());
        record(&mut one_way, d);
    }
    let msgs = if prod_wall > 0.0 {
        LATENCY_ITERS as f64 / prod_wall
    } else {
        0.0
    };
    let _ = std::fs::remove_dir_all(&dir);
    Ok(PathMetrics {
        process_model: "cross-process, file-backed mmap SPSC ring",
        latency_kind: "one-way (TSC timestamp in payload). No RTT (would require a second ring).",
        one_way: Some(Percentiles::from_hist(&one_way)),
        rtt: None,
        msgs_per_sec: msgs,
        mib_per_sec: mib_per_sec(msgs, payload),
        producer_cpu_pct: f64::NAN,
        consumer_cpu_pct: f64::NAN,
        error: None,
    })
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
    let cfg = TransportConfig {
        slot_bytes,
        slots_per_queue: slots,
        ..Default::default()
    };
    let q = ShmQueue::open_file(&ring, &cfg, Arc::new(Metrics::new()))?;
    std::fs::write(&ready, b"ok")?;
    let clock = quanta::Clock::new();
    let mut out = Vec::with_capacity(count as usize * 8);
    let mut seen = 0u32;
    let deadline = Instant::now() + Duration::from_secs(30);
    while seen < count {
        if Instant::now() > deadline {
            break;
        }
        if let Some(env) = q.pop() {
            let t1 = clock.raw();
            if env.payload.len() >= 8 {
                let t0 = u64::from_le_bytes(env.payload[0..8].try_into().unwrap());
                out.extend_from_slice(&clock.delta_as_nanos(t0, t1).to_le_bytes());
            }
            seen += 1;
        } else {
            std::hint::spin_loop();
        }
    }
    std::fs::write(samples, out)?;
    let _ = payload;
    Ok(())
}

fn socket_same_process(payload: usize) -> Result<PathMetrics> {
    let (mut a, mut b) = UnixStream::pair()?;
    a.set_nonblocking(false)?;
    b.set_nonblocking(false)?;
    let ping_n = LATENCY_ITERS.min(10_000);
    let handle = thread::spawn(move || {
        for _ in 0..ping_n {
            let env = socket_baseline::recv(&mut b).expect("recv");
            socket_baseline::send(&mut b, &env).expect("echo");
        }
        b
    });
    let mut rtt = hist();
    let body = vec![3u8; payload.max(8)];
    for i in 0..ping_n {
        let env = Envelope {
            msg_id: MsgId::from_raw(i as u64 + 1),
            seq: 0,
            src: AgentId(1),
            dst: AgentId(2),
            payload: body.clone(),
        };
        let t0 = Instant::now();
        socket_baseline::send(&mut a, &env)?;
        let _ = socket_baseline::recv(&mut a)?;
        record(&mut rtt, t0.elapsed().as_nanos() as u64);
    }
    let _ = handle.join();

    // one-way via timestamp in payload
    let (mut c, mut d) = UnixStream::pair()?;
    let clock = quanta::Clock::new();
    let samples = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let sc = samples.clone();
    let clock_c = clock.clone();
    let n = ping_n;
    let cons = thread::spawn(move || {
        for _ in 0..n {
            if let Ok(env) = socket_baseline::recv(&mut d) {
                let t1 = clock_c.raw();
                if env.payload.len() >= 8 {
                    let t0 = u64::from_le_bytes(env.payload[0..8].try_into().unwrap());
                    sc.lock().push(clock_c.delta_as_nanos(t0, t1));
                }
            }
        }
    });
    let mut buf = vec![0u8; payload.max(8)];
    for i in 0..n {
        let t0 = clock.raw();
        buf[0..8].copy_from_slice(&t0.to_le_bytes());
        let env = Envelope {
            msg_id: MsgId::from_raw(i as u64 + 1),
            seq: 0,
            src: AgentId(1),
            dst: AgentId(2),
            payload: buf.clone(),
        };
        socket_baseline::send(&mut c, &env)?;
    }
    let _ = cons.join();
    let mut one_way = hist();
    for dlt in samples.lock().iter() {
        record(&mut one_way, *dlt);
    }

    let (msgs, p_cpu, c_cpu) = socket_throughput(payload)?;
    Ok(PathMetrics {
        process_model: "same-process threads, UnixStream::pair + postcard",
        latency_kind: "one-way (TSC in payload) and RTT (ping-pong) reported separately",
        one_way: Some(Percentiles::from_hist(&one_way)),
        rtt: Some(Percentiles::from_hist(&rtt)),
        msgs_per_sec: msgs,
        mib_per_sec: mib_per_sec(msgs, payload),
        producer_cpu_pct: p_cpu,
        consumer_cpu_pct: c_cpu,
        error: None,
    })
}

fn socket_throughput(payload: usize) -> Result<(f64, f64, f64)> {
    let (mut c, mut d) = UnixStream::pair()?;
    d.set_read_timeout(Some(Duration::from_millis(50))).ok();
    let stop = Arc::new(AtomicBool::new(false));
    let recvd = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let stop_c = stop.clone();
    let recvd_c = recvd.clone();
    let cons = thread::spawn(move || {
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
        payload: vec![1u8; payload.max(8)],
    };
    let wall0 = Instant::now();
    while wall0.elapsed() < THROUGHPUT_WINDOW {
        if socket_baseline::send(&mut c, &env).is_err() {
            break;
        }
    }
    let wall = wall0.elapsed().as_secs_f64().max(1e-9);
    stop.store(true, Ordering::Release);
    let _ = c.shutdown(std::net::Shutdown::Both);
    let _ = cons.join();
    Ok((
        recvd.load(Ordering::Relaxed) as f64 / wall,
        f64::NAN,
        f64::NAN,
    ))
}

fn tid() -> u32 {
    unsafe { libc::syscall(libc::SYS_gettid) as u32 }
}

fn thread_cpu_ticks(tid: u32) -> u64 {
    if tid == 0 {
        return 0;
    }
    let Ok(text) = std::fs::read_to_string(format!("/proc/self/task/{tid}/stat")) else {
        return 0;
    };
    let rest = text.rsplit(')').next().unwrap_or("");
    let fields: Vec<&str> = rest.split_whitespace().collect();
    // after comm: state is field 0 of rest-split... actually after ") " the first is state (field 3).
    // utime is field 14, stime field 15 (1-based of full stat). After ')': index 11 and 12 (0-based) are utime/stime
    // fields: 3=state ... 14=utime => offset from state = 11.
    if fields.len() < 13 {
        return 0;
    }
    let utime: u64 = fields[11].parse().unwrap_or(0);
    let stime: u64 = fields[12].parse().unwrap_or(0);
    utime + stime
}

fn cpu_pct(ticks0: u64, ticks1: u64, wall_sec: f64) -> f64 {
    let clk = unsafe { libc::sysconf(libc::_SC_CLK_TCK) } as f64;
    if clk <= 0.0 || wall_sec <= 0.0 {
        return f64::NAN;
    }
    let dt = ticks1.saturating_sub(ticks0) as f64 / clk;
    100.0 * dt / wall_sec
}

#[allow(dead_code)]
pub fn cfg_slot_note(path: &Path) -> String {
    path.display().to_string()
}
