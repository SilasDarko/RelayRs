//! Inter-agent transport: shared-memory ring buffers with a Unix-socket
//! baseline used only for comparison benchmarks.
//!
//! Layout of one SPSC queue inside the mapped region:
//!
//! ```text
//! [QueueHeader 64B aligned]
//! [Slot 0][Slot 1]...[Slot N-1]
//!
//! Slot: seq:u64 | len:u32 | src:u32 | dst:u32 | _pad:u32 | msg_id:u64 | payload...
//! Offsets: 0      8         12        16        20         24           32
//! ```
//!
//! Sequence numbers are odd while a producer is writing and even (non-zero)
//! when the slot is ready. Empty slots have `seq == 0` after consumption.

use crate::config::TransportConfig;
use crate::error::{Error, Result};
use crate::ids::{AgentId, MsgId};
use crate::observe::Metrics;
use memmap2::{MmapMut, MmapOptions};
use serde::{Deserialize, Serialize};
use std::fs::OpenOptions;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

pub const MAGIC: u64 = 0x52454C4159525351; // "RELAYRSQ"
pub const SLOT_HEADER: usize = 32;
pub const QUEUE_HEADER: usize = 128;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Envelope {
    pub msg_id: MsgId,
    pub seq: u64,
    pub src: AgentId,
    pub dst: AgentId,
    pub payload: Vec<u8>,
}

#[repr(C, align(64))]
struct QueueHeader {
    magic: u64,
    capacity: u64,
    slot_bytes: u64,
    head: AtomicU64,
    tail: AtomicU64,
    dropped: AtomicU64,
    blocked_ns: AtomicU64,
    enqueue_ok: AtomicU64,
    dequeue_ok: AtomicU64,
    _pad: [u8; 40],
}

#[repr(C)]
struct SlotHeader {
    seq: AtomicU64,
    len: u32,
    src: u32,
    dst: u32,
    _pad: u32,
    msg_id: u64,
}

const _: () = assert!(std::mem::size_of::<SlotHeader>() == SLOT_HEADER);
const _: () = assert!(std::mem::align_of::<SlotHeader>() == 8);
const _: () = assert!(std::mem::size_of::<QueueHeader>() == QUEUE_HEADER);

struct SlotView {
    header: *mut SlotHeader,
    payload: *mut u8,
    #[allow(dead_code)]
    payload_cap: usize,
}

pub struct ShmQueue {
    mmap: MmapMut,
    header: *mut QueueHeader,
    slots_off: usize,
    slot_stride: usize,
    capacity: u64,
    metrics: Arc<Metrics>,
}

// The mapping is shared; atomics provide the synchronization.
unsafe impl Send for ShmQueue {}
unsafe impl Sync for ShmQueue {}

impl ShmQueue {
    pub fn create_anonymous(cfg: &TransportConfig, metrics: Arc<Metrics>) -> Result<Self> {
        let (len, stride) = layout(cfg);
        let mmap = MmapOptions::new()
            .len(len)
            .map_anon()
            .map_err(|e| Error::Transport(e.to_string()))?;
        mmap.advise(memmap2::Advice::Sequential)
            .map_err(|e| Error::Transport(e.to_string()))?;
        Self::attach(mmap, cfg, stride, metrics, false)
    }

    pub fn create_file(path: &Path, cfg: &TransportConfig, metrics: Arc<Metrics>) -> Result<Self> {
        let (len, stride) = layout(cfg);
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(true)
            .open(path)?;
        file.set_len(len as u64)?;
        let mmap = unsafe { MmapOptions::new().len(len).map_mut(&file)? };
        mmap.advise(memmap2::Advice::Sequential)
            .map_err(|e| Error::Transport(e.to_string()))?;
        Self::attach(mmap, cfg, stride, metrics, false)
    }

    /// Map an existing file-backed ring. Does not zero or reinitialize
    /// the header — required for a second process to attach.
    pub fn open_file(path: &Path, cfg: &TransportConfig, metrics: Arc<Metrics>) -> Result<Self> {
        let (len, stride) = layout(cfg);
        let file = OpenOptions::new().read(true).write(true).open(path)?;
        let meta = file.metadata()?;
        if meta.len() < len as u64 {
            return Err(Error::Transport(format!(
                "shm file {} is {} bytes, expected at least {len}",
                path.display(),
                meta.len()
            )));
        }
        let mmap = unsafe { MmapOptions::new().len(len).map_mut(&file)? };
        Self::attach(mmap, cfg, stride, metrics, true)
    }

    fn attach(
        mmap: MmapMut,
        cfg: &TransportConfig,
        stride: usize,
        metrics: Arc<Metrics>,
        existing: bool,
    ) -> Result<Self> {
        if cfg.slots_per_queue == 0 || !cfg.slots_per_queue.is_power_of_two() {
            return Err(Error::Transport(
                "slots_per_queue must be a non-zero power of two".into(),
            ));
        }
        if cfg.slot_bytes < SLOT_HEADER {
            return Err(Error::Transport("slot_bytes too small".into()));
        }
        let header_ptr = mmap.as_ptr() as *mut QueueHeader;
        if existing {
            unsafe {
                if (*header_ptr).magic != MAGIC {
                    return Err(Error::Transport("bad shm magic on open".into()));
                }
            }
        } else {
            unsafe {
                std::ptr::write_bytes(mmap.as_ptr() as *mut u8, 0, mmap.len());
                (*header_ptr).magic = MAGIC;
                (*header_ptr).capacity = cfg.slots_per_queue as u64;
                (*header_ptr).slot_bytes = cfg.slot_bytes as u64;
                (*header_ptr).head = AtomicU64::new(0);
                (*header_ptr).tail = AtomicU64::new(0);
                (*header_ptr).dropped = AtomicU64::new(0);
                (*header_ptr).blocked_ns = AtomicU64::new(0);
                (*header_ptr).enqueue_ok = AtomicU64::new(0);
                (*header_ptr).dequeue_ok = AtomicU64::new(0);
            }
        }
        Ok(Self {
            mmap,
            header: header_ptr,
            slots_off: QUEUE_HEADER,
            slot_stride: stride,
            capacity: cfg.slots_per_queue as u64,
            metrics,
        })
    }

    fn header(&self) -> &QueueHeader {
        unsafe { &*self.header }
    }

    fn slot(&self, index: u64) -> SlotView {
        let off = self.slots_off + (index as usize) * self.slot_stride;
        let base = unsafe { self.mmap.as_ptr().add(off) as *mut u8 };
        debug_assert_eq!(
            (base as usize) % std::mem::align_of::<SlotHeader>(),
            0,
            "slot base {base:?} is misaligned"
        );
        SlotView {
            header: base as *mut SlotHeader,
            payload: unsafe { base.add(SLOT_HEADER) },
            payload_cap: self.slot_stride - SLOT_HEADER,
        }
    }

    pub fn capacity(&self) -> u64 {
        self.capacity
    }

    pub fn depth(&self) -> u64 {
        let h = self.header();
        h.tail.load(Ordering::Acquire) - h.head.load(Ordering::Acquire)
    }

    pub fn stats(&self) -> QueueStats {
        let h = self.header();
        QueueStats {
            depth: self.depth(),
            enqueue_ok: h.enqueue_ok.load(Ordering::Relaxed),
            dequeue_ok: h.dequeue_ok.load(Ordering::Relaxed),
            dropped: h.dropped.load(Ordering::Relaxed),
            blocked_ns: h.blocked_ns.load(Ordering::Relaxed),
            capacity: self.capacity,
        }
    }

    /// Push with bounded wait. Returns `Error::Backpressure` if the queue
    /// stays full past `backpressure_ns`.
    pub fn push(&self, env: &Envelope, backpressure_ns: u64) -> Result<u64> {
        if env.payload.len() > self.slot_stride - SLOT_HEADER {
            return Err(Error::Transport("payload exceeds slot size".into()));
        }
        let mask = self.capacity - 1;
        let start = quanta::Instant::now();
        loop {
            let h = self.header();
            let tail = h.tail.load(Ordering::Relaxed);
            let head = h.head.load(Ordering::Acquire);
            if tail.wrapping_sub(head) >= self.capacity {
                let waited = start.elapsed().as_nanos() as u64;
                if waited >= backpressure_ns {
                    h.dropped.fetch_add(1, Ordering::Relaxed);
                    self.metrics
                        .transport_dropped
                        .fetch_add(1, Ordering::Relaxed);
                    return Err(Error::Backpressure {
                        queue: 0,
                        waited_ns: waited,
                    });
                }
                thread::yield_now();
                continue;
            }
            let idx = tail & mask;
            let slot = self.slot(idx);
            unsafe {
                let h = &mut *slot.header;
                if h.seq.load(Ordering::Acquire) != 0 {
                    thread::yield_now();
                    continue;
                }
                h.seq
                    .store(tail.wrapping_mul(2).wrapping_add(1), Ordering::Relaxed);
                h.len = env.payload.len() as u32;
                h.src = env.src.0;
                h.dst = env.dst.0;
                h.msg_id = env.msg_id.0;
                std::ptr::copy_nonoverlapping(
                    env.payload.as_ptr(),
                    slot.payload,
                    env.payload.len(),
                );
                h.seq
                    .store(tail.wrapping_mul(2).wrapping_add(2), Ordering::Release);
            }
            h.tail.store(tail.wrapping_add(1), Ordering::Release);
            h.enqueue_ok.fetch_add(1, Ordering::Relaxed);
            let blocked = start.elapsed().as_nanos() as u64;
            if blocked > 0 {
                h.blocked_ns.fetch_add(blocked, Ordering::Relaxed);
                self.metrics
                    .transport_blocked_ns
                    .fetch_add(blocked, Ordering::Relaxed);
            }
            self.metrics
                .transport_enqueue
                .fetch_add(1, Ordering::Relaxed);
            return Ok(tail);
        }
    }

    pub fn pop(&self) -> Option<Envelope> {
        let h = self.header();
        let head = h.head.load(Ordering::Relaxed);
        let tail = h.tail.load(Ordering::Acquire);
        if head == tail {
            return None;
        }
        let idx = head & (self.capacity - 1);
        let slot = self.slot(idx);
        unsafe {
            let h = &mut *slot.header;
            let expected = head.wrapping_mul(2).wrapping_add(2);
            if h.seq.load(Ordering::Acquire) != expected {
                return None;
            }
            let len = h.len as usize;
            let mut payload = vec![0u8; len];
            std::ptr::copy_nonoverlapping(slot.payload, payload.as_mut_ptr(), len);
            let env = Envelope {
                msg_id: MsgId(h.msg_id),
                seq: head,
                src: AgentId(h.src),
                dst: AgentId(h.dst),
                payload,
            };
            h.seq.store(0, Ordering::Release);
            self.header()
                .head
                .store(head.wrapping_add(1), Ordering::Release);
            self.header().dequeue_ok.fetch_add(1, Ordering::Relaxed);
            self.metrics
                .transport_dequeue
                .fetch_add(1, Ordering::Relaxed);
            Some(env)
        }
    }

    pub fn pop_blocking(&self, timeout: Duration) -> Option<Envelope> {
        let start = std::time::Instant::now();
        loop {
            if let Some(env) = self.pop() {
                return Some(env);
            }
            if start.elapsed() >= timeout {
                return None;
            }
            thread::yield_now();
        }
    }
}

fn layout(cfg: &TransportConfig) -> (usize, usize) {
    let stride = (cfg.slot_bytes.max(SLOT_HEADER) + 63) & !63;
    let len = QUEUE_HEADER + stride * cfg.slots_per_queue;
    (len, stride)
}

#[derive(Clone, Debug, Serialize)]
pub struct QueueStats {
    pub depth: u64,
    pub enqueue_ok: u64,
    pub dequeue_ok: u64,
    pub dropped: u64,
    pub blocked_ns: u64,
    pub capacity: u64,
}

/// Star topology: one SPSC inbox per agent plus a shared MPSC-style hub
/// implemented as a single SPSC used by a serializer lock for producers.
pub struct ShmMesh {
    pub inboxes: Vec<ShmQueue>,
    hub: ShmQueue,
    hub_lock: parking_lot::Mutex<()>,
    backpressure_ns: u64,
}

impl ShmMesh {
    pub fn new(n_agents: u32, cfg: &TransportConfig, metrics: Arc<Metrics>) -> Result<Self> {
        let mut inboxes = Vec::with_capacity(n_agents as usize);
        for _ in 0..n_agents {
            inboxes.push(ShmQueue::create_anonymous(cfg, metrics.clone())?);
        }
        Ok(Self {
            inboxes,
            hub: ShmQueue::create_anonymous(cfg, metrics)?,
            hub_lock: parking_lot::Mutex::new(()),
            backpressure_ns: cfg.backpressure_ns,
        })
    }

    pub fn send(&self, env: Envelope) -> Result<u64> {
        let dst = env.dst.0 as usize;
        if dst == 0 || dst > self.inboxes.len() {
            return Err(Error::Transport(format!("unknown dst {}", env.dst)));
        }
        self.inboxes[dst - 1].push(&env, self.backpressure_ns)
    }

    pub fn recv(&self, agent: AgentId, timeout: Duration) -> Option<Envelope> {
        let idx = agent.0 as usize;
        if idx == 0 || idx > self.inboxes.len() {
            return None;
        }
        self.inboxes[idx - 1].pop_blocking(timeout)
    }

    pub fn try_recv(&self, agent: AgentId) -> Option<Envelope> {
        let idx = agent.0 as usize;
        if idx == 0 || idx > self.inboxes.len() {
            return None;
        }
        self.inboxes[idx - 1].pop()
    }

    /// Hub path used by the socket-comparison bench to share one queue.
    pub fn hub_push(&self, env: &Envelope) -> Result<u64> {
        let _g = self.hub_lock.lock();
        self.hub.push(env, self.backpressure_ns)
    }

    pub fn hub_pop(&self) -> Option<Envelope> {
        self.hub.pop()
    }

    pub fn inbox_stats(&self, agent: AgentId) -> Option<QueueStats> {
        self.inboxes.get(agent.0 as usize - 1).map(|q| q.stats())
    }
}

/// Unix-stream + postcard baseline. Used only to put a number next to the
/// shared-memory path — not on the runtime hot path.
pub mod socket_baseline {
    use super::*;
    use std::io::{Read, Write};
    use std::os::unix::net::UnixStream;

    pub fn send(stream: &mut UnixStream, env: &Envelope) -> Result<()> {
        let bytes = postcard::to_stdvec(env)?;
        let len = (bytes.len() as u32).to_le_bytes();
        stream.write_all(&len)?;
        stream.write_all(&bytes)?;
        stream.flush()?;
        Ok(())
    }

    pub fn recv(stream: &mut UnixStream) -> Result<Envelope> {
        let mut len_buf = [0u8; 4];
        stream.read_exact(&mut len_buf)?;
        let len = u32::from_le_bytes(len_buf) as usize;
        let mut buf = vec![0u8; len];
        stream.read_exact(&mut buf)?;
        Ok(postcard::from_bytes(&buf)?)
    }
}
