# Benchmark validation

This document is the audit of RelayRS `bench resume`. It exists so that
every potential resume claim is no stronger than the measurement behind
it.

**Command:** `cargo run --release --bin relayrs -- bench resume`

**Artifacts:** `benchmarks/results/1788149437/`

**Git SHA:** `c30af5001afb64c5476fa10b2d3be5c4e117698a`

The runtime was not changed to improve numbers. The harness was split
so previously conflated paths have distinct names.

---

## Environment

| Field | Value |
| --- | --- |
| OS | Ubuntu 24.04.4 LTS |
| Kernel | 6.12.94+ |
| CPU | Intel Xeon (artifact `cpu_model` is `": Intel(R) Xeon(R) Processor"` — a parse quirk, later trimmed in the harness) |
| Logical CPUs | 4 |
| Physical CPUs (unique core-id pairs) | 1 |
| RAM | 16 GiB |
| Storage under `/workspace` | **overlay** filesystem (`classified_as=overlay`). Not NVMe. Block device not visible through the overlay. |
| rustc | 1.88.0 (6b00bc388 2025-06-23) |
| Wasmtime | 26.0.1 |
| Build | `--release`, thin LTO, `panic=abort` |

Cold-tier files for the context benches were written under
`/workspace/.relayrs/bench-cold`, which is the same overlay.

---

## 1. Wasmtime startup

### What was wrong

The original suite reported ~1 µs **“cold-start”** with `pooling=true`.
That path was:

- engine already created
- module already compiled
- pooling allocator on
- `Store` + `instantiate` only (no guest `run` in the timed region)

That is pooled-instance startup, not a cold start.

### What is measured now

Guest: bundled echo tool, **459 B WAT → 189 B wasm**. Fuel 5e6, 2 MiB
store memory limit, pool of 128 instances on the pooled path. Isolation
off (seccomp is a separate probe).

Warm-up: 4 compile+instantiate iterations; 64 instantiate-only; 64
pooled. Then 80 / 2000 / 2000 timed iterations. Each timed sample
includes calling export `run` with a 1-byte input.

| Path | What | p50 | p95 | p99 | n |
| --- | --- | --- | --- | --- | --- |
| **compile+instantiate** | new `Engine` (on-demand), `Module::new` from wasm bytes, linker, store, instantiate, `run` | 421 µs | 469 µs | 546 µs | 80 |
| **instantiate-only** | engine+module already compiled, pooling **off**, new store, instantiate, `run` | 10.3 µs | 22.9 µs | 29.3 µs | 2000 |
| **pooled-instance startup** | pooling **on**, engine+module already compiled, new store, instantiate from pool, `run` | 5.0 µs | 5.2 µs | 6.8 µs | 2000 |

Historical goal “p99 < 380 µs” applies, if at all, to
**compile+instantiate**. This run **misses** it (p99 546 µs). The
pooled 5 µs figure must not be used to claim that goal.

### Claim / wording

**Claim:** Wasmtime cold-start 1 µs  
**Measurement:** pooled-instance startup, precompiled 189 B module  
**Limitations:** tiny module; engine not created per call; this VM’s 4
vCPUs; first-iteration outliers exist (pooled max 1.5 ms).  
**Safe resume wording:** “On Wasmtime 26.0.1, compiling and instantiating
a 189-byte tool module (engine created per sample) measured p50 421 µs /
p99 546 µs. Instantiating an already-compiled module was p50 10.3 µs
without pooling and p50 5.0 µs with the pooling allocator — that last
number is pooled-instance startup, not a cold start.”

---

## 2. Shared-memory transport

### What was wrong

A single pair (~638 ns p50, ~3.07M msgs/s) mixed:

- same-process threads (not processes)
- one payload size (64 B)
- one-way TSC timestamps vs socket **RTT**
- busy-poll SPSC, not a blocking syscall path

### What is measured now

Anonymous mmap SPSC ring in-process; file-backed mmap SPSC
cross-process (`ShmQueue::create_file` / `open_file`); UnixStream pair +
postcard as the socket baseline. Payload sizes 8 / 64 / 256 / 1024 /
4096 B. Latency: 20 000 one-way samples (TSC in the first 8 payload
bytes). RTT: ping-pong. Throughput: 400 ms busy-poll window.

**The resume-class figure is: same-process threads, 64-byte payload,
one-way SPSC.**

Same-process shm:

| Payload | one-way p50 | one-way p99 | RTT p50 | msgs/s | MiB/s |
| --- | --- | --- | --- | --- | --- |
| 8 B | 539 ns | 10.3 µs | 1.10 µs | 3.02M | 23 |
| 64 B | 699 ns | 19.5 µs | 1.09 µs | 2.73M | 167 |
| 256 B | 699 ns | 1.96 µs | 1.07 µs | 2.69M | 656 |
| 1 KiB | 799 ns | 12.0 µs | 1.37 µs | 2.72M | 2660 |
| 4 KiB | 118 µs | 141 µs | 1.83 µs | 1.70M | 6643 |

Cross-process shm one-way (no RTT; would need a second ring):

| Payload | one-way p50 | one-way p99 | msgs/s (producer wall) |
| --- | --- | --- | --- |
| 8 B | 564 ns | 381 µs | 3.56M |
| 64 B | 662 ns | 487 µs | 2.66M |
| 256 B | 87 µs | 750 µs | 3.25M |
| 1 KiB | 812 ns | 715 µs | 2.40M |
| 4 KiB | 195 µs | 1.14 ms | 2.11M |

Unix socket, same-process (postcard framed):

| Payload | one-way p50 | RTT p50 | msgs/s |
| --- | --- | --- | --- |
| 8 B | 14.7 µs | 8.3 µs | 520K |
| 64 B | 5.8 µs | 10.5 µs | 494K |
| 256 B | 5.5 µs | 13.8 µs | 467K |
| 1 KiB | 5.8 µs | 15.8 µs | 360K |
| 4 KiB | 12.3 µs | 24.3 µs | 214K |

### Limitations (do not bury these)

- Threads **busy-poll**. This is not a blocking IPC latency.
- One-way shm at 4 KiB (118 µs p50) is **not** comparable to 4 KiB RTT
  (1.8 µs p50). The one-way loop `clone_from`s the payload vector every
  message; the RTT loop reuses one `Envelope`. Treat 4 KiB one-way as
  harness-contaminated.
- Cross-process p99 is hundreds of microseconds: two processes on a
  4 vCPU VM, no CPU pinning, TSC assumed invariant.
- Socket one-way p50 at 8 B is *higher* than socket RTT p50. Do not
  over-interpret one-way socket numbers; prefer labeled RTT for the
  socket baseline.
- Producer “CPU%” from `/proc/self/task/*/stat` is noisy (consumer
  often 0). Do not publish CPU utilization from this run.
- Cross-process 256 B p50 (87 µs) does not sit on the same curve as
  64 B / 1 KiB. Report it; do not average it away.

### Claim / wording

**Claim:** 638 ns / 3.07M msgs/s shared-memory IPC  
**Measurement:** same-process SPSC, 64 B, busy-poll; this run p50 699 ns,
2.73M msgs/s  
**Safe resume wording:** “Same-process shared-memory SPSC (64-byte
payload, busy-poll) measured 699 ns p50 one-way and 2.7M msgs/s on a
4-vCPU VM. A Unix-stream + postcard baseline on the same machine was
10.5 µs p50 RTT and 0.49M msgs/s at 64 bytes. These are not the same
kind of latency.”

Do **not** write “80 ns”. Do **not** put shm one-way next to socket RTT
in one unqualified comparison.

---

## 3. Concurrent agents / memory

### What was wrong

“64 agents, 80 MiB RSS, no OOM” did not define the working set. Each
agent held ~41 KiB logical context (1 KiB core + 8×4 KiB recall + 8 KiB
archival) against a **256 KiB** hot quota, so recall stayed in DRAM.
Evictions were 0. That is not “64 full-context agents”.

### Light working set (original contents)

Per agent: 1 024 B core, 8×4 096 B recall, 1×8 192 B archival = **41 984 B
logical**. Hot quota 256 KiB. Two runtime ticks. RSS is the **whole
process** (Wasmtime engine, mesh, journal).

| Agents | RSS | Logical context | DRAM-resident | Filesystem-resident | Promotions | Evictions | Run |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 13.5 MiB | 41 KiB | 41 KiB | 8 KiB | 1 | **0** | 0.64 ms |
| 8 | 21.3 MiB | 328 KiB | 328 KiB | 64 KiB | 8 | **0** | 1.7 ms |
| 16 | 29.6 MiB | 656 KiB | 656 KiB | 128 KiB | 16 | **0** | 2.8 ms |
| 32 | 46.4 MiB | 1.28 MiB | 1.28 MiB | 256 KiB | 32 | **0** | 5.1 ms |
| 64 | **79.8 MiB** | 2.56 MiB | 2.56 MiB | 512 KiB | 64 | **0** | 9.5 ms |

RSS before bootstrap was ~10–11 MiB. Per-agent RSS (RSS/n) shrinks with
n because the engine is shared. Promotions equal retrievals from the
2-tick loop; **DRAM quota was not exceeded** (`evictions = 0`).

The old **~80 MiB / 64 agents** number remains valid **for this light
working set only**.

### Stress working set (tiering actually on)

Per agent: 4 KiB core + 48×2 KiB recall + 32×4 KiB archival ≈ **228 KiB
logical**, hot quota **16 KiB**, 64 agents.

| | |
| --- | --- |
| RSS | 78.4 MiB |
| Logical context | 14.2 MiB |
| DRAM-resident | 0.75 MiB |
| Filesystem-resident | 30.0 MiB (cold log; can double-count promotions) |
| Promotions | 4224 |
| Evictions | **7168** |
| Runtime | 113 ms |
| OOM | no |

This row is the one that proves DRAM spill / cold persist. Do not
replace the light 80 MiB bullet with this row without stating the quota
and logical size.

### Claim / wording

**Safe resume wording:** “64 in-process agents, each with 41 KiB of
explicit context (1 KiB core / 32 KiB recall / 8 KiB archival), ran
without OOM at 80 MiB process RSS. That load does not fill a 256 KiB
per-agent DRAM quota. A separate stress load (16 KiB quota, ~228 KiB
logical/agent) produced 7 168 evictions and kept 0.75 MiB hot vs 14 MiB
logical.”

Do **not** say “64 full-context agents”.

---

## 4. Context tiering / storage

Storage class: **overlay**, `storage_is_nvme = false`. Do not call this
NVMe. `fsync` is off, so persist is buffered writes.

| Op | What | n | p50 | p99 | ops/s |
| --- | --- | --- | --- | --- | --- |
| DRAM hit | `get()` of a core block that stays hot | 8000 | 111 ns | 130 ns | 8.8M |
| Sequential cold get | archival `get()` in insert order (read + promote, may evict) | 256 | 52 µs | 76 µs | 21K |
| Random cold get | same on a shuffled fresh log | 256 | 52 µs | 127 µs | 21K |
| Promote | insert archival then `get()` | 128 | 11 µs | 60 µs | 14K |
| Evict-path insert | 1 KiB recall vs 32 KiB quota | 256 | 56 µs | 195 µs | 14K |

Observed on the tiering store after those ops: 384 promotions, 609
evictions, 32 KiB hot, 803 KiB cold.

Cold get is **not** a raw `pread` microbenchmark; it includes
deserialization, promotion, and possible eviction.

**Safe resume wording:** “On this host the cold tier is an overlay
filesystem, not NVMe. DRAM hits on a resident core block were 111 ns
p50. Sequential cold `get()` (read + promote) was 52 µs p50.”

---

## 5. Replay

### What was wrong

“48-hour session replayed in ~0.018 s” described a **synthetic virtual
timeline** (8 agents, 1 tick / 30 virtual seconds, **Inject** mode: walk
the journal, do not re-run Wasm or a model). Wall time is a decoder
loop, not a compressed live session.

### Event-count replay (Inject mode)

| Target | Actual events | Journal | Wall | ev/s | SHA-256 + fingerprint |
| --- | --- | --- | --- | --- | --- |
| 10K | 10 002 | 199 KiB | 0.73 ms | 13.6M | match, 0 mismatches |
| 100K | 100 002 | 2.00 MiB | 7.5 ms | 13.3M | match |
| 250K | 250 002 | 5.01 MiB | 22.2 ms | 11.2M | match |
| 1M | 1 000 002 | 20.3 MiB | **87.0 ms** | 11.5M | match |

### Virtual-time reference (not a headline)

233 282 events, 48.00 virtual hours, **19.8 ms** wall, 11.8M ev/s.
Same Inject decoder as above. Sleeps are not replayed.

**Safe resume wording:** “Replayed a 1 000 002-event deterministic
execution journal (Inject mode, postcard log, 20.3 MiB) in 87 ms (~11.5M
events/s) with matching SHA-256 and fingerprint. A 233K-event journal
whose virtual timestamps span 48 hours decoded in 20 ms; that is not a
live 48-hour workload.”

Do **not** lead with “replayed 48-hour sessions in X seconds”.

---

## 6. Seccomp

| Check | Result |
| --- | --- |
| `seccomp` feature compiled | yes |
| `deny_dangerous` BPF compiles | yes |
| `allowlist` BPF compiles | yes |
| `deny_dangerous` attach | **applied** |
| `allowlist` attach | **applied** |
| `write(2)` after `deny_dangerous` | succeeded |
| `unshare(0)` without filter | rc 0 |
| `unshare(0)` after `deny_dangerous` | **EPERM** (`errno=1`) |

Enforcement was demonstrated on this platform. It is valid to say
seccomp-BPF `deny_dangerous` attached and blocked `unshare(0)` while
allowing `write`. It is **not** valid to say the Wasmtime *bench loop*
ran under seccomp (those paths use `IsolationMode::Off` so filters are
not folded into instantiate latency). Runtime tool invoke still applies
the filter on a scoped worker.

`PTRACE_TRACEME` was **not** used as the denied syscall; it zombies the
test process under cargo.

---

## Old numbers: keep, rename, or drop

| Old figure | Verdict |
| --- | --- |
| ~1.1 µs “Wasmtime cold-start” (pooled, no `run`) | **Discard the name.** Replacement: pooled-instance startup p50 5.0 µs *with* `run`, or instantiate-only 10.3 µs. |
| sub-380 µs cold-start as a met target | **Not met** for compile+instantiate (p99 546 µs). Do not cite pooled µs against that target. |
| ~638 ns shm p50 | **Same class, still plausible.** This run: 699 ns p50, 64 B, same-process one-way. Keep only with those labels. |
| ~3.07M msgs/s | **Same class.** This run: 2.73M msgs/s at 64 B same-process. |
| 80 ns | **Never measured. Do not use.** |
| shm vs socket as one chart | **Only if one-way vs RTT is labeled.** 64 B shm one-way 699 ns vs socket RTT 10.5 µs is a labeled comparison, not a like-for-like. |
| 64 agents, ~80 MiB, no OOM | **Valid for the 41 KiB light working set.** RSS this run 79.8 MiB. |
| “64 full-context agents” | **Discard.** Light quota never spilled. |
| “NVMe tiering” | **Discard on this host.** Overlay FS. |
| 48-hour replay in 0.018 s | **Rename.** 233K-event Inject decode in 20 ms; virtual span 48 h. |
| seccomp “applied” without a denied-syscall check | **Upgraded.** This run blocked `unshare(0)`. |

---

## Strongest defensible resume metrics (3–4)

1. **Deterministic journal replay (Inject):** 1 000 002 events, 20.3 MiB,
   87 ms wall (~11.5M events/s), SHA-256 and fingerprint match. Command:
   `cargo run --release --bin relayrs -- bench resume`.
2. **Same-process shared-memory SPSC, 64-byte payload, busy-poll:** 699 ns
   p50 one-way, 2.7M msgs/s; Unix-stream+postcard baseline 10.5 µs p50
   RTT, 0.49M msgs/s. Same command; see `transport.json`.
3. **Wasmtime 26.0.1, 189-byte module:** compile+instantiate+`run` p50
   421 µs / p99 546 µs (new engine each sample). Already-compiled
   instantiate+`run` p50 10.3 µs; pooled-instance startup p50 5.0 µs
   (not a cold start).
4. **64 in-process agents, defined 41 KiB context each:** 80 MiB RSS, no
   OOM, 0 DRAM-quota evictions. Separately, a 16 KiB quota / ~228 KiB
   logical-per-agent stress load produced 7 168 evictions without OOM.

---

## Suggested commit message

```
Validate resume benches: split conflated metrics and record artifacts.

Rename pooled Wasmtime startup so it is not called a cold start, measure
shm vs socket by payload and process model, define the 64-agent working
set, replay by event count, and prove seccomp enforcement. Write
docs/BENCHMARK_VALIDATION.md from one release run.
```
