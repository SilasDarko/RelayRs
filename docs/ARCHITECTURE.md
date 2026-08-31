# RelayRS architecture

RelayRS is an in-process multi-agent runtime. Agents share a process, a
Wasmtime engine, a DRAM/NVMe context store, and a shared-memory mesh.
Inference is a client of a vLLM-compatible HTTP server (or a
deterministic mock). Ray Core is an optional *session placer*, not part
of the message or sandbox path.

This document describes what the code actually does.

## Process layout

```
                    ┌─────────────────────────────────────────────┐
                    │                 relayrs process             │
 control plane      │  Runtime  Journal  Metrics  vLLM client     │
                    │       │                                     │
                    │       ▼                                     │
 per-tick           │  hydrate → retrieve → infer → decide        │
                    │       │           │                         │
                    │       ▼           ▼                         │
 workers            │  ContextStore   Sandbox worker thread       │
                    │   DRAM  NVMe    (optional seccomp)          │
                    │       │           │                         │
                    │       ▼           ▼                         │
 mesh               │  ShmMesh inboxes (SPSC rings, mmap)         │
                    └─────────────────────────────────────────────┘
                                      │
                                      ▼
                         vLLM  /v1/chat/completions
                         (optional; mock is the default)

                         Ray HTTP adapter (optional)
                         python/relayrs_ray.py
```

Hot-path operations stay in one process:

- instantiate a Wasmtime instance and call `run`
- push/pop a 64-byte-aligned ring slot
- admit/evict a context block
- append a postcard-framed journal record

Crossing a process or cluster boundary is reserved for:

- GPU inference (vLLM)
- placing a *batch of sessions* (Ray)

## 1. Wasmtime sandbox

`src/sandbox.rs` owns one `Engine`, one precompiled `Module` (the echo
tool in `wasm/echo.wat`), and a `Linker` of capability-gated host
functions.

Limits:

| Bound | Mechanism |
| --- | --- |
| Linear memory | `StoreLimitsBuilder::memory_size` |
| CPU | Wasmtime fuel, plus epoch interruption as a wall-clock backup |
| Host effects | `Capabilities` bitset; denied imports set an error instead of trapping mid-call |

Host module `relay`:

- `host_log(ptr, len)` — allowed only with `caps.log`
- `host_emit(ptr, len) -> i32` — allowed only with `caps.emit`
- `host_clock() -> i64` — allowed only with `caps.clock`

There is no WASI, no filesystem, no sockets in the guest. New tools are
additional Wasm modules linked against the same host module.

Instantiation uses Wasmtime's pooling allocator when the engine accepts
it, and on-demand allocation otherwise. Cold-start is measured as
`Store` construction plus `Linker::instantiate` of the already-compiled
module — not engine creation and not Cranelift compilation.

Seccomp is **not** applied on the control-plane thread. `Sandbox::invoke`
spawns a scoped worker, attaches the filter there, runs the instance,
and joins. The journal, mesh, and cold-tier filesystem therefore never
inherit the filter.

## 2. Linux isolation

`src/isolation.rs` builds a seccomp-BPF program with `seccompiler`
(pure Rust, no `libseccomp` at runtime).

| Mode | Default action | Match action |
| --- | --- | --- |
| `off` | (no filter) | — |
| `deny_dangerous` (default) | Allow | `EPERM` on exec, ptrace, mount, module load, `clone3`, bpf, … |
| `allowlist` | `EPERM` | Allow a Wasmtime-worker syscall set |

`PR_SET_NO_NEW_PRIVS` is required for unprivileged filter install. If
`prctl` or `apply_filter` fails, the worker continues **without**
seccomp and the `IsolationReport` records `fallback` plus the kernel
error. Tests compile both BPF programs even when the environment cannot
attach them.

Process-wide `RLIMIT_AS` is not used: it would constrain the whole
runtime. Memory isolation for tools is the Wasmtime store limiter.

## 3. Context tiering (MemGPT-style)

`src/context.rs` keeps three block kinds:

- **Core** — persona / instructions. Always DRAM. Never evicted.
- **Recall** — recent messages and tool results. DRAM, subject to quota.
- **Archival** — long-term facts. Written to the cold directory first,
  promoted on `get` or `retrieve`.

The cold tier is a per-agent directory of `blocks.bin` plus a postcard
`index.postcard`. That directory is intended to live on NVMe; the code
does not require a particular mount, it uses `std::fs`. `fsync` is
configurable and off by default so benches measure the filesystem
rather than a durability policy.

Promotion / eviction policy is one of `lru`, `lfu`, `size`. Each agent
has a DRAM quota (`hot_quota_per_agent_bytes`) and the store also
enforces `global_hot_quota_bytes`. Per-agent counters track hot/cold
bytes, promotions, evictions, and retrievals.

Retrieval is a substring scan of hot blocks plus the cold index. That
is a stand-in for embedding search: it is deterministic (so it journals
cleanly) and it exercises promotion. A vector index would plug in at
`ContextStore::retrieve` without changing the rest of the runtime.

## 4. Inter-agent transport

`src/transport.rs` maps an anonymous (or file-backed) region and lays
out a power-of-two SPSC ring:

```
[QueueHeader 128B]
[Slot 0][Slot 1]…   each slot 64B-aligned
Slot: seq:u64 | len:u32 | src:u32 | dst:u32 | msg_id:u64 | payload
```

Sequence protocol: `0` = empty, odd = producer writing, even = ready.
The producer `Release`-stores the even sequence after the payload; the
consumer `Acquire`-loads it. Head/tail are `AtomicU64`. Depth is
`tail - head`. A producer that sees a full ring yields until
`backpressure_ns` elapses, then returns `Error::Backpressure` and
increments `dropped`.

`ShmMesh` is a star of per-agent inboxes (agent ids are 1-based indices
into that array). The runtime hot path uses those inboxes. A separate
Unix-stream + postcard baseline lives in `transport::socket_baseline`
and is **only** compiled into the comparison bench.

The bench reports the latency the machine actually produced. It does
not substitute a target such as 80 ns.

## 5. Deterministic replay

`src/replay.rs` writes an append-only journal:

```
RELAYRSJ | u16 version | repeated (u32 len || postcard TraceEvent)
```

Recorded:

- sampling seed, model name, prompt hash
- tool name, input hash, result hash, fuel used, instantiate duration
- message id, src/dst, queue sequence, payload hash
- retrieval query hash and hit block ids
- execution decisions (`CallTool`, `SendMessage`, `Speak`, `Retrieve`, …)
- virtual timestamps on tick start/end
- context admit/evict/promote ops

`ReplayMode::Inject` walks the journal, checks invariants, and advances
a virtual clock — this is the fast path used to replay a 48-hour
session. `ReplayMode::Reexecute` is the hook for re-running sandboxed
tools against recorded inputs.

A 48-hour *virtual* session is synthesized with `synthesize_session`.
Replay does not sleep the original wall clock; that is the entire point
of recording `virt_ns`.

## 6. Observability

`src/observe.rs` installs `tracing` (text or JSON). Every subsystem
records stage durations into an HDR histogram and increments atomics
for counts. Stages include:

- `sandbox.instantiate`, `sandbox.execute`
- `infer.complete`
- `context.admit_hot`, `context.persist_cold`, `context.promote`, `context.retrieve`
- `runtime.tick`

`relayrs run --metrics-bind 127.0.0.1:43181` serves a JSON snapshot.
RSS is read from `/proc/self/status`.

## 7. Inference

`src/infer.rs` talks to vLLM's OpenAI-compatible `POST /v1/chat/completions`,
including the `seed` field vLLM honors for deterministic sampling. The
default backend is `mock`, which derives `InferAction` from the seed so
tests and benches do not need a GPU. Set `infer.backend` to
`http://127.0.0.1:8000/v1` to aim at a real server.

## 8. Ray Core

`src/ray.rs` plus `python/relayrs_ray.py`. The Rust side POSTs a batch
of `{agent, ticks}` jobs. The Python side optionally wraps a Ray actor.
If Ray (or the HTTP adapter) is down, `schedule_or_local` runs the batch
in-process. This is placement, not messaging.

## Determinism boundaries

Deterministic given a journal:

- mock inference (seed → action)
- retrieval (byte scan)
- message order (sequence numbers)
- tool output of the bundled echo module

Not deterministic, and not claimed to be:

- Wasmtime instantiate latency
- NVMe service time
- live vLLM tokens if the server ignores `seed`
- thread interleaving of the throughput bench

## Configuration

See `RuntimeConfig` in `src/config.rs`. Resume *targets* live in
`config::targets` as documentation of goals. Benches compare against
them after measuring; they never write those constants into the result
as if they were observations.
