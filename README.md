# RelayRS

Low-latency multi-agent runtime in Rust. Tools run in Wasmtime, context
is tiered between DRAM and a filesystem-backed cold store, agents talk
over shared-memory SPSC rings, and every tick is journaled for
deterministic replay. Inference speaks the vLLM OpenAI-compatible schema.
Ray Core is an optional session placer, not the message bus.

This repository is the RelayRS runtime. It is not FlowForge (the Axum +
PostgreSQL workflow engine) and it is not VectraDB.

## Quick start

```bash
cargo build --release
cargo test
cargo run --release --bin relayrs -- run --agents 8 --ticks 16
```

One command for a labeled validation run (measured, not hardcoded):

```bash
cargo run --release --bin relayrs -- bench resume
```

See `docs/BENCHMARKING.md` for what that command times,
`docs/BENCHMARK_VALIDATION.md` for how to read the numbers, and
`docs/ARCHITECTURE.md` for the subsystems.

## Measured results (one release run)

Artifacts: `benchmarks/results/1788149437/`  
Command: `cargo run --release --bin relayrs -- bench resume`  
Host: 4 vCPU Xeon, 16 GiB RAM, **overlay filesystem (not NVMe)**, rustc 1.88.0, Wasmtime 26.0.1.

These figures are from that run. They are not goals, and they are not
TPC-H or live multi-day sessions.

| Measurement | Result |
| --- | --- |
| Wasmtime **compile+instantiate** + `run` (189 B module, new engine each sample) | p50 **421 µs** / p99 **546 µs** (n=80) |
| Wasmtime **instantiate-only** + `run` (precompiled, pooling off) | p50 **10.3 µs** / p99 **29.3 µs** (n=2000) |
| Wasmtime **pooled-instance startup** + `run` (precompiled, pooling on) | p50 **5.0 µs** / p99 **6.8 µs** (n=2000) |
| Same-process shm SPSC, **64-byte** payload, busy-poll, one-way | p50 **699 ns**, **2.73M msgs/s** |
| Unix-stream + postcard baseline, 64 B, same-process **RTT** | p50 **10.5 µs**, **0.49M msgs/s** |
| 64 in-process agents, **41 KiB logical context each** (not full context) | **79.8 MiB** process RSS, 0 DRAM-quota evictions |
| Stress load (16 KiB quota, ~228 KiB logical/agent, 64 agents) | 7,168 evictions; tiering activated |
| Inject-mode journal replay | **1,000,002** events, 20.3 MiB, **87 ms** (~11.5M events/s), SHA-256 match |
| Virtual-time reference (not a live workload) | 233,282 events spanning **48 virtual hours**, decoded in 20 ms |
| seccomp-BPF `deny_dangerous` on this host | `write(2)` allowed; `unshare(0)` **EPERM** |

Do **not** call the pooled ~5 µs figure a cold start. Do **not** call
the overlay cold tier NVMe. Do **not** describe the 20 ms Inject decode
as a live 48-hour session. Do **not** say “64 full-context agents.”
Same-process shm one-way latency is not the same kind of number as
socket RTT.

## Configuration

`RuntimeConfig` (TOML) covers sandbox fuel/memory, hot-quota and cold
directory, ring slot size, seccomp mode, and the inference backend.

```toml
[infer]
backend = "mock"          # or "http://127.0.0.1:8000/v1"
model = "local-model"

[isolation]
mode = "deny_dangerous"   # off | deny_dangerous | allowlist
```

```bash
relayrs run --config relayrs.toml --agents 16 --ticks 32 --metrics-bind 127.0.0.1:43181
relayrs replay --journal .relayrs/session.journal
relayrs inspect --journal .relayrs/session.journal
```

## Optional Ray adapter

```bash
python python/relayrs_ray.py
relayrs ray --endpoint http://127.0.0.1:43190 --agents 8 --ticks 4
```

The adapter works without the `ray` package (it answers locally). With
Ray installed it places the batch on a `SessionActor`.

## Layout

```
src/sandbox.rs      Wasmtime engine, capabilities, fuel
src/isolation.rs    seccomp-BPF + fallback
src/context.rs      DRAM / filesystem tiering, per-agent accounting
src/transport.rs    mmap ring buffers + socket baseline
src/replay.rs       journal + virtual-clock replay
src/observe.rs      tracing, HDR histograms, RSS
src/infer.rs        vLLM client + mock
src/runtime.rs      agent tick loop
src/ray.rs          optional HTTP batch scheduler
src/bench/          labeled measurement harness
benchmarks/         cargo bench wrappers + results/
tests/              correctness
docs/               architecture + bench methodology + validation
wasm/echo.wat       bundled guest tool
python/relayrs_ray.py
```

## License

Apache-2.0
