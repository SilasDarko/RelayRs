# RelayRS

Low-latency multi-agent runtime in Rust. Tools run in Wasmtime, context
is tiered between DRAM and a filesystem (NVMe) store, agents talk over
shared-memory rings, and every tick is journaled for deterministic
replay. Inference speaks the vLLM OpenAI-compatible schema. Ray Core is
an optional session placer, not the message bus.

This is the RelayRS runtime. It is not a second overlapping project.

## Quick start

```bash
cargo build --release
cargo test
cargo run --release --bin relayrs -- run --agents 8 --ticks 16
```

One command for every resume metric (measured, not hardcoded):

```bash
cargo run --release --bin relayrs -- bench resume
```

See `docs/BENCHMARKING.md` for what that command times, and
`docs/ARCHITECTURE.md` for the subsystems.

## Resume targets

These are goals the bench *compares against*. The printed numbers come
from the machine that ran the command.

| Goal | Target |
| --- | --- |
| Wasmtime instance cold-start | p99 < 380 µs |
| Concurrent agents | 64 without OOM |
| Shared-memory throughput | ≥ 2.1K msgs/s |
| 48-hour session replay | ≤ ~90 s wall |

Shared-memory latency is reported as measured. There is no baked-in
80 ns figure.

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
src/context.rs      DRAM / NVMe tiering, per-agent accounting
src/transport.rs    mmap ring buffers + socket baseline
src/replay.rs       journal + virtual-clock replay
src/observe.rs      tracing, HDR histograms, RSS
src/infer.rs        vLLM client + mock
src/runtime.rs      agent tick loop
src/ray.rs          optional HTTP batch scheduler
src/bench.rs        measurement harness
benchmarks/         cargo bench entry points
tests/              correctness
docs/               architecture + bench methodology
wasm/echo.wat       bundled guest tool
python/relayrs_ray.py
```

## License

Apache-2.0
