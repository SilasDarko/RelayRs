# Benchmarking RelayRS

Every resume metric is produced by one command:

```bash
cargo run --release --bin relayrs -- bench resume
```

Equivalent forms:

```bash
cargo resume
./scripts/bench-resume.sh
cargo bench --bench resume --release
```

The command prints a text table and writes `resume-report.json` next to
the working directory. Nothing in that file is a hardcoded target.

## What is measured

| Metric | How | Resume target (comparison only) |
| --- | --- | --- |
| Wasmtime cold-start p50/p95/p99 | `Store` + `instantiate` of a **precompiled** echo module, after warmup. Engine creation and Cranelift compilation are excluded — those are not instance cold-start. | p99 < 380 µs |
| Shared-memory one-way latency | Two threads, timestamp in the payload using `quanta` TSC, consumer subtracts. Reported in nanoseconds as measured. | (none — do not invent 80 ns) |
| Shared-memory RTT | Ping-pong across two SPSC rings. | — |
| Messages/sec | Producer/consumer threads on one ring for a 400 ms window. | ≥ 2.1K msgs/s |
| Socket baseline | Unix stream + postcard, same payload size, same window. | — |
| Concurrent-agent memory | 64 agents, 1 KiB core + 8×4 KiB recall + 8 KiB archival each, two runtime ticks. RSS from `/proc/self/status`. | 64 agents, no OOM |
| 48-hour replay | Synthesize a journal with 8 agents, 48 h virtual time, one tick / 30 s. Replay in `Inject` mode. Wall clock is whatever the machine takes. | ≤ 90 s |
| DRAM/NVMe tiers | Admit 256 recall blocks under a 32 KiB hot quota (forces eviction) and 64 archival blocks (forces promote). Histograms for admit / persist / promote. | — |

## Methodology

- Clocks: `std::time::Instant` for wall intervals; `quanta::Clock` for
  one-way shm timestamps (TSC where available, `clock_gettime` fallback).
- Percentiles: HDR histogram, 3 significant figures, 1 ns … 60 s range.
- Warmup: 64 Wasmtime instantiations before the timed loop; shm/socket
  have no separate warmup beyond process start.
- Build: `--release` with thin LTO (`Cargo.toml` `[profile.release]`).
  Debug benches will miss the 380 µs target by a wide margin and are
  not comparable.
- Isolation: the resume wasm loop uses `IsolationMode::Off` so seccomp
  attach cost is not folded into instance cold-start. A separate
  isolation compile/apply probe is reported as `applied` or `fallback`.
- The 48-hour session is virtual. Replay does not sleep original gaps.
  Event density is 8 agents × 1 tick / 30 s. That is a session, not a
  packed microbenchmark of the decoder.

## Sub-suites

```bash
cargo run --release --bin relayrs -- bench sandbox
cargo run --release --bin relayrs -- bench transport
cargo run --release --bin relayrs -- bench context
cargo run --release --bin relayrs -- bench replay
```

Or `cargo bench --bench sandbox` (and `transport`, `context`, `replay`).

## Tests (correctness, not performance)

```bash
cargo test
```

## Example observation

One release run on a 4-vCPU Linux VM (not a claim about your hardware):

```
wasm cold-start   p50=0.7us p95=0.8us p99=1.1us  pooling=true
shm one-way       p50=638ns p95=818ns p99=1871ns
shm RTT           p50=1069ns p95=1146ns p99=1192ns
shm throughput    3075185 msgs/sec
socket RTT        p50=11031ns p95=13855ns p99=14127ns
socket throughput 523915 msgs/sec
concurrent agents 64  rss=80548 KiB  oom=false
replay            233282 events, 0.018s wall, 48.00h virt
```

Re-run the command on the machine you care about. Do not copy these
figures into a resume as if they were measured there.


The resume table prints `[pass]` or `[miss]` against the targets above.
A miss is an observation, not a test failure. Hardware, cgroup CPU
quota, and filesystem all move these numbers. Commit the JSON from the
machine you care about; do not paste a number you did not measure.

## vLLM and Ray

Inference benches use the mock backend. To include a live vLLM server,
set `infer.backend` in a TOML config and run `relayrs run`; that path
is not part of `bench resume` because it would make the suite depend on
a GPU.

Ray is not on the hot path. `relayrs ray --endpoint http://127.0.0.1:43190`
times out to the local scheduler if the Python adapter is down.
