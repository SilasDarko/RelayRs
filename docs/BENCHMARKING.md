# Benchmarking RelayRS

The one command that writes a full, labeled validation run:

```bash
cargo run --release --bin relayrs -- bench resume
```

Artifacts land in `benchmarks/results/<unix-timestamp>/`:

- `environment.json`
- `wasmtime.json`
- `transport.json`
- `memory.json`
- `tiering.json`
- `replay.json`
- `seccomp.json`
- `summary.json`

How to read those numbers — including which old resume figures were
misnamed — is in [`docs/BENCHMARK_VALIDATION.md`](BENCHMARK_VALIDATION.md).
A release run from this repo is stored under `benchmarks/results/1788149437/`.

## What is no longer a single number

| Old label | What it actually was | Replacement |
| --- | --- | --- |
| Wasmtime "cold-start" ~1 µs | Pooled allocator checkout of a precompiled module | `compile+instantiate`, `instantiate-only`, `pooled-instance startup` |
| shm ~638 ns / 3.07M msgs/s | Same-process threads, 64-byte payload, busy-poll SPSC | Per-payload one-way + RTT, same-process and cross-process, vs socket |
| 64 agents, 80 MiB, no OOM | Light working set (~41 KiB logical/agent) | Scale 1/8/16/32/64 plus a tiering-stress load |
| 48-hour replay in 0.018 s | Inject-mode walk of a synthetic virtual timeline | Event-count replay (10K–1M) plus a clearly labeled virtual-time reference |
| DRAM/NVMe tiering | Filesystem persist, often not NVMe | Storage classified; DRAM hit / cold sequential / cold random / promote / evict |

## Sub-suites

```bash
cargo run --release --bin relayrs -- bench sandbox
cargo run --release --bin relayrs -- bench transport
cargo run --release --bin relayrs -- bench context
cargo run --release --bin relayrs -- bench replay
```

## Tests

```bash
cargo test
```
