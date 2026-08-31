#!/usr/bin/env bash
# One command for every resume metric. Prefer:
#   cargo run --release --bin relayrs -- bench resume
set -euo pipefail
cd "$(dirname "$0")/.."
cargo run --release --bin relayrs -- bench resume
