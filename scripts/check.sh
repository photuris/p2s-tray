#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname -- "${BASH_SOURCE[0]}")/.."

cargo fmt --check
cargo clippy --all-targets --all-features --locked -- -D warnings
cargo test --locked
