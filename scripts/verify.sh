#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

cargo fmt --all --check
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo test --locked --workspace --all-features --lib --bins
cargo test --locked --workspace --all-features --doc
cargo check --locked --no-default-features
bash scripts/test-emulator.sh
cargo test --locked -p order-workflow --features emulator-tests --test walkthrough -- --test-threads=1
