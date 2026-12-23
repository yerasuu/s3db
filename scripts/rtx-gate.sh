#!/usr/bin/env bash
# What `scripts/rtx.sh test` runs: the same checks as CI, default and all features.
set -euo pipefail

cargo fmt --all --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo test --locked --workspace --no-fail-fast
cargo test --locked --workspace --all-features --no-fail-fast
