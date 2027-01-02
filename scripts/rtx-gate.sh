#!/usr/bin/env bash
# What `scripts/rtx.sh test` runs: the same checks as CI, default and all features.
set -euo pipefail

cargo fmt --all --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
# A test that hangs would hold the queue of runs for good.
timeout 90m cargo test --locked --workspace --no-fail-fast
timeout 90m cargo test --locked --workspace --all-features --no-fail-fast

# The declared rust-version: a newer compiler accepts what an older one may not.
msrv=$(sed -n 's/^rust-version = "\(.*\)"/\1/p' Cargo.toml)
rustup toolchain install "$msrv" --profile minimal
cargo "+$msrv" check --locked --workspace --all-targets
cargo "+$msrv" check --locked --workspace --all-targets --all-features
