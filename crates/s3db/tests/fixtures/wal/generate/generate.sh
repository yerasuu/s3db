#!/usr/bin/env bash
# Writes tests/fixtures/wal/<tag>/ again with the code of each released tag.
# Run from the repository root, with the tags to write as arguments (none means
# all). Everything it builds stays under target/tmp. Older tags have no
# Cargo.lock, so their dependencies are whatever cargo resolves.
#
# One tag of each log format: v0.3.0 (and v0.4.0) in the clear; v0.4.1 up to
# v0.5.0 and v0.6.0 up to v0.6.3 sealed frames (`git diff v0.4.1 v0.6.3 --
# crates/s3db/src/lsm/wal.rs` is comments only); v0.7.0 and v0.7.1 with the marks
# of each flush. Both ends of the second one are written.
#
# The fixtures are committed: run this only to add a tag or a case, since every
# run gives other nonces and ids.
set -euo pipefail

root=$(git rev-parse --show-toplevel)
work="$root/target/tmp"
here="$root/crates/s3db/tests/fixtures/wal"
export TMPDIR="$work"
mkdir -p "$TMPDIR"
export CARGO_TARGET_DIR="$work/gen-target"

# tag | cfg of what the release lacks, or of a case only it writes | ciphers
cases=(
  "v0.3.0|old_backend no_from_key no_rotation|plain"
  "v0.4.1|no_delete_cas|xchacha aes plain"
  "v0.6.3||xchacha aes plain"
  "v0.7.1|clear_shape|xchacha aes plain"
)

for case in "${cases[@]}"; do
  IFS='|' read -r tag cfgs modes <<<"$case"
  if [[ $# -gt 0 && " $* " != *" $tag "* ]]; then continue; fi
  src="$work/gen-wal-$tag"
  rm -rf "$src" && mkdir -p "$src"
  git -C "$root" archive "$tag" | tar -x -C "$src"
  mkdir -p "$src/crates/s3db/examples"
  cp "$here/generate/gen.rs" "$src/crates/s3db/examples/gen_wal.rs"
  flags=""
  for cfg in $cfgs; do flags="$flags --cfg $cfg"; done
  (cd "$src" && RUSTFLAGS="$flags" cargo build -p s3db --example gen_wal)
  rm -rf "${here:?}/$tag"
  for mode in $modes; do
    "$CARGO_TARGET_DIR/debug/examples/gen_wal" "$here/$tag/$mode" "$mode"
  done
done
