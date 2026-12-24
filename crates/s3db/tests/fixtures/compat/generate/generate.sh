#!/usr/bin/env bash
# Writes tests/fixtures/compat/<tag>/ again with the code of each released tag.
# Run from the repository root. Everything it builds stays under target/compat-fixtures.
#
# The fixtures are committed: run this only to add a tag or a case, since every
# run gives other nonces, etags and ids.
set -euo pipefail

root=$(git rev-parse --show-toplevel)
work="$root/target/compat-fixtures"
here="$root/crates/s3db/tests/fixtures/compat"
export TMPDIR="$root/target/tmp"
mkdir -p "$TMPDIR"

# tag | cfg of what the release lacks | buckets as engine-cipher
cases=(
  "v0.1.0|old_backend no_engine no_modes no_get_range no_delete_cas no_as_any no_v04 no_lsm|files-xchacha"
  "v0.3.0|old_backend no_delete_cas no_v04|redb-aes"
  "v0.5.0|no_delete_cas|redb-aes"
  "v0.6.3||redb-aes"
  "v0.7.1||files-xchacha redb-aes redb-plain"
)

for case in "${cases[@]}"; do
  IFS='|' read -r tag cfgs buckets <<<"$case"
  src="$work/$tag"
  rm -rf "$src" && mkdir -p "$src"
  git -C "$root" archive "$tag" | tar -x -C "$src"
  mkdir -p "$src/crates/s3db/examples"
  cp "$here/generate/gen.rs" "$src/crates/s3db/examples/gen.rs"
  flags=""
  for cfg in $cfgs; do flags="$flags --cfg $cfg"; done
  (cd "$src" && RUSTFLAGS="$flags" cargo build -p s3db --example gen)
  for bucket in $buckets; do
    out="$here/$tag/$bucket"
    rm -rf "$out" && mkdir -p "$(dirname "$out")"
    "$src/target/debug/examples/gen" "$out" "${bucket%%-*}" "${bucket##*-}" >/dev/null
    # Lock files hold nothing and are made again on the next write.
    find "$out" -name '*.s3dblock' -delete
  done
done
