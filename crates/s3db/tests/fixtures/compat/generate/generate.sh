#!/usr/bin/env bash
# Writes tests/fixtures/compat/<tag>/ again with the code of each released tag.
# Run from the repository root, with the tags to write as arguments (none means
# all). Everything it builds stays under target/tmp. Older tags have no
# Cargo.lock, so their dependencies are whatever the local cargo cache has.
#
# Of v0.4.x, which stored the same formats in the bucket throughout, there is the
# first release and the last, the first one with a spool. `git diff v0.4.0
# v0.4.11 -- crates/*/src` shows what did change: what is accepted as a name,
# paging, permissions of `files`, and the sealing of the local log of LSM tables.
#
# The fixtures are committed: run this only to add a tag or a case, since every
# run gives other nonces, etags and ids.
set -euo pipefail

root=$(git rev-parse --show-toplevel)
work="$root/target/tmp"
here="$root/crates/s3db/tests/fixtures/compat"
export TMPDIR="$root/target/tmp"
mkdir -p "$TMPDIR"
export CARGO_TARGET_DIR="$work/gen-target"

# tag | cfg of what the release lacks | buckets as engine-cipher[+spool]
# `+spool` also writes <tag>/spool/, the queue of a write that never arrived.
# `+wal` also writes <tag>/events.wal, the local log of an LSM table with rows
# that no flush took to the bucket.
cases=(
  "v0.1.0|old_backend no_engine no_modes no_get_range no_delete_cas no_as_any no_v04 no_lsm no_spool|files-xchacha"
  "v0.2.1|old_backend no_engine no_get_range no_delete_cas no_as_any no_v04 no_lsm no_spool|files-aes"
  "v0.3.0|old_backend no_delete_cas no_v04 no_spool|redb-aes"
  "v0.4.0|no_delete_cas no_spool|redb-aes+wal files-xchacha"
  "v0.4.11|no_delete_cas|redb-aes+spool files-xchacha"
  "v0.5.0|no_delete_cas|redb-aes"
  "v0.6.0|no_delete_cas|redb-aes+spool files-xchacha"
  "v0.6.1|no_delete_cas|redb-aes+spool"
  "v0.6.2|no_delete_cas|redb-aes+spool"
  "v0.6.3||redb-aes files-xchacha"
  "v0.7.0||redb-aes+spool files-xchacha redb-plain"
  "v0.7.1||files-xchacha redb-aes redb-plain"
)

for case in "${cases[@]}"; do
  IFS='|' read -r tag cfgs buckets <<<"$case"
  if [[ $# -gt 0 && " $* " != *" $tag "* ]]; then continue; fi
  src="$work/gen-$tag"
  rm -rf "$src" && mkdir -p "$src"
  git -C "$root" archive "$tag" | tar -x -C "$src"
  mkdir -p "$src/crates/s3db/examples"
  cp "$here/generate/gen.rs" "$src/crates/s3db/examples/gen.rs"
  flags=""
  for cfg in $cfgs; do flags="$flags --cfg $cfg"; done
  (cd "$src" && RUSTFLAGS="$flags" cargo build -p s3db --example gen)
  for bucket in $buckets; do
    spool=()
    if [[ $bucket == *+spool ]]; then
      bucket=${bucket%+spool}
      spool=("$here/$tag/spool")
      rm -rf "${spool[0]}"
    fi
    wal=""
    if [[ $bucket == *+wal ]]; then
      bucket=${bucket%+wal}
      wal="$here/$tag/events.wal"
    fi
    out="$here/$tag/$bucket"
    rm -rf "$out" && mkdir -p "$(dirname "$out")"
    GEN_WAL="$wal" "$CARGO_TARGET_DIR/debug/examples/gen" "$out" "${bucket%%-*}" "${bucket##*-}" "${spool[@]}" >/dev/null
    # Lock files hold nothing and are made again on the next write.
    find "$here/$tag" -name '*.s3dblock' -delete
  done
done
