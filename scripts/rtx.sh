#!/usr/bin/env bash
# Heavy validation on a second machine, so development doesn't wait for it.
# Only committed files are sent (`git archive`), so no local config with
# credentials can leave. Results stay as local git tags, never pushed.
#
#   scripts/rtx.sh pending               commits not yet validated
#   scripts/rtx.sh test [REF]            full gate on REF (default: develop)
#   scripts/rtx.sh stress REF PKG TARGET [COPIES] [ROUNDS]
#
# The gate is the committed scripts/rtx-gate.sh if the repository has one, or
# fmt, clippy and the workspace tests. RTX_HOST (rtx), RTX_DIR (stress/<repo>,
# relative to the remote home), RTX_JOBS (4) and RTX_BRANCH (develop) override.
set -euo pipefail

host=${RTX_HOST:-rtx}
branch=${RTX_BRANCH:-develop}
jobs=${RTX_JOBS:-4}
# Named after the main checkout, so every worktree shares one remote build.
repo=$(basename "$(dirname "$(git rev-parse --path-format=absolute --git-common-dir)")")
base=${RTX_DIR:-stress/$repo}
logs=$(git rev-parse --show-toplevel)/target/rtx

die() {
    echo "rtx: $*" >&2
    exit 2
}

remote() {
    ssh -o BatchMode=yes "$host" "$@"
}

# Uploads REF as a tarball; it is unpacked by whoever holds the directory, so a
# second run can't replace the sources under a running one.
send() {
    local sha=$1 dir=$2
    git archive "$sha" | remote "bash -c 'mkdir -p \"$dir\" && cat >\"$dir/$sha.tar\"'"
}

pending() {
    if [ -z "$(git tag -l 'rtx-ok/*' --merged "$branch")" ]; then
        echo "$branch has no validated commit yet"
    else
        git tag -l 'rtx-ok/*' --merged "$branch" | xargs git log --oneline "$branch" --not
    fi
}

# Shared by the gate and the stress run. `tar m` dates the files now: the
# commit's time could be older than the last build, and cargo would skip them.
# target/ survives so builds stay incremental.
unpack='
cd "$1" || exit 2
exec 9>lock
flock -n 9 || exit 75
mkdir -p src/target/tmp
find src -mindepth 1 -maxdepth 1 ! -name target -exec rm -rf {} +
tar xmf "$2.tar" -C src && rm "$2.tar" && cd src || exit 2
export TMPDIR=$PWD/target/tmp CARGO_BUILD_JOBS=$3
export CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
'

full() {
    local ref=${1:-$branch} sha dir log status=0
    sha=$(git rev-parse --short=10 "$ref^{commit}") || die "unknown ref $ref"
    dir=$base/validate
    mkdir -p "$logs"
    log=$logs/$sha.log
    send "$sha" "$dir"
    remote bash -s -- "$dir" "$sha" "$jobs" >"$log" 2>&1 <<REMOTE || status=$?
$unpack
if [ -f scripts/rtx-gate.sh ]; then
    bash scripts/rtx-gate.sh
else
    cargo fmt --all --check || exit 1
    cargo clippy --workspace --all-targets -- -D warnings || exit 1
    cargo test --workspace --no-fail-fast
fi
REMOTE
    [ "$status" = 75 ] && die "another run holds $dir on $host"
    # 255 is ssh itself: nothing was learnt about the commit.
    [ "$status" = 255 ] && die "lost the connection to $host, see $log"
    git tag -d "rtx-ok/$sha" "rtx-fail/$sha" >/dev/null 2>&1 || true
    if [ "$status" = 0 ]; then
        git -c tag.gpgSign=false tag "rtx-ok/$sha" "$sha"
        echo "OK $sha ($log)"
    else
        git -c tag.gpgSign=false tag "rtx-fail/$sha" "$sha"
        echo "FAIL $sha ($log)"
        grep -E "^error|panicked at|test result: FAILED|^test .* FAILED" "$log" | head -40 || true
        return 1
    fi
}

stress() {
    [ $# -ge 3 ] || die "stress REF PKG TARGET [COPIES] [ROUNDS]"
    local ref=$1 pkg=$2 target=$3 copies=${4:-12} rounds=${5:-10} sha dir status=0
    sha=$(git rev-parse --short=10 "$ref^{commit}") || die "unknown ref $ref"
    dir=$base/stress
    send "$sha" "$dir"
    remote bash -s -- "$dir" "$sha" "$jobs" "$pkg" "$target" "$copies" "$rounds" <<REMOTE || status=$?
$unpack
cargo test -q -p "\$4" --test "\$5" --no-run || exit 1
rm -f target/tmp/*.log
failed=0
for round in \$(seq "\$7"); do
    for copy in \$(seq "\$6"); do
        cargo test -q -p "\$4" --test "\$5" >"target/tmp/\$round-\$copy.log" 2>&1 &
    done
    for job in \$(jobs -p); do
        wait "\$job" || failed=\$((failed + 1))
    done
done
echo "failed runs: \$failed of \$((\$6 * \$7))"
grep -h -A8 "^---- " target/tmp/*.log | head -40
[ "\$failed" = 0 ]
REMOTE
    [ "$status" = 75 ] && die "another stress run holds $dir on $host"
    return "$status"
}

case ${1:-} in
pending) pending ;;
test) full "${2:-}" ;;
stress) shift && stress "$@" ;;
*) die "usage: $0 pending | test [REF] | stress REF PKG TARGET [COPIES] [ROUNDS]" ;;
esac
