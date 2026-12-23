#!/usr/bin/env bash
# Heavy validation on a second machine, so development doesn't wait for it.
# Only committed files are sent (`git archive`), so no local config with
# credentials can leave. Results stay as local git tags, never pushed.
#
#   scripts/rtx.sh pending               commits not yet validated
#   scripts/rtx.sh test [REF]            full gate on REF (default: develop)
#   scripts/rtx.sh stress REF PKG TARGET [COPIES] [ROUNDS]
#   scripts/rtx.sh clean [NAME]          free the remote builds, or one directory
#
# Runs queue up: any number can be started, each waits for its turn. RTX_SLOTS (2)
# run at once on the host across repositories: past that, tests with timeouts fail.
#
# The gate is the committed scripts/rtx-gate.sh if the repository has one, or
# fmt, clippy and the workspace tests. RTX_HOST (rtx), RTX_DIR (stress/<repo>,
# relative to the remote home), RTX_JOBS (4), RTX_BRANCH (develop) and RTX_TARGET_MAX_GB (30, after which the
# remote target/ is rebuilt from scratch) override.
set -euo pipefail

host=${RTX_HOST:-rtx}
branch=${RTX_BRANCH:-develop}
jobs=${RTX_JOBS:-4}
max_gb=${RTX_TARGET_MAX_GB:-30}
slots=${RTX_SLOTS:-2}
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

# Uploads REF as a tarball of its own; it is unpacked by whoever holds the
# directory, so a queued run can't replace the sources under a running one.
send() {
    local sha=$1 dir=$2 tar=$3
    git archive "$sha" | remote "bash -c 'mkdir -p \"$dir\" && cat >\"$dir/$tar\"'"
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
flock 9 || exit 2
slot=
while [ -z "$slot" ]; do
    for n in $(seq "$5"); do
        exec 8>"$HOME/.rtx-slot$n"
        flock -n 8 && slot=$n && break
    done
    [ -n "$slot" ] || sleep 10
done
# Incremental builds only grow; without a cap they end up filling the disk.
if [ -d src/target ] && [ "$(du -s --block-size=1G src/target | cut -f1)" -ge "$4" ]; then
    rm -rf src/target
fi
mkdir -p src/target/tmp
find src -mindepth 1 -maxdepth 1 ! -name target -exec rm -rf {} +
tar xmf "$2" -C src && rm "$2" && cd src || exit 2
export TMPDIR=$PWD/target/tmp CARGO_BUILD_JOBS=$3
export CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
'

full() {
    local ref=${1:-$branch} sha dir log tar status=0
    sha=$(git rev-parse --short=10 "$ref^{commit}") || die "unknown ref $ref"
    dir=$base/validate
    mkdir -p "$logs"
    log=$logs/$sha.log
    tar=$sha-$$.tar
    send "$sha" "$dir" "$tar"
    remote bash -s -- "$dir" "$tar" "$jobs" "$max_gb" "$slots" >"$log" 2>&1 <<REMOTE || status=$?
$unpack
if [ -f scripts/rtx-gate.sh ]; then
    bash scripts/rtx-gate.sh
else
    cargo fmt --all --check || exit 1
    cargo clippy --workspace --all-targets -- -D warnings || exit 1
    cargo test --workspace --no-fail-fast
fi
REMOTE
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
    local ref=$1 pkg=$2 target=$3 copies=${4:-12} rounds=${5:-10} sha dir tar
    sha=$(git rev-parse --short=10 "$ref^{commit}") || die "unknown ref $ref"
    dir=$base/stress
    tar=$sha-$$.tar
    send "$sha" "$dir" "$tar"
    remote bash -s -- "$dir" "$tar" "$jobs" "$max_gb" "$slots" "$pkg" "$target" "$copies" "$rounds" <<REMOTE
$unpack
cargo test -q -p "\$6" --test "\$7" --no-run || exit 1
rm -f target/tmp/*.log
failed=0
for round in \$(seq "\$9"); do
    for copy in \$(seq "\$8"); do
        cargo test -q -p "\$6" --test "\$7" >"target/tmp/\$round-\$copy.log" 2>&1 &
    done
    for job in \$(jobs -p); do
        wait "\$job" || failed=\$((failed + 1))
    done
done
echo "failed runs: \$failed of \$((\$8 * \$9))"
grep -h -A8 "^---- " target/tmp/*.log | head -40
[ "\$failed" = 0 ]
REMOTE
}

# Without NAME, the builds this script owns; with it, the directory a branch
# used by hand. Either one waits for the run holding it.
clean() {
    local name=${1:-}
    case $name in
    # The remote loop splits and globs the name, so only plain characters pass.
    *[!A-Za-z0-9._-]* | .*) die "NAME is a single directory under $base" ;;
    esac
    remote bash -s -- "$base" "$name" <<'REMOTE'
set -eu
cd "$1" 2>/dev/null || exit 0
for dir in ${2:-validate stress}; do
    [ -d "$dir" ] || continue
    (
        flock 9
        rm -rf "$dir"
    ) 9>>"$dir/lock"
done
du -sh . | cut -f1
REMOTE
}

case ${1:-} in
pending) pending ;;
test) full "${2:-}" ;;
stress) shift && stress "$@" ;;
clean) clean "${2:-}" ;;
*) die "usage: $0 pending | test [REF] | stress REF PKG TARGET [COPIES] [ROUNDS] | clean [NAME]" ;;
esac
