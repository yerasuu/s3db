#!/usr/bin/env bash
# The tests of one package, a few test files at a time, deleting the executables of each batch before the next one
# is linked: each file in tests/ is an executable with every dependency in it, and all of them at once fill the disk
# of a CI runner.
#
#   scripts/ci-test.sh PACKAGE [cargo flags...]
set -euo pipefail

package=${1:?usage: ci-test.sh PACKAGE [cargo flags...]}
shift
batch=${CI_TEST_BATCH:-20}
flags=(--locked -p "$package" "$@")

metadata=$(cargo metadata --no-deps --format-version 1)
names=$(jq -r --arg p "$package" \
    '.packages[] | select(.name == $p) | .targets[] | select(.kind == ["test"]) | .name' <<< "$metadata")
[ -n "$names" ] || { echo "no test files in $package" >&2; exit 1; }
mapfile -t tests < <(sort <<< "$names")

status=0
cargo test "${flags[@]}" --no-fail-fast --lib --bins --examples || status=1
for ((i = 0; i < ${#tests[@]}; i += batch)); do
    selected=()
    for name in "${tests[@]:i:batch}"; do selected+=(--test "$name"); done
    cargo test "${flags[@]}" --no-fail-fast "${selected[@]}" || status=1
    # Already built, so this only asks cargo where the executables are.
    cargo test "${flags[@]}" --no-run --message-format=json "${selected[@]}" |
        jq -r 'select(.reason == "compiler-artifact" and .target.kind == ["test"]) | .executable // empty' |
        xargs -r -d '\n' rm -f -- || status=1
    df -h . | tail -n 1
done
cargo test "${flags[@]}" --doc || status=1
exit "$status"
