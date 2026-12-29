#!/usr/bin/env bash
# Usage: run-verifier.sh [workspace|solution]   (default: solution)
# Copies the target module to a temp dir, drops in the verifier tests and
# runs them (with -race when CGO and a C compiler are available).
# Exit code is go test's exit code.
set -eu
cd "$(dirname "$0")/.."
target="${1:-solution}"
case "$target" in
  workspace|solution) ;;
  *)
    echo "usage: $0 [workspace|solution]" >&2
    exit 2
    ;;
esac
go_bin="${GO:-go}"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
cp -r "$target"/. "$tmp"/
cp verifier/verify_test.go "$tmp"/
cd "$tmp"
race_flag=""
if [ "$("$go_bin" env CGO_ENABLED)" = "1" ] && { command -v gcc >/dev/null 2>&1 || command -v cc >/dev/null 2>&1; }; then
  race_flag="-race"
fi
status=0
set +e
"$go_bin" test $race_flag -count=1 -v ./... 2>&1 | tee "$tmp/out.txt"
status=${PIPESTATUS[0]}
set -e
pass=$(grep -c '^--- PASS' "$tmp/out.txt" || true)
fail=$(grep -c '^--- FAIL' "$tmp/out.txt" || true)
echo "RESULT target=$target pass=$pass fail=$fail race=${race_flag:-off}"
exit "$status"
