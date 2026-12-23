#!/usr/bin/env bash
# Runs one test binary, and fails if it ran no test: Cargo and Go both pass when a filter matches
# nothing, and Go when every test was skipped. `campaigns.py start` makes Cargo and Go start each
# test binary of a job through this. What a Cargo binary prints is kept for `campaigns.py verdict`.
set -euo pipefail

name="$(basename "$1" | sed -E 's/-[0-9a-f]{16}$//')"
kept="$(mktemp)"
trap 'rm -f "$kept"' EXIT

case "$name" in
  *.test) # Go
    "$@" -test.v | tee "$kept"
    ran='^--- PASS: '
    ;;
  *)
    "$@" | tee "$kept"
    mkdir -p "$CAMPAIGNS/tests"
    cat "$kept" >>"$CAMPAIGNS/tests/$name.txt"
    # A doctest and `cargo run` print no result, so they have nothing to prove here.
    grep -q '^test result: ' "$kept" || exit 0
    ran='^test result: ok\. [1-9][0-9]* passed'
    ;;
esac

if ! grep -qE "$ran" "$kept"; then
  echo "NO TEST RAN in $name with: ${*:2}"
  exit 1
fi
