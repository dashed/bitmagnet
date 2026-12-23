#!/usr/bin/env bash
# Runs one test binary, and fails if it ran no test: Cargo and Go both pass when a filter matches
# nothing, and Go when every test was skipped. `campaigns.py start` makes Cargo and Go start each
# test binary of a job through this. What it prints is kept for `campaigns.py verdict`.
set -euo pipefail

name="$(basename "$1" | sed -E 's/-[0-9a-f]{16}$//')"
printed="$(mktemp)"
trap 'rm -f "$printed"' EXIT

code=0
if [[ "$name" == *.test ]]; then # Go
  "$@" -test.v | tee "$printed" || code=$?
  ran='^--- PASS: '
else
  "$@" | tee "$printed" || code=$?
fi
mkdir -p "$CAMPAIGNS/tests"
cat "$printed" >>"$CAMPAIGNS/tests/$name.txt"

if [[ "$name" != *.test ]]; then
  # A doctest and `cargo run` print no result, so they have nothing to prove here.
  grep -q '^test result: ' "$printed" || exit "$code"
  ran='^test result: ok\. [1-9][0-9]* passed'
fi

if ((code == 0)) && ! grep -qE "$ran" "$printed"; then
  echo "NO TEST RAN in $name with: ${*:2}"
  code=1
fi
exit "$code"
