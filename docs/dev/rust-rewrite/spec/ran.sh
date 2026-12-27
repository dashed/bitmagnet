#!/usr/bin/env bash
# Runs one test binary, and fails if it ran no test: Cargo and Go both pass when a filter matches
# nothing, and Go when every test was skipped. `campaigns.py start` makes Cargo and Go start each
# test binary of a job through this. What it prints is kept for `campaigns.py verdict`, and so is
# what Ephyra reports, in a file for each binary, because binaries may run at the same time.
set -euo pipefail

# Go fixtures normally run even for a selection of Rust crates. When Go verifies a Rust
# write, run the whole workflow step through this same selection before doing any setup.
package=${CARGO_PKG_NAME:-}
if [[ $1 == --for-crate ]]; then
  if [[ $# != 3 || -z $2 || ! -f $3 ]]; then
    echo "Expected --for-crate NAME SCRIPT" >&2
    exit 2
  fi
  package=$2
fi
only=${ONLY_FOR:-}
only=${only//[[:space:]]/ }
if [[ -n "${only// /}" && -n "$package" && " $only " != *" $package "* ]]; then
  echo "LEFT OUT: $package, because somebody has only asked for $ONLY_FOR"
  exit 0
fi

if [[ $1 == --for-crate ]]; then
  exec bash --noprofile --norc -eo pipefail "$3"
fi

name="$(basename "$1" | sed -E 's/-[0-9a-f]{16}$//')"
printed="$(mktemp)"
trap 'rm -f "$printed"' EXIT
mkdir -p "$CAMPAIGNS/tests" "$CAMPAIGNS/ephyra"
export EPHYRA_REPORT_JSON="$CAMPAIGNS/ephyra/$name.jsonl"

code=0
if [[ "$name" == *.test ]]; then # Go
  "$@" -test.v | tee "$printed" || code=$?
  ran='^--- PASS: '
else
  "$@" | tee "$printed" || code=$?
fi
cat "$printed" >>"$CAMPAIGNS/tests/$name.txt"

if [[ "$name" != *.test ]]; then
  # A doctest and `cargo run` print no result, so they have nothing to prove here.
  grep -q '^test result: ' "$printed" || exit "$code"
  ran='^test result: ok\. [1-9][0-9]* passed'
fi

if ((code == 0)) && ! grep -qE "$ran" "$printed"; then
  echo "NO TEST RAN in $name with: ${*:2}"
  code=1
elif ((code == 0)) && [[ "$name" != *.test && -n "${only// /}" && -n "${CARGO_PKG_NAME:-}" ]]; then
  # Only Rust tests that actually passed count toward a manual selection.
  mkdir -p "$CAMPAIGNS/passed"
  touch "$CAMPAIGNS/passed/$CARGO_PKG_NAME"
fi
exit "$code"
