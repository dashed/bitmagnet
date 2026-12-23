#!/usr/bin/env bash
# Checks WorkerLoop.tla under every configuration here. A bug_ configuration breaks the
# design on purpose, and a known_limit_ one reproduces a documented limit: each must break
# the one rule that it names. Every other configuration must hold.
#
#   check.sh [DIRECTORY SPEC COUNT]    # another specification, with at least COUNT configurations
#
# EVERYSTATE names the everystate 0.4.6 binary.
set -euo pipefail

cd "${1:-$(dirname "${BASH_SOURCE[0]}")}"
spec="${2:-WorkerLoop}" least="${3:-11}"
everystate="${EVERYSTATE:-everystate}"
failures=0 graded=0

for config in *.cfg; do
  name="${config%.cfg}" status=0
  output="$("$everystate" -config "$config" -workers 1 -deadlock "$spec.tla" 2>&1)" || status=$?
  rules="$(sed -nE 's/^(INVARIANT|PROPERTY) +//p' "$config")"
  case "$name" in
    bug_* | known_limit_*)
      if [[ "$(wc -l <<<"$rules")" != 1 ]]; then
        verdict="must name one rule"
      elif [[ "$status" == 12 && "$output" == *"Invariant $rules is violated."* ]] ||
        [[ "$status" == 13 && "$output" == *"property $rules is violated."* ]] ||
        [[ "$status" == 13 && "$output" == *"Temporal properties were violated."* ]]; then
        verdict=ok
      else
        verdict="did not break $rules (exit $status)"
      fi
      ;;
    *)
      states="$(sed -nE 's/^[0-9]+ states generated, ([0-9]+) distinct states found, 0 states left.*/\1/p' <<<"$output")"
      if [[ "$status" == 0 && "$output" == *"No error has been found."* && "${states:-0}" -ge 100 ]]; then
        verdict=ok
      else
        verdict="does not hold (exit $status, ${states:-no} states)"
      fi
      ;;
  esac
  graded=$((graded + 1))
  if [[ "$verdict" == ok ]]; then
    echo "ok    $name: ${rules//$'\n'/, }"
  else
    echo "FAIL  $name: $verdict"
    echo "$output"
    failures=$((failures + 1))
  fi
done

if ((failures > 0 || graded < least)); then
  echo "$failures of $graded failed; at least $least must be graded"
  exit 1
fi
