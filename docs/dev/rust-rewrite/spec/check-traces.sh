#!/usr/bin/env bash
# Checks the runs that worker_pg's sole-mode tests recorded against sole_settlement.spock.
#
#   SPOCK_TRACE_DIR=/tmp/traces cargo test -p bitmagnet-processor --test worker_pg -- \
#     --ignored --test-threads=1
#   docs/dev/rust-rewrite/spec/check-traces.sh /tmp/traces
#
# Every run must match the model. Some must also be refused by a model of a broken worker, or
# they are too partial to show that rule. SPOCK names the spock 0.18 binary.
set -euo pipefail

dir="${1:?usage: check-traces.sh <trace dir>}"
spec="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/sole_settlement.spock"
spock="${SPOCK:-spock}"
failures=0

# check <model> <run> <matches|refused>
check() {
  local model="$1" run="$2" want="$3" status=0 got output
  output="$("$spock" trace "$spec" "$dir/$run.jsonl" --model "$model" 2>&1)" || status=$?
  case "$status" in
    0) got=matches ;;
    12 | 13) got="broke a rule" ;;
    14) got=refused ;;
    *) got="error $status" ;;
  esac
  if [[ "$got" == "$want" ]]; then
    echo "ok    $run: $model $got"
  else
    echo "FAIL  $run: $model $got, not $want"
    echo "$output"
    failures=$((failures + 1))
  fi
}

for run in carve delete-alone delete-beside-failed delete-beside-good delete-changed delete-redo redo \
  retry-key-check-500 retry-transport split split-rollback transport-error; do
  check traces "$run" matches
done
check traces_split_a_single_torrent split refused
check traces_publish_after_the_settle redo refused
check traces_delete_needs_a_neighbour delete-alone refused
check traces_delete_needs_a_neighbour delete-beside-failed refused
check traces_delete_needs_a_neighbour delete-beside-good matches
check traces_deletes_a_changed_torrent delete-changed refused
check traces_deletes_a_changed_torrent delete-alone matches

# The runs of worker_pg/committed_effects.rs, which have a line for each commit. The last three
# are of workers made to lose or misplace a row.
for run in split rollback refusal lost-reply to-spoil stop-in-time stop-at-insert stop-at-commit; do
  check commits "sole_settlement/commits-$run" matches
done
check commits sole_settlement/commits-missing-parent refused
check commits sole_settlement/commits-missing-child refused
check commits sole_settlement/commits-wrong-association refused

if ((failures > 0)); then
  echo "$failures failed"
  exit 1
fi
