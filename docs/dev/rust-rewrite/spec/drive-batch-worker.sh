#!/usr/bin/env bash
# Takes the steps `spock test` picks from batch_queue.spock with the real Rust batch worker, on
# PostgreSQL. BITMAGNET_QUEUE_TEST_DATABASE_URL names a migrated database that nothing uses at the
# moment. The driver works in a copy of it, and drops the copy.
#
#   drive-batch-worker.sh kills=N failures=N runners=N [BUG]
#
# N is the model's CRASHES, FAILURES or RUNNERS. BUG breaks the insert on purpose: strict-insert,
# skips-running, resets-active or queues-nothing.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"
: "${BITMAGNET_QUEUE_TEST_DATABASE_URL:?names a migrated database}"

# Cargo builds what has changed, so this is never a stale worker.
driver="$(cargo test -p bitmagnet-processor --test batch_drive --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "batch_drive") | .executable // empty')"
SPOCK_DRIVE_BATCH="$*" exec "$driver"
