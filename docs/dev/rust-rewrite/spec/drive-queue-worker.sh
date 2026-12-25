#!/usr/bin/env bash
# Takes the steps `spock test` picks from queue_worker.spock with a real Rust queue worker, on
# PostgreSQL. BITMAGNET_QUEUE_TEST_DATABASE_URL names a migrated database that nothing uses at the
# moment. The driver works in a copy of it, and drops the copy.
#
#   drive-queue-worker.sh PROGRAM stops=N kills=N polls=N errors=N stalls=N [commits-hang] [told-twice] [BUG]
#
# PROGRAM is batch or process-torrent. N is the model's STOPS, KILLS, BAD_POLLS,
# ERRORS or STALLS, and commits-hang is its COMMITS_HANG. With told-twice the program gives a job
# an hour after a stop, and a second signal ends it. BUG is restarted-at-once, waits-for-its-job
# or refuses-everything.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"
: "${BITMAGNET_QUEUE_TEST_DATABASE_URL:?names a migrated database}"

# Cargo builds what has changed, so this is never a stale worker.
driver="$(cargo test -p bitmagnet-processor --test queue_worker_drive --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "queue_worker_drive") | .executable // empty')"
SPOCK_DRIVE_QUEUE_WORKER="$*" exec "$driver"
