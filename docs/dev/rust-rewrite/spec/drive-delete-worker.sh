#!/usr/bin/env bash
# Takes the steps `spock test` picks from delete_jobs.spock with the real sole Rust worker, on
# PostgreSQL. BITMAGNET_PROCESSOR_TEST_DATABASE_URL names a migrated database that nothing uses at
# the moment. The driver works in a copy of it, and drops the copy.
#
#   drive-delete-worker.sh flush | buffer              # when the worker writes the blocking filter
#   drive-delete-worker.sh buffer deletes-nothing      # break the deletion on purpose
#   drive-delete-worker.sh buffer needs-a-neighbour
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"
: "${BITMAGNET_PROCESSOR_TEST_DATABASE_URL:?names a migrated database}"

# Cargo builds what has changed, so this is never a stale worker.
driver="$(cargo test -p bitmagnet-processor --test delete_drive --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "delete_drive") | .executable // empty')"
SPOCK_DRIVE_DELETES="$*" exec "$driver"
