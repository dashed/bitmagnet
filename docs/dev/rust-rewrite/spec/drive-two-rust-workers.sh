#!/usr/bin/env bash
# Takes the steps `spock test` picks from same_torrent.spock with two real Rust workers, on
# PostgreSQL. BITMAGNET_PROCESSOR_TEST_DATABASE_URL names a migrated database that nothing uses at
# the moment. The driver works in a copy of it, and drops the copy.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"
: "${BITMAGNET_PROCESSOR_TEST_DATABASE_URL:?names a migrated database}"

# Cargo builds what has changed, so this is never a stale worker.
driver="$(cargo test -p bitmagnet-processor --test worker_pg --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "worker_pg") | .executable // empty')"

# The test harness prints to stdout too, which spock reads.
exec 3>&1 1>&2
SPOCK_DRIVE_REPLIES=/dev/fd/3 exec "$driver" --ignored --exact same_torrent::drive --nocapture
