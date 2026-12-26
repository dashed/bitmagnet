#!/usr/bin/env bash
# Takes the steps `spock test` picks from lost_claims.spock with two real process_torrent workers, on
# PostgreSQL. BITMAGNET_QUEUE_TEST_DATABASE_URL names a migrated database that nothing uses at the
# moment. The driver works in a copy of it, and drops the copy.
#
#   drive-lost-claims.sh deaths=N cuts=N stops=N failures=N [FAULT]
#
# N is the model's DEATHS, CUTS, STOPS or FAILURES. FAULT breaks the notes on purpose: without-notes,
# keeps-notes or refuses-everything.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"
: "${BITMAGNET_QUEUE_TEST_DATABASE_URL:?names a migrated database}"

# Cargo builds what has changed, so this is never a stale worker.
driver="$(cargo test -p bitmagnet-processor --test queue_worker_drive --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "queue_worker_drive") | .executable // empty')"
SPOCK_DRIVE_LOST_CLAIMS="$*" exec "$driver"
