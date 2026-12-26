#!/usr/bin/env bash
# Takes the steps `spock test` picks from refused_settles.spock with the real process_torrent worker,
# on PostgreSQL. BITMAGNET_PROCESSOR_TEST_DATABASE_URL names a migrated database that nothing uses at
# the moment. The driver works in a copy of it, and drops the copy.
#
#   drive-refused-settles.sh 2                    # the worker can leave two jobs alone
#   drive-refused-settles.sh 2 forgets-at-once    # break the worker on purpose
#   drive-refused-settles.sh 2 for-ever
#   drive-refused-settles.sh 2 gives-up
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"
: "${BITMAGNET_PROCESSOR_TEST_DATABASE_URL:?names a migrated database}"

# Cargo builds what has changed, so this is never a stale worker.
driver="$(cargo test -p bitmagnet-processor --test refused_drive --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "refused_drive") | .executable // empty')"
SPOCK_DRIVE_REFUSED_SETTLES="$*" exec "$driver"
