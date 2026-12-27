#!/usr/bin/env bash
# Takes the steps `spock test` picks from silent_claims.spock with the real process_torrent worker, on
# PostgreSQL. BITMAGNET_PROCESSOR_TEST_DATABASE_URL names a migrated database that nothing uses at the
# moment. The driver works in a copy of it, and drops the copy.
#
#   drive-silent-claims.sh places=N [bug=does-nothing]
#
# See the tests in the spec.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"
: "${BITMAGNET_PROCESSOR_TEST_DATABASE_URL:?names a migrated database}"

# Cargo builds what has changed, so this is never a stale worker.
driver="$(cargo test -p bitmagnet-processor --test silent_drive --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "silent_drive") | .executable // empty')"
exec "$driver" drive "$@"
