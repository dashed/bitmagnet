#!/usr/bin/env bash
# Takes the steps `spock test` picks from search_route.spock with the real torrent search, on
# PostgreSQL. BITMAGNET_SEARCH_TEST_DATABASE_URL names a migrated database, which the driver
# copies. Nothing else may be connected to it at that moment.
#
#   drive-search.sh requests=a,b budget=N route=N turn=N check=N slots=N [bug=NAME]
#
# See the tests in the spec.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"
: "${BITMAGNET_SEARCH_TEST_DATABASE_URL:?names a migrated database}"

# Cargo builds what has changed, so this is never a stale service.
driver="$(cargo test -p bitmagnet-service --test search_drive --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "search_drive") | .executable // empty')"
exec "$driver" drive "$@"
