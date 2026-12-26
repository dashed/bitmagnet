#!/usr/bin/env bash
# Takes the steps `spock test` picks from torznab_newest.spock with the real Torznab server, on
# PostgreSQL. BITMAGNET_SEARCH_TEST_DATABASE_URL names a migrated database, which the driver
# copies. Nothing else may be connected to it at that moment.
#
#   drive-torznab-newest.sh torrents=N page=N ranked=N
#
# See the test in the spec.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"
: "${BITMAGNET_SEARCH_TEST_DATABASE_URL:?names a migrated database}"

# Cargo builds what has changed, so this is never a stale server.
driver="$(cargo test -p bitmagnet-torznab --test newest_drive --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "newest_drive") | .executable // empty')"
exec "$driver" drive "$@"
