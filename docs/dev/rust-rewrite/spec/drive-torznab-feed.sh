#!/usr/bin/env bash
# Takes the steps `spock test` picks from torznab_feed.spock with the real Torznab server, on
# PostgreSQL. BITMAGNET_SEARCH_TEST_DATABASE_URL names a migrated database, which the driver
# copies. Nothing else may be connected to it at that moment.
#
#   drive-torznab-feed.sh torrents=N page=N changes=N [change=under-way] [limit_ms=N] [plan=index] [bug=NAME]
#
# See the tests in the spec.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"
: "${BITMAGNET_SEARCH_TEST_DATABASE_URL:?names a migrated database}"

# Cargo builds what has changed, so this is never a stale server.
driver="$(cargo test -p bitmagnet-torznab --test feed_drive --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "feed_drive") | .executable // empty')"
exec "$driver" drive "$@"
