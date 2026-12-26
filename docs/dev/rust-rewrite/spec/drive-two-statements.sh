#!/usr/bin/env bash
# Takes the steps `spock test` picks from two_statements.spock with the real Racer of bitmagnet-db, on
# PostgreSQL. BITMAGNET_SEARCH_TEST_DATABASE_URL names any database: nothing is saved in it.
#
#   drive-two-statements.sh reads=N connections=N
#
# See the tests in the spec.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"
: "${BITMAGNET_SEARCH_TEST_DATABASE_URL:?names a database}"

# Cargo builds what has changed, so this is never stale code.
driver="$(cargo test -p bitmagnet-db --test racer_drive --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "racer_drive") | .executable // empty')"
exec "$driver" drive "$@"
