#!/usr/bin/env bash
# Takes the steps `spock test` picks from parquet_publish.spock with the real bitmagnet-parquet, on
# PostgreSQL. BITMAGNET_PARQUET_TEST_DATABASE_URL names a migrated database, which the driver
# copies. Nothing else may be connected to it at that moment.
#
#   drive-parquet-publish.sh torrents=N runners=N ..    # see the tests in the spec
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"
: "${BITMAGNET_PARQUET_TEST_DATABASE_URL:?names a migrated database}"

# Cargo builds what has changed, so this is never a stale program.
driver="$(cargo test -p bitmagnet-parquet --test publish_drive --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "publish_drive") | .executable // empty')"
exec "$driver" drive "$@"
