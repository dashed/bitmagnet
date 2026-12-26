#!/usr/bin/env bash
# Takes the steps `spock test` picks from shared_filter.spock with real processes that delete
# torrents and block their hashes, on PostgreSQL. BITMAGNET_PROCESSOR_TEST_DATABASE_URL names a
# migrated database that nothing uses at the moment. The driver works in a copy of it, and drops
# the copy.
#
#   drive-shared-filter.sh go | rust2 [MISTAKE]
#
# `rust` runs beside Go's manager, or beside another of its kind. MISTAKE breaks ours on purpose:
# reads-before-the-wait, takes-the-filter-first, keeps-what-failed or refuses-everything. And
# skips-after-a-failure breaks Go's.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../.."
: "${BITMAGNET_PROCESSOR_TEST_DATABASE_URL:?names a migrated database}"

# Cargo and Go build what has changed, so neither is ever stale.
driver="$(cd bitmagnet-rs && cargo test -p bitmagnet-blocking --test shared_filter_drive --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "shared_filter_drive") | .executable // empty')"
if [[ "$1" == go ]]; then
  SPOCK_DRIVE_GO="$(mktemp)"
  export SPOCK_DRIVE_GO
  trap 'rm -f "$SPOCK_DRIVE_GO"' EXIT
  go test -tags integration -c -o "$SPOCK_DRIVE_GO" ./internal/blocking >&2
fi
SPOCK_DRIVE_FILTER="$*" "$driver"
