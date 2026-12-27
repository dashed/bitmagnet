#!/usr/bin/env bash
# Takes the steps `spock test` picks from shared_filter.spock with real processes that delete
# torrents and block their hashes, on PostgreSQL. BITMAGNET_PROCESSOR_TEST_DATABASE_URL names a
# migrated database that nothing uses at the moment. The driver works in a copy of it, and drops
# the copy.
#
#   drive-shared-filter.sh go | rust2 [MISTAKE]
#   drive-shared-filter.sh classified
#
# In the second form Go's classified writer takes the immediate (rust) role.
# The same Rust observer checks it beside the ordinary Go manager.
#
# `rust` runs beside Go's manager, or beside another of its kind. MISTAKE breaks ours on purpose:
# reads-before-the-wait, takes-the-filter-first, keeps-what-failed or refuses-everything. And
# skips-after-a-failure breaks Go's.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../.."
if [[ "$1" == classified ]]; then
  : "${POSTGRES_DSN:?names a disposable server}"
else
  : "${BITMAGNET_PROCESSOR_TEST_DATABASE_URL:?names a migrated database}"
fi

# Cargo and Go build what has changed, so neither is ever stale.
driver="$(cd bitmagnet-rs && cargo test -p bitmagnet-blocking --test shared_filter_drive --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "shared_filter_drive") | .executable // empty')"
if [[ "$1" == go || "$1" == classified ]]; then
  SPOCK_DRIVE_GO="$(mktemp)"
  export SPOCK_DRIVE_GO
  trap 'rm -f "$SPOCK_DRIVE_GO"' EXIT
  go test -tags integration -c -o "$SPOCK_DRIVE_GO" ./internal/blocking >&2
fi
if [[ "$1" == classified ]]; then
  SHARED_FILTER_OBSERVER="$driver" SPOCK_DRIVE_FILTER=classified \
    "$SPOCK_DRIVE_GO" -test.run '^TestClassifiedFilterDriver$'
else
  SPOCK_DRIVE_FILTER="$*" "$driver"
fi
