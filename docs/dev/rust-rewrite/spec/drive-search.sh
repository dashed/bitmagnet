#!/usr/bin/env bash
# Takes the steps `spock test` picks from search_route.spock with the real torrent search, on
# PostgreSQL. BITMAGNET_SEARCH_TEST_DATABASE_URL names a migrated database, which the driver
# copies. Nothing else may be connected to it at that moment.
#
#   drive-search.sh requests=a,b budget=N route=N turn=N check=N slots=N ... [bug=NAME]
#
# See the tests in the spec.
set -euo pipefail

spec="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$spec/../../../../bitmagnet-rs"
: "${BITMAGNET_SEARCH_TEST_DATABASE_URL:?names a migrated database}"

# Cargo builds what has changed, so this is never a stale service.
driver="$(cargo test -p bitmagnet-service --lib --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "bitmagnet_service") | .executable // empty')"

run=("$driver" --ignored --exact search_drive::drive --nocapture)
# In CI it goes on record as an ignored test that ran.
[[ -z "${CAMPAIGNS:-}" ]] || run=("$spec/ran.sh" "${run[@]}")

# The test harness prints to stdout too, which spock reads.
exec 3>&1 1>&2
SPOCK_DRIVE_REPLIES=/dev/fd/3 SPOCK_DRIVE_SEARCH="$*" exec "${run[@]}"
