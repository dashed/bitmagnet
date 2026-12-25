#!/usr/bin/env bash
# Takes the steps `spock test` picks from health.spock with the real health check, on
# PostgreSQL. BITMAGNET_SEARCH_TEST_DATABASE_URL names a database on the server to ask. The
# driver uses that server's own database "postgres", and writes nothing.
#
#   drive-health.sh peers=a,b every=N limit=N peer_limit=N faults=N can_end=BOOL most=N
#
# See the tests in the spec.
set -euo pipefail

spec="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$spec/../../../../bitmagnet-rs"
: "${BITMAGNET_SEARCH_TEST_DATABASE_URL:?names a database on the server to ask}"

# Cargo builds what has changed, so this is never a stale program.
driver="$(cargo test -p bitmagnet-service --lib --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "bitmagnet_service") | .executable // empty')"

run=("$driver" --ignored --exact health::drive::drive --nocapture)
# In CI it goes on record as an ignored test that ran.
[[ -z "${CAMPAIGNS:-}" ]] || run=("$spec/ran.sh" "${run[@]}")

# The test harness prints to stdout too, which spock reads.
exec 3>&1 1>&2
SPOCK_DRIVE_REPLIES=/dev/fd/3 SPOCK_DRIVE_HEALTH="$*" exec "${run[@]}"
