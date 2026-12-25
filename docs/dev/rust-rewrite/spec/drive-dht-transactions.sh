#!/usr/bin/env bash
# Takes the steps `spock test` picks from dht_transactions.spock with the real registry of the open
# queries, on a paused clock. The arguments are the model's constants.
#
#   drive-dht-transactions.sh queries=12 messages=16 timeout=2 ids=2 \
#     [slowest=N]   # an answer takes less than that, twice the timeout if nothing is said
#     [bug=NAME]    # breaks it on purpose. The tests at the end of the spec have the names.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"

# Cargo builds what has changed, so this is never an old registry.
driver="$(cargo test -p bitmagnet-dht --lib --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "bitmagnet_dht") | .executable // empty')"

# The test harness prints to stdout too, which spock reads.
exec 3>&1 1>&2
SPOCK_DRIVE_REPLIES=/dev/fd/3 SPOCK_DRIVE_DHT_TRANSACTIONS="$*" \
  exec "$driver" --exact transaction::drive::drive --nocapture
