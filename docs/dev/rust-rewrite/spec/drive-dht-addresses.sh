#!/usr/bin/env bash
# Takes the steps `spock test` picks from dht_addresses.spock with the real runtime, worker, table and connections.
#
#   drive-dht-addresses.sh [BUG]    # BUG breaks it on purpose. The tests at the end of the spec have the names.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"

# Cargo builds what has changed, so this is never old code.
driver="$(cargo test -p bitmagnet-dht --lib --no-run --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "bitmagnet_dht") | .executable // empty')"

# The test harness prints to stdout too, which spock reads.
exec 3>&1 1>&2
SPOCK_DRIVE_REPLIES=/dev/fd/3 SPOCK_DRIVE_DHT_ADDRESSES="$*" \
  exec "$driver" --exact outbound::drive::drive --nocapture
