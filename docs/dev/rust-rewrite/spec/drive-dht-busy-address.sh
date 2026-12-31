#!/usr/bin/env bash
# Takes the steps `spock test` picks from dht_busy_address.spock with the real
# DhtOutboundRateLimiter under a paused Tokio clock.
#
#   drive-dht-busy-address.sh LONGEST [BUG]
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"

driver="$(cargo test -p bitmagnet-dht --lib --no-run --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "bitmagnet_dht") | .executable // empty')"

# The test harness prints to stdout too, which spock reads.
exec 3>&1 1>&2
SPOCK_DRIVE_REPLIES=/dev/fd/3 SPOCK_DRIVE_DHT_BUSY_ADDRESS="$*" \
  exec "$driver" --exact rate_limit::drive::drive --nocapture
