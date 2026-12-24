#!/usr/bin/env bash
# Takes the steps `spock test` picks from dht_loop.spock with the real loop that takes every datagram
# of the DHT, on a scripted socket and a paused clock. The arguments are the model's constants.
#
#   drive-dht-loop.sh places=2 refusals=2 queries=12 glitches=12 gone_after=5 \
#     [bug=NAME]    # breaks it on purpose. The tests at the end of the spec have the names.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"

# Cargo builds what has changed, so this is never an old loop.
driver="$(cargo test -p bitmagnet-dht --lib --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "bitmagnet_dht") | .executable // empty')"

# The test harness prints to stdout too, which spock reads.
exec 3>&1 1>&2
SPOCK_DRIVE_REPLIES=/dev/fd/3 SPOCK_DRIVE_DHT_LOOP="$*" \
  exec "$driver" --exact dht_concurrent_supervisor::drive::drive --nocapture
