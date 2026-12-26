#!/usr/bin/env bash
# Takes the steps that `spock test` picks from the model of the limiters with the real ones of
# bitmagnet-dht. Nothing of it touches the network, and the driver moves the clock.
#
#   drive-dht.sh MODEL [BUG]    # see the tests in dht_limits.spock
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"

# Cargo builds what has changed, so this is never stale code.
driver="$(cargo test -p bitmagnet-dht --test dht_drive --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "dht_drive") | .executable // empty')"
exec "$driver" "$@"
