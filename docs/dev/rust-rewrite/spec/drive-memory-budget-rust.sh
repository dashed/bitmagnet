#!/usr/bin/env bash
# Takes the steps `spock test` picks from dht_memory_budget.spock with the real budget that the Rust crawler has for
# what peers send. The peers are in the driver, and nothing of it touches the network.
#
#   drive-memory-budget-rust.sh right | refuses-everything | MISTAKE    # break it on purpose
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"

# Cargo builds what has changed, so this is never an old budget.
driver="$(cargo test -p bitmagnet-dht-crawler --lib --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "bitmagnet_dht_crawler") | .executable // empty')"

# The test harness prints to stdout too, which spock reads.
exec 3>&1 1>&2
SPOCK_DRIVE_REPLIES=/dev/fd/3 SPOCK_DRIVE_MEMORY_BUDGET="$1" \
  exec "$driver" --exact budget::drive::drive --nocapture
