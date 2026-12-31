#!/usr/bin/env bash
# Takes the steps `spock test` picks from dht_closer_nodes.spock with a real lookup of the Rust
# crawler. The nodes that it asks are in the driver, and nothing of it touches the network.
#
#   drive-closer-nodes-rust.sh more=N [distances-from-the-first | never-asks]   # broken on purpose
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"

# Cargo builds what has changed, so this is never an old crawler.
driver="$(cargo test -p bitmagnet-dht-crawler --lib --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "bitmagnet_dht_crawler") | .executable // empty')"

# The test harness prints to stdout too, which spock reads.
exec 3>&1 1>&2
SPOCK_DRIVE_REPLIES=/dev/fd/3 SPOCK_DRIVE_CLOSER_NODES="$*" \
  exec "$driver" --exact get_peers::closer_nodes_drive::drive --nocapture
