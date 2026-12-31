#!/usr/bin/env bash
# Drives the real Rust `NodeHandover` through `node_handover.spock` via `spock test`.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"

driver="$(cargo test -p bitmagnet-dht --lib --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "bitmagnet_dht") | .executable // empty')"

exec 3>&1 1>&2
SPOCK_DRIVE_REPLIES=/dev/fd/3 SPOCK_DRIVE_NODE_HANDOVER="$*" \
  exec "$driver" --exact node_handover::drive::drive --nocapture
