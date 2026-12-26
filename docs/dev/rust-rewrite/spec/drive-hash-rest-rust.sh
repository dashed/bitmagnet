#!/usr/bin/env bash
# Takes the steps `spock test` picks from hash_rest.spock with the part of the Rust crawler that chooses the hashes of a
# sample, and with its memory of failed lookups. The driver says what time it is, what a node sends and how a lookup ends.
#
#   drive-hash-rest-rust.sh right | MISTAKE    # break it on purpose, see the end of the spec
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"

# Cargo builds what has changed, so this is never an old crawler.
driver="$(cargo test -p bitmagnet-dht --lib --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "bitmagnet_dht") | .executable // empty')"

# The test harness prints to stdout too, which spock reads.
exec 3>&1 1>&2
SPOCK_DRIVE_REPLIES=/dev/fd/3 SPOCK_DRIVE_HASH_REST="$1" \
  exec "$driver" --exact dht_tried_info_hashes::drive::drive --nocapture
