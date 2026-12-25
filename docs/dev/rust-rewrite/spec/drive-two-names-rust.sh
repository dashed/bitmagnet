#!/usr/bin/env bash
# Takes the steps `spock test` picks from torrent_two_names.spock with the real triage, the real save
# and the real list of blocked hashes of the Rust crawler. BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL
# names a migrated database that nothing uses at the moment. The driver works in a copy of it, and
# drops the copy. Nodes and peers are in the driver, and nothing of it touches the network.
#
#   drive-two-names-rust.sh right | refuses-everything | MISTAKE    # break it on purpose
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"
: "${BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL:?names a migrated database}"

# Cargo builds what has changed, so this is never a stale crawler.
driver="$(cargo test -p bitmagnet-dht-crawler --test save_pg --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "save_pg") | .executable // empty')"

# The test harness prints to stdout too, which spock reads.
exec 3>&1 1>&2
SPOCK_DRIVE_REPLIES=/dev/fd/3 SPOCK_DRIVE_TWO_NAMES="$1" \
  exec "$driver" --ignored --exact two_names::drive --nocapture
