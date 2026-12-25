#!/usr/bin/env bash
# Takes the steps `spock test` picks from metadata_exchange.spock with the crawler's real requester, which asks a
# peer on this machine. The arguments are the model's constants, and `last` is how many bytes the last piece has.
#
#   drive-metadata-exchange.sh pieces=2 messages=6 last=1000 [bug=NAME]   # breaks it on purpose, see the end of the spec
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"

# Cargo builds what has changed, so this is never an old requester.
driver="$(cargo test -p bitmagnet-dht-crawler --lib --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "bitmagnet_dht_crawler") | .executable // empty')"

# The test harness prints to stdout too, which spock reads.
exec 3>&1 1>&2
SPOCK_DRIVE_REPLIES=/dev/fd/3 SPOCK_DRIVE_METADATA_EXCHANGE="$*" \
  exec "$driver" --exact peer_wire_meta_info_requester::drive::drive --nocapture
