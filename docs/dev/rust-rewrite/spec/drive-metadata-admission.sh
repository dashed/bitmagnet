#!/usr/bin/env bash
# Takes the steps `spock test` picks from metadata_admission.spock with the crawler's real stage for metadata.
#
#   drive-metadata-admission.sh right   # or one that is broken on purpose, see the end of the spec
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"

# Cargo builds what has changed, so this is never an old crawler.
driver="$(cargo test -p bitmagnet-dht-crawler --lib --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "bitmagnet_dht_crawler") | .executable // empty')"

# The test harness prints to stdout too, which spock reads.
exec 3>&1 1>&2
SPOCK_DRIVE_REPLIES=/dev/fd/3 SPOCK_DRIVE_METADATA_ADMISSION="$1" \
  exec "$driver" --exact request_meta_info::drive::drive --nocapture
