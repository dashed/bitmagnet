#!/usr/bin/env bash
# Takes the steps `spock test` picks from crawler_stages.spock with the real stages of the DHT
# crawler, in memory. The arguments are the model's constants.
#
#   drive-crawler-stages.sh items=8 rescrape=5 known=6 blocked=7 queue=1 back=1 inflight=1 batch=1 \
#     peers=1 [bug=NAME]    # breaks it on purpose. The tests at the end of the spec have the names.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"

# Cargo builds what has changed, so this is never an old crawler.
driver="$(cargo test -p bitmagnet-dht-crawler --lib --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "bitmagnet_dht_crawler") | .executable // empty')"

# The test harness prints to stdout too, which spock reads.
exec 3>&1 1>&2
SPOCK_DRIVE_REPLIES=/dev/fd/3 SPOCK_DRIVE_CRAWLER_STAGES="$*" \
  exec "$driver" --exact pipeline_supervisor::crawler_stages_drive::drive --nocapture
