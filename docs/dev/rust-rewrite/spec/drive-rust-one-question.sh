#!/usr/bin/env bash
# Takes the steps `spock test` picks from one_question.spock with the real lanes and workers of the DHT
# crawler in Rust, and a real table of nodes. The arguments are the model's constants. Each lane has room
# for one node.
#
#   drive-rust-one-question.sh workers=1 takes=2 \
#     [bug=NAME]    # breaks it on purpose. The tests at the end of the spec have the names.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"

# Cargo builds what has changed, so this is never an old crawler.
driver="$(cargo test -p bitmagnet-dht --lib --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "bitmagnet_dht") | .executable // empty')"

# The test harness prints to stdout too, which spock reads.
exec 3>&1 1>&2
SPOCK_DRIVE_REPLIES=/dev/fd/3 SPOCK_DRIVE_ONE_QUESTION="$*" \
  exec "$driver" --exact one_question_drive::drive --nocapture
