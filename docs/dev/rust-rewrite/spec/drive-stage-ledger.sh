#!/usr/bin/env bash
# Takes the steps `spock test` picks from stage_ledger.spock with a real ledger of the crawler's
# stages. The arguments are the model's constants.
#
#   drive-stage-ledger.sh limit=2 size=2 [is=calm] [bug=NAME]   # breaks it on purpose, see the end of the spec
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"

# Cargo builds what has changed, so this is never an old ledger.
driver="$(cargo test -p bitmagnet-stage-ledger --lib --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "bitmagnet_stage_ledger") | .executable // empty')"

# The test harness prints to stdout too, which spock reads.
exec 3>&1 1>&2
SPOCK_DRIVE_REPLIES=/dev/fd/3 SPOCK_DRIVE_STAGE_LEDGER="$*" \
  exec "$driver" --exact drive::drive --nocapture
