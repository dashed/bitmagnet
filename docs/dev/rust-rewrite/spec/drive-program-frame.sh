#!/usr/bin/env bash
# Takes the steps `spock test` picks from program_frame.spock with the real frame of a program, on a
# paused clock. The arguments are the model's constants.
#
#   drive-program-frame.sh start=2 finish=2 count=1 last=2 http=1 horizon=8 closers=2 signals=3 \
#     asks=2 [bug=NAME]    # breaks it on purpose. The tests at the end of the spec have the names.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"

# Cargo builds what has changed, so this is never an old frame.
driver="$(cargo test -p bitmagnet-program --lib --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "bitmagnet_program") | .executable // empty')"

# The test harness prints to stdout too, which spock reads.
exec 3>&1 1>&2
SPOCK_DRIVE_REPLIES=/dev/fd/3 SPOCK_DRIVE_PROGRAM_FRAME="$*" \
  exec "$driver" --exact drive::drive --nocapture
