#!/usr/bin/env bash
# Takes the steps `spock test` picks from program_settings.spock with the real bitmagnet-parquet: it
# sets variables and flags, and starts the program each time.
#
#   drive-parquet-settings.sh [bug=NAME]   # breaks it on purpose, see the end of the spec
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"

# Cargo builds what has changed, so this is never an old program.
driver="$(cargo test -p bitmagnet-parquet --test settings_drive --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "settings_drive") | .executable // empty')"
exec "$driver" drive "$@"
