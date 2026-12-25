#!/usr/bin/env bash
# Takes the steps `spock test` picks from program_settings.spock with a real program: it sets
# variables and flags, and starts the program each time.
#
#   drive-program-settings.sh program=bitmagnet-parquet [bug=NAME]   # see the end of the spec
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"

[[ "$1" == program=* ]] || { echo "program=NAME comes first" >&2; exit 2; }
program="${1#program=}"
shift

# Cargo builds what has changed, so this is never an old program.
driver="$(cargo test -p "$program" --test settings_drive --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "settings_drive") | .executable // empty')"
exec "$driver" drive "$@"
