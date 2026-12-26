#!/usr/bin/env bash
# Takes the steps `spock test` picks from path_pages.spock with the real path index, or the real
# main index, in memory.
#
#   drive-path-pages.sh [index=main] page=N changes=N [others=N] [ascending=FIELD|descending=FIELD] \
#       [bug=by_place|bug=by_last_update]
#
# See the tests in the spec.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"

# Cargo builds what has changed, so this is never a stale index.
driver="$(cargo test -p bitmagnet-search --test pages_drive --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "pages_drive") | .executable // empty')"
exec "$driver" drive "$@"
