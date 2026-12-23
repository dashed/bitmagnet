#!/usr/bin/env bash
# Takes the steps `spock test` picks from index_follow.spock with the real follower of a search
# index, on PostgreSQL. BITMAGNET_SEARCH_TEST_DATABASE_URL names a migrated database, which the
# driver copies. Nothing else may be connected to it at that moment.
#
#   drive-index-follower.sh index=main|path torrents=N .. [bug=NAME]    # see the tests in the spec
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"
: "${BITMAGNET_SEARCH_TEST_DATABASE_URL:?names a migrated database}"

# Cargo builds what has changed, so this is never a stale follower.
driver="$(cargo test -p bitmagnet-search --test follow_drive --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "follow_drive") | .executable // empty')"
exec "$driver" drive "$@"
