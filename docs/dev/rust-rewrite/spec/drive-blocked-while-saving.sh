#!/usr/bin/env bash
# Takes the steps `spock test` picks from blocked_while_saving.spock with the real writer of the Rust
# crawler and the real deletion. BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL names a migrated database that
# nothing uses at the moment. The driver works in a copy of it, and drops the copy.
#
#   drive-blocked-while-saving.sh right | refuses-everything | MISTAKE    # break it on purpose
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"
: "${BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL:?names a migrated database}"

# Cargo builds what has changed, so this is never a stale crawler.
driver="$(cargo test -p bitmagnet-dht-crawler --test save_pg --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "save_pg") | .executable // empty')"

# The test harness prints to stdout too, which spock reads.
exec 3>&1 1>&2
SPOCK_DRIVE_REPLIES=/dev/fd/3 SPOCK_DRIVE_BLOCKED="$1" \
  exec "$driver" --ignored --exact blocked::drive --nocapture
