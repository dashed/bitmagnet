#!/usr/bin/env bash
# Takes the steps `spock test` picks from crawler_save.spock with the real crawler's worker and
# writer, on PostgreSQL. BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL names a migrated database that
# nothing uses at the moment. The driver works in a copy of it, and drops the copy.
#
#   drive-crawler-save.sh saves=N requests=N faults=N failures=N [splits]
#                         [fails-the-batch | saves-nothing | takes-silence-for-success |
#                          takes-success-for-silence |
#                          goes-on-without-an-answer]    # break it on purpose
#
# N is the model's bound of that name. With `splits`, 100 torrents stand for each of the model's.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"
: "${BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL:?names a migrated database}"

# Cargo builds what has changed, so this is never a stale crawler.
driver="$(cargo test -p bitmagnet-dht-crawler --test save_pg --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "save_pg") | .executable // empty')"

# The test harness prints to stdout too, which spock reads.
exec 3>&1 1>&2
SPOCK_DRIVE_REPLIES=/dev/fd/3 SPOCK_DRIVE_CRAWLER_SAVE="$*" \
  exec "$driver" --ignored --exact drive::drive --nocapture
