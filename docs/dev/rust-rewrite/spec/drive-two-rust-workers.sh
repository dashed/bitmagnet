#!/usr/bin/env bash
# Takes the steps `spock test` picks from stale_results.spock with two real sole Rust workers, on
# PostgreSQL. BITMAGNET_PROCESSOR_TEST_DATABASE_URL names a migrated database that nothing uses at
# the moment. The driver works in a copy of it, and drops the copy.
#
#   drive-two-rust-workers.sh MAX_RETRIES                 # the model's constant
#   drive-two-rust-workers.sh MAX_RETRIES busy            # broken: every torrent is always put back
#   drive-two-rust-workers.sh MAX_RETRIES is-cancelled    # broken: a refused value counts as a cancelled
#                                                         # statement, which isn't split
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"
: "${BITMAGNET_PROCESSOR_TEST_DATABASE_URL:?names a migrated database}"

# Cargo builds what has changed, so this is never a stale worker.
driver="$(cargo test -p bitmagnet-processor --test stale_drive --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "stale_drive") | .executable // empty')"
SPOCK_DRIVE_STALE="$*" exec "$driver"
