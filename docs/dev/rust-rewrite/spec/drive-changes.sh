#!/usr/bin/env bash
# Takes the steps `spock test` picks from user_changes.spock with the real changes of the web app
# and the real sole worker, on PostgreSQL. BITMAGNET_PROCESSOR_TEST_DATABASE_URL names a migrated
# database that nothing uses at the moment. The driver works in a copy of it, and drops the copy.
#
# The arguments are in the tests of the spec.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"
: "${BITMAGNET_PROCESSOR_TEST_DATABASE_URL:?names a migrated database}"

# Cargo builds what has changed, so these are never stale functions.
driver="$(cargo test -p bitmagnet-graphql --test changes_drive --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "changes_drive") | .executable // empty')"
SPOCK_DRIVE_CHANGES="$*" exec "$driver"
