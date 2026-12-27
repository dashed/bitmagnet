#!/usr/bin/env bash
# Takes the steps `spock test` picks from import_saves.spock with the real importer, on PostgreSQL.
# BITMAGNET_IMPORTER_TEST_DATABASE_URL names a migrated database that nothing uses at the moment. The
# driver works in a copy of it, and drops the copy.
#
#   drive-import-saves.sh lines=N faults=N [client-leaves]
#                         [refuses-everything | takes-silence-for-success |
#                          takes-success-for-silence]    # break it on purpose
#
# N is the model's bound of that name. With client-leaves, a client that stops waiting
# for its answer takes the place of a read error in the breaks step.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"
: "${BITMAGNET_IMPORTER_TEST_DATABASE_URL:?names a migrated database}"

# Cargo builds what has changed, so this is never a stale importer.
driver="$(cargo test -p bitmagnet-importer --test import_pg --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "import_pg") | .executable // empty')"

# The test harness prints to stdout too, which spock reads.
exec 3>&1 1>&2
SPOCK_DRIVE_REPLIES=/dev/fd/3 SPOCK_DRIVE_IMPORT_SAVES="$*" \
  exec "$driver" --ignored --exact drive::drive --nocapture
