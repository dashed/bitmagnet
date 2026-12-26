#!/usr/bin/env bash
# Takes the steps `spock test` picks from job_splits.spock with two real workers and the call of the
# crawler, on PostgreSQL. BITMAGNET_QUEUE_TEST_DATABASE_URL names a migrated database that nothing uses
# at the moment. The driver works in a copy of it, and drops the copy.
#
#   drive-job-splits.sh jobs=N copies=N [crawler]
#                       [settles-first | does-not-name-its-job | refuses-everything]    # break it on purpose
#
# N is the model's bound of that name.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"
: "${BITMAGNET_QUEUE_TEST_DATABASE_URL:?names a migrated database}"

# Cargo builds what has changed, so this is never stale code.
driver="$(cargo test -p bitmagnet-queue --test ensure_job --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "ensure_job") | .executable // empty')"

# The test harness prints to stdout too, which spock reads.
exec 3>&1 1>&2
SPOCK_DRIVE_REPLIES=/dev/fd/3 SPOCK_DRIVE_JOB_SPLITS="$*" \
  exec "$driver" --ignored --exact splits_drive::drive --nocapture
