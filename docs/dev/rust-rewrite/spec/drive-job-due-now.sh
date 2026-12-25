#!/usr/bin/env bash
# Takes the steps `spock test` picks from job_due_now.spock with the real ensure_jobs_due_now, the
# crawler's ensure_jobs_after_commit and the real queue, on PostgreSQL.
# BITMAGNET_QUEUE_TEST_DATABASE_URL names a migrated database that nothing uses at the moment. The
# driver works in a copy of it, and drops the copy.
#
#   drive-job-due-now.sh failures=N [go-crawler]
#                        [pulls-first | pulls-afterwards | does-not-pull | refuses]  # break it
#
# N is the model's bound of that name. With `go-crawler`, the crawler calls Go's EnsureJobsAfterCommit.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../.."
: "${BITMAGNET_QUEUE_TEST_DATABASE_URL:?names a migrated database}"

# Cargo and Go build what has changed, so this is never stale code.
driver="$(cd bitmagnet-rs && cargo test -p bitmagnet-queue --test ensure_job --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "ensure_job") | .executable // empty')"
programs="$(mktemp -d)"
trap 'rm -rf "$programs"' EXIT
if [[ " $* " == *" go-crawler "* ]]; then
  export SPOCK_DRIVE_GO_CALLER="$programs/caller"
  go test -tags integration -c -o "$SPOCK_DRIVE_GO_CALLER" ./internal/queue >&2
fi

# The test harness prints to stdout too, which spock reads.
exec 3>&1 1>&2
SPOCK_DRIVE_REPLIES=/dev/fd/3 SPOCK_DRIVE_JOB_DUE_NOW="$*" \
  "$driver" --ignored --exact due_drive::drive --nocapture
