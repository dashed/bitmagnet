#!/usr/bin/env bash
# Takes the steps `spock test` picks from ensure_job.spock with the real ensure_jobs_after_commit and
# the real queue, on PostgreSQL. BITMAGNET_QUEUE_TEST_DATABASE_URL names a migrated database that
# nothing uses at the moment. The driver works in a copy of it, and drops the copy.
#
#   drive-ensure-job.sh calls=N give-backs=N faults=N failures=N [splits] [go] [go-callers]
#                       [inserts-only | asks-for-nothing]    # break it on purpose
#
# N is the model's bound of that name. With `splits`, a transaction asks for a job for each torrent.
# With `go`, Go's real queue server runs the jobs. It puts nothing back. With `go-callers`, the
# transactions are Go's too, and ask with the real EnsureJobsAfterCommit.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../.."
: "${BITMAGNET_QUEUE_TEST_DATABASE_URL:?names a migrated database}"

# Cargo and Go build what has changed, so this is never stale code.
driver="$(cd bitmagnet-rs && cargo test -p bitmagnet-queue --test ensure_job --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "ensure_job") | .executable // empty')"
programs="$(mktemp -d)"
trap 'rm -rf "$programs"' EXIT
if [[ " $* " == *" go "* ]]; then
  export SPOCK_DRIVE_GO_WORKER="$programs/worker"
  go test -tags integration -c -o "$SPOCK_DRIVE_GO_WORKER" ./internal/queue/server >&2
fi
if [[ " $* " == *" go-callers "* ]]; then
  export SPOCK_DRIVE_GO_CALLER="$programs/caller"
  go test -tags integration -c -o "$SPOCK_DRIVE_GO_CALLER" ./internal/queue >&2
fi

# The test harness prints to stdout too, which spock reads.
exec 3>&1 1>&2
SPOCK_DRIVE_REPLIES=/dev/fd/3 SPOCK_DRIVE_ENSURE_JOB="$*" \
  "$driver" --ignored --exact drive::drive --nocapture
