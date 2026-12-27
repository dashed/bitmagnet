#!/usr/bin/env bash
# Takes the steps `spock test` picks from both_workers.spock, same_torrent.spock or
# expired_jobs.spock, with the real Go queue server and the real Rust worker, on one PostgreSQL
# database.
# POSTGRES_DSN names a PostgreSQL server. The driver uses a database of its own there.
#
#   drive-both-workers.sh [beside-go | sole | priorities | same-torrent | expired] [MISTAKE]
#
# It starts with the worker beside Go, or with Go off and the worker sole, or takes the steps of
# same_torrent.spock or expired_jobs.spock. MISTAKE misconfigures one of them: short-lag,
# high-priority-bound, forgets-refusals, ignores-sole or ignores-off.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../.."
: "${POSTGRES_DSN:?names a PostgreSQL server}"

# Cargo builds what has changed, so this is never a stale worker.
worker="$(cd bitmagnet-rs && cargo test -p bitmagnet-processor --test worker_pg --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "worker_pg") | .executable // empty')"

# `go test` would keep stdin and stdout, which spock talks to the driver on.
driver="$(mktemp)"
trap 'rm -f "$driver"' EXIT
go test -tags integration -c -o "$driver" ./internal/queue/server >&2
SPOCK_DRIVE_RUST="$worker" SPOCK_DRIVE_BOTH="${1:-beside-go}" SPOCK_DRIVE_BOTH_MISTAKE="${2:-}" \
  "$driver" -test.run '^TestSpockDriveBoth$'
