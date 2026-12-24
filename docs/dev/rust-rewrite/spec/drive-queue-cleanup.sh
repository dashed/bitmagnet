#!/usr/bin/env bash
# Takes the steps `spock test` picks from queue_cleanup.spock with the real cleaners of Go and Rust, on
# one PostgreSQL database. POSTGRES_DSN names a PostgreSQL server. The driver uses a database of its
# own there.
#
#   drive-queue-cleanup.sh sweeps=N jobs=none|always [MISTAKE]
#
# N is the model's MOST_SWEEPS. `jobs` is what the worker with the Rust cleaner finds. MISTAKE breaks
# the sweeps of both in the database, or never starts the Rust cleaner: deletes-nothing,
# ignores-the-status, deletes-at-the-cutoff or nobody-runs-rust.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../.."
: "${POSTGRES_DSN:?names a PostgreSQL server}"

# Cargo builds what has changed, so this is never a stale cleaner.
cleaner="$(cd bitmagnet-rs && cargo test -p bitmagnet-queue --test cleanup_drive --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "cleanup_drive") | .executable // empty')"

# `go test` would keep stdin and stdout, which spock talks to the driver on.
driver="$(mktemp)"
trap 'rm -f "$driver"' EXIT
go test -tags integration -c -o "$driver" ./internal/queue/server >&2
SPOCK_DRIVE_CLEANUP_RUST="$cleaner" SPOCK_DRIVE_CLEANUP="$*" "$driver" -test.run '^TestSpockDriveCleanup$'
