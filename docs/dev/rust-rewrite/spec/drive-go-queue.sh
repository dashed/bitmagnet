#!/usr/bin/env bash
# Takes the steps `spock test` picks from queue_standby.spock with the real Go queue server.
# POSTGRES_DSN names a PostgreSQL server. The driver uses a database of its own there.
#
#   drive-go-queue.sh [short-lag | worker-without-a-lock]    # break it on purpose
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../.."
: "${POSTGRES_DSN:?names a PostgreSQL server}"

# `go test` would keep stdin and stdout, which spock talks to the driver on.
driver="$(mktemp)"
trap 'rm -f "$driver"' EXIT
go test -tags integration -c -o "$driver" ./internal/queue/server >&2
SPOCK_DRIVE="${1:-faithful}" "$driver" -test.run '^TestSpockDrive$'
