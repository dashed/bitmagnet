#!/usr/bin/env bash
# Takes the steps `spock test` picks from import_stream.spock with the real Go importer.
# POSTGRES_DSN names a PostgreSQL server. The driver uses a database of its own there.
#
#   drive-go-importer.sh [notes-before-the-commit | drops-the-last-group]    # break it on purpose
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../.."
: "${POSTGRES_DSN:?names a PostgreSQL server}"

# `go test` would keep stdin and stdout, which spock talks to the driver on.
driver="$(mktemp)"
trap 'rm -f "$driver"' EXIT
go test -tags integration -c -o "$driver" ./internal/importer >&2
SPOCK_DRIVE="${1:-faithful}" "$driver" -test.run '^TestSpockDrive$'
