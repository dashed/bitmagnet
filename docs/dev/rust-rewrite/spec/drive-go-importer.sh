#!/usr/bin/env bash
# Takes the steps `spock test` picks from import_stream.spock with the real Go importer.
# POSTGRES_DSN names a PostgreSQL server. The driver uses a database of its own there.
#
#   drive-go-importer.sh VARIANT    # break it on purpose: hands-over-with-the-lock (before #54),
#                                   # notes-before-the-commit (before #55), drops-the-last-group
#                                   # or refuses-everything
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../.."
: "${POSTGRES_DSN:?names a PostgreSQL server}"

# `go test` would keep stdin and stdout, which spock talks to the driver on.
driver="$(mktemp)"
trap 'rm -f "$driver"' EXIT
go test -tags integration -c -o "$driver" ./internal/importer >&2
SPOCK_DRIVE="${1:-faithful}" "$driver" -test.run '^TestSpockDrive$'
