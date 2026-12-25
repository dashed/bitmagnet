#!/usr/bin/env bash
# Takes the steps `spock test` picks from torrent_two_names.spock with the real triage, the real save and the real list
# of blocked hashes of the Go crawler. POSTGRES_DSN names a PostgreSQL server. The driver uses a database of its own
# there. Nodes and peers are in the driver, and nothing of it touches the network.
#
#   drive-two-names.sh right | refuses-everything | MISTAKE    # break it on purpose
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../.."
: "${POSTGRES_DSN:?names a PostgreSQL server}"

# `go test` would keep stdin and stdout, which spock talks to the driver on.
driver="$(mktemp)"
trap 'rm -f "$driver"' EXIT
go test -tags integration -c -o "$driver" ./internal/dhtcrawler >&2
SPOCK_DRIVE_TWO_NAMES="$1" "$driver" -test.run '^TestSpockDriveTwoNames$'
