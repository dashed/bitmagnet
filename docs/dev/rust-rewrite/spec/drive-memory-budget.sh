#!/usr/bin/env bash
# Takes the steps `spock test` picks from dht_memory_budget.spock with the real budget that the Go crawler has for what
# peers send. The peers are in the driver, and nothing of it touches the network.
#
#   drive-memory-budget.sh right | refuses-everything | MISTAKE    # break it on purpose
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../.."

# `go test` would keep stdin and stdout, which spock talks to the driver on.
driver="$(mktemp)"
trap 'rm -f "$driver"' EXIT
go test -tags integration -c -o "$driver" ./internal/protocol/untrusted >&2
SPOCK_DRIVE_MEMORY_BUDGET="$1" "$driver" -test.run '^TestSpockDriveMemoryBudget$'
