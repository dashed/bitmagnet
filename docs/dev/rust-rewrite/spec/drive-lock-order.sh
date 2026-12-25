#!/usr/bin/env bash
# Takes the steps `spock test` picks from lock_order.spock with real transactions on PostgreSQL.
# BITMAGNET_PROCESSOR_TEST_DATABASE_URL names a migrated database that nothing uses at the moment. The
# driver works in a copy of it, and drops the copy.
#
#   drive-lock-order.sh p,q[,r] [MISTAKE]
#
# The first argument names the programs. MISTAKE breaks the driver's side on purpose:
# sorts-the-other-way or forgets-the-claim.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../.."
: "${BITMAGNET_PROCESSOR_TEST_DATABASE_URL:?names a migrated database}"

# Cargo builds what has changed, so the driver is never stale.
driver="$(cd bitmagnet-rs && cargo test -p bitmagnet-db --test lock_order_drive --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "lock_order_drive") | .executable // empty')"
SPOCK_DRIVE_LOCK_ORDER="$*" "$driver"
