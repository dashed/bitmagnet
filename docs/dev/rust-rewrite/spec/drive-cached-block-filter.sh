#!/usr/bin/env bash
# Drives the real Rust `CachedBlockedTorrents` through `cached_block_filter.spock` via `spock test`.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"

driver="$(cargo test -p bitmagnet-dht-crawler --lib --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "bitmagnet_dht_crawler") | .executable // empty')"

exec 3>&1 1>&2
SPOCK_DRIVE_REPLIES=/dev/fd/3 SPOCK_DRIVE_CACHED_BLOCK_FILTER="$*" \
  exec "$driver" --exact cached_blocked_torrents::drive::drive --nocapture
