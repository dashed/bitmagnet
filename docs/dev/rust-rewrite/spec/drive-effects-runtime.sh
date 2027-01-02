#!/usr/bin/env bash
# Drives the real bitmagnet-effects `EffectRuntime` for `spock test docs/dev/rust-rewrite/spec/effects_runtime.spock`.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"

bin="$(cargo test -p bitmagnet-effects --test effects_driver --no-run \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "effects_driver") | .executable // empty')"

exec env EFFECTS_SPOCK_DRIVE=1 "$bin" "$@"
