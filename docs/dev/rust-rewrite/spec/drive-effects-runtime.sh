#!/usr/bin/env bash
# Drives the real bitmagnet-effects `EffectRuntime` for `spock test docs/dev/rust-rewrite/spec/effects_runtime.spock`.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../bitmagnet-rs"

bin="$(cargo build --quiet -p bitmagnet-effects --bin effects-driver \
  --message-format=json-render-diagnostics |
  jq -er 'select(.target.name == "effects-driver") | .executable // empty')"

exec "$bin" "$@"
