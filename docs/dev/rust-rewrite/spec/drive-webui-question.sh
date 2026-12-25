#!/usr/bin/env bash
# Takes the steps `spock test` picks from webui_question.spock with the web app's real client, in a
# page without a browser. It needs `pnpm install` in webui-react.
#
#   drive-webui-question.sh [BUG]   # breaks it on purpose, see the end of the spec
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../../../webui-react"
# spock limits the address space of a driver. Node would reserve gigabytes of it for WebAssembly, which
# its `fetch` loads.
exec node --disable-wasm-trap-handler scripts/drive.mjs "$@"
