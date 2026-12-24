#!/usr/bin/env bash
# Translates the crates in crates.txt from Rust to Lean, into FOLDER/Translated.lean.
#
#   translate.sh           writes the files
#   translate.sh --check   changes nothing, and fails if a file here is not what the translation gives
#
# Both fail if a function of a crate is not in its translation, but for the one that crates.txt names.
#
# A translation counts only once Lean has compiled it, as `campaigns.py proofs` does. Aeneas can report success
# for code that Lean refuses, and --check only compares.
#
# Needs `tools.sh translator`.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"

here=$PWD
tools=$here/.tools/aeneas
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
unset RUSTUP_TOOLCHAIN # Charon takes its own
status=0
./complete.py controls

while read -r crate folder without; do
  left_out="${without%=*}" # `Ledger::new=with_limit`
  options=()
  if [ -n "$without" ]; then
    # Charon can't name the type here, so this would leave out another type's `new` too. complete.py sees that.
    options=(--exclude "${crate//-/_}::_::${left_out##*::}" --start-from "${crate//-/_}::_::${without#*=}")
  fi
  # From the public functions on, all that they call. The derived `Debug` is left out: that of a type which
  # contains itself does not compile in Lean, and no theorem could be about a function that calls it.
  (cd ../bitmagnet-rs && "$tools/charon" cargo --preset=aeneas --start-from-pub \
    --exclude '{impl core::fmt::Debug for _}' "${options[@]}" --dest-file "$scratch/$folder.llbc" -- \
    --package "$crate" --locked)
  "$tools/aeneas" -backend lean -no-progress-bar -dest "$scratch/$folder" "$scratch/$folder.llbc"
  files=("$scratch/$folder"/*.lean)
  if [ "${#files[@]}" != 1 ]; then
    echo "$crate: Aeneas wrote ${#files[@]} files, not one" >&2
    exit 1
  fi
  # shellcheck disable=SC2086 # No third word is no argument.
  ./complete.py "$crate" "${files[0]}" $left_out || status=1
  if [ "${1:-}" != --check ]; then
    mkdir -p "$folder"
    cp "${files[0]}" "$folder/Translated.lean"
  elif ! diff --unified "$folder/Translated.lean" "${files[0]}"; then
    echo "$folder/Translated.lean is not the translation of $crate. Run bitmagnet-proofs/translate.sh" >&2
    status=1
  fi
done < <(awk '!/^#/ && NF' crates.txt)
exit "$status"
