#!/usr/bin/env bash
# Gets what the proofs need besides the pinned slean toolchain, all of it at pinned versions.
#
#   tools.sh translator   Charon and Aeneas, which turn Rust into Lean, and the compiler that Charon reads with
#   tools.sh libraries    Mathlib's pinned cache and Aeneas rebuilt from its pinned source with slean
#
# Everything goes to .tools and .lake beside this script. Of the downloads and builds,
# .tools/downloads, .tools/mathlib, and .tools/slean-aeneas-build are worth keeping between runs.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"

release=nightly-2026.12.23-6aaefc2 # as in lakefile.toml
translator=cbbae7f09a6f5d4c32faf0f6a6ab62ab0b249f576a09bab44f4c0368f964b2dc
mathlib=a56d421d0ebde5d19da74a1b05d3a2c3a1254eeb8da7b4fc7e1fe3482915beba # of the list of all checksums
rust=nightly-2026-11-25 # what this Charon is built for

# download NAME SHA256: into .tools/downloads, once
download() {
  local file=".tools/downloads/$2.tar.gz"
  if [ ! -f "$file" ]; then
    mkdir -p .tools/downloads
    curl --fail --silent --show-error --location --retry 3 --output "$file.part" \
      "https://github.com/AeneasVerif/aeneas/releases/download/$release/$1.tar.gz"
    echo "$2  $file.part" | sha256sum --check --quiet
    mv "$file.part" "$file"
  fi
  echo "$2  $file" | sha256sum --check --quiet
}

case "${1:-}" in
  translator)
    download aeneas-linux-x86_64 "$translator"
    rm -rf .tools/aeneas
    mkdir -p .tools/aeneas
    tar --extract --gzip --file ".tools/downloads/$translator.tar.gz" --directory .tools/aeneas
    # Leaves a toolchain that is complete already as it is.
    parts="$(rustup component list --toolchain "$rust" --installed 2>/dev/null || true)"
    if ! grep --quiet '^rustc-dev' <<<"$parts" || ! grep --quiet '^rust-src' <<<"$parts" ||
      ! grep --quiet '^llvm-tools' <<<"$parts"; then
      rustup toolchain install "$rust" --profile minimal --no-self-update \
        --component rustc-dev,llvm-tools,rust-src
    fi
    ;;
  libraries)
    python3 -B ../bitmagnet-lean/toolchain.py check --project "$PWD"
    lake_bin="${LAKE:-lake}"
    export MATHLIB_CACHE_DIR="$PWD/.tools/mathlib"
    # If this is set, Aeneas's lakefile takes other options than its pinned build uses, and Lake
    # rightly says that the compiled library is out of date.
    unset CI
    library=.lake/packages/aeneas/backends/lean
    "$lake_bin" env true # clones the packages of lake-manifest.json
    # Only the parts of Mathlib and Batteries that Aeneas and the proofs here import.
    mapfile -t modules < <(
      grep --recursive --no-filename --only-matching --perl-regexp --include='*.lean' \
        '^\s*(public )?(meta )?import (all )?\K(Mathlib|Batteries)\.[\w.]+' \
        "$library/Aeneas" "$library/AeneasMeta" $(awk '!/^#/ && NF { print $2 }' crates.txt) | sort --unique
    )
    "$lake_bin" exe cache get "${modules[@]}"
    have="$(cd .tools/mathlib && LC_ALL=C && sha256sum -- *.ltar | sha256sum | cut --delimiter ' ' --fields 1)"
    if [ "$have" != "$mathlib" ]; then
      echo "The compiled Mathlib is not the pinned one, but $have." >&2
      echo "That is right after a new import of Mathlib. Else remove .tools/mathlib, and try again." >&2
      exit 1
    fi

    # Isolate the slean-rebuilt Aeneas artifacts by compiler pin, platform, and dependency pins.
    # Official Lean prebuilt Aeneas artifacts are incompatible with slean and are never fetched.
    pin_stamp="$(python3 -B ../bitmagnet-lean/toolchain.py pin-env | grep -E '^(compiler|tag|commit|platform|sha256)=' | tr '\n' ' ')"
    dep_stamp="manifest=$(sha256sum lake-manifest.json | cut -d' ' -f1) lakefile=$(sha256sum lakefile.toml | cut -d' ' -f1)"
    want_stamp="${pin_stamp}${dep_stamp}"
    build_dir="$library/.lake/build"
    cache_dir=".tools/slean-aeneas-build"
    stamp_name=".slean-aeneas-stamp"

    if [ -f "$build_dir/$stamp_name" ] && [ "$(cat "$build_dir/$stamp_name")" = "$want_stamp" ] &&
      "$lake_bin" build --no-build Aeneas >/dev/null 2>&1; then
      echo "Reusing verified local slean Aeneas build ($want_stamp)"
    elif [ -f "$cache_dir/$stamp_name" ] && [ "$(cat "$cache_dir/$stamp_name")" = "$want_stamp" ]; then
      echo "Restoring cached slean Aeneas build ($want_stamp)"
      rm -rf "$build_dir"
      mkdir -p "$(dirname "$build_dir")"
      cp -a "$cache_dir" "$build_dir"
      if ! "$lake_bin" build --no-build Aeneas >/dev/null 2>&1; then
        echo "Cached slean Aeneas build was out of date; rebuilding from pinned source" >&2
        rm -rf "$build_dir" "$cache_dir"
        "$lake_bin" build Aeneas
        "$lake_bin" build --no-build Aeneas
        printf '%s\n' "$want_stamp" > "$build_dir/$stamp_name"
        mkdir -p .tools
        cp -a "$build_dir" "$cache_dir"
      fi
    else
      echo "Building Aeneas from pinned source with slean ($want_stamp)"
      rm -rf "$build_dir" "$cache_dir"
      "$lake_bin" build Aeneas
      "$lake_bin" build --no-build Aeneas
      printf '%s\n' "$want_stamp" > "$build_dir/$stamp_name"
      mkdir -p .tools
      cp -a "$build_dir" "$cache_dir"
    fi
    ;;
  *)
    sed -n '2,8s/^# \{0,1\}//p' "${BASH_SOURCE[0]}" >&2
    exit 64
    ;;
esac
