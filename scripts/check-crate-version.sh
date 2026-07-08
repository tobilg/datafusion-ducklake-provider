#!/usr/bin/env bash
set -euo pipefail

if [[ "$#" -ne 2 ]]; then
  echo "usage: scripts/check-crate-version.sh <crate> <version>" >&2
  exit 2
fi

crate="$1"
version="$2"
tmp="$(mktemp "${TMPDIR:-/tmp}/ducklake-crate-version.XXXXXX")"
trap 'rm -f "$tmp"' EXIT

http_code="$(
  curl -sS \
    -A "datafusion-ducklake release check" \
    -o "$tmp" \
    -w "%{http_code}" \
    "https://crates.io/api/v1/crates/${crate}/${version}"
)"

case "$http_code" in
  200)
    exit 0
    ;;
  404)
    exit 1
    ;;
  *)
    echo "crates.io lookup for ${crate} ${version} failed with HTTP ${http_code}" >&2
    cat "$tmp" >&2 || true
    exit 2
    ;;
esac
