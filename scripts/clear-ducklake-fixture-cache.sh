#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CACHE_DIR="$ROOT_DIR/target/ducklake-fixtures"

if [[ -d "$CACHE_DIR" ]]; then
  rm -rf "$CACHE_DIR"
fi
echo "Removed DuckLake fixture cache: $CACHE_DIR"
