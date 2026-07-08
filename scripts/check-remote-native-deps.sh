#!/usr/bin/env bash
set -euo pipefail

# Remote-only builds should use Postgres and Quack client transports without
# embedding DuckDB or SQLite catalog drivers.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

forbidden_deps=(
  duckdb
  libduckdb-sys
  rusqlite
  libsqlite3-sys
)

check_package() {
  local package="$1"
  local tree_file
  tree_file="$(mktemp "${TMPDIR:-/tmp}/ducklake-${package}-remote-tree.XXXXXX")"
  trap 'rm -f "$tree_file"' RETURN

  cargo tree -p "$package" --no-default-features --features remote --edges normal >"$tree_file"

  local failed=0
  for dep in "${forbidden_deps[@]}"; do
    if grep -E "(^|[[:space:]])${dep} v[0-9]" "$tree_file" >/dev/null; then
      echo "remote-only dependency check failed for $package: found $dep" >&2
      grep -E "(^|[[:space:]])${dep} v[0-9]" "$tree_file" >&2
      failed=1
    fi
  done

  if [[ "$failed" -ne 0 ]]; then
    return 1
  fi

  echo "remote-only dependency check passed for $package"
}

check_package ducklake-storage
check_package datafusion-ducklake-provider
