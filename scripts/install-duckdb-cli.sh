#!/usr/bin/env bash
set -euo pipefail

version="${DUCKDB_VERSION:-2.0.1}"
platform="${DUCKDB_PLATFORM:-linux-amd64}"
install_dir="${1:-${RUNNER_TEMP:-/tmp}/duckdb/bin}"
# DuckDB 2.0 names the CLI archive duckdb-cli-<platform>.tar.gz; 1.x releases
# used duckdb_cli-<platform>.zip, which DUCKDB_DOWNLOAD_URL can still point to.
url="${DUCKDB_DOWNLOAD_URL:-https://github.com/duckdb/duckdb/releases/download/v${version}/duckdb-cli-${platform}.tar.gz}"

tmp_dir="$(mktemp -d)"
trap 'rm -rf "$tmp_dir"' EXIT

mkdir -p "$install_dir"
mkdir "$tmp_dir/out"
if [[ "$url" == *.zip ]]; then
  curl -fsSL "$url" -o "$tmp_dir/duckdb.zip"
  unzip -q "$tmp_dir/duckdb.zip" -d "$tmp_dir/out"
else
  curl -fsSL "$url" -o "$tmp_dir/duckdb.tar.gz"
  tar -xzf "$tmp_dir/duckdb.tar.gz" -C "$tmp_dir/out"
fi
install -m 0755 "$tmp_dir/out/duckdb" "$install_dir/duckdb"

if [[ -n "${GITHUB_PATH:-}" ]]; then
  echo "$install_dir" >> "$GITHUB_PATH"
fi

"$install_dir/duckdb" -no-init --version
