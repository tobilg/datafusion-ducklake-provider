#!/usr/bin/env bash
set -euo pipefail

version="${DUCKDB_VERSION:-2.0.1}"
platform="${DUCKDB_PLATFORM:-linux-amd64}"
install_dir="${1:-${RUNNER_TEMP:-/tmp}/duckdb/bin}"
url="${DUCKDB_DOWNLOAD_URL:-https://github.com/duckdb/duckdb/releases/download/v${version}/duckdb_cli-${platform}.zip}"

tmp_dir="$(mktemp -d)"
trap 'rm -rf "$tmp_dir"' EXIT

mkdir -p "$install_dir"
curl -fsSL "$url" -o "$tmp_dir/duckdb.zip"
unzip -q "$tmp_dir/duckdb.zip" -d "$tmp_dir/out"
install -m 0755 "$tmp_dir/out/duckdb" "$install_dir/duckdb"

if [[ -n "${GITHUB_PATH:-}" ]]; then
  echo "$install_dir" >> "$GITHUB_PATH"
fi

"$install_dir/duckdb" -no-init --version
