#!/usr/bin/env bash
set -euo pipefail

# Lightweight release-layout check for the Rust crate distribution surface.
#
# This intentionally avoids network access. `ducklake-storage` and
# `datafusion-ducklake-provider` depend on sibling crates that are not on crates.io until
# the first staged release, so full `cargo package` verification for those crates
# belongs in the publish job after the lower-level crates are available in the
# target registry.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

packages=(
  ducklake-catalog
  ducklake-storage
  datafusion-ducklake-provider
  datafusion-ducklake-cli
)

package_args=(--no-verify)
if [[ "${DUCKLAKE_PACKAGE_ALLOW_DIRTY:-}" == "1" ]]; then
  package_args+=(--allow-dirty)
fi

for package in "${packages[@]}"; do
  cargo package -p "$package" "${package_args[@]}" --list >/dev/null
  echo "package layout check passed for $package"
done

cargo package -p ducklake-catalog "${package_args[@]}" --offline >/dev/null
echo "offline package check passed for ducklake-catalog"

cargo check -p datafusion-ducklake-provider --examples
echo "default example check passed for datafusion-ducklake-provider"

cargo check -p datafusion-ducklake-provider --no-default-features --features sqlite,object-store-s3 --examples
echo "S3/object-store example check passed for datafusion-ducklake-provider"

cargo check -p datafusion-ducklake-provider --no-default-features --features postgres --examples
echo "Postgres example check passed for datafusion-ducklake-provider"

cargo check -p datafusion-ducklake-provider --no-default-features --features quack --examples
echo "Quack example check passed for datafusion-ducklake-provider"

cargo check -p datafusion-ducklake-cli --no-default-features
echo "empty-feature check passed for datafusion-ducklake-cli"

cargo check -p datafusion-ducklake-cli --no-default-features --features sqlite,object-store-s3
echo "S3/object-store check passed for datafusion-ducklake-cli"

cargo check -p datafusion-ducklake-cli --no-default-features --features remote
echo "remote-backend check passed for datafusion-ducklake-cli"
