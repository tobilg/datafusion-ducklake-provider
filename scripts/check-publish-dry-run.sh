#!/usr/bin/env bash
set -euo pipefail

# Networked release dry-run checks.
#
# `ducklake-catalog` can be verified independently because it has no unpublished
# workspace crate dependencies. The higher-level crates depend on the lower
# crates by version + path, so full dry-run verification belongs to the staged
# publish job after those dependency versions exist in the target registry.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

publish_args=(--dry-run)
if [[ "${DUCKLAKE_PUBLISH_ALLOW_DIRTY:-}" == "1" ]]; then
  publish_args+=(--allow-dirty)
fi

cargo publish -p ducklake-catalog "${publish_args[@]}"
echo "publish dry-run passed for ducklake-catalog"

package_args=(--no-verify)
if [[ "${DUCKLAKE_PUBLISH_ALLOW_DIRTY:-}" == "1" ]]; then
  package_args+=(--allow-dirty)
fi

for package in ducklake-storage datafusion-ducklake-provider datafusion-ducklake-cli; do
  cargo package -p "$package" "${package_args[@]}" --list >/dev/null
  echo "staged publish package layout check passed for $package"
done

cat <<'MSG'
ducklake-storage, datafusion-ducklake-provider, and datafusion-ducklake-cli
package archives are checked with --no-verify here because their dependency
crates must be published to the target registry before `cargo publish --dry-run`
can verify them without path dependencies. Run the full dry-run for those crates
in the staged publish job after publishing their lower-level workspace
dependencies.
MSG
