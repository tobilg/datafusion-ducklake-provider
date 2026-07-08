#!/usr/bin/env bash
set -euo pipefail

# CI-friendly inventory check for DuckDB DuckLake's upstream sqllogictest corpus.
#
# The upstream checkout is intentionally kept under external-projects/ and is
# ignored by this repository. In a fresh CI clone this script skips unless the
# caller provides that checkout first or sets DUCKLAKE_UPSTREAM_TEST_REQUIRED=1.
# This is the stable hook for upstream corpus inventory, strict direct replay,
# and oracle/regression compatibility coverage.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TEST_ROOT="${DUCKLAKE_UPSTREAM_TEST_ROOT:-"$ROOT_DIR/external-projects/ducklake/test"}"
MIN_COUNT="${DUCKLAKE_UPSTREAM_TEST_MIN_COUNT:-400}"
EXACT_COUNT="${DUCKLAKE_UPSTREAM_TEST_EXACT_COUNT-475}"
EXACT_LANE_COUNTS="${DUCKLAKE_UPSTREAM_TEST_EXACT_LANE_COUNTS-duckdb_extension_reference=139,live_backend_oracle=2,mixed_oracle_candidate=0,provider_read_oracle=153,unsupported_or_fail_closed=23,write_maintenance_oracle=158}"
MIN_EXECUTABLE_PROVIDER_READ_BLOCKS="${DUCKLAKE_UPSTREAM_TEST_MIN_EXECUTABLE_PROVIDER_READ_BLOCKS:-613}"
EXACT_EXECUTABLE_PROVIDER_READ_BLOCKS="${DUCKLAKE_UPSTREAM_TEST_EXACT_EXECUTABLE_PROVIDER_READ_BLOCKS-613}"
MIN_CATALOG_PROVIDER_READ_BLOCKS="${DUCKLAKE_UPSTREAM_TEST_MIN_CATALOG_PROVIDER_READ_BLOCKS:-47}"
EXACT_CATALOG_PROVIDER_READ_BLOCKS="${DUCKLAKE_UPSTREAM_TEST_EXACT_CATALOG_PROVIDER_READ_BLOCKS-47}"
MIN_WRITE_MAINTENANCE_ORACLE_ASSERTIONS="${DUCKLAKE_UPSTREAM_TEST_MIN_WRITE_MAINTENANCE_ORACLE_ASSERTIONS:-160}"
EXACT_WRITE_MAINTENANCE_ORACLE_ASSERTIONS="${DUCKLAKE_UPSTREAM_TEST_EXACT_WRITE_MAINTENANCE_ORACLE_ASSERTIONS-160}"
MIN_LIVE_BACKEND_ASSERTIONS="${DUCKLAKE_UPSTREAM_TEST_MIN_LIVE_BACKEND_ASSERTIONS:-2}"
EXACT_LIVE_BACKEND_ASSERTIONS="${DUCKLAKE_UPSTREAM_TEST_EXACT_LIVE_BACKEND_ASSERTIONS-2}"
MIN_DUCKDB_FILE_PROVIDER_READ_BLOCKS="${DUCKLAKE_UPSTREAM_TEST_MIN_DUCKDB_FILE_PROVIDER_READ_BLOCKS:-554}"
EXACT_DUCKDB_FILE_PROVIDER_READ_BLOCKS="${DUCKLAKE_UPSTREAM_TEST_EXACT_DUCKDB_FILE_PROVIDER_READ_BLOCKS-554}"
MIN_FAIL_CLOSED_ASSERTIONS="${DUCKLAKE_UPSTREAM_TEST_MIN_FAIL_CLOSED_ASSERTIONS:-23}"
EXACT_FAIL_CLOSED_ASSERTIONS="${DUCKLAKE_UPSTREAM_TEST_EXACT_FAIL_CLOSED_ASSERTIONS-23}"
MIN_UNSUPPORTED_SURFACE_ASSERTIONS="${DUCKLAKE_UPSTREAM_TEST_MIN_UNSUPPORTED_SURFACE_ASSERTIONS:-${DUCKLAKE_UPSTREAM_TEST_MIN_REWRITTEN_UNSUPPORTED_ASSERTIONS:-19}}"
EXACT_UNSUPPORTED_SURFACE_ASSERTIONS="${DUCKLAKE_UPSTREAM_TEST_EXACT_UNSUPPORTED_SURFACE_ASSERTIONS-${DUCKLAKE_UPSTREAM_TEST_EXACT_REWRITTEN_UNSUPPORTED_ASSERTIONS-19}}"
MIN_METADATA_HELPER_ORACLE_ASSERTIONS="${DUCKLAKE_UPSTREAM_TEST_MIN_METADATA_HELPER_ORACLE_ASSERTIONS:-31}"
EXACT_METADATA_HELPER_ORACLE_ASSERTIONS="${DUCKLAKE_UPSTREAM_TEST_EXACT_METADATA_HELPER_ORACLE_ASSERTIONS-31}"
EXACT_DIRECT_SQLLOGIC_PROFILE_FILES="${DUCKLAKE_UPSTREAM_TEST_EXACT_DIRECT_SQLLOGIC_PROFILE_FILES-sqlite-local=475,duckdb-file=475,postgres-minio=475,quack-live=475}"

if [[ ! -d "$TEST_ROOT" ]]; then
  if [[ "${DUCKLAKE_UPSTREAM_TEST_REQUIRED:-0}" == "1" ]]; then
    echo "DuckLake upstream test corpus missing: $TEST_ROOT" >&2
    echo "Clone duckdb/ducklake so external-projects/ducklake/test exists, or set DUCKLAKE_UPSTREAM_TEST_ROOT." >&2
    exit 1
  fi
  echo "DuckLake upstream test corpus not present at $TEST_ROOT; skipping inventory check"
  exit 0
fi

for required in README.md configs sql; do
  if [[ ! -e "$TEST_ROOT/$required" ]]; then
    echo "DuckLake upstream test corpus is incomplete: missing $TEST_ROOT/$required" >&2
    exit 1
  fi
done

manifest_args=(
  "$ROOT_DIR/scripts/ducklake-upstream-test-manifest.py"
  --root "$TEST_ROOT"
  --min-count "$MIN_COUNT"
  --min-executable-provider-read-blocks "$MIN_EXECUTABLE_PROVIDER_READ_BLOCKS"
  --min-catalog-provider-read-blocks "$MIN_CATALOG_PROVIDER_READ_BLOCKS"
  --min-write-maintenance-oracle-assertions "$MIN_WRITE_MAINTENANCE_ORACLE_ASSERTIONS"
  --min-live-backend-assertions "$MIN_LIVE_BACKEND_ASSERTIONS"
  --min-duckdb-file-provider-read-blocks "$MIN_DUCKDB_FILE_PROVIDER_READ_BLOCKS"
  --min-fail-closed-assertions "$MIN_FAIL_CLOSED_ASSERTIONS"
  --min-unsupported-surface-assertions "$MIN_UNSUPPORTED_SURFACE_ASSERTIONS"
  --min-metadata-helper-oracle-assertions "$MIN_METADATA_HELPER_ORACLE_ASSERTIONS"
  --check
  --summary
)
if [[ -n "$EXACT_COUNT" ]]; then
  manifest_args+=(--exact-count "$EXACT_COUNT")
fi
if [[ -n "$EXACT_LANE_COUNTS" ]]; then
  IFS=',' read -r -a exact_lane_counts <<< "$EXACT_LANE_COUNTS"
  for exact_lane_count in "${exact_lane_counts[@]}"; do
    manifest_args+=(--exact-lane-count "$exact_lane_count")
  done
fi
if [[ -n "$EXACT_EXECUTABLE_PROVIDER_READ_BLOCKS" ]]; then
  manifest_args+=(--exact-executable-provider-read-blocks "$EXACT_EXECUTABLE_PROVIDER_READ_BLOCKS")
fi
if [[ -n "$EXACT_CATALOG_PROVIDER_READ_BLOCKS" ]]; then
  manifest_args+=(--exact-catalog-provider-read-blocks "$EXACT_CATALOG_PROVIDER_READ_BLOCKS")
fi
if [[ -n "$EXACT_WRITE_MAINTENANCE_ORACLE_ASSERTIONS" ]]; then
  manifest_args+=(--exact-write-maintenance-oracle-assertions "$EXACT_WRITE_MAINTENANCE_ORACLE_ASSERTIONS")
fi
if [[ -n "$EXACT_LIVE_BACKEND_ASSERTIONS" ]]; then
  manifest_args+=(--exact-live-backend-assertions "$EXACT_LIVE_BACKEND_ASSERTIONS")
fi
if [[ -n "$EXACT_DUCKDB_FILE_PROVIDER_READ_BLOCKS" ]]; then
  manifest_args+=(--exact-duckdb-file-provider-read-blocks "$EXACT_DUCKDB_FILE_PROVIDER_READ_BLOCKS")
fi
if [[ -n "$EXACT_FAIL_CLOSED_ASSERTIONS" ]]; then
  manifest_args+=(--exact-fail-closed-assertions "$EXACT_FAIL_CLOSED_ASSERTIONS")
fi
if [[ -n "$EXACT_UNSUPPORTED_SURFACE_ASSERTIONS" ]]; then
  manifest_args+=(--exact-unsupported-surface-assertions "$EXACT_UNSUPPORTED_SURFACE_ASSERTIONS")
fi
if [[ -n "$EXACT_METADATA_HELPER_ORACLE_ASSERTIONS" ]]; then
  manifest_args+=(--exact-metadata-helper-oracle-assertions "$EXACT_METADATA_HELPER_ORACLE_ASSERTIONS")
fi
if [[ -n "$EXACT_DIRECT_SQLLOGIC_PROFILE_FILES" ]]; then
  IFS=',' read -r -a exact_direct_sqllogic_profile_files <<< "$EXACT_DIRECT_SQLLOGIC_PROFILE_FILES"
  for exact_direct_sqllogic_profile_file in "${exact_direct_sqllogic_profile_files[@]}"; do
    manifest_args+=(--exact-direct-sqllogic-profile-files "$exact_direct_sqllogic_profile_file")
  done
fi

"${manifest_args[@]}"
