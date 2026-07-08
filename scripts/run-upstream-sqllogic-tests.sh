#!/usr/bin/env bash
set -euo pipefail

# Runs all upstream DuckDB DuckLake sqllogictest files through the Rust
# DataFusion DuckLake compatibility runner. The Rust runner performs block-level
# direct-replay filtering so every upstream file is classified for each selected
# backend profile.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TEST_ROOT="${DUCKLAKE_UPSTREAM_TEST_ROOT:-"$ROOT_DIR/external-projects/ducklake/test"}"

if [[ ! -d "$TEST_ROOT" ]]; then
  echo "DuckLake upstream test corpus missing: $TEST_ROOT" >&2
  echo "Clone duckdb/ducklake so external-projects/ducklake/test exists, or set DUCKLAKE_UPSTREAM_TEST_ROOT." >&2
  exit 1
fi

profile_features() {
  case "$1" in
    sqlite-local|sqlite) echo "sqlite" ;;
    duckdb-file|duckdb) echo "duckdb" ;;
    postgres-minio|postgres) echo "postgres,object-store-s3" ;;
    quack-live|quack) echo "quack" ;;
    *)
      echo "unknown DuckLake upstream sqllogictest profile: $1" >&2
      return 2
      ;;
  esac
}

manifest_profile() {
  case "$1" in
    sqlite-local|sqlite) echo "sqlite-local" ;;
    duckdb-file|duckdb) echo "duckdb-file" ;;
    postgres-minio|postgres) echo "postgres-minio" ;;
    quack-live|quack) echo "quack-live" ;;
    *)
      echo "unknown DuckLake upstream sqllogictest profile: $1" >&2
      return 2
      ;;
  esac
}

profile_available() {
  case "$1" in
    sqlite-local|duckdb-file) return 0 ;;
    postgres-minio)
      [[ -n "${DUCKLAKE_UPSTREAM_POSTGRES_CONNECTION:-}" || -n "${DUCKLAKE_POSTGRES_TEST_DSN:-}" ]]
      ;;
    quack-live)
      [[ -n "${DUCKLAKE_QUACK_TEST_URI:-}" || "${DUCKLAKE_QUACK_LIVE_TEST:-0}" == "1" ]]
      ;;
    *) return 1 ;;
  esac
}

default_profiles() {
  local profiles=(sqlite-local duckdb-file)
  if profile_available postgres-minio; then
    profiles+=(postgres-minio)
  fi
  if profile_available quack-live; then
    profiles+=(quack-live)
  fi
  printf '%s\n' "${profiles[@]}"
}

if [[ -n "${DUCKLAKE_UPSTREAM_SQLLOGIC_PROFILES:-}" ]]; then
  IFS=',' read -r -a profiles <<< "$DUCKLAKE_UPSTREAM_SQLLOGIC_PROFILES"
elif [[ -n "${DUCKLAKE_UPSTREAM_SQLLOGIC_PROFILE:-}" ]]; then
  profiles=("$DUCKLAKE_UPSTREAM_SQLLOGIC_PROFILE")
else
  profiles=()
  while IFS= read -r profile; do
    profiles+=("$profile")
  done < <(default_profiles)
fi

if [[ -n "${DUCKLAKE_UPSTREAM_SQLLOGIC_REQUIRE_PROFILES:-}" ]]; then
  IFS=',' read -r -a required_profiles <<< "$DUCKLAKE_UPSTREAM_SQLLOGIC_REQUIRE_PROFILES"
  for required_profile in "${required_profiles[@]}"; do
    required_profile="$(manifest_profile "$required_profile")"
    if ! profile_available "$required_profile"; then
      echo "required sqllogictest profile is not available: $required_profile" >&2
      exit 1
    fi
  done
fi

cd "$ROOT_DIR"

for profile in "${profiles[@]}"; do
  profile="$(manifest_profile "$profile")"
  features="$(profile_features "$profile")"
  if ! profile_available "$profile"; then
    echo "Skipping unavailable DuckLake upstream sqllogictest profile: $profile"
    continue
  fi

  files="${DUCKLAKE_UPSTREAM_SQLLOGIC_FILES:-}"
  if [[ -z "$files" ]]; then
    files="$("$ROOT_DIR/scripts/ducklake-upstream-test-manifest.py" \
      --root "$TEST_ROOT" \
      --print-direct-sqllogic-files "$profile")"
  fi
  if [[ -z "$files" ]]; then
    echo "No upstream sqllogictest files are classified for profile: $profile" >&2
    exit 2
  fi

  echo "==> DuckLake upstream sqllogictest profile: $profile"
  DUCKLAKE_UPSTREAM_SQLLOGIC_PROFILE="$profile" \
  DUCKLAKE_UPSTREAM_SQLLOGIC_FILES="$files" \
  DUCKLAKE_UPSTREAM_TEST_ROOT="$TEST_ROOT" \
  cargo test -p datafusion-ducklake-provider --no-default-features --features "$features" \
    --test upstream_sqllogic upstream_sqllogic_selected_files_when_enabled -- --nocapture
done
