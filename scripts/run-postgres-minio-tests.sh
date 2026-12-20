#!/usr/bin/env bash
set -euo pipefail

# Starts the repo-local Postgres/MinIO integration stack and runs the live
# backend/object-store tests that use it. Set
# DUCKLAKE_USE_EXISTING_INTEGRATION_SERVICES=1 to skip Docker Compose and run
# against already-running Postgres and S3-compatible services instead.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

COMPOSE_FILE="${DUCKLAKE_INTEGRATION_COMPOSE_FILE:-docker-compose.integration.yml}"
POSTGRES_DSN="${DUCKLAKE_POSTGRES_TEST_DSN:-host=localhost port=5432 user=postgres password=postgres dbname=postgres}"
S3_ENDPOINT="${DUCKLAKE_S3_TEST_ENDPOINT:-http://127.0.0.1:9000}"
S3_BUCKET="${DUCKLAKE_S3_TEST_BUCKET:-mybucket}"
S3_ACCESS_KEY="${DUCKLAKE_S3_TEST_ACCESS_KEY_ID:-admin}"
S3_SECRET_KEY="${DUCKLAKE_S3_TEST_SECRET_ACCESS_KEY:-password}"
S3_REGION="${DUCKLAKE_S3_TEST_REGION:-us-east-1}"
DOCKER_PREFLIGHT_TIMEOUT_SECONDS="${DUCKLAKE_DOCKER_PREFLIGHT_TIMEOUT_SECONDS:-30}"
USE_EXISTING_SERVICES="${DUCKLAKE_USE_EXISTING_INTEGRATION_SERVICES:-0}"
S3_HEALTH_URL="${DUCKLAKE_S3_TEST_HEALTH_URL:-"$S3_ENDPOINT/minio/health/ready"}"
READINESS_ATTEMPTS="${DUCKLAKE_INTEGRATION_READINESS_ATTEMPTS:-60}"
READINESS_SLEEP_SECONDS="${DUCKLAKE_INTEGRATION_READINESS_SLEEP_SECONDS:-2}"
SERVICES_STARTED=0
POSTGRES_READINESS_SKIP_REPORTED=0

run_step() {
  local name="$1"
  shift
  local started
  local ended
  local status
  started="$(date +%s)"
  echo "==> ${name}"
  if "$@"; then
    ended="$(date +%s)"
    echo "==> ${name}: passed in $((ended - started))s"
  else
    status="$?"
    ended="$(date +%s)"
    echo "==> ${name}: failed in $((ended - started))s" >&2
    return "$status"
  fi
}

dump_compose_diagnostics() {
  if [[ "$SERVICES_STARTED" != "1" ]]; then
    return 0
  fi

  echo "Docker Compose diagnostics:" >&2
  docker compose -f "$COMPOSE_FILE" ps >&2 || true
  docker compose -f "$COMPOSE_FILE" logs --no-color --tail=200 postgres minio minio-client >&2 || true
}

cleanup() {
  local status="$?"
  if [[ "$status" != "0" ]]; then
    dump_compose_diagnostics
  fi
  if [[ "$SERVICES_STARTED" == "1" && "${DUCKLAKE_KEEP_INTEGRATION_SERVICES:-0}" != "1" ]]; then
    docker compose -f "$COMPOSE_FILE" down -v || true
  fi
  exit "$status"
}
trap cleanup EXIT

preflight_docker() {
  local output_file status_file pid elapsed status
  output_file="$(mktemp "${TMPDIR:-/tmp}/ducklake-docker-version.XXXXXX")"
  status_file="$(mktemp "${TMPDIR:-/tmp}/ducklake-docker-status.XXXXXX")"

  (
    set +e
    docker version >"$output_file" 2>&1
    printf '%s\n' "$?" >"$status_file"
  ) &
  pid="$!"

  for ((elapsed = 0; elapsed < DOCKER_PREFLIGHT_TIMEOUT_SECONDS; elapsed++)); do
    if [[ -s "$status_file" ]]; then
      wait "$pid" >/dev/null 2>&1 || true
      status="$(cat "$status_file")"
      if [[ "$status" == "0" ]]; then
        rm -f "$output_file" "$status_file"
        return 0
      fi
      cat "$output_file" >&2
      echo "Docker preflight failed: 'docker version' exited with status $status" >&2
      rm -f "$output_file" "$status_file"
      return "$status"
    fi
    sleep 1
  done

  kill "$pid" >/dev/null 2>&1 || true
  wait "$pid" >/dev/null 2>&1 || true
  echo "Docker preflight failed: 'docker version' did not complete within ${DOCKER_PREFLIGHT_TIMEOUT_SECONDS}s" >&2
  if [[ -s "$output_file" ]]; then
    echo "Output so far:" >&2
    cat "$output_file" >&2
  fi
  echo "Set DUCKLAKE_DOCKER_PREFLIGHT_TIMEOUT_SECONDS to adjust the preflight timeout." >&2
  rm -f "$output_file" "$status_file"
  return 1
}

wait_for_services() {
  local attempt
  for ((attempt = 1; attempt <= READINESS_ATTEMPTS; attempt++)); do
    if postgres_ready && s3_ready; then
      return 0
    fi
    if [[ "$attempt" != "$READINESS_ATTEMPTS" ]]; then
      sleep "$READINESS_SLEEP_SECONDS"
    fi
  done

  if ! postgres_ready; then
    echo "Postgres did not become ready" >&2
  fi

  if ! s3_ready; then
    echo "S3-compatible object store did not become ready at $S3_HEALTH_URL" >&2
  fi

  return 1
}

# The compose minio-client service creates the bucket and exits.
wait_for_bucket() {
  local exit_code
  docker compose -f "$COMPOSE_FILE" wait minio-client >/dev/null || return 1
  exit_code="$(docker compose -f "$COMPOSE_FILE" ps --all --format '{{.ExitCode}}' minio-client)"
  if [[ "$exit_code" != "0" ]]; then
    echo "minio-client exited with status ${exit_code:-unknown} instead of creating the bucket" >&2
    return 1
  fi
}

postgres_ready() {
  if [[ "$USE_EXISTING_SERVICES" == "1" ]]; then
    if command -v pg_isready >/dev/null 2>&1; then
      pg_isready -d "$POSTGRES_DSN" >/dev/null 2>&1
      return "$?"
    fi

    if [[ "$POSTGRES_READINESS_SKIP_REPORTED" == "0" ]]; then
      echo "pg_isready not found; skipping external Postgres readiness probe" >&2
      POSTGRES_READINESS_SKIP_REPORTED=1
    fi
    return 0
  fi

  docker compose -f "$COMPOSE_FILE" exec -T postgres pg_isready -U postgres -d postgres >/dev/null 2>&1
}

s3_ready() {
  if [[ "${DUCKLAKE_S3_TEST_SKIP_HEALTHCHECK:-0}" == "1" ]]; then
    return 0
  fi

  if ! command -v curl >/dev/null 2>&1; then
    echo "curl not found; cannot check S3-compatible object-store readiness" >&2
    return 1
  fi

  curl -sf "$S3_HEALTH_URL" >/dev/null
}

if [[ "$USE_EXISTING_SERVICES" == "1" ]]; then
  echo "Using existing Postgres/S3-compatible services."
  echo "Ensure bucket '$S3_BUCKET' already exists at $S3_ENDPOINT."
else
  run_step "Docker daemon preflight" preflight_docker

  SERVICES_STARTED=1
  run_step "Start Postgres/MinIO compose stack" \
    docker compose -f "$COMPOSE_FILE" up -d postgres minio minio-client
  run_step "Create MinIO bucket" wait_for_bucket
fi

run_step "Wait for Postgres/MinIO readiness" wait_for_services

export DUCKLAKE_POSTGRES_TEST_DSN="$POSTGRES_DSN"
export DUCKLAKE_S3_TEST_ENDPOINT="$S3_ENDPOINT"
export DUCKLAKE_S3_TEST_BUCKET="$S3_BUCKET"
export DUCKLAKE_S3_TEST_ACCESS_KEY_ID="$S3_ACCESS_KEY"
export DUCKLAKE_S3_TEST_SECRET_ACCESS_KEY="$S3_SECRET_KEY"
export DUCKLAKE_S3_TEST_REGION="$S3_REGION"

run_step "Postgres storage live suite" \
  cargo test -p ducklake-storage --features postgres

run_step "Postgres provider live suite" \
  cargo test -p datafusion-ducklake-provider --no-default-features --features postgres,variant --test postgres_backend

run_step "Postgres direct upstream DuckLake sqllogictest replay" \
  env DUCKLAKE_UPSTREAM_SQLLOGIC_PROFILES=postgres-minio \
    DUCKLAKE_UPSTREAM_POSTGRES_RESET_SCHEMAS=1 \
    scripts/run-upstream-sqllogic-tests.sh

run_step "SQLite table-factory MinIO/S3-compatible live suite" \
  cargo test -p datafusion-ducklake-provider --no-default-features --features sqlite,object-store-s3 --test select table_factory_minio

run_step "DuckDB/S3 read oracle live suite" \
  cargo test -p datafusion-ducklake-provider --no-default-features --features sqlite,object-store-s3 --test duckdb_oracle duckdb_s3_

run_step "Postgres+MinIO provider maintenance live suite" \
  cargo test -p datafusion-ducklake-provider --no-default-features --features postgres,object-store-s3 --test postgres_backend postgres_backend_minio_object_store
