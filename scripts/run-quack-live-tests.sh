#!/usr/bin/env bash
set -euo pipefail

# Starts a local DuckDB Quack server for the storage live test, then runs the
# Quack live test targets. The DataFusion provider test starts its own isolated
# server on a per-test port through scripts/start-quack-server.sh.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SERVER_SCRIPT="$ROOT_DIR/scripts/start-quack-server.sh"

export DUCKLAKE_QUACK_LIVE_TEST="${DUCKLAKE_QUACK_LIVE_TEST:-1}"
export DUCKLAKE_QUACK_TEST_URI="${DUCKLAKE_QUACK_TEST_URI:-quack:localhost}"
export DUCKLAKE_QUACK_TEST_TOKEN="${DUCKLAKE_QUACK_TEST_TOKEN:-asdf}"

quack_addr="$DUCKLAKE_QUACK_TEST_URI"
quack_addr="${quack_addr#quack://}"
quack_addr="${quack_addr#quack:}"
quack_host="${quack_addr%%:*}"
quack_port="9494"
if [[ "$quack_addr" == *:* ]]; then
  quack_port="${quack_addr##*:}"
fi

if [[ -z "$quack_host" || -z "$quack_port" ]]; then
  echo "invalid DUCKLAKE_QUACK_TEST_URI: $DUCKLAKE_QUACK_TEST_URI" >&2
  exit 2
fi

server_log="$(mktemp "${TMPDIR:-/tmp}/ducklake-quack-server.XXXXXX")"
"$SERVER_SCRIPT" >"$server_log" 2>&1 &
server_pid="$!"

cleanup() {
  if kill -0 "$server_pid" 2>/dev/null; then
    kill "$server_pid" 2>/dev/null || true
    wait "$server_pid" 2>/dev/null || true
  fi
  echo "Quack server log: $server_log" >&2
}
trap cleanup EXIT

deadline=$((SECONDS + 20))
while (( SECONDS < deadline )); do
  if (echo >"/dev/tcp/$quack_host/$quack_port") >/dev/null 2>&1; then
    break
  fi
  if ! kill -0 "$server_pid" 2>/dev/null; then
    echo "Quack server exited before accepting connections" >&2
    cat "$server_log" >&2
    exit 1
  fi
  sleep 0.2
done

if ! (echo >"/dev/tcp/$quack_host/$quack_port") >/dev/null 2>&1; then
  echo "timed out waiting for Quack server at $quack_host:$quack_port" >&2
  cat "$server_log" >&2
  exit 1
fi

cd "$ROOT_DIR"

cargo test -p ducklake-storage --no-default-features --features quack \
  live_quack_ -- --nocapture

cargo test -p datafusion-ducklake-provider --no-default-features --features quack,variant \
  --test quack_live -- --nocapture

DUCKLAKE_UPSTREAM_SQLLOGIC_PROFILES=quack-live \
  scripts/run-upstream-sqllogic-tests.sh
