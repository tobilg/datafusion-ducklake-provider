#!/usr/bin/env bash
set -euo pipefail

# Starts a local DuckDB Quack server for opt-in live tests.
#
# Defaults match `ducklake-storage`'s live Quack test:
#   DUCKLAKE_QUACK_TEST_URI=quack:localhost
#   DUCKLAKE_QUACK_TEST_TOKEN=asdf
#
# Optional environment:
#   DUCKDB_BIN=/path/to/duckdb
#   DUCKLAKE_QUACK_TEST_TOKEN=        # empty: let DuckDB generate a token
#   DUCKLAKE_QUACK_TEST_DATABASE=/path/to/server.duckdb
#   DUCKLAKE_QUACK_TEST_INIT_SQL=/path/to/setup.sql
#   DUCKLAKE_QUACK_TEST_ALLOW_OTHER_HOSTNAME=true
#   DUCKLAKE_QUACK_TEST_DISABLE_SSL=true
#
# Run in one terminal:
#   scripts/start-quack-server.sh
#
# Then in another:
#   DUCKLAKE_QUACK_LIVE_TEST=1 cargo test -p ducklake-storage --no-default-features --features quack live_quack_server_roundtrip_when_enabled
# or let the provider integration test launch the script itself:
#   DUCKLAKE_QUACK_LIVE_TEST=1 cargo test -p datafusion-ducklake-provider --no-default-features --features quack --test quack_live

DUCKDB_BIN="${DUCKDB_BIN:-duckdb}"
QUACK_URI="${DUCKLAKE_QUACK_TEST_URI:-${QUACK_URI:-quack:localhost}}"
if [[ "${DUCKLAKE_QUACK_TEST_TOKEN+x}" == "x" ]]; then
  QUACK_TOKEN="$DUCKLAKE_QUACK_TEST_TOKEN"
else
  QUACK_TOKEN="${QUACK_TOKEN:-asdf}"
fi
DUCKDB_DATABASE="${DUCKLAKE_QUACK_TEST_DATABASE:-${DUCKDB_DATABASE:-:memory:}}"
QUACK_INIT_SQL="${DUCKLAKE_QUACK_TEST_INIT_SQL:-${QUACK_INIT_SQL:-}}"
QUACK_ALLOW_OTHER_HOSTNAME="${DUCKLAKE_QUACK_TEST_ALLOW_OTHER_HOSTNAME:-${QUACK_ALLOW_OTHER_HOSTNAME:-}}"
QUACK_DISABLE_SSL="${DUCKLAKE_QUACK_TEST_DISABLE_SSL:-${QUACK_DISABLE_SSL:-}}"

sql_literal() {
  local value="$1"
  value="${value//\'/\'\'}"
  printf "'%s'" "$value"
}

sql_bool() {
  case "$1" in
    1|[Tt][Rr][Uu][Ee]|[Yy][Ee][Ss]|[Oo][Nn])
      printf "true"
      ;;
    0|[Ff][Aa][Ll][Ss][Ee]|[Nn][Oo]|[Oo][Ff][Ff])
      printf "false"
      ;;
    *)
      echo "invalid boolean value: $1" >&2
      exit 2
      ;;
  esac
}

sql="INSTALL quack; LOAD quack;"
if [[ -n "$QUACK_INIT_SQL" ]]; then
  if [[ ! -f "$QUACK_INIT_SQL" ]]; then
    echo "init SQL file not found: $QUACK_INIT_SQL" >&2
    exit 2
  fi
  sql+=" $(<"$QUACK_INIT_SQL")"
fi
sql+=" CALL quack_serve($(sql_literal "$QUACK_URI")"
if [[ -n "$QUACK_TOKEN" ]]; then
  sql+=", token := $(sql_literal "$QUACK_TOKEN")"
fi
if [[ -n "$QUACK_ALLOW_OTHER_HOSTNAME" ]]; then
  sql+=", allow_other_hostname := $(sql_bool "$QUACK_ALLOW_OTHER_HOSTNAME")"
fi
if [[ -n "$QUACK_DISABLE_SSL" ]]; then
  sql+=", disable_ssl := $(sql_bool "$QUACK_DISABLE_SSL")"
fi
sql+=");"

echo "Starting Quack server at $QUACK_URI with DuckDB database $DUCKDB_DATABASE" >&2
if [[ ! -t 0 ]]; then
  # Keep stdin open after -cmd without a pipeline. The test harness kills and
  # waits for this PID, so it must belong to DuckDB while the server is running.
  stdin_dir="$(mktemp -d)"
  mkfifo "$stdin_dir/stdin"
  exec 0<>"$stdin_dir/stdin"
  unlink "$stdin_dir/stdin"
  rmdir "$stdin_dir"
fi
exec "$DUCKDB_BIN" -no-init -light-mode -bail -cmd "$sql" "$DUCKDB_DATABASE"
