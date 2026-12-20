# Test Infrastructure

This repository uses tiered test profiles instead of one serial "run
everything" command. The goal is to keep the full DuckLake compatibility signal
while making local development and CI failures easier to reason about.

For the deeper compatibility model, upstream test corpus classification, and
oracle coverage semantics, see `docs/integration-tests.md`. This document
covers how the current local and CI test setup is wired.

## Local Prerequisites

Install the normal Rust stable toolchain and make sure the upstream DuckLake
submodule is available when running compatibility tests:

```sh
git submodule update --init external-projects/ducklake external-projects/duckdb-quack
```

DuckDB-reference tests require the DuckDB CLI and extensions. The pinned helper
installs the CLI version used by CI unless you override it:

```sh
scripts/install-duckdb-cli.sh
duckdb -no-init -batch -c "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres; INSTALL httpfs; LOAD httpfs; INSTALL quack; LOAD quack;"
```

The local-oracle shard runner prefers `cargo nextest` when available and falls
back to exact `cargo test` filters otherwise:

```sh
cargo install cargo-nextest --locked
```

Remote backend tests need Docker for the repo-local Postgres/MinIO stack. Quack
tests need a DuckDB CLI that can `INSTALL quack; LOAD quack;`.

## Test Profiles

The main entry point is `scripts/run-test-matrix.py`. Convenience shell scripts
wrap the profiles used by local development and CI:

| Profile | Command | Purpose |
|---|---|---|
| `quick` | `scripts/test-fast.sh` | Catalog, storage, provider, and CLI tests with the default SQLite backend. |
| `coverage-only` | `scripts/test-coverage-only.sh` | Upstream corpus inventory plus DuckLake oracle coverage threshold. |
| `upstream-direct` | `scripts/test-upstream-direct.sh` | Direct upstream sqllogictest replay through the DataFusion SQL shim. |
| `local-oracle` | `scripts/test-local-oracle.sh` | Sharded SQLite and DuckDB-file DuckDB-reference oracle suites. |
| `postgres-minio` | `scripts/test-live-postgres-minio.sh` | Docker-backed Postgres catalog and MinIO/S3-compatible object-store tests. |
| `quack-live` | `scripts/test-live-quack.sh` | Live DuckDB Quack protocol tests. |
| `release-full` | `scripts/test-release.sh` | Full DuckLake compatibility gate. |

`scripts/test-release.sh` is intentionally a compatibility gate, not every CI
check. It does not replace formatting checks, feature-powerset builds, docs
checks, or publish dry-runs. CI runs those as separate jobs so failures are
smaller and easier to diagnose.

Useful options and environment variables:

```sh
scripts/run-test-matrix.py --profile local-oracle --list
DUCKLAKE_TEST_PARALLELISM=4 scripts/test-local-oracle.sh
DUCKLAKE_TEST_VERBOSE=1 scripts/test-fast.sh
DUCKLAKE_TEST_FAIL_FAST=1 scripts/test-release.sh
```

The default parallelism is `2`. Setup and teardown steps run serially; profile
test steps run with bounded parallelism.

## Canonical Commands And Wrappers

Use the `scripts/test-*.sh` commands as the canonical entry points. Several
older names are kept as compatibility wrappers because existing notes and local
workflows still refer to them:

| Script | Current role |
|---|---|
| `scripts/test-fast.sh` | Canonical quick local/CI gate. |
| `scripts/test-upstream-direct.sh` | Canonical direct upstream sqllogictest replay gate. |
| `scripts/test-local-oracle.sh` | Canonical SQLite plus DuckDB-file local oracle gate. |
| `scripts/test-live-postgres-minio.sh` | Canonical Postgres/MinIO live gate; delegates to the lower-level service runner. |
| `scripts/test-live-quack.sh` | Canonical Quack live gate; delegates to the lower-level service runner. |
| `scripts/test-release.sh` | Canonical all-backend compatibility gate. |
| `scripts/run-upstream-oracle-tests.sh` | Legacy alias for `scripts/test-release.sh`. |
| `scripts/run-postgres-minio-tests.sh` | Lower-level Postgres/MinIO service runner used by the canonical wrapper. |
| `scripts/run-quack-live-tests.sh` | Lower-level Quack service runner used by the canonical wrapper. |
| `scripts/run-oracle-shard.sh` | Low-level single-shard runner used by `scripts/test-local-oracle.sh` and CI matrix jobs. |

When adding a new test lane, wire it through `scripts/run-test-matrix.py` first,
then add or update a `scripts/test-*.sh` wrapper if it should be user-facing.

Avoid running wrapper aliases and their targets together:

| If you ran this | Do not also run this unless debugging |
|---|---|
| `scripts/test-release.sh` | `scripts/run-upstream-oracle-tests.sh`, `scripts/test-upstream-direct.sh`, `scripts/test-local-oracle.sh`, `scripts/test-live-postgres-minio.sh`, `scripts/test-live-quack.sh`, or `scripts/test-coverage-only.sh`. |
| `scripts/test-local-oracle.sh` | Every `scripts/run-oracle-shard.sh ...` command manually. |
| `scripts/test-live-postgres-minio.sh` | `scripts/run-postgres-minio-tests.sh`. |
| `scripts/test-live-quack.sh` | `scripts/run-quack-live-tests.sh`. |
| `scripts/test-coverage-only.sh` | `scripts/check-ducklake-upstream-test-corpus.sh` and `scripts/check-upstream-oracle-coverage.py` manually. |

## Overlap Map

Some tests intentionally exercise the same DuckLake feature through different
failure modes. That is not counted as duplicate coverage in the compatibility
metric, but it can look doubled when reading the runner scripts.

| Layers | Why both exist |
|---|---|
| Unit tests and oracle tests | Unit tests lock down local helpers and edge cases. Oracle tests compare externally visible behavior with DuckDB DuckLake. |
| `select.rs` smoke tests and `duckdb_oracle` read shards | Smoke tests keep the fast loop cheap. Oracle shards are slower reference-compatibility tests. |
| Direct upstream sqllogictest replay and oracle suites | Direct replay checks what upstream DuckDB SQL can run through `DuckLakeSessionContext::sql` with minimal rewriting. Oracle suites check DuckLake behavior even when DuckDB SQL syntax is not directly runnable by DataFusion. |
| SQLite local oracle and DuckDB-file local oracle | They cover the same DuckLake semantics against two different catalog storage backends. This is backend parity, not accidental duplication. |
| Local oracle and Postgres/MinIO live tests | Local oracle validates shared semantics quickly. Postgres/MinIO adds remote transactions, SQL dialect behavior, and S3-compatible object-store paths. |
| Local oracle and Quack live tests | Local oracle validates shared semantics. Quack live tests validate the client protocol and server-side DuckDB catalog execution path. |
| Coverage-only and executable tests | Coverage-only scripts do not execute DuckLake behavior; they verify corpus classification, expected counts, and threshold accounting. |

The currently real overlap worth watching is small targeted smoke coverage
inside the live scripts, especially MinIO/S3 table-factory and S3 read filters.
Those are kept because they catch different integration wiring failures, but
they should not grow into another broad oracle suite.

## What "All Tests" Means

There are three useful meanings of "all tests":

| Meaning | Run |
|---|---|
| Fast local confidence | `cargo fmt --check && scripts/test-fast.sh && scripts/test-coverage-only.sh` |
| Full DuckLake compatibility | `scripts/test-release.sh` |
| CI-equivalent local validation | Run formatting, `scripts/test-fast.sh`, `scripts/test-release.sh`, feature-powerset checks, remote-native-dependency checks, package-layout checks, and publish dry-run checks. |

The CI-equivalent set is intentionally split rather than hidden behind the
compatibility gate. The exact CI job list is documented below.

## Sharded Oracle Suites

The largest local DuckDB-reference suites are split by behavior family without
dropping coverage:

```sh
scripts/run-oracle-shard.sh duckdb_oracle read
scripts/run-oracle-shard.sh duckdb_oracle schema_evolution
scripts/run-oracle-shard.sh duckdb_oracle write_maintenance
scripts/run-oracle-shard.sh duckdb_oracle inlining
scripts/run-oracle-shard.sh duckdb_oracle delete_update
scripts/run-oracle-shard.sh duckdb_oracle metadata_views
scripts/run-oracle-shard.sh duckdb_oracle s3
```

Use `duckdb_file_oracle` as the first argument for the DuckDB-file backend. To
inspect current shard membership counts:

```sh
scripts/run-oracle-shard.sh duckdb_oracle list
scripts/run-oracle-shard.sh duckdb_file_oracle list
```

Runner selection:

```sh
DUCKLAKE_TEST_RUNNER=auto scripts/run-oracle-shard.sh duckdb_oracle read
DUCKLAKE_TEST_RUNNER=nextest DUCKLAKE_NEXTEST_PROFILE=oracle-local scripts/run-oracle-shard.sh duckdb_oracle read
DUCKLAKE_TEST_RUNNER=cargo scripts/run-oracle-shard.sh duckdb_oracle read
```

The `s3` shards enable the `object-store-s3` feature. Other local shards use the
backend's normal feature set.

## Upstream Sqllogictest Replay

`scripts/run-upstream-sqllogic-tests.sh` runs the upstream DuckLake
sqllogictest corpus through the Rust compatibility runner. It does block-level
filtering per backend profile, so direct replay is a SQL-shim diagnostic, not
the main DuckLake spec-compatibility percentage.

Default profiles are `sqlite-local` and `duckdb-file`. Remote profiles are added
when their environment is available. To force a set:

```sh
DUCKLAKE_UPSTREAM_SQLLOGIC_PROFILES=sqlite-local,duckdb-file scripts/test-upstream-direct.sh
DUCKLAKE_UPSTREAM_SQLLOGIC_PROFILES=postgres-minio scripts/run-upstream-sqllogic-tests.sh
DUCKLAKE_UPSTREAM_SQLLOGIC_PROFILES=quack-live scripts/run-upstream-sqllogic-tests.sh
```

The upstream test root defaults to `external-projects/ducklake/test` and can be
overridden with `DUCKLAKE_UPSTREAM_TEST_ROOT`.

## Remote Backend Tests

Postgres/MinIO tests use `docker-compose.integration.yml` by default:

```sh
scripts/test-live-postgres-minio.sh
```

Important environment variables:

| Variable | Meaning |
|---|---|
| `DUCKLAKE_USE_EXISTING_INTEGRATION_SERVICES=1` | Use already-running services instead of starting Docker Compose. |
| `DUCKLAKE_POSTGRES_TEST_DSN` | Postgres connection string. |
| `DUCKLAKE_S3_TEST_ENDPOINT` | S3-compatible endpoint, default `http://127.0.0.1:9000`. |
| `DUCKLAKE_S3_TEST_BUCKET` | Test bucket, default `mybucket`. |
| `DUCKLAKE_S3_TEST_ACCESS_KEY_ID` | Access key, default `admin`. |
| `DUCKLAKE_S3_TEST_SECRET_ACCESS_KEY` | Secret key, default `password`. |
| `DUCKLAKE_KEEP_INTEGRATION_SERVICES=1` | Leave Docker services running after the test script exits. |

Quack tests start a local DuckDB Quack server and then run storage, provider,
and upstream direct replay checks:

```sh
scripts/test-live-quack.sh
```

The server helper can also be run directly:

```sh
scripts/start-quack-server.sh
```

Important Quack environment variables:

| Variable | Meaning |
|---|---|
| `DUCKLAKE_QUACK_TEST_URI` | Quack URI, default `quack:localhost`. |
| `DUCKLAKE_QUACK_TEST_TOKEN` | Token, default `asdf`. |
| `DUCKLAKE_QUACK_TEST_DATABASE` | DuckDB database for the server, default `:memory:`. |
| `DUCKLAKE_QUACK_TEST_INIT_SQL` | Optional SQL file loaded before `quack_serve`. |
| `DUCKDB_BIN` | DuckDB CLI path. |

## Logs, Timings, And Cache

The matrix runner writes compact logs and timing artifacts for every command it
owns:

```text
target/ducklake-test-logs/
target/ducklake-test-timings/
```

Summarize slow steps with:

```sh
scripts/report-test-timings.py
```

`target/ducklake-fixtures/` is the reserved cache location for immutable
DuckDB-generated fixture data. The shipped tests do not currently populate it,
and it can be cleared without deleting Cargo build artifacts:

```sh
scripts/clear-ducklake-fixture-cache.sh
```

Avoid `cargo clean` during normal development, especially when DuckDB-backed
features have been built, because rebuilding `libduckdb-sys` is expensive.

## CI Setup

GitHub Actions runs the same scripts used locally, split into independent jobs:

| Job | What it runs |
|---|---|
| `preflight` | Formatting, documentation hygiene, locked dependency fetch, package manifests/contents, dependency policy, and publish dry-run checks. Every expensive job depends on this short fail-fast gate. |
| `sqlite-tests` | Default SQLite catalog, storage, provider, and CLI tests. The Cargo commands run serially to share build output without target-lock contention. |
| `package-examples` | Provider and CLI compilation across default, S3, Postgres, Quack, empty, and remote feature sets. |
| `upstream-direct` | `scripts/test-upstream-direct.sh --jobs 1` with the upstream corpus required. |
| `build-duckdb-oracle` / `build-duckdb-file-oracle` | Each suite builds one standard nextest archive without debug symbols. |
| `local-duckdb-oracle` / `local-duckdb-file-oracle` | Six shards per suite download their standard archive and run without recompiling it. |
| `local-oracle-s3` | Each suite builds and runs its S3 shard directly without debug symbols or an archive. |
| `cleanup-oracle-archives` | Deletes both standard archives after all 12 standard shards pass. Failed shard runs and read-only pull requests keep the archives for one day. |
| `postgres-minio` | Installs DuckDB CLI, verifies DuckDB remote extensions, then runs `scripts/test-live-postgres-minio.sh --jobs 1`. |
| `quack-live` | Installs DuckDB CLI, verifies the Quack extension, then runs `scripts/test-live-quack.sh --jobs 1`. |
| `feature-lints` | Empty-feature and all-backend/all-target Clippy checks. |
| `feature-remote` | Remote-only workspace compilation and the native-dependency guard. |
| `feature-embedded` | Targeted embedded and DuckDB feature-set compilation. |
| `feature-powerset` | Four `cargo hack` feature-powerset partitions for each workspace binary/library crate. |
| `compatibility` | Depends on every validation branch, then runs `scripts/test-coverage-only.sh --jobs 1` with the 90% oracle threshold. |
| `publish-crates` | Runs only for `v*` tags after `compatibility`; verifies the tag version matches all crate versions and publishes `ducklake-catalog`, `ducklake-storage`, `datafusion-ducklake-provider`, then `datafusion-ducklake-cli` to crates.io. |

CI uploads `target/ducklake-test-logs/` and
`target/ducklake-test-timings/` from each test job for diagnostics. The final
compatibility job does not download those logs or rerun the long backend suites;
successful prerequisites are the gate, followed by the coverage
inventory/threshold check.

Publishing requires the repository secret `CARGO_REGISTRY_TOKEN`. The publish
job is idempotent per crate version: already-published crates are skipped, and
dependent crates wait until lower-level crate versions are visible on crates.io.

CI uses four bounded cache families: `core`, `native`, and `remote` retain
compiled dependency artifacts, while `cargo-downloads` retains registry/git
downloads only. The preflight writes `cargo-downloads` before the expensive
fan-out. The two S3 jobs write the `core` and `native` families, and
Postgres/MinIO writes `remote`. Each suite's standard shards can start as soon
as its archive is ready, independently of the S3 jobs and the other suite.
Cache writes occur only on default-branch pushes; all other
compatible jobs are restore-only. The workflow intentionally does not run
`cargo clean`.

## Guardrails

- Keep direct sqllogictest replay separate from DuckLake oracle coverage.
- Do not lower `DUCKLAKE_UPSTREAM_ORACLE_MIN_PERCENT` to make a branch pass.
- Do not remove upstream-derived coverage unless it is replaced by equivalent
  or stronger oracle coverage.
- Do not parallelize tests sharing one catalog, one Quack port, one Postgres
  schema, or one object-store prefix without adding explicit isolation.
- Prefer clearing `target/ducklake-fixtures/` over cleaning all Cargo artifacts.
