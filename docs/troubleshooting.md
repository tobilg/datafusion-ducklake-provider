# Troubleshooting

## `ATTACH` Fails Or Is Parsed As Normal DataFusion SQL

DuckLake-specific SQL must run through `DuckLakeSessionContext::sql` or
`ducklake_sql(&ctx, sql)`. A raw DataFusion `SessionContext::sql` does not know
about DuckDB-style DuckLake `ATTACH`, settings aliases, or maintenance helpers.

## SQLite Attach Cannot Create A Catalog

SQLite catalog creation requires an explicit `DATA_PATH`:

```sql
ATTACH 'ducklake:sqlite:metadata.sqlite' AS lake (DATA_PATH 'data/');
```

Existing catalogs load their persisted `data_path`. Use
`OVERRIDE_DATA_PATH true` only when you intentionally want a connection-local
override.

## Postgres Or Quack Attach Cannot Create Missing Tables

Postgres and Quack can initialize missing DuckLake metadata catalogs, but the
attach must include `DATA_PATH` and the remote service must allow DDL. Check
that the Postgres user can create the metadata schema/tables, or that the Quack
server can create the selected metadata catalog and tables.

## Object-Store Reads Cannot Find Files

Remote paths require a matching object store in the DataFusion runtime
environment. For table-factory use, pass `object_store_url`,
`object_store_local_path`, and `object_store_config.*` options. For direct Rust
registration, register the object store on the `SessionContext` runtime before
scanning the table.

S3-compatible stores use the `object-store-s3` feature. MinIO is only the test
service used by the repository; application code should treat it as ordinary
S3-compatible object storage.

## DuckDB Oracle Tests Skip Or Fail During Setup

Install the DuckDB CLI and the extensions used by the compatibility tests:

```sh
scripts/install-duckdb-cli.sh
duckdb -no-init -batch -c "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres; INSTALL httpfs; LOAD httpfs; INSTALL quack; LOAD quack;"
```

Run `git submodule update --init external-projects/ducklake
external-projects/duckdb-quack` before running upstream corpus or Quack tests.

## Postgres/MinIO Tests Cannot Start

The live Postgres/MinIO lane requires Docker:

```sh
scripts/test-live-postgres-minio.sh
```

To use services you already started, set
`DUCKLAKE_USE_EXISTING_INTEGRATION_SERVICES=1` and provide the Postgres and
S3-compatible environment variables documented in [testing.md](testing.md).

## Quack Tests Cannot Connect

Quack live tests need a DuckDB CLI that can load the Quack extension. The helper
starts a local server on the configured URI:

```sh
scripts/start-quack-server.sh
scripts/test-live-quack.sh
```

If port `9494` is already in use, stop the old server or set a different
`DUCKLAKE_QUACK_TEST_URI` for the test run.

## Builds Are Slow After `cargo clean`

Avoid cleaning all Cargo artifacts during normal development. DuckDB-backed
feature sets rebuild bundled DuckDB and can take several minutes. Prefer:

```sh
scripts/clear-ducklake-fixture-cache.sh
```

when only cached generated fixtures need to be reset.

## Which Test Command Should I Run?

Use the smallest gate that matches your change:

```sh
scripts/test-fast.sh
scripts/test-local-oracle.sh
scripts/test-live-postgres-minio.sh
scripts/test-live-quack.sh
scripts/test-release.sh
```

See [testing.md](testing.md) for what each profile covers and where logs and
timing artifacts are written.
