# Compatibility Matrix

This project intentionally keeps DataFusion version coupling in the
`datafusion-ducklake-provider` crate. The pure DuckLake catalog logic and storage backend
crate do not depend on DataFusion.

## Current Unreleased Line

| Crate version | DuckLake format | DataFusion | Arrow / Parquet | object_store | Rust | Status |
|---|---|---|---|---|---|---|
| `0.1.0` (unreleased) | `1.0` | `54.0.0` | `58.3.0` | `0.13.2` | `1.88` | Initial Rust release line; compatibility hardening and drift audits continue. |

The workspace also pins:

| Dependency | Version | Used for |
|---|---|---|
| `rusqlite` | `0.40.1` with `bundled` | SQLite catalog backend and tests. |
| `duckdb` crate | `1.10504.0` with `bundled` | DuckDB-file backend and DuckDB-generated fixtures. The crate version encodes the bundled DuckDB version; it is not the same string shown on duckdb.org. |
| `tokio-postgres` | `0.7` | Postgres catalog backend. |
| `reqwest` | `0.12.28` with `rustls-tls` | Client-only Quack HTTP transport. |

## Crate Boundaries

| Crate | DataFusion dependency | Purpose |
|---|---:|---|
| `ducklake-catalog` | No | Pure DuckLake metadata, schema, type, stats, remap, and path logic. |
| `ducklake-storage` | No | Async catalog backends, object-store path handling, metadata commits, cleanup, and maintenance hooks. |
| `datafusion-ducklake-provider` | Yes | DataFusion provider, factory, catalog-provider, write, delete, update, and maintenance integration. This crate re-exports `datafusion` so consumers can align on the pinned version. |

## Feature Surface

| Feature | Crate | Meaning |
|---|---|---|
| `sqlite` | `ducklake-storage`, `datafusion-ducklake-provider` | Default SQLite catalog backend through bundled `rusqlite`. |
| `duckdb` | `ducklake-storage`, `datafusion-ducklake-provider` | Embedded DuckDB-file catalog backend. |
| `postgres` | `ducklake-storage`, `datafusion-ducklake-provider` | Remote Postgres catalog backend. |
| `quack` | `ducklake-storage`, `datafusion-ducklake-provider` | Client-only DuckDB Quack protocol backend. |
| `embedded` | `ducklake-storage`, `datafusion-ducklake-provider` | Convenience feature for `sqlite` + `duckdb`. |
| `remote` | `ducklake-storage`, `datafusion-ducklake-provider` | Convenience feature for `postgres` + `quack`. |
| `object-store-s3` | `ducklake-storage`, `datafusion-ducklake-provider` | Enables S3-compatible object-store support through `object_store/aws`. |

`default-features = false` must compile without linking any backend driver crate
unless that backend's feature is explicitly enabled.

Remote-only builds are guarded by `scripts/check-remote-native-deps.sh`, which
checks the `remote` feature graph for `duckdb`, `libduckdb-sys`, `rusqlite`, and
`libsqlite3-sys`. Compression/system crates pulled in by Arrow, Parquet, or
DataFusion are allowed by this guard.

## Distribution Status

The Rust crates are the active distribution surface for the current line. FFI
and Python packages are optional follow-on distribution surfaces rather than
current compatibility gates.

When publishing a release, update the matrix above and use this release gate:

1. Re-check the current DataFusion `TableProvider`, `ExecutionPlan`, and
   `TableProviderFactory` signatures against the pinned version.
2. Confirm `arrow`, `arrow-schema`, `parquet`, and `object_store` versions are
   compatible with the DataFusion pin.
3. Run the pure, storage, DataFusion, DuckDB-oracle, Postgres/MinIO, and Quack
   live suites documented in `docs/integration-tests.md`.
4. Run `scripts/check-package-layout.sh` to verify package manifests, the leaf
   crate's offline package archive, and compile-checked examples for the
   default, S3/object-store, Postgres, and Quack feature sets before
   publication.
5. Run `scripts/check-publish-dry-run.sh` to verify the independently
   publishable `ducklake-catalog` crate with `cargo publish --dry-run`; complete
   `ducklake-storage` and `datafusion-ducklake-provider` dry-runs in the staged publish
   job after their dependency crates are available in the target registry.
6. Run targeted no-default-feature checks, non-embedded feature powersets, and
   targeted embedded/DuckDB checks. Run the full native feature powerset only in
   environments with enough disk to rebuild bundled DuckDB repeatedly.
7. Run `scripts/check-remote-native-deps.sh` before publishing remote-only
   artifacts.
8. Publish the Rust crates in dependency order:
   `ducklake-catalog`, `ducklake-storage`, then `datafusion-ducklake-provider`. Full
   package verification for the latter two requires the lower-level crates to be
   available in the target registry.
9. Keep unsupported behavior documented in `docs/known-limitations.md`,
   especially fail-closed encryption and Quack protocol gaps.

CI automates step 8 for `v*` tags through the `publish-crates` job after the
full compatibility gate succeeds. The job requires `CARGO_REGISTRY_TOKEN`, checks
that all three crate versions match the tag, skips crate versions already present
on crates.io, and waits for dependency crates to appear before publishing the
next crate.
