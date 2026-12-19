# Compatibility & Feature Matrix

This page is the user-facing reference for what
`datafusion-ducklake-provider` supports today: DuckLake format compatibility,
catalog backends, object stores, SQL surface, data types, maintenance, current
limitations, and the test gates that prove those claims.

For exact syntax and function parameters, see [sql-reference.md](sql-reference.md).
For fail-closed or intentionally unsupported behavior, see
[known-limitations.md](known-limitations.md). For local and CI test commands,
see [testing.md](testing.md) and [integration-tests.md](integration-tests.md).

Status labels:

| Status | Meaning |
|---|---|
| Supported | Implemented and intended for normal use. |
| Supported subset | Implemented for the documented subset; unsupported shapes fail closed. |
| Experimental | Implemented with important caveats or a compatibility mode decision. |
| Not supported | Not implemented or intentionally rejected. |
| Covered | Covered by local, oracle, or live compatibility tests. |

## Release And Dependency Compatibility

This project intentionally keeps DataFusion version coupling in the
`datafusion-ducklake-provider` crate. The pure DuckLake catalog logic and storage
backend crate do not depend on DataFusion.

| Crate version | DuckLake format | DataFusion | Arrow / Parquet | object_store | Rust | Status |
|---|---|---|---|---|---|---|
| `0.3.0` | `1.0`, `1.1` | `56.0.0` | `60.2.0` | `0.14.3` | `1.95` | Current release line; DuckDB `2.0.1` reference. |
| `0.2.0` | `1.0` | `55.0.0` | `59.2.0` | `0.13.2` | `1.94` | Previous release line. |
| `0.1.0` | `1.0` | `55.0.0` | `59.2.0` | `0.13.2` | `1.94` | Initial Rust release line; compatibility hardening and drift audits continue. |

Pinned backend and support dependencies:

| Dependency | Version | Used for |
|---|---|---|
| `rusqlite` | `0.44.0` with `bundled` | SQLite catalog backend and tests. |
| `duckdb` crate | `1.20001.0` with `bundled` | DuckDB-file backend and DuckDB-generated fixtures. The crate version encodes the bundled DuckDB version; it is not the same string shown on duckdb.org. |
| `tokio-postgres` | `0.7` | Postgres catalog backend. |
| `reqwest` | `0.12.28` with `rustls-tls` | Client-only Quack HTTP transport. |

`object_store` is pinned to `0.14.3` because DataFusion `56.0.0` uses the
`0.14` API in its public runtime and datasource types. Using another
`object_store` release line directly would introduce a second, type-incompatible object-store API at the provider
boundary.

## Catalog Backends

DuckLake stores catalog metadata in a SQL database. This project supports the
four catalog families used by the current DuckLake reference ecosystem.

| Backend | Feature | Create missing catalog | Reads | Writes / DML | Catalog DDL | Maintenance | Evidence | Notes |
|---|---|---|---|---|---|---|---|---|
| SQLite | `sqlite` (default) | Supported with `DATA_PATH` | Supported | Supported | Supported | Supported | Covered by unit, provider, direct replay, and SQLite oracle suites | Bundled SQLite through `rusqlite`; best default for local use and examples. |
| DuckDB-file | `duckdb` | Supported; defaults data path to `<metadata>.files/` | Supported | Supported | Supported | Supported | Covered by DuckDB-file oracle suites | Uses the bundled `duckdb` crate and is intentionally checked separately because native rebuilds are expensive. |
| Postgres | `postgres` | Supported with `DATA_PATH` and remote DDL permissions | Supported | Supported | Supported | Supported | Covered by Postgres/MinIO live tests | Remote catalog backend; object-store access is still configured on the DataFusion client side. |
| Quack | `quack` | Supported with `DATA_PATH` and a DuckDB Quack server that can create metadata objects | Supported | Supported | Supported | Supported | Covered by Quack live tests | Client-only Quack protocol backend for protocol version 3, which DuckDB `2.0` servers speak. Metadata commits use `auto`, `client`, or `server_required` mode; server-side mode only changes metadata commit execution. |

Feature model:

| Feature | Crates | Meaning |
|---|---|---|
| `sqlite` | `ducklake-storage`, `datafusion-ducklake-provider`, `datafusion-ducklake-cli` | Default SQLite catalog backend through bundled `rusqlite`. |
| `duckdb` | `ducklake-storage`, `datafusion-ducklake-provider`, `datafusion-ducklake-cli` | Embedded DuckDB-file catalog backend. |
| `postgres` | `ducklake-storage`, `datafusion-ducklake-provider`, `datafusion-ducklake-cli` | Remote Postgres catalog backend. |
| `quack` | `ducklake-storage`, `datafusion-ducklake-provider`, `datafusion-ducklake-cli` | Client-only DuckDB Quack protocol backend. |
| `embedded` | `ducklake-storage`, `datafusion-ducklake-provider`, `datafusion-ducklake-cli` | Convenience feature for `sqlite` + `duckdb`. |
| `remote` | `ducklake-storage`, `datafusion-ducklake-provider`, `datafusion-ducklake-cli` | Convenience feature for `postgres` + `quack`. |
| `object-store-s3` | `ducklake-storage`, `datafusion-ducklake-provider`, `datafusion-ducklake-cli` | Enables S3-compatible object-store support through `object_store/aws`. |

`default-features = false` must compile without linking any backend driver crate
unless that backend's feature is explicitly enabled. Remote-only builds are
guarded by `scripts/check-remote-native-deps.sh`, which checks the `remote`
feature graph for `duckdb`, `libduckdb-sys`, `rusqlite`, and `libsqlite3-sys`.
Compression/system crates pulled in by Arrow, Parquet, or DataFusion are allowed
by this guard.

## Object Stores

DataFusion reads and writes data/delete files from the client process. This is
also true when Quack uses server-side `ducklake_commit` for metadata commits.

| Store | Status | Feature / setup | Notes |
|---|---|---|---|
| Local filesystem | Supported | Default DataFusion object-store support | Used by local examples, SQLite, and DuckDB-file oracle tests. |
| S3-compatible stores, including MinIO | Supported | `object-store-s3` plus DataFusion object-store configuration | Covered by MinIO/S3-compatible tests; the feature name is vendor-neutral. |
| Amazon S3 | Supported subset | `object-store-s3` | Same code path as other S3-compatible stores; credentials and endpoint configuration are supplied by the application/test environment. |
| Google Cloud Storage | Not supported as a documented compatibility target | External DataFusion/object-store wiring only | No first-class feature or release gate today. |
| Azure Blob Storage | Not supported as a documented compatibility target | External DataFusion/object-store wiring only | No first-class feature or release gate today. |

## SQL Surface

Use `DuckLakeSessionContext::sql` or `ducklake_sql(&ctx, sql)` for DuckDB-shaped
DuckLake convenience SQL. Normal DataFusion SQL still runs through DataFusion.

| Area | Status | Notes |
|---|---|---|
| `ATTACH` / `DETACH` | Supported subset | Explicit `ducklake:duckdb:`, `ducklake:sqlite:`, `ducklake:postgres:`, and `ducklake:quack:` forms are supported when the matching feature is enabled. Secret-backed attach is not supported. |
| `ducklake_scan` table function | Supported | Supports table/schema arguments and snapshot version/timestamp selectors. |
| `SELECT` | Supported | Includes projection pushdown, filter pushdown to Parquet, row-level delete application, inlined data reads, and snapshot selectors through provider creation. |
| Catalog DDL | Supported subset | `CREATE/DROP SCHEMA`, `CREATE TABLE`, CTAS, `DROP TABLE`, `CREATE/DROP VIEW`; nested schemas in `1.1` catalogs; view and view-column comments are SQLite-only. |
| `INSERT` | Supported | Appends create new DuckLake snapshots on latest, unpinned providers. |
| `DELETE` | Supported | Row deletes and metadata-only truncate where the table shape permits it. |
| `UPDATE` | Supported subset | Writes delete metadata plus replacement rows; narrow DuckDB-style joined mutation rewrites are supported when reducible to source key literals. |
| `ALTER TABLE` | Supported subset | Add/drop/rename columns, defaults, nullability, type changes, table rename, partitioning, and sorting are documented in the SQL reference. |
| Maintenance calls | Supported | Flush inlined data, merge adjacent files, rewrite data files, cleanup old files, delete orphaned files, and expire snapshots. Mutating maintenance rejects snapshot-pinned providers. |
| Metadata and change-feed functions | Supported | Snapshots, current/last committed snapshot, table info, list files, settings, options, table insertions, deletions, and changes. |
| `ducklake_add_data_files` | Supported subset | Registers one local, flat Parquet file into an existing non-partitioned table; broader list/glob/object-store/partitioned shapes are not implemented. |
| `ducklake_set_option` | Supported | Validated metadata option writes at global/schema/table scope. |
| `ducklake_set_commit_message` | Supported SQL hook | Stores pending session commit metadata; full propagation into every future commit path is not complete yet. |
| SQLite transaction shims | Supported subset | Compatibility handling for SQLite-style transaction syntax used by DuckLake tests. |
| Broad DuckDB SQL dialect parity | Not supported | DuckDB runtime behavior is outside this provider's compatibility surface unless it affects persisted DuckLake metadata or DataFusion DuckLake operation semantics. |
| `ducklake_commit` | Not supported | Parsed and rejected with a clear unsupported error; Quack server-side commit mode uses a separate staged metadata path internally. |
| DuckDB secrets and `murmur3_32` | Not supported | Secret-backed attach and generic DuckDB helper functions are not DataFusion provider goals today. |

## Data, Types, And Read Fidelity

| Area | Status | Notes |
|---|---|---|
| Boolean, integer, float, string | Supported | Covered by unit and oracle tests. |
| Date, time, timestamp, interval | Supported | Includes inlined-data conversion paths covered by DuckDB-reference tests. |
| `timestamptz_ns` and `null` (`1.1` catalogs) | Supported subset | Read and written in Parquet files, and read from the inlined data of every catalog backend. Rows written by this provider always go to data files. |
| Decimal | Supported | Includes Arrow decimal handling; unsupported unsafe conversions fail closed. |
| UUID and binary/blob | Supported | DuckLake-compatible encoding/decoding paths are covered in storage and Quack tests. |
| Nested list, struct, and map | Supported subset | Read/write and inlined-data paths exist for documented DuckLake shapes; unsupported type or conversion cases fail closed. |
| Geometry | Supported subset | Treated as binary-compatible DuckLake data where represented in persisted files; no general spatial SQL runtime is provided. |
| Delete files and deletion vectors | Supported | Includes Puffin files with the deletes of several snapshots (`1.1`). Reads apply row-level deletes; writes can produce delete metadata and maintenance can rewrite/compact affected files. |
| Partial files and row lineage | Supported | Covered by read-fidelity and oracle tests. Virtual row columns are opt-in through the provider/analyzer APIs. |
| Inlined data | Supported | Reads, writes, flush, cleanup, and Quack conversion paths are covered by targeted and oracle tests. |
| Partition metadata | Supported | Partition DDL, metadata persistence, and partition-aware maintenance paths are covered by oracle tests. The `epoch_*` transforms need a `1.1` catalog. |
| Sort metadata | Supported | Sorted-by metadata and sort-aware write/compaction paths are implemented for documented shapes. |
| Variant | Supported subset | With the `variant` feature (on by default). Read from Parquet files, shredded or not and also inside lists, structs and maps, and from inlined data of every backend. Top-level variant columns are written to Parquet shredded as DuckDB shreds them, with `ducklake_file_variant_stats` and `extra_stats`, and inlined natively in DuckDB-file and Quack catalogs and as Parquet Variant bytes in SQLite and Postgres `1.1` catalogs. Variants inside lists, structs or maps are inlined but, as in DuckDB, not written to data files. See [known-limitations.md](known-limitations.md#variant). |
| Encryption | Not supported | Encrypted catalogs and encrypted data/delete files fail closed; no key lookup or decryption is attempted. |
| Non-Parquet data/delete formats | Not supported | Unsupported file formats fail closed. |

## Maintenance And Metadata Functions

| Capability | SQL | Rust API | Notes |
|---|---|---|---|
| Flush inlined data | Supported | Supported | Materializes eligible inlined rows and inlined file deletions to Parquet. |
| Merge adjacent files | Supported | Supported | Compacts compatible adjacent files into replacement files. |
| Rewrite data files | Supported | Supported | Rewrites files when delete coverage crosses the configured threshold. |
| Cleanup old files | Supported | Supported | Deletes files from the scheduled cleanup queue after cutoff validation. |
| Delete orphaned files | Supported | Supported | Deletes untracked local/S3-compatible Parquet files under the configured data path. |
| Expire snapshots | Supported | Supported | Prunes old metadata and schedules superseded files for cleanup. |
| Metadata listing | Supported | Supported | Snapshots, table info, list files, settings, and options. |
| Change-feed helpers | Supported | Supported | Table insertions, deletions, and combined changes. |
| Tags, catalog paths, database-size estimate | Rust helper only | Supported | Available through storage helpers, not exposed as DuckDB-compatible SQL functions today. |

## Crate Boundaries

| Crate | DataFusion dependency | Purpose |
|---|---:|---|
| `ducklake-catalog` | No | Pure DuckLake metadata, schema, type, stats, remap, and path logic. |
| `ducklake-storage` | No | Async catalog backends, object-store path handling, metadata commits, cleanup, and maintenance hooks. |
| `datafusion-ducklake-provider` | Yes | DataFusion provider, factory, catalog-provider, write, delete, update, SQL compatibility, and maintenance integration. This crate re-exports `datafusion` so consumers can align on the pinned version. |

The Rust crates are the active distribution surface for the current line. FFI
and Python packages are optional follow-on distribution surfaces rather than
current compatibility gates.

## Compatibility Test Coverage

| Gate | Command | What it proves |
|---|---|---|
| Quick local checks | `scripts/test-fast.sh` | Default SQLite catalog, storage, provider, and CLI test coverage. |
| Coverage inventory | `scripts/test-coverage-only.sh` | Upstream DuckLake corpus inventory and oracle coverage threshold accounting. |
| Direct upstream SQL replay | `scripts/test-upstream-direct.sh` | How much upstream DuckDB sqllogictest SQL can run directly through the DataFusion SQL shim. |
| Local DuckDB-reference oracles | `scripts/test-local-oracle.sh` | SQLite and DuckDB-file behavior compared with DuckDB DuckLake reference output. |
| Postgres/MinIO live tests | `scripts/test-live-postgres-minio.sh` | Remote Postgres transactions plus S3-compatible object-store behavior. |
| Quack live tests | `scripts/test-live-quack.sh` | Quack protocol, live server behavior, and Quack-specific SQL/commit paths. |
| Full compatibility gate | `scripts/test-release.sh` | All backend compatibility legs plus the upstream oracle coverage threshold. |

The upstream oracle coverage threshold is the DuckLake spec-compatibility
metric. Direct sqllogictest replay is intentionally reported separately as
SQL-shim diagnostic coverage so this project does not need to reimplement all
of DuckDB's parser/runtime behavior to prove DuckLake format compatibility.

## Release Checklist

Start a release by updating all four crates, their internal dependency
requirements, `Cargo.lock`, the changelog, this matrix, and user-facing version
examples together:

```bash
scripts/prepare-release.py X.Y.Z
```

The release notes go under a `## Unreleased` heading, or under an undated
`## X.Y.Z` heading, at the top of `CHANGELOG.md`; the command dates that
heading. Use `--dry-run` to review the planned text changes without modifying
the worktree. The command rejects an already-dirty worktree unless
`--allow-dirty` is passed. After preparing the release, use this release gate:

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
   `ducklake-storage`, `datafusion-ducklake-provider`, and
   `datafusion-ducklake-cli` dry-runs in the staged publish job after their
   dependency crates are available in the target registry.
6. Run targeted no-default-feature checks, non-embedded feature powersets, and
   targeted embedded/DuckDB checks. Run the full native feature powerset only in
   environments with enough disk to rebuild bundled DuckDB repeatedly.
7. Run `scripts/check-remote-native-deps.sh` before publishing remote-only
   artifacts.
8. Publish the Rust crates in dependency order:
   `ducklake-catalog`, `ducklake-storage`, `datafusion-ducklake-provider`, then
   `datafusion-ducklake-cli`. Full package verification for the latter three
   requires the lower-level crates to be available in the target registry.
9. Keep unsupported behavior documented in [known-limitations.md](known-limitations.md),
   especially fail-closed encryption, variant limits, secret-backed attach, and Quack
   protocol caveats.

CI automates step 8 for `v*` tags through the `publish-crates` job after the
full compatibility gate succeeds. The job requires `CARGO_REGISTRY_TOKEN`,
checks that all four crate versions match the tag, skips crate versions already
present on crates.io, and waits for dependency crates to appear before
publishing the next crate.
