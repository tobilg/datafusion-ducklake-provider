# Architecture

`datafusion-ducklake-provider` is a Rust implementation of DuckLake catalog access and
Apache DataFusion integration. The design keeps DuckLake format logic, catalog
I/O, and DataFusion planning separate so compatibility decisions can be shared
across backends instead of copied into every driver.

The implementation reads and writes DuckLake formats `1.0` and `1.1`, and
creates new catalogs at `1.1` by default. The public DuckLake
specification at <https://ducklake.select/docs/stable/specification/introduction>
and the DuckDB DuckLake extension in `external-projects/ducklake` are the
compatibility references. When those differ, the DuckDB extension behavior is
treated as the stronger compatibility signal.

## Crate Layout

| Crate | Role | Depends on DataFusion | Depends on backend drivers |
|---|---|---:|---:|
| `ducklake-catalog` | Pure DuckLake metadata, schema, type, stats, validity-window, remap, and path logic. | No | No |
| `ducklake-storage` | Async catalog backend trait, backend implementations, shared write/maintenance planners, object-store path resolution, and backend-local metadata commits. | No | Feature-gated |
| `datafusion-ducklake-provider` | DataFusion `TableProvider`, `TableProviderFactory`, catalog provider, SQL shims, writes, maintenance helpers, and examples. | Yes | Through `ducklake-storage` features |

The `datafusion-ducklake-provider` crate re-exports the pinned `datafusion` crate so
applications can build against the same DataFusion version.

## Feature Model

Backend dependencies are optional. A backend driver is only named inside its own
feature-gated module, so `--no-default-features` and remote-only builds do not
pull unrelated native dependencies.

| Feature | Meaning |
|---|---|
| `sqlite` | SQLite metadata catalog through bundled `rusqlite`. Enabled by default. |
| `duckdb` | Embedded DuckDB-file metadata catalog through the `duckdb` crate. |
| `postgres` | Remote Postgres metadata catalog through `tokio-postgres`. |
| `quack` | Client-only DuckDB Quack HTTP protocol backend. |
| `embedded` | Convenience feature for `sqlite` + `duckdb`. |
| `remote` | Convenience feature for `postgres` + `quack`. |
| `object-store-s3` | S3-compatible object-store support through `object_store/aws`. |

See `docs/compatibility.md` for pinned dependency versions and release-gate
checks.

## Catalog Backend Boundary

`ducklake-storage::CatalogBackend` is the boundary between logical DuckLake
operations and backend transport mechanics. It is asynchronous because remote
catalogs and object stores are asynchronous, but some implementations use
synchronous drivers underneath:

- SQLite uses bundled `rusqlite` and runs blocking metadata work in
  `tokio::task::spawn_blocking`.
- DuckDB-file uses embedded DuckDB for metadata catalog access.
- Postgres uses async client connections and server-side transactions.
- Quack is client-only: it sends catalog SQL through DuckDB's Quack protocol to
  a DuckDB server, but does not implement the Quack server.

Backend modules are expected to stay thin. Shared decisions such as snapshot
conflict checks, file-id allocation, row-id allocation, metadata pruning,
cleanup-queue filtering, and maintenance source validation live in shared
planner structs in `ducklake-storage`.

## Read Path

DataFusion reads enter through one of these provider surfaces:

- Direct `DuckLakeTable<B>` registration.
- Whole-catalog registration through `DuckLakeCatalog<B>`.
- `DuckLakeTableFactory` for external-table style configuration.
- `DuckLakeTableFunction` registered with `register_ducklake_table_function`.

The scan path is:

1. Resolve the requested snapshot. `Latest` is resolved during scan planning so
   long-lived providers observe new snapshots unless they are explicitly pinned
   to a version or timestamp.
2. Load table, schema, data-file, delete-file, name-mapping, inlined-data, stats,
   partition, and sort metadata visible at that snapshot.
3. Reconstruct the logical schema by `column_id`, `parent_column`, and validity
   windows.
4. Resolve every data/delete file against DuckLake `data_path`, schema path,
   table path, and file-relative path metadata.
5. Build per-file scan work:
   - Remap physical Parquet fields to DuckLake field ids.
   - Apply default/null backfill for evolved columns.
   - Apply partition values from metadata or Hive-style paths.
   - Apply partial-file snapshot filtering through DuckLake internal snapshot
     ids where required.
   - Apply positional Parquet delete files, Puffin deletion vectors, and
     inlined file deletions.
6. Union per-file plans and inlined-data batches.

Projection pushdown is supported. Predicate pushdown is conservative; DuckLake
statistics and file pruning are intentionally treated as inexact unless proven
otherwise.

## Schema Evolution

DuckLake columns are reconstructed by stable `column_id` values, not by current
names alone. The pure schema layer builds a nested tree from `parent_column` and
also maintains a flat field-id index for remapping.

Supported read-time evolution includes:

- Top-level and nested struct/list/map field-id reconstruction.
- Rename/default/null backfill by field id.
- Files without embedded field ids through DuckLake name mappings.
- Legal primitive widening casts defined by DuckLake v1 behavior.
- Fail-closed errors for illegal physical/logical mismatches.

Write-side schema metadata changes are routed through provider and storage
planners for the supported `ALTER TABLE` operations described in
`docs/sql-reference.md`.

## Write Path

DataFusion write operations use normal DataFusion table-provider methods where
possible:

- `INSERT INTO` writes new Parquet files or inlined rows depending on catalog
  settings.
- `DELETE` writes positional delete files, Puffin deletion vectors when enabled,
  inlined file-deletion metadata, or metadata-only truncate commits for
  filterless deletes.
- `UPDATE` writes replacement rows and old-row delete metadata in one DuckLake
  snapshot.

The write flow is:

1. Resolve latest snapshot and table metadata.
2. Plan the operation with shared conflict, file-id, row-id, stats, partition,
   and cleanup rules.
3. Stage physical files through the local filesystem or the DataFusion runtime's
   registered object stores.
4. Commit metadata atomically through the backend.
5. Remove staged files on commit failure.
6. Retry only retryable stale-snapshot conflicts for supported provider writes.

Snapshot-pinned providers are read-only. `SnapshotSelector::Latest` is treated as
an unpinned latest view and remains writable.

## Maintenance Path

Maintenance has two layers:

- Backend-level metadata commits, such as expiring snapshots or committing a
  compaction replacement.
- Provider-level physical work, such as reading source files through DataFusion,
  writing replacement Parquet, and deleting scheduled files through registered
  object stores.

Supported maintenance helpers include:

- `flush_inlined_data_for_catalog`
- `merge_adjacent_files_for_catalog`
- `rewrite_data_files_for_catalog`
- `expire_snapshots`
- `cleanup_old_files`
- `cleanup_orphan_files`

Compaction and rewrite operations are non-retrying by design. They clean up
staged files on failure, but callers should re-plan explicitly if the catalog
moves underneath them.

## Object Stores

DuckLake file paths are resolved by DuckLake metadata first, then mapped to
DataFusion object stores for physical access.

Local paths use filesystem paths directly. Remote paths require a matching
object store registered in the `SessionContext` runtime environment. The table
factory can register a store from `object_store_url`,
`object_store_local_path`, and `object_store_config.*` options. Applications can
also register stores directly through DataFusion's runtime environment.

S3-compatible testing uses MinIO, but the code and public option names are
object-store or S3-compatible concepts rather than MinIO-specific APIs.

### Path Containment (Trust Boundary)

Path resolution (`resolve_path`, `catalog/path.rs`) joins `data_path` with
catalog-supplied schema/table/file paths and passes absolute or scheme-ful paths
through unchanged, with no `..` normalization — the catalog fully controls which
files and objects a query touches. This is correct for a trusted catalog and
matches the DuckLake reference implementation, but the catalog is a trust
boundary: an untrusted or shared catalog can point reads or writes outside
`data_path`.

`ducklake_storage::path_is_within` is a pure, fail-closed containment check
(same object-store scheme/authority, `.`/`..` collapsed, segment-boundary
prefix; unparseable or store-root-escaping paths return `false`). The provider
applies it behind the opt-in session flag `ducklake.contain_paths` (default off):
read scan plans are validated after `plan_table_scan`
(`ensure_scan_plan_contained`), and freshly resolved write/maintenance paths are
validated after `resolve_path` (`ensure_path_contained`), so both reads and
writes fail closed on an escaping path when the flag is set. The flag is
session-wide (it lives in `DuckLakeConfig`), so it applies to every catalog
attached in the session.

## Catalog Provider

`DuckLakeCatalog<B>` implements DataFusion's catalog and schema provider traits.
It exposes DuckLake schemas, tables, and views as DataFusion catalog objects.

Important behavior:

- Async table lookup resolves latest metadata at lookup time.
- Synchronous schema/table listings are cached and can be refreshed with
  `DuckLakeCatalog::refresh()`.
- Catalog-provider DDL is autocommit.
- View SQL stores DuckLake-compatible `{DUCKLAKE_CATALOG}` placeholders where
  required by the DuckDB reference behavior.

## SQL Compatibility Layer

Most DataFusion SQL can be executed with DataFusion's `SessionContext::sql`.
DuckLake-specific or DuckDB-shaped compatibility commands should be executed
with `DuckLakeSessionContext::sql`, or with `datafusion_ducklake_provider::ducklake_sql`
when callers already own a raw DataFusion context.

The DuckLake SQL compatibility layer handles:

- DuckDB-style explicit-path DuckLake `ATTACH`/`DETACH`, registering or removing
  DataFusion catalog providers for enabled backends.
- DuckDB-style DuckLake settings aliases.
- DuckDB-style maintenance functions, dispatched through the registered
  DuckLake catalog backend when the matching feature is enabled.
- Nested `ALTER TABLE` paths that DataFusion's parser cannot represent
  directly.
- DuckLake partitioning and sorting DDL.
- SQLite transaction shims for multi-statement DuckLake transactions.
- A small set of DuckDB mutation syntax rewrites where the DuckLake behavior is
  preserved.

`ATTACH` is intentionally limited to explicit DuckLake locations today:
`ducklake:duckdb:`, unqualified `ducklake:<path>` for DuckDB-file,
`ducklake:sqlite:`, `ducklake:postgres:`, and `ducklake:quack:`. Attach through
DuckDB secrets is not implemented because it depends on DuckDB's secret manager,
not the DuckLake metadata format. Attach-time read-only and snapshot options are
stored on the registered catalog and propagated to schema/table providers so
DDL, DML, and mutating maintenance fail before writing.

This project does not aim for broad DuckDB SQL dialect parity. DuckDB-only SQL
is supported only when it is needed to operate DuckLake tables or to preserve a
DuckLake compatibility behavior.

## Virtual Columns

DuckDB exposes DuckLake virtual columns such as `rowid`, `snapshot_id`,
`filename`, `file_row_number`, and `file_index` as hidden scan columns. DataFusion
does not have an equivalent hidden-column provider hook, so virtual columns are
opt-in.

Use one of the virtual-column registration APIs or the `virtual_columns=true`
factory/table-function option when queries need explicit virtual-column
references. The default provider schema hides virtual columns so ordinary
`SELECT *` remains compatible with DuckDB output.

## Fail-Closed Behavior

Unsupported DuckLake features should fail before producing incompatible results
or metadata. Current explicit fail-closed areas include encrypted catalogs,
encrypted data/delete files, unsupported data-file formats, unknown delete-file
formats, writes of variants inside lists, structs or maps, and unsupported
Quack wire payloads.

Unsupported behavior is documented in `docs/known-limitations.md` and guarded
by tests where possible.

## Testing Architecture

Compatibility is tested at several layers:

- Pure unit tests in `ducklake-catalog` and planner tests in `ducklake-storage`.
- DataFusion provider integration tests over generated fixtures.
- DuckDB-produced oracle fixtures for SQLite and DuckDB-file catalogs.
- Docker-backed Postgres and MinIO live tests.
- Installed-DuckDB Quack live tests.
- Upstream DuckLake sqllogictest corpus classification and executable adapters.

The main test landscape is documented in `docs/integration-tests.md`.
