# User Guide

This guide shows how to use `datafusion-ducklake-provider` from a Rust
application. It covers setup, common registration patterns, reads, writes,
maintenance, object stores, and the compile-checked examples shipped with the
provider crate. If you want the shortest first-run path, start with
`docs/quickstart.md`.

## Prerequisites

- Rust matching the workspace pin in `docs/compatibility.md`.
- A DuckLake metadata catalog produced by DuckDB's DuckLake extension or by this
  crate.
- For remote/object-store examples, reachable Postgres, Quack, or S3-compatible
  services.

`datafusion-ducklake-provider` can initialize missing DuckLake metadata catalogs
itself through the enabled catalog backend. The quick local path is SQLite:
SQLite creation requires `DATA_PATH`, while DuckDB-file creation uses a default
`<metadata>.files/` data path when omitted.

```rust,no_run
use datafusion_ducklake_provider::DuckLakeSessionContext;

# async fn example() -> Result<(), Box<dyn std::error::Error>> {
let ctx = DuckLakeSessionContext::new();
ctx.sql(
    "ATTACH 'ducklake:sqlite:metadata.sqlite' AS lake (DATA_PATH 'data/')",
)
.await?;
ctx.sql("CREATE TABLE lake.main.numbers (id BIGINT, name VARCHAR)")
    .await?;
ctx.sql("INSERT INTO lake.main.numbers VALUES (1, 'one'), (2, 'two')")
    .await?;
# Ok(())
# }
```

DuckDB's DuckLake extension is optional for this path. It remains useful for
generating reference fixtures and proving interoperability with the canonical
DuckLake implementation:

```sh
duckdb -no-init -batch <<'SQL'
INSTALL ducklake;
LOAD ducklake;
ATTACH 'ducklake:sqlite:metadata.sqlite' AS lake (DATA_PATH 'data/');
CREATE TABLE lake.main.numbers AS
  SELECT 1 AS id, 'one' AS name
  UNION ALL SELECT 2, 'two';
SQL
```

Both approaches produce a SQLite metadata catalog and local Parquet data files
that can be read through DataFusion.

## Add Dependencies

For the default SQLite backend:

```toml
[dependencies]
datafusion-ducklake-provider = { version = "0.3.0" }
ducklake-storage = { version = "0.3.0" }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

Select features to match the backends you need:

```toml
# SQLite plus S3-compatible object-store access.
datafusion-ducklake-provider = { version = "0.3.0", features = ["sqlite", "object-store-s3"] }
ducklake-storage = { version = "0.3.0", features = ["sqlite", "object-store-s3"] }

# Remote-only build without SQLite or DuckDB native driver crates.
datafusion-ducklake-provider = { version = "0.3.0", default-features = false, features = ["remote"] }
ducklake-storage = { version = "0.3.0", default-features = false, features = ["remote"] }
```

`datafusion-ducklake-provider` re-exports its pinned DataFusion dependency as
`datafusion_ducklake_provider::datafusion`.

## Attach A Whole Catalog With SQL

The easiest DataFusion-side path is `DuckLakeSessionContext` with DuckDB-style
`ATTACH`. It registers a DuckLake catalog under the requested DataFusion catalog
name, so later `ctx.sql(...)` calls can use three-part names:

```rust,no_run
use datafusion_ducklake_provider::DuckLakeSessionContext;

# async fn example() -> Result<(), Box<dyn std::error::Error>> {
let ctx = DuckLakeSessionContext::new();
ctx.sql(
    "ATTACH 'ducklake:sqlite:metadata.sqlite' AS lake (DATA_PATH 'data/')",
)
.await?;

ctx.sql("SELECT id, name FROM lake.main.numbers ORDER BY id")
    .await?
    .show()
    .await?;

ctx.sql("DETACH lake").await?;
# Ok(())
# }
```

If you already have a raw DataFusion `SessionContext`, use
`ducklake_sql(&ctx, sql)` for the same compatibility handling without changing
your context type.

Supported explicit URI forms are:

```sql
ATTACH 'ducklake:duckdb:metadata.ducklake' AS lake;
ATTACH 'ducklake:sqlite:metadata.sqlite' AS lake (DATA_PATH 'data/');
ATTACH 'ducklake:postgres:host=localhost user=postgres dbname=ducklake' AS lake;
ATTACH 'ducklake:quack:quack:localhost' AS lake (TOKEN 'asdf');
DETACH lake;
DETACH IF EXISTS lake;
```

Attach options accepted by `datafusion-ducklake-provider` include `DATA_PATH`,
`OVERRIDE_DATA_PATH`, `CREATE_IF_NOT_EXISTS`, `READ_ONLY`,
`DUCKLAKE_VERSION`, `AUTOMATIC_MIGRATION`, `ENCRYPTED`, `METADATA_SCHEMA`, `METADATA_CATALOG`,
`METADATA_PATH`, `BACKEND`, `TOKEN`/`AUTH_TOKEN`, `SSL`, `BUSY_TIMEOUT`,
`QUACK_COMMIT_MODE`/`COMMIT_MODE`, `SNAPSHOT_VERSION`, `SNAPSHOT_TIME`,
`DATA_INLINING_ROW_LIMIT`,
`WRITE_DELETION_VECTORS`, and `META_*` connection options. Snapshot attach
options imply read-only. Secret-backed `ATTACH 'ducklake:'` and
`ATTACH 'ducklake:<secret>'` are not implemented yet.

Creation behavior follows the DuckDB DuckLake extension where it matters for the
current implementation:

- DuckDB-file attach can create a missing catalog and uses `<metadata>.files/`
  when `DATA_PATH` is omitted.
- SQLite, Postgres, and Quack attach can create missing catalogs when
  `DATA_PATH` is supplied. Postgres and Quack also require the remote
  service/user to allow the schema/table DDL used to create the DuckLake
  metadata tables.
- Existing catalogs load their persisted `data_path`; a different attach-time
  `DATA_PATH` requires `OVERRIDE_DATA_PATH true` and is connection-local.
- Quack commit mode defaults to `auto`. `QUACK_COMMIT_MODE 'client'` always uses
  the client-side catalog SQL path, while `QUACK_COMMIT_MODE 'server_required'`
  requires server-side DuckDB `ducklake_commit` for staged data commits.

## Register A Whole Catalog Programmatically

You can still construct and register a backend explicitly when your application
wants a typed backend handle:

```rust,no_run
use std::sync::Arc;

use datafusion_ducklake_provider::datafusion::prelude::SessionContext;
use datafusion_ducklake_provider::register_ducklake_catalog;
use ducklake_storage::sqlite::SqliteCatalog;

# async fn example() -> Result<(), Box<dyn std::error::Error>> {
let ctx = SessionContext::new();
let backend = Arc::new(SqliteCatalog::new("metadata.sqlite"));
register_ducklake_catalog(&ctx, "lake", backend).await?;
# Ok(())
# }
```

The registered catalog exposes DuckLake schemas, tables, and views. Async table
lookup resolves latest metadata, while schema/table listings are cached. Call
`refresh()` on the registered `DuckLakeCatalog` value when code keeps a catalog
handle and needs to refresh listings explicitly.

## Register One Table

Direct table registration is useful when an application already controls the
table name in DataFusion:

```rust,no_run
use std::sync::Arc;

use datafusion_ducklake_provider::datafusion::prelude::SessionContext;
use datafusion_ducklake_provider::DuckLakeTable;
use ducklake_storage::sqlite::SqliteCatalog;

# async fn example() -> Result<(), Box<dyn std::error::Error>> {
let ctx = SessionContext::new();
let backend = Arc::new(SqliteCatalog::new("metadata.sqlite"));
let table = DuckLakeTable::try_new(backend, "main", "numbers", None).await?;
ctx.register_table("numbers", Arc::new(table))?;

ctx.sql("SELECT * FROM numbers").await?.show().await?;
# Ok(())
# }
```

Pass `Some(SnapshotSelector::Version(...))` or
`Some(SnapshotSelector::AsOf(...))` to pin the provider to a historical snapshot.
Pinned providers are read-only.

## Use The Table Factory

`DuckLakeTableFactory` creates one table provider from external-table style
options. This is useful for frameworks that already use DataFusion's table
factory API:

```rust,no_run
use std::collections::HashMap;
use std::sync::Arc;

use datafusion_ducklake_provider::datafusion::catalog::TableProviderFactory;
use datafusion_ducklake_provider::datafusion::common::{DFSchema, TableReference};
use datafusion_ducklake_provider::datafusion::logical_expr::CreateExternalTable;
use datafusion_ducklake_provider::datafusion::prelude::SessionContext;
use datafusion_ducklake_provider::DuckLakeTableFactory;

# async fn example() -> Result<(), Box<dyn std::error::Error>> {
let ctx = SessionContext::new();
let cmd = CreateExternalTable::builder(
    TableReference::bare("numbers"),
    "metadata.sqlite",
    "ducklake",
    Arc::new(DFSchema::empty()),
)
.with_options(HashMap::from([
    ("schema".to_string(), "main".to_string()),
    ("table".to_string(), "numbers".to_string()),
]))
.build();

let table = DuckLakeTableFactory.create(&ctx.state(), &cmd).await?;
ctx.register_table("numbers", table)?;
# Ok(())
# }
```

Common table-factory options:

| Option | Meaning |
|---|---|
| `backend` | `sqlite`, `duckdb`, `duckdb-file`, `postgres`, `postgresql`, `quack`, or `duckdb-quack`. Defaults to the first enabled backend. |
| `schema` | DuckLake schema name. Defaults to the table reference schema or `main`. |
| `table` | DuckLake table name. Defaults to the table reference table name. |
| `snapshot_version` | Pin to a DuckLake snapshot id. Mutually exclusive with `snapshot_timestamp`. |
| `snapshot_timestamp` | Pin to DuckLake timestamp microseconds or a timestamp string. |
| `virtual_columns` | `true` to expose DuckLake virtual columns. |
| `include_virtual_columns` | Alias for `virtual_columns`; do not set both. |
| `metadata_schema` | DuckDB-file/Postgres metadata schema override; also accepted by Quack as a metadata catalog alias. |
| `metadata_catalog` | Quack metadata catalog name. |
| `token` / `auth_token` | Quack auth token. |
| `ssl` / `disable_ssl` | Quack SSL override. |
| `quack_commit_mode` / `commit_mode` | Quack metadata commit path: `auto`, `client`, `server`, or `server_required`. |
| `object_store_url` | Object-store root to register in the DataFusion runtime, such as `s3://bucket`. |
| `object_store_local_path` | Register `object_store_url` as a local filesystem prefix. |
| `object_store_config.<key>` | Passed to `object_store::parse_url_opts`, for example AWS endpoint and credentials. |

## Use The Table Function

Register a table function when SQL callers should scan DuckLake tables without
pre-registering each table:

```rust,no_run
use std::collections::HashMap;

use datafusion_ducklake_provider::datafusion::prelude::SessionContext;
use datafusion_ducklake_provider::register_ducklake_table_function;

# async fn example() -> Result<(), Box<dyn std::error::Error>> {
let ctx = SessionContext::new();
register_ducklake_table_function(&ctx, "ducklake_scan", HashMap::new());

ctx.sql("SELECT * FROM ducklake_scan('metadata.sqlite', 'numbers')")
    .await?
    .show()
    .await?;

ctx.sql("SELECT * FROM ducklake_scan('metadata.sqlite', 'main', 'numbers', 'version', 1)")
    .await?
    .show()
    .await?;
# Ok(())
# }
```

Supported argument forms:

```sql
ducklake_scan(location, table)
ducklake_scan(location, schema, table)
ducklake_scan(location, table, 'version', snapshot_id)
ducklake_scan(location, schema, table, 'timestamp', snapshot_timestamp)
```

`snapshot_timestamp` may be DuckLake microseconds or a string such as
`'2026-07-02 12:00:00Z'`.

## Backend Setup

### SQLite

SQLite is enabled by default and uses bundled SQLite through `rusqlite`:

```sql
ATTACH 'ducklake:sqlite:metadata.sqlite' AS lake;
ATTACH 'ducklake:sqlite:new_metadata.sqlite' AS lake (DATA_PATH 'data/');
```

The first form attaches an existing SQLite-backed DuckLake. Creating a missing
SQLite-backed catalog requires `DATA_PATH`.

```rust,no_run
use ducklake_storage::sqlite::SqliteCatalog;

let backend = SqliteCatalog::new("metadata.sqlite");
```

### DuckDB-file

Use the `duckdb` feature when the metadata catalog is a DuckDB database file:

```sql
ATTACH 'ducklake:duckdb:metadata.ducklake' AS lake;
ATTACH 'ducklake:metadata.ducklake' AS lake;
```

Both forms use the DuckDB-file backend. If the catalog is missing, DuckDB-file
attach can initialize it and defaults the data path to
`metadata.ducklake.files/`.

```rust,no_run
use ducklake_storage::duckdb_file::DuckDbCatalog;

let backend = DuckDbCatalog::new("metadata.duckdb");
let backend = DuckDbCatalog::with_metadata_schema("metadata.duckdb", "ducklake_metadata");
```

### Postgres

Use the `postgres` feature and a Postgres connection string:

```sql
ATTACH 'ducklake:postgres:host=localhost user=postgres dbname=ducklake' AS lake;
ATTACH 'ducklake:postgres:host=localhost user=postgres dbname=ducklake' AS lake
  (METADATA_SCHEMA 'ducklake_metadata', READ_ONLY);
```

Postgres attach currently expects the DuckLake metadata tables to already exist.

```rust,no_run
use ducklake_storage::postgres::PostgresCatalog;

let backend = PostgresCatalog::new("host=localhost user=postgres dbname=ducklake");
let backend = PostgresCatalog::with_metadata_schema(
    "host=localhost user=postgres dbname=ducklake",
    "ducklake_metadata",
);
```

### Quack

Use the `quack` feature to talk to a DuckDB Quack server as a client:

```sql
ATTACH 'ducklake:quack:quack:localhost' AS lake (TOKEN 'asdf');
ATTACH 'ducklake:quack:quack:localhost' AS lake
  (TOKEN 'asdf', METADATA_CATALOG 'ducklake_metadata');
ATTACH 'ducklake:quack:quack:localhost' AS lake
  (TOKEN 'asdf', QUACK_COMMIT_MODE 'server_required');
```

Quack attach currently expects the remote DuckLake metadata catalog to already
exist. Commit mode defaults to `auto`: use server-side `ducklake_commit` when
the server exposes it and the staged data commit shape is supported, otherwise
fall back to client-side catalog SQL. Use `client` to force client-side
metadata commits, or `server`/`server_required` to error instead of falling
back. Server-side mode only changes metadata commits; DataFusion still writes
data files and performs object-store uploads from the client.

```rust,no_run
use ducklake_storage::quack::{QuackCatalog, QuackCommitMode};

# fn example() -> Result<(), Box<dyn std::error::Error>> {
let backend = QuackCatalog::try_new("quack:localhost", "asdf")?;
let backend = backend.with_metadata_catalog("ducklake_metadata")?;
let backend = backend.with_commit_mode(QuackCommitMode::Server);
# Ok(())
# }
```

The same setting can be supplied process-wide with
`DATAFUSION_DUCKLAKE_QUACK_COMMIT_MODE`.

For local testing with DuckDB CLI v1.5.4:

```sh
duckdb -no-init -batch -c "INSTALL quack; LOAD quack; CALL quack_serve('quack:localhost');"
```

The repository also provides `scripts/start-quack-server.sh` and
`scripts/run-quack-live-tests.sh`.

## Object Stores

Remote DuckLake data paths must be backed by a DataFusion object store. With the
table factory, configure the store through options:

```rust,no_run
# use std::collections::HashMap;
let options = HashMap::from([
    ("object_store_url".to_string(), "s3://my-bucket".to_string()),
    ("object_store_config.aws_endpoint".to_string(), "http://localhost:9000".to_string()),
    ("object_store_config.aws_access_key_id".to_string(), "minioadmin".to_string()),
    ("object_store_config.aws_secret_access_key".to_string(), "minioadmin".to_string()),
    ("object_store_config.aws_region".to_string(), "us-east-1".to_string()),
    ("object_store_config.aws_allow_http".to_string(), "true".to_string()),
    ("object_store_config.aws_virtual_hosted_style_request".to_string(), "false".to_string()),
]);
```

Applications can also register stores directly on DataFusion's runtime
environment. The key requirement is that the registered store root matches the
DuckLake file URLs resolved from catalog metadata.

## Trust Boundary And Path Containment

The catalog is a trust boundary. DuckLake data and delete file paths come from
catalog metadata, and — as the spec intends — a path may be relative to
`data_path`, absolute (`/…`), or point at another object store
(`s3://other/…`). The engine resolves and reads exactly what the catalog says.
For a catalog you own this is correct and required. For an **untrusted or shared
catalog** (a supported DuckLake use case), a crafted path such as
`../../../../etc/secret`, `/etc/passwd`, or `s3://other-tenant-bucket/…` would
make the engine read — or a compromised `schema.path`/`table.path` prefix would
make a write land — outside the configured `data_path`. This matters most for a
multi-tenant service that opens user-supplied catalogs with the service's own
object-store credentials.

Enable the opt-in guard to reject any resolved read, write, or maintenance path
that escapes `data_path` (different scheme/bucket, absolute, or `..`-escaping):

```sql
SET ducklake.contain_paths = true;
```

It defaults to `false` (trust the catalog), matching the reference DuckLake
implementation. Escaping paths fail closed with a planning error before any I/O.

**Known limitation:** the setting is session-wide, so it applies to every
catalog attached in the session. A deployment that legitimately relies on
absolute file paths in one catalog cannot combine it with an untrusted catalog
under one session while containment is on. Per-catalog containment is a possible
future extension.

## Reads

Basic reads use normal DataFusion SQL:

```sql
SELECT * FROM lake.main.numbers;
SELECT id, name FROM lake.main.numbers WHERE id >= 10;
```

For time travel, use snapshot-pinned registration APIs or table-factory/table
function options:

```rust,no_run
# use std::sync::Arc;
# use datafusion_ducklake_provider::datafusion::prelude::SessionContext;
# use datafusion_ducklake_provider::register_ducklake_catalog_at_snapshot;
# use ducklake_catalog::{SnapshotId, SnapshotSelector};
# use ducklake_storage::sqlite::SqliteCatalog;
# async fn example() -> Result<(), Box<dyn std::error::Error>> {
let ctx = SessionContext::new();
let backend = Arc::new(SqliteCatalog::new("metadata.sqlite"));
register_ducklake_catalog_at_snapshot(
    &ctx,
    "lake_v1",
    backend,
    SnapshotSelector::Version(SnapshotId(1)),
)
.await?;
# Ok(())
# }
```

## Writes

After registering a latest DuckLake table or catalog, use DataFusion SQL:

```sql
INSERT INTO lake.main.numbers VALUES (3, 'three');
DELETE FROM lake.main.numbers WHERE id = 2;
UPDATE lake.main.numbers SET name = 'THREE' WHERE id = 3;
DELETE FROM lake.main.numbers; -- metadata-only truncate when possible
```

Writes create new DuckLake snapshots. For conflict handling, provider writes use
the session `ducklake.max_retry_count` option.

For the full default matrix covering attach behavior, metadata options,
maintenance behavior, and write planning, see
[`docs/sql-reference.md`](sql-reference.md#default-settings-and-behavior).

By default, eligible append operations of up to 10 rows are stored as DuckLake
inlined-data metadata, matching the DuckDB DuckLake extension. A persisted
DuckLake `data_inlining_row_limit` option takes precedence; otherwise the
session `ducklake.default_data_inlining_row_limit` setting is used, falling back
to `10`. Set `data_inlining_row_limit` to `0` when you want append writes to go
directly to Parquet data files:

```sql
CALL ducklake_set_option('lake', 'data_inlining_row_limit', 0);
```

The limit is per append operation, not a global cap on already committed
inlined rows. Appends that exceed the configured threshold write Parquet files
instead. Append-time inlining supports partitioned tables and scalar, struct,
list, and map inlined-write schemas when the enabled catalog backend supports
inlined appends. Unsupported schemas use the Parquet path. CTAS currently uses
the Parquet path even when ordinary appends to the same table would inline.
Flush inlined rows to Parquet with:

```sql
CALL ducklake_flush_inlined_data('lake');
```

Generated columns, primary/unique/foreign-key/check constraints, unsupported
data-file formats, encrypted files, and writes of variants inside lists,
structs or maps fail closed.

To register an existing local Parquet file without rewriting it, use the
DuckDB-shaped `ducklake_add_data_files` SQL helper through
`DuckLakeSessionContext::sql` or `ducklake_sql`:

```sql
CALL ducklake_add_data_files('lake', 'numbers', '/absolute/path/external.parquet');
SELECT filename
FROM ducklake_add_data_files('lake', 'numbers', '/absolute/path/external.parquet');
CALL lake.add_data_files('numbers', '/absolute/path/external.parquet');
```

For non-`main` schemas, pass `schema => 'schema_name'`. The current
implementation registers one local, flat Parquet file into an existing
non-partitioned table, validates column names and compatible scalar types,
records file size and footer size, and returns the registered absolute
filename. The file is not copied; after registration, DuckLake metadata treats
it as table data. Lists, globs, object-store paths, Hive partition discovery,
partitioned target tables, nested-column mapping, and missing-column default
materialization return clear unsupported feature errors until the broader planner is
implemented.

## Maintenance

Programmatic maintenance helpers work across supported backends:

```rust,no_run
use datafusion_ducklake_provider::{
    cleanup_old_files, flush_inlined_data_for_catalog, merge_adjacent_files_for_catalog,
    rewrite_data_files_for_catalog, MergeAdjacentOptions, RewriteDataFilesOptions,
};
use ducklake_storage::CleanupOldFilesOptions;

# async fn example<B: ducklake_storage::CatalogBackend>(
#     ctx: &datafusion_ducklake_provider::datafusion::prelude::SessionContext,
#     backend: &B,
# ) -> datafusion_ducklake_provider::datafusion::error::Result<()> {
flush_inlined_data_for_catalog(&ctx.state(), backend, None, None).await?;
merge_adjacent_files_for_catalog(&ctx.state(), backend, None, None, MergeAdjacentOptions::default()).await?;
rewrite_data_files_for_catalog(&ctx.state(), backend, None, None, RewriteDataFilesOptions::default()).await?;
cleanup_old_files(&ctx.state(), backend, CleanupOldFilesOptions::cleanup_all()).await?;
# Ok(())
# }
```

For registered or attached catalogs, the `ducklake_sql` helper also supports
DuckDB-shaped maintenance calls for enabled backends:

```sql
CALL ducklake_flush_inlined_data('lake');
CALL ducklake_merge_adjacent_files('lake', 'numbers');
CALL ducklake_rewrite_data_files('lake', 'numbers', delete_threshold => 0.5);
CALL ducklake_cleanup_old_files('lake', cleanup_all => true, dry_run => true);
CALL ducklake_delete_orphaned_files('lake', cleanup_all => true, dry_run => true);
CALL ducklake_expire_snapshots('lake', versions => [1], dry_run => true);
```

Maintenance SQL mutates latest catalogs only; snapshot-pinned catalogs are
read-only. See `docs/sql-reference.md` for parameters, result columns, supported
subsets, and remaining DuckDB-extension helpers or argument shapes that still
return clear unsupported feature errors.

## Session Options

Register DuckLake config options before using DataFusion `SET ducklake.*`:

```rust,no_run
use datafusion_ducklake_provider::{
    datafusion::prelude::SessionContext, register_ducklake_config_options,
};

let ctx = SessionContext::new();
register_ducklake_config_options(&ctx);
```

Then either use DataFusion's dotted keys:

```sql
SET ducklake.target_file_size = '128MB';
SET ducklake.max_retry_count = 20;
SET ducklake.default_data_inlining_row_limit = 0;
```

or use `ducklake_sql` for DuckDB-style aliases:

```sql
SET ducklake_target_file_size = '128MB';
SET ducklake_max_retry_count = 20;
SET ducklake_default_data_inlining_row_limit = 0;
RESET ducklake_target_file_size;
RESET ducklake_max_retry_count;
RESET ducklake_default_data_inlining_row_limit;
```

See [`docs/sql-reference.md`](sql-reference.md#default-settings-and-behavior)
for the effective defaults and precedence rules.

## Compile-Checked Examples

The provider crate ships examples that are compiled by release gates:

```sh
cargo run -p datafusion-ducklake-provider --example sqlite_table -- metadata.sqlite numbers
cargo run -p datafusion-ducklake-provider --example sqlite_catalog -- metadata.sqlite numbers
cargo run -p datafusion-ducklake-provider --example sqlite_table_factory -- metadata.sqlite numbers
cargo run -p datafusion-ducklake-provider --no-default-features --features sqlite,object-store-s3 --example s3_table_factory -- metadata.sqlite numbers
cargo run -p datafusion-ducklake-provider --no-default-features --features postgres --example postgres_catalog -- "host=localhost user=postgres dbname=ducklake" numbers
cargo run -p datafusion-ducklake-provider --no-default-features --features quack --example quack_catalog -- quack:localhost asdf numbers
cargo run -p datafusion-ducklake-provider --no-default-features --features duckdb --example duckdb_file_catalog -- metadata.duckdb numbers
```

The `*_catalog` examples use `DuckLakeSessionContext::sql("ATTACH ...")` for
whole-catalog registration. The `sqlite_table` and table-factory examples
intentionally keep the lower-level APIs visible.

## Testing Your Integration

Useful local checks:

```sh
cargo fmt --check
cargo test -p ducklake-catalog
cargo check -p datafusion-ducklake-provider
cargo check -p datafusion-ducklake-provider --no-default-features
scripts/check-package-layout.sh
```

Live compatibility tests are documented in `docs/integration-tests.md`.
