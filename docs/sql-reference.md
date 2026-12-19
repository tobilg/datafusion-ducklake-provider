# SQL Reference

This reference documents the DuckLake-specific SQL surface exposed by
`datafusion-ducklake-provider`. It is not a general DuckDB dialect reference. Use normal
DataFusion `SessionContext::sql` for DataFusion SQL that DataFusion already
supports. Use `DuckLakeSessionContext::sql` for the compatibility commands
listed here, or `ducklake_sql(&ctx, sql)` when you already have a raw
DataFusion context.

## Execution Entry Points

```rust,no_run
use datafusion_ducklake_provider::DuckLakeSessionContext;

# async fn example() -> datafusion_ducklake_provider::datafusion::error::Result<()> {
let ctx = DuckLakeSessionContext::new();
ctx.sql("SET ducklake_target_file_size = '128MB'").await?;
# Ok(())
# }
```

`DuckLakeSessionContext::sql` delegates to DataFusion for statements it does
not need to rewrite. It adds compatibility handling for catalog
`ATTACH`/`DETACH`, settings, DuckLake maintenance functions, nested
`ALTER TABLE` paths, partition/sort DDL, some mutation syntax, and SQLite
transaction shims.

## ATTACH / DETACH

`DuckLakeSessionContext::sql` and `ducklake_sql` accept a DuckDB-style
explicit-path DuckLake attach surface and register a DataFusion catalog:

```sql
ATTACH 'ducklake:duckdb:metadata.ducklake' AS lake;
ATTACH 'ducklake:metadata.ducklake' AS lake;
ATTACH 'ducklake:sqlite:metadata.sqlite' AS lake;
ATTACH 'ducklake:sqlite:new.sqlite' AS lake (DATA_PATH 'data/');
ATTACH 'ducklake:postgres:host=localhost user=postgres dbname=ducklake' AS lake;
ATTACH 'ducklake:quack:quack:localhost' AS lake (TOKEN 'asdf');
DETACH lake;
DETACH IF EXISTS lake;
```

The unqualified `ducklake:<path>` form uses the DuckDB-file backend, matching
DuckDB DuckLake's direct-path default. Use `ducklake:sqlite:`,
`ducklake:postgres:`, or `ducklake:quack:` to select another backend. The
matching crate feature must be enabled.

Supported options:

| Option | Meaning |
|---|---|
| `DATA_PATH` | Data-file root. Required when creating a missing SQLite, Postgres, or Quack catalog. Optional for DuckDB-file, which defaults to `<metadata>.files/`. |
| `OVERRIDE_DATA_PATH` | Allows an attach-time `DATA_PATH` to override a persisted catalog `data_path` for this connection only. |
| `CREATE_IF_NOT_EXISTS` | Controls whether attach may initialize a missing catalog. Defaults to true for read/write attach and false for implicit read-only attach. |
| `READ_ONLY` / `READ_WRITE` | Registers the DataFusion catalog as read-only or writable. Snapshot attach options imply read-only. |
| `SNAPSHOT_VERSION` / `SNAPSHOT_TIME` | Registers the catalog pinned to a historical snapshot. Writes and maintenance calls are rejected. |
| `METADATA_SCHEMA` | Metadata schema name for DuckDB-file/Postgres catalogs. |
| `METADATA_CATALOG` | Metadata catalog name for Quack. |
| `METADATA_PATH` | Explicit metadata path override. |
| `TOKEN` / `AUTH_TOKEN` | Quack authentication token. |
| `SSL` | Quack client SSL flag. |
| `QUACK_COMMIT_MODE` / `COMMIT_MODE` | Quack metadata commit path: `auto` (default), `client`, `server`, or `server_required`. |
| `BUSY_TIMEOUT` | SQLite busy timeout in milliseconds. |
| `DATA_INLINING_ROW_LIMIT` | Connection-local inlining threshold override. |
| `WRITE_DELETION_VECTORS` | Connection-local delete-vector write option. |
| `META_*` | Connection-local metadata option override. |
| `DUCKLAKE_VERSION` | DuckLake format version, `'1.0'` or `'1.1'`. Sets the version of a newly created catalog, or the version an existing catalog must have. See [Catalog format versions](#catalog-format-versions). |
| `AUTOMATIC_MIGRATION` | Migrates an existing `1.0` catalog to `1.1` (or to `DUCKLAKE_VERSION`) while attaching. |
| `ENCRYPTED`, `BACKEND` | Parsed for compatibility. Encryption support is still limited where the underlying behavior is not implemented. |

### Catalog format versions

The provider reads and writes DuckLake `1.0` and `1.1` catalogs. The version
is stored in the catalog, and every attach uses the catalog at that version
unless told otherwise:

| Situation | Result |
|---|---|
| New catalog | Created at `DUCKLAKE_VERSION`, else `ducklake.default_version`, else `1.1`. |
| Existing catalog, no options | Used at its own version. A `1.0` catalog stays `1.0`. |
| Existing `1.0` catalog with `AUTOMATIC_MIGRATION true` | Migrated to `1.1`, unless `DUCKLAKE_VERSION '1.0'` pins it. |
| Existing `1.0` catalog with `DUCKLAKE_VERSION '1.1'` only | Rejected with a version mismatch error that names `AUTOMATIC_MIGRATION`. |
| Existing `1.1` catalog with `DUCKLAKE_VERSION '1.0'` | Rejected: a catalog cannot be downgraded. |
| Catalog older than `1.0` | Rejected. Migrate it to `1.0` with the DuckDB `ducklake` extension first. |

```sql
ATTACH 'ducklake:sqlite:metadata.sqlite' AS lake (AUTOMATIC_MIGRATION true);
ATTACH 'ducklake:sqlite:new.sqlite' AS pinned (DATA_PATH 'data/', DUCKLAKE_VERSION '1.0');
```

The migration runs in one metadata transaction and does not create a
snapshot. It adds the `1.1` metadata columns and the
`ducklake_view_column_tag` table, renames the system columns of inlined data
tables to `_ducklake_row_id`, `_ducklake_begin_snapshot` and
`_ducklake_end_snapshot`, and clears file and table statistics bounds that
`1.0` writers could record imprecisely for `FLOAT`, `TIMESTAMP` and
`TIMESTAMPTZ` columns of added files. It stops without changing anything if a
table with inlined data has a column named like one of the renamed system
columns; rename that column and flush the inlined data first. Clients that
only support `1.0` can no longer open a migrated catalog.

In a `1.1` catalog, top-level column names that start with `_ducklake_`
(compared case-insensitively) are reserved, so `CREATE TABLE`,
`ADD COLUMN` and `RENAME COLUMN` reject them. In a `1.0` catalog only
`row_id`, `begin_snapshot` and `end_snapshot` are refused, and only for
inlined writes.

Creation support today:

| Backend | Missing-catalog creation |
|---|---|
| DuckDB-file | Supported. Defaults `DATA_PATH` to `<metadata>.files/` when omitted. |
| SQLite | Supported only when `DATA_PATH` is supplied. |
| Postgres | Supported when `DATA_PATH` is supplied and the connected user can create the metadata schema/tables. |
| Quack | Supported when `DATA_PATH` is supplied and the DuckDB Quack server can create the metadata catalog/tables. |

Secret-backed `ATTACH 'ducklake:'` and `ATTACH 'ducklake:<secret>'` are not
implemented yet. `METADATA_PARAMETERS` map syntax is also not implemented;
use backend-specific connection strings and supported attach options instead.

Quack commit mode controls how write metadata is committed through a Quack
server:

| Mode | Behavior |
|---|---|
| `auto` | Default. Use server-side `ducklake_commit` when the server supports it and the commit can be staged; otherwise fall back to the client-side SQL path. |
| `client` | Always use the client-side catalog SQL path. This keeps all metadata SQL execution under the DataFusion client. |
| `server` / `server_required` | Require server-side `ducklake_commit` for staged DuckDB-compatible data commits. Unsupported staged shapes or older servers return an error instead of falling back. |

Server-side Quack commit mode only changes the metadata commit path. DataFusion
still writes Parquet/delete files and performs object-store uploads from the
client before metadata is committed.

## Session Settings

`DuckLakeSessionContext` registers options automatically. For raw DataFusion
contexts, register options once with `register_ducklake_config_options(&ctx)` or
create the context with `session_config_with_ducklake_options`.

Supported settings:

| Setting | Default | Meaning |
|---|---:|---|
| `ducklake.target_file_size` | unset | Session override for append and compaction target file size. When unset, scoped DuckLake metadata `target_file_size` is used; if that is also unset, the provider falls back to 512 MiB. |
| `ducklake.max_retry_count` | `10` | Maximum retry count for retryable DuckLake write conflicts. |
| `ducklake.default_data_inlining_row_limit` | `10` | Session fallback for append-time data inlining when no scoped DuckLake `data_inlining_row_limit` metadata option exists. This is the DataFusion spelling of DuckDB's `ducklake_default_data_inlining_row_limit`. |
| `ducklake.default_version` | unset | DuckLake format version, `'1.0'` or `'1.1'`, for catalogs created by `ATTACH` without `DUCKLAKE_VERSION`. When unset, new catalogs use the latest supported version. Existing catalogs keep their version. This is the DataFusion spelling of DuckDB's `ducklake_default_version`. |
| `ducklake.contain_paths` | `false` | Reject resolved read/write/maintenance paths that escape the catalog `data_path`. The default trusts the catalog, matching the reference DuckLake behavior. |

DataFusion dotted spelling:

```sql
SET ducklake.target_file_size = '128MB';
SET ducklake.max_retry_count = 20;
SET ducklake.default_data_inlining_row_limit = 0;
```

DuckDB-compatible aliases through `ducklake_sql`:

```sql
SET ducklake_target_file_size = '128MB';
SET ducklake_max_retry_count = 20;
SET ducklake_default_data_inlining_row_limit = 0;
SET ducklake_default_version = '1.0';
RESET ducklake_target_file_size;
RESET ducklake_max_retry_count;
RESET ducklake_default_data_inlining_row_limit;
RESET ducklake_default_version;
```

Size values accept plain byte counts and common binary/decimal suffixes accepted
by the parser.

## Default Settings And Behavior

DuckLake settings can come from the DataFusion session, attach options, and
persisted DuckLake metadata. The effective order is:

1. Session settings, for settings that have a `ducklake.*` DataFusion option.
2. Scoped DuckLake metadata options, resolved table scope first, then schema
   scope, then global scope.
3. Provider defaults listed below.

Attach-time `META_*`, `DATA_INLINING_ROW_LIMIT`, and
`WRITE_DELETION_VECTORS` values are connection-local defaults. They fill missing
global metadata options for this connection; they do not override persisted
catalog metadata. `DATA_PATH` is different: an attach-time value must match the
persisted catalog `data_path` unless `OVERRIDE_DATA_PATH true` is supplied.

### Attach Defaults

| Setting or behavior | Default |
|---|---|
| Unqualified URI, `ducklake:<path>` | DuckDB-file backend. |
| `DATA_PATH` when creating a DuckDB-file catalog | `<metadata-file>.files/`. |
| `DATA_PATH` when creating SQLite, Postgres, or Quack catalogs | Required. |
| Existing catalog `DATA_PATH` | Persisted catalog value is used. Attach-time override requires `OVERRIDE_DATA_PATH true`. |
| `CREATE_IF_NOT_EXISTS` | `true` unless `READ_ONLY` is specified. |
| `READ_ONLY` | `false`; any snapshot-pinned attach is registered read-only. |
| `OVERRIDE_DATA_PATH` | `false`. |
| `DUCKLAKE_VERSION` for a new catalog | `ducklake.default_version` if set, otherwise `1.1`. |
| `DUCKLAKE_VERSION` for an existing catalog | The catalog's own version; nothing is migrated. |
| `AUTOMATIC_MIGRATION` | `false`; attaching a `1.0` catalog with `DUCKLAKE_VERSION '1.1'` fails unless it is set. |
| `ENCRYPTED` on new catalogs | `false` unless `ENCRYPTED true` is supplied. Encrypted data-file reads/writes are not currently supported. |
| SQLite `BUSY_TIMEOUT` | 5000 ms. |
| Quack port | 9494 when the URI omits a port. |
| Quack SSL | Auto: disabled for `localhost`, `127.0.0.1`, and `::1`; enabled for other hosts. Explicit `SSL` overrides this. |
| Quack commit mode | `auto`, or `DATAFUSION_DUCKLAKE_QUACK_COMMIT_MODE` when set, or attach option `QUACK_COMMIT_MODE` when supplied. |
| Object-store credentials | Standard `object_store` provider chain unless explicit runtime/CLI object-store options are registered. |

### Write And Maintenance Defaults

| Behavior | Default |
|---|---|
| Append storage | Eligible small append operations are inlined by default; appends that exceed the inlining threshold are written as Parquet files. |
| Inlined append threshold | Scoped metadata `data_inlining_row_limit`, then session `ducklake.default_data_inlining_row_limit`, then `10`, matching the DuckDB DuckLake extension default. Set either value to `0` to disable inlined appends at that scope and force append writes to Parquet files. |
| Target output file size | Session `ducklake.target_file_size`, then scoped metadata `target_file_size`, then 512 MiB. |
| Partitioned file layout | `hive_file_pattern = true`, so partitioned writes use Hive-style directories unless metadata disables it. |
| Sort on insert | `sort_on_insert = true`, but it only has an effect when the table has active `SET SORTED BY` metadata. |
| Delete-file format | Positional Parquet delete files. `write_deletion_vectors = true` opts into Puffin deletion vectors where supported. |
| Rewrite-data-files threshold | `0.95` deleted-row coverage unless an explicit function argument or scoped `rewrite_delete_threshold` is supplied. |
| Cleanup-old-files age | Global metadata `delete_older_than`, falling back to `2 days`. Empty metadata value means no implicit age cutoff. |
| Expire-snapshots age | No implicit cutoff unless global metadata `expire_older_than` is set. |
| Auto-compaction participation | `auto_compact = true`; scoped `false` excludes the table/schema from automatic flush/merge/rewrite/orphan cleanup paths that honor this option. |
| Parquet writer properties | The provider currently uses the parquet crate defaults for compression, version, compression level, and row-group sizing. The corresponding DuckLake metadata options are validated and persisted for compatibility, but are not yet applied to provider-written Parquet files. |
| Commit retry count | `ducklake.max_retry_count = 10`. |
| Commit metadata | Built-in DataFusion commit messages are used unless a supported API supplies explicit metadata. `ducklake_set_commit_message` stores pending session metadata for supported paths only. |

## Reads

Reads use normal DataFusion SQL once a DuckLake table or catalog is registered:

```sql
SELECT * FROM lake.main.numbers;
SELECT id, name FROM lake.main.numbers WHERE id >= 10 ORDER BY id;
```

Snapshot time travel is configured at provider creation time:

- `ATTACH ... (SNAPSHOT_VERSION ...)`
- `ATTACH ... (SNAPSHOT_TIME ...)`
- `register_ducklake_catalog_at_snapshot`
- `DuckLakeTable::try_new(..., Some(SnapshotSelector::Version(...)))`
- Table-factory `snapshot_version` or `snapshot_timestamp`
- Table-function snapshot arguments

Snapshot-pinned providers are read-only.

## Table Function

Register a table function with `register_ducklake_table_function`, commonly as
`ducklake_scan`.

Supported forms:

```sql
SELECT * FROM ducklake_scan('metadata.sqlite', 'numbers');
SELECT * FROM ducklake_scan('metadata.sqlite', 'main', 'numbers');
SELECT * FROM ducklake_scan('metadata.sqlite', 'numbers', 'version', 1);
SELECT * FROM ducklake_scan('metadata.sqlite', 'main', 'numbers', 'timestamp', '2026-07-02 12:00:00Z');
```

Selectors:

| Selector | Value |
|---|---|
| `'version'` or `'snapshot_version'` | Snapshot id as integer or integer string. |
| `'timestamp'`, `'snapshot_timestamp'`, or `'as_of'` | DuckLake timestamp microseconds or timestamp string. |

## DuckLake Function Catalog

This section tracks the DuckDB DuckLake extension function surface against
`datafusion-ducklake-provider`. `Supported SQL` means the function can be invoked through
`DuckLakeSessionContext::sql`, `ducklake_sql`, or a registered DataFusion table
function today. `Supported SQL subset` means the DuckDB-shaped function exists,
but currently accepts only the documented subset of DuckDB's full argument or
data-shape surface. `Rust helper only` means the operation exists as a Rust API
but is not exposed as a DuckDB-compatible SQL function. `Not implemented` means
the SQL name is intercepted and returns a clear unsupported feature error
instead of silently falling through to DataFusion.

### Supported SQL Functions

| Function | Status | Description |
|---|---|---|
| `ducklake_scan(...)` | Supported SQL | DataFusion table function that scans a DuckLake table from a catalog location. |
| `ducklake_flush_inlined_data(...)` | Supported SQL | Flushes eligible inlined rows and inlined file deletions to Parquet. |
| `ducklake_merge_adjacent_files(...)` | Supported SQL | Compacts adjacent compatible data files into larger replacement files. |
| `ducklake_rewrite_data_files(...)` | Supported SQL | Rewrites data files whose delete-file coverage exceeds a threshold. |
| `ducklake_cleanup_old_files(...)` | Supported SQL | Deletes files previously scheduled for deletion once they are old enough. |
| `ducklake_delete_orphaned_files(...)` | Supported SQL | Deletes untracked Parquet files under the DuckLake data path. |
| `ducklake_expire_snapshots(...)` | Supported SQL | Removes old snapshots except the latest snapshot. |
| `ducklake_snapshots(...)` | Supported SQL | Lists snapshots and optional commit metadata. |
| `ducklake_current_snapshot(...)` | Supported SQL | Returns the latest snapshot id visible to the registered backend. |
| `ducklake_last_committed_snapshot(...)` | Supported SQL | Returns the latest committed backend snapshot id. |
| `ducklake_table_info(...)` | Supported SQL | Lists current DuckLake table metadata and file counts. |
| `ducklake_list_files(...)` | Supported SQL | Lists live data/delete files for a table and snapshot selector. |
| `ducklake_settings(...)` | Supported SQL | Shows backend type, extension version, and data path. |
| `ducklake_options(...)` | Supported SQL | Lists persisted DuckLake metadata options by scope. |
| `ducklake_table_insertions(...)` | Supported SQL | Reads inserted-row change-feed rows for a snapshot range. |
| `ducklake_table_deletions(...)` | Supported SQL | Reads deleted-row preimages for a snapshot range. |
| `ducklake_table_changes(...)` | Supported SQL | Reads combined insert/delete/update change-feed rows. |
| `ducklake_add_data_files(...)` | Supported SQL subset | Registers one local flat Parquet file as a DuckLake data file. |
| `ducklake_set_option(...)` | Supported SQL | Writes validated DuckLake metadata options at global/schema/table scope. |
| `ducklake_set_commit_message(...)` | Supported SQL hook | Stores pending commit metadata for the session; propagation into future commits is not complete yet. |

Supported maintenance SQL functions dispatch through the registered DuckLake
catalog backend (`sqlite`, `duckdb`, `postgres`, or `quack` when the
corresponding feature is enabled). Mutating functions are rejected on
snapshot-pinned catalogs.

### Additional Available Rust Helpers

These helper surfaces are available as Rust storage helpers but are not exposed
as DuckDB-compatible DataFusion SQL functions:

| DuckDB function or helper surface | Rust helper |
|---|---|
| DuckLake object and column tag metadata | `ducklake_storage::list_tags` |
| Catalog path listing | `ducklake_storage::list_catalog_paths` |
| Catalog database-size estimate | `ducklake_storage::catalog_database_size_bytes` |

The metadata SQL functions listed above are also available as Rust helpers such
as `ducklake_storage::list_snapshots`, `current_snapshot_id`,
`list_table_info`, `list_table_files`, `catalog_settings`, and `list_options`.
`ducklake_current_snapshot` and `ducklake_last_committed_snapshot` currently
resolve the latest backend snapshot; they do not model DuckDB's transaction-local
attached-catalog snapshot distinction for long-lived transactions.

### Not Implemented SQL Helpers

These DuckDB-reference names are parsed by the compatibility layer and return a
clear unsupported feature error today:

| Function | Status |
|---|---|
| `ducklake_commit(...)` | Not implemented: server-side commit helper. |

DuckDB also exposes catalog-bound aliases such as `lake.options()`,
`lake.table_changes(...)`, `lake.table_insertions(...)`,
`lake.table_deletions(...)`, `lake.add_data_files(...)`,
`lake.set_option(...)`, and `lake.set_commit_message(...)`; those aliases are
supported where the canonical function is supported.

#### `ducklake_scan`

```sql
ducklake_scan(location, table_name)
ducklake_scan(location, schema_name, table_name)
ducklake_scan(location, table_name, selector, selector_value)
ducklake_scan(location, schema_name, table_name, selector, selector_value)
```

Parameters:

| Parameter | Type | Description |
|---|---|---|
| `location` | string literal | Catalog location for the backend configured when the table function is registered. With default features this is a SQLite catalog path. |
| `schema_name` | string literal | Optional DuckLake schema. Defaults to `main`. |
| `table_name` | string literal | DuckLake table to scan. |
| `selector` | string literal | Optional snapshot selector: `version`, `snapshot_version`, `timestamp`, `snapshot_timestamp`, or `as_of`. |
| `selector_value` | integer, integer string, timestamp string | Snapshot id for version selectors, or timestamp for timestamp selectors. |

Result: the table rows at the selected snapshot.

#### `ducklake_flush_inlined_data`

```sql
CALL ducklake_flush_inlined_data(catalog);
CALL ducklake_flush_inlined_data(catalog, schema_name => schema_name);
CALL ducklake_flush_inlined_data(catalog, table_name => table_name);
CALL ducklake_flush_inlined_data(catalog, schema => schema_name, table => table_name);
SELECT * FROM ducklake_flush_inlined_data(catalog, table_name => table_name);
```

Parameters:

| Parameter | Type | Description |
|---|---|---|
| `catalog` | string literal or identifier | Registered DuckLake catalog name. |
| `schema_name` / `schema` | string literal or identifier | Optional schema. |
| `table_name` / `table` | string literal or identifier | Optional table. Defaults to `main` when no schema is supplied. |

Result columns:

| Column | Type | Description |
|---|---|---|
| `schema_name` | UTF-8 | DuckLake schema flushed. |
| `table_name` | UTF-8 | DuckLake table flushed. |
| `rows_flushed` | Int64 | Number of inlined rows materialized to Parquet. |

#### `ducklake_merge_adjacent_files`

```sql
CALL ducklake_merge_adjacent_files(catalog);
CALL ducklake_merge_adjacent_files(catalog, table_name);
CALL ducklake_merge_adjacent_files(
  catalog,
  table_name,
  schema => schema_name,
  min_file_size => bytes,
  max_file_size => bytes,
  max_compacted_files => count
);

SELECT * FROM ducklake_merge_adjacent_files(catalog, table_name, schema => schema_name);
```

Parameters:

| Parameter | Type | Description |
|---|---|---|
| `catalog` | string literal or identifier | Registered DuckLake catalog name. |
| `table_name` | string literal or identifier | Optional table. If omitted, all eligible tables are considered. |
| `schema` | string literal or identifier | Optional schema used with `table_name`. Defaults to normal catalog lookup. |
| `min_file_size` | nonnegative integer | Ignore source files smaller than this byte size. |
| `max_file_size` | positive integer | Ignore source files at or above this byte size. Must be greater than `min_file_size` when both are set. |
| `max_compacted_files` | positive integer | Maximum number of source files in one compaction group. |

Result columns:

| Column | Type | Description |
|---|---|---|
| `schema_name` | UTF-8 | DuckLake schema compacted. |
| `table_name` | UTF-8 | DuckLake table compacted. |
| `files_processed` | Int64 | Source files processed for one operation group. |
| `files_created` | Int64 | Replacement files created for one operation group. |

#### `ducklake_rewrite_data_files`

```sql
CALL ducklake_rewrite_data_files(catalog);
CALL ducklake_rewrite_data_files(catalog, table_name);
CALL ducklake_rewrite_data_files(
  catalog,
  table_name,
  schema => schema_name,
  delete_threshold => fraction
);

SELECT * FROM ducklake_rewrite_data_files(catalog, table_name, schema => schema_name);
```

Parameters:

| Parameter | Type | Description |
|---|---|---|
| `catalog` | string literal or identifier | Registered DuckLake catalog name. |
| `table_name` | string literal or identifier | Optional table. If omitted, all eligible tables are considered. |
| `schema` | string literal or identifier | Optional schema used with `table_name`. Defaults to normal catalog lookup. |
| `delete_threshold` | double in `[0, 1]` | Minimum deleted-row fraction before a file is rewritten. |

Result columns are the same as `ducklake_merge_adjacent_files`.

#### `ducklake_cleanup_old_files`

```sql
CALL ducklake_cleanup_old_files(
  catalog,
  older_than => timestamp,
  cleanup_all => boolean,
  dry_run => boolean
);

SELECT * FROM ducklake_cleanup_old_files(
  catalog,
  older_than => timestamp,
  cleanup_all => boolean,
  dry_run => boolean
);
```

Parameters:

| Parameter | Type | Description |
|---|---|---|
| `catalog` | string literal or identifier | Registered DuckLake catalog name. |
| `older_than` | timestamp literal | Delete scheduled files whose schedule time is before this timestamp. Integer microseconds and RFC3339/SQL timestamp strings are accepted. |
| `cleanup_all` | boolean | Ignore age filtering and select all scheduled files. Mutually exclusive with `older_than`. |
| `dry_run` | boolean | Return selected files without deleting them. |

Result: one `path` column containing files selected for cleanup.

#### `ducklake_delete_orphaned_files`

```sql
CALL ducklake_delete_orphaned_files(
  catalog,
  older_than => timestamp,
  cleanup_all => boolean,
  dry_run => boolean
);

SELECT * FROM ducklake_delete_orphaned_files(
  catalog,
  older_than => timestamp,
  cleanup_all => boolean,
  dry_run => boolean
);
```

Parameters and result match `ducklake_cleanup_old_files`, but the candidate set
comes from data-path files that are not tracked by the catalog.

#### `ducklake_expire_snapshots`

```sql
CALL ducklake_expire_snapshots(
  catalog,
  older_than => timestamp,
  versions => [snapshot_id, ...],
  dry_run => boolean
);

SELECT * FROM ducklake_expire_snapshots(
  catalog,
  older_than => timestamp,
  versions => [snapshot_id, ...],
  dry_run => boolean
);
```

Parameters:

| Parameter | Type | Description |
|---|---|---|
| `catalog` | string literal or identifier | Registered DuckLake catalog name. |
| `older_than` | timestamp literal | Expire snapshots older than this timestamp. Integer microseconds and RFC3339/SQL timestamp strings are accepted. Mutually exclusive with `versions`. |
| `versions` | list of unsigned integers | Explicit snapshot ids to expire. The latest snapshot is never expired. |
| `dry_run` | boolean | Return selected snapshots without removing them. |

Result columns are `snapshot_id`, `snapshot_time`, `schema_version`,
`next_catalog_id`, `next_file_id`, `changes_made`, `author`, `commit_message`,
and `commit_extra_info`. In the current DataFusion shim, `snapshot_time` is an
Int64 DuckLake timestamp value in microseconds, and the commit metadata columns
are nullable UTF-8 fields.

### DuckLake Metadata And Change-Feed Functions

These functions are part of the DuckDB DuckLake extension reference surface and
are exposed by `datafusion-ducklake-provider` through `DuckLakeSessionContext::sql` and
`ducklake_sql` for registered catalogs:

| DuckDB function | DataFusion status |
|---|---|
| `ducklake_snapshots` | Supported SQL; backed by `ducklake_storage::list_snapshots`. |
| `ducklake_current_snapshot` | Supported SQL; resolves the latest backend snapshot. |
| `ducklake_last_committed_snapshot` | Supported SQL; resolves the latest committed backend snapshot. |
| `ducklake_table_info` | Supported SQL; backed by `ducklake_storage::list_table_info`. |
| `ducklake_list_files` | Supported SQL; backed by `ducklake_storage::list_table_files`. |
| `ducklake_settings` | Supported SQL; backed by `ducklake_storage::catalog_settings`. |
| `ducklake_options` | Supported SQL; backed by `ducklake_storage::list_options`. |
| `ducklake_table_insertions` | Supported SQL for readable table snapshots. |
| `ducklake_table_deletions` | Supported SQL for readable table snapshots. |
| `ducklake_table_changes` | Supported SQL for readable table snapshots. |
| DuckLake object and column tags | Rust helper only: `ducklake_storage::list_tags`. |

#### `ducklake_snapshots`

```sql
ducklake_snapshots(catalog)
```

Parameters:

| Parameter | Type | Description |
|---|---|---|
| `catalog` | string literal | Attached DuckLake catalog name. |

Result columns:

| Column | Type | Description |
|---|---|---|
| `snapshot_id` | BIGINT | Snapshot id. |
| `snapshot_time` | TIMESTAMPTZ | Commit timestamp. |
| `schema_version` | BIGINT | Schema version active for the snapshot. |
| `changes` | MAP<VARCHAR, LIST<VARCHAR>> | Parsed change summary, such as created tables, altered tables, and inlined flushes. |
| `author` | VARCHAR | Snapshot author metadata. |
| `commit_message` | VARCHAR | Commit message metadata. |
| `commit_extra_info` | VARCHAR | Extra commit metadata. |

#### `ducklake_current_snapshot`

```sql
ducklake_current_snapshot(catalog)
```

Returns one `id` column with the snapshot id visible to the current DuckDB
transaction.

Rust status: `ducklake_storage::current_snapshot_id` resolves the latest backend
snapshot and is not transaction-local.

#### `ducklake_last_committed_snapshot`

```sql
ducklake_last_committed_snapshot(catalog)
```

Returns one `id` column with the latest committed snapshot id known by the
DuckDB DuckLake catalog.

Rust status: no exact public helper. Derive this from backend snapshots only
when DuckDB attached-catalog state semantics are not required.

#### `ducklake_table_info`

```sql
ducklake_table_info(catalog)
```

Result columns:

| Column | Type | Description |
|---|---|---|
| `table_name` | VARCHAR | Table name. |
| `schema_id` | BIGINT | DuckLake schema id. |
| `table_id` | BIGINT | DuckLake table id. |
| `table_uuid` | UUID | Stable table UUID. |
| `file_count` | BIGINT | Active data-file count. |
| `file_size_bytes` | BIGINT | Active data-file byte size. |
| `delete_file_count` | BIGINT | Active delete-file count. |
| `delete_file_size_bytes` | BIGINT | Active delete-file byte size. |

#### `ducklake_list_files`

```sql
ducklake_list_files(
  catalog,
  table_name,
  schema => schema_name,
  snapshot_version => snapshot_id,
  snapshot_time => timestamp
)
```

Parameters:

| Parameter | Type | Description |
|---|---|---|
| `catalog` | string literal | Attached DuckLake catalog name. |
| `table_name` | string literal | Table to inspect. |
| `schema` | string literal | Optional schema. |
| `snapshot_version` | BIGINT | Optional snapshot id. Mutually exclusive with `snapshot_time`. |
| `snapshot_time` | TIMESTAMPTZ | Optional timestamp selector. Mutually exclusive with `snapshot_version`. |

Result columns:

| Column | Type | Description |
|---|---|---|
| `data_file` | VARCHAR | Data-file path, or NULL for delete-only rows. |
| `data_file_size_bytes` | UBIGINT | Data-file size in bytes. |
| `data_file_footer_size` | UBIGINT | Data-file Parquet footer size. |
| `data_file_encryption_key` | BLOB | Data-file encryption key metadata. |
| `delete_file` | VARCHAR | Delete-file path, or NULL when no delete file is paired. |
| `delete_file_size_bytes` | UBIGINT | Delete-file size in bytes. |
| `delete_file_footer_size` | UBIGINT | Delete-file Parquet footer size. |
| `delete_file_encryption_key` | BLOB | Delete-file encryption key metadata. |

#### `ducklake_settings`

```sql
ducklake_settings(catalog)
```

Result columns:

| Column | Type | Description |
|---|---|---|
| `catalog_type` | VARCHAR | Normalized metadata backend type, such as `duckdb`, `sqlite`, or `postgres`. |
| `extension_version` | VARCHAR | DuckDB DuckLake extension version. |
| `data_path` | VARCHAR | Resolved DuckLake data path. |

#### `ducklake_options`

```sql
ducklake_options(catalog)
```

Result columns:

| Column | Type | Description |
|---|---|---|
| `option_name` | VARCHAR | DuckLake option key. |
| `description` | VARCHAR | DuckDB reference description when known. |
| `value` | VARCHAR | Persisted option value. |
| `scope` | VARCHAR | `GLOBAL`, `SCHEMA`, or `TABLE`. |
| `scope_entry` | VARCHAR | Schema or `schema.table` target for scoped options. |

#### `ducklake_table_insertions`

```sql
ducklake_table_insertions(catalog, schema_name, table_name, start_snapshot, end_snapshot)
```

Parameters:

| Parameter | Type | Description |
|---|---|---|
| `catalog` | string literal | Attached DuckLake catalog name. |
| `schema_name` | string literal | Schema containing the table. |
| `table_name` | string literal | Table to inspect. |
| `start_snapshot` | BIGINT or TIMESTAMPTZ | Lower snapshot bound. |
| `end_snapshot` | BIGINT or TIMESTAMPTZ | Upper snapshot bound and table lookup point. |

`start_snapshot` and `end_snapshot` use the same overload type: both BIGINT or
both TIMESTAMPTZ. Result rows are inserted rows in the interval, with the table's
columns plus DuckLake virtual columns such as `snapshot_id` and `rowid`.

DuckDB's catalog-bound alias is `catalog.table_insertions(table_name,
start_snapshot, end_snapshot)`. `datafusion-ducklake-provider` also supports this alias
and accepts `schema => 'schema_name'` for non-`main` schemas.

#### `ducklake_table_deletions`

```sql
ducklake_table_deletions(catalog, schema_name, table_name, start_snapshot, end_snapshot)
```

Parameters match `ducklake_table_insertions`. Result rows are deleted-row
preimages in the interval, with the table's columns plus DuckLake virtual
columns such as `snapshot_id` and `rowid`.

DuckDB's catalog-bound alias is `catalog.table_deletions(table_name,
start_snapshot, end_snapshot)`. `datafusion-ducklake-provider` also supports this alias
and accepts `schema => 'schema_name'` for non-`main` schemas.

#### `ducklake_table_changes`

```sql
ducklake_table_changes(catalog, schema_name, table_name, start_snapshot, end_snapshot)
```

DuckDB implements this as a table macro over `ducklake_table_insertions` and
`ducklake_table_deletions`.

Result: change-feed rows with `snapshot_id`, `rowid`, `change_type`, and the
table row columns. `change_type` is one of `insert`, `delete`,
`update_preimage`, or `update_postimage`.

DuckDB's catalog-bound alias is `catalog.table_changes(table_name,
start_snapshot, end_snapshot)`. `datafusion-ducklake-provider` also supports this alias
and accepts `schema => 'schema_name'` for non-`main` schemas.

Current limitations: change-feed functions are implemented through snapshot
scans of table rows. They cover ordinary insert/delete/update visibility for
readable snapshots, but complex schema evolution and table drop/recreate windows
are still limited compared with DuckDB's in-engine table macros.

### DuckDB Reference Mutation and Integration Functions

These functions either mutate DuckLake catalogs or support DuckDB extension
integration. `datafusion-ducklake-provider` implements the user-facing subset listed
below and keeps unsupported cases as clear unsupported feature errors.

#### `ducklake_add_data_files`

```sql
ducklake_add_data_files(
  catalog,
  table_name,
  path_or_paths,
  allow_missing => boolean,
  ignore_extra_columns => boolean,
  hive_partitioning => boolean,
  schema => schema_name
)
```

Parameters:

| Parameter | Type | Description |
|---|---|---|
| `catalog` | string literal | Attached DuckLake catalog name. |
| `table_name` | string literal | Existing DuckLake table. |
| `path_or_paths` | VARCHAR or LIST<VARCHAR> | DuckDB accepts a Parquet file path, glob, or list of paths/globs. Current DataFusion support is one local file path. |
| `allow_missing` | boolean | DuckDB allows table columns to be absent from added files where compatible. Current DataFusion support parses the option but still requires all table columns to be present. |
| `ignore_extra_columns` | boolean | Ignore file columns not present in the DuckLake table. |
| `hive_partitioning` | boolean | DuckDB can parse Hive partition paths. Current DataFusion support accepts omitted/false values and returns an unsupported feature error for true. |
| `schema` | string literal | Optional schema. |

DuckDB declares a `filename` result column, but the function is primarily a
catalog mutation that appends existing Parquet files.

Current DataFusion SQL status: supported subset. The implemented path registers
one local, flat Parquet file into an existing non-partitioned table, validates
column names and compatible scalar types, records file size and footer size, and
returns the registered absolute filename. Lists, globs, object-store paths, Hive
partition discovery, partitioned target tables, nested-column mapping, and
missing-column default materialization return clear unsupported feature
errors.

#### `ducklake_set_option`

```sql
ducklake_set_option(
  catalog,
  option_name,
  value,
  schema => schema_name,
  table_name => table_name
)
```

Parameters:

| Parameter | Type | Description |
|---|---|---|
| `catalog` | string literal | Attached DuckLake catalog name. |
| `option_name` | string literal | Option key listed below. |
| `value` | any literal coercible to the option type | New option value. |
| `schema` | string literal | Optional schema scope. |
| `table_name` | string literal | Optional table scope. Requires normal table lookup. |

DuckDB-supported option names:

| Option | Value type | Default or effective behavior | Description |
|---|---|---|---|
| `data_inlining_row_limit` | unsigned integer | session `ducklake.default_data_inlining_row_limit`, then `10` | Maximum total rows for one append operation to be stored as inlined metadata. A zero value disables inlined appends and writes inserts directly to Parquet files. |
| `parquet_compression` | string | parquet crate default | Parquet codec: `uncompressed`, `snappy`, `gzip`, `zstd`, `brotli`, `lz4`, or `lz4_raw`. Validated and persisted; not yet applied to provider-written files. |
| `parquet_version` | unsigned integer | parquet crate default | Parquet version `1` or `2`. Validated and persisted; not yet applied to provider-written files. |
| `parquet_compression_level` | unsigned integer | parquet crate default | Parquet codec compression level. Validated and persisted; not yet applied to provider-written files. |
| `parquet_row_group_size` | unsigned integer | parquet crate default | Parquet rows per row group. Must be greater than zero. Validated and persisted; not yet applied to provider-written files. |
| `parquet_row_group_size_bytes` | size string or integer | parquet crate default | Target bytes per Parquet row group. Must be greater than zero. Validated and persisted; not yet applied to provider-written files. |
| `target_file_size` | size string or integer | 512 MiB fallback | Target output file size for insertion and compaction. Session `ducklake.target_file_size` overrides metadata for write planning. |
| `require_commit_message` | boolean | `false` | Require explicit commit metadata before committing a snapshot where supported. |
| `rewrite_delete_threshold` | double in `[0, 1]` | `0.95` | Default threshold used by data-file rewrite compaction. |
| `hive_file_pattern` | boolean | `true` | Write partitioned data in Hive-style folder layout. |
| `delete_older_than` | interval string | `2 days` for cleanup-old-files when unset | Default age cutoff for file cleanup functions. |
| `expire_older_than` | interval string | unset | Default age cutoff for snapshot expiration. When unset, expiration requires explicit versions or an explicit age argument. |
| `auto_compact` | boolean | `true` | Enable automatic participation in flush/merge/rewrite/orphan cleanup. |
| `per_thread_output` | boolean | not used by DataFusion writer | DuckDB writer option accepted for compatibility; DataFusion writes are planned by the provider, not DuckDB's per-thread output path. |
| `write_deletion_vectors` | boolean | `false` | Experimental Iceberg V3 deletion-vector output. |
| `sort_on_insert` | boolean | `true` | Sort inserted rows according to active `SET SORTED BY` metadata. |

Set `data_inlining_row_limit` to `0` to disable inlined appends:

```sql
CALL ducklake_set_option('lake', 'data_inlining_row_limit', 0);
```

With the default setting, one append operation may be inlined only when the
backend supports inlined appends, the table is eligible for inlining, and the
total row count for that append stays within the configured limit. DataFusion
may deliver one SQL `INSERT` as multiple record batches; the limit is checked
across all batches for that append. If the append would exceed the limit, that
append is written as Parquet data files. Previously committed inlined rows are
not automatically flushed just because a later append crosses the threshold.

Current provider append-time inlining eligibility is conservative: the backend
must support inlined appends, and the write schema must use supported
inlined-write types. Partitioned tables are supported; partition values are
derived from the inlined row values when the rows are later flushed to Parquet.
Supported inlined-write shapes include scalar, struct, list, and map columns;
unsupported schemas use the Parquet append path. CTAS currently uses the
Parquet path even when ordinary appends to the same table would inline.

`ducklake_options` may also display metadata keys such as `version`,
`created_by`, `data_path`, and `encrypted`; these are catalog metadata, not
generally mutable options in this project.

Current DataFusion SQL status: supported. The function validates and persists
DuckLake metadata options at global, schema, or table scope for SQLite,
DuckDB-file, Postgres, and Quack catalogs.

#### `ducklake_set_commit_message`

```sql
ducklake_set_commit_message(
  catalog,
  author,
  commit_message,
  extra_info => json_or_text
)
```

DuckDB sets commit metadata for the current transaction and declares a `Success`
boolean result.

Current DataFusion SQL status: supported as a session hook. The function accepts
the DuckDB-shaped arguments and stores pending commit metadata on the
`DuckLakeConfig`; full propagation of that metadata into every future snapshot
commit path is not complete yet.

#### `ducklake_commit`

```sql
ducklake_commit(
  metadata_schema_name,
  schema_version,
  max_retry_count => count,
  retry_wait_ms => milliseconds,
  retry_backoff => factor
)
```

Server-side DuckDB commit helper. Current DataFusion SQL status: not
implemented.

Result columns:

| Column | Type | Description |
|---|---|---|
| `committed_snapshot_id` | BIGINT | Snapshot id committed by the helper. |
| `committed_schema_version` | BIGINT | Schema version committed by the helper. |
| `had_flushes` | BOOLEAN | Whether commit-time flushes were performed. |

#### DuckDB Secret Provider

DuckDB registers a DuckLake secret provider, not a `ducklake_*` SQL function:

```sql
CREATE SECRET name (
  TYPE ducklake,
  PROVIDER config,
  metadata_path '...',
  data_path '...',
  metadata_schema '...',
  metadata_catalog '...',
  metadata_parameters MAP {'key': 'value'},
  encrypted false
);
```

`metadata_path` is required by the DuckDB reference implementation. This project
does not expose DuckDB's secret-manager SQL surface.

#### `murmur3_32`

```sql
murmur3_32(value)
```

DuckDB registers this scalar function for Iceberg-compatible bucket partitioning.
It returns a signed 32-bit integer hash. `datafusion-ducklake-provider` implements the
same hashing logic internally for partition pruning but does not register a
DataFusion SQL scalar.

## External Table Factory

`DuckLakeTableFactory` accepts external-table commands with file type
`ducklake`. Applications usually construct `CreateExternalTable` directly. SQL
frontends that expose DataFusion external tables can pass the same options.

Common options:

```text
backend = sqlite | duckdb | duckdb-file | postgres | postgresql | quack | duckdb-quack
schema = main
table = numbers
snapshot_version = 1
snapshot_timestamp = 2026-07-02 12:00:00Z
virtual_columns = true
object_store_url = s3://bucket
object_store_config.aws_endpoint = http://localhost:9000
```

See `docs/user-guide.md` for a Rust factory example.

## DML

DuckLake tables support DataFusion provider writes for latest, unpinned
providers:

```sql
INSERT INTO lake.main.numbers VALUES (1, 'one'), (2, 'two');
INSERT INTO lake.main.numbers SELECT id, name FROM staging;

DELETE FROM lake.main.numbers WHERE id = 2;
DELETE FROM lake.main.numbers;

UPDATE lake.main.numbers SET name = 'two updated' WHERE id = 2;
UPDATE lake.main.numbers SET name = upper(name), id = id + 10 WHERE id < 10;
```

Notes:

- Filterless `DELETE FROM table` is treated as a metadata-only truncate when the
  table shape permits it.
- `UPDATE` writes old-row delete metadata plus replacement rows in one snapshot.
- Writes fail on snapshot-pinned providers.
- Generated columns and primary/unique/foreign-key/check constraints are not
  supported.

### DuckDB-Style Mutation Rewrites

`ducklake_sql` can rewrite a narrow DuckDB-style joined mutation shape when the
join can be reduced to source key literals:

```sql
UPDATE target
SET value = 'updated'
FROM source
WHERE target.id = source.id;

DELETE FROM target
USING source
WHERE target.id = source.id;
```

The supported shape is intentionally narrow: one target table, one source
relation, no target alias, no source joins, and assignments that do not refer to
source columns. Other shapes delegate to DataFusion or fail normally.

## Catalog DDL

Whole-catalog registration exposes DataFusion catalog-provider DDL:

```sql
CREATE SCHEMA lake.analytics;
DROP SCHEMA lake.analytics;
DROP SCHEMA lake.analytics CASCADE;

CREATE TABLE lake.main.created (id INT NOT NULL, name VARCHAR);
CREATE TABLE lake.main.ctas AS SELECT * FROM staging;
DROP TABLE lake.main.created;

CREATE VIEW lake.main.v_numbers AS SELECT id, name FROM lake.main.numbers;
DROP VIEW lake.main.v_numbers;
```

`DROP VIEW` should be executed through `ducklake_sql` when you need DuckLake view
metadata to close rather than only deregistering a DataFusion table object.

### Nested Schemas

A DuckLake `1.1` catalog can hold schemas inside schemas. Through
`ducklake_sql`, name each level of the path:

```sql
CREATE SCHEMA lake.sales;
CREATE SCHEMA lake.sales.europe;
CREATE TABLE lake.sales.europe.orders (id INT);
SELECT * FROM lake.sales.europe.orders;
DROP SCHEMA lake.sales CASCADE;
```

DataFusion itself knows one schema level, so a nested schema is registered
as one schema whose name joins the path with dots. The table above is also
`lake."sales.europe".orders`, and that is the name plain DataFusion APIs and
`SHOW TABLES` use.

- The parent schema must exist. In a `1.0` catalog, creating a nested schema
  fails with `DuckLake 1.0 does not support nested schemas`.
- `DROP SCHEMA` of a schema that has nested schemas needs `CASCADE`, and then
  drops them and their tables and views too.
- A schema that is not nested may itself have a dot in its name
  (`CREATE SCHEMA lake."a.b"`). If a nested schema `a` / `b` exists as well,
  the name `a.b` refers to the schema that is not nested.
- A path is rewritten in table names only. A column reference that spells
  out the schema path (`lake.sales.europe.orders.id`) is not supported; use
  a table alias.

SQLite-backed catalogs also support:

```sql
COMMENT ON VIEW lake.main.v_numbers IS 'visible in DuckLake metadata';
COMMENT ON VIEW lake.main.v_numbers IS NULL;
```

`COMMENT ON VIEW IF EXISTS` is not supported.

In a `1.1` catalog, a column of a view can be commented as well:

```sql
COMMENT ON COLUMN lake.main.v_numbers.name IS 'display name';
COMMENT ON COLUMN lake.main.v_numbers.name IS NULL;
```

In a `1.0` catalog this fails with
`DuckLake 1.0 does not support COMMENT ON COLUMN for views`.

## Variant Columns

With the `variant` cargo feature, which is on by default,
`DuckLakeSessionContext` registers the types and functions of
[`datafusion-variant`](https://crates.io/crates/datafusion-variant). A plain
`SessionContext` gets them from `register_ducklake_variant_support`.

```sql
CREATE TABLE lake.main.events (id INT, payload VARIANT);
INSERT INTO lake.main.events VALUES
  (1, parse_json('{"user": "ada", "tags": ["a", "b"], "n": 3}')),
  (2, parse_json('{"user": "bob", "n": 12}'));
SELECT id,
       payload:user::VARCHAR AS user,
       variant_get(payload, '$.tags[0]', 'VARCHAR') AS first_tag,
       to_json(payload) AS json
FROM lake.main.events;
```

- `parse_json(text)` builds a variant from JSON, and `to_json(v)` renders one
  as JSON.
- `variant_get(v, path)` returns the variant at `path`, and
  `variant_get(v, path, type)` casts it to a SQL type. A path starts with `$`
  and continues with `.field`, `['field']` and `[n]` steps.
  `try_variant_get` returns `NULL` instead of failing on a value it cannot
  cast.
- `v:field` is `variant_get(v, '$.field')`, and a cast of it, such as
  `v:n::BIGINT`, is the typed `variant_get`.

A variant column is exposed as the Parquet Variant layout: a struct of
`metadata` and `value` binary children tagged with the `arrow.parquet.variant`
extension type.

### Writing Variant Columns

A top-level variant column is written to Parquet shredded as DuckDB shreds
it. For each path the most common value type of the file's first row group
becomes a typed column; values of another type stay in the variant's `value`.
Each path whose values are all shredded or `NULL` gets a
`ducklake_file_variant_stats` row and an entry in the column's `extra_stats`.
A filter on `variant_get(v, path, type)` or `v:field::type` uses these stats
to skip data files.

Rows are inlined when the catalog can hold a variant: natively in DuckDB-file
and Quack catalogs, and as Parquet Variant bytes in SQLite and Postgres
catalogs at DuckLake `1.1`. A `1.0` SQLite or Postgres catalog writes them to
data files, as DuckDB does.

A variant inside a list, struct or map is read but not written. See
[known-limitations.md](known-limitations.md#variant).

## Alter Table

Use `ducklake_sql` for DuckLake-specific `ALTER TABLE` coverage, especially
nested paths.

### Add Column

```sql
ALTER TABLE lake.main.numbers ADD COLUMN active BOOLEAN DEFAULT true;
ALTER TABLE lake.main.numbers ADD COLUMN IF NOT EXISTS score DOUBLE;
ALTER TABLE lake.main.nested ADD COLUMN payload.child VARCHAR DEFAULT 'x';
```

Rules:

- `FIRST` and `AFTER` column-position clauses are not supported.
- `NOT NULL` new columns require a non-NULL default.
- Generated columns and extra column constraints are not supported.
- Nested paths use dotted DuckDB-style paths through `ducklake_sql`.
- In a `1.1` catalog the column type may also be `TIMESTAMPTZ_NS`
  (nanosecond timestamp with time zone) or `"NULL"` (a column that holds
  only NULL). A `1.0` catalog rejects both. A DataFusion
  `TIMESTAMP WITH TIME ZONE` column is still created as `timestamptz`.

### Drop Column

```sql
ALTER TABLE lake.main.numbers DROP COLUMN score;
ALTER TABLE lake.main.nested DROP COLUMN payload.child;
```

Only one dropped column is supported per statement. `CASCADE` and `RESTRICT`
drop-column behavior is not supported.

### Rename Column

```sql
ALTER TABLE lake.main.numbers RENAME COLUMN name TO label;
ALTER TABLE lake.main.nested RENAME COLUMN payload.old_name TO new_name;
```

Nested rename changes only the final path component.

### Defaults

```sql
ALTER TABLE lake.main.numbers ALTER COLUMN name SET DEFAULT 'unknown';
ALTER TABLE lake.main.numbers ALTER COLUMN name DROP DEFAULT;
ALTER TABLE lake.main.nested ALTER COLUMN payload.child SET DEFAULT 'x';
```

Literal defaults are stored as DuckDB literal defaults. Non-subquery expressions
may be stored as DuckDB expression defaults where supported. Defaults with
subqueries are not supported.

### Nullability

```sql
ALTER TABLE lake.main.numbers ALTER COLUMN name SET NOT NULL;
ALTER TABLE lake.main.numbers ALTER COLUMN name DROP NOT NULL;
ALTER TABLE lake.main.nested ALTER COLUMN payload.child SET NOT NULL;
```

For SQLite transactions, `SET NOT NULL` validates transaction-visible rows before
committing the metadata change.

### Type Changes

```sql
ALTER TABLE lake.main.numbers ALTER COLUMN id SET DATA TYPE BIGINT;
ALTER TABLE lake.main.nested ALTER COLUMN payload.child SET DATA TYPE VARCHAR;
ALTER TABLE lake.main.nested ALTER COLUMN payload SET DATA TYPE STRUCT(child VARCHAR, score DOUBLE);
```

Supported primitive changes follow DuckLake-compatible widening rules. Complex
type-tree replacements are supported for the implemented struct/list/map shapes.
Unsupported or unsafe conversions fail closed.

### Rename Table

```sql
ALTER TABLE lake.main.numbers RENAME TO renamed_numbers;
ALTER TABLE lake.main.numbers RENAME TO archive.renamed_numbers;
```

Renaming to a different catalog is not supported.

## Partitioning

DuckLake partition metadata can be changed through DuckDB-style DDL:

```sql
ALTER TABLE lake.main.events SET PARTITIONED BY (event_date);
ALTER TABLE lake.main.events SET PARTITIONED BY (year(event_ts), month(event_ts));
ALTER TABLE lake.main.events RESET PARTITIONED BY;
```

Supported transforms are `year`, `month`, `day`, `hour`, `bucket(n, column)`
and, in `1.1` catalogs, `epoch_year`, `epoch_month`, `epoch_day` and
`epoch_hour`. The `epoch_*` transforms count whole units since 1970-01-01 in
UTC (so `epoch_month` of March 2020 is `602`) and take a date or timestamp
column. Unknown transform functions fail closed.

## Sorting

DuckLake sort metadata can be changed through DuckDB-style DDL:

```sql
ALTER TABLE lake.main.events SET SORTED BY (event_date, id);
ALTER TABLE lake.main.events SET SORTED BY (event_date DESC NULLS LAST);
ALTER TABLE lake.main.events RESET SORTED BY;
```

When `sort_on_insert` resolves true in DuckLake metadata, append and inlined
append paths sort new data using the active sort metadata.

## Maintenance SQL

Maintenance SQL is available through `DuckLakeSessionContext::sql` or
`ducklake_sql` for DuckLake catalogs registered in the `SessionContext`. The
shim dispatches through the registered backend (`sqlite`, `duckdb`, `postgres`,
or `quack` when the corresponding feature is enabled), so callers do not need a
SQLite-specific path. Programmatic maintenance helpers use the same
provider/storage operations.

Maintenance SQL mutates latest catalogs only. Snapshot-pinned catalogs are
read-only and are rejected before physical work starts.

### Flush Inlined Data

```sql
CALL ducklake_flush_inlined_data('lake');
CALL ducklake_flush_inlined_data(lake);
```

The call flushes eligible inlined rows and inlined file deletions for the
catalog, then refreshes registered DuckLake catalog providers. Inlined appends
are enabled by default for eligible small appends; set metadata option
`data_inlining_row_limit` to `0` to disable them.

### Merge Adjacent Files

```sql
CALL ducklake_merge_adjacent_files('lake');
CALL ducklake_merge_adjacent_files('lake', 'numbers');
CALL ducklake_merge_adjacent_files(
  'lake',
  'numbers',
  schema => 'main',
  min_file_size => 0,
  max_file_size => 134217728,
  max_compacted_files => 16
);

SELECT *
FROM ducklake_merge_adjacent_files('lake', 'numbers', schema => 'main');
```

Result columns:

| Column | Type | Meaning |
|---|---|---|
| `schema_name` | UTF-8 | DuckLake schema compacted. |
| `table_name` | UTF-8 | DuckLake table compacted. |
| `files_processed` | Int64 | Source files processed for one operation group. |
| `files_created` | Int64 | Replacement files created for one operation group. |

### Rewrite Data Files

```sql
CALL ducklake_rewrite_data_files('lake');
CALL ducklake_rewrite_data_files('lake', 'numbers');
CALL ducklake_rewrite_data_files(
  'lake',
  'numbers',
  schema => 'main',
  delete_threshold => 0.5
);

SELECT *
FROM ducklake_rewrite_data_files('lake', 'numbers', schema => 'main');
```

`delete_threshold` must be between `0` and `1`.

## Programmatic Maintenance

Use programmatic helpers when the host application already owns backend handles
or when you need options not represented by the SQL shim:

```rust,no_run
use datafusion_ducklake_provider::{
    cleanup_old_files, cleanup_orphan_files, expire_snapshots,
    flush_inlined_data_for_catalog, merge_adjacent_files_for_catalog,
    rewrite_data_files_for_catalog, MergeAdjacentOptions, RewriteDataFilesOptions,
};
use ducklake_storage::{CleanupOldFilesOptions, ExpireSnapshotsOptions};

# async fn example<B: ducklake_storage::CatalogBackend>(
#     ctx: &datafusion_ducklake_provider::datafusion::prelude::SessionContext,
#     backend: &B,
# ) -> datafusion_ducklake_provider::datafusion::error::Result<()> {
let cutoff_micros = 0;
flush_inlined_data_for_catalog(&ctx.state(), backend, None, None).await?;
merge_adjacent_files_for_catalog(&ctx.state(), backend, None, None, MergeAdjacentOptions::default()).await?;
rewrite_data_files_for_catalog(&ctx.state(), backend, None, None, RewriteDataFilesOptions::default()).await?;
expire_snapshots(backend, ExpireSnapshotsOptions::older_than(cutoff_micros)).await?;
cleanup_old_files(&ctx.state(), backend, CleanupOldFilesOptions::cleanup_all()).await?;
cleanup_orphan_files(&ctx.state(), backend, CleanupOldFilesOptions::cleanup_all()).await?;
# Ok(())
# }
```

## SQLite Transactions

`ducklake_sql` implements a SQLite transaction shim for a single registered
SQLite DuckLake catalog:

```sql
BEGIN;
INSERT INTO lake.main.numbers VALUES (4, 'four');
UPDATE lake.main.numbers SET name = 'FOUR' WHERE id = 4;
COMMIT;
```

Accepted transaction commands:

```sql
BEGIN;
BEGIN TRANSACTION;
START TRANSACTION;
COMMIT;
COMMIT TRANSACTION;
ROLLBACK;
ROLLBACK TRANSACTION;
```

The shim executes against a shadow metadata catalog and commits back to the real
catalog when possible. If the real catalog moved, replayable statements such as
`CREATE TABLE`, `CREATE VIEW`, and `INSERT` may be replayed from latest;
non-replayable conflicts fail closed.

## Virtual Columns

Virtual columns are opt-in:

```rust,no_run
# use std::sync::Arc;
# use datafusion_ducklake_provider::{register_ducklake_catalog_with_virtual_columns, datafusion::prelude::SessionContext};
# use ducklake_storage::sqlite::SqliteCatalog;
# async fn example() -> Result<(), Box<dyn std::error::Error>> {
let ctx = SessionContext::new();
register_ducklake_catalog_with_virtual_columns(
    &ctx,
    "lake",
    Arc::new(SqliteCatalog::new("metadata.sqlite")),
)
.await?;
# Ok(())
# }
```

Then explicit references can be used:

```sql
SELECT rowid, snapshot_id, filename, file_row_number, file_index
FROM lake.main.numbers;
```

Plain `SELECT *` remains DuckDB-compatible by hiding virtual columns unless the
virtual-column analyzer rewrites an explicit DuckDB-style wildcard expression
through `ducklake_sql`.

## Unsupported SQL Surface

The following are not general project goals unless tied to DuckLake
compatibility:

- Broad DuckDB SQL dialect parity.
- DuckDB `USE`, secret-manager, and macro helper surfaces as DataFusion SQL
  features.
- Secret-backed DuckLake `ATTACH 'ducklake:'` and `ATTACH 'ducklake:<secret>'`.
- Arbitrary DuckDB maintenance functions beyond the implemented DuckLake
  maintenance shims.
- Generated columns and relational constraints.
- Encrypted catalogs or encrypted data/delete files.
- Unsupported file formats and unsafe type conversions.

Unsupported DuckLake behavior should fail closed rather than silently producing
incorrect metadata or rows.
