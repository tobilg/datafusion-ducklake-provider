# Changelog

All notable changes to this project will be documented in this file.

The Rust crates follow semantic versioning. The project is licensed under MIT.

## 0.3.0 - 2026-12-18

- Added DuckLake `1.1` catalog support next to `1.0`. New catalogs are created
  at `1.1` unless the `DUCKLAKE_VERSION` attach option or the
  `ducklake.default_version` session setting (`SET ducklake_default_version`)
  selects `1.0`. Existing catalogs keep their version.
- `ATTACH ... (AUTOMATIC_MIGRATION true)` now migrates a `1.0` catalog to
  `1.1` on the SQLite, DuckDB-file, Postgres and Quack backends. Attaching
  with a `DUCKLAKE_VERSION` older than the catalog, or newer without
  `AUTOMATIC_MIGRATION`, is rejected.
- In `1.1` catalogs, top-level column names starting with `_ducklake_` are
  reserved, and inlined data tables use the `_ducklake_row_id`,
  `_ducklake_begin_snapshot` and `_ducklake_end_snapshot` system columns.
- In `1.1` catalogs, data files and Parquet delete files record their
  `row_group_count`, files registered with `ducklake_add_data_files`
  included, and file and table column statistics record `min_is_exact` and
  `max_is_exact`. `AppendFile`, `DeleteFileCommit`, `FileColumnStats` and
  `TableColumnStats` gain the matching fields.
- Added nested schemas for `1.1` catalogs. `CREATE SCHEMA lake.sales.europe`
  creates schema `europe` in schema `sales`, and its tables are addressed as
  `lake.sales.europe.orders`. To DataFusion a nested schema is one schema
  with a dotted name (`lake."sales.europe"`). `DROP SCHEMA` of a schema that
  has nested schemas needs `CASCADE`. `SchemaEntry` gains `parent_schema_id`
  and `schema_path`, and `CreateSchemaCommit` gains `parent_schema`.
- Added the `timestamptz_ns` and `null` column types for `1.1` catalogs
  (`TIMESTAMPTZ_NS` and `"NULL"` in `ALTER TABLE ... ADD COLUMN`). Inlined
  rows of these types are read from every backend.
- Added the `epoch_year`, `epoch_month`, `epoch_day` and `epoch_hour`
  partition transforms for `1.1` catalogs.
- Added DuckLake `variant` columns through `datafusion-variant`, behind the
  new `variant` cargo feature of the provider and the CLI, which is on by
  default. Variants are read from Parquet files, shredded or not and also
  inside lists, structs and maps, and from the inlined data of every backend.
  Top-level variant columns are written to Parquet shredded as DuckDB shreds
  them, with `ducklake_file_variant_stats` rows and `extra_stats`, and
  filters on `variant_get` and `v:field` paths skip data files by those
  stats. Rows are inlined natively in DuckDB-file and Quack catalogs and as
  Parquet Variant bytes in SQLite and Postgres `1.1` catalogs; variants
  inside lists, structs and maps are inlined too, and, as in DuckDB, cannot
  be written to data files. A variant column default is read and written as
  a string variant, as DuckDB does. `MAP(K, VARIANT)` column types keep the
  variant, and an element of a list of variants (`l[1]`) is a variant.
  `DuckLakeSessionContext` registers the `datafusion-variant` functions, and
  `register_ducklake_variant_support` registers them in a plain
  `SessionContext`. `CatalogBackend` gains `inlines_variant_natively`.
- Float and double column statistics are now written as DuckDB writes them,
  such as `0.0`, `2.5` and `1e+20`.
- Column statistics now follow DuckDB more closely: struct, list and map
  columns get no stats of their own, only their leaf fields do; a table
  minimum or maximum with a NUL byte is stored as unknown; and a bound
  unknown beside a known one stays unknown. When a table's bounds are all
  unknown, the next write decides from the rows the table holds whether
  they can be known again, as DuckDB does.
- Inserts now give the columns they leave out the column's literal default
  instead of NULL. Expression defaults still give NULL.
- `CREATE TABLE` names the element of a list column `element`, as DuckDB
  does, instead of Arrow's `item`.
- Structs, lists and maps are now inlined when the inlining limit is given
  at `ATTACH` (`DATA_INLINING_ROW_LIMIT`), which failed before.
- A PostgreSQL catalog now stores a stats bound with a NUL byte as unknown,
  and writes a struct, list or map holding a string with a NUL byte to a
  data file instead of inlining it, as DuckDB does. `CatalogBackend` gains
  `inlined_nested_values_hold_nul`.
- Inserts, updates and deletes on a table with no stored
  `data_inlining_row_limit` now fall back to the session
  `ducklake.default_data_inlining_row_limit`, 10 by default, as in DuckDB and
  as documented. Before, they never inlined; `CREATE TABLE AS` already used
  the session default.
- The integration compose stack runs MinIO from Chainguard's `minio` and
  `minio-client` images, since `minio/minio` and `minio/mc` are no longer
  published.
- `scripts/prepare-release.py` also takes release notes under an undated
  `## X.Y.Z` heading.
- `ducklake-storage` now depends on `sqlparser` only with a backend feature
  and on `object_store` only with `object-store-s3`. Builds with a single
  backend feature, such as `postgres` or `quack` alone, no longer warn about
  unused code, and its tests build without warnings with any single backend
  feature. CI now lints each storage backend on its own.
- Added `COMMENT ON COLUMN` for view columns on SQLite-backed `1.1` catalogs.
- Deletion vector (Puffin) files that hold the deletes of several snapshots
  are now read, and flushing inlined deletes of several snapshots writes one
  such file in a `1.1` catalog.
- In `1.1` catalogs, `ducklake_merge_adjacent_files` now merges files written
  before and after a column was added into one file. Files written before a
  column was dropped, renamed or retyped are still merged on their own.
- Fixed `ALTER TABLE ... ADD COLUMN` failing with "ADD COLUMN id already
  exists" on tables whose column ids were not below the catalog id counter,
  such as the first table of a catalog when it has two or more columns. New
  column ids are now above every id the table has used. `CatalogBackend`
  gains `next_column_id`.
- Fixed inlined rows that could no longer be read after a later schema change
  anywhere in the catalog, such as creating another table. Table creation and
  column or partitioning changes now record a `ducklake_schema_versions` row,
  and a table keeps one inlined data table until its own columns change.
  Catalogs written by earlier releases are read correctly without changes.
- The Quack backend now speaks Quack protocol version 3 and reads the DuckDB
  `2.0` string vector layout, so it needs a DuckDB `2.0` Quack server.
  Server-side commits stage the columns the DuckLake `1.1` extension expects.
- `ducklake_catalog::SUPPORTED_VERSION` is replaced by `DuckLakeVersion`, and
  `DuckLakeCatalogInitOptions` gains `ducklake_version` and
  `default_new_catalog_version`.
- Updated DataFusion and its companion crates to `56.0.0`, Arrow and Parquet
  to `60.2.0`, `object_store` to `0.14.3`, `sqlparser` to `0.63.0`, the
  bundled `duckdb` crate to `1.20001.0` (DuckDB `2.0.1`), `rusqlite` to
  `0.44.0`, and the workspace minimum supported Rust version to `1.95`.
- Advanced the DuckLake and DuckDB Quack compatibility-reference submodules to
  the `v2.0-cyanoptera` branch and made DuckDB `2.0.1` the reference CLI.
- Reads of Parquet files whose timestamp or time precision is finer than the
  column type now round half away from zero, matching DuckDB `2.0`, instead
  of truncating.
- The upstream oracle coverage gate now applies to the coverage baseline in
  `scripts/ducklake-upstream-baseline.txt`; upstream tests added after it are
  reported separately until they are triaged.

## 0.2.0 - 2026-08-30

- Updated DataFusion and its companion crates to `55.0.0`, Arrow and Parquet
  to `59.2.0`, the bundled `duckdb` crate to `1.10505.0`, and the workspace
  minimum supported Rust version to `1.94`.
- Advanced the DuckLake and DuckDB Quack compatibility-reference submodules to
  the latest configured `v1.5-variegata` branch revisions.
- Renamed the DataFusion provider crate to `datafusion-ducklake-provider`.
- Added tag-based crates.io release automation for `ducklake-catalog`,
  `ducklake-storage`, `datafusion-ducklake-provider`, and
  `datafusion-ducklake-cli`.
- Added `datafusion-ducklake-cli`, installing the `ducklake-cli` SQL shell for
  interactive and scriptable `DuckLakeSessionContext` sessions.

## 0.1.0 - 2026-07-09

- Initial open-source release line for DuckLake catalog logic, async storage
  backends, and DataFusion provider integration.
- Includes SQLite, DuckDB-file, Postgres, and Quack catalog backend support,
  S3-compatible object-store support, DuckLake convenience SQL, write and
  maintenance helpers, the `ducklake-cli` SQL shell, and upstream DuckLake
  compatibility test infrastructure.
