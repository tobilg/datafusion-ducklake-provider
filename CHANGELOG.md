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
  `row_group_count`, and file and table column statistics record
  `min_is_exact` and `max_is_exact`. `AppendFile`, `DeleteFileCommit`,
  `FileColumnStats` and `TableColumnStats` gain the matching fields.
- Added nested schemas for `1.1` catalogs. `CREATE SCHEMA lake.sales.europe`
  creates schema `europe` in schema `sales`, and its tables are addressed as
  `lake.sales.europe.orders`. To DataFusion a nested schema is one schema
  with a dotted name (`lake."sales.europe"`). `DROP SCHEMA` of a schema that
  has nested schemas needs `CASCADE`. `SchemaEntry` gains `parent_schema_id`
  and `schema_path`, and `CreateSchemaCommit` gains `parent_schema`.
- Added the `timestamptz_ns` and `null` column types for `1.1` catalogs
  (`TIMESTAMPTZ_NS` and `"NULL"` in `ALTER TABLE ... ADD COLUMN`).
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
  Parquet Variant bytes in SQLite and Postgres `1.1` catalogs.
  `DuckLakeSessionContext` registers the `datafusion-variant` functions, and
  `register_ducklake_variant_support` registers them in a plain
  `SessionContext`. `CatalogBackend` gains `inlines_variant_natively`.
- Float and double column statistics are now written as DuckDB writes them,
  such as `0.0`, `2.5` and `1e+20`.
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
