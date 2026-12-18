# Changelog

All notable changes to this project will be documented in this file.

The Rust crates follow semantic versioning. The project is licensed under MIT.

## 0.3.0 - 2026-12-18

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
