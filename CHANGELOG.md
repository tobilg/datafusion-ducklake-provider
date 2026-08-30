# Changelog

All notable changes to this project will be documented in this file.

The Rust crates follow semantic versioning. The project is licensed under MIT.

## Unreleased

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
