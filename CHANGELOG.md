# Changelog

All notable changes to this project will be documented in this file.

The Rust crates follow semantic versioning. The project is licensed under MIT.

## Unreleased

- Renamed the DataFusion provider crate to `datafusion-ducklake-provider`.
- Added tag-based crates.io release automation for `ducklake-catalog`,
  `ducklake-storage`, `datafusion-ducklake-provider`, and
  `datafusion-ducklake-cli`.
- Added `datafusion-ducklake-cli`, installing the `ducklake-cli` SQL shell for
  interactive and scriptable `DuckLakeSessionContext` sessions.

## 0.1.0 - Unreleased

- Initial open-source release line for DuckLake catalog logic, async storage
  backends, and DataFusion provider integration.
- Includes SQLite, DuckDB-file, Postgres, and Quack catalog backend support,
  S3-compatible object-store support, DuckLake convenience SQL, write and
  maintenance helpers, the `ducklake-cli` SQL shell, and upstream DuckLake
  compatibility test infrastructure.
