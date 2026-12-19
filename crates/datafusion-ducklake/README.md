# datafusion-ducklake-provider

Apache DataFusion providers for DuckLake tables.

This crate contains the DataFusion-facing layer: `TableProvider`,
`TableProviderFactory`, catalog provider integration, write/delete/update paths,
maintenance helpers, and configuration helpers. It re-exports `datafusion` so
callers can align with the DataFusion version pinned by this crate.

The current Rust distribution supports SQLite, DuckDB-file, Postgres, and
client-only DuckDB Quack catalog backends through feature flags:

| Feature | Meaning |
|---|---|
| `sqlite` | SQLite catalog backend through bundled `rusqlite`; enabled by default. |
| `duckdb` | Embedded DuckDB-file catalog backend. |
| `postgres` | Remote Postgres catalog backend. |
| `quack` | Client-only DuckDB Quack protocol backend. |
| `embedded` | Convenience feature for `sqlite` + `duckdb`. |
| `remote` | Convenience feature for `postgres` + `quack`. |
| `object-store-s3` | S3-compatible object-store support. |
| `variant` | DuckLake `variant` columns through `datafusion-variant`; enabled by default. |

Example:

```rust,no_run
use datafusion_ducklake_provider::DuckLakeSessionContext;

# async fn example() -> Result<(), Box<dyn std::error::Error>> {
let ctx = DuckLakeSessionContext::new();
ctx.sql(
    "ATTACH 'ducklake:sqlite:catalog.sqlite' AS lake (DATA_PATH 'data/')",
)
.await?;

ctx.sql("SELECT * FROM lake.main.my_table LIMIT 10")
    .await?
    .show()
    .await?;
# Ok(())
# }
```

See the crate examples for direct table registration, catalog registration,
table-factory registration, S3-compatible object-store options, Postgres, Quack,
and DuckDB-file usage.

More documentation:

- [Quickstart](https://github.com/tobilg/datafusion-ducklake/blob/main/docs/quickstart.md)
  for DataFusion-native catalog creation and a first query.
- [User guide](https://github.com/tobilg/datafusion-ducklake/blob/main/docs/user-guide.md)
  for onboarding and usage examples.
- [DuckLake CLI](https://github.com/tobilg/datafusion-ducklake/blob/main/docs/cli.md)
  for the interactive and scriptable SQL shell.
- [SQL reference](https://github.com/tobilg/datafusion-ducklake/blob/main/docs/sql-reference.md)
  for DuckLake-specific SQL commands and compatibility shims.
- [Architecture](https://github.com/tobilg/datafusion-ducklake/blob/main/docs/architecture.md)
  for crate boundaries and execution architecture.
- [Known limitations](https://github.com/tobilg/datafusion-ducklake/blob/main/docs/known-limitations.md)
  for unsupported or intentionally fail-closed behavior.
