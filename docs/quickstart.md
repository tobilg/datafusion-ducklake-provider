# Quickstart

This quickstart creates a small SQLite-backed DuckLake catalog through
`datafusion-ducklake-provider`, then reads it through DataFusion. DuckDB is not
required for this local creation path.

## 1. Add Dependencies

In a Rust application:

```toml
[dependencies]
datafusion-ducklake-provider = "0.3.0"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

The default crate features enable the bundled SQLite backend. Add
`object-store-s3`, `duckdb`, `postgres`, or `quack` only when your application
needs those backends.

## 2. Create And Query A DuckLake Table

```rust,no_run
use datafusion_ducklake_provider::DuckLakeSessionContext;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let ctx = DuckLakeSessionContext::new();

    ctx.sql(
        "ATTACH 'ducklake:sqlite:metadata.sqlite' AS lake (DATA_PATH 'data/')",
    )
    .await?;

    ctx.sql("CREATE TABLE lake.main.numbers (id BIGINT, name VARCHAR)")
        .await?;
    ctx.sql("INSERT INTO lake.main.numbers VALUES (1, 'one'), (2, 'two')")
        .await?;

    ctx.sql("SELECT id, name FROM lake.main.numbers ORDER BY id")
        .await?
        .show()
        .await?;

    ctx.sql("DETACH lake").await?;
    Ok(())
}
```

`ATTACH` initializes `metadata.sqlite` when it does not exist, and `DATA_PATH`
sets the local data-file directory. `CREATE TABLE` commits DuckLake table
metadata, and `INSERT` writes Parquet data files through DataFusion.

Run it with:

```sh
cargo run
```

Expected output:

```text
+----+------+
| id | name |
+----+------+
| 1  | one  |
| 2  | two  |
+----+------+
```

That produces:

```text
metadata.sqlite
data/
```

## 3. Optional: Create The Fixture With DuckDB

The provider can create the local DuckLake catalog itself. Using DuckDB's
DuckLake extension is still useful when you want an interoperability fixture or
want to compare behavior with the reference implementation:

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

You can read that DuckDB-created catalog with the same Rust query code above,
without the `CREATE TABLE` and `INSERT` statements.

## 4. Try The Checked Examples

The repository also ships compile-checked examples:

```sh
cargo run -p datafusion-ducklake-provider --example sqlite_catalog -- metadata.sqlite numbers
cargo run -p datafusion-ducklake-provider --example sqlite_table -- metadata.sqlite numbers
cargo run -p datafusion-ducklake-provider --example sqlite_table_factory -- metadata.sqlite numbers
```

Use [user-guide.md](user-guide.md) for the other registration patterns and
[sql-reference.md](sql-reference.md) for the DuckLake-specific SQL surface.
