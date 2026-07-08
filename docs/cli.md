# DuckLake CLI

`ducklake-cli` is an interactive and scriptable SQL shell for
`datafusion-ducklake-provider`. It creates a `DuckLakeSessionContext`, executes
SQL through `DuckLakeSessionContext::sql`, and prints query results as tables.

## Install

SQLite-backed catalogs are enabled by default:

```sh
cargo install datafusion-ducklake-cli
```

Install optional backends only when needed:

```sh
cargo install datafusion-ducklake-cli --features duckdb
cargo install datafusion-ducklake-cli --features remote
cargo install datafusion-ducklake-cli --features object-store-s3
cargo install datafusion-ducklake-cli --features all-backends
```

## Interactive Use

Start a DuckLake-aware session:

```sh
ducklake-cli
```

Attach a catalog and query it:

```sql
ATTACH 'ducklake:sqlite:metadata.sqlite' AS lake (DATA_PATH 'data/');
SELECT * FROM lake.main.numbers ORDER BY id;
DETACH lake;
```

REPL commands:

| Command | Meaning |
|---|---|
| `.help` | Show CLI help. |
| `.timing on` / `.timing off` | Toggle per-statement elapsed time. |
| `.quit` / `.exit` | Exit the shell. |

SQL statements can span multiple lines and run when the statement-ending
semicolon is entered.

Append writes created through the CLI use the provider defaults: eligible
append operations of up to 10 rows are stored as DuckLake inlined-data metadata.
The persisted DuckLake `data_inlining_row_limit` option takes precedence;
otherwise the session `ducklake.default_data_inlining_row_limit` setting is
used, falling back to `10`. Set `data_inlining_row_limit` to `0` when you want
append writes to go directly to Parquet files:

```sql
CALL ducklake_set_option('lake', 'data_inlining_row_limit', 0);
```

Flush eligible inlined rows back to Parquet with:

```sql
CALL ducklake_flush_inlined_data('lake');
```

For the complete default matrix, including attach defaults, metadata option
precedence, maintenance cutoffs, and write behavior, see
[`docs/sql-reference.md`](sql-reference.md#default-settings-and-behavior).

## Script Use

Run one or more SQL statements:

```sh
ducklake-cli --execute "SELECT 1 AS one"
ducklake-cli --execute "ATTACH 'ducklake:sqlite:metadata.sqlite' AS lake (DATA_PATH 'data/')" \
             --execute "SELECT * FROM lake.main.numbers"
```

Run a file:

```sh
ducklake-cli --file script.sql
```

Run initialization SQL before the main command:

```sh
ducklake-cli --init attach.sql --execute "SELECT count(*) FROM lake.main.numbers"
```

Read a script from stdin:

```sh
cat script.sql | ducklake-cli
```

Batch mode stops on the first failed statement. Use `--continue-on-error` when
you want later statements to run after an error.

## S3-Compatible Object Stores

DuckLake catalogs can point `DATA_PATH` at S3-compatible object storage. The CLI
must register the object-store root before queries read or write those files:

```sh
DUCKLAKE_S3_ENDPOINT=http://localhost:9000 \
DUCKLAKE_S3_ACCESS_KEY_ID=minioadmin \
DUCKLAKE_S3_SECRET_ACCESS_KEY=minioadmin \
DUCKLAKE_S3_REGION=us-east-1 \
ducklake-cli --object-store-url s3://my-bucket \
             --s3-allow-http true \
             --s3-path-style
```

Then attach the DuckLake catalog in SQL:

```sql
ATTACH 'ducklake:sqlite:metadata.sqlite' AS lake
  (DATA_PATH 's3://my-bucket/lake/');
SELECT * FROM lake.main.numbers;
```

Credential/configuration precedence:

1. Explicit CLI flags such as `--s3-endpoint` and `--s3-secret-access-key`.
2. `--object-store-config key=value` pairs.
3. `DUCKLAKE_S3_ENDPOINT`, `DUCKLAKE_S3_ACCESS_KEY_ID`,
   `DUCKLAKE_S3_SECRET_ACCESS_KEY`, `DUCKLAKE_S3_SESSION_TOKEN`, and
   `DUCKLAKE_S3_REGION`.
4. Standard providers used by the upstream `object_store` crate.

For real credentials, prefer environment variables or the standard provider
chain over command-line flags, because command-line arguments can be visible in
process lists and shell history.

Common S3 flags:

| Flag | Object-store key |
|---|---|
| `--s3-endpoint` | `aws_endpoint` |
| `--s3-access-key-id` | `aws_access_key_id` |
| `--s3-secret-access-key` | `aws_secret_access_key` |
| `--s3-session-token` | `aws_session_token` |
| `--s3-region` | `aws_region` |
| `--s3-allow-http` | `aws_allow_http` |
| `--s3-path-style` | `aws_virtual_hosted_style_request=false` |

Use `--object-store-config key=value` for lower-level `object_store` settings
that do not have a dedicated CLI flag.
