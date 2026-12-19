# Known Limitations

This page lists user-visible behavior that is intentionally unsupported or
fail-closed in the current release line. It is not a general DuckDB SQL
compatibility list; see [sql-reference.md](sql-reference.md) for the supported
DuckLake-specific SQL surface.

## Catalog Creation

Attach can initialize missing DuckLake metadata catalogs through the enabled
backend. DuckDB-file defaults to `<metadata>.files/` when `DATA_PATH` is
omitted. SQLite, Postgres, and Quack require `DATA_PATH` for a brand-new
catalog.

Remote initialization also depends on the remote service/user permissions:
Postgres needs schema/table DDL privileges, and Quack needs a DuckDB server that
can create the selected metadata catalog and tables.

## DuckDB Secret Manager

Secret-backed `ATTACH 'ducklake:'` and `ATTACH 'ducklake:<secret>'` are not
implemented. DataFusion callers pass backend credentials, tokens, and
object-store configuration explicitly through attach options, table-factory
options, or Rust APIs.

## Encryption

DuckLake encrypted catalogs and encrypted data/delete files are rejected before
scan or write planning. No key lookup, decryption, or plaintext fallback is
attempted.

## Variant

Variant columns need the `variant` cargo feature, which is on by default.
Without it, tables with a `variant` column are rejected for scans and writes.

- A variant inside a list, struct or map is inlined but cannot be written to
  a data file, as in DuckDB: rows that do not fit the inlining limit, and
  flushes of such inlined rows, are rejected.
- A SQLite or Postgres catalog at DuckLake `1.0` has no way to store an
  inlined variant, so rows with a variant column always go to data files
  there, as in DuckDB.
- Inlined variant values get no table min/max bounds. DuckDB records the
  `VARCHAR` text of the values, whose `TIMESTAMPTZ` form depends on the
  DuckDB session time zone. Data files of variants have no bounds in either
  engine.
- Parquet Variant decimals carry a scale but no precision, so a shredded
  decimal path is typed `decimal(9,s)`, `decimal(18,s)` or `decimal(38,s)`.
  DuckDB keeps the precision of the values it wrote, so the `shredded_type`
  of a decimal path can differ between the two writers.
- The SQL is that of `datafusion-variant`: `parse_json`, `to_json`,
  `variant_get` and `v:field`. DuckDB's `variant_typeof`, `v.field` access
  and implicit casts to `VARIANT` are not available.
- `to_json` writes a binary value in base64, where DuckDB writes `\x..`
  escapes.

## Quack Commit Modes

Quack commit mode defaults to `auto`: use server-side DuckDB `ducklake_commit`
when the server exposes it and the staged change shape is supported, otherwise
use the client-side catalog SQL path. `server` and `server_required` fail
instead of falling back when a change cannot be staged server-side.

Server-side Quack mode changes only metadata commit execution. DataFusion still
writes Parquet/delete files and performs object-store uploads from the client.

## DuckDB Runtime And Extension Surface

This project does not aim to implement broad DuckDB runtime behavior. DuckDB
autoloading, checkpoint behavior, runtime filesystem settings, extension
dependency management, Spatial functions, and generic DuckDB catalog SQL are
outside the provider's compatibility surface unless they affect persisted
DuckLake metadata or DataFusion DuckLake operation semantics.

## DataFusion Parser Differences

Some DuckDB sqllogictest SQL cannot be replayed directly through DataFusion.
The compatibility test suite keeps direct SQL replay separate from DuckDB-oracle
behavioral tests so format compatibility can still be verified without
reimplementing all of DuckDB's SQL dialect.
