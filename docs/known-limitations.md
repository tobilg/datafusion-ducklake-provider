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

Tables containing DuckLake `variant` columns are rejected for scans and writes.
Plain Arrow `Binary` output is not used as a substitute because it would not
preserve DuckDB-compatible value and statistics semantics.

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
