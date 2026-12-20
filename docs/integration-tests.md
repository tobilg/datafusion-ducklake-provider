# Integration Tests

See `docs/compatibility.md` for the pinned DataFusion, Arrow, Parquet,
object-store, and backend-driver versions these tests are expected to validate.
For the operational local/CI test setup, profile commands, logs, timings, and
CI matrix, see `docs/testing.md`.

Real server tests use the repo-local compose stack:

```sh
docker compose -f docker-compose.integration.yml up -d postgres minio minio-client
```

MinIO runs from Chainguard's `minio` and `minio-client` images. Once MinIO is
healthy, `minio-client` creates the `mybucket` bucket and exits.

DuckDB-produced oracle tests require a DuckDB CLI with the `ducklake`,
`postgres`, `httpfs`, and `quack` extensions available. CI installs DuckDB
v2.0.1 through the pinned helper:

```sh
scripts/install-duckdb-cli.sh
duckdb -no-init -batch -c "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres; INSTALL httpfs; LOAD httpfs; INSTALL quack; LOAD quack;"
```

Override `DUCKDB_VERSION`, `DUCKDB_PLATFORM`, or `DUCKDB_DOWNLOAD_URL` when
validating another release target.

## Compile-Checked Examples

The provider crate ships runnable examples for direct table registration,
catalog registration, table-factory registration, S3-compatible object-store
configuration, DuckDB-file catalogs, Postgres catalogs, and Quack catalogs.
They are intentionally checked as binaries so public API drift fails in CI:

```sh
cargo check -p datafusion-ducklake-provider --examples
cargo check -p datafusion-ducklake-provider --no-default-features --features sqlite,object-store-s3 --examples
cargo check -p datafusion-ducklake-provider --no-default-features --features postgres --examples
cargo check -p datafusion-ducklake-provider --no-default-features --features quack --examples
cargo check -p datafusion-ducklake-provider --no-default-features --features duckdb --example duckdb_file_catalog
```

The package-layout gate runs the manifest and non-DuckDB example checks by
default. CI uses `--manifests-only` in its short preflight and
`--examples-only` in a parallel compilation job. The DuckDB-file example is
checked separately to avoid making this gate rebuild bundled DuckDB in
constrained environments.

## Upstream DuckLake Test Corpus

The long-term compatibility target is the upstream DuckDB DuckLake sqllogictest
suite under `external-projects/ducklake/test`. The `external-projects/ducklake`
and `external-projects/duckdb-quack` references are tracked as git submodules on
the `v2.0-cyanoptera` branch so CI can fetch the same corpus and C++ reference
code that local development uses.

Initialize or refresh them with:

```sh
git submodule update --init external-projects/ducklake external-projects/duckdb-quack
```

Use `--recursive` only when you explicitly need to build the upstream DuckLake or
Quack extensions and their nested DuckDB/extension-ci-tools dependencies.

CI currently runs an inventory gate:

```sh
DUCKLAKE_UPSTREAM_TEST_REQUIRED=1 scripts/check-ducklake-upstream-test-corpus.sh
```

That check verifies the upstream corpus is present, fully classified by
`scripts/ducklake-upstream-test-manifest.py`, and has not drifted away from the
current pinned compatibility baseline. By default it requires exactly 1079
sqllogictest files and exact lane counts for the pinned `v2.0-cyanoptera`
submodules:

```text
duckdb_extension_reference=263
live_backend_oracle=18
mixed_oracle_candidate=40
provider_read_oracle=440
unsupported_or_fail_closed=25
write_maintenance_oracle=293
```

Upstream files added after the coverage baseline
(`scripts/ducklake-upstream-baseline.txt`, the 483 files of the previous
`v1.5-variegata` pin) are classified like every other file. Reference-only files
among them that have no category reason yet are recorded as
`added_after_baseline_pending_triage`.

The exact file count can be overridden or disabled with
`DUCKLAKE_UPSTREAM_TEST_EXACT_COUNT`. The lane-count baseline can be overridden
or disabled with `DUCKLAKE_UPSTREAM_TEST_EXACT_LANE_COUNTS`; use a comma-separated
`LANE=COUNT` list.

The gate also asserts the currently executable subsets. The SQLite-backed
provider-read subset defaults to exactly 610 provider-readable query blocks and
can be adjusted with `DUCKLAKE_UPSTREAM_TEST_MIN_EXECUTABLE_PROVIDER_READ_BLOCKS`
or `DUCKLAKE_UPSTREAM_TEST_EXACT_EXECUTABLE_PROVIDER_READ_BLOCKS`. The
catalog-provider view/time-travel subset defaults to exactly 47 query blocks and can be
adjusted with `DUCKLAKE_UPSTREAM_TEST_MIN_CATALOG_PROVIDER_READ_BLOCKS` or
`DUCKLAKE_UPSTREAM_TEST_EXACT_CATALOG_PROVIDER_READ_BLOCKS`. The
write-maintenance oracle subset defaults to exactly 308 executable compatibility
assertions and can be adjusted with
`DUCKLAKE_UPSTREAM_TEST_MIN_WRITE_MAINTENANCE_ORACLE_ASSERTIONS` or
`DUCKLAKE_UPSTREAM_TEST_EXACT_WRITE_MAINTENANCE_ORACLE_ASSERTIONS`. The
live-backend oracle subset defaults to exactly 2 executable compatibility
assertions and can be adjusted with
`DUCKLAKE_UPSTREAM_TEST_MIN_LIVE_BACKEND_ASSERTIONS` or
`DUCKLAKE_UPSTREAM_TEST_EXACT_LIVE_BACKEND_ASSERTIONS`. The
DuckDB-file provider-read subset defaults to exactly 551 query blocks and can be
adjusted with `DUCKLAKE_UPSTREAM_TEST_MIN_DUCKDB_FILE_PROVIDER_READ_BLOCKS` or
`DUCKLAKE_UPSTREAM_TEST_EXACT_DUCKDB_FILE_PROVIDER_READ_BLOCKS`. The
fail-closed subset defaults to exactly 17 assertions and can be adjusted with
`DUCKLAKE_UPSTREAM_TEST_MIN_FAIL_CLOSED_ASSERTIONS` or
`DUCKLAKE_UPSTREAM_TEST_EXACT_FAIL_CLOSED_ASSERTIONS`. The unsupported-surface
regression subset defaults to exactly 19 assertions and can be adjusted with
`DUCKLAKE_UPSTREAM_TEST_MIN_UNSUPPORTED_SURFACE_ASSERTIONS` or
`DUCKLAKE_UPSTREAM_TEST_EXACT_UNSUPPORTED_SURFACE_ASSERTIONS`. Legacy
`DUCKLAKE_UPSTREAM_TEST_*_REWRITTEN_UNSUPPORTED_ASSERTIONS` environment names
are still accepted as aliases. The
metadata-helper subset defaults to exactly 31 assertions and can be adjusted with
`DUCKLAKE_UPSTREAM_TEST_MIN_METADATA_HELPER_ORACLE_ASSERTIONS` or
`DUCKLAKE_UPSTREAM_TEST_EXACT_METADATA_HELPER_ORACLE_ASSERTIONS`. The manifest lanes are:

## Test Tiers And Upstream Oracle Coverage Gate

The compatibility scripts are tiered so local development does not have to run
the slowest release path serially:

| Tier | Command | Purpose |
|---|---|---|
| `quick` | `scripts/test-fast.sh` | Default SQLite catalog, storage, provider, and CLI tests. |
| `coverage-only` | `scripts/test-coverage-only.sh` | Upstream manifest plus oracle coverage threshold; normally seconds. |
| `upstream-direct` | `scripts/test-upstream-direct.sh` | Direct upstream sqllogictest replay through `DuckLakeSessionContext::sql`; SQL-shim diagnostic coverage. |
| `local-oracle` | `scripts/test-local-oracle.sh` | Sharded SQLite and DuckDB-file DuckDB-reference oracle suites. |
| `remote-oracle` | `scripts/test-live-postgres-minio.sh`, `scripts/test-live-quack.sh` | Live Postgres/MinIO and Quack suites. |
| `release-full` | `scripts/test-release.sh` | Full all-backend compatibility gate. |

The release compatibility gate is:

```sh
scripts/test-release.sh
```

`scripts/run-upstream-oracle-tests.sh` is a compatibility wrapper for the same
gate. This is the DuckLake spec-compatibility gate. It runs the existing
DuckDB-reference oracle suites as behavior-family shards and live backend
suites, then checks
`scripts/check-upstream-oracle-coverage.py` with a default minimum of 90% over
applicable upstream DuckLake tests in the coverage baseline
(`scripts/ducklake-upstream-baseline.txt`). Upstream files added after that
baseline are reported separately as new-upstream coverage and are gated only by
`DUCKLAKE_UPSTREAM_ORACLE_NEW_MIN_PERCENT` (default `0`), which is raised as new
files gain executable oracle coverage. Reference-only DuckDB extension surfaces
such as secrets, migration, macros, hidden DuckDB metadata catalogs, parser-only
session behavior, and benchmark workloads are excluded from that denominator
only when the manifest records an explicit reason.

The all-backend gate runs these legs by default:

| Leg | Command |
|---|---|
| Corpus and coverage inventory | `scripts/check-ducklake-upstream-test-corpus.sh` |
| Direct upstream sqllogictest replay | `scripts/test-upstream-direct.sh` |
| SQLite and DuckDB-file DuckDB-reference oracles | `scripts/test-local-oracle.sh` |
| Postgres/MinIO live oracles | `scripts/test-live-postgres-minio.sh` |
| Quack live oracles | `scripts/test-live-quack.sh` |
| Coverage threshold | `scripts/check-upstream-oracle-coverage.py --min-percent 90` |

The gate can be scoped while developing with
`DUCKLAKE_UPSTREAM_ORACLE_LOCAL=0`,
`DUCKLAKE_UPSTREAM_ORACLE_POSTGRES_MINIO=0`,
`DUCKLAKE_UPSTREAM_ORACLE_QUACK_LIVE=0`, or
`DUCKLAKE_UPSTREAM_ORACLE_COVERAGE_CHECK=0`. CI leaves all of them enabled.
Adjust the threshold with `DUCKLAKE_UPSTREAM_ORACLE_MIN_PERCENT`; lowering it is
intended only for temporary branch-local diagnostics.

The sharded local-oracle runner uses `cargo nextest` when it is installed and
falls back to exact `cargo test` filters otherwise. Set
`DUCKLAKE_TEST_RUNNER=cargo` to force the fallback. Set
`DUCKLAKE_TEST_PARALLELISM` to bound concurrent shards; the default is `2`.
Install nextest locally with `cargo install cargo-nextest --locked` when you
want CI-equivalent scheduling. CI downloads a checksummed prebuilt nextest
binary instead of compiling the test runner in every matrix job. Each oracle
suite has independent standard and S3 archive producers, so its behavior shards
can start without waiting for the other suite to compile. The shards run from
those archives without recompiling the suite.
The behavior-family shards are:

```sh
scripts/run-oracle-shard.sh duckdb_oracle read
scripts/run-oracle-shard.sh duckdb_oracle schema_evolution
scripts/run-oracle-shard.sh duckdb_oracle write_maintenance
scripts/run-oracle-shard.sh duckdb_oracle inlining
scripts/run-oracle-shard.sh duckdb_oracle delete_update
scripts/run-oracle-shard.sh duckdb_oracle metadata_views
scripts/run-oracle-shard.sh duckdb_oracle s3
```

Use `duckdb_file_oracle` as the first argument for the equivalent DuckDB-file
catalog shards. Use `scripts/run-oracle-shard.sh <suite> list` to print current
shard counts.

To reproduce the archive-based CI path locally:

```sh
scripts/build-oracle-archive.py \
  duckdb_file_oracle standard \
  target/oracle-archives/duckdb_file_oracle-standard.tar.zst \
  --target-dir target/oracle-build
DUCKLAKE_NEXTEST_ARCHIVE_FILE=target/oracle-archives/duckdb_file_oracle-standard.tar.zst \
  scripts/run-oracle-shard.sh duckdb_file_oracle read
```

Test timing JSON is written to `target/ducklake-test-timings/`, and full logs
are written to `target/ducklake-test-logs/`. Passing command output is compact
by default; set `DUCKLAKE_TEST_VERBOSE=1` when debugging locally. Immutable
DuckDB fixture cache storage is reserved under `target/ducklake-fixtures/` and
can be cleared without touching other build artifacts:

```sh
scripts/report-test-timings.py
scripts/clear-ducklake-fixture-cache.sh
```

CI uploads the log and timing directories for each tier/shard job as diagnostic
artifacts. The final compatibility job relies on the explicit job dependencies
and runs the coverage threshold check without downloading logs or rerunning the
long backend suites.

Run only the coverage inventory without executing the long backend suites:

```sh
scripts/test-coverage-only.sh
```

The coverage checker reports:

- applicable upstream file coverage, which is the thresholded spec metric;
- reference-only file count and reasons;
- executable assertion inventory for shared semantic, DuckDB-file-specific, and
  live-backend oracle coverage;
- the required backend gate for each profile.

This metric is deliberately separate from strict direct replay. Direct replay
answers "how much upstream DuckDB sqllogictest SQL can DataFusion parse and run
literally?" The oracle gate answers "how much applicable DuckLake behavior is
validated against the DuckDB reference implementation or an explicit fail-closed
assertion?"

| Lane | Purpose |
|---|---|
| `provider_read_oracle` | DuckDB-generated catalog/data fixtures that should be compared through DataFusion `SELECT` behavior. |
| `write_maintenance_oracle` | DuckLake write, delete, update, compaction, cleanup, and transaction behavior to mirror through DataFusion write APIs or DuckDB oracle fixtures. |
| `live_backend_oracle` | Tests requiring external services or live protocol backends such as object storage or Quack. |
| `duckdb_extension_reference` | DuckDB extension SQL surface used as a behavior reference, but not a direct DataFusion provider test. |
| `mixed_oracle_candidate` | Regression tests that need per-file triage before assignment to a narrower executable lane. |
| `unsupported_or_fail_closed` | Spec surfaces that remain fail-closed or need a dedicated feature before compatibility execution. |

The executable live-backend subset currently covers upstream
`cloud/test_cloud_cases.test` with a committed local equivalent of its table
create/insert/two-delete result, plus `quack/server_side_commit_atomicity.test`
with an installed-DuckDB CLI Quack server. The DuckDB `CREATE SECRET`/implicit
`ATTACH 'ducklake:'` surface in `secrets/ducklake_secrets.test` is tracked as a
DuckDB-extension reference because this provider accepts explicit backend and
object-store configuration instead of depending on DuckDB's secret manager.
Explicit-path DuckLake `ATTACH`/`DETACH` is covered through `ducklake_sql` and
provider examples instead. The explicit DuckDB transaction boundary in
`cloud/test_cloud_cases.test` remains covered by the local SQLite
transaction-shim conflict and visibility regressions rather than this
live-backend equivalent.

Generate the machine-readable manifest when triaging or building the next
executor:

```sh
scripts/ducklake-upstream-test-manifest.py \
  --root external-projects/ducklake/test \
  --check \
  --summary \
  --json /tmp/ducklake-upstream-tests.json
```

Use the gap view to pick the next batchable compatibility area without writing
ad hoc JSON filters:

```sh
scripts/ducklake-upstream-test-manifest.py \
  --root external-projects/ducklake/test \
  --gaps \
  --gap-limit 5
```

Filter the gap view when working one lane or feature family at a time:

```sh
scripts/ducklake-upstream-test-manifest.py \
  --root external-projects/ducklake/test \
  --gaps \
  --gap-lane write_maintenance_oracle \
  --gap-category delete \
  --gap-kind known_write_maintenance_blocker \
  --gap-limit 0
```

### Direct upstream sqllogictest replay

`scripts/run-upstream-sqllogic-tests.sh` runs upstream DuckLake sqllogictest
files through `DuckLakeSessionContext::sql`, so DuckLake convenience SQL such as
explicit `ATTACH`/`DETACH` is exercised before falling back to DataFusion SQL.
This is intentionally separate from the existing oracle lanes: every upstream
file assigned to a profile is read, but only blocks that can execute as real
DataFusion DuckLake SQL are run. Blocks that need DuckDB-only syntax, DuckDB
secrets, transaction-local DuckDB state, metadata-catalog SQL, or a local
behavior-preserving equivalent are skipped explicitly and counted.

Run the current direct set for a profile. When
`DUCKLAKE_UPSTREAM_SQLLOGIC_FILES` is not set, the script asks
`scripts/ducklake-upstream-test-manifest.py` for every upstream file assigned to
that direct profile; the corpus check enforces the profile counts so the shell
runner and manifest cannot drift apart.

```sh
scripts/run-upstream-sqllogic-tests.sh

DUCKLAKE_UPSTREAM_SQLLOGIC_PROFILE=duckdb-file \
  scripts/run-upstream-sqllogic-tests.sh
```

Run selected upstream files while developing a new direct-replay candidate:

```sh
DUCKLAKE_UPSTREAM_SQLLOGIC_PROFILE=sqlite-local \
DUCKLAKE_UPSTREAM_SQLLOGIC_FILES=ducklake_basic.test \
  scripts/run-upstream-sqllogic-tests.sh
```

Current direct profile coverage:

| Profile | Direct files |
|---|---|
| `sqlite-local` | the 481 coverage-baseline upstream sqllogictest files present upstream, with block-level strict skip accounting |
| `duckdb-file` | the 481 coverage-baseline upstream sqllogictest files present upstream, with block-level strict skip accounting |
| `postgres-minio` | the 481 coverage-baseline upstream sqllogictest files when the live profile is available |
| `quack-live` | the 481 coverage-baseline upstream sqllogictest files when the live profile is available |

Upstream files added after the coverage baseline are deferred from direct replay
until they are triaged. Set `DUCKLAKE_UPSTREAM_SQLLOGIC_INCLUDE_NEW=1` to replay
all classified upstream files locally.

Set `DUCKLAKE_UPSTREAM_TEST_ROOT` when the upstream DuckLake checkout is not at
`external-projects/ducklake/test`. Setting `DUCKLAKE_UPSTREAM_SQLLOGIC_FILES`
overrides the manifest-derived file list and is intended for developing a new
direct-replay candidate before adding it to the manifest.

The runner deliberately avoids semantic SQL rewrites. It only performs
sqllogictest mechanics and deterministic environment expansion: `require`
directives are ignored, DuckDB `test-env` variables and `__TEST_DIR__`/`{UUID}`
templates are expanded, unsupported sqllogictest loop/mode blocks are skipped,
and inline connection labels are normalized into the `sqllogictest` crate's
connection syntax. It does not rewrite DuckDB's default-schema shorthand
(`<catalog>.<table>`), `USE`-scoped table names, `SHOW TABLES`, default-backend
DuckLake `ATTACH` shorthand, tokenless Quack `ATTACH`, or DuckDB function/type
syntax. Those blocks are skipped with explicit reasons instead.

### Direct replay versus oracle suites

The direct sqllogictest runner and the DuckDB oracle suites are complementary;
neither one replaces the other.

| Test lane | What it executes | What it proves | Typical scope |
|---|---|---|---|
| Direct upstream sqllogictest replay | Upstream `.test` files through `DuckLakeSessionContext::sql` with strict block-level skips | Our user-facing DuckLake SQL shim can run compatible DuckLake SQL directly, including convenience `ATTACH`/`DETACH` where the upstream syntax is already supported | All manifest-listed upstream files per profile; executed block count is reported separately |
| SQLite/DuckDB-file oracle suites | Rust adapters that use the real DuckDB DuckLake extension as the reference implementation | DataFusion reads/writes DuckLake metadata and Parquet data with the same committed semantics as DuckDB, including cases that cannot be replayed as raw DataFusion SQL | Hundreds of upstream-derived read, write, metadata, maintenance, schema-evolution, delete, inlined-data, partitioning, stats, and time-travel assertions |

Use direct replay when an upstream sqllogictest file can be run end-to-end
against a DataFusion DuckLake profile with only mechanical sqllogictest
preprocessing. Use an oracle adapter when the upstream file relies
on DuckDB-only syntax, DuckDB secrets/session state, transaction-local behavior,
metadata catalog SQL, DuckDB `EXPLAIN`, or setup that needs an explicit local
equivalent while preserving the same persisted DuckLake behavior. In oracle
tests, DuckDB usually creates the catalog/data or computes expected rows;
DataFusion then reads or mutates the same DuckLake state and the test compares
the observable result.

Run the canonical local oracle gate with:

```sh
scripts/test-local-oracle.sh
```

That runner preflights the DuckDB CLI plus required DuckDB extensions and
executes the sharded DuckDB-produced SQLite and DuckDB-file oracle suites.
Direct upstream sqllogictest replay is a separate diagnostic gate:

```sh
scripts/test-upstream-direct.sh
```

Use `scripts/test-upstream-direct.sh`, `scripts/test-local-oracle.sh`, or
`scripts/test-release.sh` for current local and CI execution. Set `DUCKDB_BIN`
if the DuckDB CLI is not on `PATH`.

The executable upstream adapters are intentionally narrower than the manifest
lanes. They replay DuckDB sqllogictest `statement ok` blocks and mutation
`query` blocks to create or mutate real DuckLake catalogs, then run only
whitelisted provider-readable, committed `SELECT` query blocks through
DataFusion. DuckDB-only control syntax such as `USE`, metadata catalog queries,
DuckDB `EXPLAIN` output, and non-DuckLake `ATTACH` stays in the setup/oracle
layer instead of being sent to DataFusion. DuckLake-specific explicit-path
`ATTACH`/`DETACH` is routed through `DuckLakeSessionContext::sql` or
`ducklake_sql`, not raw DataFusion `SessionContext::sql`. Transaction-local
reads are skipped because DataFusion opens a separate catalog connection and
cannot observe uncommitted DuckDB state.
Separately, DataFusion catalog-provider autocommit DDL now has coverage for
empty `CREATE TABLE`, `CREATE VIEW`, `DROP TABLE`, and `DROP VIEW`: SQLite
exercises the full catalog-provider path, DuckDB-file has
local provider/backend metadata regressions plus DuckDB read-back for created
views, and Postgres plus Quack have env-gated provider/backend regressions for
table and view DDL. The view-create regressions assert DuckDB-compatible stored
`{DUCKLAKE_CATALOG}` SQL, empty alias-list encoding, and explicit alias
quoted-list encoding; the view-drop
regressions exercise DataFusion SQL `DROP VIEW`, not only direct provider
deregistration. These tests assert DuckLake table/column/snapshot metadata,
later append visibility where applicable, created view metadata and read-back,
closed table/column/data-file metadata after table drop, and closed view
metadata after view drop. Autocommit `CREATE TABLE AS`
now uses a same-snapshot backend commit API implemented for SQLite,
DuckDB-file, Postgres, and Quack when the data path is local or a
DataFusion-registered object store. SQLite has always-on full DataFusion
catalog-provider CTAS runtime regressions for local paths and a registered
object store; DuckDB-file has provider-level empty create/drop table,
create-view, drop-view, and CTAS oracle coverage plus backend metadata coverage;
Postgres and Quack have live-gated provider create-view and CTAS regressions.
Direct storage-backend `CREATE TABLE`/`DROP TABLE` regressions exist for
SQLite, DuckDB-file, Postgres, and Quack, and direct storage-backend
`CREATE VIEW`/`DROP VIEW` regressions cover the same backend set; the remote
variants compile in skipped mode and run live under the normal Postgres/Quack
environment gates.
That is not yet upstream transaction equivalence:
transaction-local create/drop cleanup and broader cross-backend CTAS
runtime/oracle coverage remain open.

Catalog-provider schema DDL currently has SQLite, DuckDB-file, Postgres, and
Quack coverage:
`CREATE SCHEMA`, non-empty restricted `DROP SCHEMA`, and `DROP SCHEMA ...
CASCADE` update DuckLake schema/table/view metadata in one snapshot. SQLite
tests assert catalog listing updates plus metadata closure; DuckDB-file oracle
coverage verifies non-main-schema view SQL and closed schema/table/view metadata
against a DuckDB-extension-created catalog. Postgres and Quack have env-gated
storage-backend regressions for the raw commit APIs plus provider regressions
that compile in skipped mode and live-run when their server environment
variables are set; SQLite and DuckDB-file cover the same raw commit APIs through
local storage tests.

Direct storage-backend `CREATE VIEW`/`DROP VIEW` regressions exist for SQLite,
DuckDB-file, Postgres, and Quack. SQLite runs without native DuckDB; DuckDB-file
requires the `duckdb` feature and enough disk for the bundled DuckDB build; the
Postgres and Quack variants compile in skipped mode unless their live server
environment variables are set.

Provider-native `flush_inlined_data_for_catalog` has always-on SQLite coverage
and DuckDB-file oracles for DuckDB-created inlined inserts plus
DataFusion-written inlined file deletions. The DuckDB-file inlined-delete oracle
starts from a DuckDB-materialized data file, writes inlined file-deletion
metadata through DataFusion, flushes that metadata into a positional Parquet
delete file through the provider helper, and verifies latest plus version-pinned
DuckDB/DataFusion read-back. The Quack live provider suite covers the same
DataFusion-written inlined file-deletion flush shape through a real DuckDB Quack
server: it materializes inlined inserts into a data file, writes inlined
file-deletion metadata, flushes a positional Parquet delete file, and verifies
latest plus version-pinned DataFusion reads through Quack. It also reads a
DuckDB-produced nested inlined table with struct, list, and map columns through
Quack `METADATA_CATALOG`, covering the DuckDB-literal nested metadata path.
DuckDB-file storage also has focused metadata regressions for flushing active
inlined rows and inlined file-deletion rows through `commit_table_changes`;
Postgres and Quack exercise the same backend metadata paths in their live-gated
storage tests, and provider-level Postgres flush tests compile in skipped mode
unless the normal server environment variables are set. When those variables are
present, the provider tests materialize active inlined inserts into Parquet,
flush DataFusion-written inlined file deletions into positional Parquet delete
files, verify the new file metadata, and re-read latest plus version-pinned rows
through DataFusion to catch duplicate inlined/data-file visibility. A
DuckDB/Postgres oracle is also wired: DuckDB creates the Postgres catalog,
DataFusion writes and flushes inlined file-deletion metadata, and DuckDB reads
latest plus version-pinned snapshots after the flush.

Upstream `VARIANT` files use DuckDB-only SQL, such as implicit casts to
`VARIANT`, `variant_typeof` and `v.field`, so the direct replay skips their
blocks. They run as variant read/write oracles in `duckdb_oracle.rs` instead.
DuckDB replays the file into a SQLite catalog, and for each table with a
top-level `VARIANT` column:

- DataFusion reads the values DuckDB reads.
- A DataFusion `CREATE TABLE AS` copy carries the `ducklake_file_variant_stats`
  rows, the variant `extra_stats` and the table stats of every column of a
  DuckDB copy, apart from `column_size_bytes` and the order of the paths.
- DuckDB reads the DataFusion copy as it reads the original.

Files whose tables have variants only inside lists, structs or maps, or that
need transactions or a legacy catalog file, are not part of this oracle.

Unsupported/fail-closed adapters are counted separately from provider-read and
write-maintenance oracles. Fail-closed adapters map upstream sqllogictests for
surfaces such as generated columns, unsupported constraints, encryption, and
unsupported DuckLake type metadata to local regressions that prove
`datafusion-ducklake-provider` refuses the SQL, catalog, or file metadata before
scan/write execution. Unsupported-surface regressions cover DuckDB-only
SQL surfaces, currently geometry `GEOMETRY`/WKT/stat display syntax, with
DataFusion/provider-native checks that preserve the same DuckLake metadata
invariant. They do not claim direct SQL replay or full feature compatibility for
uncovered upstream statements in those files.

The strict direct sqllogictest runner does not normalize DuckDB syntax such as
`FROM ducklake.table ...`, `USE ducklake` plus unqualified table references,
`ORDER BY ALL`, DuckDB post-subscript dot access, DuckDB function aliases,
sqllogictest loops, or `AT (VERSION => n)` table references. Existing
provider-read oracle adapters may use explicit local equivalents for selected
assertions, but those cases remain in the oracle lanes and are not counted as
direct sqllogictest replay.

Provider-read coverage can come from SQLite-backed, DuckDB-file-backed, or
catalog-provider DataFusion adapters. Known provider-read blockers remain in the
manifest when a file belongs to the provider-read compatibility area but needs
adapter or product work before it can be replayed; transaction-local blockers are
tracked separately when provider-read blocks are executable but an upstream file
also contains open-transaction DDL/DML visibility assertions. DuckDB metadata
catalog queries, DuckLake table-function assertions, `stats()` display checks,
glob/path checks, and transaction-local write/rollback scenarios are classified
in the write-maintenance or DuckDB-reference lanes unless the same file also has
committed table-scan assertions.

`stats/filter_stress.test` is replayed with a generated DataFusion `events_ref`
table that mirrors the upstream DuckDB reference table. Its upstream
`EXCEPT ALL` checks are compared as Rust-side multisets so the adapter validates
DuckLake provider scan results without depending on DataFusion set-operation
NULL semantics.

The DuckDB reference exposes DuckLake `filename`, `file_row_number`,
`file_index`, `rowid`, and `snapshot_id` as hidden scan columns: explicit
references resolve, but `SELECT *` does not include them. DataFusion 56 exposes
only `TableProvider::schema()` to SQL name resolution and wildcard expansion, so
DuckLake uses a virtual-visible provider for name binding plus an opt-in
`register_ducklake_virtual_column_analyzer` rule that strips wildcard-expanded
virtual columns back out of projections. File-backed physical synthesis exists
behind `DuckLakeTable::try_new_with_virtual_columns`; the SQLite-backed and
DuckDB-file provider-read adapters replay
`virtualcolumns/ducklake_virtual_columns.test`. Committed inlined rows also
synthesize `rowid`/`snapshot_id` metadata through the metadata-aware inlined
read path implemented by the SQLite, DuckDB-file, Postgres, and Quack backends;
named SQLite-backed and DuckDB-file oracle tests cover the post-COMMIT query
blocks from `virtualcolumns/ducklake_snapshot_id.test` through the generic
provider-read adapters with schema-aware expansion of explicit virtual-column
wildcard projections to the physical columns. SQLite transaction-shim coverage
also verifies the upstream pre-COMMIT inlined-row behavior where
transaction-local rows are visible but report `snapshot_id = NULL` until commit.
Product callers can use
`ducklake_sql(&ctx, ...)` for the same DuckDB-style expansion against
virtual-visible DuckLake table providers, including unqualified, table-qualified,
and alias-qualified wildcard forms, common virtual-column expressions, and
`ILIKE` filtering, single-column wildcard aliasing, and
`EXCLUDE`/`EXCEPT`/`REPLACE`/`RENAME` wildcard options over physical columns.
The provider-read and transaction-local blocker counts are now zero for virtual
columns.
Raw `SessionContext::sql` still rejects native `virtual_column, *` before the
analyzer can run.
For catalog-based registration, `register_ducklake_catalog_with_virtual_columns`
constructs virtual-visible table providers and registers the analyzer on the
session. For table-function registration, `register_ducklake_table_function`
registers the analyzer automatically when its options contain
`virtual_columns=true`.

Current provider-read adapters are:

```sh
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_ -- --nocapture
```

Most of these adapters register individual `TableProvider`s. View tests that
need DataFusion catalog resolution use a narrower catalog-provider replay path:

```sh
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_view_alias_binding_catalog_provider_queries_match_datafusion -- --nocapture
```

The catalog-provider lane currently consumes:

| Upstream file | Catalog-provider cases |
|---|---:|
| `external-projects/ducklake/test/sql/concurrent/concurrent_view_bind.test` | 4 |
| `external-projects/ducklake/test/sql/view/dangling_view_columns.test` | 1 |
| `external-projects/ducklake/test/sql/view/ducklake_rename_view.test` | 3 |
| `external-projects/ducklake/test/sql/view/ducklake_view.test` | 3 |
| `external-projects/ducklake/test/sql/view/ducklake_view_info_columns.test` | 5 |
| `external-projects/ducklake/test/sql/view/ducklake_view_schema.test` | 5 |
| `external-projects/ducklake/test/sql/view/rename_view_case.test` | 1 |
| `external-projects/ducklake/test/sql/time_travel/time_travel_views.test` | 8 |
| `external-projects/ducklake/test/sql/view/view_alias_binding.test` | 5 |
| `external-projects/ducklake/test/sql/view/view_missing_table_similar_entry.test` | 1 |
| `external-projects/ducklake/test/sql/view/view_portable_alias.test` | 3 |
| `external-projects/ducklake/test/sql/view/view_string_literal_catalog_replace.test` | 2 |

The metadata-helper subset covers DuckDB extension helper surfaces that map to
storage APIs rather than DataFusion SQL. The current adapters compare
`ducklake_storage::list_table_files` with DuckDB's `ducklake_list_files` for
latest and versioned snapshots, and `ducklake_storage::list_table_info` with
DuckDB's `ducklake_table_info` for active table file/delete-file counts and
sizes. The same helper also backs a `duckdb_tables()` compatibility assertion
for DuckLake `estimated_size` and `column_count`, table-cardinality metadata for
CTAS and later-appended tables, and the user-facing table metadata in the
hidden-metadata-catalog setup. The UI catalog adapter compares the committed row
count of DuckDB's `information_schema`/`duckdb_tables()` UI query with the
storage-visible schema/table/top-level-column count. The cardinality explain
adapter verifies DataFusion `EXPLAIN VERBOSE` exposes DuckLake's active
`record_count` as scan statistics for the upstream one-thousand-row table shape.
They also compare
`ducklake_storage::list_snapshots` with DuckDB's
`ducklake_snapshots` for catalog-visible snapshot ids/schema versions/commit
metadata counts, and `ducklake_storage::current_snapshot_id` with DuckDB's
`ducklake_current_snapshot` after committed catalog changes. The data-path
adapter compares DuckDB's `duckdb_databases()` data-path tag with
`catalog_settings` for initial attach and persisted-metadata reattach, and the
database-size adapter compares DuckDB's non-zero `PRAGMA_database_size()` result
with `catalog_database_size_bytes`. The path adapters compare DuckDB-authored
schema/table/data-file path metadata with `list_catalog_paths`, and verify that
DuckDB-file no-`DATA_PATH` attaches persist the default `.files` data path and
materialize files under the expected `main/test/` and `s1/test/` layout. The audit adapter
also compares DuckDB-authored `set_commit_message` snapshot rows with
`list_snapshots` for author, message, and extra-info fields. The settings
adapter compares DuckDB-authored scoped `parquet_compression` rows with
`ducklake_storage::list_options` for global, schema, and table scope-entry
resolution, persisted Parquet writer option rows after a fresh DuckDB attach,
and `parquet_row_group_size_bytes` normalization from `10KB` to `10000`; the
unknown-key adapter verifies unrecognized global `ducklake_metadata` keys return
`NULL` descriptions. The settings adapter compares
`ducklake_storage::catalog_settings` with DuckDB's `ducklake_settings` for
SQLite, DuckDB-file, Postgres, and S3/MinIO-backed SQLite metadata catalogs. The comment/tag adapter compares
DuckDB-authored active table/view/column comments plus an unrelated table tag
with `ducklake_storage::list_tags` after resolving tag rows to visible catalog
objects. The committed comment-semantics adapter also covers duplicate comment
winner semantics, `COMMENT ... IS NULL` nullable active tag values,
comment/schema-version interaction, committed same-transaction comments, active
tag expiry after `DROP VIEW`, and view-rename comment preservation. DuckDB
transaction-local snapshot/comment behavior, including require-commit-message
checks, comment rollback, raw expired-row counts, the upstream non-comment
column-tag mutation, DuckDB-only metadata-catalog hiding/listing, attach-time
`OVERRIDE_DATA_PATH` tag behavior, system catalog SQL behavior, and Parquet
writer compression, encoding, and row-group physical behavior remain
reference-only:

```sh
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_audit_snapshot_commit_metadata_matches_duckdb -- --nocapture
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_ducklake_settings_sqlite_storage_helper_matches_duckdb -- --nocapture
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_per_table_settings_options_metadata_matches_duckdb -- --nocapture
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_unknown_metadata_key_options_match_duckdb -- --nocapture
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_comment_tags_storage_helper_matches_duckdb -- --nocapture
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_comment_committed_metadata_semantics_match_duckdb -- --nocapture
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_list_files_storage_helper_matches_duckdb -- --nocapture
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_table_info_storage_helper_matches_duckdb -- --nocapture
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_duckdb_tables_metadata_matches_storage_helper -- --nocapture
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_table_cardinality_metadata_matches_storage_helper -- --nocapture
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_stats_cardinality_explain_uses_ducklake_record_count -- --nocapture
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_hidden_metadata_catalog_visible_table_metadata_matches_storage_helper -- --nocapture
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_ui_catalog_query_metadata_matches_storage_helper -- --nocapture
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_data_path_tag_catalog_settings_match_duckdb -- --nocapture
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_database_size_metadata_matches_storage_helper -- --nocapture
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_paths_metadata_matches_storage_helper -- --nocapture
cargo test -p datafusion-ducklake-provider --no-default-features --features duckdb \
  --test duckdb_file_oracle upstream_duckdb_file_default_path_layout_matches_storage_metadata -- --nocapture
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_snapshots_storage_helper_matches_duckdb -- --nocapture
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_current_snapshot_storage_helper_matches_duckdb -- --nocapture
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_persisted_parquet_writer_options_metadata_matches_duckdb -- --nocapture
cargo test -p datafusion-ducklake-provider --no-default-features --features duckdb \
  --test duckdb_file_oracle upstream_ducklake_settings_duckdb_file_storage_helper_matches_duckdb -- --nocapture
cargo test -p datafusion-ducklake-provider --no-default-features --features postgres \
  --test postgres_backend duckdb_produced_postgres_settings_helper_matches_duckdb -- --nocapture
cargo test -p datafusion-ducklake-provider --no-default-features --features sqlite,object-store-s3 \
  --test duckdb_oracle upstream_ducklake_settings_minio_storage_helper_matches_duckdb -- --nocapture
```

| Upstream file | Oracle assertions |
|---|---:|
| `external-projects/ducklake/test/sql/audit/test_base_audit.test` | 1 |
| `external-projects/ducklake/test/sql/comments/comment_duplicate_same_transaction.test` | 1 |
| `external-projects/ducklake/test/sql/comments/comment_mixed_operations.test` | 1 |
| `external-projects/ducklake/test/sql/comments/comment_on_column.test` | 1 |
| `external-projects/ducklake/test/sql/comments/comment_preserves_other_tags.test` | 1 |
| `external-projects/ducklake/test/sql/comments/comment_same_transaction.test` | 1 |
| `external-projects/ducklake/test/sql/comments/comment_schema_version.test` | 1 |
| `external-projects/ducklake/test/sql/comments/comments.test` | 1 |
| `external-projects/ducklake/test/sql/comments/drop_view_expires_tags.test` | 1 |
| `external-projects/ducklake/test/sql/comments/rename_view_preserves_comment.test` | 1 |
| `external-projects/ducklake/test/sql/comments/rename_view_preserves_comment_in_transaction.test` | 1 |
| `external-projects/ducklake/test/sql/functions/ducklake_snapshots.test` | 1 |
| `external-projects/ducklake/test/sql/functions/ducklake_table_info.test` | 1 |
| `external-projects/ducklake/test/sql/general/data_path_tag.test` | 1 |
| `external-projects/ducklake/test/sql/general/database_size.test` | 1 |
| `external-projects/ducklake/test/sql/general/default_path.test` | 1 |
| `external-projects/ducklake/test/sql/general/paths.test` | 1 |
| `external-projects/ducklake/test/sql/general/table_cardinality.test` | 1 |
| `external-projects/ducklake/test/sql/issues/options_unknown_metadata_key.test` | 1 |
| `external-projects/ducklake/test/sql/list_files/ducklake_list_files.test` | 1 |
| `external-projects/ducklake/test/sql/metadata/ducklake_duckdb_tables.test` | 1 |
| `external-projects/ducklake/test/sql/metadata/ducklake_ui_catalog_query.test` | 1 |
| `external-projects/ducklake/test/sql/metadata/hide_metadata_catalog.test` | 1 |
| `external-projects/ducklake/test/sql/metadata/ducklake_settings.test` | 1 |
| `external-projects/ducklake/test/sql/metadata/ducklake_settings_minio.test` | 1 |
| `external-projects/ducklake/test/sql/metadata/ducklake_settings_postgres.test` | 1 |
| `external-projects/ducklake/test/sql/metadata/ducklake_settings_sqlite.test` | 1 |
| `external-projects/ducklake/test/sql/stats/cardinality.test` | 1 |
| `external-projects/ducklake/test/sql/settings/parquet_compression.test` | 1 |
| `external-projects/ducklake/test/sql/settings/parquet_row_group_size_bytes.test` | 1 |
| `external-projects/ducklake/test/sql/settings/per_table_settings.test` | 1 |
| `external-projects/ducklake/test/sql/snapshot_info/ducklake_current_commit.test` | 1 |

The write-maintenance lane currently has 160 executable compatibility
assertions. The `schema_evolution/field_ids.test` adapter covers the
DataFusion-authored INSERT, CTAS, and deeply nested CTAS Parquet field-id checks
using DuckDB `parquet_schema`, including struct children, list elements, and
nested struct/list combinations.

```sh
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_add_files -- --nocapture
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_add_file_footer_size -- --nocapture
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_alter_ -- --nocapture
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_constraints_ -- --nocapture
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_data_inlining_table_stats -- --nocapture
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_data_inlining_table_changes -- --nocapture
cargo test -p datafusion-ducklake-provider --test select \
  flush_inlined_data_concurrent_inserts_do_not_duplicate_rows -- --nocapture
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_data_inlining_constraints -- --nocapture
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_data_inlining_large -- --nocapture
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_data_inlining_global_options -- --nocapture
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_data_inlining_empty_inline -- --nocapture
cargo test -p ducklake-storage \
  expire_snapshots_schedules_unreferenced_files_and_prunes_metadata -- --nocapture
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_multi_key_ -- --nocapture
cargo test -p datafusion-ducklake-provider --test select \
  ducklake_sql_partitioned_by_idempotency_updates_metadata -- --nocapture
cargo test -p ducklake-storage \
  sqlite_commit_partitioning_batch_matches_duckdb_multi_table_transaction -- --nocapture
cargo test -p ducklake-storage --no-default-features --features duckdb \
  duckdb_file_commit_partitioning_batch_matches_duckdb_multi_table_transaction -- --nocapture
cargo test -p ducklake-storage --no-default-features --features postgres \
  live_postgres_partitioning_batch_matches_duckdb_multi_table_transaction -- --nocapture
cargo test -p ducklake-storage --no-default-features --features quack \
  live_quack_partitioning_batch_matches_duckdb_multi_table_transaction_when_enabled -- --nocapture
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_merge_ -- --nocapture
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_stats_global_stats -- --nocapture
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_compaction_merge_adjacent_after_add_files_schema_evolution -- --nocapture
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_concurrent_ -- --nocapture
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_insert_ -- --nocapture
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_delete_ -- --nocapture
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_deletion_ -- --nocapture
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_update_ -- --nocapture
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_table_ -- --nocapture
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_transaction_ -- --nocapture
cargo test -p datafusion-ducklake-provider --no-default-features --features duckdb \
  --test duckdb_file_oracle duckdb_file_table_factory_selects_metadata_schema -- --nocapture
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_rewrite_ -- --nocapture
cargo test -p datafusion-ducklake-provider --test duckdb_oracle \
  upstream_schema_evolution_field_ids -- --nocapture
```

| Upstream file | Oracle assertions |
|---|---:|
| `external-projects/ducklake/test/sql/add_files/add_file_footer_size.test` | 1 |
| `external-projects/ducklake/test/sql/add_files/add_files_complex_nested_stats_mre.test` | 1 |
| `external-projects/ducklake/test/sql/add_files/add_files_table_changes.test` | 1 |
| `external-projects/ducklake/test/sql/add_files/add_rollback.test` | 1 |
| `external-projects/ducklake/test/sql/alter/add_column_transaction_local.test` | 1 |
| `external-projects/ducklake/test/sql/alter/comment_then_drop_same_transaction.test` | 1 |
| `external-projects/ducklake/test/sql/alter/rename_entity.test` | 1 |
| `external-projects/ducklake/test/sql/alter/rename_table_within_transaction.test` | 1 |
| `external-projects/ducklake/test/sql/constraints/not_null.test` | 1 |
| `external-projects/ducklake/test/sql/constraints/not_null_drop_column.test` | 1 |
| `external-projects/ducklake/test/sql/schema_evolution/field_ids.test` | 1 |
| `external-projects/ducklake/test/sql/cleanup/cleanup_old_files.test` | 1 |
| `external-projects/ducklake/test/sql/compaction/cleanup_old_files_global_option.test` | 1 |
| `external-projects/ducklake/test/sql/compaction/compaction_alter_table.test` | 1 |
| `external-projects/ducklake/test/sql/compaction/compaction_cleanup_global.test` | 1 |
| `external-projects/ducklake/test/sql/compaction/compaction_delete_conflict.test` | 1 |
| `external-projects/ducklake/test/sql/compaction/compaction_full_file_delete.test` | 1 |
| `external-projects/ducklake/test/sql/compaction/compaction_hive_structure.test` | 1 |
| `external-projects/ducklake/test/sql/compaction/compaction_multiple_rename_column.test` | 1 |
| `external-projects/ducklake/test/sql/compaction/compaction_partitioned_non_adjacent.test` | 1 |
| `external-projects/ducklake/test/sql/compaction/compaction_partitioned_table.test` | 1 |
| `external-projects/ducklake/test/sql/compaction/compaction_per_thread_output.test` | 1 |
| `external-projects/ducklake/test/sql/compaction/compaction_schema_version_per_table.test` | 1 |
| `external-projects/ducklake/test/sql/compaction/compaction_session_target_file_size.test` | 1 |
| `external-projects/ducklake/test/sql/compaction/compaction_size_limit.test` | 1 |
| `external-projects/ducklake/test/sql/compaction/expire_snapshot_global_option.test` | 1 |
| `external-projects/ducklake/test/sql/compaction/expire_snapshots_drop_macro.test` | 1 |
| `external-projects/ducklake/test/sql/compaction/expire_snapshots_drop_table.test` | 1 |
| `external-projects/ducklake/test/sql/compaction/expire_snapshots_schema.test` | 1 |
| `external-projects/ducklake/test/sql/compaction/expire_snapshots.test` | 1 |
| `external-projects/ducklake/test/sql/compaction/expire_snapshots_invalid_params.test` | 1 |
| `external-projects/ducklake/test/sql/compaction/expire_snapshots_metadata_cleanup.test` | 1 |
| `external-projects/ducklake/test/sql/compaction/merge_adjacent_file_size_filter.test` | 1 |
| `external-projects/ducklake/test/sql/compaction/merge_adjacent_global_option.test` | 1 |
| `external-projects/ducklake/test/sql/compaction/merge_adjacent_after_add_files_schema_evolution.test` | 1 |
| `external-projects/ducklake/test/sql/compaction/merge_adjacent_max_files.test` | 2 |
| `external-projects/ducklake/test/sql/compaction/merge_adjacent_max_files_partitioned.test` | 1 |
| `external-projects/ducklake/test/sql/compaction/merge_adjacent_options.test` | 1 |
| `external-projects/ducklake/test/sql/compaction/merge_adjacent_partial_file_info.test` | 1 |
| `external-projects/ducklake/test/sql/compaction/merge_adjacent_partial_max.test` | 1 |
| `external-projects/ducklake/test/sql/compaction/merge_adjacent_tiered.test_slow` | 1 |
| `external-projects/ducklake/test/sql/compaction/merge_files_expired_snapshots.test` | 1 |
| `external-projects/ducklake/test/sql/compaction/merge_rewrite_partial_file_info.test` | 1 |
| `external-projects/ducklake/test/sql/compaction/mix_large_small_insertions.test` | 1 |
| `external-projects/ducklake/test/sql/compaction/multi_compaction.test` | 1 |
| `external-projects/ducklake/test/sql/compaction/repro_merge_adjacent_zero_output.test` | 1 |
| `external-projects/ducklake/test/sql/compaction/rewrite_deletes_full_file_delete_after_flush.test` | 2 |
| `external-projects/ducklake/test/sql/compaction/small_insert_compaction.test` | 1 |
| `external-projects/ducklake/test/sql/concurrent/concurrent_catalog_id_false_conflict.test` | 1 |
| `external-projects/ducklake/test/sql/concurrent/concurrent_insert_conflict.test` | 1 |
| `external-projects/ducklake/test/sql/concurrent/concurrent_insert_data_inlining.test` | 1 |
| `external-projects/ducklake/test/sql/concurrent/concurrent_insert_delete_conflict.test` | 1 |
| `external-projects/ducklake/test/sql/concurrent/concurrent_table_creation.test_slow` | 1 |
| `external-projects/ducklake/test/sql/concurrent/file_level_conflict.test` | 1 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_constraints.test` | 1 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_large.test` | 1 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_table_changes.test` | 1 |
| `external-projects/ducklake/test/sql/data_inlining/flush_concurrent_insert.test` | 1 |
| `external-projects/ducklake/test/sql/data_inlining/inlined_data_table_leak.test` | 1 |
| `external-projects/ducklake/test/sql/data_inlining/table_stats.test` | 1 |
| `external-projects/ducklake/test/sql/partitioning/multi_key_merge.test` | 1 |
| `external-projects/ducklake/test/sql/partitioning/multi_key_partition.test` | 1 |
| `external-projects/ducklake/test/sql/partitioning/multi_table_partition.test` | 1 |
| `external-projects/ducklake/test/sql/partitioning/partition_nop.test` | 1 |
| `external-projects/ducklake/test/sql/partitioning/partition_rename_in_transaction.test` | 1 |
| `external-projects/ducklake/test/sql/merge/merge_multi_partition_timestamp.test` | 1 |
| `external-projects/ducklake/test/sql/merge/merge_partition.test` | 1 |
| `external-projects/ducklake/test/sql/merge/merge_partition_update.test` | 1 |
| `external-projects/ducklake/test/sql/merge/merge_timestamp.test` | 1 |
| `external-projects/ducklake/test/sql/merge/merge_update_insert.test` | 1 |
| `external-projects/ducklake/test/sql/merge/merge_into_tpch.test_slow` | 1 |
| `external-projects/ducklake/test/sql/delete/basic_delete.test` | 1 |
| `external-projects/ducklake/test/sql/delete/delete_add_files_creates_delete_dir.test` | 1 |
| `external-projects/ducklake/test/sql/delete/delete_join.test` | 1 |
| `external-projects/ducklake/test/sql/delete/delete_ignore_extra_columns.test` | 1 |
| `external-projects/ducklake/test/sql/delete/delete_metadata.test` | 1 |
| `external-projects/ducklake/test/sql/delete/deletion_vector.test` | 1 |
| `external-projects/ducklake/test/sql/delete/delete_file_stats.test` | 1 |
| `external-projects/ducklake/test/sql/delete/delete_legacy_missing_mapping_after_rename_add_files.test` | 1 |
| `external-projects/ducklake/test/sql/delete/empty_delete.test` | 1 |
| `external-projects/ducklake/test/sql/delete/multi_deletes.test` | 1 |
| `external-projects/ducklake/test/sql/delete/test_delete_partial_max_snapshot.test` | 1 |
| `external-projects/ducklake/test/sql/delete/truncate_table.test` | 1 |
| `external-projects/ducklake/test/sql/deletion_inlining/test_deletion_from_file_and_inserted_inlining.test` | 1 |
| `external-projects/ducklake/test/sql/deletion_inlining/test_deletion_from_file_and_inserted_inlining_non_sequential.test` | 1 |
| `external-projects/ducklake/test/sql/deletion_inlining/test_deletion_from_inlined_insertion.test` | 1 |
| `external-projects/ducklake/test/sql/deletion_inlining/test_deletion_from_inlined_multiple_snapshots.test` | 1 |
| `external-projects/ducklake/test/sql/deletion_inlining/test_deletion_multiple_tables.test` | 1 |
| `external-projects/ducklake/test/sql/deletion_inlining/test_deletion_inlining_alter.test` | 1 |
| `external-projects/ducklake/test/sql/deletion_inlining/test_deletion_inlining_compaction.test` | 1 |
| `external-projects/ducklake/test/sql/deletion_inlining/test_deletion_inlining_concurrent.test` | 1 |
| `external-projects/ducklake/test/sql/deletion_inlining/test_deletion_inlining_concurrent_retry.test` | 1 |
| `external-projects/ducklake/test/sql/deletion_inlining/test_deletion_inlining_large.test` | 1 |
| `external-projects/ducklake/test/sql/deletion_inlining/test_deletion_inlining_partitions.test` | 1 |
| `external-projects/ducklake/test/sql/deletion_inlining/test_deletion_inlining_stats.test` | 1 |
| `external-projects/ducklake/test/sql/deletion_inlining/test_deletion_inlining.test` | 1 |
| `external-projects/ducklake/test/sql/deletion_inlining/test_deletion_inlining_table_deletes.test` | 1 |
| `external-projects/ducklake/test/sql/deletion_inlining/test_deletion_inlining_transaction.test` | 1 |
| `external-projects/ducklake/test/sql/insert/insert_column_list.test` | 1 |
| `external-projects/ducklake/test/sql/insert/insert_file_size.test` | 1 |
| `external-projects/ducklake/test/sql/insert/insert_session_target_file_size.test` | 1 |
| `external-projects/ducklake/test/sql/insert/insert_into_self.test` | 1 |
| `external-projects/ducklake/test/sql/insert/insert_wide_table_low_memory.test_slow` | 1 |
| `external-projects/ducklake/test/sql/remove_orphans/metadata_in_data_path.test` | 1 |
| `external-projects/ducklake/test/sql/remove_orphans/mixed_paths.test` | 1 |
| `external-projects/ducklake/test/sql/remove_orphans/orphan_after_expire.test` | 1 |
| `external-projects/ducklake/test/sql/remove_orphans/concurrent_insert_orphan_cleanup.test` | 1 |
| `external-projects/ducklake/test/sql/remove_orphans/remove_orphaned_files.test` | 1 |
| `external-projects/ducklake/test/sql/rewrite_data_files/insert_delete_loop.test` | 1 |
| `external-projects/ducklake/test/sql/rewrite_data_files/last_snapshot_multiple_inserts.test` | 1 |
| `external-projects/ducklake/test/sql/rewrite_data_files/test_last_snapshot_merge_rewrite.test` | 1 |
| `external-projects/ducklake/test/sql/rewrite_data_files/test_last_snapshot_rewrite.test` | 1 |
| `external-projects/ducklake/test/sql/rewrite_data_files/test_rewrite_inlined_file_deletes.test` | 1 |
| `external-projects/ducklake/test/sql/rewrite_data_files/test_rewrite_inlined_file_deletes_add_files.test` | 1 |
| `external-projects/ducklake/test/sql/rewrite_data_files/test_rewrite_concurrency.test` | 1 |
| `external-projects/ducklake/test/sql/rewrite_data_files/test_rewrite_db.test` | 1 |
| `external-projects/ducklake/test/sql/rewrite_data_files/test_rewrite_transaction_conflict.test` | 1 |
| `external-projects/ducklake/test/sql/rewrite_data_files/test_rewrite_large_file_with_deletes.test` | 1 |
| `external-projects/ducklake/test/sql/rewrite_data_files/test_rewrite_merge_adjacent.test` | 1 |
| `external-projects/ducklake/test/sql/rewrite_data_files/test_rewrite_partitioning.test` | 1 |
| `external-projects/ducklake/test/sql/rewrite_data_files/test_rewrite_preserves_row_id.test` | 1 |
| `external-projects/ducklake/test/sql/stats/global_stats.test` | 1 |
| `external-projects/ducklake/test/sql/stats/global_stats_transactions.test` | 1 |
| `external-projects/ducklake/test/sql/stats/table_stats_without_column_stats.test` | 1 |
| `external-projects/ducklake/test/sql/table_changes/ducklake_table_changes.test` | 1 |
| `external-projects/ducklake/test/sql/table_changes/ducklake_lower_timestamp.test` | 1 |
| `external-projects/ducklake/test/sql/table_changes/ducklake_table_changes_view_crash.test` | 1 |
| `external-projects/ducklake/test/sql/table_changes/ducklake_table_deletions_projection_order.test` | 1 |
| `external-projects/ducklake/test/sql/table_changes/ducklake_table_insertions.test` | 1 |
| `external-projects/ducklake/test/sql/table_changes/window_partition_row_loss.test` | 1 |
| `external-projects/ducklake/test/sql/transaction/basic_transaction.test` | 1 |
| `external-projects/ducklake/test/sql/transaction/concurrent_table_creation.test` | 1 |
| `external-projects/ducklake/test/sql/transaction/create_conflict.test` | 1 |
| `external-projects/ducklake/test/sql/transaction/multiple_column_changes.test` | 1 |
| `external-projects/ducklake/test/sql/transaction/transaction_conflict_cleanup.test` | 1 |
| `external-projects/ducklake/test/sql/transaction/transaction_conflict_inlining.test` | 1 |
| `external-projects/ducklake/test/sql/transaction/transaction_conflicts.test` | 1 |
| `external-projects/ducklake/test/sql/transaction/transaction_conflicts_delete.test` | 1 |
| `external-projects/ducklake/test/sql/transaction/transaction_conflicts_view.test` | 1 |
| `external-projects/ducklake/test/sql/transaction/transaction_inlining.test` | 1 |
| `external-projects/ducklake/test/sql/transaction/transaction_insert_update_delete.test` | 1 |
| `external-projects/ducklake/test/sql/transaction/transaction_schema.test` | 1 |
| `external-projects/ducklake/test/sql/transaction/update_null_column.test` | 1 |
| `external-projects/ducklake/test/sql/update/basic_update.test` | 1 |
| `external-projects/ducklake/test/sql/update/update_join_duplicates.test` | 1 |
| `external-projects/ducklake/test/sql/update/test_update_expression.test` | 1 |
| `external-projects/ducklake/test/sql/update/update_partitioning.test` | 1 |

The session-target-file-size adapter uses `ducklake_sql(&ctx, sql)` so the
upstream DuckDB spelling `SET ducklake_target_file_size = '10KB'` and
`RESET ducklake_target_file_size` can run against DataFusion. The shim rewrites
the DuckDB session option to DataFusion's `ducklake.target_file_size` extension
option and handles reset itself because raw `SessionContext::sql` in DataFusion
54 does not route `RESET` statements to extension options.
The wide-table low-memory insert adapter follows upstream
`insert/insert_wide_table_low_memory.test_slow`: DuckDB creates the 100-column
file-backed table, DataFusion commits 600 single-row partial-column appends, and
DuckDB validates final aggregates plus active data-file and file-column-stat
metadata counts. It is intentionally slower than the other insert adapters.
The same compatibility boundary also lowers the committed-table single-source
equality `DELETE ... USING` and `UPDATE ... FROM` forms used by
`delete/delete_join.test` and `update/update_join_duplicates.test` into
provider-local `DELETE`/`UPDATE ... WHERE key IN (...)` statements after
materializing distinct source keys through DataFusion.
The cleanup-old-files adapter follows the lifecycle in upstream
`cleanup/cleanup_old_files.test` with a local equivalent fixture: DataFusion
appends files, expires old snapshots, merge-adjacent compacts the table,
dry-runs cleanup over the scheduled input files, then deletes those old files
while preserving the active compacted file.
The cleanup global-option adapter follows upstream
`compaction/cleanup_old_files_global_option.test`: DataFusion resolves the
catalog-level `delete_older_than` interval for cleanup_old_files and keeps
explicit `cleanup_all` as an override.
The alter-table compaction adapter follows upstream
`compaction/compaction_alter_table.test`: DataFusion compacts across ADD/DROP/ADD
schema intervals, writes each compacted group with its source schema rather than
the latest schema, preserves current reads, and keeps historical snapshot schemas
readable.
The compaction cleanup-global adapter follows upstream
`compaction/compaction_cleanup_global.test`: DataFusion applies
`delete_older_than` to files queued by snapshot expiration, skipping a fresh
cleanup entry for a week interval and selecting it once aged past a millisecond.
The full-file-delete compaction adapter follows upstream
`compaction/compaction_full_file_delete.test`: DataFusion compacts a table after
one source file is completely covered by deletes, preserving only later rows and
consuming delete-file metadata.
The partitioned-table compaction adapter follows upstream
`compaction/compaction_partitioned_table.test`: DataFusion compacts adjacent
files per partition group, writes partition metadata, keeps time-travel reads
and virtual `rowid` stable, and cleanup leaves only active compacted files.
The expire-snapshot global-option adapter follows upstream
`compaction/expire_snapshot_global_option.test`: DataFusion resolves the
catalog-level `expire_older_than` interval for expire_snapshots and keeps
explicit snapshot `versions` as an override.
The expire-snapshot drop-macro adapter follows upstream
`compaction/expire_snapshots_drop_macro.test`: DataFusion prunes dropped scalar
and table macro metadata plus dependent macro implementation and parameter rows.
The expire-snapshot drop-table adapter follows upstream
`compaction/expire_snapshots_drop_table.test`: DataFusion expires a delete-file
snapshot and physically cleans that file first, then expires the remaining old
snapshots and removes the table's remaining data/delete files and table-scoped
metadata.
The expire-snapshot schema adapter follows upstream
`compaction/expire_snapshots_schema.test`: DataFusion prunes a dropped schema and
its dropped view, table, column, table stats, and table-column stats rows while
leaving only the open-ended `main` schema.
The expire-snapshot lifecycle adapter follows upstream
`compaction/expire_snapshots.test`: DataFusion dry-runs and expires an explicit
snapshot version, queues and deletes the now-unreferenced data file, preserves
reads around the expired snapshot, then removes table-scoped metadata once only
the drop-table snapshot remains.
The expire-snapshot invalid-params adapter follows upstream
`compaction/expire_snapshots_invalid_params.test`: DataFusion rejects calls that
specify both snapshot `versions` and `older_than`.
The expire-snapshot metadata-cleanup adapter follows upstream
`compaction/expire_snapshots_metadata_cleanup.test`: DataFusion removes
table-scoped and file-scoped metadata, including schema versions, table-column
stats, file-column stats, and variant stats, when dropped-table snapshots expire.
The merge-adjacent file-size-filter adapter follows upstream
`compaction/merge_adjacent_file_size_filter.test` with local equivalent
fixtures: DataFusion compacts only files inside the requested min/max size
range, preserves excluded files, rejects invalid min/max combinations, and
keeps table rows readable.
The compaction session-target-file-size adapter follows upstream
`compaction/compaction_session_target_file_size.test`: DataFusion honors the
DuckDB-style `ducklake_target_file_size` session override for merge-adjacent
compaction, then returns to metadata-scoped `target_file_size` after reset.
The schema-version-per-table compaction adapter follows upstream
`compaction/compaction_schema_version_per_table.test`: DataFusion compacts a
table whose own schema is unchanged even when unrelated catalog schema-version
rows exist for another table, and preserves `ducklake_schema_versions`.
The compaction size-limit adapter follows upstream
`compaction/compaction_size_limit.test`: DataFusion respects merge-adjacent
target-size grouping, creates multiple compacted output files, preserves rows,
and after cleanup leaves only the active compacted Parquet files.
The compaction Hive-structure adapter follows upstream
`compaction/compaction_hive_structure.test`: DataFusion writes partitioned
appends to Hive-style directories by default, keeps compacted files in those
partition directories, removes old files during cleanup, and preserves rows.
The multiple-rename column compaction adapter follows upstream
`compaction/compaction_multiple_rename_column.test`: DataFusion compacts files
written under an older column name after repeated renames, reads the current
field as `distinct_id`, and keeps a retained snapshot readable as `user_id`.
The non-adjacent partitioned compaction adapter follows upstream
`compaction/compaction_partitioned_non_adjacent.test`: DataFusion alternates
inserts across partition groups, compacts and cleans them twice, preserves
partition metadata, and keeps sparse virtual rowids stable through the compacted
files' internal rowid columns.
The per-thread-output compaction adapter follows upstream
`compaction/compaction_per_thread_output.test` with the DataFusion-portable
maintenance behavior: it merges adjacent files, creates a delete file, rewrites
the partially deleted compacted file, and verifies latest plus retained snapshot
reads. DataFusion has no equivalent to DuckDB's `per_thread_output` writer
option, so the adapter treats that setting as reference-only surface.
The max-compacted-files adapters follow upstream
`compaction/merge_adjacent_max_files.test` and
`compaction/merge_adjacent_max_files_partitioned.test`: DataFusion limits the
number of merge-adjacent compaction groups for a table, rejects zero, and
applies the same limit across partition groups while preserving all rows. The
single-table adapter also compares DuckDB and DataFusion maintenance
table-function result rows for the `max_compacted_files` aggregate shape.
The merge-adjacent options adapter follows upstream
`compaction/merge_adjacent_options.test`: DataFusion compacts an explicit table
in `main`, an explicit schema-qualified table, and then all remaining eligible
tables across schemas.
The merge-adjacent global-option adapter follows upstream
`compaction/merge_adjacent_global_option.test`: DataFusion honors scoped
`auto_compact`, including table-scope overrides of schema-scope `false` and a
later schema-scope `true` enabling remaining tables in that schema.
The partial-max merge-adjacent adapter follows upstream
`compaction/merge_adjacent_partial_max.test`: DataFusion compacts insert-only
files without expiring snapshots, writes partial compacted file metadata, and
keeps snapshot-version reads correct through the hidden snapshot column.
The partial-file-info merge-adjacent adapter follows upstream
`compaction/merge_adjacent_partial_file_info.test`: DataFusion compacts an
already-partial source file again, preserves its per-row snapshot ids, and keeps
versioned reads correct after chained compaction.
The expired-snapshot schema-evolution merge adapter follows upstream
`compaction/merge_files_expired_snapshots.test`: DataFusion expires retained
snapshots, then merge-adjacent compacts current files within table schema-version
intervals so ALTER boundaries do not collapse into a single output file.
The merge-after-rewrite partial-file-info adapter follows upstream
`compaction/merge_rewrite_partial_file_info.test`: DataFusion rewrites a file
created by partial compaction, then merges that rewritten file with later files
and verifies the final compacted `partial_max` metadata plus retained snapshot
reads.
The tiered merge-adjacent adapter follows upstream
`compaction/merge_adjacent_tiered.test_slow`: DataFusion uses synthetic catalog
file sizes to run successive min/max file-size bands with increasing target
sizes, reducing many small active files down to one while preserving all rows.
The mixed large/small insertions adapter follows upstream
`compaction/mix_large_small_insertions.test`: DataFusion compacts only the small
files around metadata-large files, cleans the old small files, and preserves
sparse virtual rowids through the compacted file's internal rowid column.
The multi-compaction adapter follows upstream
`compaction/multi_compaction.test`: DataFusion repeatedly compacts adjacent files,
preserves compacted `row_id_start` metadata, and keeps virtual `rowid` values
stable across chained compaction.
The small-insert compaction adapter follows upstream
`compaction/small_insert_compaction.test`: DataFusion bulk-compacts consecutive
small inserts for one table while an unrelated table insertion remains in the
snapshot stream, then verifies cleanup, retained snapshot reads, and contiguous
virtual rowids.
The concurrent-insert adapter follows upstream
`concurrent/concurrent_insert_conflict.test`: DataFusion runs two append writers
against a DuckDB-created SQLite DuckLake table, retries a stale snapshot commit
against a freshly planned snapshot, writes separate physical Parquet paths for
each attempt, and uses DuckDB read-back to validate the final count and sum.
The concurrent inlined-insert adapter follows upstream
`concurrent/concurrent_insert_data_inlining.test`: DataFusion runs the same
two-writer append shape with DuckDB-authored data-inlining settings, then
validates with DuckDB that the rows are visible and with SQLite metadata that no
active Parquet data files were created. The concurrent insert/delete adapter
follows upstream `concurrent/concurrent_insert_delete_conflict.test` by racing
delete and insert statements against the same table and verifying DuckDB sees no
duplicate keys after conflict handling. The catalog-provider view-bind adapter
follows upstream `concurrent/concurrent_view_bind.test`: DataFusion repeatedly
queries `information_schema.tables` for DuckDB-created persisted views in
parallel, then executes each view through the catalog provider. The file-level
conflict adapter follows upstream `concurrent/file_level_conflict.test` with a
local DataFusion equivalent of twenty concurrent single-partition deletes plus
ten concurrent two-partition deletes, asserting the expected final count/sum and
active per-partition file/delete metadata. The bounded concurrent table-creation
adapter follows upstream `concurrent/concurrent_table_creation.test_slow` with
four independent DataFusion sessions creating table/view pairs, inserting rows,
and querying the views against one SQLite DuckLake catalog.
The merge adapters follow the deterministic maintenance surfaces of upstream
`merge/merge_update_insert.test`, `merge/merge_partition.test`,
`merge/merge_multi_partition_timestamp.test`, `merge/merge_partition_update.test`,
`merge/merge_timestamp.test`, and a deterministic equivalent for
`merge/merge_into_tpch.test_slow`: DuckDB creates the tables and partition specs,
DataFusion executes equivalent matched update, unmatched insert, and
not-matched-by-source delete effects through provider DML, and DuckDB plus
SQLite metadata reads validate the resulting rows and active partition values.
These adapters intentionally do not claim native DuckDB `MERGE INTO` SQL,
`CALL dbgen`, or `random()` predicate compatibility; those remain DuckDB SQL
reference surface rather than DataFusion parser coverage.
The zero-output merge-adjacent adapter follows upstream
`compaction/repro_merge_adjacent_zero_output.test`: DataFusion retires active
zero-row source files without writing an empty replacement file, queues the
sources for cleanup, and keeps the empty table readable.
The rewrite-deletes full-file-delete adapter follows upstream
`compaction/rewrite_deletes_full_file_delete_after_flush.test`: DataFusion
rewrites a flushed data file whose rows are all deleted, creates no replacement
file, retires active data/delete metadata, and keeps retained snapshot reads
correct without scheduling cleanup for still-retained physical files. A paired
DuckDB/DataFusion oracle also compares the upstream
`COUNT(*), SUM(files_created)` no-replacement result shape.
The rewrite-data-files adapters follow upstream
`rewrite_data_files/test_last_snapshot_rewrite.test`,
`rewrite_data_files/last_snapshot_multiple_inserts.test`,
`rewrite_data_files/test_rewrite_preserves_row_id.test`,
`rewrite_data_files/test_rewrite_large_file_with_deletes.test`,
`rewrite_data_files/insert_delete_loop.test`,
`rewrite_data_files/test_rewrite_merge_adjacent.test`, and
`rewrite_data_files/test_rewrite_db.test`,
`rewrite_data_files/test_last_snapshot_merge_rewrite.test`,
`rewrite_data_files/test_rewrite_partitioning.test`,
`rewrite_data_files/test_rewrite_inlined_file_deletes.test`, and
`rewrite_data_files/test_rewrite_inlined_file_deletes_add_files.test`,
and `rewrite_data_files/test_rewrite_concurrency.test`:
DataFusion performs grouped
rewrite-data-files maintenance, honors explicit and scoped delete thresholds,
preserves sparse virtual rowids through `_ducklake_internal_row_id`, recomputes
table-column stats after rewritten files replace deleted sources, supports
whole-catalog rewrite selection, skips merge-adjacent groups that still need
rewrite-delete history preservation, rewrites partition groups independently,
applies metadata-only inlined file deletions, races concurrent rewrite attempts
so exactly one commits, and validates the resulting catalogs through DuckDB
read-back.
The transaction-local cleanup/drop cases
The cleanup adapters for `cleanup/create_drop_cleanup.test` and
`cleanup/drop_table_cleans_delete_files.test` use the SQLite-backed
`ducklake_sql` transaction shim to verify transaction-created table data files
and staged delete files are physically cleaned immediately after `DROP TABLE`,
before `COMMIT`.
The basic-delete adapter follows upstream `delete/basic_delete.test`: DuckDB
creates two committed data snapshots, DataFusion deletes even ids, and DuckDB
validates both the latest aggregate and the version-2 time-travel aggregate.
The delete-add-files-directory adapter follows upstream
`delete/delete_add_files_creates_delete_dir.test`: DuckDB registers an external
Parquet file with `ducklake_add_data_files`, DataFusion deletes a range of rows,
and DuckDB validates the final count, active delete-file metadata, and a
`main/t/*-delete.*` glob so table-local delete-file creation is covered.
The joined-delete adapter follows the data-changing semantics of upstream
`delete/delete_join.test`: DuckDB creates the same two committed data ranges,
DataFusion registers the joined source as an in-memory table, and `ducklake_sql`
lowers DuckDB's `DELETE ... USING` shape by materializing the source ids through
DataFusion and issuing an equivalent provider-local `DELETE ... WHERE id IN
(...)`; DuckDB then validates the final count. Direct
DataFusion `DELETE ... WHERE id IN (SELECT ...)` is intentionally not used here
because DataFusion's DML filter extraction (observed with DataFusion 55) can drop non-target-table
predicates before the `TableProvider::delete_from` boundary.
The delete-ignore-extra-columns adapter follows the invariant in upstream
`delete/delete_ignore_extra_columns.test` with a local equivalent fixture because
the upstream zipped catalog/data fixture is not present in this checkout:
DataFusion reads a positional-delete Parquet file that has the required
`file_path`/`pos` columns plus ignored extra columns and asserts the same final
count of 91 rows.
The delete-metadata adapter follows the observable invariants in upstream
`delete/delete_metadata.test` with a local equivalent registered object store:
DataFusion writes the delete file, verifies active delete-file metadata and
delete-file bytes, then reads both latest and pre-delete snapshots while a
counting object-store wrapper asserts zero HEAD-style requests.
`delete/delete_same_transaction.test` and
`delete/delete_rollback_cleanup.test` are covered by the SQLite-backed
`ducklake_sql` transaction shim, which verifies transaction-local delete
visibility, commit-time repeated-delete consolidation, rollbacked row visibility,
and staged delete-file cleanup.
The empty-delete adapter follows upstream `delete/empty_delete.test`: DataFusion
executes a no-op delete, asserts zero affected rows, and DuckDB validates the
unchanged aggregate.
The deletion-vector adapter follows upstream `delete/deletion_vector.test` but
persists the equivalent DuckLake catalog option with
`CALL lake.set_option('write_deletion_vectors', 'true')`, because DuckDB's
`WRITE_DELETION_VECTORS true` attach option is connection-local and is not
visible to DataFusion after the fixture connection closes. DataFusion writes the
repeated deletes, verifies active Puffin metadata, and DuckDB validates the
checkpoint results through explicit snapshot-version reads.
The delete-file-stats adapter follows upstream `delete/delete_file_stats.test`:
DataFusion writes the positional delete files, and DuckDB validates that
`file_size_bytes` and `footer_size` metadata are populated.
The legacy-missing-mapping adapter follows upstream
`delete/delete_legacy_missing_mapping_after_rename_add_files.test`: DuckDB
registers an external Parquet file, renames the logical column, clears
`mapping_id` to model an older catalog shape, DataFusion reads/deletes by the
current column name using historical-name fallback, and DuckDB validates the
final rows.
The multi-delete adapter follows the repeated predicates from upstream
`delete/multi_deletes.test` as sequential DataFusion provider commits, because
DataFusion SQL does not expose the DuckDB transaction-local delete-file staging
used by the upstream script. It verifies the same consolidated partial-delete
file semantics by having DuckDB read back versioned aggregates, active
`begin_snapshot`/`partial_max` metadata, and the cleanup queue from the
DataFusion-written catalog.
The partial-max-snapshot adapter follows upstream
`delete/test_delete_partial_max_snapshot.test`: DuckDB creates and flushes a
small file-backed table, DataFusion performs three single-row deletes, and DuckDB
validates that the consolidated delete file's `partial_max` equals the Nth
delete snapshot indicated by `delete_count`.
The truncate-table adapter follows the committed file-backed half of upstream
`delete/truncate_table.test`: DuckDB creates a file-backed table, DataFusion
executes `DELETE FROM table` as a metadata-only truncate snapshot, and DuckDB
validates latest/versioned counts plus the absence of delete-file metadata.
The deletion-inlining adapters follow the file-backed, inlined-row, mixed
file-plus-inlined-row, non-sequential row id, multi-snapshot, multi-table,
schema-evolution, compaction/maintenance, partitioned, stats, large-delete, and
multi-file-flush cases from upstream `deletion_inlining/*`:
DataFusion writes threshold-sized inlined file deletions and closes matching
`ducklake_inlined_data_*` rows through table-change commits, then DuckDB validates
latest rows, time travel, schema-evolved read-back, DuckDB maintenance over
DataFusion-written inlined deletes, DataFusion-flushed inlined-delete metadata
read back by DuckDB, partitioned read-back, flushed delete-file summaries, table
stats, inlined-delete metadata, and `ducklake_table_deletions` output. The
transaction adapter has DuckDB execute the upstream rollback/commit
transaction sequence and then uses DataFusion to read the committed pre-flush,
rollbacked-flush, and committed-flush catalog states. The multi-file-flush adapter uses a bounded equivalent of the upstream
slow case, verifying DuckDB flushes DataFusion-written inlined deletes into
active delete files for multiple source data files while latest and versioned
reads remain DuckDB-compatible. The concurrent adapters cover same-table
`statement maybe` deletes plus multi-table single-row deletes that force
snapshot-commit retry while preserving inlined-delete metadata. The encrypted
deletion-inlining cases are intentionally tracked in the fail-closed lane
because encrypted catalogs and encrypted delete files are rejected before
planning.
The basic-update adapter follows upstream `update/basic_update.test`: DuckDB
creates the table, DataFusion updates even ids with an arithmetic assignment,
asserts the affected-row count, and DuckDB validates latest plus version-1
aggregates.
The update-expression adapter follows upstream `update/test_update_expression.test`:
DuckDB creates and populates the table, DataFusion updates a text column with a
`CASE` expression, asserts the affected-row count, and DuckDB validates latest
plus pre-update snapshot rows.
The update-partitioning adapter follows upstream `update/update_partitioning.test`:
DuckDB creates a partitioned table, DataFusion moves rows from partition `0` to
partition `2`, asserts the affected-row count, and DuckDB validates latest plus
version-3 partition counts.
The orphan-removal adapter follows upstream
`remove_orphans/remove_orphaned_files.test` with local and registered
object-store fixtures: DataFusion verifies dry-run visibility, deletes untracked
files, and preserves tracked data files plus files already scheduled for
cleanup.
The metadata-in-data-path adapter follows upstream
`remove_orphans/metadata_in_data_path.test`: orphan cleanup only considers
Parquet files, matching DuckDB's reference query, so a SQLite metadata catalog
stored inside `data_path` is preserved along with tracked data.
The mixed-path orphan adapter follows upstream
`remove_orphans/mixed_paths.test`: DataFusion verifies dry-run counts decrease
as table-directory, other-table-directory, and schema-level Parquet paths become
catalog-tracked.
The orphan-after-expire adapter follows upstream
`remove_orphans/orphan_after_expire.test` with a local equivalent fixture:
DataFusion keeps two tables active, performs insert/update plus snapshot
expiration and merge-adjacent maintenance on one table, then asserts orphan
cleanup reports no active files while both tables remain readable.
The concurrent-insert orphan-cleanup adapter follows upstream
`remove_orphans/concurrent_insert_orphan_cleanup.test`: DataFusion runs
concurrent append writers while age-guarded orphan cleanup repeatedly scans a
DuckDB-created SQLite DuckLake data path, then cleanup-all removes the known
orphan and DuckDB validates final row-count bounds plus duplicate absence.
The update-join-duplicates adapter follows the committed-table final-result
semantics of upstream `update/update_join_duplicates.test`: DataFusion
executes direct and derived joined-source `UPDATE ... FROM` statements through
`ducklake_sql`, which materializes duplicate and distinct source ids from
in-memory source tables, lowers the supported single-source equality forms to
equivalent provider-local `UPDATE ... WHERE id IN (...)` statements, and DuckDB
validates the duplicate, distinct, and all-duplicates final results. SQLite
transaction-shim coverage also verifies a source table created before `BEGIN`
can update rows inserted inside the same transaction before the squashed
`COMMIT`. The `update/update_not_null.test` adapter covers the committed-table
top-level NOT NULL failure shape against a DuckDB-created catalog: failed
DataFusion append/update attempts leave snapshot/data/delete metadata unchanged,
DuckDB reads back the unchanged row plus a later valid append, and SQLite
transaction-shim coverage verifies a failed NOT NULL update aborts later
transaction statements until `ROLLBACK`. Local tests also cover nested
struct/list/map append and nested struct update failures, and top-level
autocommit `ALTER COLUMN ... SET/DROP NOT NULL` has local SQL/provider coverage.
The `constraints/not_null.test` adapter covers the committed constraint half:
DataFusion rejects invalid NOT NULL inserts without metadata changes, commits
DROP NOT NULL plus a valid NULL insert, and rejects SET NOT NULL against
existing NULL rows before DuckDB reads back the result. SQLite transaction-shim
coverage also verifies top-level SET NOT NULL observes transaction-local
INSERT/DELETE/UPDATE rows, commits when staged deletes/updates remove NULLs,
rolls back staged metadata, and aborts after a staged NULL blocks the
constraint. The `constraints/not_null_drop_column.test` adapter covers the
committed DROP COLUMN half: DuckDB performs the schema changes, DataFusion
rejects invalid post-drop inserts without metadata changes, and DuckDB reads
back the surviving row. Broader nested ALTER constraint semantics are still
open. The `update/update_same_transaction.test` adapter covers
the basic SQLite-backed `ducklake_sql` transaction shim for create, insert,
update, pre-commit visibility, commit, and final DataFusion read-back. The
`update/update_rollback.test` adapter uses the same shim to verify
transaction-local update visibility, rollbacked row visibility, and staged
data/delete-file cleanup.
The ADD COLUMN default-stats adapter follows the committed-table metadata
surface of upstream `default/all_types_column_default_stats.test`: DataFusion
executes `ALTER TABLE ... ADD COLUMN ... DEFAULT` through `ducklake_sql` against
a SQLite-backed DuckLake provider, refreshes the registered provider schema,
reads default-backfilled rows, and asserts DuckLake table-column stats for
literal boolean and rounded wide-decimal defaults. The lower storage commit path
also has local DuckDB-file coverage plus env/live-gated Postgres and Quack
coverage for the same added-column metadata, table-column stats, snapshot
advance, and `altered_table:<id>` change rows. The upstream script's broader
transaction-local INSERT/ALTER/COMMIT visibility is still part of the remaining
transaction-local DDL/DML work; the narrower partitioned-table rename
transaction is covered by `partitioning/partition_rename_in_transaction.test`.
The `transaction/transaction_conflict_cleanup.test` adapter covers the first
transaction-conflict cleanup slice: two independent SQLite-backed
`ducklake_sql` transaction shims race on the same table name, the losing
transaction's COMMIT returns a conflict, and its staged Parquet file is removed
without overwriting the winning catalog metadata.
The `concurrent/concurrent_catalog_id_false_conflict.test` adapter covers the
matching no-conflict path for transaction-local CTAS: a stale transaction cleans
its old staged CTAS output, replays from the latest catalog snapshot, and commits
with freshly allocated catalog/file ids after another transaction has committed
and dropped a different table.
The `transaction/transaction_conflicts.test` adapter covers the broader
catalog/DML/partition conflict matrix with the same transaction shim: safe
CREATE TABLE and INSERT-only stale transactions replay, while same-object
catalog conflicts, insert-after-drop, schema races, and partition races fail
closed at COMMIT.
The `transaction/transaction_conflicts_delete.test` adapter covers the matching
DELETE conflict matrix: overlapping staged deletes, full-table deletes, and
deletes staged against a table concurrently dropped or altered fail closed at
COMMIT.
The `transaction/transaction_conflicts_view.test` adapter covers the matching
view conflict matrix: disjoint stale `CREATE VIEW` transactions replay safely,
while same-name `CREATE VIEW`, `CREATE TABLE`/`CREATE VIEW`, `DROP VIEW`, and
`COMMENT ON VIEW` races fail closed at COMMIT; the surviving active
`ducklake_tag` comment belongs to the winning transaction.
The `transaction/transaction_conflict_inlining.test` adapter covers
transaction-scoped `ducklake_flush_inlined_data`: concurrent catalog-wide flush
calls conflict at statement time without aborting the loser, and stale
flush/update or update/flush transactions fail closed at COMMIT.
The `compaction/compaction_delete_conflict.test` and
`rewrite_data_files/test_rewrite_transaction_conflict.test` adapters cover
transaction-scoped maintenance conflicts: stale delete/maintenance and
maintenance/delete commits fail closed, concurrent maintenance commits conflict,
and insert-only stale transactions replay safely after maintenance.
The table-stats-without-column-stats adapter follows upstream
`stats/table_stats_without_column_stats.test`: DataFusion appends to a catalog
with an existing table-level stats row and no column-level stats row, then
asserts that the new file's `row_id_start` is seeded from `next_row_id` and that
the stats row is updated in place.

The table-provider adapters currently consume:

| Upstream file | Provider-read cases |
|---|---:|
| `external-projects/ducklake/test/sql/add_files/add_empty_file.test` | 1 |
| `external-projects/ducklake/test/sql/add_files/add_file_specific_schema.test` | 1 |
| `external-projects/ducklake/test/sql/add_files/add_file_partitioned.test` | 3 |
| `external-projects/ducklake/test/sql/add_files/add_files.test` | 6 |
| `external-projects/ducklake/test/sql/add_files/add_files_compaction.test` | 2 |
| `external-projects/ducklake/test/sql/add_files/add_files_extra_columns.test` | 1 |
| `external-projects/ducklake/test/sql/add_files/add_files_hive.test` | 4 |
| `external-projects/ducklake/test/sql/add_files/add_files_hive_many_columns.test` | 1 |
| `external-projects/ducklake/test/sql/add_files/add_files_hive_mismatch.test` | 2 |
| `external-projects/ducklake/test/sql/add_files/add_files_hive_partition_cast.test` | 13 |
| `external-projects/ducklake/test/sql/add_files/add_files_list.test` | 1 |
| `external-projects/ducklake/test/sql/add_files/add_files_missing_columns.test` | 1 |
| `external-projects/ducklake/test/sql/add_files/add_files_missing_fields.test` | 1 |
| `external-projects/ducklake/test/sql/add_files/add_files_nested.test` | 2 |
| `external-projects/ducklake/test/sql/add_files/add_files_overlapping_globs.test` | 8 |
| `external-projects/ducklake/test/sql/add_files/add_files_rename.test` | 2 |
| `external-projects/ducklake/test/sql/add_files/add_removed_files.test` | 1 |
| `external-projects/ducklake/test/sql/add_files/add_old_list.test` | 1 |
| `external-projects/ducklake/test/sql/add_files/add_file_with_three_level_list.test` | 2 |
| `external-projects/ducklake/test/sql/add_files/add_columns_named_array_element.test` | 4 |
| `external-projects/ducklake/test/sql/add_files/add_files_nested_list_struct_nulls.test` | 3 |
| `external-projects/ducklake/test/sql/add_files/add_files_transaction_local.test` | 1 |
| `external-projects/ducklake/test/sql/add_files/add_files_type_check_decimal.test` | 3 |
| `external-projects/ducklake/test/sql/add_files/add_files_type_check_float.test` | 2 |
| `external-projects/ducklake/test/sql/add_files/add_files_type_check_integer.test` | 9 |
| `external-projects/ducklake/test/sql/add_files/add_files_type_check_nested.test` | 3 |
| `external-projects/ducklake/test/sql/add_files/add_files_type_check_string_blob.test` | 3 |
| `external-projects/ducklake/test/sql/add_files/add_files_type_check_uuid.test` | 1 |
| `external-projects/ducklake/test/sql/add_files/add_files_type_check_timestamp.test` | 7 |
| `external-projects/ducklake/test/sql/alter/add_column.test` | 3 |
| `external-projects/ducklake/test/sql/alter/add_column_default_stats.test` | 3 |
| `external-projects/ducklake/test/sql/alter/add_column_nested.test` | 1 |
| `external-projects/ducklake/test/sql/alter/alter_timestamptz_promotion.test` | 1 |
| `external-projects/ducklake/test/sql/alter/drop_column.test` | 1 |
| `external-projects/ducklake/test/sql/alter/drop_column_nested.test` | 1 |
| `external-projects/ducklake/test/sql/alter/expire_snapshot_bug.test` | 4 |
| `external-projects/ducklake/test/sql/alter/mixed_alter.test` | 1 |
| `external-projects/ducklake/test/sql/alter/mixed_alter2.test` | 2 |
| `external-projects/ducklake/test/sql/alter/multi_alter_same_column_transaction.test` | 4 |
| `external-projects/ducklake/test/sql/alter/promote_type.test` | 1 |
| `external-projects/ducklake/test/sql/alter/rename_column.test` | 2 |
| `external-projects/ducklake/test/sql/alter/rename_table.test` | 4 |
| `external-projects/ducklake/test/sql/alter/rename_table_case.test` | 2 |
| `external-projects/ducklake/test/sql/alter/set_default_duplicate_in_transaction.test` | 2 |
| `external-projects/ducklake/test/sql/alter/struct_evolution.test` | 7 |
| `external-projects/ducklake/test/sql/alter/struct_evolution_alter.test` | 10 |
| `external-projects/ducklake/test/sql/alter/struct_evolution_list_alter.test` | 7 |
| `external-projects/ducklake/test/sql/alter/struct_evolution_map_alter.test` | 4 |
| `external-projects/ducklake/test/sql/alter/struct_evolution_nested.test` | 5 |
| `external-projects/ducklake/test/sql/alter/struct_evolution_nested_alter.test` | 5 |
| `external-projects/ducklake/test/sql/alter/struct_evolution_reuse.test` | 2 |
| `external-projects/ducklake/test/sql/alter/struct_in_list_evolution.test` | 8 |
| `external-projects/ducklake/test/sql/alter/struct_in_map_evolution.test` | 5 |
| `external-projects/ducklake/test/sql/catalog/drop_table.test` | 2 |
| `external-projects/ducklake/test/sql/catalog/schema.test` | 5 |
| `external-projects/ducklake/test/sql/data_inlining/basic_data_inlining.test` | 5 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_alter.test` | 4 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_types.test` | 2 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_delete.test` | 3 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_transaction_local_alter.test` | 3 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_transaction_local_alter_type_rename.test` | 3 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_txn_delete_visibility.test` | 2 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_transaction_local_delete.test` | 3 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_filter.test` | 1 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_flush.test` | 3 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_flush_schema.test` | 4 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_flush_sequential_updates.test` | 3 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_interleaved_update.test` | 1 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_issue504.test` | 1 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_option.test` | 2 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_option_transaction_local.test` | 2 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_per_schema_alter.test` | 1 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_partitions.test` | 6 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_update.test` | 1 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_update_inline_verification.test` | 2 |
| `external-projects/ducklake/test/sql/data_inlining/inlined_data_flush_cleanup.test` | 5 |
| `external-projects/ducklake/test/sql/data_inlining/inlined_data_multi_table_fresh_connection.test` | 4 |
| `external-projects/ducklake/test/sql/data_inlining/inlining_double.test` | 1 |
| `external-projects/ducklake/test/sql/data_inlining/inlining_enabled_after_create.test` | 3 |
| `external-projects/ducklake/test/sql/data_inlining/inlining_reserved_column_names.test` | 7 |
| `external-projects/ducklake/test/sql/data_inlining/partition_inlining.test` | 8 |
| `external-projects/ducklake/test/sql/data_inlining/set_inlining_limit_after_attach.test` | 2 |
| `external-projects/ducklake/test/sql/data_inlining/superseded_inlined_table_flush_drop.test` | 1 |
| `external-projects/ducklake/test/sql/default/add_column_with_default.test` | 2 |
| `external-projects/ducklake/test/sql/default/default_expressions.test` | 4 |
| `external-projects/ducklake/test/sql/default/default_values.test` | 2 |
| `external-projects/ducklake/test/sql/default/struct_field_default.test` | 1 |
| `external-projects/ducklake/test/sql/ducklake_basic.test` | 7 |
| `external-projects/ducklake/test/sql/general/metadata_cache.test` | 2 |
| `external-projects/ducklake/test/sql/metadata/appender_data_files.test` | 7 |
| `external-projects/ducklake/test/sql/metadata/appender_partition_values.test` | 9 |
| `external-projects/ducklake/test/sql/stats/count_star_optimization_basic.test` | 14 |
| `external-projects/ducklake/test/sql/stats/count_star_optimization_file_operations.test` | 21 |
| `external-projects/ducklake/test/sql/stats/count_star_optimization_inlined.test` | 11 |
| `external-projects/ducklake/test/sql/stats/count_star_optimization_time_travel.test` | 4 |
| `external-projects/ducklake/test/sql/stats/filter_pushdown.test` | 12 |
| `external-projects/ducklake/test/sql/stats/min_max_optimization_basic.test` | 8 |
| `external-projects/ducklake/test/sql/stats/min_max_optimization_compaction.test` | 8 |
| `external-projects/ducklake/test/sql/stats/min_max_optimization_deletes.test` | 5 |
| `external-projects/ducklake/test/sql/stats/min_max_optimization_inlined.test` | 3 |
| `external-projects/ducklake/test/sql/stats/min_max_optimization_time_travel.test` | 4 |
| `external-projects/ducklake/test/sql/stats/min_max_nested_leaf_rewrite_corruption.test` | 3 |
| `external-projects/ducklake/test/sql/stats/topn_file_pruning.test` | 3 |
| `external-projects/ducklake/test/sql/partitioning/basic_partitioning.test` | 7 |
| `external-projects/ducklake/test/sql/partitioning/bucket_partitioning.test` | 34 |
| `external-projects/ducklake/test/sql/partitioning/bucket_pruning.test` | 6 |
| `external-projects/ducklake/test/sql/partitioning/disable_hive_partitioning.test` | 1 |
| `external-projects/ducklake/test/sql/partitioning/partition_key_name_conflict.test` | 2 |
| `external-projects/ducklake/test/sql/partitioning/partition_insert_bug.test` | 2 |
| `external-projects/ducklake/test/sql/partitioning/merge_adjacent_null_partition.test` | 4 |
| `external-projects/ducklake/test/sql/partitioning/partition_null.test` | 7 |
| `external-projects/ducklake/test/sql/partitioning/drop_partition_column.test` | 2 |
| `external-projects/ducklake/test/sql/partitioning/update_partition_function.test` | 3 |
| `external-projects/ducklake/test/sql/partitioning/year_month_day.test` | 1 |
| `external-projects/ducklake/test/sql/partitioning/partitioning_alter.test` | 1 |
| `external-projects/ducklake/test/sql/time_travel/basic_time_travel.test` | 7 |
| `external-projects/ducklake/test/sql/table_changes/ducklake_table_deletions.test` | 1 |
| `external-projects/ducklake/test/sql/table_changes/ducklake_table_deletions_compacted.test` | 8 |
| `external-projects/ducklake/test/sql/table_changes/ducklake_table_deletions_inlined_flush.test` | 1 |
| `external-projects/ducklake/test/sql/table_changes/ducklake_table_deletions_large.test` | 9 |
| `external-projects/ducklake/test/sql/table_changes/ducklake_table_deletions_partial_files.test` | 1 |
| `external-projects/ducklake/test/sql/types/all_types.test` | 1 |
| `external-projects/ducklake/test/sql/types/floats.test` | 24 |
| `external-projects/ducklake/test/sql/types/json.test` | 3 |
| `external-projects/ducklake/test/sql/types/list.test` | 5 |
| `external-projects/ducklake/test/sql/types/map.test` | 5 |
| `external-projects/ducklake/test/sql/types/null_byte.test` | 2 |
| `external-projects/ducklake/test/sql/types/struct.test` | 5 |
| `external-projects/ducklake/test/sql/types/timestamp.test` | 3 |

Each adapter forces the upstream `${DUCKLAKE_CONNECTION}` placeholder to a
SQLite-backed catalog, replays setup up to each selected query, and compares
plain DuckLake table read queries with DataFusion. Result strings are compared
using sqllogictest-style nested value formatting, empty-string handling,
null-byte escaping, timestamp formatting, and `rowsort` metadata. Provider-read
queries without `ORDER BY` or `LIMIT` are compared as multisets because SQL does
not define their row order.
This is the pattern to extend before trying to run larger upstream directories
wholesale.

The DuckDB-file backend has a separate upstream adapter lane for tests whose
metadata catalog is a DuckDB database rather than SQLite:

```sh
cargo test -p datafusion-ducklake-provider --no-default-features --features duckdb \
  --test duckdb_file_oracle upstream_duckdb_file_ -- --nocapture
```

Current DuckDB-file upstream adapters are:

| Upstream file | Provider-read cases |
|---|---:|
| `external-projects/ducklake/test/sql/add_files/add_empty_file.test` | 1 |
| `external-projects/ducklake/test/sql/add_files/add_file_partitioned.test` | 3 |
| `external-projects/ducklake/test/sql/add_files/add_file_specific_schema.test` | 1 |
| `external-projects/ducklake/test/sql/add_files/add_files.test` | 6 |
| `external-projects/ducklake/test/sql/add_files/add_files_compaction.test` | 2 |
| `external-projects/ducklake/test/sql/add_files/add_files_extra_columns.test` | 1 |
| `external-projects/ducklake/test/sql/add_files/add_files_hive.test` | 4 |
| `external-projects/ducklake/test/sql/add_files/add_files_hive_many_columns.test` | 1 |
| `external-projects/ducklake/test/sql/add_files/add_files_hive_mismatch.test` | 2 |
| `external-projects/ducklake/test/sql/add_files/add_files_hive_partition_cast.test` | 15 |
| `external-projects/ducklake/test/sql/add_files/add_files_list.test` | 1 |
| `external-projects/ducklake/test/sql/add_files/add_files_missing_columns.test` | 1 |
| `external-projects/ducklake/test/sql/add_files/add_files_missing_fields.test` | 1 |
| `external-projects/ducklake/test/sql/add_files/add_files_nested.test` | 2 |
| `external-projects/ducklake/test/sql/add_files/add_files_overlapping_globs.test` | 8 |
| `external-projects/ducklake/test/sql/add_files/add_files_rename.test` | 2 |
| `external-projects/ducklake/test/sql/add_files/add_files_type_check_decimal.test` | 3 |
| `external-projects/ducklake/test/sql/add_files/add_files_type_check_float.test` | 2 |
| `external-projects/ducklake/test/sql/add_files/add_files_type_check_integer.test` | 9 |
| `external-projects/ducklake/test/sql/add_files/add_files_type_check_nested.test` | 3 |
| `external-projects/ducklake/test/sql/add_files/add_files_type_check_string_blob.test` | 3 |
| `external-projects/ducklake/test/sql/add_files/add_files_type_check_uuid.test` | 1 |
| `external-projects/ducklake/test/sql/add_files/add_files_type_check_timestamp.test` | 7 |
| `external-projects/ducklake/test/sql/add_files/add_removed_files.test` | 1 |
| `external-projects/ducklake/test/sql/add_files/add_old_list.test` | 1 |
| `external-projects/ducklake/test/sql/add_files/add_file_with_three_level_list.test` | 2 |
| `external-projects/ducklake/test/sql/add_files/add_columns_named_array_element.test` | 4 |
| `external-projects/ducklake/test/sql/add_files/add_files_nested_list_struct_nulls.test` | 3 |
| `external-projects/ducklake/test/sql/add_files/add_files_transaction_local.test` | 1 |
| `external-projects/ducklake/test/sql/alter/add_column.test` | 3 |
| `external-projects/ducklake/test/sql/alter/add_column_default_stats.test` | 3 |
| `external-projects/ducklake/test/sql/alter/add_column_nested.test` | 1 |
| `external-projects/ducklake/test/sql/alter/alter_timestamptz_promotion.test` | 1 |
| `external-projects/ducklake/test/sql/alter/drop_column.test` | 1 |
| `external-projects/ducklake/test/sql/alter/drop_column_nested.test` | 1 |
| `external-projects/ducklake/test/sql/alter/expire_snapshot_bug.test` | 4 |
| `external-projects/ducklake/test/sql/alter/mixed_alter.test` | 1 |
| `external-projects/ducklake/test/sql/alter/mixed_alter2.test` | 2 |
| `external-projects/ducklake/test/sql/alter/multi_alter_same_column_transaction.test` | 4 |
| `external-projects/ducklake/test/sql/alter/promote_type.test` | 1 |
| `external-projects/ducklake/test/sql/alter/rename_column.test` | 2 |
| `external-projects/ducklake/test/sql/alter/rename_table.test` | 4 |
| `external-projects/ducklake/test/sql/alter/rename_table_case.test` | 2 |
| `external-projects/ducklake/test/sql/alter/set_default_duplicate_in_transaction.test` | 2 |
| `external-projects/ducklake/test/sql/alter/struct_evolution.test` | 7 |
| `external-projects/ducklake/test/sql/alter/struct_evolution_alter.test` | 10 |
| `external-projects/ducklake/test/sql/alter/struct_evolution_list_alter.test` | 7 |
| `external-projects/ducklake/test/sql/alter/struct_evolution_map_alter.test` | 4 |
| `external-projects/ducklake/test/sql/alter/struct_evolution_nested.test` | 5 |
| `external-projects/ducklake/test/sql/alter/struct_evolution_nested_alter.test` | 5 |
| `external-projects/ducklake/test/sql/alter/struct_evolution_reuse.test` | 2 |
| `external-projects/ducklake/test/sql/alter/struct_in_list_evolution.test` | 8 |
| `external-projects/ducklake/test/sql/alter/struct_in_map_evolution.test` | 5 |
| `external-projects/ducklake/test/sql/catalog/drop_table.test` | 2 |
| `external-projects/ducklake/test/sql/catalog/schema.test` | 5 |
| `external-projects/ducklake/test/sql/data_inlining/basic_data_inlining.test` | 5 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_alter.test` | 4 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_types.test` | 2 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_delete.test` | 3 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_transaction_local_alter.test` | 3 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_transaction_local_alter_type_rename.test` | 3 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_txn_delete_visibility.test` | 2 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_transaction_local_delete.test` | 3 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_filter.test` | 1 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_flush.test` | 3 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_flush_schema.test` | 4 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_flush_sequential_updates.test` | 3 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_interleaved_update.test` | 1 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_issue504.test` | 1 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_option.test` | 2 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_option_transaction_local.test` | 2 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_per_schema_alter.test` | 1 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_partitions.test` | 6 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_update.test` | 1 |
| `external-projects/ducklake/test/sql/data_inlining/data_inlining_update_inline_verification.test` | 2 |
| `external-projects/ducklake/test/sql/data_inlining/inlined_data_flush_cleanup.test` | 5 |
| `external-projects/ducklake/test/sql/data_inlining/inlined_data_multi_table_fresh_connection.test` | 4 |
| `external-projects/ducklake/test/sql/data_inlining/inlining_double.test` | 1 |
| `external-projects/ducklake/test/sql/data_inlining/inlining_enabled_after_create.test` | 3 |
| `external-projects/ducklake/test/sql/data_inlining/inlining_reserved_column_names.test` | 7 |
| `external-projects/ducklake/test/sql/data_inlining/partition_inlining.test` | 8 |
| `external-projects/ducklake/test/sql/data_inlining/set_inlining_limit_after_attach.test` | 2 |
| `external-projects/ducklake/test/sql/data_inlining/superseded_inlined_table_flush_drop.test` | 1 |
| `external-projects/ducklake/test/sql/default/add_column_with_default.test` | 2 |
| `external-projects/ducklake/test/sql/default/default_expressions.test` | 3 |
| `external-projects/ducklake/test/sql/default/default_values.test` | 2 |
| `external-projects/ducklake/test/sql/default/struct_field_default.test` | 1 |
| `external-projects/ducklake/test/sql/ducklake_basic.test` | 7 |
| `external-projects/ducklake/test/sql/general/metadata_cache.test` | 2 |
| `external-projects/ducklake/test/sql/metadata/appender_data_files.test` | 7 |
| `external-projects/ducklake/test/sql/metadata/appender_partition_values.test` | 9 |
| `external-projects/ducklake/test/sql/stats/count_star_optimization_basic.test` | 14 |
| `external-projects/ducklake/test/sql/stats/count_star_optimization_file_operations.test` | 21 |
| `external-projects/ducklake/test/sql/stats/count_star_optimization_inlined.test` | 11 |
| `external-projects/ducklake/test/sql/stats/count_star_optimization_time_travel.test` | 4 |
| `external-projects/ducklake/test/sql/stats/filter_pushdown.test` | 12 |
| `external-projects/ducklake/test/sql/stats/min_max_optimization_basic.test` | 8 |
| `external-projects/ducklake/test/sql/stats/min_max_optimization_compaction.test` | 8 |
| `external-projects/ducklake/test/sql/stats/min_max_optimization_deletes.test` | 5 |
| `external-projects/ducklake/test/sql/stats/min_max_optimization_inlined.test` | 3 |
| `external-projects/ducklake/test/sql/stats/min_max_optimization_time_travel.test` | 4 |
| `external-projects/ducklake/test/sql/stats/min_max_nested_leaf_rewrite_corruption.test` | 3 |
| `external-projects/ducklake/test/sql/stats/topn_file_pruning.test` | 3 |
| `external-projects/ducklake/test/sql/partitioning/basic_partitioning.test` | 7 |
| `external-projects/ducklake/test/sql/partitioning/bucket_partitioning.test` | 34 |
| `external-projects/ducklake/test/sql/partitioning/bucket_pruning.test` | 6 |
| `external-projects/ducklake/test/sql/partitioning/disable_hive_partitioning.test` | 1 |
| `external-projects/ducklake/test/sql/partitioning/drop_partition_column.test` | 2 |
| `external-projects/ducklake/test/sql/partitioning/partition_key_name_conflict.test` | 2 |
| `external-projects/ducklake/test/sql/partitioning/partition_insert_bug.test` | 2 |
| `external-projects/ducklake/test/sql/partitioning/merge_adjacent_null_partition.test` | 4 |
| `external-projects/ducklake/test/sql/partitioning/partition_null.test` | 7 |
| `external-projects/ducklake/test/sql/partitioning/update_partition_function.test` | 3 |
| `external-projects/ducklake/test/sql/partitioning/year_month_day.test` | 1 |
| `external-projects/ducklake/test/sql/partitioning/partitioning_alter.test` | 1 |
| `external-projects/ducklake/test/sql/time_travel/basic_time_travel.test` | 7 |
| `external-projects/ducklake/test/sql/table_changes/ducklake_table_deletions.test` | 1 |
| `external-projects/ducklake/test/sql/table_changes/ducklake_table_deletions_compacted.test` | 8 |
| `external-projects/ducklake/test/sql/table_changes/ducklake_table_deletions_inlined_flush.test` | 1 |
| `external-projects/ducklake/test/sql/table_changes/ducklake_table_deletions_large.test` | 9 |
| `external-projects/ducklake/test/sql/table_changes/ducklake_table_deletions_partial_files.test` | 1 |
| `external-projects/ducklake/test/sql/types/all_types.test` | 1 |
| `external-projects/ducklake/test/sql/types/floats.test` | 24 |
| `external-projects/ducklake/test/sql/types/json.test` | 3 |
| `external-projects/ducklake/test/sql/types/list.test` | 5 |
| `external-projects/ducklake/test/sql/types/map.test` | 5 |
| `external-projects/ducklake/test/sql/types/null_byte.test` | 2 |
| `external-projects/ducklake/test/sql/types/struct.test` | 5 |
| `external-projects/ducklake/test/sql/types/timestamp.test` | 3 |

Run the Postgres/MinIO-backed suite with the canonical wrapper:

```sh
scripts/test-live-postgres-minio.sh
```

That wrapper delegates to the lower-level `scripts/run-postgres-minio-tests.sh`
service runner. The runner labels and times each leg: bounded `docker version`
preflight, Compose startup, Postgres/MinIO readiness, live Postgres
storage/provider tests, S3-compatible table-factory/oracle tests, and the
Postgres+MinIO maintenance provider suite. If a failure occurs after services
start, it prints Compose status plus recent Postgres/MinIO logs before cleanup. Set
`DUCKLAKE_DOCKER_PREFLIGHT_TIMEOUT_SECONDS` to adjust the Docker preflight
timeout, and set `DUCKLAKE_KEEP_INTEGRATION_SERVICES=1` to leave the containers
running. CI runs this same script for the Postgres/MinIO integration gate.

Docker is not required if equivalent services already exist. Set
`DUCKLAKE_USE_EXISTING_INTEGRATION_SERVICES=1` and provide the Postgres/S3
environment variables below; the S3 bucket must already exist because the
Compose-only `minio-client` bootstrap is skipped. For non-MinIO endpoints, set
`DUCKLAKE_S3_TEST_HEALTH_URL` to a compatible readiness URL or
`DUCKLAKE_S3_TEST_SKIP_HEALTHCHECK=1` to let the cargo tests perform the live
connectivity proof directly. Use `DUCKLAKE_INTEGRATION_READINESS_ATTEMPTS` and
`DUCKLAKE_INTEGRATION_READINESS_SLEEP_SECONDS` to shorten or lengthen the
readiness wait.

Postgres tests use:

```sh
export DUCKLAKE_POSTGRES_TEST_DSN="host=localhost port=5432 user=postgres password=postgres dbname=postgres"
cargo test -p ducklake-storage --features postgres
cargo test -p datafusion-ducklake-provider --no-default-features --features postgres --test postgres_backend
```

The `postgres_backend` test also contains an opportunistic DuckDB oracle. When a
`duckdb` CLI is available and can `INSTALL/LOAD ducklake` plus `INSTALL/LOAD
postgres`, it creates a DuckLake catalog in Postgres through the real DuckDB
extension and compares DataFusion rows with DuckDB rows. If the CLI or extensions
are unavailable, that oracle path skips like the other DuckDB oracle tests. The
current oracle set includes DuckDB-produced Postgres delete/update metadata,
inlined rows, catalog settings, and schema evolution with `ADD COLUMN ...
DEFAULT` default backfill.

## Object Store Configuration

`DuckLakeTableFactory` can register a DataFusion object store from external-table
options before it builds the table provider. This is the path used by the MinIO
tests and by applications that want DuckLake catalog paths to resolve through a
runtime-registered object store.

Use these options in `CREATE EXTERNAL TABLE ... OPTIONS (...)` or in the
DataFusion `CreateExternalTable` options map:

| Option | Meaning |
|---|---|
| `object_store_url` | Store root registered with DataFusion. It must not include an object path. Examples: `s3://mybucket`, `memory://lake`, `file:///tmp/lake`. |
| `object_store_local_path` | Local filesystem prefix to register for `object_store_url`. Use this for local-prefix tests and development fixtures. |
| `object_store_config.<key>` | Option forwarded to `object_store::parse_url_opts` when `object_store_local_path` is not set. |
| `object_store_config_<key>` | Underscore alias for the same forwarded option, useful in APIs that dislike dots. |
| `virtual_columns` | Optional boolean. When `true`, creates a virtual-visible scan provider for explicit `filename`, `file_row_number`, `file_index`, `rowid`, and `snapshot_id` references. Register `register_ducklake_virtual_column_analyzer` on the `SessionContext` to make plain `SELECT *` hide those virtual columns again. |

The `snapshot_timestamp` option accepts either integer DuckLake microseconds or
timestamp text such as `1970-01-01 00:00:00.000250+00`.

For S3-compatible stores, the tested keys are:

| Forwarded key | MinIO test env var | Example |
|---|---|---|
| `aws_endpoint` | `DUCKLAKE_S3_TEST_ENDPOINT` | `http://127.0.0.1:9000` |
| `aws_access_key_id` | `DUCKLAKE_S3_TEST_ACCESS_KEY_ID` | `admin` |
| `aws_secret_access_key` | `DUCKLAKE_S3_TEST_SECRET_ACCESS_KEY` | `password` |
| `aws_region` | `DUCKLAKE_S3_TEST_REGION` | `us-east-1` |
| `aws_allow_http` | set by tests for MinIO | `true` |
| `aws_virtual_hosted_style_request` | set by tests for MinIO | `false` |

Example factory options for MinIO:

```text
backend=sqlite
object_store_url=s3://mybucket
object_store_config.aws_endpoint=http://127.0.0.1:9000
object_store_config.aws_access_key_id=admin
object_store_config.aws_secret_access_key=password
object_store_config.aws_region=us-east-1
object_store_config.aws_allow_http=true
object_store_config.aws_virtual_hosted_style_request=false
```

The catalog's `ducklake_metadata.data_path` still controls the table data root.
`object_store_url` only registers the store with DataFusion so paths under that
root can be opened, written, compacted, or cleaned up.

## Time Travel Table Function

`DuckLakeTableFunction` exposes the same provider construction path as
`DuckLakeTableFactory`, but as a DataFusion table function. Register it in a
session with `register_ducklake_table_function`:

```rust
use std::collections::HashMap;

use datafusion_ducklake_provider::register_ducklake_table_function;

register_ducklake_table_function(&ctx, "ducklake_scan", HashMap::new());
```

The SQL arguments are literal-only:

```sql
SELECT * FROM ducklake_scan('/tmp/catalog.sqlite', 'numbers');
SELECT id FROM ducklake_scan('/tmp/catalog.sqlite', 'main', 'numbers');
SELECT id FROM ducklake_scan('/tmp/catalog.sqlite', 'main', 'numbers', 'version', 1);
SELECT id FROM ducklake_scan('/tmp/catalog.sqlite', 'main', 'numbers', 'timestamp', 250);
```

Two-argument calls default to schema `main` and the latest snapshot. The
snapshot selector accepts `version`/`snapshot_version` or
`timestamp`/`snapshot_timestamp`/`as_of`; timestamp values may be integer
DuckLake microseconds, timestamp strings, or SQL timestamp literals.

Backend and object-store settings are supplied at registration time through the
same option keys used by `DuckLakeTableFactory`, for example `backend=quack`,
`token=...`, `metadata_catalog=...`, `object_store_url=...`, and
`object_store_config.*`. Passing `virtual_columns=true` creates a
virtual-visible scan provider and registers the DuckLake analyzer rule so plain
`SELECT *` hides virtual columns while explicit virtual-column references bind.
For `backend=duckdb`, `metadata_schema=...` selects a specific DuckDB schema
that stores the DuckLake metadata tables; without it the backend still autodetects
a single non-`main` metadata schema and rejects ambiguous catalog files with
multiple `ducklake_metadata` tables.

## Catalog Listing Refresh

`DuckLakeCatalog` and `DuckLakeSchema` resolve table providers against the latest
snapshot when DataFusion asks for a specific table. Their `schema_names()` and
`table_names()` methods are synchronous DataFusion trait methods, so they expose
an in-memory listing cache. Build and keep a typed catalog handle when an
application needs to refresh those listings after external DuckLake commits:

```rust
use std::sync::Arc;

use datafusion_ducklake_provider::DuckLakeCatalog;

let catalog = Arc::new(DuckLakeCatalog::try_new(backend).await?);
ctx.register_catalog("lake", catalog.clone());

// After another writer commits schema/table changes:
catalog.refresh().await?;
```

An individual `DuckLakeSchema` handle also has `refresh().await` for callers that
only need to refresh one schema listing.

MinIO-backed S3/object-store read/write tests use:

```sh
export DUCKLAKE_S3_TEST_ENDPOINT="http://127.0.0.1:9000"
export DUCKLAKE_S3_TEST_BUCKET="mybucket"
export DUCKLAKE_S3_TEST_ACCESS_KEY_ID="admin"
export DUCKLAKE_S3_TEST_SECRET_ACCESS_KEY="password"
export DUCKLAKE_S3_TEST_REGION="us-east-1"
cargo test -p datafusion-ducklake-provider --no-default-features --features sqlite,object-store-s3 --test select table_factory_minio
```

DuckDB-produced SQLite catalog plus MinIO data, delete-file, and
schema-evolution oracles:

```sh
export DUCKLAKE_S3_TEST_ENDPOINT="http://127.0.0.1:9000"
export DUCKLAKE_S3_TEST_BUCKET="mybucket"
export DUCKLAKE_S3_TEST_ACCESS_KEY_ID="admin"
export DUCKLAKE_S3_TEST_SECRET_ACCESS_KEY="password"
export DUCKLAKE_S3_TEST_REGION="us-east-1"
cargo test -p datafusion-ducklake-provider --no-default-features --features sqlite,object-store-s3 --test duckdb_oracle duckdb_s3_ -- --nocapture
```

Postgres catalog plus MinIO object-store tests use both env groups:

```sh
export DUCKLAKE_POSTGRES_TEST_DSN="host=localhost port=5432 user=postgres password=postgres dbname=postgres"
export DUCKLAKE_S3_TEST_ENDPOINT="http://127.0.0.1:9000"
export DUCKLAKE_S3_TEST_BUCKET="mybucket"
export DUCKLAKE_S3_TEST_ACCESS_KEY_ID="admin"
export DUCKLAKE_S3_TEST_SECRET_ACCESS_KEY="password"
export DUCKLAKE_S3_TEST_REGION="us-east-1"
cargo test -p datafusion-ducklake-provider --no-default-features --features postgres,object-store-s3 --test postgres_backend postgres_backend_minio_object_store
```

This mirrors the upstream DuckLake MinIO test setup in
`external-projects/ducklake/scripts/docker-compose.yml`.

## Quack Server Tests

The Quack backend is client-only. Real-server tests use the installed DuckDB CLI
and DuckDB's Quack extension. The server helper follows DuckDB's Quack reference:
<https://duckdb.org/docs/current/quack/reference>.

```sh
scripts/start-quack-server.sh
```

Or run the opt-in Quack live tests with one command:

```sh
scripts/test-live-quack.sh
```

CI runs this wrapper after installing the pinned DuckDB CLI and loading the
Quack extension. It delegates to the lower-level
`scripts/run-quack-live-tests.sh` service runner. The runner starts a DuckDB
Quack server, then verifies storage protocol round-trips, mutation SQL,
append/delete/mixed table-change metadata commits, snapshot expiration and
backend-local scheduled cleanup against a temporary catalog, DataFusion provider
reads, DataFusion provider append/delete/update and merge-adjacent compaction
read-back over a local `data_path`, snapshot-version time travel over inlined
rows, and a DuckDB-extension-produced SQLite DuckLake catalog exposed through
DuckDB's `METADATA_CATALOG` attach option for both Parquet-backed and inlined
data, plus provider-native flushing of DataFusion inlined file-deletion metadata
into materialized delete files. The latest local runner pass covers 17 storage
live tests and 21 DataFusion provider live tests.

The script runs:

```sql
INSTALL quack;
LOAD quack;
CALL quack_serve('quack:localhost', token := 'asdf');
```

`quack:localhost` is localhost-only by default and uses DuckDB's default Quack
port, `9494`. The default token is four characters because DuckDB requires
explicit Quack tokens to be at least four characters long.
For manual exploration, DuckDB can also run `CALL quack_serve('quack:localhost')`
and print a generated token. The helper supports that exact form with
`DUCKLAKE_QUACK_TEST_TOKEN=`; the scripted tests use an explicit token so the
Rust client can authenticate deterministically.

It accepts:

| Env var | Default | Meaning |
|---|---|---|
| `DUCKDB_BIN` | `duckdb` | DuckDB CLI to run. |
| `DUCKLAKE_QUACK_TEST_URI` | `quack:localhost` | Server URI. |
| `DUCKLAKE_QUACK_TEST_TOKEN` | `asdf` | Quack token. Set to an empty string to let DuckDB generate and print one. |
| `DUCKLAKE_QUACK_TEST_DATABASE` | `:memory:` | DuckDB database path. |
| `DUCKLAKE_QUACK_TEST_INIT_SQL` | unset | Optional SQL file executed before `quack_serve`. |
| `DUCKLAKE_QUACK_TEST_ALLOW_OTHER_HOSTNAME` | unset | Optional `allow_other_hostname` argument for `quack_serve`. |
| `DUCKLAKE_QUACK_TEST_DISABLE_SSL` | unset | Optional `disable_ssl` argument for `quack_serve`. |
| `DATAFUSION_DUCKLAKE_QUACK_COMMIT_MODE` | `auto` | Quack metadata commit path for Rust-created catalogs: `auto`, `client`, `server`, or `server_required`. |

When the Quack server init SQL attaches a DuckDB-produced DuckLake catalog with
DuckDB's `METADATA_CATALOG` option, pass the same name to
`DuckLakeTableFactory` as `metadata_catalog`:

```sql
INSTALL ducklake;
LOAD ducklake;
ATTACH 'ducklake:sqlite:/tmp/catalog.sqlite' AS lake (
  DATA_PATH '/tmp/lake-data',
  METADATA_CATALOG 'ducklake_meta',
  DATA_INLINING_ROW_LIMIT 0
);
CREATE TABLE lake.numbers AS SELECT 1 AS id;
```

```text
backend=quack
token=asdf
metadata_catalog=ducklake_meta
schema=main
table=numbers
```

Run the storage live tests against a separately started server:

```sh
DUCKLAKE_QUACK_LIVE_TEST=1 cargo test -p ducklake-storage --no-default-features --features quack live_quack_ -- --nocapture
```

The DataFusion provider live test starts the script itself on a test port and
initializes an in-memory fixture:

```sh
DUCKLAKE_QUACK_LIVE_TEST=1 cargo test -p datafusion-ducklake-provider --no-default-features --features quack --test quack_live -- --nocapture
```

Stop a manually started Quack server with `Ctrl-C`.
