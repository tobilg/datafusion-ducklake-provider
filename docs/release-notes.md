# Historical Implementation Notes

Release history for users and packagers lives in the root `CHANGELOG.md`.
Current unsupported behavior is summarized in `docs/known-limitations.md`.

This file is a historical implementation log for maintainers. It preserves the
main compatibility changes made while building the current release line, but it
is not the primary user-facing release note source.

## Compatibility Testing

`DuckLakeSessionContext` now provides a wrapper context whose `ctx.sql(...)`
routes through the DuckLake compatibility layer. That includes DuckDB-style
explicit-path DuckLake `ATTACH`/`DETACH` as a convenience catalog registration
surface. The lower-level `ducklake_sql(&ctx, sql)` helper remains available for
callers that already own a raw DataFusion context. Supported forms include
DuckDB-file, SQLite, Postgres, and Quack URI prefixes behind their matching
crate features. DuckDB-file attach can initialize a missing catalog with the
DuckDB-compatible `<metadata>.files/` data path default; SQLite attach can
initialize a missing catalog when `DATA_PATH` is supplied. Postgres and Quack
creation are not implemented yet, while attach validates existing
catalogs. Read-only and snapshot attach options propagate through the
registered catalog so DDL, DML, and mutating maintenance are rejected before
writing.

Quack catalogs now expose an explicit metadata commit mode. The default `auto`
mode uses the DuckDB server-side `ducklake_commit` staged-table path when the
server supports it and the data commit shape can be represented there, otherwise
it falls back to the existing client-side SQL path. `client` forces client-side
metadata commits, while `server`/`server_required` fails instead of falling back.
The setting is available through Rust (`QuackCatalog::with_commit_mode`), Quack
`ATTACH` (`QUACK_COMMIT_MODE`/`COMMIT_MODE`), table-factory options
(`quack_commit_mode`/`commit_mode`), and
`DATAFUSION_DUCKLAKE_QUACK_COMMIT_MODE`.

The public S3-compatible object-store feature is now named `object-store-s3` in
both `ducklake-storage` and `datafusion-ducklake-provider`. The feature still enables the
upstream `object_store/aws` integration internally, but examples, scripts, CI
commands, and docs now use the vendor-neutral crate feature name.

The repository now has comprehensive user and maintainer documentation:
`docs/user-guide.md` covers onboarding, backend setup, registration patterns,
object stores, reads, writes, maintenance, and examples;
`docs/sql-reference.md` documents DuckLake-specific SQL shims, DDL/DML,
maintenance calls, settings, virtual columns, transactions, and unsupported SQL
surface; and `docs/architecture.md` describes crate boundaries, backend
responsibilities, read/write/maintenance paths, object-store handling, virtual
columns, fail-closed behavior, and the testing architecture. The root README and
provider-crate README link to these entry points.

The DuckDB-shaped maintenance SQL shim is no longer documented as SQLite-only.
`ducklake_sql` now documents backend-generic dispatch for registered DuckLake
catalogs with enabled `sqlite`, `duckdb`, `postgres`, or `quack` features,
including cleanup, orphan cleanup, snapshot expiration, inlined-data flush,
merge-adjacent compaction, rewrite-data-files, metadata functions, change-feed
functions, option writes, the commit-message session hook, and the supported
local-file subset of `ducklake_add_data_files`. Remaining unsupported helpers
or argument shapes are listed as clear unsupported feature errors until their
planners are implemented.

The upstream DuckLake sqllogictest harness now classifies every file in the
pinned `external-projects/ducklake/test` corpus and requires explicit reasons
for reference-only files. The SQLite-backed upstream oracle lane currently
passes 273 tests, and the DuckDB-file oracle lane passes 174 tests. The
DuckDB-file expected-row harness and direct SQLite-backed DuckDB oracle helpers
write temporary TSV files instead of relying on `COPY ... TO STDOUT`, so they
are not sensitive to local `/dev/stdout` access policy while preserving
DuckDB's row rendering. The Quack live runner passes against the installed
DuckDB CLI with 17 storage live tests and 21 DataFusion provider live tests.
The current tiered `scripts/test-*.sh` runners group the corpus manifest check,
DuckDB-produced SQLite oracle suite, and DuckDB-file provider oracle suite;
they preflight the DuckDB CLI/extensions and require the upstream test corpus
by default so skipped oracle tests cannot masquerade as a final read-fidelity
pass. The runners label and time each leg so long release-audit runs are
diagnosable without reducing coverage. CI uses these runners so the documented
read-fidelity lanes stay executable together. The same runner infrastructure
also has opt-in remote legs for the DSN/DuckDB Postgres read-oracle subset and
the installed DuckDB Quack live suite. Current local evidence includes a full runner pass for
the corpus manifest plus `duckdb_oracle` 331/331 tests and `duckdb_file_oracle`
174/174 tests; the most recent final-audit run completed the SQLite oracle lane
in 735.14s and the DuckDB-file oracle lane in 857.18s.

DuckDB-file provider-oracle coverage now includes DataFusion-written inlined
file deletions flushed through `flush_inlined_data_for_catalog` into a
materialized positional delete file, with DuckDB latest and version-pinned
read-back after the flush. The Quack live provider suite now covers the same
DataFusion-written inlined file-deletion flush shape through a real DuckDB Quack
server, with latest and version-pinned DataFusion reads after the materialized
delete-file flush. Quack now also reads DuckDB-produced nested inlined
struct/list/map rows exposed through `METADATA_CATALOG`, including DuckDB
literal-string nested metadata values. The Postgres provider suite has a
matching DSN-gated regression that is compile-verified in skipped mode locally
and live-runnable when `DUCKLAKE_POSTGRES_TEST_DSN` is set; a DuckDB/Postgres
oracle is wired for the same DataFusion-write/DuckDB-read-back path.

The Rust distribution surface now includes compile-checked examples for direct
table registration, catalog registration, table-factory registration,
S3-compatible object-store configuration, DuckDB-file catalogs, Postgres
catalogs, and Quack catalogs. `scripts/check-package-layout.sh` now compiles
the non-DuckDB example feature sets as part of the release-layout gate.
Each Rust crate now declares a crate-local README for package metadata, and the
workspace README summarizes the crate split, feature sets, examples, and
compatibility gates.

The lightweight feature-powerset gates now exclude both `duckdb` and `embedded`
for `ducklake-storage` and `datafusion-ducklake-provider`. This prevents the `embedded`
convenience feature from accidentally pulling bundled DuckDB into the
non-embedded release matrix; both crates pass all 30 corrected combinations.

Release dry-run checks now have a dedicated script:
`scripts/check-publish-dry-run.sh` runs `cargo publish --dry-run` for the
independently publishable `ducklake-catalog` crate and package-layout checks for
the higher-level crates, whose full dry-runs belong to the staged publish job
after dependency crates exist in the registry.

Focused upstream rowid coverage now compares DuckDB-authored committed `rowid`
reads with DataFusion virtual-column reads across time travel, delete/update
history, equality/range filters, and a partitioned MERGE/update shape. The
DuckDB `ducklake_last_committed_snapshot` sqllogictest is documented as
connection-local extension state rather than persisted DuckLake metadata.
DuckDB-produced Postgres catalog settings now compare DuckDB's
`ducklake_settings` output with `ducklake_storage::catalog_settings`, covering
the upstream Postgres settings shape without implementing DuckDB's SQL helper
surface in DataFusion.
DuckDB-produced Postgres schema evolution now has a live-gated oracle that
creates `ALTER TABLE ... ADD COLUMN ... DEFAULT` metadata through DuckDB,
asserts the evolved DuckLake column metadata is visible, and compares
DataFusion rows with DuckDB rows.
SQLite direct-provider schema refresh now has an explicit
`TableProvider::schema()` assertion after `ducklake_sql` commits top-level
`ADD COLUMN` metadata, proving the re-registered provider exposes new columns
before subsequent DataFusion SQL planning.
DuckDB-file schema-evolution read fidelity now covers the same
delete-after-evolution and partial-file-after-evolution shapes already covered
by the SQLite DuckDB oracle lane, using DuckDB-extension-produced DuckDB-file
catalogs and DataFusion/DuckDB row comparisons. The schema-evolution cluster
now also compares version- and timestamp-pinned snapshots where DuckDB accepts
the evolved projection, including pre-delete and post-delete evolved snapshots.
DuckDB-file name-mapping read fidelity now also has a direct DuckDB-produced
external-file oracle: DuckDB writes two external Parquet files, imports them
with `ducklake_add_data_files`, renames the logical column, and DataFusion
matches DuckDB for latest plus DuckDB-readable version/timestamp snapshots.
Partitioned external-file name mapping is covered in the DuckDB-file lane as
well: the imported Parquet files omit the partition column physically, DuckDB
derives it from Hive-style path metadata, the logical data column is renamed,
and DataFusion matches DuckDB for full and partition-filtered reads.
The DuckDB-file oracle lane now also covers nested external-file name mapping:
DuckDB imports Parquet files with struct, list, and map columns, applies nested
rename/default backfill, and DataFusion's Arrow output matches DuckDB for the
same nested fields.
DuckDB-produced SQLite catalog settings with an S3/MinIO data path now compare
DuckDB's `ducklake_settings('lake')` data-path shape with
`ducklake_storage::catalog_settings`, moving
`metadata/ducklake_settings_minio.test` into the executable metadata-helper
manifest lane.
The upstream DuckDB `CREATE SECRET`/implicit `ATTACH 'ducklake:'` sqllogictest
is now explicitly classified as DuckDB secret-manager surface, not persisted
DuckLake table-format behavior. DataFusion connection credentials remain
provider/table-factory options such as `backend` and `object_store_config.*`.
The remaining type/view reference backlog is now either covered or classified:
JSON `ADD COLUMN` metadata/read behavior has a focused provider regression,
view/table replacement conflicts fail closed without committing metadata, and
the error-only `ALTER VIEW ... RENAME` conflict file is tracked as DuckDB
catalog SQL surface rather than persisted DuckLake read fidelity.

The first sorted-table compatibility tranches are implemented. `ducklake_sql(&ctx,
sql)` accepts `ALTER TABLE ... SET SORTED BY (...)` / `RESET SORTED BY`, validates
all unqualified column references inside DuckDB-style sort expressions, and
SQLite, DuckDB-file, Postgres, and Quack backends can write
`ducklake_sort_info` / `ducklake_sort_expression` metadata without advancing the
schema version. Repeated identical `SET SORTED BY` is a no-op. Those backend
commits now route the shared sorted-metadata decision through one storage-level
plan, keeping backend code limited to transaction/protocol SQL. The provider
routes append, inlined append, `flush_inlined_data`, and merge-adjacent
compaction writes through active sort metadata when `sort_on_insert` and scoped
table/global options require it. Covered runtime shapes now include default
direction/null ordering, insert-select appends, `sort_on_insert` true/false for
Parquet and inlined batches, sorted flush of disabled append-time inlining,
reset merge ordering, repeated sort metadata no-ops, drop/recreate isolation,
transaction commit/rollback, same-transaction schema changes, default-plus-rename
preservation, case-insensitive and quoted identifier binding, transaction-scoped
sorted merge compaction, sorted flush after schema/reset/rename/sequential
update/delete shapes, and expression keys such as concat, arithmetic, length,
and nested `power`/`substr`/cast expressions. Sort-key evaluation is field-id
aligned so compaction can sort old-schema source batches using current renamed
sort expressions while preserving the writer schema. Unsupported DuckDB macro
and Spatial/Hilbert sort expressions are classified as DuckDB SQL/function
surface rather than DuckLake format semantics and fail closed before append,
flush, or merge writes commit. Runtime data-write coverage is currently
SQLite-focused, with DuckDB-file direct metadata coverage and Postgres/Quack
live-gated metadata coverage. The manifest now tracks 46 focused-regression
references, 25 DuckDB catalog SQL surface non-goals, 1 DuckDB extension-function
surface non-goal, 1 DuckDB runtime-setting surface non-goal, and no remaining
sorted-table/settings backlog files.

The upstream settings reference backlog is now fully classified. DuckDB's
`disabled_filesystems` test is a DuckDB runtime filesystem policy and remains a
non-goal for the DataFusion provider, whose object-store access is configured
explicitly through DataFusion APIs. The upstream `settings/per_thread_output`
file is covered by the existing DataFusion-portable
`compaction/compaction_per_thread_output.test` adapter plus the storage
metadata option surface; the exact DuckDB writer file-count behavior has no
DataFusion equivalent and is not a DuckLake format invariant.

Append metadata commits now use a shared storage-level planner across SQLite,
DuckDB-file, Postgres, and Quack. The common path owns append input validation,
same-table/same-snapshot checks, latest-snapshot conflict detection,
`next_file_id` sequencing, row-id allocation including explicit-row-id files,
and aggregate record/row-id/file-size totals. Backend code remains responsible
only for applying that plan through its local transaction or Quack protocol
mechanics. Pure planner tests pin these invariants, and backend/provider feature
checks cover default, empty-feature, DuckDB-only, Postgres-only, and Quack-only
builds.

Mixed table-change commits now use the same shared-planning approach for the
metadata commit layer used by delete/update and related table changes. The common
planner owns nonempty change validation, same-table/same-snapshot checks across
appended files, delete files, and inlined file deletions, flushed inlined-row
validation, inlined append row-count and preserved-row-id validation,
inlined append row-id start planning, `next_row_id` advancement, aggregate
appended-row and allocated-row totals, inlined file-deletion row-count and
row-id validation, declared delete-file plus inlined file-deletion totals for
table stats, latest-snapshot conflict detection, sorted append/delete file-id
sequencing, appended-file row-id allocation, and the inlined-only append
`next_file_id` reservation rule. Backend-specific code still performs local
inlined-data type validation, observes actual catalog-row deletions for
inlined-data cleanup, and applies the resulting plan through SQLite,
DuckDB-file, Postgres, or Quack transaction/protocol mechanics.

Plain delete-file metadata commits now also route through a shared storage
planner across SQLite, DuckDB-file, Postgres, and Quack. The common planner owns
nonempty input validation, same-table/same-snapshot checks, latest-snapshot
conflict detection, `delete_file_id` sequencing against `next_file_id`, deleted
row totals, and new snapshot/file-id allocation. Backend code remains
responsible for overwrite handling and applying the planned metadata through the
local transaction or Quack protocol.

Metadata-only truncate commits now share planner logic across SQLite,
DuckDB-file, Postgres, and Quack. The common path validates the declared deleted
row count, performs latest-snapshot conflict checks, allocates the new snapshot
without advancing `next_file_id`, and verifies that backend-applied inlined-data
deletions do not exceed the declared truncate count. Backend adapters continue
to close active data/delete rows and reset table stats through their local
transaction/protocol mechanics.

The shared-planning extraction now covers the first metadata mutation tranche.
Scalar column type changes, complex column type-tree replacements, and
drop-column commits use a common metadata envelope for expected-snapshot
checking, snapshot/schema-version allocation, catalog/file-id preservation,
`changes_made`, and commit messages across SQLite, DuckDB-file, Postgres, and
Quack. Backend code now applies that envelope through local SQL/protocol
mechanics instead of re-deciding those metadata invariants.

Single-column metadata replacement commits now share the same planning model.
Column default changes, SET/DROP NOT NULL, and rename-column commits route
through storage-level planners for column-id validation, expected-snapshot
conflicts, snapshot/schema-version allocation, column-row validity replacement,
default payload replacement, existing-value validation decisions for SET NOT
NULL, no-op constraint errors, rename target validation, and rename conflict
reporting. SQLite, DuckDB-file, Postgres, and Quack still apply those plans
through their own transaction/protocol SQL, but the DuckLake compatibility
decisions are tested once in the pure planner suite.

Sorted-table metadata commits now use the same metadata-envelope family while
preserving DuckLake's no-schema-version-bump behavior for `SET SORTED BY` /
`RESET SORTED BY`. The shared planner owns expected-snapshot checks, new
snapshot allocation, unchanged schema-version/file-id preservation,
`next_catalog_id` allocation for inserted sort definitions, `changes_made`, and
commit-message propagation. Backend modules still close/insert
`ducklake_sort_info` and `ducklake_sort_expression` rows through their local SQL
or Quack protocol path.

Partitioning metadata commits now share a `PartitioningBatchPlan` across
SQLite, DuckDB-file, Postgres, and Quack. The shared planner owns empty-batch
validation, expected-snapshot conflicts, final repeated-table change squashing,
active partition-spec cardinality checks, DuckDB-compatible catalog-id
reservation for every requested change, inserted partition-id allocation for
changed final specs, snapshot/schema-version allocation, `next_file_id`
preservation, multi-table `changes_made`, and commit-message propagation.
Backends still validate requested partition columns and apply the resulting
partition metadata rows through their local SQL or Quack protocol path.

Schema/table/view catalog-object metadata commits now share planner logic across
SQLite, DuckDB-file, Postgres, and Quack. The shared catalog-object planners own
name validation, snapshot/schema-version allocation, catalog-id allocation for
create and same-snapshot CTAS, catalog/file-id preservation for drop and rename,
cascade emptiness checks, and `changes_made` / commit-message payloads for
schema/table/view create/drop/rename operations. Backend modules continue to own
object existence checks, table path derivation, stats and file side effects, and
their local SQL or Quack protocol application.

Merge-adjacent compaction metadata commits now share maintenance-planning logic
across SQLite, DuckDB-file, Postgres, and Quack. The common plan owns source-id
validation, expected-snapshot conflict checks, output file-id sequencing,
snapshot allocation, `next_file_id` advancement, source/output file-size delta
calculation, and snapshot-change payloads. `rewrite-data-files` metadata
commits now use the same maintenance-plan shape across SQLite, DuckDB-file,
Postgres, and Quack, preserving historical source rows by closing active
data/delete metadata while inserting rewritten output files in the new snapshot.
Backends still own active-source lookups, cleanup scheduling for merge-adjacent,
metadata row closure/deletion, table-stat SQL, and transaction/protocol
application.

Cleanup and snapshot-expiration selection now use shared storage-level planning.
`cleanup_old_files` paths across SQLite, DuckDB-file, Postgres, and Quack share
the same `cleanup_all`/`older_than` validation, scheduled-row cutoff filtering,
relative `data_path` resolution, and absolute-path preservation. Snapshot
expiration across the same backends shares version/timestamp candidate filtering
and latest-snapshot protection. Cleanup-queue row removal now shares sorted,
deduplicated `data_file_id` planning, and snapshot expiration metadata pruning
uses one shared prune plan for expired snapshot ids plus deleted table/data-file
and delete-file metadata ids. Backend modules still own row collection, physical
file deletion, backend SQL/protocol execution, and metadata-pruning side
effects.

Scheduled cleanup queue rows now honor the DuckLake path hierarchy. When
merge-adjacent compaction or snapshot expiration schedules data/delete files
for cleanup, SQLite, DuckDB-file, Postgres, and Quack compose table-relative
file paths with the table path and schema path, then store a path relative to
`ducklake_metadata.data_path` when possible. This fixes cleanup for
DuckDB-created catalogs whose files live under schema/table directories instead
of directly under the data path.

Materialized overwritten delete-file cleanup now uses the same hierarchy-aware
path resolution for DuckDB-file, Postgres, and Quack. This covers the
DuckLake-compatible flush/rewrite-adjacent shape where an obsolete delete-file
metadata row is removed and queued for physical cleanup, without scheduling
rewrite source data files that may still be needed by older snapshots.

Postgres+MinIO maintenance coverage now verifies physical scheduled cleanup
after merge-adjacent compaction. The live gate runs provider-level
`cleanup_old_files` through a DataFusion-registered S3-compatible object store,
checks the cleaned `data_file_id`s against the queued source files, drains the
Postgres cleanup queue, and verifies the old MinIO objects are removed.

The Postgres+MinIO live gate is the canonical maintenance/object-store
integration path. Local development should use the focused `scripts/test-*.sh`
wrappers or `scripts/run-oracle-shard.sh` shards rather than removed legacy
audit wrappers.
The Postgres+MinIO live-test runner now provides the real-service proof and
fails fast when Docker is unavailable:
`scripts/run-postgres-minio-tests.sh` performs a bounded `docker version`
preflight before starting Compose services and only tears services down after
startup begins. It also labels/times each live leg and prints Compose status
plus recent Postgres/MinIO logs when a failure happens after services start. CI
now invokes this same script for the Postgres/MinIO integration gate instead of
duplicating Compose startup and cargo test steps in the workflow.
The same script passed locally against Docker Compose Postgres/MinIO on
2026-07-02, covering the Postgres storage suite, Postgres provider suite,
SQLite table-factory S3-compatible suite, DuckDB/S3 read oracle, and
Postgres+MinIO provider maintenance suite. It can also run without Docker when
equivalent services are already available: set
`DUCKLAKE_USE_EXISTING_INTEGRATION_SERVICES=1`, provide the Postgres/S3
environment variables, and pre-create the target S3 bucket.

The SQLite table-factory MinIO lane now also covers provider-level orphan
cleanup over a real S3-compatible registered object store. The test preserves
the active table file and a scheduled-cleanup queue file while deleting only an
untracked Parquet object under the DuckLake data path.

The same MinIO lane now covers provider-level `rewrite_data_files_with_options`
over S3-compatible storage: after a positional delete file is written to MinIO,
DataFusion rewrites surviving rows into a replacement Parquet object on MinIO,
clears active delete metadata, and verifies final rows through the table
provider.

The MinIO table-factory maintenance lane now also covers partitioned
merge-adjacent compaction plus scheduled cleanup over S3-compatible storage.
DataFusion writes mixed partition batches through the registered object store,
compacts each partition group into replacement Parquet objects, verifies the
partition metadata and final rows, then deletes queued source objects with
provider-level `cleanup_old_files` while preserving the compacted outputs.

The same lane now covers merge-adjacent compaction with active positional delete
files over S3-compatible storage. DataFusion writes a source data file and
delete file to MinIO, expires older snapshots, compacts the delete-filtered
rows into a replacement Parquet object, removes delete-file metadata, and
deletes the queued source data/delete objects through provider-level
`cleanup_old_files`.

The MinIO table-factory lane now covers partial-file merge-adjacent compaction
over S3-compatible storage as well. With older snapshots retained, DataFusion
compacts source files into a partial Parquet output, cleans the queued source
objects, and verifies snapshot-pinned table-factory reads for the retained
versions still match the expected rows through the compacted partial object.

DuckDB read-back coverage now also includes DataFusion-written retained-snapshot
partial merge-adjacent compaction output for SQLite catalogs. The oracle appends
multiple snapshots through DataFusion, compacts without expiring history,
verifies the partial-file snapshot window metadata, and compares DuckDB and
DataFusion rows for latest plus every retained version in that compacted source
range.

DuckDB read-back coverage also includes cleanup after DataFusion-written
SQLite merge-adjacent compaction. The oracle verifies queued source files are
physically removed through provider-level `cleanup_old_files`, the compacted
output remains, and DuckDB can still read the cleaned catalog.

DuckDB read-back coverage now also includes snapshot-expiration cleanup after a
DataFusion-written truncate. DataFusion truncates a SQLite-backed table,
expires all pre-truncate snapshots, removes the queued obsolete files through
provider-level `cleanup_old_files`, and DuckDB reads the cleaned catalog's
latest empty table successfully.

## Current Limitations

### Commit Conflicts

Write backends use an abort-on-conflict policy. If the catalog snapshot moves
after a writer planned a commit, the backend returns `StorageError::Conflict`
with the operation name plus expected/found snapshot ids.

The DataFusion provider retries append, delete, update, and truncate conflicts
by re-planning against the latest snapshot and regenerating physical data/delete
file paths as needed. Append, delete, update, and flush-inlined-data share one
provider-side `ConflictPlan` for retryability, bounded attempts, backoff, and
exhausted-loop errors, staged-file cleanup hooks, and regenerated staged-path
decisions that execute inside each replayed attempt. Maintenance writes still
abort rather than automatically replaying the operation; merge-adjacent and
rewrite-data-files staged cleanup use a separate non-retrying maintenance
cleanup policy.

### Remote-Only Builds

The `remote` feature set is intended for Postgres and Quack client usage only.
CI runs `scripts/check-remote-native-deps.sh` to reject accidental `duckdb`,
`libduckdb-sys`, `rusqlite`, or `libsqlite3-sys` dependencies in that build
profile. Empty `ducklake-storage --no-default-features` and
`datafusion-ducklake-provider --no-default-features` builds also exclude backend-only
metadata helpers/imports so they check without backend-driver warnings; CI runs
those empty-feature builds through `cargo clippy --all-targets -- -D warnings`.

### DuckLake Encryption

DuckLake encryption is not implemented in `datafusion-ducklake-provider` yet. The current
behavior is intentionally fail-closed:

- Catalogs with `ducklake_metadata.encrypted = true` are rejected before scan
  planning.
- Data files with `ducklake_data_file.encryption_key` are rejected before scan
  execution.
- Delete files with `ducklake_delete_file.encryption_key` are rejected before scan
  execution.
- `DELETE`, `UPDATE`, and compaction refuse encrypted catalogs or data files
  before writing replacement metadata.

No key lookup, decryption, or plaintext fallback is attempted. Use only
unencrypted DuckLake catalogs with this release.

### DuckLake Variant

DataFusion scans, append, update, and merge-adjacent compaction paths reject
DuckLake tables containing `variant` columns before reading or writing Parquet
data files. Full variant support requires Parquet variant decoding/encoding and
DuckDB-equivalent value plus shredded-field statistics semantics; plain Arrow
`Binary` output is not a valid replacement.

### NOT NULL Constraints

DataFusion append and update writes enforce DuckLake
`ducklake_column.nulls_allowed = false` metadata before committing new data or
delete files, including nested struct fields, list elements, and map keys/values
for the supported Arrow nested array layouts. `ducklake_sql(&ctx, sql)` and the
typed provider helper support top-level and nested autocommit
`ALTER TABLE ... ALTER COLUMN ... SET/DROP NOT NULL` for SQLite, DuckDB-file,
Postgres, and Quack catalog backends. `SET NOT NULL` validates existing rows via
DuckLake table-column stats and fails closed when stats are missing or indicate
existing NULL values. DuckDB-style dotted child paths such as `s.a`,
`items.element`, and `attrs.value` are accepted through `ducklake_sql` and commit
the same close/reinsert `ducklake_column` metadata transition as top-level
columns. DuckDB transaction-local nested ALTER visibility and DuckDB-style
transaction-aborted state after constraint errors remain out of scope for now.

The upstream `update/update_not_null.test` manifest entry now has an executable
DuckDB read-back assertion for the committed-table top-level failure shape while
the transaction-local aborted-state portion remains tracked as a known blocker.

### DuckDB SQL Compatibility

`ducklake_sql(&ctx, sql)` accepts DuckDB-style explicit virtual-column wildcard
projections for virtual-visible DuckLake tables by expanding unqualified,
table-qualified, or alias-qualified `*` to the provider's physical columns
before planning. The expansion supports common virtual-column expressions such
as `snapshot_id + 1, *` and applies DuckDB-compatible `ILIKE` filtering, where
`%` and `_` are wildcards and backslash is a normal literal character rather
than an implicit escape. It supports single-column wildcard aliasing,
multi-column wildcard aliasing with DuckDB-compatible duplicate output names,
and `EXCLUDE`/`EXCEPT`/`REPLACE`/`RENAME` wildcard options to the
physical-column expansion. It also preserves duplicate output names for
wildcard rename forms such as `* RENAME (id AS name)`, lets wildcard aliases
override REPLACE/RENAME output names the way DuckDB does, and rejects duplicate
EXCLUDE/RENAME/REPLACE source targets plus EXCLUDE+RENAME source conflicts
instead of silently dropping a column. It also accepts narrow DuckDB-style
`DELETE ... USING` and `UPDATE ... FROM` subsets: one source relation, one
equality predicate between a target key and a source key, and, for updates,
assignments that do not reference source columns. The helper materializes
distinct source keys through DataFusion and lowers the statement to
provider-local `DELETE`/`UPDATE ... WHERE key IN (...)`.
Broader joined mutations and transaction-local statement visibility remain out
of scope for now.

### Catalog DDL

Catalog registration supports autocommit empty `CREATE TABLE` and `DROP TABLE`
through DataFusion's catalog API for the SQLite, DuckDB-file, Postgres, and
Quack catalog backends. `CREATE TABLE` writes DuckLake table, column, snapshot,
and snapshot-change metadata, and later `INSERT INTO` can append data normally.
`CREATE TABLE` and `CREATE VIEW` reject table/view name conflicts
case-insensitively. If a shared or malformed catalog already contains case-only
duplicate object names, exact spelling is honored and non-exact ambiguous
lookups fail closed; the same exact-first/ambiguous-fail behavior is covered in
the storage commit paths for SQLite, DuckDB-file, Postgres, and Quack. `DROP
TABLE` source lookup uses exact-match-first plus unique case-insensitive
fallback. `DROP TABLE` closes active table, column, data-file, delete-file, and
inlined-row metadata. All four catalog backends have direct storage-backend
commit tests for this metadata path; Postgres and Quack coverage is live-gated.

Catalog registration also supports autocommit `ALTER TABLE ... RENAME`, including
cross-schema targets, for SQLite, DuckDB-file, Postgres, and Quack metadata
commits. Cross-schema renames preserve the original resolved table data path when
the target schema path differs, so existing data and delete file paths continue
to resolve after the move. Rename source lookup uses exact-match-first plus
unique case-insensitive fallback. Rename target conflict checks are
case-insensitive to match DuckDB catalog semantics, while no-op and case-only
renames of the same table remain valid.

`ducklake_sql(&ctx, sql)` supports autocommit top-level
`ALTER TABLE ... ADD COLUMN` for DuckLake providers and treats
`ADD COLUMN IF NOT EXISTS` as an idempotent no-op when a case-insensitive
top-level column match already exists. DuckDB-style
`ALTER TABLE ... ADD COLUMN parent.child TYPE` is also accepted for adding a
primitive child to an existing struct column, including metadata/stat updates,
schema refresh, default backfill for existing files, and idempotent
`IF NOT EXISTS` checks against the child path. Generated columns, column
positioning, top-level nested type definitions, adding fields below non-struct
parents, and unsupported default expressions still fail closed. It also supports
autocommit top-level and dotted nested `ALTER COLUMN SET DEFAULT` and
`DROP DEFAULT` for SQLite, DuckDB-file, Postgres, and Quack catalog backends by
closing the active `ducklake_column` row and inserting a replacement row with
the same column id and updated future-default metadata. The SQLite-backed
`ducklake_sql`
transaction shim also preserves a single active column row when repeated
top-level `SET DEFAULT` statements, or mixed nullability/default/rename
operations, target the same column in one transaction. `ALTER COLUMN ... SET
DATA TYPE` supports top-level scalar widening promotions for SQLite,
DuckDB-file, Postgres, and Quack through a shared mutation planner backed by
the DuckLake type-promotion rules. DuckDB-style nested struct-field scalar
promotions are also supported through dotted column paths, and `SET TYPE` is
normalized to DataFusion's `SET DATA TYPE` parser spelling. Same-type changes
are no-ops, narrowing and incompatible changes fail closed, and explicit
`USING` casts remain out of scope. SQLite-backed `ducklake_sql` also supports
top-level complex `SET DATA TYPE` replacement for DuckDB-style
`STRUCT(...)`, `STRUCT(...)[]`, and `MAP(key, STRUCT(...))` shapes through a
shared column-tree planner: existing matched fields keep their column ids,
new fields allocate from `next_catalog_id` and read as NULL/defaulted for old
files, and omitted fields are closed in the same schema snapshot. SQLite,
DuckDB-file, Postgres, and Quack now execute that same complex tree commit path;
DuckDB-file has always-on metadata coverage, while Postgres and Quack coverage
is live-gated and compiles in env-skipped mode. Dotted ALTER paths now resolve
through DuckLake list `element` and map `key`/`value` child nodes, so complex
type replacement can also target list element structs and map value structs
without closing the containing list/map metadata rows. SQLite provider coverage
now includes struct, list-element struct, and map-value struct field removal,
field-order changes, and re-adding a previously removed field with a new
DuckLake column id while old files backfill the replacement field as NULL. The
scan planner now forces materialized field-id remapping when a physical file
contains ignored field ids, including ignored nested map/list/struct children,
instead of relying on a whole-column nested Arrow cast.
Top-level
`ALTER TABLE ... RENAME COLUMN` follows the same metadata-row replacement
pattern across SQLite, DuckDB-file, Postgres, and Quack,
preserving the column id and rejecting case-insensitive target-name conflicts.
DuckDB-style nested struct-field rename is supported for existing struct paths,
including the documented `ALTER TABLE tbl RENAME parent.child TO new_name`
spelling and the `RENAME COLUMN` variant; sibling conflict checks are scoped to
the renamed field's parent.
When active DuckLake sort metadata exists, the commit closes the old sort rows
and inserts replacement `ducklake_sort_info` / `ducklake_sort_expression` rows
with unqualified references to the renamed column rewritten to the new name,
matching the DuckDB reference behavior for top-level column renames. Nested sort
expression rewrites remain out of scope.

`ducklake_sql(&ctx, sql)` supports `ALTER TABLE ... SET PARTITIONED BY` and
`RESET PARTITIONED BY` for top-level columns and dotted nested struct-leaf
columns. The provider resolves the path to a DuckLake field id once, and the
SQLite, DuckDB-file, Postgres, and Quack catalog commits store the same
column-id based partition metadata. Local SQLite coverage verifies nested
`SET PARTITIONED BY (s.a)` metadata and subsequent partition-value writes.
The backend batch API also accepts repeated `SET/RESET PARTITIONED BY` changes
for the same table in one same-snapshot commit: the final table state wins,
changed-table reporting is de-duplicated, and catalog-id allocation matches the
DuckDB transaction metadata pattern.
SQLite `ducklake_sql` transactions now apply the same coalescing during shadow
catalog squash, so `SET`, `SET`, `RESET` shapes preserve the final per-table
state while still advancing catalog ids for every partition DDL statement.

`ducklake_sql(&ctx, sql)` supports top-level `ALTER TABLE ... DROP COLUMN` for
SQLite-, DuckDB-file-, Postgres-, and Quack-backed DuckLake providers by closing
the active `ducklake_column` row, including active child rows for a dropped
top-level nested column. All four catalog backends share the same DROP COLUMN
mutation planner for snapshot conflicts, missing-column errors, nested-column
path resolution, last-top-level-column rejection, and active
partition/sort-column rejection; only transaction mechanics and SQL/protocol
execution remain backend-specific. DuckDB-style nested struct-field
`DROP COLUMN parent.child` is supported, recursively closing the target field
and any active descendants while allowing a nested parent to lose its last field.
`DROP COLUMN IF EXISTS` is an idempotent no-op when the top-level or nested
column path is absent. Multi-column drop lists remain out of scope for this path.
The SQLite transaction shim also handles the upstream add-rename-drop shape for a
transaction-local added column.

Catalog registration supports autocommit `CREATE SCHEMA`, restricted
`DROP SCHEMA`, and `DROP SCHEMA ... CASCADE` for SQLite, DuckDB-file, Postgres,
and Quack catalog backends. `CREATE SCHEMA` writes a new `ducklake_schema` row,
advances the snapshot, and records `created_schema:<schema_name>`. Schema lookup
uses exact-match-first plus unique case-insensitive fallback for catalog DDL,
and `CREATE SCHEMA` rejects conflicts that differ only by case. If a shared or
malformed catalog already contains case-only duplicate schema names, exact schema
spelling is honored and non-exact ambiguous sync lookups return no binding; the
same exact-first/ambiguous-fail behavior is covered in the storage commit paths
for SQLite, DuckDB-file, Postgres, and Quack. Cascaded drops close the active
schema row plus active table, view, column, data-file, delete-file, and
inlined-row metadata in one snapshot, with snapshot changes ordered as
`dropped_schema`, `dropped_table`, then `dropped_view`. Postgres and Quack
coverage is live-gated by their normal integration-test environment variables,
and all four catalog backends have both provider-level and direct
storage-backend commit tests.

Catalog registration also supports autocommit `CREATE VIEW` and `DROP VIEW`
through the same DataFusion schema-provider hook for SQLite, DuckDB-file,
Postgres, and Quack catalog backends. `CREATE VIEW` writes the active
`ducklake_view` row, advances the snapshot, records
`created_view:<qualified_view_name>`, stores catalog-qualified DuckLake table
references with DuckDB's `{DUCKLAKE_CATALOG}` placeholder, and stores no-alias
views with DuckDB's empty `column_aliases` string and explicit aliases with
DuckDB's quoted-list `column_aliases` string. `DROP VIEW` closes the active
`ducklake_view` row, advances the snapshot, records `dropped_view:<view_id>`,
and removes the view from `SHOW TABLES`; SQLite has the full catalog-provider
regression, DuckDB-file has catalog-provider plus DuckDB read-back oracle
coverage, and Postgres plus Quack have env-gated catalog-provider/backend
regressions. All four catalog backends have direct storage-backend
`CREATE VIEW`/`DROP VIEW` commit tests; DuckDB-file coverage is behind the
`duckdb` feature, and Postgres plus Quack are live-gated. The view-drop
regressions now exercise DataFusion SQL `DROP VIEW`, not only direct provider
deregistration. `DROP VIEW` source lookup uses exact-match-first plus unique
case-insensitive fallback, and visible DuckLake view metadata can be dropped even
when the stored view SQL is dangling after a referenced table was renamed or
dropped. Generic DataFusion table deregistration now fails closed for visible
DuckLake views, so `CREATE OR REPLACE TABLE` cannot silently replace a view by
dropping its metadata; explicit DuckLake view drops should use
`ducklake_sql(&ctx, "DROP VIEW ...")`.

Catalog registration also supports autocommit `CREATE TABLE AS` for non-empty
DataFusion memory-table inputs when the DuckLake data path is either local or a
DataFusion-registered object store. The provider stages field-id-bearing Parquet
files and calls the same-snapshot
`CatalogBackend::commit_create_table_with_files` API, which is implemented for
SQLite, DuckDB-file, Postgres, and Quack catalog backends. SQLite has always-on
end-to-end DataFusion catalog-provider CTAS regressions for local paths and a
registered object store; DuckDB-file has provider-level empty create/drop table,
create-view, drop-view, and CTAS oracle coverage plus backend metadata coverage;
Postgres and Quack have live-gated provider regressions.

This is intentionally narrower than full DuckLake transactional DDL. CTAS for
remote object stores requires catalog registration through the helper APIs so
the provider can access the session runtime's object-store registry. Broader
cross-backend runtime/oracle coverage and DuckDB-style transaction-local
create/drop visibility and cleanup are still open.

Catalog-provider reads now also cover persisted DuckLake table and column names
that require SQL identifier quoting, including names containing both single and
double quotes. The SQLite regression resolves the quoted table through
`register_ducklake_catalog` and projects the quoted logical column through the
normal field-id remap path.

DuckLake format-version compatibility is now empirically pinned against the
current DuckDB extension. New SQLite-backed and DuckDB-file oracle tests create
catalogs through DuckDB, read `ducklake_metadata.version` through the storage
backends, and assert that DuckDB's value matches
`ducklake_catalog::SUPPORTED_VERSION`. A grouped storage regression also
verifies public read helpers fail closed with `CatalogError::UnsupportedVersion`
for a future `ducklake_metadata.version = '2.0'` catalog before reading deeper
metadata tables, and a provider regression verifies direct `DuckLakeTable` plus
`DuckLakeTableFactory`, catalog registration, and table-function scan entry
points surface the same unsupported-version failure.

The MinIO/S3-compatible table-factory maintenance lane now covers partitioned
`rewrite_data_files_with_options` through the registered object-store path. The
new regression writes partitioned batches to MinIO, deletes rows from one
partition, rewrites the affected source files into one Hive-partitioned
replacement object, verifies partition/delete metadata and final rows, and
keeps source objects available for retained historical snapshots.

The same lane now covers rewriting a retained-history partial file stored in
MinIO. The regression creates a partial object through merge-adjacent
compaction, deletes one latest row, rewrites the surviving latest rows into a
new object, verifies no cleanup is scheduled for the still-retained source, and
checks snapshot-pinned reads around the delete.

MinIO rewrite-data-files coverage now also includes the fully-deleted
no-replacement edge. The regression deletes every row from an active object,
rewrites the source without creating a replacement Parquet file, verifies active
data/delete metadata is removed, and keeps historical source objects available
for version-pinned reads.

MinIO merge-adjacent compaction now also has coverage for active inlined
file-deletion metadata. The regression writes metadata-only
`ducklake_inlined_delete_<table_id>` rows, expires old snapshots, compacts the
delete-filtered rows into a replacement object, verifies the inlined-delete
table is drained, and then removes queued source objects through registered
object-store cleanup.

MinIO snapshot expiration now has registered-object-store cleanup coverage. The
regression writes a positional delete file, truncates the table, expires the
pre-truncate snapshots, verifies the obsolete data/delete objects are queued,
and removes them through provider-level `cleanup_old_files`.

The same MinIO expiration coverage now includes dropped tables. The regression
writes a positional delete file, drops the DuckLake table through the catalog
provider, expires the pre-drop snapshots, and removes the obsolete data/delete
objects through the registered object store.

Postgres+MinIO coverage now includes the same snapshot-expiration cleanup
shapes in the env-gated live filter: metadata truncate and catalog-provider
drop table both schedule obsolete data/delete objects and clean them through
the registered S3-compatible store.

Postgres+MinIO coverage now includes provider-level orphan cleanup over the
registered S3-compatible store. The env-gated live test deletes only an
untracked Parquet object while preserving active table objects and queued
scheduled-cleanup objects.

Postgres+MinIO coverage now also includes `rewrite_data_files_with_options`
over the registered S3-compatible store. The env-gated tests rewrite a
delete-bearing object into a replacement Parquet object and rewrite a fully
deleted object with no replacement output while retaining historical source
objects.

Postgres+MinIO coverage now also includes retained-history partial
merge-adjacent compaction. The env-gated test writes multiple snapshots,
compacts active source objects into a partial Parquet file, removes the queued
source objects, and verifies version-pinned reads after cleanup.

Postgres+MinIO coverage now also includes a partitioned registered-store
maintenance lifecycle. The env-gated test creates a partitioned table through
the catalog provider, writes partitioned objects to MinIO, applies a positional
delete, rewrites the affected partition file, expires the rewritten history,
cleans queued objects, runs partition-preserving merge-adjacent compaction, and
cleans the compacted source objects while preserving final rows.

DuckDB read-back coverage now includes physical cleanup after retained-snapshot
partial merge-adjacent compaction. The oracle removes the compacted source
files through provider-level cleanup and verifies DuckDB still reads latest plus
each retained version through the partial output file.

DuckDB read-back coverage now includes DataFusion-written partial
rewrite-data-files output. The oracle creates a retained-history partial file,
rewrites it after a latest-row delete, compares DuckDB and DataFusion rows for
latest plus every retained version, and checks the active delete/data-file
metadata plus data-file snapshot windows.

DuckDB read-back coverage now also includes snapshot expiration and physical
cleanup after partial rewrite-data-files output. The oracle first cleans the
original compaction sources, then expires the retained snapshots after rewrite,
removes the old partial source and delete file, and confirms DuckDB reads the
cleaned latest table with matching active metadata.

DuckDB read-back coverage now also includes the fully-deleted
rewrite-data-files no-replacement path. The oracle appends a DataFusion Parquet
file to a DuckDB-created SQLite catalog, deletes every row in that appended
file, rewrites it without producing a replacement object, and checks DuckDB
read-back plus active data/delete metadata and data-file snapshot windows.

DuckDB read-back coverage now also includes snapshot expiration and physical
cleanup after that fully-deleted no-replacement rewrite. The oracle expires the
retained snapshots, verifies the obsolete source data/delete files are queued
and removed by provider-level cleanup, and confirms DuckDB still reads the
cleaned latest table.

DuckDB read-back coverage now also includes merge-adjacent compaction with
active positional delete files followed by physical cleanup. The oracle writes
a positional delete file, compacts the delete-filtered source files, removes
queued source data/delete files through provider-level cleanup, and verifies
DuckDB reads latest plus retained snapshots through the compacted output.

DuckDB read-back coverage now also includes merge-adjacent compaction with
active inlined file-deletion metadata followed by physical cleanup. The oracle
verifies the inlined-delete table is drained, queued source files are removed,
and DuckDB reads latest plus retained snapshots through the compacted output.

DuckDB read-back coverage now also includes drop-table snapshot expiration and
cleanup after a prior DataFusion delete-file snapshot. The oracle verifies
provider-level cleanup removes queued data/delete files and that DuckDB sees no
visible table or obsolete table/data/delete/cleanup metadata rows afterward.

DuckDB read-back coverage now also includes a partitioned
rewrite/expiration/merge cleanup lifecycle. The oracle starts from a
DuckDB-created partitioned SQLite catalog, updates rows across partitions,
rewrites delete-bearing sources, expires and physically cleans obsolete
data/delete files, compacts the remaining partition groups, cleans compacted
sources, and verifies DuckDB reads the cleaned latest table and active
partition metadata.

DuckDB-file backends now have registered-object-store maintenance lifecycle
coverage. The focused regression moves DuckDB-created catalog data into a
DataFusion `memory://` store, removes the local files, then verifies provider
read/write, delete-file creation, rewrite-data-files, snapshot-expiration
cleanup, orphan cleanup that preserves scheduled objects, merge-adjacent
compaction, and scheduled cleanup through `DuckDbCatalog`.

DuckDB-file registered-object-store maintenance coverage now includes
partitioned tables. The focused regression moves a DuckDB-created partitioned
table into a DataFusion `memory://` store, then verifies partitioned append,
positional delete, rewrite-data-files, snapshot-expiration cleanup,
partition-preserving merge-adjacent compaction, and registered-store scheduled
cleanup.

Quack now has real DuckDB-server registered-object-store maintenance lifecycle
coverage. The live-gated provider regression uses a Quack-backed catalog with a
DataFusion `memory://` data path and verifies catalog-provider writes,
positional deletes, rewrite-data-files, registered-store orphan cleanup,
snapshot-expiration cleanup, merge-adjacent compaction, and registered-store
scheduled cleanup through `QuackCatalog`.

Quack registered-object-store maintenance coverage now also includes
partitioned tables. The live-gated provider regression creates a partitioned
table over a DataFusion `memory://` data path, writes partitioned objects,
applies a positional delete, rewrites the affected partition source, expires
and cleans rewritten history, runs partition-preserving merge-adjacent
compaction, cleans compacted source objects, and verifies final rows plus
active partition values through the Quack client against a real DuckDB server.

Merge-adjacent compaction now matches the DuckDB reference planner for
schema-version grouping: candidate files are grouped by the schema version at
their `begin_snapshot`, including partial files whose `partial_max` extends
past a later schema-version row. Active-sort lookup also treats missing
`ducklake_sort_info` / `ducklake_sort_expression` tables as no active sort, so
maintenance remains compatible with older or minimal DuckLake catalogs while
explicit `SET SORTED BY` commits still require those metadata tables.

Maintenance metadata options now handle DuckDB-style duration strings for
calendar cleanup and expiration defaults. `delete_older_than` and
`expire_older_than` accept separated and compact units such as `1 month`, `1y`,
`7d`, `24h`, and `5m`, including fractional seconds, and subtract month/year
components with calendar-aware end-of-month clamping. Negative durations still
fail closed. Scheduled cleanup and orphan cleanup both honor catalog-level
`delete_older_than`, falling back to DuckDB's default `2 days` age guard when
no explicit cutoff or catalog option is set. SQLite provider coverage proves
`1 month` controls scheduled cleanup and snapshot expiration, and that
`delete_older_than` controls orphan cleanup.

Explicit table maintenance now respects scoped `auto_compact` for both
merge-adjacent compaction and rewrite-data-files, matching the DuckDB C++
binder. Per-table helper calls and catalog-style explicit table selection no-op
when the table/schema/global option resolves false, then resume when a table
override resolves true. The orphan-cleanup reference audit also confirmed that
only `.parquet` files under the data path are candidates for orphan deletion,
so metadata files and other sidecar files remain outside the cleanup surface.

Provider-native rewrite-data-files now validates scoped
`rewrite_delete_threshold` metadata values instead of silently ignoring bad
catalog rows. Global/schema/table thresholds drive the default rewrite
threshold, table scope takes precedence, invalid or out-of-range values fail
closed, and explicit API `delete_threshold` values still override the metadata
default for normal calls.

Maintenance SQL table functions now expose the DuckDB-compatible result shape.
`ducklake_merge_adjacent_files` and `ducklake_rewrite_data_files` return
`schema_name`, `table_name`, `files_processed`, and `files_created`, with one
row per maintenance operation and `files_created = 0` for no-replacement
rewrite/empty compaction operations. `ducklake_sql` can now run outer
projections and aggregates over those table functions by materializing the
maintenance result into a temporary DataFusion table before planning the outer
query.

The upstream write-maintenance compatibility inventory now tracks 160
executable assertions. New paired DuckDB/DataFusion oracles cover the
maintenance table-function result shape for
`compaction/merge_adjacent_max_files.test` and the upstream no-replacement
rewrite result from
`compaction/rewrite_deletes_full_file_delete_after_flush.test`.

Quack current-format `UnboundTypeInfo.expr` decoding now handles nested DuckDB
`TypeExpression` payloads and common generated `ParsedExpression` classes,
including LIST, ARRAY, STRUCT, UNION, MAP, INTERVAL, qualified type names,
struct/union field aliases, constant modifiers, function, cast,
column-reference, comparison, conjunction, operator, case, between, collate,
default, parameter, positional-reference, and lambda-reference nodes. Complex
classes not needed for current DuckLake metadata, such as star/subquery/window
payloads and function order modifiers, still fail closed with explicit
unsupported errors.

DuckLake commit retries now honor a session-scoped `ducklake.max_retry_count`
DataFusion config option, defaulting to DuckDB's `10` retries. The
`ducklake_sql` compatibility shim accepts DuckDB's
`SET/RESET ducklake_max_retry_count` spelling, including `SET SESSION`, and
the provider maps the value to DuckDB-style retry semantics of `N` retries plus
the first commit attempt. DuckDB's `current_setting()` SQL surface remains a
DuckDB runtime feature rather than a DataFusion provider goal.
