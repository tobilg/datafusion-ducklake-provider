#![cfg(feature = "postgres")]

use std::collections::HashMap;
#[cfg(feature = "object-store-s3")]
use std::env;
use std::fs::{self, File};
use std::process::Command;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use std::time::{SystemTime, UNIX_EPOCH};

use datafusion_ducklake_provider::datafusion::arrow::array::{
    Array, Int32Array, StringArray, StringViewArray, UInt64Array,
};
use datafusion_ducklake_provider::datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion_ducklake_provider::datafusion::arrow::record_batch::RecordBatch;
use datafusion_ducklake_provider::datafusion::catalog::TableProviderFactory;
use datafusion_ducklake_provider::datafusion::common::{DFSchema, TableReference};
#[cfg(feature = "object-store-s3")]
use datafusion_ducklake_provider::datafusion::execution::object_store::ObjectStoreUrl;
use datafusion_ducklake_provider::datafusion::logical_expr::CreateExternalTable;
#[cfg(feature = "object-store-s3")]
use datafusion_ducklake_provider::datafusion::object_store::{
    Error as ObjectStoreError, ObjectStore, ObjectStoreExt, PutPayload, parse_url_opts,
    path::Path as ObjectStorePath,
};
use datafusion_ducklake_provider::datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_ducklake_provider::{
    DuckLakeCatalog, DuckLakeTable, DuckLakeTableFactory, ducklake_sql,
    flush_inlined_data_for_catalog, register_ducklake_catalog,
};
#[cfg(feature = "object-store-s3")]
use datafusion_ducklake_provider::{
    RewriteDataFilesOptions, cleanup_old_files, cleanup_orphan_files, merge_adjacent_files,
    rewrite_data_files_with_options,
};
use ducklake_catalog::{DataFileId, DeleteFormat, SchemaId, SnapshotId, SnapshotSelector, TableId};
use ducklake_storage::postgres::PostgresCatalog;
use ducklake_storage::{CatalogBackend, catalog_settings};
#[cfg(feature = "object-store-s3")]
use ducklake_storage::{CleanupOldFilesOptions, ExpireSnapshotsOptions, plan_table_scan};
#[cfg(feature = "object-store-s3")]
use futures_util::StreamExt;
use parquet::arrow::ArrowWriter;
use tempfile::TempDir;
use tokio_postgres::{Client, NoTls};

const PARQUET_FIELD_ID_META_KEY: &str = "PARQUET:field_id";
const POSTGRES_DSN_ENV: &str = "DUCKLAKE_POSTGRES_TEST_DSN";
const SNAPSHOT_ONE_TIME_MICROS: i64 = 1_767_225_600_000_000;
const SNAPSHOT_TWO_TIME_MICROS: i64 = 1_767_312_000_000_000;
static UNIQUE_SCHEMA_COUNTER: AtomicU64 = AtomicU64::new(0);
#[cfg(feature = "object-store-s3")]
static UNIQUE_OBJECT_STORE_PREFIX_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Returns true when the DuckDB/Postgres oracle must be present, i.e. a missing
/// DSN or a failing Postgres/duckdb has to fail the test instead of skipping it.
/// CI sets `DUCKLAKE_REQUIRE_ORACLE=1` so oracle regressions cannot pass silently.
fn oracle_required() -> bool {
    std::env::var_os("DUCKLAKE_REQUIRE_ORACLE").is_some_and(|value| {
        let value = value.to_string_lossy();
        let value = value.trim();
        !value.is_empty() && value != "0" && !value.eq_ignore_ascii_case("false")
    })
}

/// Central policy for a missing or failing DuckDB/Postgres oracle.
///
/// Returns `None` so fixtures can `?`-propagate a skip, but first enforces the
/// requirement policy: when the oracle is required this panics loudly instead of
/// letting a run pass without validating anything (e.g. an unreachable Postgres
/// or a failed extension load); otherwise it prints a prominent banner so a
/// skipped run is never mistaken for a pass.
/// DuckLake format version DuckDB uses for catalogs it creates as oracle fixtures.
///
/// Defaults to DuckLake 1.1, which DuckDB 2.0 also creates by default. Set
/// `DUCKLAKE_ORACLE_FORMAT_VERSION=1.0` to run the oracles against 1.0
/// catalogs instead.
fn duckdb_oracle_format_version() -> String {
    std::env::var("DUCKLAKE_ORACLE_FORMAT_VERSION").unwrap_or_else(|_| "1.1".to_string())
}

/// Base DuckDB CLI command for oracle SQL: CSV output without headers, no init
/// file, and the configured default DuckLake format version for new catalogs.
fn duckdb_oracle_command() -> Command {
    let mut command = Command::new("duckdb");
    command.args(["-no-init", "-batch", "-csv", "-noheader", "-cmd"]);
    command.arg(format!(
        "SET ducklake_default_version = '{}'",
        duckdb_oracle_format_version()
    ));
    command
}

fn skip_or_require_oracle<T>(reason: &str) -> Option<T> {
    if oracle_required() {
        panic!(
            "DuckLake oracle required (DUCKLAKE_REQUIRE_ORACLE is set) but unavailable: {reason}"
        );
    }
    eprintln!(
        "\n################## DuckLake oracle SKIPPED ##################\n\
         {reason}\n\
         Set DUCKLAKE_REQUIRE_ORACLE=1 to turn this skip into a failure.\n\
         ############################################################\n"
    );
    None
}

#[tokio::test]
async fn duckdb_produced_postgres_catalog_matches_datafusion() {
    let Some(fixture) = DuckDbPostgresFixture::try_new().await else {
        eprintln!(
            "skipping DuckDB/Postgres oracle test: {POSTGRES_DSN_ENV}, duckdb CLI, or required DuckDB extensions are unavailable"
        );
        return;
    };

    let duckdb_rows = fixture.duckdb_query_rows("SELECT id, name FROM lake.pg_numbers ORDER BY id");
    let backend = Arc::new(PostgresCatalog::with_metadata_schema(
        fixture.dsn(),
        fixture.metadata_schema(),
    ));
    let table = DuckLakeTable::try_new(backend, "main", "pg_numbers", None)
        .await
        .unwrap();
    let datafusion_rows = query_rows(Arc::new(table)).await;

    assert_eq!(datafusion_rows, duckdb_rows);
    fixture.cleanup().await;
}

#[tokio::test]
async fn duckdb_produced_postgres_catalog_factory_matches_datafusion() {
    let Some(fixture) = DuckDbPostgresFixture::try_new().await else {
        eprintln!(
            "skipping DuckDB/Postgres factory oracle test: {POSTGRES_DSN_ENV}, duckdb CLI, or required DuckDB extensions are unavailable"
        );
        return;
    };

    let duckdb_rows = fixture.duckdb_query_rows("SELECT id, name FROM lake.pg_numbers ORDER BY id");
    let ctx = SessionContext::new();
    let cmd = CreateExternalTable::builder(
        TableReference::bare("pg_numbers_from_factory"),
        fixture.dsn().to_string(),
        "ducklake",
        Arc::new(DFSchema::empty()),
    )
    .with_options(HashMap::from([
        ("backend".to_string(), "postgres".to_string()),
        (
            "metadata_schema".to_string(),
            fixture.metadata_schema().to_string(),
        ),
        ("schema".to_string(), "main".to_string()),
        ("table".to_string(), "pg_numbers".to_string()),
    ]))
    .build();
    let factory = DuckLakeTableFactory;
    let table = factory.create(&ctx.state(), &cmd).await.unwrap();
    ctx.register_table("pg_numbers_from_factory", table)
        .unwrap();
    let datafusion_rows = query_registered_rows(&ctx, "pg_numbers_from_factory").await;

    assert_eq!(datafusion_rows, duckdb_rows);
    fixture.cleanup().await;
}

#[tokio::test]
async fn duckdb_produced_postgres_settings_helper_matches_duckdb() {
    let Some(fixture) = DuckDbPostgresFixture::try_new().await else {
        eprintln!(
            "skipping DuckDB/Postgres settings oracle test: {POSTGRES_DSN_ENV}, duckdb CLI, or required DuckDB extensions are unavailable"
        );
        return;
    };

    let duckdb_rows = fixture.duckdb_query_string_rows(
        "SELECT catalog_type, extension_version IS NOT NULL, data_path IS NOT NULL \
         FROM ducklake_settings('lake')",
    );
    let backend = PostgresCatalog::with_metadata_schema(fixture.dsn(), fixture.metadata_schema());
    let settings = catalog_settings(&backend).await.unwrap();
    let datafusion_rows = vec![vec![
        settings.catalog_type,
        "true".to_string(),
        (!settings.data_path.is_empty()).to_string(),
    ]];

    assert_eq!(datafusion_rows, duckdb_rows);
    fixture.cleanup().await;
}

#[tokio::test]
async fn duckdb_produced_postgres_delete_catalog_matches_datafusion() {
    let Some(fixture) = DuckDbPostgresFixture::try_new_with_delete().await else {
        eprintln!(
            "skipping DuckDB/Postgres delete oracle test: {POSTGRES_DSN_ENV}, duckdb CLI, or required DuckDB extensions are unavailable"
        );
        return;
    };

    let duckdb_rows = fixture.duckdb_query_rows("SELECT id, name FROM lake.pg_numbers ORDER BY id");
    let backend = Arc::new(PostgresCatalog::with_metadata_schema(
        fixture.dsn(),
        fixture.metadata_schema(),
    ));
    let snapshots = backend.snapshots().await.unwrap();
    let snapshot = snapshots
        .iter()
        .max_by_key(|snapshot| snapshot.snapshot_id)
        .unwrap();
    let schemas = backend.schemas_at(snapshot.snapshot_id).await.unwrap();
    let schema = schemas
        .iter()
        .find(|schema| schema.schema_name == "main")
        .unwrap();
    let tables = backend
        .tables_at(schema.schema_id, snapshot.snapshot_id)
        .await
        .unwrap();
    let table_entry = tables
        .iter()
        .find(|table| table.table_name == "pg_numbers")
        .unwrap();
    let delete_files = backend
        .delete_files_at(table_entry.table_id, snapshot.snapshot_id)
        .await
        .unwrap();
    assert!(
        !delete_files.is_empty(),
        "DuckDB-produced Postgres delete fixture should contain delete-file metadata"
    );

    let table = DuckLakeTable::try_new(backend, "main", "pg_numbers", None)
        .await
        .unwrap();
    let datafusion_rows = query_rows(Arc::new(table)).await;

    assert_eq!(datafusion_rows, duckdb_rows);
    fixture.cleanup().await;
}

#[tokio::test]
async fn duckdb_produced_postgres_update_catalog_matches_datafusion() {
    let Some(fixture) = DuckDbPostgresFixture::try_new_with_update().await else {
        eprintln!(
            "skipping DuckDB/Postgres update oracle test: {POSTGRES_DSN_ENV}, duckdb CLI, or required DuckDB extensions are unavailable"
        );
        return;
    };

    let duckdb_rows = fixture.duckdb_query_rows("SELECT id, name FROM lake.pg_numbers ORDER BY id");
    let backend = Arc::new(PostgresCatalog::with_metadata_schema(
        fixture.dsn(),
        fixture.metadata_schema(),
    ));
    let snapshots = backend.snapshots().await.unwrap();
    let snapshot = snapshots
        .iter()
        .max_by_key(|snapshot| snapshot.snapshot_id)
        .unwrap();
    let previous_snapshot = snapshots
        .iter()
        .filter(|candidate| candidate.snapshot_id < snapshot.snapshot_id)
        .max_by_key(|candidate| candidate.snapshot_id)
        .expect("DuckDB-produced update fixture should have a pre-update snapshot")
        .snapshot_id;
    let duckdb_previous_rows = fixture.duckdb_query_rows(&format!(
        "SELECT id, name FROM lake.pg_numbers AT (VERSION => {}) ORDER BY id",
        previous_snapshot.0
    ));
    assert_ne!(
        duckdb_previous_rows, duckdb_rows,
        "pre-update snapshot should differ from latest rows"
    );
    let schemas = backend.schemas_at(snapshot.snapshot_id).await.unwrap();
    let schema = schemas
        .iter()
        .find(|schema| schema.schema_name == "main")
        .unwrap();
    let tables = backend
        .tables_at(schema.schema_id, snapshot.snapshot_id)
        .await
        .unwrap();
    let table_entry = tables
        .iter()
        .find(|table| table.table_name == "pg_numbers")
        .unwrap();
    let data_files = backend
        .data_files_at(table_entry.table_id, snapshot.snapshot_id)
        .await
        .unwrap();
    assert!(
        data_files
            .iter()
            .any(|file| file.validity.begin == snapshot.snapshot_id),
        "DuckDB-produced Postgres update fixture should contain a replacement data file"
    );
    let delete_files = backend
        .delete_files_at(table_entry.table_id, snapshot.snapshot_id)
        .await
        .unwrap();
    assert!(
        !delete_files.is_empty(),
        "DuckDB-produced Postgres update fixture should contain delete-file metadata"
    );

    let previous_table = DuckLakeTable::try_new(
        Arc::clone(&backend),
        "main",
        "pg_numbers",
        Some(SnapshotSelector::Version(previous_snapshot)),
    )
    .await
    .unwrap();
    let datafusion_previous_rows = query_rows(Arc::new(previous_table)).await;
    assert_eq!(datafusion_previous_rows, duckdb_previous_rows);

    let table = DuckLakeTable::try_new(backend, "main", "pg_numbers", None)
        .await
        .unwrap();
    let datafusion_rows = query_rows(Arc::new(table)).await;

    assert_eq!(datafusion_rows, duckdb_rows);
    fixture.cleanup().await;
}

#[tokio::test]
async fn duckdb_produced_postgres_inlined_catalog_matches_datafusion() {
    let Some(fixture) = DuckDbPostgresFixture::try_new_inlined().await else {
        eprintln!(
            "skipping DuckDB/Postgres inlined oracle test: {POSTGRES_DSN_ENV}, duckdb CLI, or required DuckDB extensions are unavailable"
        );
        return;
    };

    let duckdb_rows =
        fixture.duckdb_query_rows("SELECT id, name FROM lake.pg_inlined_numbers ORDER BY id");
    let backend = Arc::new(PostgresCatalog::with_metadata_schema(
        fixture.dsn(),
        fixture.metadata_schema(),
    ));
    let latest_snapshot = backend.snapshots().await.unwrap().last().unwrap().clone();
    let schemas = backend
        .schemas_at(latest_snapshot.snapshot_id)
        .await
        .unwrap();
    let schema = schemas
        .iter()
        .find(|schema| schema.schema_name == "main")
        .unwrap();
    let tables = backend
        .tables_at(schema.schema_id, latest_snapshot.snapshot_id)
        .await
        .unwrap();
    let table_entry = tables
        .iter()
        .find(|table| table.table_name == "pg_inlined_numbers")
        .unwrap();
    let inlined_tables = backend
        .inlined_tables(table_entry.table_id, latest_snapshot.schema_version)
        .await
        .unwrap();
    assert!(
        !inlined_tables.is_empty(),
        "DuckDB-produced Postgres inlined fixture should contain inlined-data metadata"
    );

    let table = DuckLakeTable::try_new(backend, "main", "pg_inlined_numbers", None)
        .await
        .unwrap();
    let datafusion_rows = query_rows(Arc::new(table)).await;

    assert_eq!(datafusion_rows, duckdb_rows);
    fixture.cleanup().await;
}

#[tokio::test]
async fn duckdb_reads_postgres_flushed_inlined_file_deletions_after_datafusion() {
    let Some(fixture) = DuckDbPostgresFixture::try_new().await else {
        eprintln!(
            "skipping DuckDB/Postgres flushed inlined-delete oracle test: {POSTGRES_DSN_ENV}, duckdb CLI, or required DuckDB extensions are unavailable"
        );
        return;
    };

    set_postgres_data_inlining_row_limit(fixture.dsn(), fixture.metadata_schema(), 10).await;

    let backend = Arc::new(PostgresCatalog::with_metadata_schema(
        fixture.dsn(),
        fixture.metadata_schema(),
    ));
    let pre_delete_snapshot = backend
        .snapshots()
        .await
        .unwrap()
        .last()
        .unwrap()
        .snapshot_id;
    let schemas = backend.schemas_at(pre_delete_snapshot).await.unwrap();
    let schema = schemas
        .iter()
        .find(|schema| schema.schema_name == "main")
        .unwrap();
    let tables = backend
        .tables_at(schema.schema_id, pre_delete_snapshot)
        .await
        .unwrap();
    let table_entry = tables
        .iter()
        .find(|table| table.table_name == "pg_numbers")
        .unwrap();
    let data_files = backend
        .data_files_at(table_entry.table_id, pre_delete_snapshot)
        .await
        .unwrap();
    assert_eq!(
        data_files.len(),
        1,
        "DuckDB-produced insert fixture should have one active data file"
    );
    let data_file_id = data_files[0].data_file_id;

    let pre_delete_duckdb = fixture.duckdb_query_rows(&format!(
        "SELECT id, name FROM lake.pg_numbers AT (VERSION => {}) ORDER BY id",
        pre_delete_snapshot.0
    ));
    assert_eq!(
        pre_delete_duckdb,
        vec![
            (1, "alpha".to_string()),
            (2, "beta".to_string()),
            (3, "gamma".to_string())
        ]
    );

    let ctx = SessionContext::new();
    let table = DuckLakeTable::try_new(
        Arc::clone(&backend),
        "main",
        "pg_numbers",
        Some(SnapshotSelector::Latest),
    )
    .await
    .unwrap();
    ctx.register_table("pg_numbers", Arc::new(table)).unwrap();
    assert_eq!(
        query_registered_rows(&ctx, "pg_numbers").await,
        pre_delete_duckdb
    );

    let deleted = ctx
        .sql("DELETE FROM pg_numbers WHERE id = 2")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_dml_count(&deleted, 1);
    let delete_snapshot = backend
        .snapshots()
        .await
        .unwrap()
        .last()
        .unwrap()
        .snapshot_id;
    assert_eq!(delete_snapshot.0, pre_delete_snapshot.0 + 1);
    let expected_after_delete = vec![(1, "alpha".to_string()), (3, "gamma".to_string())];
    assert_eq!(
        query_registered_rows(&ctx, "pg_numbers").await,
        expected_after_delete
    );
    assert_eq!(
        fixture.duckdb_query_rows("SELECT id, name FROM lake.pg_numbers ORDER BY id"),
        expected_after_delete
    );
    let inlined_deletions = backend
        .inlined_file_deletions_at(table_entry.table_id, delete_snapshot)
        .await
        .unwrap();
    assert_eq!(inlined_deletions.len(), 1);
    assert_eq!(inlined_deletions[0].data_file_id, data_file_id);
    assert_eq!(inlined_deletions[0].begin_snapshot, delete_snapshot);
    assert!(
        backend
            .delete_files_at(table_entry.table_id, delete_snapshot)
            .await
            .unwrap()
            .is_empty()
    );

    let flushed = flush_inlined_data_for_catalog(
        &ctx.state(),
        backend.as_ref(),
        Some("main"),
        Some("pg_numbers"),
    )
    .await
    .unwrap();
    assert!(
        flushed.is_empty(),
        "DuckDB-compatible delete-only flush reports no rows_flushed result"
    );
    let flush_snapshot = backend
        .snapshots()
        .await
        .unwrap()
        .last()
        .unwrap()
        .snapshot_id;
    assert_eq!(flush_snapshot.0, delete_snapshot.0 + 1);
    assert!(
        backend
            .inlined_file_deletions_at(table_entry.table_id, flush_snapshot)
            .await
            .unwrap()
            .is_empty()
    );
    let delete_files = backend
        .delete_files_at(table_entry.table_id, flush_snapshot)
        .await
        .unwrap();
    assert_eq!(delete_files.len(), 1);
    assert_eq!(delete_files[0].data_file_id, data_file_id);
    assert_eq!(delete_files[0].validity.begin, delete_snapshot);
    assert_eq!(delete_files[0].partial_max, Some(delete_snapshot));
    assert_eq!(delete_files[0].format, DeleteFormat::Parquet);
    assert_eq!(delete_files[0].delete_count, 1);
    assert!(delete_files[0].file_size_bytes > 0);
    let mut materialized_delete_path = fixture.data_path.clone();
    if let Some(schema_path) = &schema.path {
        materialized_delete_path.push(schema_path);
    }
    if let Some(table_path) = &table_entry.path {
        materialized_delete_path.push(table_path);
    }
    materialized_delete_path.push(&delete_files[0].path);
    assert!(materialized_delete_path.exists());

    let latest_duckdb =
        fixture.duckdb_query_rows("SELECT id, name FROM lake.pg_numbers ORDER BY id");
    let delete_version_duckdb = fixture.duckdb_query_rows(&format!(
        "SELECT id, name FROM lake.pg_numbers AT (VERSION => {}) ORDER BY id",
        delete_snapshot.0
    ));
    let pre_delete_version_duckdb = fixture.duckdb_query_rows(&format!(
        "SELECT id, name FROM lake.pg_numbers AT (VERSION => {}) ORDER BY id",
        pre_delete_snapshot.0
    ));
    assert_eq!(latest_duckdb, expected_after_delete);
    assert_eq!(delete_version_duckdb, expected_after_delete);
    assert_eq!(pre_delete_version_duckdb, pre_delete_duckdb);
    assert_eq!(
        query_registered_rows(&ctx, "pg_numbers").await,
        expected_after_delete
    );

    fixture.cleanup().await;
}

#[tokio::test]
async fn duckdb_produced_postgres_schema_evolution_matches_datafusion() {
    let Some(fixture) = DuckDbPostgresFixture::try_new_with_schema_evolution().await else {
        eprintln!(
            "skipping DuckDB/Postgres schema-evolution oracle test: {POSTGRES_DSN_ENV}, duckdb CLI, or required DuckDB extensions are unavailable"
        );
        return;
    };

    let query = "SELECT CAST(id AS VARCHAR) AS id_text, name, tier \
                 FROM lake.pg_numbers ORDER BY id";
    let duckdb_rows = fixture.duckdb_query_string_rows(query);
    let backend = Arc::new(PostgresCatalog::with_metadata_schema(
        fixture.dsn(),
        fixture.metadata_schema(),
    ));

    let snapshots = backend.snapshots().await.unwrap();
    assert!(
        snapshots.len() >= 3,
        "DuckDB-produced Postgres schema-evolution fixture should have create, insert, and alter/insert snapshots"
    );
    let latest_snapshot = snapshots.last().unwrap().snapshot_id;
    let schemas = backend.schemas_at(latest_snapshot).await.unwrap();
    let schema = schemas
        .iter()
        .find(|schema| schema.schema_name == "main")
        .unwrap();
    let tables = backend
        .tables_at(schema.schema_id, latest_snapshot)
        .await
        .unwrap();
    let table_entry = tables
        .iter()
        .find(|table| table.table_name == "pg_numbers")
        .unwrap();
    let columns = backend
        .columns_at(table_entry.table_id, latest_snapshot)
        .await
        .unwrap();
    assert!(
        columns.iter().any(|column| column.column_name == "tier"),
        "DuckDB-produced Postgres schema-evolution fixture should contain the added column"
    );

    let table = DuckLakeTable::try_new(backend, "main", "pg_numbers", None)
        .await
        .unwrap();
    let ctx = SessionContext::new();
    ctx.register_table("pg_numbers", Arc::new(table)).unwrap();
    let datafusion_rows = query_sql_string_rows(
        &ctx,
        "SELECT CAST(id AS VARCHAR) AS id_text, name, tier FROM pg_numbers ORDER BY id",
    )
    .await;

    assert_eq!(datafusion_rows, duckdb_rows);
    fixture.cleanup().await;
}

/// Variant values DuckDB writes to a Postgres catalog, inlined as BYTEA and
/// in data files, read by the provider; the provider's inlined and file
/// writes read by DuckDB.
#[cfg(feature = "variant")]
#[tokio::test]
async fn postgres_backend_reads_and_writes_variant_values() {
    let Some(fixture) = DuckDbPostgresFixture::try_new_with_table_sql_and_inlining_limit(
        "CREATE TABLE lake.pg_variants(id INTEGER, v VARIANT); \
         INSERT INTO lake.pg_variants VALUES \
             (1, {'a': 1, 'b': [1, 2]}::VARIANT), (2, 'x'::VARIANT), (3, NULL); \
         CALL lake.set_option('data_inlining_row_limit', 0); \
         INSERT INTO lake.pg_variants VALUES (4, 2.5::DOUBLE::VARIANT); \
         CALL lake.set_option('data_inlining_row_limit', 10);",
        10,
    )
    .await
    else {
        return;
    };
    let ctx = datafusion_ducklake_provider::DuckLakeSessionContext::new();
    ducklake_sql(
        &ctx,
        &format!(
            "ATTACH 'ducklake:postgres:{}' AS lake (DATA_PATH '{}', METADATA_SCHEMA '{}')",
            escape_sql_literal(fixture.dsn()),
            escape_sql_path(&fixture.data_path),
            escape_sql_literal(fixture.metadata_schema()),
        ),
    )
    .await
    .unwrap()
    .collect()
    .await
    .unwrap();
    let json_rows = |ctx: &SessionContext, sql: &str| {
        let ctx = ctx.clone();
        let sql = sql.to_string();
        async move {
            ducklake_sql(&ctx, &sql)
                .await
                .unwrap()
                .collect()
                .await
                .unwrap()
                .iter()
                .flat_map(|batch| string_values(batch.column(0).as_ref()))
                .collect::<Vec<_>>()
        }
    };
    let select = "SELECT CAST(id AS VARCHAR) || '|' || coalesce(to_json(v), '') \
                  FROM lake.main.pg_variants ORDER BY id";
    assert_eq!(
        json_rows(&ctx, select).await,
        ["1|{\"a\":1,\"b\":[1,2]}", "2|\"x\"", "3|", "4|2.5"]
    );

    ducklake_sql(
        &ctx,
        "INSERT INTO lake.main.pg_variants VALUES (5, parse_json('{\"z\": [true, null]}'))",
    )
    .await
    .unwrap()
    .collect()
    .await
    .unwrap();
    let expected = [
        "1|{\"a\":1,\"b\":[1,2]}",
        "2|\"x\"",
        "3|",
        "4|2.5",
        "5|{\"z\":[true,null]}",
    ];
    assert_eq!(json_rows(&ctx, select).await, expected);
    let duckdb_rows = fixture
        .run_duckdb(&format!(
            "LOAD postgres; LOAD ducklake; \
             ATTACH 'ducklake:postgres:{}' AS lake (DATA_PATH '{}', METADATA_SCHEMA '{}'); \
             SELECT count(*) FROM __ducklake_metadata_lake.ducklake_data_file; \
             SELECT id || '|' || coalesce(v::JSON::VARCHAR, '') FROM lake.pg_variants ORDER BY id;",
            escape_sql_literal(fixture.dsn()),
            escape_sql_path(&fixture.data_path),
            escape_sql_literal(fixture.metadata_schema()),
        ))
        .unwrap();
    let duckdb_rows = duckdb_rows
        .lines()
        .map(|line| {
            line.strip_prefix('"')
                .and_then(|line| line.strip_suffix('"'))
                .map_or_else(|| line.to_string(), |line| line.replace("\"\"", "\""))
        })
        .collect::<Vec<_>>();
    // A 1.1 catalog inlines the new row. A 1.0 catalog cannot inline a
    // variant in Postgres, so each insert, DuckDB's included, wrote a file.
    let data_files = if duckdb_oracle_format_version() == "1.0" {
        "3"
    } else {
        "1"
    };
    assert_eq!(duckdb_rows[0], data_files);
    assert_eq!(duckdb_rows[1..], expected);
    fixture.cleanup().await;
}

/// Variants inside lists, structs and maps are inlined in a DuckLake 1.1
/// catalog as DuckDB inlines them, and DuckDB reads them. A 1.0 catalog
/// cannot inline them, and a data file cannot hold them.
#[cfg(feature = "variant")]
#[tokio::test]
async fn postgres_backend_inlines_nested_variant_values() {
    let Some(fixture) = DuckDbPostgresFixture::try_new_with_table_sql_and_inlining_limit(
        "CREATE TABLE lake.pg_nested(id INTEGER, l VARIANT[], s STRUCT(v VARIANT, n INTEGER), \
             m MAP(VARCHAR, VARIANT)); \
         CALL lake.set_option('data_inlining_row_limit', 10);",
        10,
    )
    .await
    else {
        return;
    };
    let ctx = datafusion_ducklake_provider::DuckLakeSessionContext::new();
    ducklake_sql(
        &ctx,
        &format!(
            "ATTACH 'ducklake:postgres:{}' AS lake (DATA_PATH '{}', METADATA_SCHEMA '{}')",
            escape_sql_literal(fixture.dsn()),
            escape_sql_path(&fixture.data_path),
            escape_sql_literal(fixture.metadata_schema()),
        ),
    )
    .await
    .unwrap()
    .collect()
    .await
    .unwrap();
    let insert = ducklake_sql(
        &ctx,
        "INSERT INTO lake.main.pg_nested VALUES \
         (1, make_array(parse_json('1'), parse_json('\"it''s \\\\ é\"'), NULL), \
             named_struct('v', parse_json('{\"k\": [1, 2]}'), 'n', 1), \
             map(['a'], [parse_json('true')])), \
         (2, NULL, NULL, NULL)",
    )
    .await
    .unwrap()
    .collect()
    .await;
    if duckdb_oracle_format_version() == "1.0" {
        let err = insert.unwrap_err().to_string();
        assert!(
            err.contains("cannot write variant field l.element"),
            "{err}"
        );
        fixture.cleanup().await;
        return;
    }
    insert.unwrap();
    let duckdb_rows = fixture
        .run_duckdb(&format!(
            "LOAD postgres; LOAD ducklake; \
             ATTACH 'ducklake:postgres:{}' AS lake (DATA_PATH '{}', METADATA_SCHEMA '{}'); \
             SELECT count(*) FROM __ducklake_metadata_lake.ducklake_data_file; \
             SELECT id || '|' || coalesce(l::JSON::VARCHAR, '') || '|' || \
                 coalesce(s::JSON::VARCHAR, '') || '|' || coalesce(m::JSON::VARCHAR, '') \
             FROM lake.pg_nested ORDER BY id;",
            escape_sql_literal(fixture.dsn()),
            escape_sql_path(&fixture.data_path),
            escape_sql_literal(fixture.metadata_schema()),
        ))
        .unwrap();
    let duckdb_rows = duckdb_rows
        .lines()
        .map(|line| {
            line.strip_prefix('"')
                .and_then(|line| line.strip_suffix('"'))
                .map_or_else(|| line.to_string(), |line| line.replace("\"\"", "\""))
        })
        .collect::<Vec<_>>();
    assert_eq!(
        duckdb_rows,
        [
            "0",
            r#"1|[1,"it's \\ é",null]|{"v":{"k":[1,2]},"n":1}|{"a":true}"#,
            "2|||",
        ]
    );
    fixture.cleanup().await;
}

/// PostgreSQL text cannot hold a NUL byte. As in DuckDB, a struct holding
/// such a string goes to a data file instead of being inlined, on insert and
/// on update, and a stats bound with one is stored as unknown; a top-level
/// string is inlined as bytes. DuckDB gives the same file and bound counts
/// for these statements, with `chr(0)` for the NUL bytes.
#[tokio::test]
async fn postgres_backend_writes_strings_with_nul_bytes() {
    let Some(fixture) = DuckDbPostgresFixture::try_new_with_table_sql_and_inlining_limit(
        "CREATE TABLE lake.pg_nul(id INTEGER, s VARCHAR, n STRUCT(a VARCHAR)); \
         CALL lake.set_option('data_inlining_row_limit', 10);",
        10,
    )
    .await
    else {
        return;
    };
    let ctx = datafusion_ducklake_provider::DuckLakeSessionContext::new();
    for sql in [
        format!(
            "ATTACH 'ducklake:postgres:{}' AS lake (DATA_PATH '{}', METADATA_SCHEMA '{}')",
            escape_sql_literal(fixture.dsn()),
            escape_sql_path(&fixture.data_path),
            escape_sql_literal(fixture.metadata_schema()),
        ),
        "INSERT INTO lake.main.pg_nul VALUES (1, CAST(X'610062' AS VARCHAR), \
         named_struct('a', CAST(X'700071' AS VARCHAR)))"
            .to_string(),
        "INSERT INTO lake.main.pg_nul VALUES (2, CAST(X'630064' AS VARCHAR), \
         named_struct('a', 'ok'))"
            .to_string(),
        "INSERT INTO lake.main.pg_nul VALUES (3, 'e', named_struct('a', 'ok'))".to_string(),
        "UPDATE lake.main.pg_nul SET n = named_struct('a', CAST(X'780079' AS VARCHAR)) \
         WHERE id = 3"
            .to_string(),
    ] {
        ducklake_sql(&ctx, &sql)
            .await
            .unwrap_or_else(|err| panic!("{sql}: {err}"))
            .collect()
            .await
            .unwrap_or_else(|err| panic!("{sql}: {err}"));
    }
    let duckdb_rows = fixture
        .run_duckdb(&format!(
            "LOAD postgres; LOAD ducklake; \
             ATTACH 'ducklake:postgres:{}' AS lake (DATA_PATH '{}', METADATA_SCHEMA '{}'); \
             SELECT count(*) FROM __ducklake_metadata_lake.ducklake_data_file; \
             SELECT count(*) FROM __ducklake_metadata_lake.ducklake_file_column_stats \
               WHERE min_value IS NOT NULL AND column_id > 1; \
             SELECT id || '|' || hex(s) || '|' || hex(n.a) FROM lake.pg_nul ORDER BY id;",
            escape_sql_literal(fixture.dsn()),
            escape_sql_path(&fixture.data_path),
            escape_sql_literal(fixture.metadata_schema()),
        ))
        .unwrap();
    let duckdb_rows = duckdb_rows.lines().collect::<Vec<_>>();
    assert_eq!(
        duckdb_rows,
        ["2", "1", "1|610062|700071", "2|630064|6F6B", "3|65|780079"]
    );
    fixture.cleanup().await;
}

#[tokio::test]
async fn postgres_backend_reads_latest_and_versioned_snapshots() {
    let Some(fixture) = PostgresFixture::try_new().await else {
        eprintln!("skipping Postgres backend test: {POSTGRES_DSN_ENV} is not set");
        return;
    };

    let latest_backend = Arc::new(PostgresCatalog::with_metadata_schema(
        fixture.dsn(),
        fixture.metadata_schema(),
    ));
    let latest_table = DuckLakeTable::try_new(
        latest_backend,
        "main",
        "numbers",
        Some(SnapshotSelector::Latest),
    )
    .await
    .unwrap();
    let latest_rows = query_rows(Arc::new(latest_table)).await;
    assert_eq!(
        latest_rows,
        vec![(10, "ten".to_string()), (20, "twenty".to_string())]
    );

    let snapshot_one_backend = Arc::new(PostgresCatalog::with_metadata_schema(
        fixture.dsn(),
        fixture.metadata_schema(),
    ));
    let snapshot_one_table = DuckLakeTable::try_new(
        snapshot_one_backend,
        "main",
        "numbers",
        Some(SnapshotSelector::Version(SnapshotId(1))),
    )
    .await
    .unwrap();
    let snapshot_one_rows = query_rows(Arc::new(snapshot_one_table)).await;
    assert_eq!(
        snapshot_one_rows,
        vec![(1, "one".to_string()), (2, "two".to_string())]
    );

    let snapshot_one_time_backend = Arc::new(PostgresCatalog::with_metadata_schema(
        fixture.dsn(),
        fixture.metadata_schema(),
    ));
    let snapshot_one_time_table = DuckLakeTable::try_new(
        snapshot_one_time_backend,
        "main",
        "numbers",
        Some(SnapshotSelector::AsOf(SNAPSHOT_ONE_TIME_MICROS)),
    )
    .await
    .unwrap();
    let snapshot_one_time_rows = query_rows(Arc::new(snapshot_one_time_table)).await;
    assert_eq!(
        snapshot_one_time_rows,
        vec![(1, "one".to_string()), (2, "two".to_string())]
    );

    let snapshot_two_time_backend = Arc::new(PostgresCatalog::with_metadata_schema(
        fixture.dsn(),
        fixture.metadata_schema(),
    ));
    let snapshot_two_time_table = DuckLakeTable::try_new(
        snapshot_two_time_backend,
        "main",
        "numbers",
        Some(SnapshotSelector::AsOf(SNAPSHOT_TWO_TIME_MICROS)),
    )
    .await
    .unwrap();
    let snapshot_two_time_rows = query_rows(Arc::new(snapshot_two_time_table)).await;
    assert_eq!(
        snapshot_two_time_rows,
        vec![(10, "ten".to_string()), (20, "twenty".to_string())]
    );

    fixture.cleanup().await;
}

#[tokio::test]
async fn postgres_table_factory_reads_insert_only_fixture() {
    let Some(fixture) = PostgresFixture::try_new().await else {
        eprintln!("skipping Postgres factory test: {POSTGRES_DSN_ENV} is not set");
        return;
    };

    let ctx = SessionContext::new();
    let factory = DuckLakeTableFactory;
    let cmd = CreateExternalTable::builder(
        TableReference::bare("numbers"),
        fixture.dsn().to_string(),
        "ducklake",
        Arc::new(DFSchema::empty()),
    )
    .with_options(HashMap::from([
        ("backend".to_string(), "postgres".to_string()),
        (
            "metadata_schema".to_string(),
            fixture.metadata_schema().to_string(),
        ),
        ("schema".to_string(), "main".to_string()),
        ("table".to_string(), "numbers".to_string()),
    ]))
    .build();

    let table = factory.create(&ctx.state(), &cmd).await.unwrap();
    ctx.register_table("numbers_from_factory", table).unwrap();
    let rows = query_registered_rows(&ctx, "numbers_from_factory").await;

    assert_eq!(
        rows,
        vec![(10, "ten".to_string()), (20, "twenty".to_string())]
    );

    let timestamp_cmd = CreateExternalTable::builder(
        TableReference::bare("numbers_at_snapshot_time"),
        fixture.dsn().to_string(),
        "ducklake",
        Arc::new(DFSchema::empty()),
    )
    .with_options(HashMap::from([
        ("backend".to_string(), "postgres".to_string()),
        (
            "metadata_schema".to_string(),
            fixture.metadata_schema().to_string(),
        ),
        ("schema".to_string(), "main".to_string()),
        ("table".to_string(), "numbers".to_string()),
        (
            "snapshot_timestamp".to_string(),
            SNAPSHOT_ONE_TIME_MICROS.to_string(),
        ),
    ]))
    .build();

    let timestamp_table = factory.create(&ctx.state(), &timestamp_cmd).await.unwrap();
    ctx.register_table("numbers_at_snapshot_time", timestamp_table)
        .unwrap();
    let timestamp_rows = query_registered_rows(&ctx, "numbers_at_snapshot_time").await;
    assert_eq!(
        timestamp_rows,
        vec![(1, "one".to_string()), (2, "two".to_string())]
    );

    fixture.cleanup().await;
}

#[tokio::test]
async fn postgres_backend_reads_inlined_rows() {
    let Some(fixture) = PostgresFixture::try_new().await else {
        eprintln!("skipping Postgres inlined backend test: {POSTGRES_DSN_ENV} is not set");
        return;
    };

    add_postgres_inlined_numbers_table(&fixture).await;

    let backend = Arc::new(PostgresCatalog::with_metadata_schema(
        fixture.dsn(),
        fixture.metadata_schema(),
    ));
    let table = DuckLakeTable::try_new(backend, "main", "inline_numbers", None)
        .await
        .unwrap();
    let rows = query_rows(Arc::new(table)).await;

    assert_eq!(
        rows,
        vec![(7, "seven".to_string()), (8, "eight".to_string())]
    );

    fixture.cleanup().await;
}

/// DuckDB writes a 1.0 catalog with inlined rows, the provider migrates it to
/// 1.1 and writes to it, and DuckDB reads the result.
#[tokio::test]
async fn postgres_backend_migrates_duckdb_v1_0_catalog_to_v1_1() {
    let Some(fixture) = DuckDbPostgresFixture::try_new_v1_0_inlined().await else {
        return;
    };
    let version = || async {
        let (client, connection) = tokio_postgres::connect(fixture.dsn(), NoTls).await.unwrap();
        tokio::spawn(async move {
            let _ = connection.await;
        });
        let version: String = client
            .query_one(
                &format!(
                    "SELECT value FROM {}.ducklake_metadata WHERE key = 'version'",
                    quote_ident(fixture.metadata_schema())
                ),
                &[],
            )
            .await
            .unwrap()
            .get(0);
        version
    };
    assert_eq!(version().await, "1.0");

    let attach = |options: &str| {
        format!(
            "ATTACH 'ducklake:postgres:{}' AS lake (DATA_PATH '{}', METADATA_SCHEMA '{}'{options})",
            escape_sql_literal(fixture.dsn()),
            escape_sql_path(&fixture.data_path),
            escape_sql_literal(fixture.metadata_schema()),
        )
    };
    let rows = |ctx: SessionContext| async move {
        let batches = ducklake_sql(
            &ctx,
            "SELECT id, name FROM lake.main.pg_inlined_numbers ORDER BY id",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
        batches
            .iter()
            .flat_map(|batch| {
                let ids = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                let names = string_values(batch.column(1).as_ref());
                (0..batch.num_rows())
                    .map(|row| (ids.value(row), names[row].clone()))
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>()
    };
    let expected = vec![(1, "alpha".to_string()), (3, "gamma".to_string())];

    // Without a migration request the catalog stays at 1.0 and is usable.
    let ctx = SessionContext::new();
    ducklake_sql(&ctx, &attach(""))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(rows(ctx).await, expected);
    assert_eq!(version().await, "1.0");

    let ctx = SessionContext::new();
    ducklake_sql(&ctx, &attach(", AUTOMATIC_MIGRATION true"))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(version().await, "1.1");
    assert_eq!(rows(ctx.clone()).await, expected);
    ducklake_sql(
        &ctx,
        "INSERT INTO lake.main.pg_inlined_numbers VALUES (4, 'delta')",
    )
    .await
    .unwrap()
    .collect()
    .await
    .unwrap();

    assert_eq!(
        fixture.duckdb_query_rows("SELECT id, name FROM lake.pg_inlined_numbers ORDER BY id"),
        vec![
            (1, "alpha".to_string()),
            (3, "gamma".to_string()),
            (4, "delta".to_string()),
        ]
    );
    fixture.cleanup().await;
}

#[tokio::test]
async fn postgres_backend_truncates_inlined_rows() {
    let Some(fixture) = PostgresFixture::try_new().await else {
        eprintln!("skipping Postgres inlined truncate test: {POSTGRES_DSN_ENV} is not set");
        return;
    };

    add_postgres_inlined_numbers_table(&fixture).await;

    let backend = Arc::new(PostgresCatalog::with_metadata_schema(
        fixture.dsn(),
        fixture.metadata_schema(),
    ));
    let latest_table = DuckLakeTable::try_new(
        Arc::clone(&backend),
        "main",
        "inline_numbers",
        Some(SnapshotSelector::Latest),
    )
    .await
    .unwrap();
    let version_two_table = DuckLakeTable::try_new(
        Arc::clone(&backend),
        "main",
        "inline_numbers",
        Some(SnapshotSelector::Version(SnapshotId(2))),
    )
    .await
    .unwrap();

    let ctx = SessionContext::new();
    ctx.register_table("inline_numbers", Arc::new(latest_table))
        .unwrap();
    ctx.register_table("inline_numbers_v2", Arc::new(version_two_table))
        .unwrap();

    let deleted = ctx
        .sql("DELETE FROM inline_numbers")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_dml_count(&deleted, 2);

    assert_eq!(query_registered_rows(&ctx, "inline_numbers").await, vec![]);
    assert_eq!(
        query_registered_rows(&ctx, "inline_numbers_v2").await,
        vec![(7, "seven".to_string()), (8, "eight".to_string())]
    );
    assert_eq!(postgres_inlined_truncate_counts(&fixture).await, (3, 0, 2));

    fixture.cleanup().await;
}

#[tokio::test]
async fn postgres_backend_flushes_inlined_rows_through_provider() {
    let Some(fixture) = PostgresFixture::try_new().await else {
        eprintln!("skipping Postgres inlined flush test: {POSTGRES_DSN_ENV} is not set");
        return;
    };

    add_postgres_inlined_numbers_table(&fixture).await;

    let backend = Arc::new(PostgresCatalog::with_metadata_schema(
        fixture.dsn(),
        fixture.metadata_schema(),
    ));
    let ctx = SessionContext::new();
    let flushed = flush_inlined_data_for_catalog(
        &ctx.state(),
        backend.as_ref(),
        Some("main"),
        Some("inline_numbers"),
    )
    .await
    .unwrap();
    assert_eq!(flushed.len(), 1);
    assert_eq!(flushed[0].schema_name, "main");
    assert_eq!(flushed[0].table_name, "inline_numbers");
    assert_eq!(flushed[0].rows_flushed, 2);
    assert_eq!(flushed[0].files_created, 1);
    assert_eq!(flushed[0].snapshot, SnapshotId(3));

    let files = backend
        .data_files_at(TableId(2), SnapshotId(3))
        .await
        .unwrap();
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].data_file_id, DataFileId(3));
    assert_eq!(files[0].record_count, 2);
    assert_eq!(files[0].validity.begin, SnapshotId(2));
    assert_eq!(files[0].partial_max, None);
    assert!(
        fixture
            ._tmp
            .path()
            .join("data")
            .join(&files[0].path)
            .exists()
    );
    assert_eq!(postgres_inlined_source_row_count(&fixture).await, 0);

    let latest_table = DuckLakeTable::try_new(
        Arc::clone(&backend),
        "main",
        "inline_numbers",
        Some(SnapshotSelector::Latest),
    )
    .await
    .unwrap();
    let latest_rows = query_rows(Arc::new(latest_table)).await;
    assert_eq!(
        latest_rows,
        vec![(7, "seven".to_string()), (8, "eight".to_string())]
    );

    let version_two_table = DuckLakeTable::try_new(
        backend,
        "main",
        "inline_numbers",
        Some(SnapshotSelector::Version(SnapshotId(2))),
    )
    .await
    .unwrap();
    let version_two_rows = query_rows(Arc::new(version_two_table)).await;
    assert_eq!(version_two_rows, latest_rows);

    fixture.cleanup().await;
}

#[tokio::test]
async fn postgres_backend_flushes_inlined_file_deletions_through_provider() {
    let Some(fixture) = PostgresFixture::try_new().await else {
        eprintln!(
            "skipping Postgres inlined file-deletion flush test: {POSTGRES_DSN_ENV} is not set"
        );
        return;
    };

    let (client, connection) = tokio_postgres::connect(fixture.dsn(), NoTls).await.unwrap();
    tokio::spawn(async move {
        let _ = connection.await;
    });
    let schema = quote_ident(fixture.metadata_schema());
    client
        .batch_execute(&format!(
            r#"
            UPDATE {schema}.ducklake_metadata
               SET value = '10'
             WHERE key = 'data_inlining_row_limit';
            CREATE TABLE {schema}.ducklake_table_stats(
                table_id BIGINT,
                record_count BIGINT,
                next_row_id BIGINT,
                file_size_bytes BIGINT
            );
            INSERT INTO {schema}.ducklake_table_stats VALUES (1, 2, 2, 0);
            "#
        ))
        .await
        .unwrap();

    let backend = Arc::new(PostgresCatalog::with_metadata_schema(
        fixture.dsn(),
        fixture.metadata_schema(),
    ));
    let ctx = SessionContext::new();
    let latest_table = DuckLakeTable::try_new(
        Arc::clone(&backend),
        "main",
        "numbers",
        Some(SnapshotSelector::Latest),
    )
    .await
    .unwrap();
    let version_two_table = DuckLakeTable::try_new(
        Arc::clone(&backend),
        "main",
        "numbers",
        Some(SnapshotSelector::Version(SnapshotId(2))),
    )
    .await
    .unwrap();
    ctx.register_table("numbers", Arc::new(latest_table))
        .unwrap();
    ctx.register_table("numbers_v2", Arc::new(version_two_table))
        .unwrap();

    assert_eq!(
        query_registered_rows(&ctx, "numbers").await,
        vec![(10, "ten".to_string()), (20, "twenty".to_string())]
    );

    let deleted = ctx
        .sql("DELETE FROM numbers WHERE id = 20")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_dml_count(&deleted, 1);
    assert_eq!(
        query_registered_rows(&ctx, "numbers").await,
        vec![(10, "ten".to_string())]
    );
    assert_eq!(
        query_registered_rows(&ctx, "numbers_v2").await,
        vec![(10, "ten".to_string()), (20, "twenty".to_string())]
    );

    let inlined_deletions = backend
        .inlined_file_deletions_at(TableId(1), SnapshotId(3))
        .await
        .unwrap();
    assert_eq!(inlined_deletions.len(), 1);
    assert_eq!(inlined_deletions[0].data_file_id, DataFileId(2));
    assert_eq!(inlined_deletions[0].row_id, 1);
    assert_eq!(inlined_deletions[0].begin_snapshot, SnapshotId(3));
    assert!(
        backend
            .delete_files_at(TableId(1), SnapshotId(3))
            .await
            .unwrap()
            .is_empty()
    );

    let flushed = flush_inlined_data_for_catalog(
        &ctx.state(),
        backend.as_ref(),
        Some("main"),
        Some("numbers"),
    )
    .await
    .unwrap();
    assert!(
        flushed.is_empty(),
        "DuckDB-compatible delete-only flush reports no rows_flushed result"
    );
    assert!(
        backend
            .inlined_file_deletions_at(TableId(1), SnapshotId(4))
            .await
            .unwrap()
            .is_empty()
    );

    let delete_files = backend
        .delete_files_at(TableId(1), SnapshotId(4))
        .await
        .unwrap();
    assert_eq!(delete_files.len(), 1);
    assert_eq!(delete_files[0].data_file_id, DataFileId(2));
    assert_eq!(delete_files[0].validity.begin, SnapshotId(3));
    assert_eq!(delete_files[0].partial_max, Some(SnapshotId(3)));
    assert_eq!(delete_files[0].format, DeleteFormat::Parquet);
    assert_eq!(delete_files[0].delete_count, 1);
    assert!(delete_files[0].file_size_bytes > 0);
    assert!(
        fixture
            ._tmp
            .path()
            .join("data")
            .join(&delete_files[0].path)
            .exists()
    );

    let table_stats = backend.table_stats(TableId(1)).await.unwrap().unwrap();
    assert_eq!(table_stats.record_count, 1);
    assert_eq!(table_stats.next_row_id, 2);
    assert_eq!(
        query_registered_rows(&ctx, "numbers").await,
        vec![(10, "ten".to_string())]
    );
    assert_eq!(
        query_registered_rows(&ctx, "numbers_v2").await,
        vec![(10, "ten".to_string()), (20, "twenty".to_string())]
    );

    fixture.cleanup().await;
}

#[tokio::test]
async fn postgres_catalog_provider_resolves_and_lists_tables() {
    let Some(fixture) = PostgresFixture::try_new().await else {
        eprintln!("skipping Postgres catalog-provider test: {POSTGRES_DSN_ENV} is not set");
        return;
    };

    let ctx = SessionContext::new_with_config(SessionConfig::new().with_information_schema(true));
    let backend = Arc::new(PostgresCatalog::with_metadata_schema(
        fixture.dsn(),
        fixture.metadata_schema(),
    ));
    register_ducklake_catalog(&ctx, "lake", backend)
        .await
        .unwrap();

    let rows = query_registered_rows(&ctx, "lake.main.numbers").await;
    assert_eq!(
        rows,
        vec![(10, "ten".to_string()), (20, "twenty".to_string())]
    );

    let table_names = ducklake_show_tables(&ctx).await;
    assert_eq!(table_names, vec!["numbers".to_string()]);

    fixture.cleanup().await;
}

#[tokio::test]
async fn postgres_catalog_provider_refresh_updates_show_tables_listing() {
    let Some(fixture) = PostgresFixture::try_new().await else {
        eprintln!("skipping Postgres catalog refresh test: {POSTGRES_DSN_ENV} is not set");
        return;
    };

    let ctx = SessionContext::new_with_config(SessionConfig::new().with_information_schema(true));
    let backend = Arc::new(PostgresCatalog::with_metadata_schema(
        fixture.dsn(),
        fixture.metadata_schema(),
    ));
    let catalog = Arc::new(DuckLakeCatalog::try_new(backend).await.unwrap());
    ctx.register_catalog("lake", catalog.clone());

    assert_eq!(
        ducklake_show_tables(&ctx).await,
        vec!["numbers".to_string()]
    );

    add_postgres_late_numbers_table(&fixture).await;
    assert_eq!(
        ducklake_show_tables(&ctx).await,
        vec!["numbers".to_string()]
    );

    catalog.refresh().await.unwrap();
    assert_eq!(
        ducklake_show_tables(&ctx).await,
        vec!["late_numbers".to_string(), "numbers".to_string()]
    );

    fixture.cleanup().await;
}

#[tokio::test]
async fn postgres_catalog_provider_create_drop_table_commits_metadata() {
    let Some(fixture) = PostgresFixture::try_new().await else {
        eprintln!(
            "skipping Postgres catalog-provider CREATE/DROP TABLE test: {POSTGRES_DSN_ENV} is not set"
        );
        return;
    };
    create_postgres_snapshot_changes_table(&fixture).await;

    let ctx = SessionContext::new_with_config(SessionConfig::new().with_information_schema(true));
    let backend = Arc::new(PostgresCatalog::with_metadata_schema(
        fixture.dsn(),
        fixture.metadata_schema(),
    ));
    register_ducklake_catalog(&ctx, "lake", Arc::clone(&backend))
        .await
        .unwrap();

    ctx.sql("CREATE TABLE lake.main.created (id INT NOT NULL, name VARCHAR)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    assert_eq!(
        ducklake_show_tables(&ctx).await,
        vec!["created".to_string(), "numbers".to_string()]
    );
    let empty = ctx
        .sql("SELECT id, name FROM lake.main.created")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert!(empty.is_empty());
    let created_tables = backend.tables_at(SchemaId(1), SnapshotId(3)).await.unwrap();
    let created = created_tables
        .iter()
        .find(|table| table.table_name == "created")
        .unwrap();
    assert_eq!(created.table_id, TableId(100));
    assert_eq!(created.validity.begin, SnapshotId(3));
    assert_eq!(created.validity.end, None);

    ctx.sql("DROP TABLE lake.main.created")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    assert_eq!(
        ducklake_show_tables(&ctx).await,
        vec!["numbers".to_string()]
    );
    let snapshots = backend.snapshots().await.unwrap();
    let latest = snapshots.last().unwrap();
    assert_eq!(latest.snapshot_id, SnapshotId(4));
    let historical_tables = backend.tables_at(SchemaId(1), SnapshotId(3)).await.unwrap();
    let dropped = historical_tables
        .iter()
        .find(|table| table.table_name == "created")
        .unwrap();
    assert_eq!(dropped.validity.end, Some(SnapshotId(4)));
    assert_eq!(
        backend
            .snapshot_changes()
            .await
            .unwrap()
            .iter()
            .filter_map(|change| change.changes_made.as_deref())
            .collect::<Vec<_>>(),
        vec!["created_table:\"main\".\"created\"", "dropped_table:100"]
    );

    fixture.cleanup().await;
}

#[tokio::test]
async fn postgres_catalog_provider_create_drop_schema_commits_metadata() {
    let Some(fixture) = PostgresFixture::try_new().await else {
        eprintln!(
            "skipping Postgres catalog-provider CREATE/DROP SCHEMA test: {POSTGRES_DSN_ENV} is not set"
        );
        return;
    };
    create_postgres_snapshot_changes_table(&fixture).await;

    let ctx = SessionContext::new_with_config(SessionConfig::new().with_information_schema(true));
    let backend = Arc::new(PostgresCatalog::with_metadata_schema(
        fixture.dsn(),
        fixture.metadata_schema(),
    ));
    register_ducklake_catalog(&ctx, "lake", Arc::clone(&backend))
        .await
        .unwrap();

    ctx.sql("CREATE SCHEMA lake.analytics")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let catalog = ctx.catalog("lake").unwrap();
    assert!(catalog.schema("analytics").is_some());
    assert_eq!(
        catalog.schema_names(),
        vec!["analytics".to_string(), "main".to_string()]
    );
    let schemas = backend.schemas_at(SnapshotId(3)).await.unwrap();
    let created = schemas
        .iter()
        .find(|schema| schema.schema_name == "analytics")
        .unwrap();
    assert_eq!(created.schema_id, SchemaId(100));
    assert_eq!(created.validity.begin, SnapshotId(3));
    assert_eq!(created.validity.end, None);
    assert_eq!(created.path.as_deref(), Some("analytics/"));
    assert!(created.path_is_relative);

    ctx.sql("DROP SCHEMA lake.analytics")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    assert!(ctx.catalog("lake").unwrap().schema("analytics").is_none());
    let historical = backend.schemas_at(SnapshotId(3)).await.unwrap();
    let dropped = historical
        .iter()
        .find(|schema| schema.schema_name == "analytics")
        .unwrap();
    assert_eq!(dropped.validity.end, Some(SnapshotId(4)));
    assert_eq!(
        backend
            .snapshot_changes()
            .await
            .unwrap()
            .iter()
            .filter_map(|change| change.changes_made.as_deref())
            .collect::<Vec<_>>(),
        vec!["created_schema:\"analytics\"", "dropped_schema:100"]
    );

    fixture.cleanup().await;
}

#[tokio::test]
async fn postgres_catalog_provider_drop_schema_restricts_and_cascades_objects() {
    let Some(fixture) = PostgresFixture::try_new().await else {
        eprintln!(
            "skipping Postgres catalog-provider DROP SCHEMA CASCADE test: {POSTGRES_DSN_ENV} is not set"
        );
        return;
    };
    create_postgres_snapshot_changes_table(&fixture).await;

    let ctx = SessionContext::new_with_config(SessionConfig::new().with_information_schema(true));
    let backend = Arc::new(PostgresCatalog::with_metadata_schema(
        fixture.dsn(),
        fixture.metadata_schema(),
    ));
    register_ducklake_catalog(&ctx, "lake", Arc::clone(&backend))
        .await
        .unwrap();

    ctx.sql("CREATE SCHEMA lake.analytics")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    ctx.sql("CREATE TABLE lake.analytics.created (id INT NOT NULL, name VARCHAR)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    ctx.sql(
        "CREATE VIEW lake.analytics.v_created AS \
         SELECT id, name FROM lake.analytics.created",
    )
    .await
    .unwrap()
    .collect()
    .await
    .unwrap();

    let restrict_err = match ctx.sql("DROP SCHEMA lake.analytics").await {
        Ok(df) => df.collect().await.unwrap_err(),
        Err(err) => err,
    };
    assert!(restrict_err.to_string().contains("is not empty"));

    ctx.sql("DROP SCHEMA lake.analytics CASCADE")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert!(ctx.catalog("lake").unwrap().schema("analytics").is_none());

    let historical_schemas = backend.schemas_at(SnapshotId(3)).await.unwrap();
    let schema = historical_schemas
        .iter()
        .find(|schema| schema.schema_name == "analytics")
        .unwrap();
    assert_eq!(schema.validity.end, Some(SnapshotId(6)));
    let historical_tables = backend
        .tables_at(SchemaId(100), SnapshotId(4))
        .await
        .unwrap();
    let table = historical_tables
        .iter()
        .find(|table| table.table_name == "created")
        .unwrap();
    assert_eq!(table.table_id, TableId(101));
    assert_eq!(table.validity.end, Some(SnapshotId(6)));
    let historical_views = backend
        .views_at(SchemaId(100), SnapshotId(5))
        .await
        .unwrap();
    let view = historical_views
        .iter()
        .find(|view| view.view_name == "v_created")
        .unwrap();
    assert_eq!(view.view_id.0, 102);
    assert_eq!(view.validity.end, Some(SnapshotId(6)));
    assert_eq!(
        backend
            .snapshot_changes()
            .await
            .unwrap()
            .iter()
            .filter_map(|change| change.changes_made.as_deref())
            .collect::<Vec<_>>(),
        vec![
            "created_schema:\"analytics\"",
            "created_table:\"analytics\".\"created\"",
            "created_view:\"analytics\".\"v_created\"",
            "dropped_schema:100,dropped_table:101,dropped_view:102",
        ]
    );

    fixture.cleanup().await;
}

#[tokio::test]
async fn postgres_catalog_provider_create_view_commits_metadata() {
    let Some(fixture) = PostgresFixture::try_new().await else {
        eprintln!(
            "skipping Postgres catalog-provider CREATE VIEW test: {POSTGRES_DSN_ENV} is not set"
        );
        return;
    };
    create_postgres_snapshot_changes_table(&fixture).await;

    let ctx = SessionContext::new_with_config(SessionConfig::new().with_information_schema(true));
    let backend = Arc::new(PostgresCatalog::with_metadata_schema(
        fixture.dsn(),
        fixture.metadata_schema(),
    ));
    register_ducklake_catalog(&ctx, "lake", Arc::clone(&backend))
        .await
        .unwrap();

    ctx.sql(
        "CREATE VIEW lake.main.v_created AS \
         SELECT id, name FROM lake.main.numbers WHERE id >= 20",
    )
    .await
    .unwrap()
    .collect()
    .await
    .unwrap();

    assert_eq!(
        ducklake_show_tables(&ctx).await,
        vec!["numbers".to_string(), "v_created".to_string()]
    );
    assert_eq!(
        query_registered_rows(&ctx, "lake.main.v_created").await,
        vec![(20, "twenty".to_string())]
    );
    let created_views = backend.views_at(SchemaId(1), SnapshotId(3)).await.unwrap();
    let created = created_views
        .iter()
        .find(|view| view.view_name == "v_created")
        .unwrap();
    assert_eq!(created.view_id.0, 100);
    assert_eq!(created.validity.begin, SnapshotId(3));
    assert_eq!(created.validity.end, None);
    assert_eq!(created.dialect.as_deref(), Some("duckdb"));
    assert_eq!(
        created.sql,
        "SELECT id, name FROM {DUCKLAKE_CATALOG}.numbers WHERE id >= 20"
    );
    assert_eq!(created.column_aliases.as_deref(), Some(""));
    assert_eq!(
        backend
            .snapshot_changes()
            .await
            .unwrap()
            .iter()
            .filter_map(|change| change.changes_made.as_deref())
            .collect::<Vec<_>>(),
        vec!["created_view:\"main\".\"v_created\""]
    );

    fixture.cleanup().await;
}

#[tokio::test]
async fn postgres_catalog_provider_drop_view_closes_view_metadata() {
    let Some(fixture) = PostgresFixture::try_new().await else {
        eprintln!(
            "skipping Postgres catalog-provider DROP VIEW test: {POSTGRES_DSN_ENV} is not set"
        );
        return;
    };
    add_postgres_numbers_view(&fixture).await;

    let ctx = SessionContext::new_with_config(SessionConfig::new().with_information_schema(true));
    let backend = Arc::new(PostgresCatalog::with_metadata_schema(
        fixture.dsn(),
        fixture.metadata_schema(),
    ));
    register_ducklake_catalog(&ctx, "lake", Arc::clone(&backend))
        .await
        .unwrap();

    assert_eq!(
        ducklake_show_tables(&ctx).await,
        vec!["numbers".to_string(), "v_numbers".to_string()]
    );
    assert_eq!(
        query_registered_rows(&ctx, "lake.main.v_numbers").await,
        vec![(20, "twenty".to_string())]
    );

    ducklake_sql(&ctx, "DROP VIEW lake.main.v_numbers")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    assert_eq!(
        ducklake_show_tables(&ctx).await,
        vec!["numbers".to_string()]
    );
    let snapshots = backend.snapshots().await.unwrap();
    let latest = snapshots.last().unwrap();
    assert_eq!(latest.snapshot_id, SnapshotId(3));
    let historical_views = backend.views_at(SchemaId(1), SnapshotId(2)).await.unwrap();
    let view = historical_views
        .iter()
        .find(|view| view.view_name == "v_numbers")
        .unwrap();
    assert_eq!(view.validity.end, Some(SnapshotId(3)));
    assert_eq!(
        backend
            .snapshot_changes()
            .await
            .unwrap()
            .iter()
            .filter_map(|change| change.changes_made.as_deref())
            .collect::<Vec<_>>(),
        vec!["dropped_view:9"]
    );

    fixture.cleanup().await;
}

#[tokio::test]
async fn postgres_catalog_provider_create_table_as_commits_table_and_data() {
    let Some(fixture) = PostgresFixture::try_new().await else {
        eprintln!("skipping Postgres catalog-provider CTAS test: {POSTGRES_DSN_ENV} is not set");
        return;
    };

    let ctx = SessionContext::new_with_config(SessionConfig::new().with_information_schema(true));
    let backend = Arc::new(PostgresCatalog::with_metadata_schema(
        fixture.dsn(),
        fixture.metadata_schema(),
    ));
    register_ducklake_catalog(&ctx, "lake", Arc::clone(&backend))
        .await
        .unwrap();

    ctx.sql(
        "CREATE TABLE lake.main.ctas AS \
         SELECT CAST(30 AS INT) AS id, 'thirty' AS name \
         UNION ALL \
         SELECT CAST(40 AS INT) AS id, 'forty' AS name",
    )
    .await
    .unwrap()
    .collect()
    .await
    .unwrap();

    assert_eq!(
        ducklake_show_tables(&ctx).await,
        vec!["ctas".to_string(), "numbers".to_string()]
    );
    assert_eq!(
        query_registered_rows(&ctx, "lake.main.ctas").await,
        vec![(30, "thirty".to_string()), (40, "forty".to_string())]
    );

    let snapshots = backend.snapshots().await.unwrap();
    let latest = snapshots.last().unwrap();
    assert_eq!(latest.snapshot_id, SnapshotId(3));
    assert_eq!(latest.next_catalog_id, 101);
    assert_eq!(latest.next_file_id, 4);
    let data_files = backend
        .data_files_at(TableId(100), SnapshotId(3))
        .await
        .unwrap();
    assert_eq!(data_files.len(), 1);
    assert_eq!(data_files[0].data_file_id, DataFileId(3));
    assert_eq!(data_files[0].record_count, 2);
    assert_ducklake_generated_parquet_path(&data_files[0].path);

    fixture.cleanup().await;
}

#[tokio::test]
async fn postgres_backend_insert_into_appends_new_snapshot() {
    let Some(fixture) = PostgresFixture::try_new().await else {
        eprintln!("skipping Postgres append test: {POSTGRES_DSN_ENV} is not set");
        return;
    };

    let backend = Arc::new(PostgresCatalog::with_metadata_schema(
        fixture.dsn(),
        fixture.metadata_schema(),
    ));
    let table = DuckLakeTable::try_new(Arc::clone(&backend), "main", "numbers", None)
        .await
        .unwrap();
    let ctx = SessionContext::new();
    ctx.register_table("numbers", Arc::new(table)).unwrap();

    ctx.sql("INSERT INTO numbers VALUES (30, 'thirty')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let rows = query_registered_rows(&ctx, "numbers").await;
    assert_eq!(
        rows,
        vec![
            (10, "ten".to_string()),
            (20, "twenty".to_string()),
            (30, "thirty".to_string())
        ]
    );

    let snapshots = backend.snapshots().await.unwrap();
    assert_eq!(snapshots.last().unwrap().snapshot_id, SnapshotId(3));
    assert_eq!(snapshots.last().unwrap().next_file_id, 4);

    let data_files = backend
        .data_files_at(TableId(1), SnapshotId(3))
        .await
        .unwrap();
    assert_eq!(data_files.len(), 2);
    let appended = data_files
        .iter()
        .find(|file| file.data_file_id == DataFileId(3))
        .unwrap();
    assert_eq!(appended.record_count, 1);
    assert_ducklake_generated_parquet_path(&appended.path);

    let file_stats = backend.file_stats(TableId(1)).await.unwrap();
    assert!(
        file_stats
            .iter()
            .any(|stats| stats.data_file_id == DataFileId(3))
    );

    fixture.cleanup().await;
}

#[tokio::test]
async fn postgres_backend_insert_and_update_inlined_rows() {
    let Some(fixture) = PostgresFixture::try_new().await else {
        eprintln!("skipping Postgres inlined append/update test: {POSTGRES_DSN_ENV} is not set");
        return;
    };

    let (client, connection) = tokio_postgres::connect(fixture.dsn(), NoTls).await.unwrap();
    tokio::spawn(async move {
        let _ = connection.await;
    });
    let schema = quote_ident(fixture.metadata_schema());
    client
        .batch_execute(&format!(
            r#"
            UPDATE {schema}.ducklake_metadata
               SET value = '10'
             WHERE key = 'data_inlining_row_limit';
            CREATE TABLE {schema}.ducklake_table_stats(
                table_id BIGINT,
                record_count BIGINT,
                next_row_id BIGINT,
                file_size_bytes BIGINT
            );
            INSERT INTO {schema}.ducklake_table_stats VALUES (1, 2, 2, 0);
            "#
        ))
        .await
        .unwrap();

    let backend = Arc::new(PostgresCatalog::with_metadata_schema(
        fixture.dsn(),
        fixture.metadata_schema(),
    ));
    let table = DuckLakeTable::try_new(Arc::clone(&backend), "main", "numbers", None)
        .await
        .unwrap();
    let ctx = SessionContext::new();
    ctx.register_table("numbers", Arc::new(table)).unwrap();

    ctx.sql("INSERT INTO numbers VALUES (30, 'thirty')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        query_registered_rows(&ctx, "numbers").await,
        vec![
            (10, "ten".to_string()),
            (20, "twenty".to_string()),
            (30, "thirty".to_string())
        ]
    );
    let snapshots = backend.snapshots().await.unwrap();
    assert_eq!(snapshots.last().unwrap().snapshot_id, SnapshotId(3));
    assert_eq!(snapshots.last().unwrap().next_file_id, 4);
    assert!(
        !backend
            .data_files_at(TableId(1), SnapshotId(3))
            .await
            .unwrap()
            .iter()
            .any(|file| file.data_file_id == DataFileId(3))
    );
    let inlined_tables = backend.inlined_tables(TableId(1), 1).await.unwrap();
    assert_eq!(inlined_tables.len(), 1);
    let inlined_name_type: String = client
        .query_one(
            "SELECT data_type \
             FROM information_schema.columns \
             WHERE table_schema = $1 AND table_name = $2 AND column_name = 'name'",
            &[&fixture.metadata_schema(), &inlined_tables[0].table_name],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(inlined_name_type, "bytea");
    let table_stats = backend.table_stats(TableId(1)).await.unwrap().unwrap();
    assert_eq!(table_stats.record_count, 3);
    assert_eq!(table_stats.next_row_id, 3);

    ctx.sql("UPDATE numbers SET name = 'thirty-one' WHERE id = 30")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        query_registered_rows(&ctx, "numbers").await,
        vec![
            (10, "ten".to_string()),
            (20, "twenty".to_string()),
            (30, "thirty-one".to_string())
        ]
    );
    let snapshots = backend.snapshots().await.unwrap();
    assert_eq!(snapshots.last().unwrap().snapshot_id, SnapshotId(4));
    assert_eq!(snapshots.last().unwrap().next_file_id, 5);
    assert!(
        !backend
            .data_files_at(TableId(1), SnapshotId(4))
            .await
            .unwrap()
            .iter()
            .any(|file| file.data_file_id == DataFileId(3))
    );
    let table_stats = backend.table_stats(TableId(1)).await.unwrap().unwrap();
    assert_eq!(table_stats.record_count, 3);
    assert_eq!(table_stats.next_row_id, 3);

    fixture.cleanup().await;
}

#[tokio::test]
async fn postgres_backend_delete_and_update_write_metadata() {
    let Some(fixture) = PostgresFixture::try_new().await else {
        eprintln!("skipping Postgres delete/update test: {POSTGRES_DSN_ENV} is not set");
        return;
    };

    let backend = Arc::new(PostgresCatalog::with_metadata_schema(
        fixture.dsn(),
        fixture.metadata_schema(),
    ));
    let table = DuckLakeTable::try_new(Arc::clone(&backend), "main", "numbers", None)
        .await
        .unwrap();
    let ctx = SessionContext::new();
    ctx.register_table("numbers", Arc::new(table)).unwrap();

    ctx.sql("DELETE FROM numbers WHERE id = 10")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let rows = query_registered_rows(&ctx, "numbers").await;
    assert_eq!(rows, vec![(20, "twenty".to_string())]);

    let snapshots = backend.snapshots().await.unwrap();
    assert_eq!(snapshots.last().unwrap().snapshot_id, SnapshotId(3));
    assert_eq!(snapshots.last().unwrap().next_file_id, 4);
    let delete_files = backend
        .delete_files_at(TableId(1), SnapshotId(3))
        .await
        .unwrap();
    assert_eq!(
        delete_files
            .iter()
            .map(|file| file.delete_file_id.0)
            .collect::<Vec<_>>(),
        vec![3]
    );

    ctx.sql("UPDATE numbers SET name = 'twenty-one' WHERE id = 20")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let rows = query_registered_rows(&ctx, "numbers").await;
    assert_eq!(rows, vec![(20, "twenty-one".to_string())]);

    let snapshots = backend.snapshots().await.unwrap();
    assert_eq!(snapshots.last().unwrap().snapshot_id, SnapshotId(4));
    assert_eq!(snapshots.last().unwrap().next_file_id, 6);
    let data_files = backend
        .data_files_at(TableId(1), SnapshotId(4))
        .await
        .unwrap();
    assert!(
        data_files
            .iter()
            .any(|file| file.data_file_id == DataFileId(4))
    );
    let active_delete_files = backend
        .delete_files_at(TableId(1), SnapshotId(4))
        .await
        .unwrap();
    assert_eq!(
        active_delete_files
            .iter()
            .map(|file| file.delete_file_id.0)
            .collect::<Vec<_>>(),
        vec![5]
    );

    fixture.cleanup().await;
}

#[cfg(feature = "object-store-s3")]
#[tokio::test]
async fn postgres_backend_minio_object_store_read_write() {
    let Some(minio) = MinioTestConfig::from_env() else {
        eprintln!("skipping Postgres+MinIO test: DUCKLAKE_S3_TEST_ENDPOINT is not set");
        return;
    };
    let Some(fixture) = PostgresMinioFixture::try_new(&minio).await else {
        eprintln!("skipping Postgres+MinIO test: {POSTGRES_DSN_ENV} is not set");
        return;
    };

    let backend = Arc::new(PostgresCatalog::with_metadata_schema(
        fixture.dsn(),
        fixture.metadata_schema(),
    ));
    let ctx = SessionContext::new();
    let factory = DuckLakeTableFactory;
    let cmd = fixture.create_table_command(&minio, "numbers_pg_minio");

    let result: datafusion_ducklake_provider::datafusion::error::Result<()> = async {
        let table = factory.create(&ctx.state(), &cmd).await?;
        ctx.register_table("numbers_pg_minio", table)?;

        let rows = query_registered_rows(&ctx, "numbers_pg_minio").await;
        assert_eq!(
            rows,
            vec![(10, "ten".to_string()), (20, "twenty".to_string())]
        );

        ctx.sql("INSERT INTO numbers_pg_minio VALUES (30, 'thirty')")
            .await?
            .collect()
            .await?;
        let appended = backend
            .data_files_at(TableId(1), SnapshotId(3))
            .await
            .map_err(to_external_df_err)?
            .into_iter()
            .find(|file| file.data_file_id == DataFileId(3))
            .expect("appended data file should exist");
        fixture.assert_object_exists(&appended.path).await;

        ctx.sql("DELETE FROM numbers_pg_minio WHERE id = 10")
            .await?
            .collect()
            .await?;
        let delete_file = backend
            .delete_files_at(TableId(1), SnapshotId(4))
            .await
            .map_err(to_external_df_err)?
            .into_iter()
            .find(|file| file.delete_file_id.0 == 4)
            .expect("delete file should exist");
        fixture.assert_object_exists(&delete_file.path).await;

        ctx.sql("UPDATE numbers_pg_minio SET name = 'twenty-one' WHERE id = 20")
            .await?
            .collect()
            .await?;
        let data_files = backend
            .data_files_at(TableId(1), SnapshotId(5))
            .await
            .map_err(to_external_df_err)?;
        let update_file = data_files
            .iter()
            .find(|file| file.data_file_id == DataFileId(5))
            .expect("update data file should exist");
        fixture.assert_object_exists(&update_file.path).await;
        let active_delete_file = backend
            .delete_files_at(TableId(1), SnapshotId(5))
            .await
            .map_err(to_external_df_err)?
            .into_iter()
            .find(|file| file.delete_file_id.0 == 6)
            .expect("merged update delete file should exist");
        fixture.assert_object_exists(&active_delete_file.path).await;

        let rows = query_registered_rows(&ctx, "numbers_pg_minio").await;
        assert_eq!(
            rows,
            vec![(20, "twenty-one".to_string()), (30, "thirty".to_string())]
        );
        Ok(())
    }
    .await;

    fixture.cleanup().await;
    result.unwrap();
}

#[cfg(feature = "object-store-s3")]
#[tokio::test]
async fn postgres_backend_minio_object_store_cleanup_orphan_files() {
    let Some(minio) = MinioTestConfig::from_env() else {
        eprintln!(
            "skipping Postgres+MinIO orphan cleanup test: DUCKLAKE_S3_TEST_ENDPOINT is not set"
        );
        return;
    };
    let Some(fixture) = PostgresMinioFixture::try_new(&minio).await else {
        eprintln!("skipping Postgres+MinIO orphan cleanup test: {POSTGRES_DSN_ENV} is not set");
        return;
    };

    let backend = Arc::new(PostgresCatalog::with_metadata_schema(
        fixture.dsn(),
        fixture.metadata_schema(),
    ));
    let ctx = SessionContext::new();
    let factory = DuckLakeTableFactory;
    let table_ref = "numbers_pg_minio_orphan_cleanup";
    let cmd = fixture.create_table_command(&minio, table_ref);

    let result: datafusion_ducklake_provider::datafusion::error::Result<()> = async {
        let table = factory.create(&ctx.state(), &cmd).await?;
        ctx.register_table(table_ref, table)?;
        fixture.create_maintenance_tables().await;

        fixture
            .store
            .put(
                &fixture.object_path("orphan.parquet"),
                PutPayload::from_static(b"orphan"),
            )
            .await
            .map_err(|err| {
                datafusion_ducklake_provider::datafusion::error::DataFusionError::External(
                    Box::new(err),
                )
            })?;
        fixture
            .store
            .put(
                &fixture.object_path("scheduled.parquet"),
                PutPayload::from_static(b"scheduled"),
            )
            .await
            .map_err(|err| {
                datafusion_ducklake_provider::datafusion::error::DataFusionError::External(
                    Box::new(err),
                )
            })?;
        fixture
            .schedule_file_for_deletion(DataFileId(99), "scheduled.parquet")
            .await;

        let dry_run = cleanup_orphan_files(
            &ctx.state(),
            backend.as_ref(),
            CleanupOldFilesOptions::dry_run_all(),
        )
        .await?;
        assert_eq!(
            dry_run
                .iter()
                .map(|file| file.path.clone())
                .collect::<Vec<_>>(),
            vec![fixture.absolute_path("orphan.parquet")]
        );
        fixture.assert_object_exists("orphan.parquet").await;
        fixture.assert_object_exists("scheduled.parquet").await;
        fixture.assert_object_exists("part-current.parquet").await;

        let cleaned = cleanup_orphan_files(
            &ctx.state(),
            backend.as_ref(),
            CleanupOldFilesOptions::cleanup_all(),
        )
        .await?;
        assert_eq!(
            cleaned
                .iter()
                .map(|file| file.path.clone())
                .collect::<Vec<_>>(),
            vec![fixture.absolute_path("orphan.parquet")]
        );
        fixture.assert_object_missing("orphan.parquet").await;
        fixture.assert_object_exists("scheduled.parquet").await;
        fixture.assert_object_exists("part-current.parquet").await;
        assert_eq!(
            backend
                .files_scheduled_for_deletion()
                .await
                .map_err(to_external_df_err)?
                .len(),
            1
        );
        Ok(())
    }
    .await;

    fixture.cleanup().await;
    result.unwrap();
}

#[cfg(feature = "object-store-s3")]
#[tokio::test]
async fn postgres_backend_minio_object_store_compacts_merge_adjacent_files() {
    let Some(minio) = MinioTestConfig::from_env() else {
        eprintln!("skipping Postgres+MinIO compaction test: DUCKLAKE_S3_TEST_ENDPOINT is not set");
        return;
    };
    let Some(fixture) = PostgresMinioFixture::try_new(&minio).await else {
        eprintln!("skipping Postgres+MinIO compaction test: {POSTGRES_DSN_ENV} is not set");
        return;
    };

    let backend = Arc::new(PostgresCatalog::with_metadata_schema(
        fixture.dsn(),
        fixture.metadata_schema(),
    ));
    let ctx = SessionContext::new();
    let factory = DuckLakeTableFactory;
    let cmd = fixture.create_table_command(&minio, "numbers_pg_minio_compact");

    let result: datafusion_ducklake_provider::datafusion::error::Result<()> = async {
        let table = factory.create(&ctx.state(), &cmd).await?;
        ctx.register_table("numbers_pg_minio_compact", table)?;
        fixture.create_maintenance_tables().await;

        ctx.sql("INSERT INTO numbers_pg_minio_compact VALUES (30, 'thirty')")
            .await?
            .collect()
            .await?;
        let appended = backend
            .data_files_at(TableId(1), SnapshotId(3))
            .await
            .map_err(to_external_df_err)?
            .into_iter()
            .find(|file| file.data_file_id == DataFileId(3))
            .expect("appended data file should exist");
        fixture.assert_object_exists(&appended.path).await;

        let expired = backend
            .expire_snapshots(ExpireSnapshotsOptions::versions(vec![
                SnapshotId(1),
                SnapshotId(2),
            ]))
            .await
            .map_err(to_external_df_err)?;
        assert_eq!(
            expired
                .iter()
                .map(|snapshot| snapshot.snapshot_id)
                .collect::<Vec<_>>(),
            vec![SnapshotId(1), SnapshotId(2)]
        );

        let compaction =
            merge_adjacent_files(&ctx.state(), backend.as_ref(), "main", "numbers").await?;
        let compaction = compaction.expect("active files should be compacted");
        assert_eq!(compaction.files_processed, 2);
        assert_eq!(compaction.files_created, 1);
        assert_eq!(compaction.snapshot, SnapshotId(4));

        let rows = query_registered_rows(&ctx, "numbers_pg_minio_compact").await;
        assert_eq!(
            rows,
            vec![
                (10, "ten".to_string()),
                (20, "twenty".to_string()),
                (30, "thirty".to_string())
            ]
        );

        let active_files = backend
            .data_files_at(TableId(1), SnapshotId(4))
            .await
            .map_err(to_external_df_err)?;
        assert_eq!(active_files.len(), 1);
        let compacted = &active_files[0];
        assert_eq!(compacted.data_file_id, DataFileId(4));
        assert_eq!(compacted.record_count, 3);
        fixture.assert_object_exists(&compacted.path).await;

        let scheduled = backend
            .files_scheduled_for_deletion()
            .await
            .map_err(to_external_df_err)?;
        let mut scheduled_ids = scheduled
            .iter()
            .map(|file| file.data_file_id)
            .collect::<Vec<_>>();
        scheduled_ids.sort_unstable_by_key(|id| id.0);
        assert_eq!(
            scheduled_ids,
            vec![DataFileId(1), DataFileId(2), DataFileId(3)]
        );
        for file in &scheduled {
            fixture.assert_object_exists(&file.path).await;
        }

        let cleaned = cleanup_old_files(
            &ctx.state(),
            backend.as_ref(),
            CleanupOldFilesOptions::cleanup_all(),
        )
        .await?;
        let mut cleaned_ids = cleaned
            .iter()
            .map(|file| file.data_file_id)
            .collect::<Vec<_>>();
        cleaned_ids.sort_unstable_by_key(|id| id.0);
        assert_eq!(cleaned_ids, scheduled_ids);
        for file in &scheduled {
            fixture.assert_object_missing(&file.path).await;
        }
        assert!(
            backend
                .files_scheduled_for_deletion()
                .await
                .map_err(to_external_df_err)?
                .is_empty()
        );

        let snapshots = backend.snapshots().await.map_err(to_external_df_err)?;
        assert_eq!(
            snapshots
                .iter()
                .map(|snapshot| snapshot.snapshot_id)
                .collect::<Vec<_>>(),
            vec![SnapshotId(3), SnapshotId(4)]
        );
        let changes = backend
            .snapshot_changes()
            .await
            .map_err(to_external_df_err)?;
        assert!(
            changes
                .iter()
                .any(|change| change.snapshot_id == SnapshotId(4)
                    && change.changes_made.as_deref() == Some("merge_adjacent:1"))
        );
        Ok(())
    }
    .await;

    fixture.cleanup().await;
    result.unwrap();
}

#[cfg(feature = "object-store-s3")]
#[tokio::test]
async fn postgres_backend_minio_object_store_rewrites_delete_file_source() {
    let Some(minio) = MinioTestConfig::from_env() else {
        eprintln!("skipping Postgres+MinIO rewrite test: DUCKLAKE_S3_TEST_ENDPOINT is not set");
        return;
    };
    let Some(fixture) = PostgresMinioFixture::try_new(&minio).await else {
        eprintln!("skipping Postgres+MinIO rewrite test: {POSTGRES_DSN_ENV} is not set");
        return;
    };

    let backend = Arc::new(PostgresCatalog::with_metadata_schema(
        fixture.dsn(),
        fixture.metadata_schema(),
    ));
    let ctx = SessionContext::new();
    let factory = DuckLakeTableFactory;
    let table_ref = "numbers_pg_minio_rewrite";
    let cmd = fixture.create_table_command(&minio, table_ref);

    let result: datafusion_ducklake_provider::datafusion::error::Result<()> = async {
        let table = factory.create(&ctx.state(), &cmd).await?;
        ctx.register_table(table_ref, table)?;
        fixture.create_maintenance_tables().await;

        ctx.sql(&format!("DELETE FROM {table_ref} WHERE id = 10"))
            .await?
            .collect()
            .await?;
        let delete_file = backend
            .delete_files_at(TableId(1), SnapshotId(3))
            .await
            .map_err(to_external_df_err)?
            .into_iter()
            .find(|file| file.delete_file_id.0 == 3)
            .expect("delete file should exist");
        fixture.assert_object_exists("part-current.parquet").await;
        fixture.assert_object_exists(&delete_file.path).await;

        let rewritten = rewrite_data_files_with_options(
            &ctx.state(),
            backend.as_ref(),
            "main",
            "numbers",
            RewriteDataFilesOptions {
                delete_threshold: 0.0,
            },
        )
        .await?
        .expect("delete-bearing Postgres+MinIO source should be rewritten");
        assert_eq!(rewritten.files_processed, 1);
        assert_eq!(rewritten.files_created, 1);
        assert_eq!(rewritten.snapshot, SnapshotId(4));

        let active_files = backend
            .data_files_at(TableId(1), SnapshotId(4))
            .await
            .map_err(to_external_df_err)?;
        assert_eq!(active_files.len(), 1);
        let replacement = &active_files[0];
        assert_eq!(replacement.record_count, 1);
        assert_ne!(replacement.path, "part-current.parquet");
        fixture.assert_object_exists(&replacement.path).await;
        assert!(
            backend
                .delete_files_at(TableId(1), SnapshotId(4))
                .await
                .map_err(to_external_df_err)?
                .is_empty()
        );
        assert!(
            backend
                .files_scheduled_for_deletion()
                .await
                .map_err(to_external_df_err)?
                .is_empty()
        );
        fixture.assert_object_exists("part-current.parquet").await;
        fixture.assert_object_exists(&delete_file.path).await;
        assert_eq!(
            query_registered_rows(&ctx, table_ref).await,
            vec![(20, "twenty".to_string())]
        );
        Ok(())
    }
    .await;

    fixture.cleanup().await;
    result.unwrap();
}

#[cfg(feature = "object-store-s3")]
#[tokio::test]
async fn postgres_backend_minio_object_store_partitioned_rewrite_merge_cleanup() {
    let Some(minio) = MinioTestConfig::from_env() else {
        eprintln!(
            "skipping Postgres+MinIO partitioned maintenance test: DUCKLAKE_S3_TEST_ENDPOINT is not set"
        );
        return;
    };
    let Some(fixture) = PostgresMinioFixture::try_new(&minio).await else {
        eprintln!(
            "skipping Postgres+MinIO partitioned maintenance test: {POSTGRES_DSN_ENV} is not set"
        );
        return;
    };

    let backend = Arc::new(PostgresCatalog::with_metadata_schema(
        fixture.dsn(),
        fixture.metadata_schema(),
    ));
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_information_schema(true));
    let factory = DuckLakeTableFactory;
    let registration_ref = "numbers_pg_minio_partition_store_registration";
    let registration_cmd = fixture.create_table_command(&minio, registration_ref);

    let result: datafusion_ducklake_provider::datafusion::error::Result<()> = async {
        let table = factory.create(&ctx.state(), &registration_cmd).await?;
        ctx.register_table(registration_ref, table)?;
        fixture.create_maintenance_tables().await;
        fixture.create_partition_tables().await;
        register_ducklake_catalog(&ctx, "lake", Arc::clone(&backend)).await?;

        ctx.sql("CREATE TABLE lake.main.partitioned_numbers (id INT, name VARCHAR)")
            .await?
            .collect()
            .await?;
        ducklake_sql(
            &ctx,
            "ALTER TABLE lake.main.partitioned_numbers SET PARTITIONED BY (id)",
        )
        .await?
        .collect()
        .await?;

        ctx.sql(
            "INSERT INTO lake.main.partitioned_numbers VALUES \
             (1, 'one'), (1, 'two'), (2, 'deux')",
        )
        .await?
        .collect()
        .await?;
        ctx.sql(
            "INSERT INTO lake.main.partitioned_numbers VALUES \
             (1, 'uno'), (2, 'dos'), (3, 'tres')",
        )
        .await?
        .collect()
        .await?;
        ctx.sql(
            "DELETE FROM lake.main.partitioned_numbers \
             WHERE id = 1 AND name = 'one'",
        )
        .await?
        .collect()
        .await?;

        let before_rewrite = plan_table_scan(
            backend.as_ref(),
            "main",
            "partitioned_numbers",
            SnapshotSelector::Latest,
        )
        .await
        .map_err(to_external_df_err)?;
        let table_id = before_rewrite.table.table_id;
        let delete_files = backend
            .delete_files_at(table_id, before_rewrite.snapshot)
            .await
            .map_err(to_external_df_err)?;
        assert_eq!(delete_files.len(), 1);
        fixture
            .assert_object_exists(&format!("partitioned_numbers/{}", delete_files[0].path))
            .await;

        let rewritten = rewrite_data_files_with_options(
            &ctx.state(),
            backend.as_ref(),
            "main",
            "partitioned_numbers",
            RewriteDataFilesOptions {
                delete_threshold: 0.0,
            },
        )
        .await?
        .expect("partitioned Postgres+MinIO delete-bearing source should be rewritten");
        assert_eq!(rewritten.files_processed, 1);
        assert_eq!(rewritten.files_created, 1);
        assert!(
            backend
                .delete_files_at(table_id, rewritten.snapshot)
                .await
                .map_err(to_external_df_err)?
                .is_empty()
        );
        assert_eq!(
            postgres_visible_partition_values(backend.as_ref(), "partitioned_numbers").await?,
            vec![
                Some("1".to_string()),
                Some("2".to_string()),
                Some("3".to_string())
            ]
        );

        let expired = backend
            .expire_snapshots(ExpireSnapshotsOptions::versions(vec![
                SnapshotId(5),
                SnapshotId(6),
                SnapshotId(7),
            ]))
            .await
            .map_err(to_external_df_err)?;
        assert_eq!(
            expired
                .iter()
                .map(|snapshot| snapshot.snapshot_id)
                .collect::<Vec<_>>(),
            vec![SnapshotId(5), SnapshotId(6), SnapshotId(7)]
        );
        let scheduled_after_expire = backend
            .files_scheduled_for_deletion()
            .await
            .map_err(to_external_df_err)?;
        assert!(!scheduled_after_expire.is_empty());
        for file in &scheduled_after_expire {
            fixture.assert_object_exists(&file.path).await;
        }
        let cleaned_after_expire = cleanup_old_files(
            &ctx.state(),
            backend.as_ref(),
            CleanupOldFilesOptions::cleanup_all(),
        )
        .await?;
        assert_eq!(cleaned_after_expire.len(), scheduled_after_expire.len());
        for file in &scheduled_after_expire {
            fixture.assert_object_missing(&file.path).await;
        }

        let compacted = merge_adjacent_files(
            &ctx.state(),
            backend.as_ref(),
            "main",
            "partitioned_numbers",
        )
        .await?
        .expect("partitioned Postgres+MinIO files should compact after rewrite cleanup");
        assert!(compacted.files_processed >= 2);
        assert!(compacted.files_created >= 1);
        assert_eq!(
            postgres_visible_partition_values(backend.as_ref(), "partitioned_numbers").await?,
            vec![
                Some("1".to_string()),
                Some("2".to_string()),
                Some("3".to_string())
            ]
        );

        let scheduled_after_merge = backend
            .files_scheduled_for_deletion()
            .await
            .map_err(to_external_df_err)?;
        assert!(!scheduled_after_merge.is_empty());
        for file in &scheduled_after_merge {
            fixture.assert_object_exists(&file.path).await;
        }
        let cleaned_after_merge = cleanup_old_files(
            &ctx.state(),
            backend.as_ref(),
            CleanupOldFilesOptions::cleanup_all(),
        )
        .await?;
        assert_eq!(cleaned_after_merge.len(), scheduled_after_merge.len());
        for file in &scheduled_after_merge {
            fixture.assert_object_missing(&file.path).await;
        }

        let mut rows = query_registered_rows(&ctx, "lake.main.partitioned_numbers").await;
        rows.sort();
        assert_eq!(
            rows,
            vec![
                (1, "two".to_string()),
                (1, "uno".to_string()),
                (2, "deux".to_string()),
                (2, "dos".to_string()),
                (3, "tres".to_string())
            ]
        );
        Ok(())
    }
    .await;

    fixture.cleanup().await;
    result.unwrap();
}

#[cfg(feature = "object-store-s3")]
#[tokio::test]
async fn postgres_backend_minio_object_store_rewrite_removes_fully_deleted_source() {
    let Some(minio) = MinioTestConfig::from_env() else {
        eprintln!(
            "skipping Postgres+MinIO fully-deleted rewrite test: DUCKLAKE_S3_TEST_ENDPOINT is not set"
        );
        return;
    };
    let Some(fixture) = PostgresMinioFixture::try_new(&minio).await else {
        eprintln!(
            "skipping Postgres+MinIO fully-deleted rewrite test: {POSTGRES_DSN_ENV} is not set"
        );
        return;
    };

    let backend = Arc::new(PostgresCatalog::with_metadata_schema(
        fixture.dsn(),
        fixture.metadata_schema(),
    ));
    let ctx = SessionContext::new();
    let factory = DuckLakeTableFactory;
    let table_ref = "numbers_pg_minio_rewrite_empty";
    let cmd = fixture.create_table_command(&minio, table_ref);

    let result: datafusion_ducklake_provider::datafusion::error::Result<()> = async {
        let table = factory.create(&ctx.state(), &cmd).await?;
        ctx.register_table(table_ref, table)?;
        fixture.create_maintenance_tables().await;

        ctx.sql(&format!("DELETE FROM {table_ref} WHERE id IN (10, 20)"))
            .await?
            .collect()
            .await?;
        let delete_file = backend
            .delete_files_at(TableId(1), SnapshotId(3))
            .await
            .map_err(to_external_df_err)?
            .into_iter()
            .find(|file| file.delete_file_id.0 == 3)
            .expect("delete file should exist");
        fixture.assert_object_exists("part-current.parquet").await;
        fixture.assert_object_exists(&delete_file.path).await;

        let rewritten = rewrite_data_files_with_options(
            &ctx.state(),
            backend.as_ref(),
            "main",
            "numbers",
            RewriteDataFilesOptions {
                delete_threshold: 0.0,
            },
        )
        .await?
        .expect("fully deleted Postgres+MinIO source should be removed from active metadata");
        assert_eq!(rewritten.files_processed, 1);
        assert_eq!(rewritten.files_created, 0);
        assert_eq!(rewritten.snapshot, SnapshotId(4));

        assert!(
            backend
                .data_files_at(TableId(1), SnapshotId(4))
                .await
                .map_err(to_external_df_err)?
                .is_empty()
        );
        assert!(
            backend
                .delete_files_at(TableId(1), SnapshotId(4))
                .await
                .map_err(to_external_df_err)?
                .is_empty()
        );
        assert!(
            backend
                .files_scheduled_for_deletion()
                .await
                .map_err(to_external_df_err)?
                .is_empty()
        );
        fixture.assert_object_exists("part-current.parquet").await;
        fixture.assert_object_exists(&delete_file.path).await;
        assert!(query_registered_rows(&ctx, table_ref).await.is_empty());
        Ok(())
    }
    .await;

    fixture.cleanup().await;
    result.unwrap();
}

#[cfg(feature = "object-store-s3")]
#[tokio::test]
async fn postgres_backend_minio_object_store_partial_merge_cleans_sources() {
    let Some(minio) = MinioTestConfig::from_env() else {
        eprintln!(
            "skipping Postgres+MinIO partial merge cleanup test: DUCKLAKE_S3_TEST_ENDPOINT is not set"
        );
        return;
    };
    let Some(fixture) = PostgresMinioFixture::try_new(&minio).await else {
        eprintln!(
            "skipping Postgres+MinIO partial merge cleanup test: {POSTGRES_DSN_ENV} is not set"
        );
        return;
    };

    let backend = Arc::new(PostgresCatalog::with_metadata_schema(
        fixture.dsn(),
        fixture.metadata_schema(),
    ));
    let ctx = SessionContext::new();
    let factory = DuckLakeTableFactory;
    let table_ref = "numbers_pg_minio_partial_merge";
    let cmd = fixture.create_table_command(&minio, table_ref);

    let result: datafusion_ducklake_provider::datafusion::error::Result<()> = async {
        let table = factory.create(&ctx.state(), &cmd).await?;
        ctx.register_table(table_ref, table)?;
        fixture.create_maintenance_tables().await;

        ctx.sql(&format!("INSERT INTO {table_ref} VALUES (30, 'thirty')"))
            .await?
            .collect()
            .await?;
        ctx.sql(&format!("INSERT INTO {table_ref} VALUES (40, 'forty')"))
            .await?
            .collect()
            .await?;

        let compacted = merge_adjacent_files(&ctx.state(), backend.as_ref(), "main", "numbers")
            .await?
            .expect("retained-history Postgres+MinIO files should compact into a partial file");
        assert_eq!(compacted.files_processed, 3);
        assert_eq!(compacted.files_created, 1);
        assert_eq!(compacted.snapshot, SnapshotId(5));

        let active_files = backend
            .data_files_at(TableId(1), SnapshotId(5))
            .await
            .map_err(to_external_df_err)?;
        assert_eq!(active_files.len(), 1);
        let partial = &active_files[0];
        assert_eq!(partial.validity.begin, SnapshotId(2));
        assert_eq!(partial.record_count, 4);
        assert_eq!(partial.partial_max, Some(SnapshotId(4)));
        fixture.assert_object_exists(&partial.path).await;

        let scheduled = backend
            .files_scheduled_for_deletion()
            .await
            .map_err(to_external_df_err)?;
        assert_eq!(scheduled.len(), 3);
        for file in &scheduled {
            fixture.assert_object_exists(&file.path).await;
        }

        let cleaned = cleanup_old_files(
            &ctx.state(),
            backend.as_ref(),
            CleanupOldFilesOptions::cleanup_all(),
        )
        .await?;
        assert_eq!(cleaned.len(), 3);
        assert!(
            backend
                .files_scheduled_for_deletion()
                .await
                .map_err(to_external_df_err)?
                .is_empty()
        );
        for file in &scheduled {
            fixture.assert_object_missing(&file.path).await;
        }
        fixture.assert_object_exists(&partial.path).await;
        fixture.assert_object_exists("part-old.parquet").await;

        for (version, expected) in [
            (1, vec![(1, "one".to_string()), (2, "two".to_string())]),
            (2, vec![(10, "ten".to_string()), (20, "twenty".to_string())]),
            (
                3,
                vec![
                    (10, "ten".to_string()),
                    (20, "twenty".to_string()),
                    (30, "thirty".to_string()),
                ],
            ),
            (
                4,
                vec![
                    (10, "ten".to_string()),
                    (20, "twenty".to_string()),
                    (30, "thirty".to_string()),
                    (40, "forty".to_string()),
                ],
            ),
            (
                5,
                vec![
                    (10, "ten".to_string()),
                    (20, "twenty".to_string()),
                    (30, "thirty".to_string()),
                    (40, "forty".to_string()),
                ],
            ),
        ] {
            let versioned_ref = format!("{table_ref}_v{version}");
            let versioned_cmd = fixture.create_table_command_with_options(
                &minio,
                &versioned_ref,
                HashMap::from([("snapshot_version".to_string(), version.to_string())]),
            );
            let table = factory.create(&ctx.state(), &versioned_cmd).await?;
            ctx.register_table(&versioned_ref, table)?;
            assert_eq!(query_registered_rows(&ctx, &versioned_ref).await, expected);
        }

        Ok(())
    }
    .await;

    fixture.cleanup().await;
    result.unwrap();
}

#[cfg(feature = "object-store-s3")]
#[tokio::test]
async fn postgres_backend_minio_object_store_expire_cleans_data_and_delete_objects() {
    let Some(minio) = MinioTestConfig::from_env() else {
        eprintln!(
            "skipping Postgres+MinIO expiration cleanup test: DUCKLAKE_S3_TEST_ENDPOINT is not set"
        );
        return;
    };
    let Some(fixture) = PostgresMinioFixture::try_new(&minio).await else {
        eprintln!("skipping Postgres+MinIO expiration cleanup test: {POSTGRES_DSN_ENV} is not set");
        return;
    };

    let backend = Arc::new(PostgresCatalog::with_metadata_schema(
        fixture.dsn(),
        fixture.metadata_schema(),
    ));
    let ctx = SessionContext::new();
    let factory = DuckLakeTableFactory;
    let table_ref = "numbers_pg_minio_expire_cleanup";
    let cmd = fixture.create_table_command(&minio, table_ref);

    let result: datafusion_ducklake_provider::datafusion::error::Result<()> = async {
        let table = factory.create(&ctx.state(), &cmd).await?;
        ctx.register_table(table_ref, table)?;
        fixture.create_maintenance_tables().await;

        ctx.sql(&format!("DELETE FROM {table_ref} WHERE id = 10"))
            .await?
            .collect()
            .await?;
        let delete_file = backend
            .delete_files_at(TableId(1), SnapshotId(3))
            .await
            .map_err(to_external_df_err)?
            .into_iter()
            .find(|file| file.delete_file_id.0 == 3)
            .expect("delete file should exist");
        fixture.assert_object_exists("part-old.parquet").await;
        fixture.assert_object_exists("part-current.parquet").await;
        fixture.assert_object_exists(&delete_file.path).await;

        let truncated = ctx
            .sql(&format!("DELETE FROM {table_ref}"))
            .await?
            .collect()
            .await?;
        assert_dml_count(&truncated, 1);
        assert!(query_registered_rows(&ctx, table_ref).await.is_empty());

        let expired = backend
            .expire_snapshots(ExpireSnapshotsOptions::versions(vec![
                SnapshotId(1),
                SnapshotId(2),
                SnapshotId(3),
            ]))
            .await
            .map_err(to_external_df_err)?;
        assert_eq!(
            expired
                .iter()
                .map(|snapshot| snapshot.snapshot_id)
                .collect::<Vec<_>>(),
            vec![SnapshotId(1), SnapshotId(2), SnapshotId(3)]
        );

        let scheduled = backend
            .files_scheduled_for_deletion()
            .await
            .map_err(to_external_df_err)?;
        let mut scheduled_paths = scheduled
            .iter()
            .map(|file| file.path.clone())
            .collect::<Vec<_>>();
        scheduled_paths.sort();
        assert_eq!(
            scheduled_paths,
            vec![
                delete_file.path.clone(),
                "part-current.parquet".to_string(),
                "part-old.parquet".to_string()
            ]
        );
        for path in &scheduled_paths {
            fixture.assert_object_exists(path).await;
        }

        let cleaned = cleanup_old_files(
            &ctx.state(),
            backend.as_ref(),
            CleanupOldFilesOptions::cleanup_all(),
        )
        .await?;
        assert_eq!(cleaned.len(), 3);
        assert!(
            backend
                .files_scheduled_for_deletion()
                .await
                .map_err(to_external_df_err)?
                .is_empty()
        );
        for path in &scheduled_paths {
            fixture.assert_object_missing(path).await;
        }
        assert!(query_registered_rows(&ctx, table_ref).await.is_empty());
        Ok(())
    }
    .await;

    fixture.cleanup().await;
    result.unwrap();
}

#[cfg(feature = "object-store-s3")]
#[tokio::test]
async fn postgres_backend_minio_object_store_drop_expire_cleans_data_and_delete_objects() {
    let Some(minio) = MinioTestConfig::from_env() else {
        eprintln!(
            "skipping Postgres+MinIO drop-table expiration cleanup test: DUCKLAKE_S3_TEST_ENDPOINT is not set"
        );
        return;
    };
    let Some(fixture) = PostgresMinioFixture::try_new(&minio).await else {
        eprintln!(
            "skipping Postgres+MinIO drop-table expiration cleanup test: {POSTGRES_DSN_ENV} is not set"
        );
        return;
    };

    let backend = Arc::new(PostgresCatalog::with_metadata_schema(
        fixture.dsn(),
        fixture.metadata_schema(),
    ));
    let ctx = SessionContext::new();
    let factory = DuckLakeTableFactory;
    let table_ref = "numbers_pg_minio_drop_expire_cleanup";
    let cmd = fixture.create_table_command(&minio, table_ref);

    let result: datafusion_ducklake_provider::datafusion::error::Result<()> = async {
        register_ducklake_catalog(&ctx, "lake", Arc::clone(&backend)).await?;
        let table = factory.create(&ctx.state(), &cmd).await?;
        ctx.register_table(table_ref, table)?;
        fixture.create_maintenance_tables().await;

        ctx.sql(&format!("DELETE FROM {table_ref} WHERE id = 10"))
            .await?
            .collect()
            .await?;
        let delete_file = backend
            .delete_files_at(TableId(1), SnapshotId(3))
            .await
            .map_err(to_external_df_err)?
            .into_iter()
            .find(|file| file.delete_file_id.0 == 3)
            .expect("delete file should exist");
        fixture.assert_object_exists("part-old.parquet").await;
        fixture.assert_object_exists("part-current.parquet").await;
        fixture.assert_object_exists(&delete_file.path).await;

        ducklake_sql(&ctx, "DROP TABLE lake.main.numbers")
            .await?
            .collect()
            .await?;

        let expired = backend
            .expire_snapshots(ExpireSnapshotsOptions::versions(vec![
                SnapshotId(1),
                SnapshotId(2),
                SnapshotId(3),
            ]))
            .await
            .map_err(to_external_df_err)?;
        assert_eq!(
            expired
                .iter()
                .map(|snapshot| snapshot.snapshot_id)
                .collect::<Vec<_>>(),
            vec![SnapshotId(1), SnapshotId(2), SnapshotId(3)]
        );

        let scheduled = backend
            .files_scheduled_for_deletion()
            .await
            .map_err(to_external_df_err)?;
        let mut scheduled_paths = scheduled
            .iter()
            .map(|file| file.path.clone())
            .collect::<Vec<_>>();
        scheduled_paths.sort();
        assert_eq!(
            scheduled_paths,
            vec![
                delete_file.path.clone(),
                "part-current.parquet".to_string(),
                "part-old.parquet".to_string()
            ]
        );
        for path in &scheduled_paths {
            fixture.assert_object_exists(path).await;
        }

        let cleaned = cleanup_old_files(
            &ctx.state(),
            backend.as_ref(),
            CleanupOldFilesOptions::cleanup_all(),
        )
        .await?;
        assert_eq!(cleaned.len(), 3);
        assert!(
            backend
                .files_scheduled_for_deletion()
                .await
                .map_err(to_external_df_err)?
                .is_empty()
        );
        for path in &scheduled_paths {
            fixture.assert_object_missing(path).await;
        }
        Ok(())
    }
    .await;

    fixture.cleanup().await;
    result.unwrap();
}

async fn query_rows(
    table: Arc<dyn datafusion_ducklake_provider::datafusion::catalog::TableProvider>,
) -> Vec<(i32, String)> {
    let ctx = SessionContext::new();
    ctx.register_table("numbers", table).unwrap();
    query_registered_rows(&ctx, "numbers").await
}

async fn query_registered_rows(ctx: &SessionContext, table: &str) -> Vec<(i32, String)> {
    let batches = ctx
        .sql(&format!("SELECT id, name FROM {table} ORDER BY id"))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let names = string_values(batch.column(1).as_ref());
        for (row, name) in names.into_iter().enumerate() {
            rows.push((ids.value(row), name));
        }
    }
    rows
}

fn assert_ducklake_generated_parquet_path(path: &str) {
    let file_name = path.rsplit('/').next().unwrap_or(path);
    assert!(
        file_name.starts_with("ducklake-") && file_name.ends_with(".parquet"),
        "unexpected generated DuckLake data file path: {path}"
    );
}

async fn query_sql_string_rows(ctx: &SessionContext, sql: &str) -> Vec<Vec<String>> {
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let mut rows = Vec::new();
    for batch in batches {
        let columns = (0..batch.num_columns())
            .map(|column| string_values(batch.column(column).as_ref()))
            .collect::<Vec<_>>();
        for row_idx in 0..batch.num_rows() {
            rows.push(
                columns
                    .iter()
                    .map(|column| column[row_idx].clone())
                    .collect(),
            );
        }
    }
    rows
}

#[cfg(feature = "object-store-s3")]
async fn postgres_visible_partition_values(
    backend: &PostgresCatalog,
    table: &str,
) -> datafusion_ducklake_provider::datafusion::error::Result<Vec<Option<String>>> {
    let plan = plan_table_scan(backend, "main", table, SnapshotSelector::Latest)
        .await
        .map_err(to_external_df_err)?;
    let active_file_ids = plan
        .files
        .iter()
        .map(|file| file.data.data_file_id)
        .collect::<Vec<_>>();
    let mut values = plan
        .partition_values
        .into_iter()
        .filter(|value| active_file_ids.contains(&value.data_file_id))
        .map(|value| value.partition_value)
        .collect::<Vec<_>>();
    values.sort();
    values.dedup();
    Ok(values)
}

async fn ducklake_show_tables(ctx: &SessionContext) -> Vec<String> {
    let batches = ctx
        .sql("SHOW TABLES")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut table_names = Vec::new();
    for batch in batches {
        let catalog_idx = batch.schema().index_of("table_catalog").unwrap();
        let schema_idx = batch.schema().index_of("table_schema").unwrap();
        let table_idx = batch.schema().index_of("table_name").unwrap();
        let catalogs = string_values(batch.column(catalog_idx).as_ref());
        let schemas = string_values(batch.column(schema_idx).as_ref());
        let tables = string_values(batch.column(table_idx).as_ref());
        for ((catalog, schema), table) in catalogs.into_iter().zip(schemas).zip(tables) {
            if catalog == "lake" && schema == "main" {
                table_names.push(table);
            }
        }
    }
    table_names.sort();
    table_names
}

async fn create_postgres_snapshot_changes_table(fixture: &PostgresFixture) {
    let (client, connection) = tokio_postgres::connect(fixture.dsn(), NoTls).await.unwrap();
    tokio::spawn(async move {
        let _ = connection.await;
    });
    let schema = quote_ident(fixture.metadata_schema());
    client
        .batch_execute(&format!(
            r#"
            CREATE TABLE {schema}.ducklake_snapshot_changes(
                snapshot_id BIGINT PRIMARY KEY,
                changes_made TEXT,
                author TEXT,
                commit_message TEXT,
                commit_extra_info TEXT
            );
            "#
        ))
        .await
        .unwrap();
}

async fn add_postgres_late_numbers_table(fixture: &PostgresFixture) {
    let data_dir = fixture._tmp.path().join("data");
    let late_path = data_dir.join("late.parquet");
    write_parquet(&late_path, &[30, 40], &["thirty", "forty"]);
    let file_size = late_path.metadata().unwrap().len() as i64;

    let (client, connection) = tokio_postgres::connect(fixture.dsn(), NoTls).await.unwrap();
    tokio::spawn(async move {
        let _ = connection.await;
    });
    let schema = quote_ident(fixture.metadata_schema());
    client
        .batch_execute(&format!(
            r#"
            INSERT INTO {schema}.ducklake_snapshot VALUES
                (3, TIMESTAMPTZ '2026-01-03 00:00:00+00', 1, 100, 4);
            INSERT INTO {schema}.ducklake_table VALUES
                (2, '33333333-3333-3333-3333-333333333333', 3, NULL, 1, 'late_numbers', NULL, TRUE);
            INSERT INTO {schema}.ducklake_column VALUES
                (1, 3, NULL, 2, 1, 'id', 'int32', NULL, NULL, TRUE, NULL, NULL, NULL),
                (2, 3, NULL, 2, 2, 'name', 'varchar', NULL, NULL, TRUE, NULL, NULL, NULL);
            "#
        ))
        .await
        .unwrap();
    client
        .execute(
            &format!(
                "INSERT INTO {schema}.ducklake_data_file VALUES \
                 (3, 2, 3, NULL, 1, 'late.parquet', TRUE, 'parquet', 2, $1, NULL, 0, NULL, NULL, NULL, NULL)"
            ),
            &[&file_size],
        )
        .await
        .unwrap();
}

async fn add_postgres_numbers_view(fixture: &PostgresFixture) {
    let (client, connection) = tokio_postgres::connect(fixture.dsn(), NoTls).await.unwrap();
    tokio::spawn(async move {
        let _ = connection.await;
    });
    let schema = quote_ident(fixture.metadata_schema());
    client
        .batch_execute(&format!(
            r#"
            CREATE TABLE {schema}.ducklake_snapshot_changes(
                snapshot_id BIGINT PRIMARY KEY,
                changes_made TEXT,
                author TEXT,
                commit_message TEXT,
                commit_extra_info TEXT
            );
            CREATE TABLE IF NOT EXISTS {schema}.ducklake_view(
                view_id BIGINT,
                view_uuid UUID,
                begin_snapshot BIGINT,
                end_snapshot BIGINT,
                schema_id BIGINT,
                view_name TEXT,
                dialect TEXT,
                sql TEXT,
                column_aliases TEXT
            );
            INSERT INTO {schema}.ducklake_view VALUES
                (9, '44444444-4444-4444-4444-444444444444', 2, NULL, 1, 'v_numbers',
                 'duckdb', 'SELECT id, name FROM numbers WHERE id >= 20', 'id,name');
            "#
        ))
        .await
        .unwrap();
}

async fn add_postgres_inlined_numbers_table(fixture: &PostgresFixture) {
    let (client, connection) = tokio_postgres::connect(fixture.dsn(), NoTls).await.unwrap();
    tokio::spawn(async move {
        let _ = connection.await;
    });
    let schema = quote_ident(fixture.metadata_schema());
    client
        .batch_execute(&format!(
            r#"
            INSERT INTO {schema}.ducklake_schema_versions VALUES (2, 1, 2);
            INSERT INTO {schema}.ducklake_table VALUES
                (2, '33333333-3333-3333-3333-333333333333', 2, NULL, 1, 'inline_numbers', NULL, TRUE);
            INSERT INTO {schema}.ducklake_column VALUES
                (101, 2, NULL, 2, 1, 'id', 'int32', NULL, NULL, TRUE, NULL, NULL, NULL),
                (102, 2, NULL, 2, 2, 'name', 'varchar', NULL, NULL, TRUE, NULL, NULL, NULL);
            INSERT INTO {schema}.ducklake_inlined_data_tables VALUES
                (2, 'ducklake_inlined_data_2_1', 1);
            CREATE TABLE {schema}.ducklake_inlined_data_2_1(
                row_id BIGINT,
                begin_snapshot BIGINT,
                end_snapshot BIGINT,
                id INTEGER,
                name BYTEA
            );
            INSERT INTO {schema}.ducklake_inlined_data_2_1 VALUES
                (0, 2, NULL, 7, decode('736576656e', 'hex')),
                (1, 2, NULL, 8, decode('6569676874', 'hex'));
            "#
        ))
        .await
        .unwrap();
}

async fn set_postgres_data_inlining_row_limit(dsn: &str, metadata_schema: &str, limit: i64) {
    let (client, connection) = tokio_postgres::connect(dsn, NoTls).await.unwrap();
    tokio::spawn(async move {
        let _ = connection.await;
    });
    let schema = quote_ident(metadata_schema);
    let updated = client
        .execute(
            &format!(
                "UPDATE {schema}.ducklake_metadata \
                 SET value = $1 \
                 WHERE key = 'data_inlining_row_limit' AND scope IS NULL"
            ),
            &[&limit.to_string()],
        )
        .await
        .unwrap();
    if updated == 0 {
        client
            .execute(
                &format!(
                    "INSERT INTO {schema}.ducklake_metadata(key, value, scope, scope_id) \
                     VALUES ('data_inlining_row_limit', $1, NULL, NULL)"
                ),
                &[&limit.to_string()],
            )
            .await
            .unwrap();
    }
}

async fn postgres_inlined_truncate_counts(fixture: &PostgresFixture) -> (i64, i64, i64) {
    let (client, connection) = tokio_postgres::connect(fixture.dsn(), NoTls).await.unwrap();
    tokio::spawn(async move {
        let _ = connection.await;
    });
    let schema = quote_ident(fixture.metadata_schema());
    let table_name: String = client
        .query_one(
            &format!(
                "SELECT table_name \
                 FROM {schema}.ducklake_inlined_data_tables \
                 WHERE table_id = 2 \
                 ORDER BY schema_version DESC \
                 LIMIT 1"
            ),
            &[],
        )
        .await
        .unwrap()
        .get(0);
    let inlined_table = quote_ident(&table_name);
    let latest_snapshot: i64 = client
        .query_one(
            &format!("SELECT MAX(snapshot_id) FROM {schema}.ducklake_snapshot"),
            &[],
        )
        .await
        .unwrap()
        .get(0);
    let active_rows: i64 = client
        .query_one(
            &format!("SELECT COUNT(*) FROM {schema}.{inlined_table} WHERE end_snapshot IS NULL"),
            &[],
        )
        .await
        .unwrap()
        .get(0);
    let closed_at_latest: i64 = client
        .query_one(
            &format!("SELECT COUNT(*) FROM {schema}.{inlined_table} WHERE end_snapshot = $1"),
            &[&latest_snapshot],
        )
        .await
        .unwrap()
        .get(0);

    (latest_snapshot, active_rows, closed_at_latest)
}

async fn postgres_inlined_source_row_count(fixture: &PostgresFixture) -> i64 {
    let (client, connection) = tokio_postgres::connect(fixture.dsn(), NoTls).await.unwrap();
    tokio::spawn(async move {
        let _ = connection.await;
    });
    let schema = quote_ident(fixture.metadata_schema());
    client
        .query_one(
            &format!("SELECT COUNT(*) FROM {schema}.ducklake_inlined_data_2_1"),
            &[],
        )
        .await
        .unwrap()
        .get(0)
}

fn assert_dml_count(
    batches: &[datafusion_ducklake_provider::datafusion::arrow::record_batch::RecordBatch],
    expected: u64,
) {
    let count = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    assert_eq!(count.value(0), expected);
}

fn string_values(array: &dyn Array) -> Vec<String> {
    if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        (0..array.len())
            .map(|idx| values.value(idx).to_string())
            .collect()
    } else if let Some(values) = array.as_any().downcast_ref::<StringViewArray>() {
        (0..array.len())
            .map(|idx| values.value(idx).to_string())
            .collect()
    } else {
        panic!(
            "expected Utf8 or Utf8View array, found {}",
            array.data_type()
        );
    }
}

struct DuckDbPostgresFixture {
    _tmp: TempDir,
    dsn: String,
    metadata_schema: String,
    data_path: std::path::PathBuf,
}

impl DuckDbPostgresFixture {
    async fn try_new() -> Option<Self> {
        Self::try_new_with_table_sql(
            "CREATE TABLE lake.pg_numbers(id INTEGER, name VARCHAR); \
             INSERT INTO lake.pg_numbers VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma');",
        )
        .await
    }

    async fn try_new_with_delete() -> Option<Self> {
        Self::try_new_with_table_sql(
            "CREATE TABLE lake.pg_numbers(id INTEGER, name VARCHAR); \
             INSERT INTO lake.pg_numbers VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma'); \
             DELETE FROM lake.pg_numbers WHERE id = 2;",
        )
        .await
    }

    async fn try_new_with_update() -> Option<Self> {
        Self::try_new_with_table_sql(
            "CREATE TABLE lake.pg_numbers(id INTEGER, name VARCHAR); \
             INSERT INTO lake.pg_numbers VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma'); \
             UPDATE lake.pg_numbers SET name = CASE \
                 WHEN id = 1 THEN 'alpha-prime' \
                 WHEN id = 3 THEN 'gamma-prime' \
                 ELSE name \
             END WHERE id IN (1, 3);",
        )
        .await
    }

    async fn try_new_inlined() -> Option<Self> {
        Self::try_new_with_table_sql_and_inlining_limit(
            "CREATE TABLE lake.pg_inlined_numbers(id INTEGER, name VARCHAR); \
             INSERT INTO lake.pg_inlined_numbers VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma');",
            10,
        )
        .await
    }

    /// A catalog in the DuckLake 1.0 format, with rows inlined in it.
    async fn try_new_v1_0_inlined() -> Option<Self> {
        Self::try_new_with_attach_options(
            "CREATE TABLE lake.pg_inlined_numbers(id INTEGER, name VARCHAR); \
             INSERT INTO lake.pg_inlined_numbers VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma'); \
             DELETE FROM lake.pg_inlined_numbers WHERE id = 2;",
            10,
            ", DUCKLAKE_VERSION '1.0'",
        )
        .await
    }

    async fn try_new_with_schema_evolution() -> Option<Self> {
        Self::try_new_with_table_sql(
            "CREATE TABLE lake.pg_numbers(id INTEGER, name VARCHAR); \
             INSERT INTO lake.pg_numbers VALUES (1, 'alpha'), (2, 'beta'); \
             ALTER TABLE lake.pg_numbers ADD COLUMN tier VARCHAR DEFAULT 'legacy'; \
             INSERT INTO lake.pg_numbers(id, name, tier) VALUES (3, 'gamma', 'fresh');",
        )
        .await
    }

    async fn try_new_with_table_sql(table_sql: &str) -> Option<Self> {
        Self::try_new_with_table_sql_and_inlining_limit(table_sql, 0).await
    }

    async fn try_new_with_table_sql_and_inlining_limit(
        table_sql: &str,
        data_inlining_row_limit: i64,
    ) -> Option<Self> {
        Self::try_new_with_attach_options(table_sql, data_inlining_row_limit, "").await
    }

    async fn try_new_with_attach_options(
        table_sql: &str,
        data_inlining_row_limit: i64,
        attach_options: &str,
    ) -> Option<Self> {
        let dsn = match std::env::var(POSTGRES_DSN_ENV) {
            Ok(dsn) => dsn,
            Err(_) => return skip_or_require_oracle(&format!("{POSTGRES_DSN_ENV} is not set")),
        };
        let tmp = TempDir::new().ok()?;
        let data_path = tmp.path().join("ducklake-data");
        fs::create_dir(&data_path).ok()?;
        let metadata_schema = unique_schema_name();
        drop_postgres_schema(&dsn, &metadata_schema).await;

        let fixture = Self {
            _tmp: tmp,
            dsn,
            metadata_schema,
            data_path,
        };
        let sql = format!(
            "INSTALL postgres; \
             LOAD postgres; \
             INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:postgres:{}' AS lake (DATA_PATH '{}', METADATA_SCHEMA '{}', DATA_INLINING_ROW_LIMIT {}{attach_options}); \
             {table_sql}",
            escape_sql_literal(&fixture.dsn),
            escape_sql_path(&fixture.data_path),
            escape_sql_literal(&fixture.metadata_schema),
            data_inlining_row_limit,
        );
        if fixture.run_duckdb(&sql).is_none() {
            fixture.cleanup().await;
            return None;
        }
        Some(fixture)
    }

    fn dsn(&self) -> &str {
        &self.dsn
    }

    fn metadata_schema(&self) -> &str {
        &self.metadata_schema
    }

    fn duckdb_query_rows(&self, query: &str) -> Vec<(i32, String)> {
        let sql = format!(
            "LOAD postgres; \
             LOAD ducklake; \
             ATTACH 'ducklake:postgres:{}' AS lake (DATA_PATH '{}', METADATA_SCHEMA '{}'); \
             {query};",
            escape_sql_literal(&self.dsn),
            escape_sql_path(&self.data_path),
            escape_sql_literal(&self.metadata_schema),
        );
        let output = self
            .run_duckdb(&sql)
            .expect("DuckDB/Postgres oracle query should succeed after fixture creation");
        parse_i32_string_rows(&output)
    }

    fn duckdb_query_string_rows(&self, query: &str) -> Vec<Vec<String>> {
        let sql = format!(
            "LOAD postgres; \
             LOAD ducklake; \
             ATTACH 'ducklake:postgres:{}' AS lake (DATA_PATH '{}', METADATA_SCHEMA '{}'); \
             {query};",
            escape_sql_literal(&self.dsn),
            escape_sql_path(&self.data_path),
            escape_sql_literal(&self.metadata_schema),
        );
        let output = self
            .run_duckdb(&sql)
            .expect("DuckDB/Postgres oracle query should succeed after fixture creation");
        output
            .lines()
            .filter(|line| !line.trim().is_empty())
            .map(|line| line.split(',').map(ToString::to_string).collect())
            .collect()
    }

    fn run_duckdb(&self, sql: &str) -> Option<String> {
        let output = match duckdb_oracle_command().args(["-c", sql]).output() {
            Ok(output) => output,
            Err(err) => {
                return skip_or_require_oracle(&format!("duckdb CLI could not be launched: {err}"));
            }
        };
        if !output.status.success() {
            return skip_or_require_oracle(&format!(
                "duckdb command failed: {}",
                String::from_utf8_lossy(&output.stderr)
            ));
        }
        Some(String::from_utf8_lossy(&output.stdout).to_string())
    }

    async fn cleanup(&self) {
        drop_postgres_schema(&self.dsn, &self.metadata_schema).await;
    }
}

struct PostgresFixture {
    _tmp: TempDir,
    dsn: String,
    metadata_schema: String,
}

impl PostgresFixture {
    async fn try_new() -> Option<Self> {
        let dsn = match std::env::var(POSTGRES_DSN_ENV) {
            Ok(dsn) => dsn,
            Err(_) => return skip_or_require_oracle(&format!("{POSTGRES_DSN_ENV} is not set")),
        };
        let tmp = TempDir::new().unwrap();
        let data_dir = tmp.path().join("data");
        fs::create_dir(&data_dir).unwrap();
        let old_path = data_dir.join("part-old.parquet");
        let current_path = data_dir.join("part-current.parquet");
        write_parquet(&old_path, &[1, 2], &["one", "two"]);
        write_parquet(&current_path, &[10, 20], &["ten", "twenty"]);

        let metadata_schema = unique_schema_name();
        let (client, connection) = tokio_postgres::connect(&dsn, NoTls).await.unwrap();
        tokio::spawn(async move {
            let _ = connection.await;
        });
        create_catalog_schema(
            &client,
            &metadata_schema,
            data_dir.to_str().unwrap(),
            old_path.metadata().unwrap().len() as i64,
            current_path.metadata().unwrap().len() as i64,
        )
        .await;

        Some(Self {
            _tmp: tmp,
            dsn,
            metadata_schema,
        })
    }

    fn dsn(&self) -> &str {
        &self.dsn
    }

    fn metadata_schema(&self) -> &str {
        &self.metadata_schema
    }

    async fn cleanup(&self) {
        let Ok((client, connection)) = tokio_postgres::connect(&self.dsn, NoTls).await else {
            return;
        };
        tokio::spawn(async move {
            let _ = connection.await;
        });
        let _ = client
            .batch_execute(&format!(
                "DROP SCHEMA IF EXISTS {} CASCADE",
                quote_ident(&self.metadata_schema)
            ))
            .await;
    }
}

#[cfg(feature = "object-store-s3")]
struct MinioTestConfig {
    endpoint: String,
    bucket: String,
    access_key_id: String,
    secret_access_key: String,
    region: String,
}

#[cfg(feature = "object-store-s3")]
impl MinioTestConfig {
    fn from_env() -> Option<Self> {
        let endpoint = env::var("DUCKLAKE_S3_TEST_ENDPOINT").ok()?;
        Some(Self {
            endpoint,
            bucket: env::var("DUCKLAKE_S3_TEST_BUCKET").unwrap_or_else(|_| "mybucket".into()),
            access_key_id: env::var("DUCKLAKE_S3_TEST_ACCESS_KEY_ID")
                .unwrap_or_else(|_| "admin".into()),
            secret_access_key: env::var("DUCKLAKE_S3_TEST_SECRET_ACCESS_KEY")
                .unwrap_or_else(|_| "password".into()),
            region: env::var("DUCKLAKE_S3_TEST_REGION").unwrap_or_else(|_| "us-east-1".into()),
        })
    }

    fn store_url(&self) -> String {
        format!("s3://{}", self.bucket)
    }

    fn object_store_options(&self) -> Vec<(String, String)> {
        vec![
            ("aws_endpoint".into(), self.endpoint.clone()),
            ("aws_access_key_id".into(), self.access_key_id.clone()),
            (
                "aws_secret_access_key".into(),
                self.secret_access_key.clone(),
            ),
            ("aws_region".into(), self.region.clone()),
            ("aws_allow_http".into(), "true".into()),
            ("aws_virtual_hosted_style_request".into(), "false".into()),
        ]
    }

    fn factory_options(&self) -> HashMap<String, String> {
        self.object_store_options()
            .into_iter()
            .map(|(key, value)| (format!("object_store_config.{key}"), value))
            .collect()
    }
}

#[cfg(feature = "object-store-s3")]
struct PostgresMinioFixture {
    _tmp: TempDir,
    dsn: String,
    metadata_schema: String,
    prefix: String,
    store_url: String,
    store: Box<dyn ObjectStore>,
}

#[cfg(feature = "object-store-s3")]
impl PostgresMinioFixture {
    async fn try_new(minio: &MinioTestConfig) -> Option<Self> {
        let dsn = match std::env::var(POSTGRES_DSN_ENV) {
            Ok(dsn) => dsn,
            Err(_) => return skip_or_require_oracle(&format!("{POSTGRES_DSN_ENV} is not set")),
        };
        let tmp = TempDir::new().ok()?;
        let data_dir = tmp.path().join("data");
        fs::create_dir(&data_dir).ok()?;
        let old_path = data_dir.join("part-old.parquet");
        let current_path = data_dir.join("part-current.parquet");
        write_parquet(&old_path, &[1, 2], &["one", "two"]);
        write_parquet(&current_path, &[10, 20], &["ten", "twenty"]);

        let prefix_counter = UNIQUE_OBJECT_STORE_PREFIX_COUNTER.fetch_add(1, Ordering::Relaxed);
        let prefix = format!(
            "datafusion-ducklake-provider/postgres/{}/{}/{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .ok()?
                .as_nanos(),
            prefix_counter
        );
        let data_path = format!("s3://{}/{prefix}/", minio.bucket);
        let metadata_schema = unique_schema_name();

        let object_store_url = ObjectStoreUrl::parse(minio.store_url()).ok()?;
        let store_options = minio.object_store_options();
        let (store, object_path) = parse_url_opts(
            object_store_url.as_ref(),
            store_options
                .iter()
                .map(|(key, value)| (key.as_str(), value.as_str())),
        )
        .ok()?;
        if !object_path.as_ref().is_empty() {
            return None;
        }

        let (client, connection) = match tokio_postgres::connect(&dsn, NoTls).await {
            Ok(pair) => pair,
            Err(err) => {
                return skip_or_require_oracle(&format!("Postgres connection failed: {err}"));
            }
        };
        tokio::spawn(async move {
            let _ = connection.await;
        });
        create_catalog_schema(
            &client,
            &metadata_schema,
            &data_path,
            old_path.metadata().ok()?.len() as i64,
            current_path.metadata().ok()?.len() as i64,
        )
        .await;

        let fixture = Self {
            _tmp: tmp,
            dsn,
            metadata_schema,
            prefix,
            store_url: minio.store_url(),
            store,
        };
        fixture
            .store
            .put(
                &fixture.object_path("part-old.parquet"),
                PutPayload::from(fs::read(&old_path).ok()?),
            )
            .await
            .ok()?;
        fixture
            .store
            .put(
                &fixture.object_path("part-current.parquet"),
                PutPayload::from(fs::read(&current_path).ok()?),
            )
            .await
            .ok()?;
        Some(fixture)
    }

    fn dsn(&self) -> &str {
        &self.dsn
    }

    fn metadata_schema(&self) -> &str {
        &self.metadata_schema
    }

    fn create_table_command(
        &self,
        minio: &MinioTestConfig,
        table_ref: &str,
    ) -> CreateExternalTable {
        self.create_table_command_with_options(minio, table_ref, HashMap::new())
    }

    fn create_table_command_with_options(
        &self,
        minio: &MinioTestConfig,
        table_ref: &str,
        mut extra_options: HashMap<String, String>,
    ) -> CreateExternalTable {
        let mut options = HashMap::from([
            ("backend".to_string(), "postgres".to_string()),
            (
                "metadata_schema".to_string(),
                self.metadata_schema.to_string(),
            ),
            ("schema".to_string(), "main".to_string()),
            ("table".to_string(), "numbers".to_string()),
            ("object_store_url".to_string(), self.store_url.clone()),
        ]);
        options.extend(minio.factory_options());
        options.extend(extra_options.drain());
        CreateExternalTable::builder(
            TableReference::bare(table_ref),
            self.dsn.clone(),
            "ducklake",
            Arc::new(DFSchema::empty()),
        )
        .with_options(options)
        .build()
    }

    fn object_path(&self, relative_path: &str) -> ObjectStorePath {
        ObjectStorePath::from(format!(
            "{}/{}",
            self.prefix,
            relative_path.trim_start_matches('/')
        ))
    }

    fn absolute_path(&self, relative_path: &str) -> String {
        format!(
            "{}/{}/{}",
            self.store_url.trim_end_matches('/'),
            self.prefix,
            relative_path.trim_start_matches('/')
        )
    }

    async fn assert_object_exists(&self, relative_path: &str) {
        let bytes = self
            .store
            .get(&self.object_path(relative_path))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert!(!bytes.is_empty());
    }

    async fn assert_object_missing(&self, relative_path: &str) {
        let err = self
            .store
            .get(&self.object_path(relative_path))
            .await
            .expect_err("object should have been removed");
        assert!(
            matches!(err, ObjectStoreError::NotFound { .. }),
            "unexpected object-store error for removed object: {err}"
        );
    }

    async fn schedule_file_for_deletion(&self, data_file_id: DataFileId, relative_path: &str) {
        let (client, connection) = tokio_postgres::connect(&self.dsn, NoTls).await.unwrap();
        tokio::spawn(async move {
            let _ = connection.await;
        });
        let schema = quote_ident(&self.metadata_schema);
        client
            .execute(
                &format!(
                    "INSERT INTO {schema}.ducklake_files_scheduled_for_deletion \
                     VALUES ($1, $2, TRUE, TIMESTAMPTZ '2026-01-01 00:00:00+00')"
                ),
                &[&data_file_id.0, &relative_path],
            )
            .await
            .unwrap();
    }

    async fn create_maintenance_tables(&self) {
        let (client, connection) = tokio_postgres::connect(&self.dsn, NoTls).await.unwrap();
        tokio::spawn(async move {
            let _ = connection.await;
        });
        let schema = quote_ident(&self.metadata_schema);
        client
            .batch_execute(&format!(
                r#"
                CREATE TABLE {schema}.ducklake_files_scheduled_for_deletion(
                    data_file_id BIGINT,
                    path TEXT,
                    path_is_relative BOOLEAN,
                    schedule_start TIMESTAMPTZ
                );
                CREATE TABLE {schema}.ducklake_snapshot_changes(
                    snapshot_id BIGINT PRIMARY KEY,
                    changes_made TEXT,
                    author TEXT,
                    commit_message TEXT,
                    commit_extra_info TEXT
                );
                "#
            ))
            .await
            .unwrap();
    }

    async fn create_partition_tables(&self) {
        let (client, connection) = tokio_postgres::connect(&self.dsn, NoTls).await.unwrap();
        tokio::spawn(async move {
            let _ = connection.await;
        });
        let schema = quote_ident(&self.metadata_schema);
        client
            .batch_execute(&format!(
                r#"
                CREATE TABLE IF NOT EXISTS {schema}.ducklake_partition_info(
                    partition_id BIGINT,
                    table_id BIGINT,
                    begin_snapshot BIGINT,
                    end_snapshot BIGINT
                );
                CREATE TABLE IF NOT EXISTS {schema}.ducklake_partition_column(
                    partition_id BIGINT,
                    table_id BIGINT,
                    partition_key_index BIGINT,
                    column_id BIGINT,
                    transform TEXT
                );
                CREATE TABLE IF NOT EXISTS {schema}.ducklake_file_partition_value(
                    data_file_id BIGINT,
                    table_id BIGINT,
                    partition_key_index BIGINT,
                    partition_value TEXT
                );
                "#
            ))
            .await
            .unwrap();
    }

    async fn cleanup(&self) {
        let prefix = ObjectStorePath::from(format!("{}/", self.prefix));
        let mut objects = self.store.list(Some(&prefix));
        while let Some(object) = objects.next().await {
            if let Ok(object) = object {
                let _ = self.store.delete(&object.location).await;
            }
        }
        drop_postgres_schema(&self.dsn, &self.metadata_schema).await;
    }
}

#[cfg(feature = "object-store-s3")]
fn to_external_df_err(
    err: ducklake_storage::StorageError,
) -> datafusion_ducklake_provider::datafusion::error::DataFusionError {
    datafusion_ducklake_provider::datafusion::error::DataFusionError::External(Box::new(err))
}

async fn drop_postgres_schema(dsn: &str, metadata_schema: &str) {
    let Ok((client, connection)) = tokio_postgres::connect(dsn, NoTls).await else {
        return;
    };
    tokio::spawn(async move {
        let _ = connection.await;
    });
    let _ = client
        .batch_execute(&format!(
            "DROP SCHEMA IF EXISTS {} CASCADE",
            quote_ident(metadata_schema)
        ))
        .await;
}

async fn create_catalog_schema(
    client: &Client,
    metadata_schema: &str,
    data_path: &str,
    old_file_size: i64,
    current_file_size: i64,
) {
    let schema = quote_ident(metadata_schema);
    client
        .batch_execute(&format!(
            r#"
            DROP SCHEMA IF EXISTS {schema} CASCADE;
            CREATE SCHEMA {schema};
            CREATE TABLE {schema}.ducklake_metadata(
                key TEXT,
                value TEXT,
                scope TEXT,
                scope_id BIGINT
            );
            CREATE TABLE {schema}.ducklake_snapshot(
                snapshot_id BIGINT PRIMARY KEY,
                snapshot_time TIMESTAMPTZ,
                schema_version BIGINT,
                next_catalog_id BIGINT,
                next_file_id BIGINT
            );
            CREATE TABLE {schema}.ducklake_partition_info(
                partition_id BIGINT, table_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT
            );
            CREATE TABLE {schema}.ducklake_schema_versions(
                begin_snapshot BIGINT,
                schema_version BIGINT,
                table_id BIGINT
            );
            CREATE TABLE {schema}.ducklake_schema(
                schema_id BIGINT PRIMARY KEY,
                schema_uuid UUID,
                begin_snapshot BIGINT,
                end_snapshot BIGINT,
                schema_name TEXT,
                path TEXT,
                path_is_relative BOOLEAN
            );
            CREATE TABLE {schema}.ducklake_table(
                table_id BIGINT PRIMARY KEY,
                table_uuid UUID,
                begin_snapshot BIGINT,
                end_snapshot BIGINT,
                schema_id BIGINT,
                table_name TEXT,
                path TEXT,
                path_is_relative BOOLEAN
            );
            CREATE TABLE {schema}.ducklake_view(
                view_id BIGINT,
                view_uuid UUID,
                begin_snapshot BIGINT,
                end_snapshot BIGINT,
                schema_id BIGINT,
                view_name TEXT,
                dialect TEXT,
                sql TEXT,
                column_aliases TEXT
            );
            CREATE TABLE {schema}.ducklake_column(
                column_id BIGINT,
                begin_snapshot BIGINT,
                end_snapshot BIGINT,
                table_id BIGINT,
                column_order BIGINT,
                column_name TEXT,
                column_type TEXT,
                initial_default TEXT,
                default_value TEXT,
                nulls_allowed BOOLEAN,
                parent_column BIGINT,
                default_value_type TEXT,
                default_value_dialect TEXT
            );
            CREATE TABLE {schema}.ducklake_data_file(
                data_file_id BIGINT PRIMARY KEY,
                table_id BIGINT,
                begin_snapshot BIGINT,
                end_snapshot BIGINT,
                file_order BIGINT,
                path TEXT,
                path_is_relative BOOLEAN,
                file_format TEXT,
                record_count BIGINT,
                file_size_bytes BIGINT,
                footer_size BIGINT,
                row_id_start BIGINT,
                partition_id BIGINT,
                encryption_key TEXT,
                mapping_id BIGINT,
                partial_max BIGINT
            );
            CREATE TABLE {schema}.ducklake_delete_file(
                delete_file_id BIGINT PRIMARY KEY,
                table_id BIGINT,
                begin_snapshot BIGINT,
                end_snapshot BIGINT,
                data_file_id BIGINT,
                path TEXT,
                path_is_relative BOOLEAN,
                format TEXT,
                delete_count BIGINT,
                file_size_bytes BIGINT,
                footer_size BIGINT,
                encryption_key TEXT,
                partial_max BIGINT
            );
            CREATE TABLE {schema}.ducklake_file_column_stats(
                data_file_id BIGINT,
                table_id BIGINT,
                column_id BIGINT,
                column_size_bytes BIGINT,
                value_count BIGINT,
                null_count BIGINT,
                min_value TEXT,
                max_value TEXT,
                contains_nan BOOLEAN,
                extra_stats TEXT
            );
            CREATE TABLE {schema}.ducklake_inlined_data_tables(
                table_id BIGINT,
                table_name TEXT,
                schema_version BIGINT
            );
            "#
        ))
        .await
        .unwrap();

    client
        .execute(
            &format!(
                "INSERT INTO {schema}.ducklake_metadata(key, value, scope, scope_id) VALUES \
                 ('version', '1.0', NULL, NULL), \
                 ('data_path', $1, NULL, NULL), \
                 ('data_inlining_row_limit', '0', NULL, NULL), \
                 ('encrypted', 'false', NULL, NULL)"
            ),
            &[&data_path],
        )
        .await
        .unwrap();
    client
        .batch_execute(&format!(
            r#"
            INSERT INTO {schema}.ducklake_snapshot VALUES
                (1, TIMESTAMPTZ '2026-01-01 00:00:00+00', 1, 100, 3),
                (2, TIMESTAMPTZ '2026-01-02 00:00:00+00', 1, 100, 3);
            INSERT INTO {schema}.ducklake_schema_versions VALUES (1, 1, 1);
            INSERT INTO {schema}.ducklake_schema VALUES
                (1, '11111111-1111-1111-1111-111111111111', 1, NULL, 'main', NULL, TRUE);
            INSERT INTO {schema}.ducklake_table VALUES
                (1, '22222222-2222-2222-2222-222222222222', 1, NULL, 1, 'numbers', NULL, TRUE);
            INSERT INTO {schema}.ducklake_column VALUES
                (1, 1, NULL, 1, 1, 'id', 'int32', NULL, NULL, TRUE, NULL, NULL, NULL),
                (2, 1, NULL, 1, 2, 'name', 'varchar', NULL, NULL, TRUE, NULL, NULL, NULL);
            "#
        ))
        .await
        .unwrap();
    client
        .execute(
            &format!(
                "INSERT INTO {schema}.ducklake_data_file VALUES \
                 (1, 1, 1, 2, 1, 'part-old.parquet', TRUE, 'parquet', 2, $1, NULL, 0, NULL, NULL, NULL, NULL), \
                 (2, 1, 2, NULL, 2, 'part-current.parquet', TRUE, 'parquet', 2, $2, NULL, 0, NULL, NULL, NULL, NULL)"
            ),
            &[&old_file_size, &current_file_size],
        )
        .await
        .unwrap();
}

fn write_parquet(path: &std::path::Path, ids: &[i32], names: &[&str]) {
    let schema = Arc::new(Schema::new(vec![
        field_with_id("id", DataType::Int32, 1),
        field_with_id("name", DataType::Utf8, 2),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(ids.to_vec())),
            Arc::new(StringArray::from(names.to_vec())),
        ],
    )
    .unwrap();

    let file = File::create(path).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

fn field_with_id(name: &str, data_type: DataType, field_id: i64) -> Field {
    Field::new(name, data_type, true).with_metadata(HashMap::from([(
        PARQUET_FIELD_ID_META_KEY.to_string(),
        field_id.to_string(),
    )]))
}

fn unique_schema_name() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let counter = UNIQUE_SCHEMA_COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("ducklake_test_{}_{}_{}", std::process::id(), nanos, counter)
}

fn parse_i32_string_rows(output: &str) -> Vec<(i32, String)> {
    output
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| {
            let mut parts = line.splitn(2, ',');
            let id = parts.next().unwrap().parse().unwrap();
            let name = parts.next().unwrap().to_string();
            (id, name)
        })
        .collect()
}

fn escape_sql_path(path: &std::path::Path) -> String {
    path.display().to_string().replace('\'', "''")
}

fn escape_sql_literal(value: &str) -> String {
    value.replace('\'', "''")
}

fn quote_ident(raw: &str) -> String {
    format!("\"{}\"", raw.replace('"', "\"\""))
}
