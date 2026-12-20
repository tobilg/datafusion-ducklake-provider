#![cfg(feature = "quack")]

use std::collections::HashMap;
use std::fs;
use std::io::{BufRead, BufReader};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use datafusion_ducklake_provider::datafusion::arrow::array::{
    Array, Int32Array, ListArray, MapArray, StringArray, StringViewArray, StructArray, UInt64Array,
};
use datafusion_ducklake_provider::datafusion::catalog::TableProviderFactory;
use datafusion_ducklake_provider::datafusion::common::{DFSchema, TableReference};
use datafusion_ducklake_provider::datafusion::execution::object_store::ObjectStoreUrl;
use datafusion_ducklake_provider::datafusion::logical_expr::CreateExternalTable;
use datafusion_ducklake_provider::datafusion::object_store::{
    ObjectStoreExt, PutPayload, memory::InMemory, path::Path as ObjectStorePath,
};
use datafusion_ducklake_provider::datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_ducklake_provider::{
    DuckLakeCatalog, DuckLakeTableFactory, RewriteDataFilesOptions, cleanup_old_files,
    cleanup_orphan_files, ducklake_sql, flush_inlined_data_for_catalog, merge_adjacent_files,
    register_ducklake_catalog, rewrite_data_files_with_options,
};
use ducklake_catalog::{DataFileId, DeleteFormat, SchemaId, SnapshotId, SnapshotSelector, TableId};
use ducklake_storage::quack::QuackCatalog;
use ducklake_storage::{
    AppendFile, CatalogBackend, CleanupOldFilesOptions, ExpireSnapshotsOptions, plan_table_scan,
};
use tempfile::TempDir;

const QUACK_TOKEN: &str = "asdf";
const QUACK_MEMORY_STORE_URL: &str = "memory://quack-live-lake";
const QUACK_MEMORY_DATA_PATH: &str = "memory://quack-live-lake/";

#[tokio::test]
async fn quack_live_factory_reads_inlined_ducklake_table_when_enabled() {
    if !live_quack_enabled() {
        eprintln!(
            "skipping live Quack provider test; set DUCKLAKE_QUACK_LIVE_TEST=1 to start DuckDB through scripts/start-quack-server.sh"
        );
        return;
    }
    let _quack_live_guard = quack_live_test_lock().lock().await;

    let tempdir = TempDir::new().unwrap();
    let init_sql = tempdir.path().join("quack_provider_fixture.sql");
    fs::write(&init_sql, quack_provider_fixture_sql()).unwrap();

    let port = free_local_port();
    let quack_uri = format!("quack:localhost:{port}");
    let mut server = QuackServer::start(&init_sql, &quack_uri);
    server.wait_ready(&format!("127.0.0.1:{port}"));

    let ctx = SessionContext::new();
    let factory = DuckLakeTableFactory;
    let cmd = CreateExternalTable::builder(
        TableReference::bare("numbers"),
        quack_uri,
        "ducklake",
        Arc::new(DFSchema::empty()),
    )
    .with_options(HashMap::from([
        ("backend".to_string(), "quack".to_string()),
        ("token".to_string(), QUACK_TOKEN.to_string()),
        ("schema".to_string(), "main".to_string()),
        ("table".to_string(), "numbers".to_string()),
    ]))
    .build();

    let table = factory.create(&ctx.state(), &cmd).await.unwrap();
    ctx.register_table("numbers_from_quack", table).unwrap();

    let batches = ctx
        .sql("SELECT * FROM numbers_from_quack ORDER BY id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(batches.len(), 1);
    let ids = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let labels = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(ids.values(), &[1, 2, 3]);
    assert_eq!(labels.value(0), "alpha");
    assert_eq!(labels.value(1), "beta");
    assert_eq!(labels.value(2), "gamma");

    let batches = ctx
        .sql("SELECT label FROM numbers_from_quack WHERE id >= 2 ORDER BY id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let projected = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(projected.value(0), "beta");
    assert_eq!(projected.value(1), "gamma");
}

#[tokio::test]
async fn quack_live_factory_honors_snapshot_version_for_inlined_rows_when_enabled() {
    if !live_quack_enabled() {
        eprintln!(
            "skipping live Quack provider time-travel test; set DUCKLAKE_QUACK_LIVE_TEST=1 to start DuckDB through scripts/start-quack-server.sh"
        );
        return;
    }
    let _quack_live_guard = quack_live_test_lock().lock().await;

    let tempdir = TempDir::new().unwrap();
    let init_sql = tempdir.path().join("quack_versioned_inlined_fixture.sql");
    fs::write(&init_sql, quack_provider_versioned_inlined_fixture_sql()).unwrap();

    let port = free_local_port();
    let quack_uri = format!("quack:localhost:{port}");
    let mut server = QuackServer::start(&init_sql, &quack_uri);
    server.wait_ready(&format!("127.0.0.1:{port}"));

    let ctx = SessionContext::new();
    let factory = DuckLakeTableFactory;
    let latest_cmd = CreateExternalTable::builder(
        TableReference::bare("versioned_latest"),
        quack_uri.clone(),
        "ducklake",
        Arc::new(DFSchema::empty()),
    )
    .with_options(HashMap::from([
        ("backend".to_string(), "quack".to_string()),
        ("token".to_string(), QUACK_TOKEN.to_string()),
        ("schema".to_string(), "main".to_string()),
        ("table".to_string(), "versioned_numbers".to_string()),
    ]))
    .build();
    let latest_table = factory.create(&ctx.state(), &latest_cmd).await.unwrap();
    ctx.register_table("versioned_latest", latest_table)
        .unwrap();

    let version_one_cmd = CreateExternalTable::builder(
        TableReference::bare("versioned_at_one"),
        quack_uri,
        "ducklake",
        Arc::new(DFSchema::empty()),
    )
    .with_options(HashMap::from([
        ("backend".to_string(), "quack".to_string()),
        ("token".to_string(), QUACK_TOKEN.to_string()),
        ("schema".to_string(), "main".to_string()),
        ("table".to_string(), "versioned_numbers".to_string()),
        ("snapshot_version".to_string(), "1".to_string()),
    ]))
    .build();
    let version_one_table = factory
        .create(&ctx.state(), &version_one_cmd)
        .await
        .unwrap();
    ctx.register_table("versioned_at_one", version_one_table)
        .unwrap();

    let batches = ctx
        .sql("SELECT id, label FROM versioned_latest ORDER BY id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let ids = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let labels = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(ids.values(), &[2, 3]);
    assert_eq!(labels.value(0), "two");
    assert_eq!(labels.value(1), "three");

    let batches = ctx
        .sql("SELECT id, label FROM versioned_at_one ORDER BY id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let ids = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let labels = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(ids.values(), &[1, 2]);
    assert_eq!(labels.value(0), "one");
    assert_eq!(labels.value(1), "two-old");
}

#[tokio::test]
async fn quack_live_factory_truncates_inlined_rows_when_enabled() {
    if !live_quack_enabled() {
        eprintln!(
            "skipping live Quack inlined truncate test; set DUCKLAKE_QUACK_LIVE_TEST=1 to start DuckDB through scripts/start-quack-server.sh"
        );
        return;
    }
    let _quack_live_guard = quack_live_test_lock().lock().await;

    let tempdir = TempDir::new().unwrap();
    let init_sql = tempdir.path().join("quack_inlined_truncate_fixture.sql");
    fs::write(&init_sql, quack_provider_fixture_sql()).unwrap();

    let port = free_local_port();
    let quack_uri = format!("quack:localhost:{port}");
    let mut server = QuackServer::start(&init_sql, &quack_uri);
    server.wait_ready(&format!("127.0.0.1:{port}"));

    let ctx = SessionContext::new();
    let factory = DuckLakeTableFactory;
    let latest_cmd = CreateExternalTable::builder(
        TableReference::bare("numbers_latest"),
        quack_uri.clone(),
        "ducklake",
        Arc::new(DFSchema::empty()),
    )
    .with_options(HashMap::from([
        ("backend".to_string(), "quack".to_string()),
        ("token".to_string(), QUACK_TOKEN.to_string()),
        ("schema".to_string(), "main".to_string()),
        ("table".to_string(), "numbers".to_string()),
    ]))
    .build();
    let latest_table = factory.create(&ctx.state(), &latest_cmd).await.unwrap();
    ctx.register_table("numbers_latest", latest_table).unwrap();

    let version_one_cmd = CreateExternalTable::builder(
        TableReference::bare("numbers_at_one"),
        quack_uri.clone(),
        "ducklake",
        Arc::new(DFSchema::empty()),
    )
    .with_options(HashMap::from([
        ("backend".to_string(), "quack".to_string()),
        ("token".to_string(), QUACK_TOKEN.to_string()),
        ("schema".to_string(), "main".to_string()),
        ("table".to_string(), "numbers".to_string()),
        ("snapshot_version".to_string(), "1".to_string()),
    ]))
    .build();
    let version_one_table = factory
        .create(&ctx.state(), &version_one_cmd)
        .await
        .unwrap();
    ctx.register_table("numbers_at_one", version_one_table)
        .unwrap();

    let deleted = ctx
        .sql("DELETE FROM numbers_latest")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_dml_count(&deleted, 3);

    assert_eq!(query_id_label_rows(&ctx, "numbers_latest").await, vec![]);
    assert_eq!(
        query_id_label_rows(&ctx, "numbers_at_one").await,
        vec![
            (1, "alpha".to_string()),
            (2, "beta".to_string()),
            (3, "gamma".to_string())
        ]
    );

    let backend = QuackCatalog::try_new(quack_uri, QUACK_TOKEN).unwrap();
    let snapshots = backend.snapshots().await.unwrap();
    assert_eq!(snapshots.last().unwrap().snapshot_id, SnapshotId(2));
}

#[tokio::test]
async fn quack_live_catalog_provider_refresh_updates_show_tables_listing_when_enabled() {
    if !live_quack_enabled() {
        eprintln!(
            "skipping live Quack catalog refresh test; set DUCKLAKE_QUACK_LIVE_TEST=1 to start DuckDB through scripts/start-quack-server.sh"
        );
        return;
    }
    let _quack_live_guard = quack_live_test_lock().lock().await;

    let tempdir = TempDir::new().unwrap();
    let init_sql = tempdir.path().join("quack_provider_fixture.sql");
    fs::write(&init_sql, quack_provider_fixture_sql()).unwrap();

    let port = free_local_port();
    let quack_uri = format!("quack:localhost:{port}");
    let mut server = QuackServer::start(&init_sql, &quack_uri);
    server.wait_ready(&format!("127.0.0.1:{port}"));

    let ctx = SessionContext::new_with_config(SessionConfig::new().with_information_schema(true));
    let backend = Arc::new(QuackCatalog::try_new(quack_uri, QUACK_TOKEN).unwrap());
    let catalog = Arc::new(DuckLakeCatalog::try_new(backend.clone()).await.unwrap());
    ctx.register_catalog("lake", catalog.clone());

    assert_eq!(
        show_lake_main_tables(&ctx).await,
        vec!["numbers".to_string()]
    );

    backend
        .commit_append_files(vec![quack_refresh_append_file(SnapshotId(1))])
        .await
        .unwrap();
    assert_eq!(
        show_lake_main_tables(&ctx).await,
        vec!["numbers".to_string()]
    );

    catalog.refresh().await.unwrap();
    assert_eq!(
        show_lake_main_tables(&ctx).await,
        vec!["late_numbers".to_string(), "numbers".to_string()]
    );
}

#[tokio::test]
async fn quack_live_catalog_provider_create_drop_table_when_enabled() {
    if !live_quack_enabled() {
        eprintln!(
            "skipping live Quack catalog-provider CREATE/DROP TABLE test; set DUCKLAKE_QUACK_LIVE_TEST=1 to start DuckDB through scripts/start-quack-server.sh"
        );
        return;
    }
    let _quack_live_guard = quack_live_test_lock().lock().await;

    let tempdir = TempDir::new().unwrap();
    let data_path = tempdir.path().join("lake-data");
    let init_sql = tempdir
        .path()
        .join("quack_provider_create_drop_fixture.sql");
    fs::write(&init_sql, quack_provider_append_fixture_sql(&data_path)).unwrap();

    let port = free_local_port();
    let quack_uri = format!("quack:localhost:{port}");
    let mut server = QuackServer::start(&init_sql, &quack_uri);
    server.wait_ready(&format!("127.0.0.1:{port}"));

    let ctx = SessionContext::new_with_config(SessionConfig::new().with_information_schema(true));
    let backend = Arc::new(QuackCatalog::try_new(quack_uri, QUACK_TOKEN).unwrap());
    register_ducklake_catalog(&ctx, "lake", Arc::clone(&backend))
        .await
        .unwrap();

    ctx.sql("CREATE TABLE lake.main.created (id INT NOT NULL, label VARCHAR)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    assert_eq!(
        show_lake_main_tables(&ctx).await,
        vec!["created".to_string(), "numbers".to_string()]
    );
    assert_eq!(
        query_id_label_rows(&ctx, "lake.main.created").await,
        Vec::<(i32, String)>::new()
    );
    let created_tables = backend.tables_at(SchemaId(1), SnapshotId(2)).await.unwrap();
    let created = created_tables
        .iter()
        .find(|table| table.table_name == "created")
        .unwrap();
    assert_eq!(created.table_id, TableId(100));
    assert_eq!(created.validity.begin, SnapshotId(2));
    assert_eq!(created.validity.end, None);

    ctx.sql("DROP TABLE lake.main.created")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    assert_eq!(
        show_lake_main_tables(&ctx).await,
        vec!["numbers".to_string()]
    );
    let snapshots = backend.snapshots().await.unwrap();
    assert_eq!(snapshots.last().unwrap().snapshot_id, SnapshotId(3));
    let historical_tables = backend.tables_at(SchemaId(1), SnapshotId(2)).await.unwrap();
    let dropped = historical_tables
        .iter()
        .find(|table| table.table_name == "created")
        .unwrap();
    assert_eq!(dropped.validity.end, Some(SnapshotId(3)));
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
}

#[tokio::test]
async fn quack_live_catalog_provider_create_drop_schema_when_enabled() {
    if !live_quack_enabled() {
        eprintln!(
            "skipping live Quack catalog-provider CREATE/DROP SCHEMA test; set DUCKLAKE_QUACK_LIVE_TEST=1 to start DuckDB through scripts/start-quack-server.sh"
        );
        return;
    }
    let _quack_live_guard = quack_live_test_lock().lock().await;

    let tempdir = TempDir::new().unwrap();
    let data_path = tempdir.path().join("lake-data");
    let init_sql = tempdir.path().join("quack_provider_schema_fixture.sql");
    fs::write(&init_sql, quack_provider_append_fixture_sql(&data_path)).unwrap();

    let port = free_local_port();
    let quack_uri = format!("quack:localhost:{port}");
    let mut server = QuackServer::start(&init_sql, &quack_uri);
    server.wait_ready(&format!("127.0.0.1:{port}"));

    let ctx = SessionContext::new_with_config(SessionConfig::new().with_information_schema(true));
    let backend = Arc::new(QuackCatalog::try_new(quack_uri, QUACK_TOKEN).unwrap());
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
    let schemas = backend.schemas_at(SnapshotId(2)).await.unwrap();
    let created = schemas
        .iter()
        .find(|schema| schema.schema_name == "analytics")
        .unwrap();
    assert_eq!(created.schema_id, SchemaId(100));
    assert_eq!(created.validity.begin, SnapshotId(2));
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
    let historical = backend.schemas_at(SnapshotId(2)).await.unwrap();
    let dropped = historical
        .iter()
        .find(|schema| schema.schema_name == "analytics")
        .unwrap();
    assert_eq!(dropped.validity.end, Some(SnapshotId(3)));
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
}

#[tokio::test]
async fn quack_live_catalog_provider_drop_schema_cascade_when_enabled() {
    if !live_quack_enabled() {
        eprintln!(
            "skipping live Quack catalog-provider DROP SCHEMA CASCADE test; set DUCKLAKE_QUACK_LIVE_TEST=1 to start DuckDB through scripts/start-quack-server.sh"
        );
        return;
    }
    let _quack_live_guard = quack_live_test_lock().lock().await;

    let tempdir = TempDir::new().unwrap();
    let data_path = tempdir.path().join("lake-data");
    let init_sql = tempdir
        .path()
        .join("quack_provider_schema_cascade_fixture.sql");
    fs::write(&init_sql, quack_provider_append_fixture_sql(&data_path)).unwrap();

    let port = free_local_port();
    let quack_uri = format!("quack:localhost:{port}");
    let mut server = QuackServer::start(&init_sql, &quack_uri);
    server.wait_ready(&format!("127.0.0.1:{port}"));

    let ctx = SessionContext::new_with_config(SessionConfig::new().with_information_schema(true));
    let backend = Arc::new(QuackCatalog::try_new(quack_uri, QUACK_TOKEN).unwrap());
    register_ducklake_catalog(&ctx, "lake", Arc::clone(&backend))
        .await
        .unwrap();

    ctx.sql("CREATE SCHEMA lake.analytics")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    ctx.sql("CREATE TABLE lake.analytics.created (id INT NOT NULL, label VARCHAR)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    ctx.sql(
        "CREATE VIEW lake.analytics.v_created AS \
         SELECT id, label FROM lake.analytics.created",
    )
    .await
    .unwrap()
    .collect()
    .await
    .unwrap();

    let restrict_err = ctx
        .sql("DROP SCHEMA lake.analytics")
        .await
        .unwrap_err()
        .to_string();
    assert!(restrict_err.contains("is not empty"), "{restrict_err}");

    ctx.sql("DROP SCHEMA lake.analytics CASCADE")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert!(ctx.catalog("lake").unwrap().schema("analytics").is_none());

    let historical_schemas = backend.schemas_at(SnapshotId(2)).await.unwrap();
    let schema = historical_schemas
        .iter()
        .find(|schema| schema.schema_name == "analytics")
        .unwrap();
    assert_eq!(schema.validity.end, Some(SnapshotId(5)));
    let historical_tables = backend
        .tables_at(SchemaId(100), SnapshotId(3))
        .await
        .unwrap();
    let table = historical_tables
        .iter()
        .find(|table| table.table_name == "created")
        .unwrap();
    assert_eq!(table.table_id, TableId(101));
    assert_eq!(table.validity.end, Some(SnapshotId(5)));
    let historical_views = backend
        .views_at(SchemaId(100), SnapshotId(4))
        .await
        .unwrap();
    let view = historical_views
        .iter()
        .find(|view| view.view_name == "v_created")
        .unwrap();
    assert_eq!(view.view_id.0, 102);
    assert_eq!(view.validity.end, Some(SnapshotId(5)));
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
}

#[tokio::test]
async fn quack_live_catalog_provider_create_view_when_enabled() {
    if !live_quack_enabled() {
        eprintln!(
            "skipping live Quack catalog-provider CREATE VIEW test; set DUCKLAKE_QUACK_LIVE_TEST=1 to start DuckDB through scripts/start-quack-server.sh"
        );
        return;
    }
    let _quack_live_guard = quack_live_test_lock().lock().await;

    let tempdir = TempDir::new().unwrap();
    let data_path = tempdir.path().join("lake-data");
    let init_sql = tempdir
        .path()
        .join("quack_provider_create_view_fixture.sql");
    fs::write(&init_sql, quack_provider_append_fixture_sql(&data_path)).unwrap();

    let port = free_local_port();
    let quack_uri = format!("quack:localhost:{port}");
    let mut server = QuackServer::start(&init_sql, &quack_uri);
    server.wait_ready(&format!("127.0.0.1:{port}"));

    let ctx = SessionContext::new_with_config(SessionConfig::new().with_information_schema(true));
    let backend = Arc::new(QuackCatalog::try_new(quack_uri, QUACK_TOKEN).unwrap());
    register_ducklake_catalog(&ctx, "lake", Arc::clone(&backend))
        .await
        .unwrap();

    ctx.sql(
        "CREATE VIEW lake.main.v_created AS \
         SELECT id, label FROM lake.main.numbers WHERE id >= 2",
    )
    .await
    .unwrap()
    .collect()
    .await
    .unwrap();

    assert_eq!(
        show_lake_main_tables(&ctx).await,
        vec!["numbers".to_string(), "v_created".to_string()]
    );
    assert_eq!(
        query_id_label_rows(&ctx, "lake.main.v_created").await,
        Vec::<(i32, String)>::new()
    );
    let created_views = backend.views_at(SchemaId(1), SnapshotId(2)).await.unwrap();
    let created = created_views
        .iter()
        .find(|view| view.view_name == "v_created")
        .unwrap();
    assert_eq!(created.view_id.0, 100);
    assert_eq!(created.validity.begin, SnapshotId(2));
    assert_eq!(created.validity.end, None);
    assert_eq!(created.dialect.as_deref(), Some("duckdb"));
    assert_eq!(
        created.sql,
        "SELECT id, label FROM {DUCKLAKE_CATALOG}.numbers WHERE id >= 2"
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
}

#[tokio::test]
async fn quack_live_catalog_provider_drop_view_when_enabled() {
    if !live_quack_enabled() {
        eprintln!(
            "skipping live Quack catalog-provider DROP VIEW test; set DUCKLAKE_QUACK_LIVE_TEST=1 to start DuckDB through scripts/start-quack-server.sh"
        );
        return;
    }
    let _quack_live_guard = quack_live_test_lock().lock().await;

    let tempdir = TempDir::new().unwrap();
    let data_path = tempdir.path().join("lake-data");
    let init_sql = tempdir.path().join("quack_provider_view_fixture.sql");
    fs::write(&init_sql, quack_provider_view_fixture_sql(&data_path)).unwrap();

    let port = free_local_port();
    let quack_uri = format!("quack:localhost:{port}");
    let mut server = QuackServer::start(&init_sql, &quack_uri);
    server.wait_ready(&format!("127.0.0.1:{port}"));

    let ctx = SessionContext::new_with_config(SessionConfig::new().with_information_schema(true));
    let backend = Arc::new(QuackCatalog::try_new(quack_uri, QUACK_TOKEN).unwrap());
    register_ducklake_catalog(&ctx, "lake", Arc::clone(&backend))
        .await
        .unwrap();

    assert_eq!(
        show_lake_main_tables(&ctx).await,
        vec!["numbers".to_string(), "v_numbers".to_string()]
    );
    assert_eq!(
        query_id_label_rows(&ctx, "lake.main.v_numbers").await,
        Vec::<(i32, String)>::new()
    );

    ducklake_sql(&ctx, "DROP VIEW lake.main.v_numbers")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    assert_eq!(
        show_lake_main_tables(&ctx).await,
        vec!["numbers".to_string()]
    );
    let snapshots = backend.snapshots().await.unwrap();
    assert_eq!(snapshots.last().unwrap().snapshot_id, SnapshotId(2));
    let historical_views = backend.views_at(SchemaId(1), SnapshotId(1)).await.unwrap();
    let view = historical_views
        .iter()
        .find(|view| view.view_name == "v_numbers")
        .unwrap();
    assert_eq!(view.validity.end, Some(SnapshotId(2)));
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
}

#[tokio::test]
async fn quack_live_catalog_provider_create_table_as_when_enabled() {
    if !live_quack_enabled() {
        eprintln!(
            "skipping live Quack catalog-provider CTAS test; set DUCKLAKE_QUACK_LIVE_TEST=1 to start DuckDB through scripts/start-quack-server.sh"
        );
        return;
    }
    let _quack_live_guard = quack_live_test_lock().lock().await;

    let tempdir = TempDir::new().unwrap();
    let data_path = tempdir.path().join("lake-data");
    let init_sql = tempdir.path().join("quack_provider_ctas_fixture.sql");
    fs::write(&init_sql, quack_provider_append_fixture_sql(&data_path)).unwrap();

    let port = free_local_port();
    let quack_uri = format!("quack:localhost:{port}");
    let mut server = QuackServer::start(&init_sql, &quack_uri);
    server.wait_ready(&format!("127.0.0.1:{port}"));

    let ctx = SessionContext::new_with_config(SessionConfig::new().with_information_schema(true));
    let backend = Arc::new(QuackCatalog::try_new(quack_uri, QUACK_TOKEN).unwrap());
    register_ducklake_catalog(&ctx, "lake", Arc::clone(&backend))
        .await
        .unwrap();

    ctx.sql(
        "CREATE TABLE lake.main.ctas AS \
         SELECT CAST(6 AS INT) AS id, 'six' AS label \
         UNION ALL \
         SELECT CAST(7 AS INT) AS id, 'seven' AS label",
    )
    .await
    .unwrap()
    .collect()
    .await
    .unwrap();

    assert_eq!(
        show_lake_main_tables(&ctx).await,
        vec!["ctas".to_string(), "numbers".to_string()]
    );
    assert_eq!(
        query_id_label_rows(&ctx, "lake.main.ctas").await,
        vec![(6, "six".to_string()), (7, "seven".to_string())]
    );

    let snapshots = backend.snapshots().await.unwrap();
    let latest = snapshots.last().unwrap();
    assert_eq!(latest.snapshot_id, SnapshotId(2));
    assert_eq!(latest.next_catalog_id, 101);
    assert_eq!(latest.next_file_id, 11);
    let data_files = backend
        .data_files_at(TableId(100), SnapshotId(2))
        .await
        .unwrap();
    assert_eq!(data_files.len(), 1);
    assert_eq!(data_files[0].data_file_id, DataFileId(10));
    assert_eq!(data_files[0].record_count, 2);
    assert_eq!(data_files[0].row_id_start, Some(0));
    assert!(data_path.join("main/ctas").exists());
}

/// A Quack catalog inlines variants in a native VARIANT column, written and
/// read through the Parquet Variant encoding, and commits the shredded stats
/// of variant data files.
#[cfg(feature = "variant")]
#[tokio::test]
async fn quack_live_catalog_provider_writes_variant_values_when_enabled() {
    if !live_quack_enabled() {
        eprintln!(
            "skipping live Quack variant test; set DUCKLAKE_QUACK_LIVE_TEST=1 to start DuckDB through scripts/start-quack-server.sh"
        );
        return;
    }
    let _quack_live_guard = quack_live_test_lock().lock().await;

    let tempdir = TempDir::new().unwrap();
    let data_path = tempdir.path().join("lake-data");
    let init_sql = tempdir.path().join("quack_provider_variant_fixture.sql");
    let fixture = quack_provider_append_fixture_sql(&data_path).replace(
        "('data_inlining_row_limit', '0', NULL, NULL)",
        "('data_inlining_row_limit', '10', NULL, NULL)",
    ) + "
CREATE TABLE ducklake_file_variant_stats(
  data_file_id BIGINT,
  table_id BIGINT,
  column_id BIGINT,
  variant_path VARCHAR,
  shredded_type VARCHAR,
  column_size_bytes BIGINT,
  value_count BIGINT,
  null_count BIGINT,
  min_value VARCHAR,
  max_value VARCHAR,
  contains_nan BOOLEAN,
  extra_stats VARCHAR
);
";
    fs::write(&init_sql, fixture).unwrap();

    let port = free_local_port();
    let quack_uri = format!("quack:localhost:{port}");
    let mut server = QuackServer::start(&init_sql, &quack_uri);
    server.wait_ready(&format!("127.0.0.1:{port}"));

    let mut ctx = SessionContext::new();
    datafusion_ducklake_provider::register_ducklake_variant_support(&mut ctx).unwrap();
    let backend = Arc::new(QuackCatalog::try_new(quack_uri, QUACK_TOKEN).unwrap());
    register_ducklake_catalog(&ctx, "lake", Arc::clone(&backend))
        .await
        .unwrap();
    let run = |sql: &'static str| {
        let ctx = ctx.clone();
        async move {
            ctx.sql(sql)
                .await
                .unwrap_or_else(|err| panic!("{sql}: {err}"))
                .collect()
                .await
                .unwrap_or_else(|err| panic!("{sql}: {err}"))
        }
    };
    run("CREATE TABLE lake.main.vars (id INT, v VARIANT)").await;
    run("INSERT INTO lake.main.vars VALUES \
         (1, parse_json('{\"a\": [1, \"two\"]}')), (2, NULL)")
    .await;
    run("INSERT INTO lake.main.vars \
         SELECT CAST(value AS INT), parse_json('{\"n\": ' || value || '}') \
         FROM generate_series(10, 29)")
    .await;

    let batches = run(
        "SELECT CAST(id AS VARCHAR) || '|' || coalesce(to_json(v), '') FROM lake.main.vars \
             WHERE id < 12 ORDER BY id",
    )
    .await;
    let rows = batches
        .iter()
        .flat_map(|batch| string_values(batch.column(0).as_ref()))
        .collect::<Vec<_>>();
    assert_eq!(
        rows,
        [
            "1|{\"a\":[1,\"two\"]}",
            "2|",
            "10|{\"n\":10}",
            "11|{\"n\":11}"
        ]
    );

    // The two inlined rows stay in the catalog; the twenty others form one
    // data file whose shredded path has stats.
    let latest = backend.snapshots().await.unwrap().last().unwrap().clone();
    let table_id = TableId(100);
    let files = backend
        .data_files_at(table_id, latest.snapshot_id)
        .await
        .unwrap();
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].record_count, 20);
    let stats = backend.file_variant_stats(table_id).await.unwrap();
    let stats = stats
        .iter()
        .map(|stats| {
            format!(
                "{}|{}|{:?}|{:?}",
                stats.variant_path, stats.shredded_type, stats.min_value, stats.max_value
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(stats, ["\"n\"|int8|Some(\"10\")|Some(\"29\")"]);

    // Variants inside lists, structs and maps are inlined too; a data file
    // could not hold them.
    run("CREATE TABLE lake.main.nested \
         (id INT, l VARIANT[], s STRUCT<v VARIANT, n INT>, m MAP(VARCHAR, VARIANT))")
    .await;
    run("INSERT INTO lake.main.nested VALUES \
         (1, make_array(parse_json('1'), parse_json('\"it''s \\\\ é\"'), NULL), \
             named_struct('v', parse_json('{\"k\": [1, 2]}'), 'n', 1), \
             map(['a'], [parse_json('true')])), \
         (2, NULL, NULL, NULL)")
    .await;
    let batches = run(
        "SELECT CAST(id AS VARCHAR) || '|' || coalesce(to_json(l[2]), '') || '|' || \
             coalesce(to_json(s['v']), '') || '|' || coalesce(to_json(m['a']), '') || '|' || \
             coalesce(CAST(cardinality(l) AS VARCHAR), '') \
         FROM lake.main.nested ORDER BY id",
    )
    .await;
    let rows = batches
        .iter()
        .flat_map(|batch| string_values(batch.column(0).as_ref()))
        .collect::<Vec<_>>();
    assert_eq!(rows, ["1|\"it's \\\\ é\"|{\"k\":[1,2]}|true|3", "2||||"]);
}

#[tokio::test]
async fn quack_live_factory_appends_deletes_and_updates_parquet_rows_when_enabled() {
    if !live_quack_enabled() {
        eprintln!(
            "skipping live Quack provider append test; set DUCKLAKE_QUACK_LIVE_TEST=1 to start DuckDB through scripts/start-quack-server.sh"
        );
        return;
    }
    let _quack_live_guard = quack_live_test_lock().lock().await;

    let tempdir = TempDir::new().unwrap();
    let data_path = tempdir.path().join("lake-data");
    let init_sql = tempdir.path().join("quack_provider_append_fixture.sql");
    fs::write(&init_sql, quack_provider_append_fixture_sql(&data_path)).unwrap();

    let port = free_local_port();
    let quack_uri = format!("quack:localhost:{port}");
    let mut server = QuackServer::start(&init_sql, &quack_uri);
    server.wait_ready(&format!("127.0.0.1:{port}"));

    let ctx = SessionContext::new();
    let factory = DuckLakeTableFactory;
    let cmd = CreateExternalTable::builder(
        TableReference::bare("numbers_append"),
        quack_uri,
        "ducklake",
        Arc::new(DFSchema::empty()),
    )
    .with_options(HashMap::from([
        ("backend".to_string(), "quack".to_string()),
        ("token".to_string(), QUACK_TOKEN.to_string()),
        ("schema".to_string(), "main".to_string()),
        ("table".to_string(), "numbers".to_string()),
    ]))
    .build();

    let table = factory.create(&ctx.state(), &cmd).await.unwrap();
    ctx.register_table("numbers_append", table).unwrap();

    ctx.sql("INSERT INTO numbers_append VALUES (4, 'delta'), (5, 'epsilon')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let batches = ctx
        .sql("SELECT id, label FROM numbers_append ORDER BY id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(batches.len(), 1);
    let ids = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let labels = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(ids.values(), &[4, 5]);
    assert_eq!(labels.value(0), "delta");
    assert_eq!(labels.value(1), "epsilon");
    assert!(data_path.join("main/numbers").exists());

    ctx.sql("DELETE FROM numbers_append WHERE id = 4")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let batches = ctx
        .sql("SELECT id, label FROM numbers_append ORDER BY id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(batches.len(), 1);
    let ids = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let labels = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(ids.values(), &[5]);
    assert_eq!(labels.value(0), "epsilon");

    ctx.sql("UPDATE numbers_append SET label = 'zeta' WHERE id = 5")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let batches = ctx
        .sql("SELECT id, label FROM numbers_append ORDER BY id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(batches.len(), 1);
    let ids = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let labels = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(ids.values(), &[5]);
    assert_eq!(labels.value(0), "zeta");
}

#[tokio::test]
async fn quack_live_factory_appends_and_updates_inlined_rows_when_enabled() {
    if !live_quack_enabled() {
        eprintln!(
            "skipping live Quack provider inlined append/update test; set DUCKLAKE_QUACK_LIVE_TEST=1 to start DuckDB through scripts/start-quack-server.sh"
        );
        return;
    }
    let _quack_live_guard = quack_live_test_lock().lock().await;

    let tempdir = TempDir::new().unwrap();
    let data_path = tempdir.path().join("lake-data");
    let init_sql = tempdir
        .path()
        .join("quack_provider_inlined_append_fixture.sql");
    fs::write(
        &init_sql,
        quack_provider_inlined_append_fixture_sql(&data_path),
    )
    .unwrap();

    let port = free_local_port();
    let quack_uri = format!("quack:localhost:{port}");
    let mut server = QuackServer::start(&init_sql, &quack_uri);
    server.wait_ready(&format!("127.0.0.1:{port}"));

    let ctx = SessionContext::new();
    let factory = DuckLakeTableFactory;
    let cmd = CreateExternalTable::builder(
        TableReference::bare("numbers_inline_append"),
        quack_uri.clone(),
        "ducklake",
        Arc::new(DFSchema::empty()),
    )
    .with_options(HashMap::from([
        ("backend".to_string(), "quack".to_string()),
        ("token".to_string(), QUACK_TOKEN.to_string()),
        ("schema".to_string(), "main".to_string()),
        ("table".to_string(), "numbers".to_string()),
    ]))
    .build();

    let table = factory.create(&ctx.state(), &cmd).await.unwrap();
    ctx.register_table("numbers_inline_append", table).unwrap();
    let backend = QuackCatalog::try_new(quack_uri, QUACK_TOKEN).unwrap();

    ctx.sql("INSERT INTO numbers_inline_append VALUES (4, 'delta'), (5, 'epsilon')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        query_id_label_rows(&ctx, "numbers_inline_append").await,
        vec![(4, "delta".to_string()), (5, "epsilon".to_string())]
    );
    let snapshots = backend.snapshots().await.unwrap();
    assert_eq!(snapshots.last().unwrap().snapshot_id, SnapshotId(2));
    assert_eq!(snapshots.last().unwrap().next_file_id, 11);
    assert!(
        backend
            .data_files_at(TableId(1), SnapshotId(2))
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        backend.inlined_tables(TableId(1), 1).await.unwrap().len(),
        1
    );
    let table_stats = backend.table_stats(TableId(1)).await.unwrap().unwrap();
    assert_eq!(table_stats.record_count, 2);
    assert_eq!(table_stats.next_row_id, 2);

    ctx.sql("UPDATE numbers_inline_append SET label = 'zeta' WHERE id = 5")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        query_id_label_rows(&ctx, "numbers_inline_append").await,
        vec![(4, "delta".to_string()), (5, "zeta".to_string())]
    );
    let snapshots = backend.snapshots().await.unwrap();
    assert_eq!(snapshots.last().unwrap().snapshot_id, SnapshotId(3));
    assert_eq!(snapshots.last().unwrap().next_file_id, 12);
    assert!(
        backend
            .data_files_at(TableId(1), SnapshotId(3))
            .await
            .unwrap()
            .is_empty()
    );
    let table_stats = backend.table_stats(TableId(1)).await.unwrap().unwrap();
    assert_eq!(table_stats.record_count, 2);
    assert_eq!(table_stats.next_row_id, 2);
}

#[tokio::test]
async fn quack_live_factory_flushes_inlined_rows_when_enabled() {
    if !live_quack_enabled() {
        eprintln!(
            "skipping live Quack provider flush-inlined-data test; set DUCKLAKE_QUACK_LIVE_TEST=1 to start DuckDB through scripts/start-quack-server.sh"
        );
        return;
    }
    let _quack_live_guard = quack_live_test_lock().lock().await;

    let tempdir = TempDir::new().unwrap();
    let data_path = tempdir.path().join("lake-data");
    let init_sql = tempdir.path().join("quack_provider_flush_fixture.sql");
    fs::write(
        &init_sql,
        quack_provider_inlined_append_fixture_sql(&data_path),
    )
    .unwrap();

    let port = free_local_port();
    let quack_uri = format!("quack:localhost:{port}");
    let mut server = QuackServer::start(&init_sql, &quack_uri);
    server.wait_ready(&format!("127.0.0.1:{port}"));

    let ctx = SessionContext::new();
    let factory = DuckLakeTableFactory;
    let cmd = CreateExternalTable::builder(
        TableReference::bare("numbers_inline_flush"),
        quack_uri.clone(),
        "ducklake",
        Arc::new(DFSchema::empty()),
    )
    .with_options(HashMap::from([
        ("backend".to_string(), "quack".to_string()),
        ("token".to_string(), QUACK_TOKEN.to_string()),
        ("schema".to_string(), "main".to_string()),
        ("table".to_string(), "numbers".to_string()),
    ]))
    .build();

    let table = factory.create(&ctx.state(), &cmd).await.unwrap();
    ctx.register_table("numbers_inline_flush", table).unwrap();
    let backend = QuackCatalog::try_new(quack_uri, QUACK_TOKEN).unwrap();

    ctx.sql("INSERT INTO numbers_inline_flush VALUES (4, 'delta'), (5, 'epsilon')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        query_id_label_rows(&ctx, "numbers_inline_flush").await,
        vec![(4, "delta".to_string()), (5, "epsilon".to_string())]
    );
    assert!(
        backend
            .data_files_at(TableId(1), SnapshotId(2))
            .await
            .unwrap()
            .is_empty()
    );

    let flushed =
        flush_inlined_data_for_catalog(&ctx.state(), &backend, Some("main"), Some("numbers"))
            .await
            .unwrap();
    assert_eq!(flushed.len(), 1);
    assert_eq!(flushed[0].schema_name, "main");
    assert_eq!(flushed[0].table_name, "numbers");
    assert_eq!(flushed[0].rows_flushed, 2);
    assert_eq!(flushed[0].files_created, 1);
    assert_eq!(flushed[0].snapshot, SnapshotId(3));

    let files = backend
        .data_files_at(TableId(1), SnapshotId(3))
        .await
        .unwrap();
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].data_file_id, DataFileId(11));
    assert_eq!(files[0].record_count, 2);
    assert_eq!(files[0].validity.begin, SnapshotId(2));
    assert_eq!(files[0].partial_max, None);
    assert!(data_path.join("main/numbers").exists());
    let table_stats = backend.table_stats(TableId(1)).await.unwrap().unwrap();
    assert_eq!(table_stats.record_count, 2);
    assert_eq!(table_stats.next_row_id, 2);
    assert!(table_stats.file_size_bytes > 0);

    assert_eq!(
        query_id_label_rows(&ctx, "numbers_inline_flush").await,
        vec![(4, "delta".to_string()), (5, "epsilon".to_string())]
    );
}

#[tokio::test]
async fn quack_live_factory_flushes_inlined_file_deletions_when_enabled() {
    if !live_quack_enabled() {
        eprintln!(
            "skipping live Quack provider flush-inlined-delete test; set DUCKLAKE_QUACK_LIVE_TEST=1 to start DuckDB through scripts/start-quack-server.sh"
        );
        return;
    }
    let _quack_live_guard = quack_live_test_lock().lock().await;

    let tempdir = TempDir::new().unwrap();
    let data_path = tempdir.path().join("lake-data");
    let init_sql = tempdir
        .path()
        .join("quack_provider_flush_delete_fixture.sql");
    fs::write(
        &init_sql,
        quack_provider_inlined_append_fixture_sql(&data_path),
    )
    .unwrap();

    let port = free_local_port();
    let quack_uri = format!("quack:localhost:{port}");
    let mut server = QuackServer::start(&init_sql, &quack_uri);
    server.wait_ready(&format!("127.0.0.1:{port}"));

    let ctx = SessionContext::new();
    let factory = DuckLakeTableFactory;
    let latest_cmd = CreateExternalTable::builder(
        TableReference::bare("numbers_inline_delete_flush"),
        quack_uri.clone(),
        "ducklake",
        Arc::new(DFSchema::empty()),
    )
    .with_options(HashMap::from([
        ("backend".to_string(), "quack".to_string()),
        ("token".to_string(), QUACK_TOKEN.to_string()),
        ("schema".to_string(), "main".to_string()),
        ("table".to_string(), "numbers".to_string()),
    ]))
    .build();

    let latest_table = factory.create(&ctx.state(), &latest_cmd).await.unwrap();
    ctx.register_table("numbers_inline_delete_flush", latest_table)
        .unwrap();
    let backend = QuackCatalog::try_new(quack_uri.clone(), QUACK_TOKEN).unwrap();

    let inserted = ctx
        .sql(
            "INSERT INTO numbers_inline_delete_flush VALUES \
             (1, 'alpha'), (2, 'beta'), (3, 'gamma'), (4, 'delta')",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_dml_count(&inserted, 4);
    assert_eq!(
        query_id_label_rows(&ctx, "numbers_inline_delete_flush").await,
        vec![
            (1, "alpha".to_string()),
            (2, "beta".to_string()),
            (3, "gamma".to_string()),
            (4, "delta".to_string())
        ]
    );

    let flushed_inserts =
        flush_inlined_data_for_catalog(&ctx.state(), &backend, Some("main"), Some("numbers"))
            .await
            .unwrap();
    assert_eq!(flushed_inserts.len(), 1);
    assert_eq!(flushed_inserts[0].rows_flushed, 4);
    assert_eq!(flushed_inserts[0].files_created, 1);
    assert_eq!(flushed_inserts[0].snapshot, SnapshotId(3));

    let data_files = backend
        .data_files_at(TableId(1), SnapshotId(3))
        .await
        .unwrap();
    assert_eq!(data_files.len(), 1);
    assert_eq!(data_files[0].record_count, 4);
    assert_eq!(data_files[0].validity.begin, SnapshotId(2));
    let data_file_id = data_files[0].data_file_id;

    let pre_delete_cmd = CreateExternalTable::builder(
        TableReference::bare("numbers_inline_delete_flush_v3"),
        quack_uri,
        "ducklake",
        Arc::new(DFSchema::empty()),
    )
    .with_options(HashMap::from([
        ("backend".to_string(), "quack".to_string()),
        ("token".to_string(), QUACK_TOKEN.to_string()),
        ("schema".to_string(), "main".to_string()),
        ("table".to_string(), "numbers".to_string()),
        ("snapshot_version".to_string(), "3".to_string()),
    ]))
    .build();
    let pre_delete_table = factory.create(&ctx.state(), &pre_delete_cmd).await.unwrap();
    ctx.register_table("numbers_inline_delete_flush_v3", pre_delete_table)
        .unwrap();

    let deleted = ctx
        .sql("DELETE FROM numbers_inline_delete_flush WHERE id = 2 OR id = 4")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_dml_count(&deleted, 2);
    assert_eq!(
        query_id_label_rows(&ctx, "numbers_inline_delete_flush").await,
        vec![(1, "alpha".to_string()), (3, "gamma".to_string())]
    );
    assert_eq!(
        query_id_label_rows(&ctx, "numbers_inline_delete_flush_v3").await,
        vec![
            (1, "alpha".to_string()),
            (2, "beta".to_string()),
            (3, "gamma".to_string()),
            (4, "delta".to_string())
        ]
    );

    let inlined_deletions = backend
        .inlined_file_deletions_at(TableId(1), SnapshotId(4))
        .await
        .unwrap();
    assert_eq!(inlined_deletions.len(), 2);
    assert_eq!(
        inlined_deletions
            .iter()
            .map(|deletion| (
                deletion.data_file_id,
                deletion.row_id,
                deletion.begin_snapshot
            ))
            .collect::<Vec<_>>(),
        vec![
            (data_file_id, 1, SnapshotId(4)),
            (data_file_id, 3, SnapshotId(4))
        ]
    );
    assert!(
        backend
            .delete_files_at(TableId(1), SnapshotId(4))
            .await
            .unwrap()
            .is_empty()
    );

    let flushed_deletes =
        flush_inlined_data_for_catalog(&ctx.state(), &backend, Some("main"), Some("numbers"))
            .await
            .unwrap();
    assert!(
        flushed_deletes.is_empty(),
        "DuckDB-compatible delete-only flush reports no rows_flushed result"
    );
    assert!(
        backend
            .inlined_file_deletions_at(TableId(1), SnapshotId(5))
            .await
            .unwrap()
            .is_empty()
    );

    let delete_files = backend
        .delete_files_at(TableId(1), SnapshotId(5))
        .await
        .unwrap();
    assert_eq!(delete_files.len(), 1);
    assert_eq!(delete_files[0].data_file_id, data_file_id);
    assert_eq!(delete_files[0].validity.begin, SnapshotId(4));
    assert_eq!(delete_files[0].partial_max, Some(SnapshotId(4)));
    assert_eq!(delete_files[0].format, DeleteFormat::Parquet);
    assert_eq!(delete_files[0].delete_count, 2);
    assert!(delete_files[0].file_size_bytes > 0);

    let plan = plan_table_scan(&backend, "main", "numbers", SnapshotSelector::Latest)
        .await
        .unwrap();
    let resolved_delete_paths = plan
        .files
        .iter()
        .filter_map(|file| file.resolved_delete_path.as_deref())
        .collect::<Vec<_>>();
    assert_eq!(resolved_delete_paths.len(), 1);
    assert!(
        Path::new(resolved_delete_paths[0]).exists(),
        "provider flush should create a materialized delete file at {}",
        resolved_delete_paths[0]
    );

    let table_stats = backend.table_stats(TableId(1)).await.unwrap().unwrap();
    assert_eq!(table_stats.record_count, 2);
    assert_eq!(table_stats.next_row_id, 4);
    assert_eq!(
        query_id_label_rows(&ctx, "numbers_inline_delete_flush").await,
        vec![(1, "alpha".to_string()), (3, "gamma".to_string())]
    );
    assert_eq!(
        query_id_label_rows(&ctx, "numbers_inline_delete_flush_v3").await,
        vec![
            (1, "alpha".to_string()),
            (2, "beta".to_string()),
            (3, "gamma".to_string()),
            (4, "delta".to_string())
        ]
    );
}

#[tokio::test]
async fn quack_live_factory_compacts_parquet_rows_when_enabled() {
    if !live_quack_enabled() {
        eprintln!(
            "skipping live Quack provider compaction test; set DUCKLAKE_QUACK_LIVE_TEST=1 to start DuckDB through scripts/start-quack-server.sh"
        );
        return;
    }
    let _quack_live_guard = quack_live_test_lock().lock().await;

    let tempdir = TempDir::new().unwrap();
    let data_path = tempdir.path().join("lake-data");
    let init_sql = tempdir.path().join("quack_provider_compaction_fixture.sql");
    fs::write(&init_sql, quack_provider_append_fixture_sql(&data_path)).unwrap();

    let port = free_local_port();
    let quack_uri = format!("quack:localhost:{port}");
    let mut server = QuackServer::start(&init_sql, &quack_uri);
    server.wait_ready(&format!("127.0.0.1:{port}"));

    let ctx = SessionContext::new();
    let factory = DuckLakeTableFactory;
    let cmd = CreateExternalTable::builder(
        TableReference::bare("numbers_compact"),
        quack_uri.clone(),
        "ducklake",
        Arc::new(DFSchema::empty()),
    )
    .with_options(HashMap::from([
        ("backend".to_string(), "quack".to_string()),
        ("token".to_string(), QUACK_TOKEN.to_string()),
        ("schema".to_string(), "main".to_string()),
        ("table".to_string(), "numbers".to_string()),
    ]))
    .build();

    let table = factory.create(&ctx.state(), &cmd).await.unwrap();
    ctx.register_table("numbers_compact", table).unwrap();

    ctx.sql("INSERT INTO numbers_compact VALUES (4, 'delta')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    ctx.sql("INSERT INTO numbers_compact VALUES (5, 'epsilon')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let backend = QuackCatalog::try_new(quack_uri, QUACK_TOKEN).unwrap();
    let expired = backend
        .expire_snapshots(ExpireSnapshotsOptions::versions(vec![
            SnapshotId(1),
            SnapshotId(2),
        ]))
        .await
        .unwrap();
    assert_eq!(
        expired
            .iter()
            .map(|snapshot| snapshot.snapshot_id)
            .collect::<Vec<_>>(),
        vec![SnapshotId(1), SnapshotId(2)]
    );

    let result = merge_adjacent_files(&ctx.state(), &backend, "main", "numbers")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result.files_processed, 2);
    assert_eq!(result.files_created, 1);
    assert_eq!(result.snapshot, SnapshotId(4));

    let files = backend
        .data_files_at(TableId(1), SnapshotId(4))
        .await
        .unwrap();
    assert_eq!(
        files
            .iter()
            .map(|file| file.data_file_id.0)
            .collect::<Vec<_>>(),
        vec![12]
    );
    let scheduled = backend.files_scheduled_for_deletion().await.unwrap();
    assert_eq!(
        scheduled
            .iter()
            .map(|file| file.data_file_id.0)
            .collect::<Vec<_>>(),
        vec![10, 11]
    );

    let batches = ctx
        .sql("SELECT id, label FROM numbers_compact ORDER BY id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(batches.len(), 1);
    let ids = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let labels = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(ids.values(), &[4, 5]);
    assert_eq!(labels.value(0), "delta");
    assert_eq!(labels.value(1), "epsilon");
}

#[tokio::test]
async fn quack_live_factory_registered_object_store_rewrite_expire_merge_cleanup_when_enabled() {
    if !live_quack_enabled() {
        eprintln!(
            "skipping live Quack registered object-store maintenance test; set DUCKLAKE_QUACK_LIVE_TEST=1 to start DuckDB through scripts/start-quack-server.sh"
        );
        return;
    }
    let _quack_live_guard = quack_live_test_lock().lock().await;

    let tempdir = TempDir::new().unwrap();
    let init_sql = tempdir
        .path()
        .join("quack_provider_memory_object_store_fixture.sql");
    fs::write(
        &init_sql,
        quack_provider_append_fixture_sql(Path::new(QUACK_MEMORY_DATA_PATH)),
    )
    .unwrap();

    let port = free_local_port();
    let quack_uri = format!("quack:localhost:{port}");
    let mut server = QuackServer::start(&init_sql, &quack_uri);
    server.wait_ready(&format!("127.0.0.1:{port}"));

    let store = Arc::new(InMemory::new());
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_information_schema(true));
    register_quack_memory_store(&ctx, Arc::clone(&store));
    let backend = Arc::new(QuackCatalog::try_new(quack_uri, QUACK_TOKEN).unwrap());
    register_ducklake_catalog(&ctx, "lake", Arc::clone(&backend))
        .await
        .unwrap();

    ctx.sql(
        "CREATE TABLE lake.main.quack_memory AS \
         SELECT CAST(1 AS INT) AS id, 'alpha' AS label \
         UNION ALL \
         SELECT CAST(2 AS INT) AS id, 'beta' AS label \
         UNION ALL \
         SELECT CAST(3 AS INT) AS id, 'gamma' AS label",
    )
    .await
    .unwrap()
    .collect()
    .await
    .unwrap();
    assert_eq!(
        query_id_label_rows(&ctx, "lake.main.quack_memory").await,
        vec![
            (1, "alpha".to_string()),
            (2, "beta".to_string()),
            (3, "gamma".to_string())
        ]
    );

    let initial_paths =
        quack_memory_visible_data_file_paths(backend.as_ref(), "quack_memory").await;
    assert_eq!(initial_paths.len(), 1);
    assert_quack_memory_object_exists(store.as_ref(), &initial_paths[0]).await;

    let inserted = ctx
        .sql("INSERT INTO lake.main.quack_memory VALUES (4, 'delta')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_dml_count(&inserted, 1);
    assert_eq!(
        query_id_label_rows(&ctx, "lake.main.quack_memory").await,
        vec![
            (1, "alpha".to_string()),
            (2, "beta".to_string()),
            (3, "gamma".to_string()),
            (4, "delta".to_string())
        ]
    );

    let deleted = ctx
        .sql("DELETE FROM lake.main.quack_memory WHERE id = 2")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_dml_count(&deleted, 1);
    assert_eq!(
        query_id_label_rows(&ctx, "lake.main.quack_memory").await,
        vec![
            (1, "alpha".to_string()),
            (3, "gamma".to_string()),
            (4, "delta".to_string())
        ]
    );

    let delete_paths =
        quack_memory_visible_delete_file_paths(backend.as_ref(), "quack_memory").await;
    assert_eq!(delete_paths.len(), 1);
    assert_quack_memory_object_exists(store.as_ref(), &delete_paths[0]).await;

    let rewritten = rewrite_data_files_with_options(
        &ctx.state(),
        backend.as_ref(),
        "main",
        "quack_memory",
        RewriteDataFilesOptions {
            delete_threshold: 0.0,
        },
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(rewritten.files_processed, 1);
    assert_eq!(rewritten.files_created, 1);
    assert_eq!(
        query_id_label_rows(&ctx, "lake.main.quack_memory").await,
        vec![
            (1, "alpha".to_string()),
            (3, "gamma".to_string()),
            (4, "delta".to_string())
        ]
    );
    assert!(
        quack_memory_visible_delete_file_paths(backend.as_ref(), "quack_memory")
            .await
            .is_empty()
    );

    let rewritten_paths =
        quack_memory_visible_data_file_paths(backend.as_ref(), "quack_memory").await;
    assert_eq!(rewritten_paths.len(), 2);
    for path in &rewritten_paths {
        assert_quack_memory_object_exists(store.as_ref(), path).await;
    }

    let snapshots = backend.snapshots().await.unwrap();
    let latest = quack_latest_snapshot(&snapshots);
    let expired_versions = snapshots
        .iter()
        .map(|snapshot| snapshot.snapshot_id)
        .filter(|snapshot_id| *snapshot_id != latest)
        .collect::<Vec<_>>();
    let expired = backend
        .expire_snapshots(ExpireSnapshotsOptions::versions(expired_versions))
        .await
        .unwrap();
    assert!(!expired.is_empty());

    let scheduled_after_expire = quack_memory_scheduled_paths(backend.as_ref()).await;
    let normalized_delete_path = quack_memory_object_path_string(&delete_paths[0]);
    assert!(
        scheduled_after_expire.contains(&normalized_delete_path),
        "expected expired delete object {normalized_delete_path:?} in cleanup queue: {scheduled_after_expire:?}"
    );

    let orphan_path = "main/quack_memory/orphan.parquet";
    store
        .put(
            &quack_memory_object_path(orphan_path),
            PutPayload::from_static(b"orphan"),
        )
        .await
        .unwrap();
    let orphan_url = format!("{QUACK_MEMORY_STORE_URL}/{orphan_path}");
    let dry_orphans = cleanup_orphan_files(
        &ctx.state(),
        backend.as_ref(),
        CleanupOldFilesOptions::dry_run_all(),
    )
    .await
    .unwrap();
    assert_eq!(
        dry_orphans
            .iter()
            .map(|file| file.path.as_str())
            .collect::<Vec<_>>(),
        vec![orphan_url.as_str()]
    );
    assert_quack_memory_object_exists(store.as_ref(), orphan_path).await;
    assert_quack_memory_object_exists(store.as_ref(), &delete_paths[0]).await;

    let removed_orphans = cleanup_orphan_files(
        &ctx.state(),
        backend.as_ref(),
        CleanupOldFilesOptions::cleanup_all(),
    )
    .await
    .unwrap();
    assert_eq!(
        removed_orphans
            .iter()
            .map(|file| file.path.as_str())
            .collect::<Vec<_>>(),
        vec![orphan_url.as_str()]
    );
    assert_quack_memory_object_missing(store.as_ref(), orphan_path).await;
    assert_quack_memory_object_exists(store.as_ref(), &delete_paths[0]).await;

    let cleaned = cleanup_old_files(
        &ctx.state(),
        backend.as_ref(),
        CleanupOldFilesOptions::cleanup_all(),
    )
    .await
    .unwrap();
    assert!(!cleaned.is_empty());
    for file in &cleaned {
        assert_quack_memory_object_missing(store.as_ref(), &file.path).await;
    }
    for path in &rewritten_paths {
        assert_quack_memory_object_exists(store.as_ref(), path).await;
    }

    let pre_merge_paths =
        quack_memory_visible_data_file_paths(backend.as_ref(), "quack_memory").await;
    assert_eq!(pre_merge_paths.len(), 2);
    let compacted = merge_adjacent_files(&ctx.state(), backend.as_ref(), "main", "quack_memory")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(compacted.files_processed, 2);
    assert_eq!(compacted.files_created, 1);
    assert_eq!(
        query_id_label_rows(&ctx, "lake.main.quack_memory").await,
        vec![
            (1, "alpha".to_string()),
            (3, "gamma".to_string()),
            (4, "delta".to_string())
        ]
    );

    let scheduled_after_merge = quack_memory_scheduled_paths(backend.as_ref()).await;
    for path in &pre_merge_paths {
        let object_path = quack_memory_object_path_string(path);
        assert!(
            scheduled_after_merge.contains(&object_path),
            "expected compacted source object {object_path:?} in cleanup queue: {scheduled_after_merge:?}"
        );
    }

    let cleaned = cleanup_old_files(
        &ctx.state(),
        backend.as_ref(),
        CleanupOldFilesOptions::cleanup_all(),
    )
    .await
    .unwrap();
    assert!(cleaned.len() >= pre_merge_paths.len());
    for path in &pre_merge_paths {
        assert_quack_memory_object_missing(store.as_ref(), path).await;
    }

    let final_paths = quack_memory_visible_data_file_paths(backend.as_ref(), "quack_memory").await;
    assert_eq!(final_paths.len(), 1);
    assert_quack_memory_object_exists(store.as_ref(), &final_paths[0]).await;
    assert_eq!(
        query_id_label_rows(&ctx, "lake.main.quack_memory").await,
        vec![
            (1, "alpha".to_string()),
            (3, "gamma".to_string()),
            (4, "delta".to_string())
        ]
    );
}

#[tokio::test]
async fn quack_live_factory_registered_object_store_partitioned_rewrite_expire_merge_cleanup_when_enabled()
 {
    if !live_quack_enabled() {
        eprintln!(
            "skipping live Quack partitioned registered object-store maintenance test; set DUCKLAKE_QUACK_LIVE_TEST=1 to start DuckDB through scripts/start-quack-server.sh"
        );
        return;
    }
    let _quack_live_guard = quack_live_test_lock().lock().await;

    let tempdir = TempDir::new().unwrap();
    let init_sql = tempdir
        .path()
        .join("quack_provider_partitioned_memory_object_store_fixture.sql");
    fs::write(
        &init_sql,
        quack_provider_append_fixture_sql(Path::new(QUACK_MEMORY_DATA_PATH)),
    )
    .unwrap();

    let port = free_local_port();
    let quack_uri = format!("quack:localhost:{port}");
    let mut server = QuackServer::start(&init_sql, &quack_uri);
    server.wait_ready(&format!("127.0.0.1:{port}"));

    let store = Arc::new(InMemory::new());
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_information_schema(true));
    register_quack_memory_store(&ctx, Arc::clone(&store));
    let backend = Arc::new(QuackCatalog::try_new(quack_uri, QUACK_TOKEN).unwrap());
    register_ducklake_catalog(&ctx, "lake", Arc::clone(&backend))
        .await
        .unwrap();

    ctx.sql("CREATE TABLE lake.main.quack_memory_partitioned (id INT, label VARCHAR)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    ducklake_sql(
        &ctx,
        "ALTER TABLE lake.main.quack_memory_partitioned SET PARTITIONED BY (id)",
    )
    .await
    .unwrap()
    .collect()
    .await
    .unwrap();

    ctx.sql(
        "INSERT INTO lake.main.quack_memory_partitioned VALUES \
         (1, 'one'), (1, 'two'), (2, 'deux')",
    )
    .await
    .unwrap()
    .collect()
    .await
    .unwrap();
    ctx.sql(
        "INSERT INTO lake.main.quack_memory_partitioned VALUES \
         (1, 'uno'), (2, 'dos'), (3, 'tres')",
    )
    .await
    .unwrap()
    .collect()
    .await
    .unwrap();
    let deleted = ctx
        .sql(
            "DELETE FROM lake.main.quack_memory_partitioned \
             WHERE id = 1 AND label = 'one'",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_dml_count(&deleted, 1);

    let delete_paths =
        quack_memory_visible_delete_file_paths(backend.as_ref(), "quack_memory_partitioned").await;
    assert_eq!(delete_paths.len(), 1);
    assert_quack_memory_object_exists(store.as_ref(), &delete_paths[0]).await;

    let rewritten = rewrite_data_files_with_options(
        &ctx.state(),
        backend.as_ref(),
        "main",
        "quack_memory_partitioned",
        RewriteDataFilesOptions {
            delete_threshold: 0.0,
        },
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(rewritten.files_processed, 1);
    assert_eq!(rewritten.files_created, 1);
    assert!(
        quack_memory_visible_delete_file_paths(backend.as_ref(), "quack_memory_partitioned")
            .await
            .is_empty()
    );
    assert_eq!(
        quack_memory_visible_partition_values(backend.as_ref(), "quack_memory_partitioned").await,
        vec![
            Some("1".to_string()),
            Some("2".to_string()),
            Some("3".to_string())
        ]
    );

    let snapshots = backend.snapshots().await.unwrap();
    let latest = quack_latest_snapshot(&snapshots);
    let expired_versions = snapshots
        .iter()
        .map(|snapshot| snapshot.snapshot_id)
        .filter(|snapshot_id| snapshot_id.0 >= 4 && *snapshot_id != latest)
        .collect::<Vec<_>>();
    let expired = backend
        .expire_snapshots(ExpireSnapshotsOptions::versions(expired_versions))
        .await
        .unwrap();
    assert!(!expired.is_empty());

    let scheduled_after_expire = quack_memory_scheduled_paths(backend.as_ref()).await;
    let normalized_delete_path = quack_memory_object_path_string(&delete_paths[0]);
    assert!(
        scheduled_after_expire.contains(&normalized_delete_path),
        "expected expired delete object {normalized_delete_path:?} in cleanup queue: {scheduled_after_expire:?}"
    );
    for path in &scheduled_after_expire {
        assert_quack_memory_object_exists(store.as_ref(), path).await;
    }
    let cleaned = cleanup_old_files(
        &ctx.state(),
        backend.as_ref(),
        CleanupOldFilesOptions::cleanup_all(),
    )
    .await
    .unwrap();
    assert_eq!(cleaned.len(), scheduled_after_expire.len());
    for path in &scheduled_after_expire {
        assert_quack_memory_object_missing(store.as_ref(), path).await;
    }

    let pre_merge_paths =
        quack_memory_visible_data_file_paths(backend.as_ref(), "quack_memory_partitioned").await;
    let compacted = merge_adjacent_files(
        &ctx.state(),
        backend.as_ref(),
        "main",
        "quack_memory_partitioned",
    )
    .await
    .unwrap()
    .unwrap();
    assert!(compacted.files_processed >= 2);
    assert!(compacted.files_created >= 1);

    let final_paths =
        quack_memory_visible_data_file_paths(backend.as_ref(), "quack_memory_partitioned").await;
    assert!(final_paths.len() < pre_merge_paths.len());
    for path in &final_paths {
        assert_quack_memory_object_exists(store.as_ref(), path).await;
    }
    assert_eq!(
        quack_memory_visible_partition_values(backend.as_ref(), "quack_memory_partitioned").await,
        vec![
            Some("1".to_string()),
            Some("2".to_string()),
            Some("3".to_string())
        ]
    );

    let scheduled_after_merge = quack_memory_scheduled_paths(backend.as_ref()).await;
    assert!(!scheduled_after_merge.is_empty());
    for path in &scheduled_after_merge {
        assert_quack_memory_object_exists(store.as_ref(), path).await;
    }
    let cleaned = cleanup_old_files(
        &ctx.state(),
        backend.as_ref(),
        CleanupOldFilesOptions::cleanup_all(),
    )
    .await
    .unwrap();
    assert_eq!(cleaned.len(), scheduled_after_merge.len());
    for path in &scheduled_after_merge {
        assert_quack_memory_object_missing(store.as_ref(), path).await;
    }

    let mut rows = query_id_label_rows(&ctx, "lake.main.quack_memory_partitioned").await;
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
}

#[tokio::test]
async fn quack_live_factory_reads_duckdb_produced_ducklake_catalog_when_enabled() {
    if !live_quack_enabled() {
        eprintln!(
            "skipping live DuckDB-produced Quack provider test; set DUCKLAKE_QUACK_LIVE_TEST=1 to start DuckDB through scripts/start-quack-server.sh"
        );
        return;
    }
    let _quack_live_guard = quack_live_test_lock().lock().await;

    let tempdir = TempDir::new().unwrap();
    let catalog_path = tempdir.path().join("duckdb_produced.sqlite");
    let data_path = tempdir.path().join("duckdb-produced-data");
    let init_sql = tempdir.path().join("quack_duckdb_produced_fixture.sql");
    fs::write(
        &init_sql,
        duckdb_produced_quack_fixture_sql(&catalog_path, &data_path),
    )
    .unwrap();

    let port = free_local_port();
    let quack_uri = format!("quack:localhost:{port}");
    let mut server = QuackServer::start(&init_sql, &quack_uri);
    server.wait_ready(&format!("127.0.0.1:{port}"));

    let ctx = SessionContext::new();
    let factory = DuckLakeTableFactory;
    let cmd = CreateExternalTable::builder(
        TableReference::bare("duckdb_numbers"),
        quack_uri,
        "ducklake",
        Arc::new(DFSchema::empty()),
    )
    .with_options(HashMap::from([
        ("backend".to_string(), "quack".to_string()),
        ("token".to_string(), QUACK_TOKEN.to_string()),
        ("metadata_catalog".to_string(), "ducklake_meta".to_string()),
        ("schema".to_string(), "main".to_string()),
        ("table".to_string(), "numbers".to_string()),
    ]))
    .build();

    let table = factory.create(&ctx.state(), &cmd).await.unwrap();
    ctx.register_table("duckdb_numbers", table).unwrap();

    let batches = ctx
        .sql("SELECT id, label FROM duckdb_numbers ORDER BY id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(batches.len(), 1);
    let ids = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let labels = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(ids.values(), &[1, 2, 3]);
    assert_eq!(labels.value(0), "alpha");
    assert_eq!(labels.value(1), "beta");
    assert_eq!(labels.value(2), "gamma");
    assert!(data_path.join("main/numbers").exists());
}

#[tokio::test]
async fn quack_live_server_side_commit_atomicity_when_enabled() {
    if !live_quack_enabled() {
        eprintln!(
            "skipping live Quack commit atomicity test; set DUCKLAKE_QUACK_LIVE_TEST=1 to start DuckDB through scripts/start-quack-server.sh"
        );
        return;
    }
    let _quack_live_guard = quack_live_test_lock().lock().await;

    let tempdir = TempDir::new().unwrap();
    let catalog_path = tempdir.path().join("quack_atomicity.sqlite");
    let data_path = tempdir.path().join("server-side-atomicity-data");
    let init_sql = tempdir.path().join("quack_atomicity_fixture.sql");
    fs::write(
        &init_sql,
        duckdb_produced_quack_atomicity_fixture_sql(&catalog_path, &data_path),
    )
    .unwrap();

    let port = free_local_port();
    let quack_uri = format!("quack:localhost:{port}");
    let mut server = QuackServer::start(&init_sql, &quack_uri);
    server.wait_ready(&format!("127.0.0.1:{port}"));

    let backend = QuackCatalog::try_new(quack_uri.clone(), QUACK_TOKEN)
        .unwrap()
        .with_metadata_catalog("ducklake_meta")
        .unwrap();
    let pre_latest = backend
        .snapshots()
        .await
        .unwrap()
        .iter()
        .map(|snapshot| snapshot.snapshot_id)
        .max()
        .unwrap();
    let table_dir = data_path.join("main/atomicity_numbers");
    let pre_file_count = parquet_file_count(&table_dir);
    assert!(
        query_snapshot_changes(&backend)
            .await
            .contains(&(pre_latest.0 + 1, "orphan".to_string()))
    );

    let ctx = SessionContext::new();
    let factory = DuckLakeTableFactory;
    let cmd = CreateExternalTable::builder(
        TableReference::bare("atomicity_numbers"),
        quack_uri,
        "ducklake",
        Arc::new(DFSchema::empty()),
    )
    .with_options(HashMap::from([
        ("backend".to_string(), "quack".to_string()),
        ("token".to_string(), QUACK_TOKEN.to_string()),
        ("metadata_catalog".to_string(), "ducklake_meta".to_string()),
        ("schema".to_string(), "main".to_string()),
        ("table".to_string(), "atomicity_numbers".to_string()),
    ]))
    .build();
    let table = factory.create(&ctx.state(), &cmd).await.unwrap();
    ctx.register_table("atomicity_numbers", table).unwrap();
    assert_eq!(
        query_id_label_rows(&ctx, "atomicity_numbers").await,
        vec![(1, "one".to_string())]
    );

    let append_err = ctx
        .sql("INSERT INTO atomicity_numbers VALUES (2, 'two')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap_err()
        .to_string();
    assert!(
        append_err.contains("ducklake_snapshot_changes")
            || append_err.contains("Duplicate")
            || append_err.contains("constraint")
            || append_err.contains("Unsupported change type orphan"),
        "{append_err}"
    );

    let snapshots = backend.snapshots().await.unwrap();
    assert!(
        snapshots
            .iter()
            .all(|snapshot| snapshot.snapshot_id <= pre_latest),
        "failed Quack commit leaked a snapshot: {snapshots:?}"
    );
    assert_eq!(
        query_id_label_rows(&ctx, "atomicity_numbers").await,
        vec![(1, "one".to_string())]
    );
    assert_eq!(parquet_file_count(&table_dir), pre_file_count);
}

#[tokio::test]
async fn quack_live_factory_reads_duckdb_produced_inlined_ducklake_catalog_when_enabled() {
    if !live_quack_enabled() {
        eprintln!(
            "skipping live DuckDB-produced Quack inlined provider test; set DUCKLAKE_QUACK_LIVE_TEST=1 to start DuckDB through scripts/start-quack-server.sh"
        );
        return;
    }
    let _quack_live_guard = quack_live_test_lock().lock().await;

    let tempdir = TempDir::new().unwrap();
    let catalog_path = tempdir.path().join("duckdb_produced_inlined.sqlite");
    let data_path = tempdir.path().join("duckdb-produced-inlined-data");
    let init_sql = tempdir
        .path()
        .join("quack_duckdb_produced_inlined_fixture.sql");
    fs::write(
        &init_sql,
        duckdb_produced_quack_inlined_fixture_sql(&catalog_path, &data_path),
    )
    .unwrap();

    let port = free_local_port();
    let quack_uri = format!("quack:localhost:{port}");
    let mut server = QuackServer::start(&init_sql, &quack_uri);
    server.wait_ready(&format!("127.0.0.1:{port}"));

    let backend = QuackCatalog::try_new(quack_uri.clone(), QUACK_TOKEN)
        .unwrap()
        .with_metadata_catalog("ducklake_meta")
        .unwrap();
    let snapshots = backend.snapshots().await.unwrap();
    let snapshot = snapshots
        .iter()
        .max_by_key(|snapshot| snapshot.snapshot_id)
        .unwrap();
    let snapshot_id = snapshot.snapshot_id;
    let schema_version = snapshot.schema_version;
    let schemas = backend.schemas_at(snapshot_id).await.unwrap();
    let schema = schemas
        .iter()
        .find(|schema| schema.schema_name == "main")
        .unwrap();
    let tables = backend
        .tables_at(schema.schema_id, snapshot_id)
        .await
        .unwrap();
    let table = tables
        .iter()
        .find(|table| table.table_name == "inlined_numbers")
        .unwrap();
    assert!(
        backend
            .data_files_at(table.table_id, snapshot_id)
            .await
            .unwrap()
            .is_empty()
    );
    let inlined_tables = backend
        .inlined_tables(table.table_id, schema_version)
        .await
        .unwrap();
    assert_eq!(inlined_tables.len(), 1);

    let ctx = SessionContext::new();
    let factory = DuckLakeTableFactory;
    let cmd = CreateExternalTable::builder(
        TableReference::bare("duckdb_inlined_numbers"),
        quack_uri,
        "ducklake",
        Arc::new(DFSchema::empty()),
    )
    .with_options(HashMap::from([
        ("backend".to_string(), "quack".to_string()),
        ("token".to_string(), QUACK_TOKEN.to_string()),
        ("metadata_catalog".to_string(), "ducklake_meta".to_string()),
        ("schema".to_string(), "main".to_string()),
        ("table".to_string(), "inlined_numbers".to_string()),
    ]))
    .build();

    let table = factory.create(&ctx.state(), &cmd).await.unwrap();
    ctx.register_table("duckdb_inlined_numbers", table).unwrap();

    let batches = ctx
        .sql("SELECT id, label FROM duckdb_inlined_numbers ORDER BY id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(batches.len(), 1);
    let ids = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let labels = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(ids.values(), &[1, 2, 3]);
    assert_eq!(labels.value(0), "alpha");
    assert_eq!(labels.value(1), "beta");
    assert_eq!(labels.value(2), "gamma");
}

#[tokio::test]
async fn quack_live_factory_reads_duckdb_produced_nested_inlined_rows_when_enabled() {
    if !live_quack_enabled() {
        eprintln!(
            "skipping live DuckDB-produced Quack nested inlined provider test; set DUCKLAKE_QUACK_LIVE_TEST=1 to start DuckDB through scripts/start-quack-server.sh"
        );
        return;
    }
    let _quack_live_guard = quack_live_test_lock().lock().await;

    let tempdir = TempDir::new().unwrap();
    let catalog_path = tempdir.path().join("duckdb_produced_nested_inlined.sqlite");
    let data_path = tempdir.path().join("duckdb-produced-nested-inlined-data");
    let init_sql = tempdir
        .path()
        .join("quack_duckdb_produced_nested_inlined_fixture.sql");
    fs::write(
        &init_sql,
        duckdb_produced_quack_nested_inlined_fixture_sql(&catalog_path, &data_path),
    )
    .unwrap();

    let port = free_local_port();
    let quack_uri = format!("quack:localhost:{port}");
    let mut server = QuackServer::start(&init_sql, &quack_uri);
    server.wait_ready(&format!("127.0.0.1:{port}"));

    let backend = QuackCatalog::try_new(quack_uri.clone(), QUACK_TOKEN)
        .unwrap()
        .with_metadata_catalog("ducklake_meta")
        .unwrap();
    let snapshots = backend.snapshots().await.unwrap();
    let snapshot = snapshots
        .iter()
        .max_by_key(|snapshot| snapshot.snapshot_id)
        .unwrap();
    let snapshot_id = snapshot.snapshot_id;
    let schema_version = snapshot.schema_version;
    let schemas = backend.schemas_at(snapshot_id).await.unwrap();
    let schema = schemas
        .iter()
        .find(|schema| schema.schema_name == "main")
        .unwrap();
    let tables = backend
        .tables_at(schema.schema_id, snapshot_id)
        .await
        .unwrap();
    let table = tables
        .iter()
        .find(|table| table.table_name == "inline_nested")
        .unwrap();
    assert!(
        backend
            .data_files_at(table.table_id, snapshot_id)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        backend
            .inlined_tables(table.table_id, schema_version)
            .await
            .unwrap()
            .len(),
        1
    );

    let ctx = SessionContext::new();
    let factory = DuckLakeTableFactory;
    let cmd = CreateExternalTable::builder(
        TableReference::bare("duckdb_inline_nested"),
        quack_uri,
        "ducklake",
        Arc::new(DFSchema::empty()),
    )
    .with_options(HashMap::from([
        ("backend".to_string(), "quack".to_string()),
        ("token".to_string(), QUACK_TOKEN.to_string()),
        ("metadata_catalog".to_string(), "ducklake_meta".to_string()),
        ("schema".to_string(), "main".to_string()),
        ("table".to_string(), "inline_nested".to_string()),
    ]))
    .build();

    let table = factory.create(&ctx.state(), &cmd).await.unwrap();
    ctx.register_table("duckdb_inline_nested", table).unwrap();

    assert_eq!(
        query_nested_struct_rows(&ctx, "duckdb_inline_nested").await,
        vec![(1, 10, "x".to_string()), (2, 20, "y".to_string())]
    );
    assert_eq!(
        query_nested_list_rows(&ctx, "duckdb_inline_nested").await,
        vec![(1, 1), (1, 2), (2, 3)]
    );
    assert_eq!(
        query_nested_map_rows(&ctx, "duckdb_inline_nested").await,
        vec![
            (1, "left".to_string(), 100),
            (1, "right".to_string(), 200),
            (2, "solo".to_string(), 300)
        ]
    );
}

/// DuckDB inlines `TIMESTAMPTZ_NS` and `NULL` values with their own types
/// in a DuckDB metadata catalog, which the provider reads through Quack.
#[tokio::test]
async fn quack_live_reads_duckdb_inlined_v1_1_column_types_when_enabled() {
    if !live_quack_enabled() {
        eprintln!(
            "skipping live Quack inlined column types test; set DUCKLAKE_QUACK_LIVE_TEST=1 to start DuckDB through scripts/start-quack-server.sh"
        );
        return;
    }
    let _quack_live_guard = quack_live_test_lock().lock().await;

    let tempdir = TempDir::new().unwrap();
    let init_sql = tempdir.path().join("quack_inlined_v1_1_types_fixture.sql");
    fs::write(
        &init_sql,
        format!(
            "
INSTALL ducklake;
LOAD ducklake;
SET TimeZone = 'UTC';
ATTACH {} AS lake (
  DATA_PATH {},
  METADATA_CATALOG 'ducklake_meta',
  DATA_INLINING_ROW_LIMIT 10
);
CREATE TABLE lake.t(id INTEGER, ts TIMESTAMPTZ_NS, nothing \"NULL\");
INSERT INTO lake.t VALUES (1, '2024-05-06 07:08:09.123456789+00', NULL), (2, NULL, NULL);
",
            duckdb_sql_string(&format!(
                "ducklake:{}",
                tempdir.path().join("meta.ducklake").to_string_lossy()
            )),
            duckdb_sql_string(&tempdir.path().join("data").to_string_lossy())
        ),
    )
    .unwrap();

    let port = free_local_port();
    let quack_uri = format!("quack:localhost:{port}");
    let mut server = QuackServer::start(&init_sql, &quack_uri);
    server.wait_ready(&format!("127.0.0.1:{port}"));

    let backend = Arc::new(
        QuackCatalog::try_new(quack_uri, QUACK_TOKEN)
            .unwrap()
            .with_metadata_catalog("ducklake_meta")
            .unwrap(),
    );
    let ctx = SessionContext::new();
    register_ducklake_catalog(&ctx, "lake", Arc::clone(&backend))
        .await
        .unwrap();
    let batches = ctx
        .sql(
            "SELECT CAST(id AS VARCHAR) || '|' || coalesce(CAST(ts AS VARCHAR), '') || '|' \
                    || coalesce(CAST(nothing AS VARCHAR), '') \
             FROM lake.main.t ORDER BY id",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let rows = batches
        .iter()
        .flat_map(|batch| string_values(batch.column(0).as_ref()))
        .collect::<Vec<_>>();
    assert_eq!(rows, ["1|2024-05-06T07:08:09.123456789Z|", "2||"]);

    let latest = backend.snapshots().await.unwrap().last().unwrap().clone();
    let tables = backend
        .tables_at(SchemaId(0), latest.snapshot_id)
        .await
        .unwrap();
    let table = tables.iter().find(|table| table.table_name == "t").unwrap();
    assert!(
        backend
            .data_files_at(table.table_id, latest.snapshot_id)
            .await
            .unwrap()
            .is_empty(),
        "DuckDB inlines the rows"
    );
}

fn live_quack_enabled() -> bool {
    std::env::var("DUCKLAKE_QUACK_LIVE_TEST")
        .ok()
        .is_some_and(|value| matches!(value.as_str(), "1" | "true" | "TRUE" | "yes" | "on"))
}

/// DuckDB writes a 1.0 catalog with inlined rows, the provider migrates it to
/// 1.1 through Quack and writes to it, and DuckDB reads the result.
#[tokio::test]
async fn quack_live_migrates_duckdb_v1_0_catalog_to_v1_1_when_enabled() {
    if !live_quack_enabled() {
        eprintln!(
            "skipping live Quack catalog migration test; set DUCKLAKE_QUACK_LIVE_TEST=1 to start DuckDB through scripts/start-quack-server.sh"
        );
        return;
    }
    let _quack_live_guard = quack_live_test_lock().lock().await;

    let tempdir = TempDir::new().unwrap();
    let catalog_path = tempdir.path().join("duckdb_v1_0.sqlite");
    let data_path = tempdir.path().join("duckdb-v1-0-data");
    let init_sql = tempdir.path().join("quack_duckdb_v1_0_fixture.sql");
    fs::write(
        &init_sql,
        duckdb_produced_quack_inlined_fixture_sql(&catalog_path, &data_path).replace(
            "DATA_INLINING_ROW_LIMIT 1000",
            "DATA_INLINING_ROW_LIMIT 1000,\n  DUCKLAKE_VERSION '1.0'",
        ),
    )
    .unwrap();

    let port = free_local_port();
    let quack_uri = format!("quack:localhost:{port}");
    let mut server = QuackServer::start(&init_sql, &quack_uri);
    server.wait_ready(&format!("127.0.0.1:{port}"));

    let backend = QuackCatalog::try_new(quack_uri.clone(), QUACK_TOKEN)
        .unwrap()
        .with_metadata_catalog("ducklake_meta")
        .unwrap();
    let version = |backend: QuackCatalog| async move {
        backend
            .metadata()
            .await
            .unwrap()
            .format_version()
            .unwrap()
            .as_str()
            .to_string()
    };
    assert_eq!(version(backend.clone()).await, "1.0");

    let attach = |options: &str| {
        format!(
            "ATTACH 'ducklake:quack:{quack_uri}' AS lake \
             (TOKEN '{QUACK_TOKEN}', METADATA_CATALOG 'ducklake_meta'{options})"
        )
    };
    let ids = |ctx: SessionContext| async move {
        let batches = ducklake_sql(&ctx, "SELECT id FROM lake.main.inlined_numbers ORDER BY id")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect::<Vec<_>>()
    };

    // Without a migration request the catalog stays at 1.0 and is usable.
    let ctx = SessionContext::new();
    ducklake_sql(&ctx, &attach(""))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(ids(ctx).await, [1, 2, 3]);
    assert_eq!(version(backend.clone()).await, "1.0");

    let ctx = SessionContext::new();
    ducklake_sql(&ctx, &attach(", AUTOMATIC_MIGRATION true"))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(version(backend.clone()).await, "1.1");
    assert_eq!(ids(ctx.clone()).await, [1, 2, 3]);
    ducklake_sql(
        &ctx,
        "INSERT INTO lake.main.inlined_numbers VALUES (4, 'delta')",
    )
    .await
    .unwrap()
    .collect()
    .await
    .unwrap();
    assert_eq!(ids(ctx).await, [1, 2, 3, 4]);

    // The server holds the catalog file; stop it before DuckDB opens it.
    drop(server);
    assert!(
        !quack_server_accepts_connections(&format!("127.0.0.1:{port}")),
        "Quack server still listening on port {port} after shutdown"
    );
    let output = Command::new("duckdb")
        .args(["-no-init", "-batch", "-csv", "-noheader", "-c"])
        .arg(format!(
            "INSTALL ducklake; LOAD ducklake; ATTACH {} AS lake (DATA_PATH {}); \
             SELECT id, label FROM lake.inlined_numbers ORDER BY id;",
            duckdb_sql_string(&format!(
                "ducklake:sqlite:{}",
                catalog_path.to_string_lossy()
            )),
            duckdb_sql_string(&data_path.to_string_lossy())
        ))
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&output.stdout)
            .lines()
            .collect::<Vec<_>>(),
        ["1,alpha", "2,beta", "3,gamma", "4,delta"]
    );
}

fn quack_live_test_lock() -> &'static tokio::sync::Mutex<()> {
    static LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
}

struct QuackServer {
    child: Child,
    stderr: Arc<Mutex<String>>,
}

impl QuackServer {
    fn start(init_sql: &Path, quack_uri: &str) -> Self {
        let script = workspace_root().join("scripts/start-quack-server.sh");
        let mut child = Command::new(script)
            .env("DUCKLAKE_QUACK_TEST_URI", quack_uri)
            .env("DUCKLAKE_QUACK_TEST_TOKEN", QUACK_TOKEN)
            .env("DUCKLAKE_QUACK_TEST_DATABASE", ":memory:")
            .env("DUCKLAKE_QUACK_TEST_INIT_SQL", init_sql)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let stderr = Arc::new(Mutex::new(String::new()));
        if let Some(pipe) = child.stderr.take() {
            let stderr_log = Arc::clone(&stderr);
            std::thread::spawn(move || {
                for line in BufReader::new(pipe).lines().map_while(Result::ok) {
                    eprintln!("{line}");
                    let mut log = stderr_log.lock().unwrap();
                    log.push_str(&line);
                    log.push('\n');
                }
            });
        }
        Self { child, stderr }
    }

    fn wait_ready(&mut self, addr: &str) {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if quack_server_accepts_connections(addr) {
                return;
            }
            let stderr = self.stderr.lock().unwrap().clone();
            if stderr.contains("Failed to bind DuckDB Quack RPC server") {
                let _ = self.child.kill();
                panic!("Quack server failed to start: {}", stderr.trim());
            }
            if let Some(status) = self.child.try_wait().unwrap() {
                panic!("Quack server exited before accepting connections: {status}");
            }
            if Instant::now() >= deadline {
                panic!(
                    "timed out waiting for Quack server at {addr}; stderr: {}",
                    stderr.trim()
                );
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }
}

fn quack_server_accepts_connections(addr: &str) -> bool {
    if TcpStream::connect(addr).is_ok() {
        return true;
    }
    let Some(port) = addr.strip_prefix("127.0.0.1:") else {
        return false;
    };
    TcpStream::connect(format!("localhost:{port}")).is_ok()
}

fn free_local_port() -> u16 {
    // Match the server URI: localhost can resolve to the IPv6 loopback.
    TcpListener::bind("localhost:0")
        .and_then(|listener| listener.local_addr())
        .expect("find a free localhost port for Quack")
        .port()
}

impl Drop for QuackServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .expect("crate lives under workspace/crates/datafusion-ducklake")
        .to_path_buf()
}

async fn show_lake_main_tables(ctx: &SessionContext) -> Vec<String> {
    let batches = ctx
        .sql("SHOW TABLES")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut ducklake_tables = Vec::new();
    for batch in batches {
        let catalog_idx = batch.schema().index_of("table_catalog").unwrap();
        let schema_idx = batch.schema().index_of("table_schema").unwrap();
        let table_idx = batch.schema().index_of("table_name").unwrap();
        let catalogs = string_values(batch.column(catalog_idx).as_ref());
        let schemas = string_values(batch.column(schema_idx).as_ref());
        let tables = string_values(batch.column(table_idx).as_ref());
        for ((catalog, schema), table) in catalogs.into_iter().zip(schemas).zip(tables) {
            if catalog == "lake" && schema == "main" {
                ducklake_tables.push(table);
            }
        }
    }
    ducklake_tables.sort();
    ducklake_tables
}

async fn query_id_label_rows(ctx: &SessionContext, table: &str) -> Vec<(i32, String)> {
    let batches = ctx
        .sql(&format!("SELECT id, label FROM {table} ORDER BY id"))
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
        let labels = string_values(batch.column(1).as_ref());
        for (row, label) in labels.into_iter().enumerate() {
            rows.push((ids.value(row), label));
        }
    }
    rows
}

fn register_quack_memory_store(ctx: &SessionContext, store: Arc<InMemory>) {
    let store_url = ObjectStoreUrl::parse(QUACK_MEMORY_STORE_URL).unwrap();
    ctx.register_object_store(store_url.as_ref(), store);
}

async fn quack_memory_visible_data_file_paths(backend: &QuackCatalog, table: &str) -> Vec<String> {
    let mut paths = plan_table_scan(backend, "main", table, SnapshotSelector::Latest)
        .await
        .unwrap()
        .files
        .into_iter()
        .map(|file| quack_memory_object_path_string(&file.resolved_path))
        .collect::<Vec<_>>();
    paths.sort();
    paths
}

async fn quack_memory_visible_delete_file_paths(
    backend: &QuackCatalog,
    table: &str,
) -> Vec<String> {
    let mut paths = plan_table_scan(backend, "main", table, SnapshotSelector::Latest)
        .await
        .unwrap()
        .files
        .into_iter()
        .filter_map(|file| file.resolved_delete_path)
        .map(|path| quack_memory_object_path_string(&path))
        .collect::<Vec<_>>();
    paths.sort();
    paths
}

async fn quack_memory_visible_partition_values(
    backend: &QuackCatalog,
    table: &str,
) -> Vec<Option<String>> {
    let plan = plan_table_scan(backend, "main", table, SnapshotSelector::Latest)
        .await
        .unwrap();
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
    values
}

async fn quack_memory_scheduled_paths(backend: &QuackCatalog) -> Vec<String> {
    let mut paths = backend
        .files_scheduled_for_deletion()
        .await
        .unwrap()
        .into_iter()
        .map(|file| quack_memory_object_path_string(&file.path))
        .collect::<Vec<_>>();
    paths.sort();
    paths
}

fn quack_latest_snapshot(snapshots: &[ducklake_catalog::Snapshot]) -> SnapshotId {
    snapshots
        .iter()
        .map(|snapshot| snapshot.snapshot_id)
        .max_by_key(|snapshot_id| snapshot_id.0)
        .expect("Quack fixture should have at least one snapshot")
}

async fn assert_quack_memory_object_exists(store: &InMemory, path: &str) {
    let bytes = store
        .get(&quack_memory_object_path(path))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert!(!bytes.is_empty(), "expected object {path:?} to be nonempty");
}

async fn assert_quack_memory_object_missing(store: &InMemory, path: &str) {
    let result = store.get(&quack_memory_object_path(path)).await;
    assert!(result.is_err(), "expected object {path:?} to be missing");
}

fn quack_memory_object_path(path: &str) -> ObjectStorePath {
    ObjectStorePath::from(quack_memory_object_path_string(path))
}

fn quack_memory_object_path_string(path: &str) -> String {
    path.strip_prefix(QUACK_MEMORY_DATA_PATH)
        .or_else(|| path.strip_prefix(QUACK_MEMORY_STORE_URL))
        .unwrap_or(path)
        .trim_start_matches('/')
        .to_string()
}

async fn query_snapshot_changes(backend: &QuackCatalog) -> Vec<(i64, String)> {
    backend
        .snapshot_changes()
        .await
        .unwrap()
        .into_iter()
        .filter_map(|change| {
            change
                .changes_made
                .map(|changes| (change.snapshot_id.0, changes))
        })
        .collect()
}

fn parquet_file_count(path: &Path) -> usize {
    let Ok(entries) = fs::read_dir(path) else {
        return 0;
    };
    entries
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .map(|path| {
            if path.is_dir() {
                parquet_file_count(&path)
            } else if path.extension().is_some_and(|ext| ext == "parquet") {
                1
            } else {
                0
            }
        })
        .sum()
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

async fn query_nested_struct_rows(ctx: &SessionContext, table: &str) -> Vec<(i32, i32, String)> {
    let batches = ctx
        .sql(&format!("SELECT id, s FROM {table}"))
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
        let structs = batch
            .column(1)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let a = structs
            .column_by_name("a")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let b = string_values(structs.column_by_name("b").unwrap().as_ref());
        // Index-parallel read across three arrays; a range loop is clearest here.
        #[allow(clippy::needless_range_loop)]
        for row in 0..batch.num_rows() {
            rows.push((ids.value(row), a.value(row), b[row].clone()));
        }
    }
    rows.sort_by_key(|row| row.0);
    rows
}

async fn query_nested_list_rows(ctx: &SessionContext, table: &str) -> Vec<(i32, i32)> {
    let batches = ctx
        .sql(&format!("SELECT id, xs FROM {table}"))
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
        let lists = batch
            .column(1)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        for row in 0..lists.len() {
            let values = lists.value(row);
            let values = values.as_any().downcast_ref::<Int32Array>().unwrap();
            for item in 0..values.len() {
                rows.push((ids.value(row), values.value(item)));
            }
        }
    }
    rows.sort();
    rows
}

async fn query_nested_map_rows(ctx: &SessionContext, table: &str) -> Vec<(i32, String, i32)> {
    let batches = ctx
        .sql(&format!("SELECT id, attrs FROM {table}"))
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
        let maps = batch.column(1).as_any().downcast_ref::<MapArray>().unwrap();
        let keys = string_values(maps.keys().as_ref());
        let values = maps.values().as_any().downcast_ref::<Int32Array>().unwrap();
        for row in 0..maps.len() {
            let start = maps.offsets()[row] as usize;
            let end = maps.offsets()[row + 1] as usize;
            // Index-parallel read across map keys/values; a range loop is clearest.
            #[allow(clippy::needless_range_loop)]
            for item in start..end {
                rows.push((ids.value(row), keys[item].clone(), values.value(item)));
            }
        }
    }
    rows.sort();
    rows
}

fn string_values(array: &dyn Array) -> Vec<String> {
    if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        (0..values.len())
            .map(|idx| values.value(idx).to_string())
            .collect()
    } else if let Some(values) = array.as_any().downcast_ref::<StringViewArray>() {
        (0..values.len())
            .map(|idx| values.value(idx).to_string())
            .collect()
    } else {
        panic!(
            "expected Utf8 or Utf8View array, found {}",
            array.data_type()
        );
    }
}

fn quack_refresh_append_file(expected_snapshot: SnapshotId) -> AppendFile {
    AppendFile {
        table_id: TableId(1),
        expected_snapshot,
        data_file_id: DataFileId(100),
        begin_snapshot: None,
        path: "refresh-trigger.parquet".to_string(),
        path_is_relative: true,
        record_count: 0,
        file_size_bytes: 0,
        footer_size: None,
        row_id_start: None,
        explicit_row_ids: false,
        column_stats: Vec::new(),
        variant_stats: Vec::new(),
        partition_id: None,
        partition_values: Vec::new(),
        encryption_key: None,
        mapping_id: None,
        partial_max: None,
        row_group_count: None,
    }
}

fn quack_provider_fixture_sql() -> &'static str {
    "
CREATE TABLE ducklake_metadata(key VARCHAR, value VARCHAR, scope VARCHAR, scope_id BIGINT);
INSERT INTO ducklake_metadata VALUES
  ('version', '1.0', NULL, NULL),
  ('data_path', '', NULL, NULL);

CREATE TABLE ducklake_snapshot(
  snapshot_id BIGINT,
  snapshot_time TIMESTAMP,
  schema_version BIGINT,
  next_catalog_id BIGINT,
  next_file_id BIGINT
);
INSERT INTO ducklake_snapshot VALUES (1, TIMESTAMP '2024-01-01 00:00:00', 1, 100, 100);

CREATE TABLE ducklake_schema(
  schema_id BIGINT,
  schema_uuid VARCHAR,
  begin_snapshot BIGINT,
  end_snapshot BIGINT,
  schema_name VARCHAR,
  path VARCHAR,
  path_is_relative BOOLEAN
);
INSERT INTO ducklake_schema VALUES (1, 'schema-uuid', 1, NULL, 'main', 'main', TRUE);

CREATE TABLE ducklake_table(
  table_id BIGINT,
  table_uuid VARCHAR,
  begin_snapshot BIGINT,
  end_snapshot BIGINT,
  schema_id BIGINT,
  table_name VARCHAR,
  path VARCHAR,
  path_is_relative BOOLEAN
);
INSERT INTO ducklake_table VALUES
  (1, 'table-uuid', 1, NULL, 1, 'numbers', 'numbers', TRUE),
  (2, 'late-table-uuid', 2, NULL, 1, 'late_numbers', 'late_numbers', TRUE);

CREATE TABLE ducklake_column(
  column_id BIGINT,
  begin_snapshot BIGINT,
  end_snapshot BIGINT,
  table_id BIGINT,
  column_order BIGINT,
  column_name VARCHAR,
  column_type VARCHAR,
  initial_default VARCHAR,
  default_value VARCHAR,
  nulls_allowed BOOLEAN,
  parent_column BIGINT,
  default_value_type VARCHAR,
  default_value_dialect VARCHAR
);
INSERT INTO ducklake_column VALUES
  (1, 1, NULL, 1, 0, 'id', 'int32', NULL, NULL, FALSE, NULL, NULL, NULL),
  (2, 1, NULL, 1, 1, 'label', 'varchar', NULL, NULL, FALSE, NULL, NULL, NULL),
  (3, 2, NULL, 2, 0, 'id', 'int32', NULL, NULL, FALSE, NULL, NULL, NULL);

CREATE TABLE ducklake_data_file(
  data_file_id BIGINT,
  table_id BIGINT,
  begin_snapshot BIGINT,
  end_snapshot BIGINT,
  file_order BIGINT,
  path VARCHAR,
  path_is_relative BOOLEAN,
  file_format VARCHAR,
  record_count BIGINT,
  file_size_bytes BIGINT,
  footer_size BIGINT,
  row_id_start BIGINT,
  partition_id BIGINT,
  encryption_key VARCHAR,
  mapping_id BIGINT,
  partial_max BIGINT
);

CREATE TABLE ducklake_delete_file(
  delete_file_id BIGINT,
  table_id BIGINT,
  begin_snapshot BIGINT,
  end_snapshot BIGINT,
  data_file_id BIGINT,
  path VARCHAR,
  path_is_relative BOOLEAN,
  format VARCHAR,
  delete_count BIGINT,
  file_size_bytes BIGINT,
  footer_size BIGINT,
  encryption_key VARCHAR,
  partial_max BIGINT
);

CREATE TABLE ducklake_file_column_stats(
  data_file_id BIGINT,
  table_id BIGINT,
  column_id BIGINT,
  column_size_bytes BIGINT,
  value_count BIGINT,
  null_count BIGINT,
  min_value VARCHAR,
  max_value VARCHAR,
  contains_nan BOOLEAN,
  extra_stats VARCHAR
);

CREATE TABLE ducklake_sort_info(
  sort_id BIGINT,
  table_id BIGINT,
  begin_snapshot BIGINT,
  end_snapshot BIGINT
);

CREATE TABLE ducklake_sort_expression(
  sort_id BIGINT,
  table_id BIGINT,
  sort_key_index BIGINT,
  expression VARCHAR,
  dialect VARCHAR,
  sort_direction VARCHAR,
  null_order VARCHAR
);

CREATE TABLE ducklake_inlined_data_tables(
  table_id BIGINT,
  table_name VARCHAR,
  schema_version BIGINT
);
INSERT INTO ducklake_inlined_data_tables VALUES (1, 'ducklake_inlined_data_1', 1);

CREATE TABLE ducklake_inlined_data_1(
  row_id BIGINT,
  begin_snapshot BIGINT,
  end_snapshot BIGINT,
  id INTEGER,
  label VARCHAR
);
INSERT INTO ducklake_inlined_data_1 VALUES
  (0, 1, NULL, 1, 'alpha'),
  (1, 1, NULL, 2, 'beta'),
  (2, 1, NULL, 3, 'gamma');
"
}

fn quack_provider_versioned_inlined_fixture_sql() -> &'static str {
    "
CREATE TABLE ducklake_metadata(key VARCHAR, value VARCHAR, scope VARCHAR, scope_id BIGINT);
INSERT INTO ducklake_metadata VALUES
  ('version', '1.0', NULL, NULL),
  ('data_path', '', NULL, NULL);

CREATE TABLE ducklake_snapshot(
  snapshot_id BIGINT,
  snapshot_time BIGINT,
  schema_version BIGINT,
  next_catalog_id BIGINT,
  next_file_id BIGINT
);
INSERT INTO ducklake_snapshot VALUES
  (1, 1000, 1, 100, 100),
  (2, 2000, 1, 100, 100);

CREATE TABLE ducklake_schema(
  schema_id BIGINT,
  schema_uuid VARCHAR,
  begin_snapshot BIGINT,
  end_snapshot BIGINT,
  schema_name VARCHAR,
  path VARCHAR,
  path_is_relative BOOLEAN
);
INSERT INTO ducklake_schema VALUES (1, 'schema-uuid', 1, NULL, 'main', 'main', TRUE);

CREATE TABLE ducklake_table(
  table_id BIGINT,
  table_uuid VARCHAR,
  begin_snapshot BIGINT,
  end_snapshot BIGINT,
  schema_id BIGINT,
  table_name VARCHAR,
  path VARCHAR,
  path_is_relative BOOLEAN
);
INSERT INTO ducklake_table VALUES
  (1, 'table-uuid', 1, NULL, 1, 'versioned_numbers', 'versioned_numbers', TRUE);

CREATE TABLE ducklake_column(
  column_id BIGINT,
  begin_snapshot BIGINT,
  end_snapshot BIGINT,
  table_id BIGINT,
  column_order BIGINT,
  column_name VARCHAR,
  column_type VARCHAR,
  initial_default VARCHAR,
  default_value VARCHAR,
  nulls_allowed BOOLEAN,
  parent_column BIGINT,
  default_value_type VARCHAR,
  default_value_dialect VARCHAR
);
INSERT INTO ducklake_column VALUES
  (1, 1, NULL, 1, 0, 'id', 'int32', NULL, NULL, FALSE, NULL, NULL, NULL),
  (2, 1, NULL, 1, 1, 'label', 'varchar', NULL, NULL, FALSE, NULL, NULL, NULL);

CREATE TABLE ducklake_data_file(
  data_file_id BIGINT,
  table_id BIGINT,
  begin_snapshot BIGINT,
  end_snapshot BIGINT,
  file_order BIGINT,
  path VARCHAR,
  path_is_relative BOOLEAN,
  file_format VARCHAR,
  record_count BIGINT,
  file_size_bytes BIGINT,
  footer_size BIGINT,
  row_id_start BIGINT,
  partition_id BIGINT,
  encryption_key VARCHAR,
  mapping_id BIGINT,
  partial_max BIGINT
);

CREATE TABLE ducklake_delete_file(
  delete_file_id BIGINT,
  table_id BIGINT,
  begin_snapshot BIGINT,
  end_snapshot BIGINT,
  data_file_id BIGINT,
  path VARCHAR,
  path_is_relative BOOLEAN,
  format VARCHAR,
  delete_count BIGINT,
  file_size_bytes BIGINT,
  footer_size BIGINT,
  encryption_key VARCHAR,
  partial_max BIGINT
);

CREATE TABLE ducklake_file_column_stats(
  data_file_id BIGINT,
  table_id BIGINT,
  column_id BIGINT,
  column_size_bytes BIGINT,
  value_count BIGINT,
  null_count BIGINT,
  min_value VARCHAR,
  max_value VARCHAR,
  contains_nan BOOLEAN,
  extra_stats VARCHAR
);

CREATE TABLE ducklake_sort_info(
  sort_id BIGINT,
  table_id BIGINT,
  begin_snapshot BIGINT,
  end_snapshot BIGINT
);

CREATE TABLE ducklake_sort_expression(
  sort_id BIGINT,
  table_id BIGINT,
  sort_key_index BIGINT,
  expression VARCHAR,
  dialect VARCHAR,
  sort_direction VARCHAR,
  null_order VARCHAR
);

CREATE TABLE ducklake_inlined_data_tables(
  table_id BIGINT,
  table_name VARCHAR,
  schema_version BIGINT
);
INSERT INTO ducklake_inlined_data_tables VALUES (1, 'ducklake_inlined_data_1', 1);

CREATE TABLE ducklake_inlined_data_1(
  row_id BIGINT,
  begin_snapshot BIGINT,
  end_snapshot BIGINT,
  id INTEGER,
  label VARCHAR
);
INSERT INTO ducklake_inlined_data_1 VALUES
  (0, 1, 2, 1, 'one'),
  (1, 1, 2, 2, 'two-old'),
  (2, 2, NULL, 2, 'two'),
  (3, 2, NULL, 3, 'three');
"
}

fn quack_provider_append_fixture_sql(data_path: &Path) -> String {
    format!(
        "
CREATE TABLE ducklake_metadata(key VARCHAR, value VARCHAR, scope VARCHAR, scope_id BIGINT);
INSERT INTO ducklake_metadata VALUES
  ('version', '1.0', NULL, NULL),
  ('data_path', {}, NULL, NULL),
  ('data_inlining_row_limit', '0', NULL, NULL);

CREATE TABLE ducklake_schema_versions(begin_snapshot BIGINT, schema_version BIGINT, table_id BIGINT);

CREATE TABLE ducklake_snapshot(
  snapshot_id BIGINT,
  snapshot_time TIMESTAMP,
  schema_version BIGINT,
  next_catalog_id BIGINT,
  next_file_id BIGINT
);
INSERT INTO ducklake_snapshot VALUES (1, TIMESTAMP '2024-01-01 00:00:00', 1, 100, 10);

CREATE TABLE ducklake_snapshot_changes(
  snapshot_id BIGINT,
  changes_made VARCHAR,
  author VARCHAR,
  commit_message VARCHAR,
  commit_extra_info VARCHAR
);

CREATE TABLE ducklake_schema(
  schema_id BIGINT,
  schema_uuid VARCHAR,
  begin_snapshot BIGINT,
  end_snapshot BIGINT,
  schema_name VARCHAR,
  path VARCHAR,
  path_is_relative BOOLEAN
);
INSERT INTO ducklake_schema VALUES (1, 'schema-uuid', 1, NULL, 'main', 'main', TRUE);

CREATE TABLE ducklake_table(
  table_id BIGINT,
  table_uuid VARCHAR,
  begin_snapshot BIGINT,
  end_snapshot BIGINT,
  schema_id BIGINT,
  table_name VARCHAR,
  path VARCHAR,
  path_is_relative BOOLEAN
);
INSERT INTO ducklake_table VALUES (1, 'table-uuid', 1, NULL, 1, 'numbers', 'numbers', TRUE);

CREATE TABLE ducklake_view(
  view_id BIGINT,
  view_uuid VARCHAR,
  begin_snapshot BIGINT,
  end_snapshot BIGINT,
  schema_id BIGINT,
  view_name VARCHAR,
  dialect VARCHAR,
  sql VARCHAR,
  column_aliases VARCHAR
);

CREATE TABLE ducklake_column(
  column_id BIGINT,
  begin_snapshot BIGINT,
  end_snapshot BIGINT,
  table_id BIGINT,
  column_order BIGINT,
  column_name VARCHAR,
  column_type VARCHAR,
  initial_default VARCHAR,
  default_value VARCHAR,
  nulls_allowed BOOLEAN,
  parent_column BIGINT,
  default_value_type VARCHAR,
  default_value_dialect VARCHAR
);
INSERT INTO ducklake_column VALUES
  (1, 1, NULL, 1, 0, 'id', 'int32', NULL, NULL, FALSE, NULL, NULL, NULL),
  (2, 1, NULL, 1, 1, 'label', 'varchar', NULL, NULL, FALSE, NULL, NULL, NULL);

CREATE TABLE ducklake_data_file(
  data_file_id BIGINT,
  table_id BIGINT,
  begin_snapshot BIGINT,
  end_snapshot BIGINT,
  file_order BIGINT,
  path VARCHAR,
  path_is_relative BOOLEAN,
  file_format VARCHAR,
  record_count BIGINT,
  file_size_bytes BIGINT,
  footer_size BIGINT,
  row_id_start BIGINT,
  partition_id BIGINT,
  encryption_key VARCHAR,
  mapping_id BIGINT,
  partial_max BIGINT
);

CREATE TABLE ducklake_delete_file(
  delete_file_id BIGINT,
  table_id BIGINT,
  begin_snapshot BIGINT,
  end_snapshot BIGINT,
  data_file_id BIGINT,
  path VARCHAR,
  path_is_relative BOOLEAN,
  format VARCHAR,
  delete_count BIGINT,
  file_size_bytes BIGINT,
  footer_size BIGINT,
  encryption_key VARCHAR,
  partial_max BIGINT
);

CREATE TABLE ducklake_file_column_stats(
  data_file_id BIGINT,
  table_id BIGINT,
  column_id BIGINT,
  column_size_bytes BIGINT,
  value_count BIGINT,
  null_count BIGINT,
  min_value VARCHAR,
  max_value VARCHAR,
  contains_nan BOOLEAN,
  extra_stats VARCHAR
);

CREATE TABLE ducklake_sort_info(
  sort_id BIGINT,
  table_id BIGINT,
  begin_snapshot BIGINT,
  end_snapshot BIGINT
);

CREATE TABLE ducklake_sort_expression(
  sort_id BIGINT,
  table_id BIGINT,
  sort_key_index BIGINT,
  expression VARCHAR,
  dialect VARCHAR,
  sort_direction VARCHAR,
  null_order VARCHAR
);

CREATE TABLE ducklake_partition_info(
  partition_id BIGINT,
  table_id BIGINT,
  begin_snapshot BIGINT,
  end_snapshot BIGINT
);

CREATE TABLE ducklake_partition_column(
  partition_id BIGINT,
  table_id BIGINT,
  partition_key_index BIGINT,
  column_id BIGINT,
  transform VARCHAR
);

CREATE TABLE ducklake_file_partition_value(
  data_file_id BIGINT,
  table_id BIGINT,
  partition_key_index BIGINT,
  partition_value VARCHAR
);

CREATE TABLE ducklake_files_scheduled_for_deletion(
  data_file_id BIGINT,
  path VARCHAR,
  path_is_relative BOOLEAN,
  schedule_start TIMESTAMP
);

CREATE TABLE ducklake_table_stats(
  table_id BIGINT,
  record_count BIGINT,
  next_row_id BIGINT,
  file_size_bytes BIGINT
);
INSERT INTO ducklake_table_stats VALUES (1, 0, 0, 0);

CREATE TABLE ducklake_inlined_data_tables(
  table_id BIGINT,
  table_name VARCHAR,
  schema_version BIGINT
);
",
        duckdb_sql_string(&data_path.to_string_lossy())
    )
}

fn quack_provider_inlined_append_fixture_sql(data_path: &Path) -> String {
    let sql = quack_provider_append_fixture_sql(data_path);
    let inlined_sql = sql.replace(
        "('data_inlining_row_limit', '0', NULL, NULL)",
        "('data_inlining_row_limit', '10', NULL, NULL)",
    );
    assert_ne!(sql, inlined_sql);
    inlined_sql
}

fn quack_provider_view_fixture_sql(data_path: &Path) -> String {
    let mut sql = quack_provider_append_fixture_sql(data_path);
    sql.push_str(
        "
INSERT INTO ducklake_view VALUES
  (9, 'view-uuid', 1, NULL, 1, 'v_numbers', 'duckdb',
   'SELECT id, label FROM numbers', 'id,label');
",
    );
    sql
}

fn duckdb_produced_quack_fixture_sql(catalog_path: &Path, data_path: &Path) -> String {
    format!(
        "
INSTALL ducklake;
LOAD ducklake;
ATTACH {} AS lake (
  DATA_PATH {},
  METADATA_CATALOG 'ducklake_meta',
  DATA_INLINING_ROW_LIMIT 0
);
CREATE TABLE lake.numbers AS
SELECT 1::INTEGER AS id, 'alpha'::VARCHAR AS label
UNION ALL SELECT 2::INTEGER, 'beta'::VARCHAR
UNION ALL SELECT 3::INTEGER, 'gamma'::VARCHAR;
",
        duckdb_sql_string(&format!(
            "ducklake:sqlite:{}",
            catalog_path.to_string_lossy()
        )),
        duckdb_sql_string(&data_path.to_string_lossy())
    )
}

fn duckdb_produced_quack_atomicity_fixture_sql(catalog_path: &Path, data_path: &Path) -> String {
    format!(
        "
INSTALL ducklake;
LOAD ducklake;
ATTACH {} AS lake (
  DATA_PATH {},
  METADATA_CATALOG 'ducklake_meta',
  DATA_INLINING_ROW_LIMIT 0
);
CREATE TABLE lake.atomicity_numbers(id INTEGER, label VARCHAR);
INSERT INTO lake.atomicity_numbers VALUES (1, 'one');
INSERT INTO ducklake_meta.ducklake_snapshot_changes
SELECT max(snapshot_id) + 1, 'orphan', NULL, NULL, NULL
FROM ducklake_meta.ducklake_snapshot;
",
        duckdb_sql_string(&format!(
            "ducklake:sqlite:{}",
            catalog_path.to_string_lossy()
        )),
        duckdb_sql_string(&data_path.to_string_lossy())
    )
}

fn duckdb_produced_quack_inlined_fixture_sql(catalog_path: &Path, data_path: &Path) -> String {
    format!(
        "
INSTALL ducklake;
LOAD ducklake;
ATTACH {} AS lake (
  DATA_PATH {},
  METADATA_CATALOG 'ducklake_meta',
  DATA_INLINING_ROW_LIMIT 1000
);
CREATE TABLE lake.inlined_numbers(id INTEGER, label VARCHAR);
INSERT INTO lake.inlined_numbers VALUES
  (1, 'alpha'),
  (2, 'beta'),
  (3, 'gamma');
",
        duckdb_sql_string(&format!(
            "ducklake:sqlite:{}",
            catalog_path.to_string_lossy()
        )),
        duckdb_sql_string(&data_path.to_string_lossy())
    )
}

fn duckdb_produced_quack_nested_inlined_fixture_sql(
    catalog_path: &Path,
    data_path: &Path,
) -> String {
    format!(
        "
INSTALL ducklake;
LOAD ducklake;
ATTACH {} AS lake (
  DATA_PATH {},
  METADATA_CATALOG 'ducklake_meta',
  DATA_INLINING_ROW_LIMIT 1000
);
CREATE TABLE lake.inline_nested(
  id INTEGER,
  s STRUCT(a INTEGER, b VARCHAR),
  xs INTEGER[],
  attrs MAP(VARCHAR, INTEGER)
);
INSERT INTO lake.inline_nested VALUES
  (1, {{'a': 10, 'b': 'x'}}, [1, 2], map(['left', 'right'], [100, 200])),
  (2, {{'a': 20, 'b': 'y'}}, [3], map(['solo'], [300]));
",
        duckdb_sql_string(&format!(
            "ducklake:sqlite:{}",
            catalog_path.to_string_lossy()
        )),
        duckdb_sql_string(&data_path.to_string_lossy())
    )
}

fn duckdb_sql_string(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}
