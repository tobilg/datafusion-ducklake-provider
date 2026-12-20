#![cfg(feature = "duckdb")]

#[path = "support/upstream_syntax.rs"]
mod upstream_syntax;

use upstream_syntax::normalize_upstream_sqllogictest_syntax;

use std::collections::{HashMap, HashSet};
use std::fs;
use std::process::Command;
use std::sync::Arc;

use datafusion_ducklake_provider::datafusion::arrow::array::{
    Array, BinaryArray, BooleanArray, Date32Array, Decimal128Array, FixedSizeBinaryArray,
    Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, LargeBinaryArray,
    ListArray, MapArray, StringArray, StringViewArray, StructArray, Time32MillisecondArray,
    Time32SecondArray, Time64MicrosecondArray, Time64NanosecondArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray, UInt8Array,
    UInt16Array, UInt32Array, UInt64Array,
};
use datafusion_ducklake_provider::datafusion::arrow::datatypes::{DataType, Field, SchemaRef};
use datafusion_ducklake_provider::datafusion::catalog::{TableProvider, TableProviderFactory};
use datafusion_ducklake_provider::datafusion::common::{DFSchema, DataFusionError, TableReference};
use datafusion_ducklake_provider::datafusion::error::Result as DataFusionResult;
use datafusion_ducklake_provider::datafusion::execution::object_store::ObjectStoreUrl;
use datafusion_ducklake_provider::datafusion::logical_expr::{
    ColumnarValue, CreateExternalTable, Volatility, create_udf,
};
use datafusion_ducklake_provider::datafusion::object_store::{
    ObjectStoreExt, PutPayload, memory::InMemory, path::Path as ObjectStorePath,
};
use datafusion_ducklake_provider::datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_ducklake_provider::{
    DuckLakeCatalog, DuckLakeTable, DuckLakeTableFactory, RewriteDataFilesOptions,
    cleanup_old_files, cleanup_orphan_files, ducklake_sql, expire_snapshots,
    flush_inlined_data_for_catalog, merge_adjacent_files, register_ducklake_catalog,
    rewrite_data_files_with_options,
};
use ducklake_catalog::{Snapshot, SnapshotId, SnapshotSelector};
use ducklake_storage::{
    CatalogBackend, CleanupOldFilesOptions, ExpireSnapshotsOptions, catalog_settings,
    duckdb_file::DuckDbCatalog, plan_table_scan,
};
use tempfile::TempDir;

#[tokio::test]
async fn duckdb_file_insert_only_fixture_matches_datafusion() {
    let Some(fixture) = DuckDbFileFixture::try_new_insert_only() else {
        eprintln!(
            "skipping DuckDB-file oracle test: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let duckdb_rows = fixture.duckdb_query_rows("SELECT id, name FROM lake.numbers ORDER BY id");
    let datafusion_rows =
        datafusion_query_rows(fixture.catalog_path(), "numbers", "id, name", "id").await;

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_created_duckdb_file_catalog_version_matches_supported_version() {
    let Some(fixture) = DuckDbFileFixture::try_new_insert_only() else {
        eprintln!(
            "skipping DuckDB-file metadata-version oracle test: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let backend = DuckDbCatalog::new(fixture.catalog_path());
    let metadata = backend
        .metadata()
        .await
        .expect("DuckDB-created DuckDB-file DuckLake metadata should be readable");

    assert_eq!(metadata.version, duckdb_oracle_format_version());
}

#[tokio::test]
async fn upstream_ducklake_settings_duckdb_file_storage_helper_matches_duckdb() {
    let Some(fixture) = DuckDbFileFixture::try_new_insert_only() else {
        eprintln!(
            "skipping DuckDB-file settings oracle test: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let mut duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT catalog_type, extension_version IS NOT NULL, data_path IS NOT NULL \
         FROM ducklake_settings('lake')",
    );
    duckdb_rows.extend(
        fixture.duckdb_query_sqllogic_rows(
            "SELECT length(data_path) > 0 FROM ducklake_settings('lake')",
        ),
    );
    let datafusion_rows = duckdb_file_catalog_settings_rows(fixture.catalog_path()).await;

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_duckdb_file_default_path_layout_matches_storage_metadata() {
    let Some(fixture) = DuckDbFileFixture::try_new_for_default_path_metadata() else {
        eprintln!(
            "skipping DuckDB-file default-path oracle test: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = duckdb_file_default_path_layout_rows(&fixture).await;
    assert_eq!(
        datafusion_rows,
        vec![
            vec!["true".to_string()],
            vec!["1".to_string()],
            vec!["1".to_string()],
        ]
    );
}

#[tokio::test]
async fn duckdb_file_reads_datafusion_append() {
    let Some(fixture) = DuckDbFileFixture::try_new_insert_only() else {
        eprintln!(
            "skipping DuckDB-file oracle test: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_append_numbers(fixture.catalog_path()).await;
    let duckdb_rows = fixture.duckdb_query_rows("SELECT id, name FROM lake.numbers ORDER BY id");

    assert_eq!(
        datafusion_rows,
        vec![
            (1, "alpha".to_string()),
            (2, "beta".to_string()),
            (3, "gamma".to_string()),
            (4, "delta".to_string()),
            (5, "epsilon".to_string()),
        ]
    );
    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_file_reads_datafusion_partitioned_append() {
    let Some(fixture) = DuckDbFileFixture::try_new_partitioned_for_append() else {
        eprintln!(
            "skipping DuckDB-file partitioned append oracle test: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };
    // The test counts the files that small writes create.
    fixture.persist_data_inlining_row_limit(0).unwrap();

    let datafusion_rows = datafusion_append_partitioned_rows(fixture.catalog_path()).await;
    let duckdb_rows =
        fixture.duckdb_query_rows("SELECT part_key, value FROM lake.partitioned ORDER BY ALL");

    assert_eq!(
        datafusion_rows,
        vec![
            (0, "df-zero".to_string()),
            (0, "zero".to_string()),
            (1, "df-one".to_string()),
            (1, "one".to_string()),
            (2, "df-two".to_string()),
        ]
    );
    assert_eq!(
        latest_written_partition_values(fixture.catalog_path()).await,
        vec![
            Some("0".to_string()),
            Some("1".to_string()),
            Some("2".to_string())
        ]
    );
    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_file_reads_datafusion_partitioned_delete() {
    let Some(fixture) = DuckDbFileFixture::try_new_partitioned_for_append() else {
        eprintln!(
            "skipping DuckDB-file partitioned delete oracle test: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_delete_partitioned_row(fixture.catalog_path()).await;
    let duckdb_rows =
        fixture.duckdb_query_rows("SELECT part_key, value FROM lake.partitioned ORDER BY ALL");

    assert_eq!(datafusion_rows, vec![(1, "one".to_string())]);
    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_file_reads_datafusion_partitioned_update() {
    let Some(fixture) = DuckDbFileFixture::try_new_partitioned_for_append() else {
        eprintln!(
            "skipping DuckDB-file partitioned update oracle test: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_update_partitioned_row(fixture.catalog_path()).await;
    let duckdb_rows =
        fixture.duckdb_query_rows("SELECT part_key, value FROM lake.partitioned ORDER BY ALL");

    assert_eq!(
        datafusion_rows,
        vec![(0, "zero".to_string()), (2, "ONE".to_string())]
    );
    assert_eq!(
        latest_written_partition_values(fixture.catalog_path()).await,
        vec![Some("2".to_string())]
    );
    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_file_reads_datafusion_delete() {
    let Some(fixture) = DuckDbFileFixture::try_new_insert_only() else {
        eprintln!(
            "skipping DuckDB-file oracle test: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_delete_number(fixture.catalog_path()).await;
    let duckdb_rows = fixture.duckdb_query_rows("SELECT id, name FROM lake.numbers ORDER BY id");

    assert_eq!(
        datafusion_rows,
        vec![(1, "alpha".to_string()), (3, "gamma".to_string()),]
    );
    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_file_reads_datafusion_update() {
    let Some(fixture) = DuckDbFileFixture::try_new_insert_only() else {
        eprintln!(
            "skipping DuckDB-file oracle test: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_update_number(fixture.catalog_path()).await;
    let duckdb_rows = fixture.duckdb_query_rows("SELECT id, name FROM lake.numbers ORDER BY id");

    assert_eq!(
        datafusion_rows,
        vec![
            (1, "alpha".to_string()),
            (2, "BETA".to_string()),
            (3, "gamma".to_string()),
        ]
    );
    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_file_registered_object_store_rewrite_expire_merge_cleanup() {
    let Some(fixture) = DuckDbFileFixture::try_new_insert_only() else {
        eprintln!(
            "skipping DuckDB-file object-store maintenance test: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };
    // The test counts the files that small writes create.
    fixture.persist_data_inlining_row_limit(0).unwrap();

    let store = move_duckdb_file_fixture_data_to_memory_store(&fixture).await;
    let ctx = SessionContext::new();
    register_duckdb_file_memory_store(&ctx, Arc::clone(&store));

    let backend = Arc::new(DuckDbCatalog::new(fixture.catalog_path()));
    let table = DuckLakeTable::try_new(Arc::clone(&backend), "main", "numbers", None)
        .await
        .unwrap();
    ctx.register_table("numbers", Arc::new(table)).unwrap();

    assert_eq!(
        catalog_provider_rows(&ctx, "numbers").await,
        vec![
            (1, "alpha".to_string()),
            (2, "beta".to_string()),
            (3, "gamma".to_string()),
        ]
    );

    let inserted = ctx
        .sql("INSERT INTO numbers VALUES (4, 'delta'), (5, 'epsilon')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_dml_count(&inserted, 2);

    let deleted = ctx
        .sql("DELETE FROM numbers WHERE id = 2")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_dml_count(&deleted, 1);

    let delete_paths = duckdb_file_visible_delete_file_paths(backend.as_ref()).await;
    assert_eq!(delete_paths.len(), 1);
    for path in &delete_paths {
        assert_duckdb_file_memory_object_exists(store.as_ref(), path).await;
    }

    let rewritten = rewrite_data_files_with_options(
        &ctx.state(),
        backend.as_ref(),
        "main",
        "numbers",
        RewriteDataFilesOptions {
            delete_threshold: 0.0,
        },
    )
    .await
    .unwrap()
    .expect("delete-bearing DuckDB-file object-store source should rewrite");
    assert_eq!(rewritten.files_processed, 1);
    assert_eq!(rewritten.files_created, 1);
    assert_eq!(
        duckdb_file_visible_delete_file_paths(backend.as_ref())
            .await
            .len(),
        0
    );
    assert_eq!(
        catalog_provider_rows(&ctx, "numbers").await,
        vec![
            (1, "alpha".to_string()),
            (3, "gamma".to_string()),
            (4, "delta".to_string()),
            (5, "epsilon".to_string()),
        ]
    );

    let retained_after_rewrite = duckdb_file_visible_data_file_paths(backend.as_ref()).await;
    assert_eq!(retained_after_rewrite.len(), 2);
    for path in &retained_after_rewrite {
        assert_duckdb_file_memory_object_exists(store.as_ref(), path).await;
    }

    let snapshots = backend.snapshots().await.unwrap();
    let latest = duckdb_file_latest_snapshot(&snapshots);
    let expired_versions = snapshots
        .into_iter()
        .map(|snapshot| snapshot.snapshot_id)
        .filter(|snapshot| *snapshot != latest)
        .collect::<Vec<_>>();
    let expired = expire_snapshots(
        backend.as_ref(),
        ExpireSnapshotsOptions::versions(expired_versions),
    )
    .await
    .unwrap();
    assert!(!expired.is_empty());

    let scheduled_after_expire = duckdb_file_scheduled_paths(backend.as_ref()).await;
    assert!(scheduled_after_expire.len() >= 2);
    for path in &scheduled_after_expire {
        assert_duckdb_file_memory_object_exists(store.as_ref(), path).await;
    }

    let orphan_path = "main/numbers/orphan.parquet";
    store
        .put(
            &duckdb_file_memory_object_path(orphan_path),
            PutPayload::from_static(b"orphan"),
        )
        .await
        .unwrap();
    let orphan_url = format!("{DUCKDB_FILE_MEMORY_STORE_URL}/{orphan_path}");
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
    assert_duckdb_file_memory_object_exists(store.as_ref(), orphan_path).await;
    for path in &scheduled_after_expire {
        assert_duckdb_file_memory_object_exists(store.as_ref(), path).await;
    }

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
    assert_duckdb_file_memory_object_missing(store.as_ref(), orphan_path).await;
    for path in &scheduled_after_expire {
        assert_duckdb_file_memory_object_exists(store.as_ref(), path).await;
    }

    let cleaned = cleanup_old_files(
        &ctx.state(),
        backend.as_ref(),
        CleanupOldFilesOptions::cleanup_all(),
    )
    .await
    .unwrap();
    assert_eq!(cleaned.len(), scheduled_after_expire.len());
    assert!(
        duckdb_file_scheduled_paths(backend.as_ref())
            .await
            .is_empty()
    );
    for path in &scheduled_after_expire {
        assert_duckdb_file_memory_object_missing(store.as_ref(), path).await;
    }
    for path in &retained_after_rewrite {
        assert_duckdb_file_memory_object_exists(store.as_ref(), path).await;
    }

    let compacted = merge_adjacent_files(&ctx.state(), backend.as_ref(), "main", "numbers")
        .await
        .unwrap()
        .expect("DuckDB-file object-store files should compact after history expires");
    assert_eq!(compacted.files_processed, 2);
    assert_eq!(compacted.files_created, 1);

    let compacted_active_paths = duckdb_file_visible_data_file_paths(backend.as_ref()).await;
    assert_eq!(compacted_active_paths.len(), 1);
    assert_duckdb_file_memory_object_exists(store.as_ref(), &compacted_active_paths[0]).await;

    let scheduled_after_compaction = duckdb_file_scheduled_paths(backend.as_ref()).await;
    assert_eq!(scheduled_after_compaction.len(), 2);
    for path in &scheduled_after_compaction {
        assert_duckdb_file_memory_object_exists(store.as_ref(), path).await;
    }

    let cleaned = cleanup_old_files(
        &ctx.state(),
        backend.as_ref(),
        CleanupOldFilesOptions::cleanup_all(),
    )
    .await
    .unwrap();
    assert_eq!(cleaned.len(), scheduled_after_compaction.len());
    assert!(
        duckdb_file_scheduled_paths(backend.as_ref())
            .await
            .is_empty()
    );
    for path in &scheduled_after_compaction {
        assert_duckdb_file_memory_object_missing(store.as_ref(), path).await;
    }
    assert_duckdb_file_memory_object_exists(store.as_ref(), &compacted_active_paths[0]).await;
    assert_eq!(
        catalog_provider_rows(&ctx, "numbers").await,
        vec![
            (1, "alpha".to_string()),
            (3, "gamma".to_string()),
            (4, "delta".to_string()),
            (5, "epsilon".to_string()),
        ]
    );
}

#[tokio::test]
async fn duckdb_file_catalog_provider_lists_tables_for_show_tables() {
    let Some(fixture) = DuckDbFileFixture::try_new_insert_only() else {
        eprintln!(
            "skipping DuckDB-file oracle test: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let ctx = SessionContext::new_with_config(SessionConfig::new().with_information_schema(true));
    let backend = Arc::new(DuckDbCatalog::new(fixture.catalog_path()));
    register_ducklake_catalog(&ctx, "lake", backend)
        .await
        .unwrap();

    assert_eq!(
        show_lake_main_tables(&ctx).await,
        vec!["numbers".to_string()]
    );
}

#[tokio::test]
async fn duckdb_file_catalog_provider_refresh_updates_show_tables_listing() {
    let Some(fixture) = DuckDbFileFixture::try_new_insert_only() else {
        eprintln!(
            "skipping DuckDB-file oracle test: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let ctx = SessionContext::new_with_config(SessionConfig::new().with_information_schema(true));
    let backend = Arc::new(DuckDbCatalog::new(fixture.catalog_path()));
    let catalog = Arc::new(DuckLakeCatalog::try_new(backend).await.unwrap());
    ctx.register_catalog("lake", catalog.clone());

    assert_eq!(
        show_lake_main_tables(&ctx).await,
        vec!["numbers".to_string()]
    );

    fixture
        .add_late_numbers_table()
        .expect("DuckDB should add a second table to the fixture catalog");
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
async fn duckdb_file_registered_object_store_partitioned_rewrite_expire_merge_cleanup() {
    let Some(fixture) = DuckDbFileFixture::try_new_partitioned_for_append() else {
        eprintln!(
            "skipping DuckDB-file partitioned registered object-store maintenance test: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };
    // The test counts the files that small writes create.
    fixture.persist_data_inlining_row_limit(0).unwrap();

    let store = move_duckdb_file_fixture_table_data_to_memory_store(&fixture, "partitioned").await;
    let ctx = SessionContext::new();
    register_duckdb_file_memory_store(&ctx, Arc::clone(&store));

    let backend = Arc::new(DuckDbCatalog::new(fixture.catalog_path()));
    let table = DuckLakeTable::try_new(Arc::clone(&backend), "main", "partitioned", None)
        .await
        .unwrap();
    ctx.register_table("partitioned", Arc::new(table)).unwrap();

    assert_eq!(
        catalog_provider_rows_for_columns(&ctx, "partitioned", "part_key", "value").await,
        vec![(0, "zero".to_string()), (1, "one".to_string())]
    );
    assert_eq!(
        duckdb_file_visible_partition_values(backend.as_ref(), "partitioned").await,
        vec![Some("0".to_string()), Some("1".to_string())]
    );

    let inserted = ctx
        .sql(
            "INSERT INTO partitioned VALUES \
             (0, 'df-zero'), (1, 'df-one'), (2, 'df-two')",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_dml_count(&inserted, 3);
    assert_eq!(
        catalog_provider_rows_for_columns(&ctx, "partitioned", "part_key", "value").await,
        vec![
            (0, "df-zero".to_string()),
            (0, "zero".to_string()),
            (1, "df-one".to_string()),
            (1, "one".to_string()),
            (2, "df-two".to_string()),
        ]
    );

    let deleted = ctx
        .sql("DELETE FROM partitioned WHERE part_key = 0 AND value = 'zero'")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_dml_count(&deleted, 1);
    let delete_paths =
        duckdb_file_visible_table_delete_file_paths(backend.as_ref(), "partitioned").await;
    assert_eq!(delete_paths.len(), 1);
    assert_duckdb_file_memory_object_exists(store.as_ref(), &delete_paths[0]).await;

    let rewritten = rewrite_data_files_with_options(
        &ctx.state(),
        backend.as_ref(),
        "main",
        "partitioned",
        RewriteDataFilesOptions {
            delete_threshold: 0.0,
        },
    )
    .await
    .unwrap()
    .expect("delete-bearing partitioned DuckDB-file source should rewrite");
    assert_eq!(rewritten.files_processed, 1);
    assert_eq!(rewritten.files_created, 0);
    assert!(
        duckdb_file_visible_table_delete_file_paths(backend.as_ref(), "partitioned")
            .await
            .is_empty()
    );
    assert_eq!(
        catalog_provider_rows_for_columns(&ctx, "partitioned", "part_key", "value").await,
        vec![
            (0, "df-zero".to_string()),
            (1, "df-one".to_string()),
            (1, "one".to_string()),
            (2, "df-two".to_string()),
        ]
    );

    let snapshots = backend.snapshots().await.unwrap();
    let latest = duckdb_file_latest_snapshot(&snapshots);
    let expired_versions = snapshots
        .into_iter()
        .map(|snapshot| snapshot.snapshot_id)
        .filter(|snapshot| *snapshot != latest)
        .collect::<Vec<_>>();
    let expired = expire_snapshots(
        backend.as_ref(),
        ExpireSnapshotsOptions::versions(expired_versions),
    )
    .await
    .unwrap();
    assert!(!expired.is_empty());

    let scheduled_after_expire = duckdb_file_scheduled_paths(backend.as_ref()).await;
    assert!(!scheduled_after_expire.is_empty());
    for path in &scheduled_after_expire {
        assert_duckdb_file_memory_object_exists(store.as_ref(), path).await;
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
        assert_duckdb_file_memory_object_missing(store.as_ref(), path).await;
    }

    let pre_merge_paths =
        duckdb_file_visible_table_data_file_paths(backend.as_ref(), "partitioned").await;
    assert!(
        pre_merge_paths.len() >= 3,
        "expected partitioned active files before merge, got {pre_merge_paths:?}"
    );
    for path in &pre_merge_paths {
        assert_duckdb_file_memory_object_exists(store.as_ref(), path).await;
    }

    let compacted = merge_adjacent_files(&ctx.state(), backend.as_ref(), "main", "partitioned")
        .await
        .unwrap()
        .expect("partitioned DuckDB-file object-store files should compact after history expires");
    assert!(compacted.files_processed >= 2);
    assert!(compacted.files_created >= 1);
    assert_eq!(
        duckdb_file_visible_partition_values(backend.as_ref(), "partitioned").await,
        vec![
            Some("0".to_string()),
            Some("1".to_string()),
            Some("2".to_string())
        ]
    );

    let scheduled_after_merge = duckdb_file_scheduled_paths(backend.as_ref()).await;
    assert!(!scheduled_after_merge.is_empty());
    for path in &scheduled_after_merge {
        assert_duckdb_file_memory_object_exists(store.as_ref(), path).await;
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
        assert_duckdb_file_memory_object_missing(store.as_ref(), path).await;
    }

    let final_paths =
        duckdb_file_visible_table_data_file_paths(backend.as_ref(), "partitioned").await;
    assert!(!final_paths.is_empty());
    for path in &final_paths {
        assert_duckdb_file_memory_object_exists(store.as_ref(), path).await;
    }
    assert_eq!(
        catalog_provider_rows_for_columns(&ctx, "partitioned", "part_key", "value").await,
        vec![
            (0, "df-zero".to_string()),
            (1, "df-one".to_string()),
            (1, "one".to_string()),
            (2, "df-two".to_string()),
        ]
    );
}

#[tokio::test]
async fn duckdb_file_catalog_provider_create_drop_table_matches_duckdb_metadata() {
    let Some(fixture) = DuckDbFileFixture::try_new_insert_only() else {
        eprintln!(
            "skipping DuckDB-file catalog-provider CREATE/DROP TABLE oracle test: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let base_snapshot = duckdb_file_catalog_scalar_i64(
        fixture.catalog_path(),
        "SELECT MAX(snapshot_id) FROM ducklake_snapshot",
    );

    let ctx = SessionContext::new_with_config(SessionConfig::new().with_information_schema(true));
    let backend = Arc::new(DuckDbCatalog::new(fixture.catalog_path()));
    register_ducklake_catalog(&ctx, "lake", backend)
        .await
        .unwrap();

    ctx.sql("CREATE TABLE lake.main.created (id INT NOT NULL, name VARCHAR)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    assert_eq!(
        show_lake_main_tables(&ctx).await,
        vec!["created".to_string(), "numbers".to_string()]
    );
    let datafusion_rows = catalog_provider_rows(&ctx, "lake.main.created").await;
    let duckdb_rows = fixture.duckdb_query_rows("SELECT id, name FROM lake.created ORDER BY id");
    assert_eq!(datafusion_rows, Vec::<(i32, String)>::new());
    assert_eq!(datafusion_rows, duckdb_rows);

    let create_snapshot = base_snapshot + 1;
    let created_table_id = duckdb_file_catalog_scalar_i64(
        fixture.catalog_path(),
        "SELECT table_id FROM ducklake_table WHERE table_name = 'created'",
    );
    assert_eq!(
        duckdb_file_catalog_scalar_i64(
            fixture.catalog_path(),
            &format!(
                "SELECT COUNT(*) FROM ducklake_table \
                 WHERE table_id = {created_table_id} \
                   AND begin_snapshot = {create_snapshot} \
                   AND end_snapshot IS NULL"
            ),
        ),
        1
    );
    assert_eq!(
        duckdb_file_catalog_scalar_i64(
            fixture.catalog_path(),
            &format!(
                "SELECT COUNT(*) FROM ducklake_column \
                 WHERE table_id = {created_table_id} \
                   AND begin_snapshot = {create_snapshot} \
                   AND end_snapshot IS NULL"
            ),
        ),
        2
    );
    assert_eq!(
        duckdb_file_catalog_scalar_i64(
            fixture.catalog_path(),
            &format!(
                "SELECT COUNT(*) FROM ducklake_snapshot_changes \
                 WHERE snapshot_id = {create_snapshot} \
                   AND changes_made = 'created_table:\"main\".\"created\"'"
            ),
        ),
        1
    );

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
    let drop_snapshot = base_snapshot + 2;
    assert_eq!(
        duckdb_file_catalog_scalar_i64(
            fixture.catalog_path(),
            "SELECT MAX(snapshot_id) FROM ducklake_snapshot",
        ),
        drop_snapshot
    );
    assert_eq!(
        duckdb_file_catalog_scalar_i64(
            fixture.catalog_path(),
            &format!(
                "SELECT end_snapshot FROM ducklake_table \
                 WHERE table_id = {created_table_id}"
            ),
        ),
        drop_snapshot
    );
    assert_eq!(
        duckdb_file_catalog_scalar_i64(
            fixture.catalog_path(),
            &format!(
                "SELECT COUNT(*) FROM ducklake_column \
                 WHERE table_id = {created_table_id} \
                   AND end_snapshot IS NULL"
            ),
        ),
        0
    );
    assert_eq!(
        duckdb_file_catalog_scalar_string(
            fixture.catalog_path(),
            &format!(
                "SELECT changes_made FROM ducklake_snapshot_changes \
                 WHERE snapshot_id = {drop_snapshot}"
            ),
        ),
        format!("dropped_table:{created_table_id}")
    );
}

#[tokio::test]
async fn duckdb_file_catalog_provider_create_view_matches_duckdb_metadata() {
    let Some(fixture) = DuckDbFileFixture::try_new_insert_only() else {
        eprintln!(
            "skipping DuckDB-file catalog-provider CREATE VIEW oracle test: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let base_snapshot = duckdb_file_catalog_scalar_i64(
        fixture.catalog_path(),
        "SELECT MAX(snapshot_id) FROM ducklake_snapshot",
    );

    let ctx = SessionContext::new_with_config(SessionConfig::new().with_information_schema(true));
    let backend = Arc::new(DuckDbCatalog::new(fixture.catalog_path()));
    register_ducklake_catalog(&ctx, "lake", backend)
        .await
        .unwrap();

    ctx.sql(
        "CREATE VIEW lake.main.v_created AS \
         SELECT id, name FROM lake.main.numbers WHERE id >= 2",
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
    let datafusion_rows = catalog_provider_rows(&ctx, "lake.main.v_created").await;
    let duckdb_rows = fixture.duckdb_query_rows("SELECT id, name FROM lake.v_created ORDER BY id");
    assert_eq!(
        datafusion_rows,
        vec![(2, "beta".to_string()), (3, "gamma".to_string())]
    );
    assert_eq!(datafusion_rows, duckdb_rows);

    let create_snapshot = base_snapshot + 1;
    let created_view_id = duckdb_file_catalog_scalar_i64(
        fixture.catalog_path(),
        "SELECT view_id FROM ducklake_view WHERE view_name = 'v_created'",
    );
    assert_eq!(
        duckdb_file_catalog_scalar_i64(
            fixture.catalog_path(),
            &format!(
                "SELECT COUNT(*) FROM ducklake_view \
                 WHERE view_id = {created_view_id} \
                   AND begin_snapshot = {create_snapshot} \
                   AND end_snapshot IS NULL \
                   AND dialect = 'duckdb' \
                   AND sql = 'SELECT id, name FROM {{DUCKLAKE_CATALOG}}.numbers WHERE id >= 2' \
                   AND column_aliases = ''"
            ),
        ),
        1
    );
    assert_eq!(
        duckdb_file_catalog_scalar_i64(
            fixture.catalog_path(),
            &format!(
                "SELECT COUNT(*) FROM ducklake_snapshot_changes \
                 WHERE snapshot_id = {create_snapshot} \
                   AND changes_made = 'created_view:\"main\".\"v_created\"'"
            ),
        ),
        1
    );
}

#[tokio::test]
async fn duckdb_file_catalog_provider_create_view_aliases_match_duckdb_metadata() {
    let Some(fixture) = DuckDbFileFixture::try_new_insert_only() else {
        eprintln!(
            "skipping DuckDB-file catalog-provider CREATE VIEW alias oracle test: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let ctx = SessionContext::new_with_config(SessionConfig::new().with_information_schema(true));
    let backend = Arc::new(DuckDbCatalog::new(fixture.catalog_path()));
    register_ducklake_catalog(&ctx, "lake", backend)
        .await
        .unwrap();

    ctx.sql(
        "CREATE VIEW lake.main.v_alias(ident, label) AS \
         SELECT id AS x, name AS y FROM lake.main.numbers WHERE id = 1",
    )
    .await
    .unwrap()
    .collect()
    .await
    .unwrap();

    let batches = ctx
        .sql("SELECT ident, label FROM lake.main.v_alias")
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
    let labels = string_values(batches[0].column(1).as_ref());
    let datafusion_rows = ids.values().iter().copied().zip(labels).collect::<Vec<_>>();
    let duckdb_rows = fixture.duckdb_query_rows("SELECT ident, label FROM lake.v_alias");
    assert_eq!(datafusion_rows, vec![(1, "alpha".to_string())]);
    assert_eq!(datafusion_rows, duckdb_rows);

    assert_eq!(
        duckdb_file_catalog_scalar_i64(
            fixture.catalog_path(),
            "SELECT COUNT(*) FROM ducklake_view \
             WHERE view_name = 'v_alias' \
               AND sql = 'SELECT id AS x, name AS y FROM {DUCKLAKE_CATALOG}.numbers WHERE id = 1' \
               AND column_aliases = '\"ident\",\"label\"'"
        ),
        1
    );
}

#[tokio::test]
async fn duckdb_file_catalog_provider_create_drop_schema_matches_duckdb_metadata() {
    let Some(fixture) = DuckDbFileFixture::try_new_insert_only() else {
        eprintln!(
            "skipping DuckDB-file catalog-provider CREATE/DROP SCHEMA oracle test: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let ctx = SessionContext::new_with_config(SessionConfig::new().with_information_schema(true));
    let backend = Arc::new(DuckDbCatalog::new(fixture.catalog_path()));
    register_ducklake_catalog(&ctx, "lake", backend)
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

    let schema_id = duckdb_file_catalog_scalar_i64(
        fixture.catalog_path(),
        "SELECT schema_id FROM ducklake_schema WHERE schema_name = 'analytics'",
    );
    let table_id = duckdb_file_catalog_scalar_i64(
        fixture.catalog_path(),
        "SELECT table_id FROM ducklake_table WHERE table_name = 'created'",
    );
    let view_id = duckdb_file_catalog_scalar_i64(
        fixture.catalog_path(),
        "SELECT view_id FROM ducklake_view WHERE view_name = 'v_created'",
    );
    let latest_snapshot = duckdb_file_catalog_scalar_i64(
        fixture.catalog_path(),
        "SELECT MAX(snapshot_id) FROM ducklake_snapshot",
    );
    assert_eq!(
        duckdb_file_catalog_scalar_i64(
            fixture.catalog_path(),
            &format!(
                "SELECT COUNT(*) FROM ducklake_schema \
                 WHERE schema_id = {schema_id} AND end_snapshot = {latest_snapshot}"
            ),
        ),
        1
    );
    assert_eq!(
        duckdb_file_catalog_scalar_i64(
            fixture.catalog_path(),
            &format!(
                "SELECT COUNT(*) FROM ducklake_table \
                 WHERE table_id = {table_id} AND end_snapshot = {latest_snapshot}"
            ),
        ),
        1
    );
    assert_eq!(
        duckdb_file_catalog_scalar_i64(
            fixture.catalog_path(),
            &format!(
                "SELECT COUNT(*) FROM ducklake_view \
                 WHERE view_id = {view_id} \
                   AND end_snapshot = {latest_snapshot} \
                   AND sql = 'SELECT id, label FROM {{DUCKLAKE_CATALOG}}.analytics.created'"
            ),
        ),
        1
    );
    assert_eq!(
        duckdb_file_catalog_scalar_i64(
            fixture.catalog_path(),
            &format!(
                "SELECT COUNT(*) FROM ducklake_snapshot_changes \
                 WHERE snapshot_id = {latest_snapshot} \
                   AND changes_made = 'dropped_schema:{schema_id},dropped_table:{table_id},dropped_view:{view_id}'"
            ),
        ),
        1
    );
}

#[tokio::test]
async fn duckdb_file_catalog_provider_drop_view_closes_view_metadata() {
    let Some(fixture) = DuckDbFileFixture::try_new_insert_only() else {
        eprintln!(
            "skipping DuckDB-file oracle test: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };
    fixture
        .add_numbers_view()
        .expect("DuckDB should add a view to the fixture catalog");

    let view_id = duckdb_file_catalog_scalar_i64(
        fixture.catalog_path(),
        "SELECT view_id FROM ducklake_view WHERE view_name = 'v_numbers'",
    );

    let ctx = SessionContext::new_with_config(SessionConfig::new().with_information_schema(true));
    let backend = Arc::new(DuckDbCatalog::new(fixture.catalog_path()));
    register_ducklake_catalog(&ctx, "lake", backend)
        .await
        .unwrap();

    assert_eq!(
        show_lake_main_tables(&ctx).await,
        vec!["numbers".to_string(), "v_numbers".to_string()]
    );
    assert_eq!(
        catalog_provider_rows(&ctx, "lake.main.v_numbers").await,
        vec![(2, "beta".to_string()), (3, "gamma".to_string())]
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
    let view_end = duckdb_file_catalog_scalar_i64(
        fixture.catalog_path(),
        "SELECT end_snapshot FROM ducklake_view WHERE view_name = 'v_numbers'",
    );
    let latest_snapshot = duckdb_file_catalog_scalar_i64(
        fixture.catalog_path(),
        "SELECT MAX(snapshot_id) FROM ducklake_snapshot",
    );
    assert_eq!(view_end, latest_snapshot);
    assert_eq!(
        duckdb_file_catalog_scalar_string(
            fixture.catalog_path(),
            &format!(
                "SELECT changes_made FROM ducklake_snapshot_changes WHERE snapshot_id = {latest_snapshot}"
            ),
        ),
        format!("dropped_view:{view_id}")
    );
}

#[tokio::test]
async fn duckdb_file_catalog_provider_create_table_as_matches_duckdb() {
    let Some(fixture) = DuckDbFileFixture::try_new_insert_only() else {
        eprintln!(
            "skipping DuckDB-file CTAS catalog-provider test: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let ctx = SessionContext::new_with_config(SessionConfig::new().with_information_schema(true));
    let backend = Arc::new(DuckDbCatalog::new(fixture.catalog_path()));
    register_ducklake_catalog(&ctx, "lake", backend)
        .await
        .unwrap();

    ctx.sql(
        "CREATE TABLE lake.main.ctas AS \
         SELECT CAST(7 AS INT) AS id, 'seven' AS name \
         UNION ALL \
         SELECT CAST(8 AS INT) AS id, 'eight' AS name",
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

    let datafusion_rows = catalog_provider_rows(&ctx, "lake.main.ctas").await;
    let duckdb_rows = fixture.duckdb_query_rows("SELECT id, name FROM lake.ctas ORDER BY id");
    assert_eq!(
        datafusion_rows,
        vec![(7, "seven".to_string()), (8, "eight".to_string())]
    );
    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_file_table_factory_creates_provider() {
    let Some(fixture) = DuckDbFileFixture::try_new_insert_only() else {
        eprintln!(
            "skipping DuckDB-file oracle test: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let ctx = SessionContext::new();
    let factory = DuckLakeTableFactory;
    let cmd = CreateExternalTable::builder(
        TableReference::bare("numbers"),
        fixture.catalog_path().display().to_string(),
        "ducklake",
        Arc::new(DFSchema::empty()),
    )
    .with_options(HashMap::from([
        ("backend".to_string(), "duckdb".to_string()),
        ("schema".to_string(), "main".to_string()),
        ("table".to_string(), "numbers".to_string()),
    ]))
    .build();

    let table = factory.create(&ctx.state(), &cmd).await.unwrap();
    ctx.register_table("numbers_from_factory", table).unwrap();

    let batches = ctx
        .sql("SELECT id, name FROM numbers_from_factory ORDER BY id")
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
    let names = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();

    assert_eq!(ids.values(), &[1, 2, 3]);
    assert_eq!(names.value(0), "alpha");
    assert_eq!(names.value(1), "beta");
    assert_eq!(names.value(2), "gamma");
}

#[tokio::test]
async fn duckdb_file_table_factory_selects_metadata_schema() {
    let Some(fixture) = DuckDbFileFixture::try_new_multiple_metadata_schemas() else {
        eprintln!(
            "skipping DuckDB-file metadata schema oracle test: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let s1_duckdb_rows = fixture.duckdb_query_strings_with_metadata_schema(
        "metadata_s1",
        "ducklake_files_s1",
        "SELECT CAST(i AS VARCHAR) AS value FROM lake.tbl ORDER BY value",
    );
    let s2_duckdb_rows = fixture.duckdb_query_strings_with_metadata_schema(
        "metadata_s2",
        "ducklake_files_s2",
        "SELECT s FROM lake.tbl ORDER BY s",
    );

    let s1_datafusion_rows = duckdb_file_factory_query_strings_with_metadata_schema(
        fixture.catalog_path(),
        "metadata_s1",
        "tbl_s1",
        "SELECT CAST(i AS VARCHAR) AS value FROM tbl_s1 ORDER BY value",
    )
    .await;
    let s2_datafusion_rows = duckdb_file_factory_query_strings_with_metadata_schema(
        fixture.catalog_path(),
        "metadata_s2",
        "tbl_s2",
        "SELECT s FROM tbl_s2 ORDER BY s",
    )
    .await;

    assert_eq!(s1_duckdb_rows, vec!["42".to_string()]);
    assert_eq!(s2_duckdb_rows, vec!["hello world".to_string()]);
    assert_eq!(s1_datafusion_rows, s1_duckdb_rows);
    assert_eq!(s2_datafusion_rows, s2_duckdb_rows);
}

#[tokio::test]
async fn duckdb_file_inlined_fixture_matches_datafusion() {
    let Some(fixture) = DuckDbFileFixture::try_new_inlined(false) else {
        eprintln!(
            "skipping DuckDB-file oracle test: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let duckdb_rows = fixture.duckdb_query_rows("SELECT id, name FROM lake.numbers ORDER BY id");
    let datafusion_rows =
        datafusion_query_rows(fixture.catalog_path(), "numbers", "id, name", "id").await;

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_file_inlined_delete_fixture_matches_datafusion() {
    let Some(fixture) = DuckDbFileFixture::try_new_inlined(true) else {
        eprintln!(
            "skipping DuckDB-file oracle test: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let duckdb_rows = fixture.duckdb_query_rows("SELECT id, name FROM lake.numbers ORDER BY id");
    let datafusion_rows =
        datafusion_query_rows(fixture.catalog_path(), "numbers", "id, name", "id").await;

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_file_provider_flush_inlined_data_matches_duckdb() {
    let Some(fixture) = DuckDbFileFixture::try_new_inlined(false) else {
        eprintln!(
            "skipping DuckDB-file flush-inlined-data oracle test: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let ctx = SessionContext::new();
    let backend = DuckDbCatalog::new(fixture.catalog_path());
    let results = flush_inlined_data_for_catalog(&ctx.state(), &backend, None, None)
        .await
        .unwrap();

    assert_eq!(results.len(), 1);
    assert_eq!(results[0].schema_name, "main");
    assert_eq!(results[0].table_name, "numbers");
    assert_eq!(results[0].rows_flushed, 3);
    assert_eq!(results[0].files_created, 1);

    let duckdb_rows = fixture.duckdb_query_rows("SELECT id, name FROM lake.numbers ORDER BY id");
    let datafusion_rows =
        datafusion_query_rows(fixture.catalog_path(), "numbers", "id, name", "id").await;
    let duckdb_v2 = fixture
        .duckdb_query_rows("SELECT id, name FROM lake.numbers AT (VERSION => 2) ORDER BY id");
    let datafusion_v2 = datafusion_query_rows_with_selector(
        fixture.catalog_path(),
        "numbers",
        "id, name",
        "id",
        Some(SnapshotSelector::Version(SnapshotId(2))),
    )
    .await;

    assert_eq!(
        datafusion_rows,
        vec![
            (1, "alpha".to_string()),
            (2, "beta".to_string()),
            (3, "gamma".to_string()),
        ]
    );
    assert_eq!(datafusion_rows, duckdb_rows);
    assert_eq!(datafusion_v2, duckdb_v2);
    assert_eq!(
        duckdb_file_inlined_truncate_counts(fixture.catalog_path()),
        (results[0].snapshot.0, 0, 0)
    );
    assert_eq!(
        duckdb_file_catalog_scalar_i64(
            fixture.catalog_path(),
            "SELECT COUNT(*) FROM ducklake_data_file WHERE end_snapshot IS NULL"
        ),
        1
    );
}

#[tokio::test]
async fn duckdb_file_provider_flush_inlined_file_deletions_matches_duckdb() {
    let Some(fixture) = DuckDbFileFixture::try_new_file_backed_with_delete_inlining() else {
        eprintln!(
            "skipping DuckDB-file flush-inlined-delete oracle test: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let pre_delete_snapshot = duckdb_file_catalog_scalar_i64(
        fixture.catalog_path(),
        "SELECT COALESCE(MAX(snapshot_id), 0) FROM ducklake_snapshot",
    );
    let pre_delete_duckdb = fixture.duckdb_query_rows(&format!(
        "SELECT id, name FROM lake.numbers AT (VERSION => {pre_delete_snapshot}) ORDER BY id"
    ));
    let pre_delete_datafusion = datafusion_query_rows_with_selector(
        fixture.catalog_path(),
        "numbers",
        "id, name",
        "id",
        Some(SnapshotSelector::Version(SnapshotId(pre_delete_snapshot))),
    )
    .await;
    assert_eq!(
        pre_delete_datafusion,
        vec![
            (1, "alpha".to_string()),
            (2, "beta".to_string()),
            (3, "gamma".to_string()),
            (4, "delta".to_string()),
        ]
    );
    assert_eq!(pre_delete_datafusion, pre_delete_duckdb);
    assert_eq!(
        duckdb_file_catalog_scalar_i64(
            fixture.catalog_path(),
            "SELECT COUNT(*) FROM ducklake_data_file WHERE end_snapshot IS NULL"
        ),
        1
    );
    assert_eq!(
        duckdb_file_catalog_scalar_i64(
            fixture.catalog_path(),
            "SELECT COUNT(*) FROM ducklake_delete_file WHERE end_snapshot IS NULL"
        ),
        0
    );

    let ctx = SessionContext::new();
    let backend = Arc::new(DuckDbCatalog::new(fixture.catalog_path()));
    let table = DuckLakeTable::try_new(Arc::clone(&backend), "main", "numbers", None)
        .await
        .unwrap();
    ctx.register_table("numbers", Arc::new(table)).unwrap();

    let deleted = ctx
        .sql("DELETE FROM numbers WHERE id = 2 OR id = 4")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_dml_count(&deleted, 2);

    let delete_snapshot = duckdb_file_catalog_scalar_i64(
        fixture.catalog_path(),
        "SELECT COALESCE(MAX(snapshot_id), 0) FROM ducklake_snapshot",
    );
    assert_eq!(delete_snapshot, pre_delete_snapshot + 1);
    let after_delete_duckdb =
        fixture.duckdb_query_rows("SELECT id, name FROM lake.numbers ORDER BY id");
    let after_delete_datafusion =
        datafusion_query_rows(fixture.catalog_path(), "numbers", "id, name", "id").await;
    assert_eq!(
        after_delete_datafusion,
        vec![(1, "alpha".to_string()), (3, "gamma".to_string())]
    );
    assert_eq!(after_delete_datafusion, after_delete_duckdb);
    assert_eq!(
        duckdb_file_inlined_delete_count(fixture.catalog_path(), 1),
        2
    );
    assert_eq!(
        duckdb_file_catalog_scalar_i64(
            fixture.catalog_path(),
            "SELECT COUNT(*) FROM ducklake_delete_file WHERE end_snapshot IS NULL"
        ),
        0
    );

    let flush_results =
        flush_inlined_data_for_catalog(&ctx.state(), backend.as_ref(), None, Some("numbers"))
            .await
            .unwrap();
    assert!(
        flush_results.is_empty(),
        "DuckDB-compatible delete-only flush reports no rows_flushed result"
    );

    let flush_snapshot = duckdb_file_catalog_scalar_i64(
        fixture.catalog_path(),
        "SELECT COALESCE(MAX(snapshot_id), 0) FROM ducklake_snapshot",
    );
    assert_eq!(flush_snapshot, delete_snapshot + 1);
    assert_eq!(
        duckdb_file_inlined_delete_count(fixture.catalog_path(), 1),
        0
    );
    assert_eq!(
        duckdb_file_active_delete_file_summary(fixture.catalog_path()),
        (
            1,
            2,
            delete_snapshot,
            delete_snapshot,
            "parquet".to_string()
        )
    );
    let plan = plan_table_scan(
        backend.as_ref(),
        "main",
        "numbers",
        SnapshotSelector::Latest,
    )
    .await
    .unwrap();
    let resolved_delete_paths = plan
        .files
        .iter()
        .filter_map(|file| file.resolved_delete_path.as_deref())
        .collect::<Vec<_>>();
    assert_eq!(resolved_delete_paths.len(), 1);
    assert!(
        std::path::Path::new(resolved_delete_paths[0]).exists(),
        "provider flush should create a materialized delete file at {}",
        resolved_delete_paths[0]
    );

    let after_flush_duckdb =
        fixture.duckdb_query_rows("SELECT id, name FROM lake.numbers ORDER BY id");
    let after_flush_datafusion =
        datafusion_query_rows(fixture.catalog_path(), "numbers", "id, name", "id").await;
    let delete_version_duckdb = fixture.duckdb_query_rows(&format!(
        "SELECT id, name FROM lake.numbers AT (VERSION => {delete_snapshot}) ORDER BY id"
    ));
    let delete_version_datafusion = datafusion_query_rows_with_selector(
        fixture.catalog_path(),
        "numbers",
        "id, name",
        "id",
        Some(SnapshotSelector::Version(SnapshotId(delete_snapshot))),
    )
    .await;

    assert_eq!(after_flush_datafusion, after_delete_datafusion);
    assert_eq!(after_flush_datafusion, after_flush_duckdb);
    assert_eq!(delete_version_datafusion, after_delete_datafusion);
    assert_eq!(delete_version_datafusion, delete_version_duckdb);
}

#[tokio::test]
async fn duckdb_file_reads_datafusion_inlined_truncate() {
    let Some(fixture) = DuckDbFileFixture::try_new_inlined(false) else {
        eprintln!(
            "skipping DuckDB-file inlined truncate oracle test: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_latest = datafusion_truncate_inlined_numbers(fixture.catalog_path()).await;
    let duckdb_latest = fixture.duckdb_query_rows("SELECT id, name FROM lake.numbers ORDER BY id");
    let datafusion_v2 = datafusion_query_rows_with_selector(
        fixture.catalog_path(),
        "numbers",
        "id, name",
        "id",
        Some(SnapshotSelector::Version(SnapshotId(2))),
    )
    .await;
    let duckdb_v2 = fixture
        .duckdb_query_rows("SELECT id, name FROM lake.numbers AT (VERSION => 2) ORDER BY id");

    assert_eq!(datafusion_latest, Vec::<(i32, String)>::new());
    assert_eq!(datafusion_latest, duckdb_latest);
    assert_eq!(datafusion_v2, duckdb_v2);
    assert_eq!(
        duckdb_file_inlined_truncate_counts(fixture.catalog_path()),
        (3, 0, 3)
    );
}

#[tokio::test]
async fn duckdb_file_parquet_delete_fixture_matches_datafusion() {
    let Some(fixture) = DuckDbFileFixture::try_new_parquet_delete() else {
        eprintln!(
            "skipping DuckDB-file oracle test: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let duckdb_rows = fixture.duckdb_query_rows("SELECT id, name FROM lake.numbers ORDER BY id");
    let datafusion_rows =
        datafusion_query_rows(fixture.catalog_path(), "numbers", "id, name", "id").await;

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_file_deletion_vector_fixture_matches_datafusion() {
    let Some(fixture) = DuckDbFileFixture::try_new_deletion_vector_delete() else {
        eprintln!(
            "skipping DuckDB-file oracle test: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let duckdb_rows = fixture.duckdb_query_rows("SELECT id, name FROM lake.numbers ORDER BY id");
    let datafusion_rows =
        datafusion_query_rows(fixture.catalog_path(), "numbers", "id, name", "id").await;

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_file_schema_evolution_fixture_matches_datafusion() {
    let Some(fixture) = DuckDbFileFixture::try_new_schema_evolution() else {
        eprintln!(
            "skipping DuckDB-file oracle test: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let duckdb_rows =
        fixture.duckdb_query_rows("SELECT ident, note FROM lake.evolved ORDER BY ident");
    let datafusion_rows =
        datafusion_query_rows(fixture.catalog_path(), "evolved", "ident, note", "ident").await;

    assert_eq!(datafusion_rows, duckdb_rows);
    assert_duckdb_file_snapshot_queries_match_datafusion(
        &fixture,
        "evolved",
        "lake.evolved",
        "ident, note",
        "ident",
        1,
        false,
        "schema evolution",
    )
    .await;
}

#[tokio::test]
async fn duckdb_file_delete_after_schema_evolution_fixture_matches_datafusion() {
    let Some(fixture) = DuckDbFileFixture::try_new_delete_after_schema_evolution() else {
        eprintln!(
            "skipping DuckDB-file oracle test: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let duckdb_rows =
        fixture.duckdb_query_rows("SELECT ident, note FROM lake.del_evo ORDER BY ident");
    let datafusion_rows =
        datafusion_query_rows(fixture.catalog_path(), "del_evo", "ident, note", "ident").await;

    assert_eq!(datafusion_rows, duckdb_rows);
    assert_duckdb_file_snapshot_queries_match_datafusion(
        &fixture,
        "del_evo",
        "lake.del_evo",
        "ident, note",
        "ident",
        2,
        true,
        "delete after schema evolution",
    )
    .await;
}

#[tokio::test]
async fn duckdb_file_partial_file_schema_evolution_fixture_matches_datafusion() {
    let Some(fixture) = DuckDbFileFixture::try_new_partial_file_schema_evolution() else {
        eprintln!(
            "skipping DuckDB-file oracle test: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let duckdb_rows =
        fixture.duckdb_query_rows("SELECT ident, note FROM lake.partial_evo ORDER BY ident");
    let datafusion_rows = datafusion_query_rows(
        fixture.catalog_path(),
        "partial_evo",
        "ident, note",
        "ident",
    )
    .await;

    assert_eq!(datafusion_rows, duckdb_rows);
    assert_duckdb_file_snapshot_queries_match_datafusion(
        &fixture,
        "partial_evo",
        "lake.partial_evo",
        "ident, note",
        "ident",
        1,
        false,
        "partial-file schema evolution",
    )
    .await;
}

#[tokio::test]
async fn duckdb_file_added_external_files_name_mapping_fixture_matches_datafusion() {
    let Some(fixture) = DuckDbFileFixture::try_new_added_external_files_name_mapping() else {
        eprintln!(
            "skipping DuckDB-file oracle test: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let duckdb_rows =
        fixture.duckdb_query_rows("SELECT ident, label FROM lake.external_mapped ORDER BY ident");
    let datafusion_rows = datafusion_query_rows(
        fixture.catalog_path(),
        "external_mapped",
        "ident, label",
        "ident",
    )
    .await;

    assert_eq!(datafusion_rows, duckdb_rows);
    assert_duckdb_file_snapshot_queries_match_datafusion(
        &fixture,
        "external_mapped",
        "lake.external_mapped",
        "ident, label",
        "ident",
        1,
        false,
        "external-file name mapping",
    )
    .await;
}

#[tokio::test]
async fn duckdb_file_added_external_nested_files_name_mapping_fixture_matches_datafusion() {
    let Some(fixture) = DuckDbFileFixture::try_new_added_external_nested_files_name_mapping()
    else {
        eprintln!(
            "skipping DuckDB-file oracle test: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let duckdb_struct_rows = fixture.duckdb_query_i32_i32_i32_rows(
        "SELECT id, s.renamed, s.c FROM lake.external_nested ORDER BY id",
    );
    let datafusion_struct_rows =
        datafusion_query_duckdb_file_external_nested_struct_rows(fixture.catalog_path()).await;
    assert_eq!(datafusion_struct_rows, duckdb_struct_rows);

    let duckdb_list_rows = fixture.duckdb_query_i32_i32_i32_rows(
        "SELECT id, item.renamed, item.b FROM lake.external_nested, UNNEST(items) AS t(item) ORDER BY id, item.renamed",
    );
    let datafusion_list_rows =
        datafusion_query_duckdb_file_external_nested_list_rows(fixture.catalog_path()).await;
    assert_eq!(datafusion_list_rows, duckdb_list_rows);

    let duckdb_map_rows = fixture.duckdb_query_i32_string_i32_i32_rows(
        "SELECT id, entry.key, entry.value.renamed, entry.value.b FROM lake.external_nested, UNNEST(map_entries(attrs)) AS t(entry) ORDER BY id, entry.key",
    );
    let datafusion_map_rows =
        datafusion_query_duckdb_file_external_nested_map_rows(fixture.catalog_path()).await;
    assert_eq!(datafusion_map_rows, duckdb_map_rows);
}

#[tokio::test]
async fn duckdb_file_partitioned_external_files_name_mapping_fixture_matches_datafusion() {
    let Some(fixture) = DuckDbFileFixture::try_new_partitioned_external_files_name_mapping() else {
        eprintln!(
            "skipping DuckDB-file oracle test: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT ident, part_key, label FROM lake.external_partitioned ORDER BY ident",
    );
    let datafusion_rows = datafusion_query_duckdb_file_sqllogic_rows(
        fixture.catalog_path(),
        "external_partitioned",
        "SELECT ident, part_key, label FROM external_partitioned ORDER BY ident",
    )
    .await;
    assert_eq!(datafusion_rows, duckdb_rows);

    let duckdb_filtered_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT ident, part_key, label FROM lake.external_partitioned WHERE part_key = 2 ORDER BY ident",
    );
    let datafusion_filtered_rows = datafusion_query_duckdb_file_sqllogic_rows(
        fixture.catalog_path(),
        "external_partitioned",
        "SELECT ident, part_key, label FROM external_partitioned WHERE part_key = 2 ORDER BY ident",
    )
    .await;
    assert_eq!(datafusion_filtered_rows, duckdb_filtered_rows);
}

#[tokio::test]
async fn duckdb_file_time_travel_fixture_matches_datafusion() {
    let Some(fixture) = DuckDbFileFixture::try_new_time_travel() else {
        eprintln!(
            "skipping DuckDB-file oracle test: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    assert_duckdb_file_snapshot_queries_match_datafusion(
        &fixture,
        "travel",
        "lake.travel",
        "id, name",
        "id",
        2,
        true,
        "time travel",
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_basic_partitioning_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/partitioning/basic_partitioning.test",
        "ducklake_partitioning.db",
        7,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_bucket_pruning_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/partitioning/bucket_pruning.test",
        "ducklake_bucket_pruning.db",
        6,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_bucket_partitioning_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/partitioning/bucket_partitioning.test",
        "ducklake_bucket_partition.db",
        34,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_disable_hive_partitioning_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/partitioning/disable_hive_partitioning.test",
        "ducklake_disable_hive_partitioning.db",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_partition_insert_bug_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/partitioning/partition_insert_bug.test",
        "ducklake_partition_insert_bug.db",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_merge_adjacent_null_partition_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/partitioning/merge_adjacent_null_partition.test",
        "ducklake_merge_adjacent_null_partition.db",
        4,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_table_deletions_compacted_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/table_changes/ducklake_table_deletions_compacted.test",
        "ducklake_table_deletions_compacted.db",
        8,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_table_deletions_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/table_changes/ducklake_table_deletions.test",
        "ducklake_table_deletions.db",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_table_deletions_inlined_flush_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/table_changes/ducklake_table_deletions_inlined_flush.test",
        "ducklake_table_deletions_inlined_flush.db",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_table_deletions_partial_files_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/table_changes/ducklake_table_deletions_partial_files.test",
        "ducklake_table_deletions_partial_files.db",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_table_deletions_large_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/table_changes/ducklake_table_deletions_large.test",
        "ducklake_table_deletions_large.db",
        9,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_partition_null_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/partitioning/partition_null.test",
        "ducklake_partition_null.db",
        7,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_drop_partition_column_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/partitioning/drop_partition_column.test",
        "ducklake_drop_partition_column.db",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_partition_key_name_conflict_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/partitioning/partition_key_name_conflict.test",
        "ducklake_partition_key_name_conflict.db",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_update_partition_function_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/partitioning/update_partition_function.test",
        "ducklake_update_partition_function.db",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_year_month_day_partitioning_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/partitioning/year_month_day.test",
        "ducklake_year_month_day.db",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_partitioning_alter_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/partitioning/partitioning_alter.test",
        "ducklake_partitioning_alter.db",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_ducklake_basic_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/ducklake_basic.test",
        "ducklake.db",
        7,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_data_inlining_option_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_option.test",
        "ducklake_inlining_setting.db",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_basic_data_inlining_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/basic_data_inlining.test",
        "ducklake_basic_inlining.db",
        5,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_data_inlining_alter_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_alter.test",
        "ducklake_inlining_alter.db",
        4,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_data_inlining_delete_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_delete.test",
        "ducklake_inlining_delete.db",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_data_inlining_txn_delete_visibility_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_txn_delete_visibility.test",
        "ducklake_inlining_txn_delete_visibility.db",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_data_inlining_transaction_local_delete_read_queries_match_datafusion()
{
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_transaction_local_delete.test",
        "ducklake_inlining_transaction_local_delete.db",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_data_inlining_transaction_local_alter_read_queries_match_datafusion()
{
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_transaction_local_alter.test",
        "ducklake_inlining_transaction_local_alter.db",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_data_inlining_transaction_local_alter_type_rename_read_queries_match_datafusion()
 {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_transaction_local_alter_type_rename.test",
        "ducklake_inlining_transaction_local_alter_type_rename.db",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_set_inlining_limit_after_attach_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle_with_options(
        "external-projects/ducklake/test/sql/data_inlining/set_inlining_limit_after_attach.test",
        "ducklake_set_inlining_limit_after_attach.db",
        2,
        DuckDbFileUpstreamReadOptions {
            allow_virtual_columns: true,
            ..Default::default()
        },
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_data_inlining_filter_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_filter.test",
        "ducklake_inlining_filter.db",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_data_inlining_flush_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_flush.test",
        "ducklake_inlining_flush.db",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_data_inlining_flush_schema_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_flush_schema.test",
        "ducklake_inlining_flush_schema.db",
        4,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_data_inlining_flush_sequential_updates_read_queries_match_datafusion()
{
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_flush_sequential_updates.test",
        "ducklake_inlining_flush_sequential_updates.db",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_data_inlining_update_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_update.test",
        "ducklake_inlining_update.db",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_data_inlining_update_inline_verification_read_queries_match_datafusion()
 {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_update_inline_verification.test",
        "ducklake_inlining_update_inline_verification.db",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_data_inlining_types_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_types.test",
        "ducklake_inlining_types.db",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_data_inlining_interleaved_update_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_interleaved_update.test",
        "ducklake_inlining_interleaved_update.db",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_data_inlining_issue504_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_issue504.test",
        "ducklake_inlining_issue504.db",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_data_inlining_option_transaction_local_read_queries_match_datafusion()
{
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_option_transaction_local.test",
        "ducklake_inlining_option_transaction_local.db",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_data_inlining_per_schema_alter_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_per_schema_alter.test",
        "ducklake_inlining_per_schema_alter.db",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_data_inlining_partitions_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_partitions.test",
        "ducklake_inlining_partitions.db",
        6,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_partition_inlining_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/partition_inlining.test",
        "ducklake_partition_inlining.db",
        8,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_inlining_double_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/inlining_double.test",
        "ducklake_inlining_double.db",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_long_column_name_inlining_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/long_column_name_inlining.test",
        "ducklake_long_column_name_inlining.db",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_inlined_data_multi_table_fresh_connection_read_queries_match_datafusion()
 {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/inlined_data_multi_table_fresh_connection.test",
        "ducklake_multi_table_fresh.db",
        4,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_inlined_data_flush_cleanup_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/inlined_data_flush_cleanup.test",
        "ducklake_inlined_data_flush_cleanup.db",
        5,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_superseded_inlined_table_flush_drop_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/superseded_inlined_table_flush_drop.test",
        "ducklake_superseded_inlined_flush_drop.db",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_inlining_enabled_after_create_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/inlining_enabled_after_create.test",
        "ducklake_inlining_enabled_after_create.db",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_inlining_reserved_column_names_read_queries_match_datafusion() {
    if duckdb_oracle_format_version() == "1.0" {
        eprintln!("skipping: the upstream file needs a DuckLake 1.1 catalog");
        return;
    }
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/inlining_reserved_column_names.test",
        "ducklake_inlining_reserved_column_names.db",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_catalog_schema_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/catalog/schema.test",
        "ducklake_schema.db",
        5,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_catalog_drop_table_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/catalog/drop_table.test",
        "ducklake_drop_table.db",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_catalog_quoted_identifiers_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/catalog/quoted_identifiers.test",
        "ducklake_quoted_identifiers.db",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_add_column_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/add_column.test",
        "ducklake_add_column.db",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_add_column_default_stats_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/add_column_default_stats.test",
        "ducklake_add_column_default_stats.db",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_drop_column_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/drop_column.test",
        "ducklake_drop_column.db",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_expire_snapshot_bug_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/expire_snapshot_bug.test",
        "ducklake_expire_snapshot_bug.db",
        4,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_rename_column_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/rename_column.test",
        "ducklake_rename_column.db",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_rename_table_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/rename_table.test",
        "ducklake_rename_table.db",
        4,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_rename_table_case_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/rename_table_case.test",
        "ducklake_rename_table_case.db",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_promote_type_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/promote_type.test",
        "ducklake_promote_type.db",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_alter_timestamptz_promotion_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/alter_timestamptz_promotion.test",
        "ducklake_alter_timestamptz_promotion.db",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_alter_insert_select_alter_column_persistence_read_queries_match_datafusion()
 {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/test_insert_select_alter_column_persistence.test",
        "alter_insert_select.db",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_rename_table_dbt_workload_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/rename_table_dbt_workload.test",
        "ducklake_rename_table_dbt_workload.db",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_mixed_alter_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/mixed_alter.test",
        "ducklake_mixed_alter.db",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_mixed_alter2_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/mixed_alter2.test",
        "ducklake_mixed_alter2.db",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_multi_alter_same_column_transaction_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/multi_alter_same_column_transaction.test",
        "ducklake_multi_alter_same_column.db",
        4,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_set_default_duplicate_in_transaction_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/set_default_duplicate_in_transaction.test",
        "ducklake_set_default_duplicate_in_transaction.db",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_add_column_nested_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/add_column_nested.test",
        "ducklake_add_column_nested.db",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_drop_column_nested_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/drop_column_nested.test",
        "ducklake_drop_column_nested.db",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_struct_evolution_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/struct_evolution.test",
        "ducklake_struct_evolution.db",
        7,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_struct_evolution_alter_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/struct_evolution_alter.test",
        "ducklake_struct_evolution_alter.db",
        10,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_struct_evolution_nested_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/struct_evolution_nested.test",
        "ducklake_struct_evolution_nested.db",
        5,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_struct_evolution_nested_alter_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/struct_evolution_nested_alter.test",
        "ducklake_struct_evolution_nested_alter.db",
        5,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_struct_evolution_reuse_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/struct_evolution_reuse.test",
        "ducklake_struct_evolution_reuse.db",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_struct_evolution_list_alter_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/struct_evolution_list_alter.test",
        "ducklake_struct_evolution_list_alter.db",
        7,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_struct_evolution_map_alter_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/struct_evolution_map_alter.test",
        "ducklake_struct_evolution_map_alter.db",
        4,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_struct_in_list_evolution_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/struct_in_list_evolution.test",
        "ducklake_struct_in_list_evolution.db",
        8,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_struct_in_map_evolution_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/struct_in_map_evolution.test",
        "ducklake_struct_in_map_evolution.db",
        5,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_default_values_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/default/default_values.test",
        "ducklake_default_values.db",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_add_column_with_default_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/default/add_column_with_default.test",
        "ducklake_add_column_with_default.db",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_default_expressions_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/default/default_expressions.test",
        "ducklake_default_expressions.db",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_metadata_cache_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/general/metadata_cache.test",
        "ducklake_metadata_cache.db",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_appender_data_files_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/metadata/appender_data_files.test",
        "ducklake_appender_data_files.db",
        7,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_appender_partition_values_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/metadata/appender_partition_values.test",
        "ducklake_appender_partition_values.db",
        9,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_add_empty_file_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_empty_file.test",
        "ducklake_add_empty_file.db",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_add_file_partitioned_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_file_partitioned.test",
        "ducklake_add_file_partitioned.db",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_add_file_specific_schema_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_file_specific_schema.test",
        "ducklake_add_file_specific_schema.db",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_add_files_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files.test",
        "ducklake_add_files.db",
        6,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_add_files_extra_columns_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_extra_columns.test",
        "ducklake_add_files_extra_columns.db",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_add_files_hive_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_hive.test",
        "ducklake_add_files_hive.db",
        4,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_add_files_hive_many_columns_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_hive_many_columns.test",
        "ducklake_add_files_hive_many_columns.db",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_add_files_hive_mismatch_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_hive_mismatch.test",
        "ducklake_add_files_hive_mismatch.db",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_add_files_hive_partition_cast_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_hive_partition_cast.test",
        "ducklake_add_files_hive_partition_cast.db",
        15,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_add_files_list_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_list.test",
        "ducklake_add_files_list.db",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_add_files_missing_columns_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_missing_columns.test",
        "ducklake_add_files_missing_columns.db",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_add_files_missing_fields_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_missing_fields.test",
        "ducklake_add_files_missing_fields.db",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_add_files_nested_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_nested.test",
        "ducklake_add_files_nested.db",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_add_files_overlapping_globs_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_overlapping_globs.test",
        "ducklake_add_files_overlapping_globs.db",
        8,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_add_files_rename_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_rename.test",
        "ducklake_add_files_rename.db",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_add_files_type_check_decimal_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_type_check_decimal.test",
        "ducklake_add_files_type_check_decimal.db",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_add_files_type_check_float_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_type_check_float.test",
        "ducklake_add_files_type_check_float.db",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_add_files_type_check_integer_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_type_check_integer.test",
        "ducklake_add_files_type_check_integer.db",
        9,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_add_files_type_check_nested_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_type_check_nested.test",
        "ducklake_add_files_type_check_nested.db",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_add_files_type_check_string_blob_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_type_check_string_blob.test",
        "ducklake_add_files_type_check_string_blob.db",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_add_files_type_check_uuid_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_type_check_uuid.test",
        "ducklake_add_files_type_check_uuid.db",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_add_files_type_check_timestamp_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_type_check_timestamp.test",
        "ducklake_add_files_type_check_timestamp.db",
        7,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_add_removed_files_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_removed_files.test",
        "ducklake_add_removed_files.db",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_add_old_list_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_old_list.test",
        "ducklake_add_old_list.db",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_add_file_with_three_level_list_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_file_with_three_level_list.test",
        "ducklake_add_file_with_three_level_list.db",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_add_columns_named_array_element_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_columns_named_array_element.test",
        "ducklake_add_columns_named_array_element.db",
        4,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_add_files_nested_list_struct_nulls_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_nested_list_struct_nulls.test",
        "ducklake_add_files_nested_list_struct_nulls.db",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_add_files_transaction_local_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_transaction_local.test",
        "ducklake_add_files_transaction_local.db",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_add_files_compaction_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle_with_options(
        "external-projects/ducklake/test/sql/add_files/add_files_compaction.test",
        "ducklake_add_files_compaction.db",
        2,
        DuckDbFileUpstreamReadOptions {
            allow_virtual_columns: true,
            rewrite_virtual_column_wildcard: true,
        },
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_floats_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/types/floats.test",
        "ducklake_floats.db",
        24,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_json_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/types/json.test",
        "ducklake_json.db",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_struct_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/types/struct.test",
        "ducklake_struct.db",
        5,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_list_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/types/list.test",
        "ducklake_list.db",
        5,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_map_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/types/map.test",
        "ducklake_map.db",
        5,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_null_byte_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/types/null_byte.test",
        "ducklake_null_byte.db",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_timestamp_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/types/timestamp.test",
        "ducklake_ts.db",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_all_types_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/types/all_types.test",
        "ducklake_all_types.db",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_struct_field_default_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/default/struct_field_default.test",
        "ducklake_struct_field_default.db",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_basic_time_travel_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/time_travel/basic_time_travel.test",
        "ducklake_time_travel.db",
        7,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_attach_at_snapshot_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/general/attach_at_snapshot.test",
        "ducklake_attach_at_snapshot.db",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_read_only_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/general/ducklake_read_only.test",
        "ducklake_read_only.db",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_metadata_parameters_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/general/metadata_parameters.test",
        "ducklake_metadata_parameters.db",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_min_max_optimization_basic_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/stats/min_max_optimization_basic.test",
        "ducklake_min_max_optimization.db",
        8,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_count_star_optimization_basic_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/stats/count_star_optimization_basic.test",
        "ducklake_count_star_optimization.db",
        14,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_count_star_optimization_inlined_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/stats/count_star_optimization_inlined.test",
        "ducklake_count_star_inlined.db",
        11,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_count_star_optimization_file_operations_read_queries_match_datafusion()
 {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/stats/count_star_optimization_file_operations.test",
        "ducklake_count_star_file_ops.db",
        21,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_count_star_optimization_time_travel_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/stats/count_star_optimization_time_travel.test",
        "ducklake_count_star_time_travel.db",
        4,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_filter_pushdown_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/stats/filter_pushdown.test",
        "ducklake_filter_pushdown_files.db",
        12,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_min_max_optimization_compaction_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/stats/min_max_optimization_compaction.test",
        "ducklake_min_max_compaction.db",
        8,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_min_max_optimization_deletes_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/stats/min_max_optimization_deletes.test",
        "ducklake_min_max_deletes.db",
        5,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_min_max_optimization_inlined_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/stats/min_max_optimization_inlined.test",
        "ducklake_min_max_inlined.db",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_min_max_optimization_time_travel_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/stats/min_max_optimization_time_travel.test",
        "ducklake_min_max_time_travel.db",
        4,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_min_max_nested_leaf_rewrite_corruption_read_queries_match_datafusion()
{
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/stats/min_max_nested_leaf_rewrite_corruption.test",
        "ducklake_min_max_nested_leaf.db",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_topn_file_pruning_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle(
        "external-projects/ducklake/test/sql/stats/topn_file_pruning.test",
        "ducklake_topn_pruning.db",
        4,
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_virtual_column_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle_with_options(
        "external-projects/ducklake/test/sql/virtualcolumns/ducklake_virtual_columns.test",
        "ducklake_virtual_columns.db",
        3,
        DuckDbFileUpstreamReadOptions {
            allow_virtual_columns: true,
            ..Default::default()
        },
    )
    .await;
}

#[tokio::test]
async fn upstream_duckdb_file_snapshot_id_virtual_column_committed_read_queries_match_datafusion() {
    assert_upstream_duckdb_file_provider_read_oracle_with_options(
        "external-projects/ducklake/test/sql/virtualcolumns/ducklake_snapshot_id.test",
        "ducklake_snapshot_id.duckdb",
        2,
        DuckDbFileUpstreamReadOptions {
            allow_virtual_columns: true,
            rewrite_virtual_column_wildcard: true,
        },
    )
    .await;
}

struct DuckDbFileFixture {
    _tmp: TempDir,
    catalog_path: std::path::PathBuf,
    data_path: std::path::PathBuf,
}

impl DuckDbFileFixture {
    fn try_new_insert_only() -> Option<Self> {
        let fixture = Self::new()?;
        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.numbers(id INTEGER, name VARCHAR); \
             INSERT INTO lake.numbers VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma');",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_partitioned_for_append() -> Option<Self> {
        let fixture = Self::new()?;
        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.partitioned(part_key INTEGER, value VARCHAR); \
             ALTER TABLE lake.partitioned SET PARTITIONED BY (part_key); \
             INSERT INTO lake.partitioned VALUES (0, 'zero'), (1, 'one');",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_inlined(delete_row: bool) -> Option<Self> {
        let fixture = Self::new()?;
        let mut sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 1000); \
             CREATE TABLE lake.numbers(id INTEGER, name VARCHAR); \
             INSERT INTO lake.numbers VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma');",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        if delete_row {
            sql.push_str("DELETE FROM lake.numbers WHERE id = 2;");
        }
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_file_backed_with_delete_inlining() -> Option<Self> {
        let fixture = Self::new()?;
        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 1000); \
             CREATE TABLE lake.numbers(id INTEGER, name VARCHAR); \
             INSERT INTO lake.numbers VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma'), (4, 'delta'); \
             CALL ducklake_flush_inlined_data('lake');",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        fixture.persist_data_inlining_row_limit(1000)?;
        Some(fixture)
    }

    fn try_new_parquet_delete() -> Option<Self> {
        let fixture = Self::new()?;
        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.numbers(id INTEGER, name VARCHAR); \
             INSERT INTO lake.numbers VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma'); \
             DELETE FROM lake.numbers WHERE id = 2;",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_deletion_vector_delete() -> Option<Self> {
        let fixture = Self::new()?;
        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0, WRITE_DELETION_VECTORS true); \
             CREATE TABLE lake.numbers(id INTEGER, name VARCHAR); \
             INSERT INTO lake.numbers VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma'), (4, 'delta'); \
             DELETE FROM lake.numbers WHERE id IN (2, 4);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_schema_evolution() -> Option<Self> {
        let fixture = Self::new()?;
        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.evolved(id INTEGER); \
             INSERT INTO lake.evolved VALUES (1), (2); \
             ALTER TABLE lake.evolved ADD COLUMN note VARCHAR DEFAULT 'n/a'; \
             ALTER TABLE lake.evolved RENAME COLUMN id TO ident;",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_delete_after_schema_evolution() -> Option<Self> {
        let fixture = Self::new()?;
        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.del_evo(id INTEGER); \
             INSERT INTO lake.del_evo VALUES (1), (2), (3); \
             ALTER TABLE lake.del_evo ADD COLUMN note VARCHAR DEFAULT 'n/a'; \
             ALTER TABLE lake.del_evo RENAME COLUMN id TO ident; \
             DELETE FROM lake.del_evo WHERE ident = 2;",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_partial_file_schema_evolution() -> Option<Self> {
        let fixture = Self::new()?;
        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.partial_evo(id INTEGER); \
             INSERT INTO lake.partial_evo VALUES (1); \
             INSERT INTO lake.partial_evo VALUES (2); \
             INSERT INTO lake.partial_evo VALUES (3); \
             CALL ducklake_merge_adjacent_files('lake', 'partial_evo'); \
             ALTER TABLE lake.partial_evo ADD COLUMN note VARCHAR DEFAULT 'n/a'; \
             ALTER TABLE lake.partial_evo RENAME COLUMN id TO ident;",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_added_external_files_name_mapping() -> Option<Self> {
        let fixture = Self::new()?;
        let external_path = fixture._tmp.path().join("external");
        std::fs::create_dir(&external_path).ok()?;
        let external_0 = external_path.join("external-0.parquet");
        let external_1 = external_path.join("external-1.parquet");

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.external_mapped(id INTEGER, label VARCHAR); \
             COPY (SELECT 7::INTEGER AS id, 'alpha'::VARCHAR AS label UNION ALL SELECT 8::INTEGER, 'beta'::VARCHAR) TO '{}'; \
             COPY (SELECT 9::INTEGER AS id, 'gamma'::VARCHAR AS label UNION ALL SELECT 10::INTEGER, 'delta'::VARCHAR) TO '{}'; \
             CALL ducklake_add_data_files('lake', 'external_mapped', ['{}', '{}']); \
             ALTER TABLE lake.external_mapped RENAME COLUMN id TO ident;",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
            escape_sql_path(&external_0),
            escape_sql_path(&external_1),
            escape_sql_path(&external_0),
            escape_sql_path(&external_1),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_added_external_nested_files_name_mapping() -> Option<Self> {
        let fixture = Self::new()?;
        let external_path = fixture._tmp.path().join("external");
        std::fs::create_dir(&external_path).ok()?;
        let external_0 = external_path.join("external-nested-0.parquet");
        let external_1 = external_path.join("external-nested-1.parquet");

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.external_nested( \
                 id INTEGER, \
                 s STRUCT(a INTEGER, b VARCHAR), \
                 items STRUCT(a INTEGER)[], \
                 attrs MAP(VARCHAR, STRUCT(a INTEGER)) \
             ); \
             COPY ( \
                 SELECT \
                     1::INTEGER AS id, \
                     {{'a': 10, 'b': 'x'}}::STRUCT(a INTEGER, b VARCHAR) AS s, \
                     [{{'a': 100}}::STRUCT(a INTEGER), {{'a': 101}}::STRUCT(a INTEGER)]::STRUCT(a INTEGER)[] AS items, \
                     map(['left'], [{{'a': 1000}}::STRUCT(a INTEGER)]) AS attrs \
                 UNION ALL SELECT \
                     2::INTEGER AS id, \
                     {{'a': 20, 'b': 'y'}}::STRUCT(a INTEGER, b VARCHAR) AS s, \
                     [{{'a': 200}}::STRUCT(a INTEGER)]::STRUCT(a INTEGER)[] AS items, \
                     map(['right'], [{{'a': 2000}}::STRUCT(a INTEGER)]) AS attrs \
             ) TO '{}'; \
             COPY ( \
                 SELECT \
                     3::INTEGER AS id, \
                     {{'a': 30, 'b': 'z'}}::STRUCT(a INTEGER, b VARCHAR) AS s, \
                     [{{'a': 300}}::STRUCT(a INTEGER)]::STRUCT(a INTEGER)[] AS items, \
                     map(['solo'], [{{'a': 3000}}::STRUCT(a INTEGER)]) AS attrs \
             ) TO '{}'; \
             CALL ducklake_add_data_files('lake', 'external_nested', ['{}', '{}']); \
             ALTER TABLE lake.external_nested ADD COLUMN s.c INTEGER DEFAULT 7; \
             ALTER TABLE lake.external_nested RENAME s.a TO renamed; \
             ALTER TABLE lake.external_nested ADD COLUMN items.element.b INTEGER DEFAULT 8; \
             ALTER TABLE lake.external_nested RENAME items.element.a TO renamed; \
             ALTER TABLE lake.external_nested ADD COLUMN attrs.value.b INTEGER DEFAULT 9; \
             ALTER TABLE lake.external_nested RENAME attrs.value.a TO renamed;",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
            escape_sql_path(&external_0),
            escape_sql_path(&external_1),
            escape_sql_path(&external_0),
            escape_sql_path(&external_1),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_partitioned_external_files_name_mapping() -> Option<Self> {
        let fixture = Self::new()?;
        let external_path = fixture
            ._tmp
            .path()
            .join("external/main/external_partitioned");
        let part_2_path = external_path.join("part_key=2");
        let part_3_path = external_path.join("part_key=3");
        std::fs::create_dir_all(&part_2_path).ok()?;
        std::fs::create_dir_all(&part_3_path).ok()?;
        let external_0 = part_2_path.join("external-partitioned-0.parquet");
        let external_1 = part_3_path.join("external-partitioned-1.parquet");

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.external_partitioned(id INTEGER, part_key INTEGER, label VARCHAR); \
             ALTER TABLE lake.external_partitioned SET PARTITIONED BY (part_key); \
             COPY (SELECT 7::INTEGER AS id, 'alpha'::VARCHAR AS label UNION ALL SELECT 8::INTEGER, 'beta'::VARCHAR) TO '{}' (FORMAT parquet); \
             COPY (SELECT 9::INTEGER AS id, 'gamma'::VARCHAR AS label UNION ALL SELECT 10::INTEGER, 'delta'::VARCHAR) TO '{}' (FORMAT parquet); \
             CALL ducklake_add_data_files('lake', 'external_partitioned', ['{}', '{}']); \
             ALTER TABLE lake.external_partitioned RENAME COLUMN id TO ident;",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
            escape_sql_path(&external_0),
            escape_sql_path(&external_1),
            escape_sql_path(&external_0),
            escape_sql_path(&external_1),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_time_travel() -> Option<Self> {
        let fixture = Self::new()?;
        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.travel(id INTEGER, name VARCHAR); \
             INSERT INTO lake.travel VALUES (1, 'alpha'); \
             INSERT INTO lake.travel VALUES (2, 'beta');",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_default_path_metadata() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("ducklake_default_paths.db");
        let data_path = tmp.path().join("ducklake_default_paths.db.files");
        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };
        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:{}' AS lake; \
             CREATE TABLE lake.test(i INTEGER, j INTEGER); \
             INSERT INTO lake.test VALUES (1, 2), (NULL, 3); \
             CALL ducklake_flush_inlined_data('lake'); \
             CREATE SCHEMA lake.s1; \
             CREATE TABLE lake.s1.test(i INTEGER); \
             INSERT INTO lake.s1.test VALUES (42); \
             CALL ducklake_flush_inlined_data('lake'); \
             CREATE SCHEMA lake.\"asd/fgh\"; \
             CREATE TABLE lake.\"asd/fgh\".\"duck\"(col INTEGER); \
             INSERT INTO lake.\"asd/fgh\".\"duck\" VALUES (42);",
            escape_sql_path(&fixture.catalog_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_multiple_metadata_schemas() -> Option<Self> {
        let fixture = Self::new()?;
        let data_path_s1 = fixture.data_path.join("ducklake_files_s1");
        let data_path_s2 = fixture.data_path.join("ducklake_files_s2");
        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:{}' AS lake_1 \
                (DATA_PATH '{}', METADATA_SCHEMA 'metadata_s1', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake_1.tbl(i INTEGER); \
             INSERT INTO lake_1.tbl VALUES (42); \
             DETACH lake_1; \
             ATTACH 'ducklake:{}' AS lake_2 \
                (DATA_PATH '{}', METADATA_SCHEMA 'metadata_s2', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake_2.tbl(s VARCHAR); \
             INSERT INTO lake_2.tbl VALUES ('hello world');",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&data_path_s1),
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&data_path_s2),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn add_late_numbers_table(&self) -> Option<()> {
        let sql = format!(
            "LOAD ducklake; \
             ATTACH 'ducklake:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.late_numbers(id INTEGER, name VARCHAR); \
             INSERT INTO lake.late_numbers VALUES (10, 'ten'), (20, 'twenty');",
            escape_sql_path(&self.catalog_path),
            escape_sql_path(&self.data_path),
        );
        self.run_duckdb(&sql)?;
        Some(())
    }

    fn add_numbers_view(&self) -> Option<()> {
        let sql = format!(
            "LOAD ducklake; \
             ATTACH 'ducklake:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE VIEW lake.v_numbers AS SELECT id, name FROM lake.numbers WHERE id >= 2;",
            escape_sql_path(&self.catalog_path),
            escape_sql_path(&self.data_path),
        );
        self.run_duckdb(&sql)?;
        Some(())
    }

    fn new() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.duckdb");
        let data_path = tmp.path().join("data");
        std::fs::create_dir(&data_path).ok()?;
        Some(Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        })
    }

    fn catalog_path(&self) -> &std::path::Path {
        &self.catalog_path
    }

    fn data_path(&self) -> &std::path::Path {
        &self.data_path
    }

    fn duckdb_query_rows(&self, query: &str) -> Vec<(i32, String)> {
        self.try_duckdb_query_rows(query)
            .expect("DuckDB oracle query should succeed after fixture creation")
    }

    fn duckdb_query_sqllogic_rows(&self, query: &str) -> Vec<Vec<String>> {
        let query = duckdb_file_copy_query_body(query);
        let output_path = self._tmp.path().join("duckdb_file_expected.tsv");
        let _ = fs::remove_file(&output_path);
        let output_path_sql = escape_sql_path(&output_path);
        let sql = format!(
            "LOAD ducklake; \
             ATTACH 'ducklake:{}' AS lake (DATA_PATH '{}'); \
             {};",
            escape_sql_path(&self.catalog_path),
            escape_sql_path(&self.data_path),
            duckdb_file_copy_to_tsv_sql(&query, &output_path_sql),
        );
        self.run_duckdb_silent(&sql)
            .expect("DuckDB oracle query should succeed after fixture creation");
        let output =
            fs::read_to_string(&output_path).expect("DuckDB oracle TSV output should be readable");
        parse_duckdb_file_tsv_rows(&output)
    }

    fn duckdb_query_i32_i32_i32_rows(&self, query: &str) -> Vec<(i32, i32, i32)> {
        self.duckdb_query_sqllogic_rows(query)
            .into_iter()
            .map(|row| {
                assert_eq!(row.len(), 3, "unexpected DuckDB row width: {row:?}");
                (
                    row[0].parse().unwrap(),
                    row[1].parse().unwrap(),
                    row[2].parse().unwrap(),
                )
            })
            .collect()
    }

    fn duckdb_query_i32_string_i32_i32_rows(&self, query: &str) -> Vec<(i32, String, i32, i32)> {
        self.duckdb_query_sqllogic_rows(query)
            .into_iter()
            .map(|row| {
                assert_eq!(row.len(), 4, "unexpected DuckDB row width: {row:?}");
                (
                    row[0].parse().unwrap(),
                    row[1].clone(),
                    row[2].parse().unwrap(),
                    row[3].parse().unwrap(),
                )
            })
            .collect()
    }

    fn try_duckdb_query_rows(&self, query: &str) -> Option<Vec<(i32, String)>> {
        let sql = format!(
            "LOAD ducklake; \
             ATTACH 'ducklake:{}' AS lake (DATA_PATH '{}'); \
             {query};",
            escape_sql_path(&self.catalog_path),
            escape_sql_path(&self.data_path),
        );
        self.run_duckdb_silent(&sql)
            .map(|output| parse_csv_rows(&output))
    }

    fn duckdb_query_strings_with_metadata_schema(
        &self,
        metadata_schema: &str,
        data_path_name: &str,
        query: &str,
    ) -> Vec<String> {
        let data_path = self.data_path.join(data_path_name);
        let sql = format!(
            "LOAD ducklake; \
             ATTACH 'ducklake:{}' AS lake (DATA_PATH '{}', METADATA_SCHEMA '{}'); \
             {query};",
            escape_sql_path(&self.catalog_path),
            escape_sql_path(&data_path),
            metadata_schema.replace('\'', "''"),
        );
        self.run_duckdb_silent(&sql)
            .map(|output| parse_csv_strings(&output))
            .expect("DuckDB metadata-schema oracle query should succeed")
    }

    fn run_duckdb(&self, sql: &str) -> Option<String> {
        self.run_duckdb_with_logging(sql, true)
    }

    fn run_duckdb_silent(&self, sql: &str) -> Option<String> {
        self.run_duckdb_with_logging(sql, false)
    }

    fn run_catalog_sql(&self, sql: &str) -> Option<String> {
        let output = match Command::new("duckdb")
            .arg("-no-init")
            .arg("-batch")
            .arg("-csv")
            .arg("-noheader")
            .arg(&self.catalog_path)
            .arg("-c")
            .arg(sql)
            .output()
        {
            Ok(output) => output,
            Err(err) => {
                return skip_or_require_oracle(&format!("duckdb CLI could not be launched: {err}"));
            }
        };
        if !output.status.success() {
            return skip_or_require_oracle(&format!(
                "duckdb catalog command failed: {}",
                String::from_utf8_lossy(&output.stderr)
            ));
        }
        Some(String::from_utf8_lossy(&output.stdout).to_string())
    }

    fn persist_data_inlining_row_limit(&self, limit: u64) -> Option<()> {
        let sql = format!(
            "UPDATE ducklake_metadata \
             SET value = '{limit}' \
             WHERE key = 'data_inlining_row_limit' AND scope IS NULL AND scope_id IS NULL; \
             INSERT INTO ducklake_metadata \
             SELECT 'data_inlining_row_limit', '{limit}', NULL, NULL \
             WHERE NOT EXISTS ( \
                 SELECT 1 FROM ducklake_metadata \
                 WHERE key = 'data_inlining_row_limit' AND scope IS NULL AND scope_id IS NULL \
             );"
        );
        self.run_catalog_sql(&sql).map(|_| ())
    }

    fn run_duckdb_with_logging(&self, sql: &str, log_error: bool) -> Option<String> {
        let output = match duckdb_oracle_command().args(["-c", sql]).output() {
            Ok(output) => output,
            Err(err) => {
                return skip_or_require_oracle(&format!("duckdb CLI could not be launched: {err}"));
            }
        };
        if !output.status.success() {
            // Silent probes expect failures, so only escalate logged (unexpected)
            // failures to the oracle requirement policy.
            if log_error {
                return skip_or_require_oracle(&format!(
                    "duckdb command failed: {}",
                    String::from_utf8_lossy(&output.stderr)
                ));
            }
            return None;
        }
        Some(String::from_utf8_lossy(&output.stdout).to_string())
    }
}

#[derive(Debug)]
enum DuckDbFileSqllogicBlock {
    Statement {
        sql: String,
        expected_success: bool,
    },
    Query {
        sql: String,
        expected_rows: Vec<Vec<String>>,
        expected_via_duckdb: bool,
        rowsort: bool,
        line: usize,
    },
}

struct DuckDbFileUpstreamReadCase {
    block_index: usize,
    line: usize,
    sql: String,
    source_sql: String,
    table_registrations: Vec<DuckDbFileUpstreamTableRegistration>,
    expected_rows: Vec<Vec<String>>,
    expected_via_duckdb: bool,
    rowsort: bool,
    order_by_all_limit: Option<usize>,
}

#[derive(Clone, Copy, Default)]
struct DuckDbFileUpstreamReadOptions {
    allow_virtual_columns: bool,
    rewrite_virtual_column_wildcard: bool,
}

struct DuckDbFileUpstreamTableRegistration {
    catalog_suffix: String,
    registration_name: String,
    schema_name: String,
    table_name: String,
    snapshot: Option<SnapshotSelector>,
    include_virtual_columns: bool,
}

struct DuckDbFileCatalogAlias {
    alias: String,
    catalog_suffix: String,
    snapshot: Option<SnapshotSelector>,
}

struct DuckDbFileUpstreamFixture {
    _tmp: TempDir,
    catalog_path: std::path::PathBuf,
}

impl DuckDbFileUpstreamFixture {
    fn try_new(
        statements: &[String],
        catalog_filename: &str,
    ) -> Result<DuckDbFileUpstreamFixture, String> {
        let tmp = TempDir::new().map_err(|err| err.to_string())?;
        let test_dir = tmp.path().display().to_string().replace('\'', "''");
        let catalog_path = tmp.path().join(catalog_filename);
        let catalog_path_sql = catalog_path.display().to_string().replace('\'', "''");
        let upstream_data_parquet_sql_prefix = upstream_data_parquet_sql_prefix();
        let mut sql = String::from("INSTALL ducklake; LOAD ducklake;");
        for statement in statements {
            sql.push_str(
                &statement
                    .replace("__TEST_DIR__", &test_dir)
                    .replace("${DATA_PATH}", &test_dir)
                    .replace("{DATA_PATH}", &test_dir)
                    .replace("{TEST_DIR}", &test_dir)
                    .replace("${DUCKLAKE_CONNECTION}", &catalog_path_sql)
                    .replace("{DUCKLAKE_CONNECTION}", &catalog_path_sql)
                    .replace("data/parquet/", &upstream_data_parquet_sql_prefix),
            );
            if !statement.trim_end().ends_with(';') {
                sql.push(';');
            }
        }
        run_duckdb_script(&sql)?;
        let catalog_path =
            find_duckdb_file_upstream_default_catalog_path(tmp.path(), &catalog_path)?
                .unwrap_or(catalog_path);
        Ok(Self {
            _tmp: tmp,
            catalog_path,
        })
    }

    async fn datafusion_query_rows(&self, case: &DuckDbFileUpstreamReadCase) -> Vec<Vec<String>> {
        let ctx = SessionContext::new();
        register_duckdb_file_upstream_oracle_udfs(&ctx);
        let mut virtual_table_columns = Vec::new();
        for registration in &case.table_registrations {
            let backend = Arc::new(DuckDbCatalog::new(
                self.catalog_path_for_suffix(&registration.catalog_suffix),
            ));
            let table = if registration.include_virtual_columns {
                DuckLakeTable::try_new_with_virtual_columns(
                    backend,
                    &registration.schema_name,
                    &registration.table_name,
                    registration.snapshot,
                )
                .await
                .unwrap()
            } else {
                DuckLakeTable::try_new(
                    backend,
                    &registration.schema_name,
                    &registration.table_name,
                    registration.snapshot,
                )
                .await
                .unwrap()
            };
            if registration.include_virtual_columns
                && let Some(columns) =
                    duckdb_file_physical_columns_from_virtual_schema(&table.schema())
            {
                virtual_table_columns.push((registration.registration_name.clone(), columns));
            }
            ctx.register_table(&registration.registration_name, Arc::new(table))
                .unwrap();
        }
        let sql = rewrite_duckdb_file_virtual_column_wildcard_projection(
            &case.sql,
            &virtual_table_columns,
        );
        let batches = ctx.sql(&sql).await.unwrap().collect().await.unwrap();
        let mut rows = record_batches_to_sqllogic_rows(&batches);
        if let Some(limit) = case.order_by_all_limit {
            rows.sort();
            rows.truncate(limit);
        }
        rows
    }

    fn catalog_path_for_suffix(&self, suffix: &str) -> std::path::PathBuf {
        if suffix.is_empty() {
            self.catalog_path.clone()
        } else if let Some(relative) = suffix.strip_prefix("__TEST_DIR__/") {
            self._tmp.path().join(relative)
        } else {
            std::path::PathBuf::from(format!("{}{}", self.catalog_path.display(), suffix))
        }
    }
}

fn find_duckdb_file_upstream_default_catalog_path(
    tmp_path: &std::path::Path,
    default_path: &std::path::Path,
) -> Result<Option<std::path::PathBuf>, String> {
    if default_path.is_file() {
        return Ok(Some(default_path.to_path_buf()));
    }

    let mut candidates = Vec::new();
    for entry in std::fs::read_dir(tmp_path).map_err(|err| err.to_string())? {
        let entry = entry.map_err(|err| err.to_string())?;
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        if is_duckdb_file_upstream_catalog_candidate(name) {
            candidates.push(path);
        }
    }

    match candidates.len() {
        1 => Ok(Some(candidates.remove(0))),
        _ => Ok(None),
    }
}

fn is_duckdb_file_upstream_catalog_candidate(name: &str) -> bool {
    if name.ends_with("-wal") || name.ends_with("-shm") {
        return false;
    }
    name.ends_with(".duckdb") || name.ends_with(".db")
}

fn register_duckdb_file_upstream_oracle_udfs(ctx: &SessionContext) {
    ctx.register_udf(create_udf(
        "uuid_extract_version",
        vec![DataType::FixedSizeBinary(16)],
        DataType::Int32,
        Volatility::Immutable,
        Arc::new(duckdb_file_upstream_uuid_extract_version),
    ));
}

fn duckdb_file_upstream_uuid_extract_version(
    args: &[ColumnarValue],
) -> DataFusionResult<ColumnarValue> {
    if args.len() != 1 {
        return Err(DataFusionError::Execution(format!(
            "uuid_extract_version expects 1 argument, got {}",
            args.len()
        )));
    }
    let ColumnarValue::Array(array) = &args[0] else {
        return Err(DataFusionError::Execution(
            "uuid_extract_version expects an array argument".into(),
        ));
    };
    let uuid = array
        .as_any()
        .downcast_ref::<FixedSizeBinaryArray>()
        .ok_or_else(|| {
            DataFusionError::Execution(format!(
                "uuid_extract_version expects FixedSizeBinary(16), got {}",
                array.data_type()
            ))
        })?;
    if uuid.value_length() != 16 {
        return Err(DataFusionError::Execution(format!(
            "uuid_extract_version expects 16-byte UUID values, got {}",
            uuid.value_length()
        )));
    }

    let values = (0..uuid.len())
        .map(|row| {
            if uuid.is_null(row) {
                None
            } else {
                Some(((uuid.value(row)[6] & 0xf0) >> 4) as i32)
            }
        })
        .collect::<Vec<_>>();
    Ok(ColumnarValue::Array(Arc::new(Int32Array::from(values))))
}

async fn assert_upstream_duckdb_file_provider_read_oracle(
    relative_path: &str,
    catalog_filename: &str,
    expected_cases: usize,
) {
    assert_upstream_duckdb_file_provider_read_oracle_with_options(
        relative_path,
        catalog_filename,
        expected_cases,
        DuckDbFileUpstreamReadOptions::default(),
    )
    .await;
}

async fn assert_upstream_duckdb_file_provider_read_oracle_with_options(
    relative_path: &str,
    catalog_filename: &str,
    expected_cases: usize,
    options: DuckDbFileUpstreamReadOptions,
) {
    let path = workspace_path(relative_path);
    let source = match fs::read_to_string(&path) {
        Ok(source) => normalize_upstream_sqllogictest_syntax(&source),
        Err(err) => {
            eprintln!(
                "skipping upstream DuckDB-file sqllogictest oracle: {} is unavailable ({err})",
                path.display()
            );
            return;
        }
    };
    if !duckdb_ducklake_extension_available() {
        eprintln!(
            "skipping upstream DuckDB-file sqllogictest oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    }

    let blocks = parse_duckdb_file_sqllogic_blocks(&source);
    let cases = duckdb_file_provider_read_cases(&blocks, options);
    if cases.len() != expected_cases {
        let admitted = cases
            .iter()
            .map(|case| format!("line {}: {}", case.line, case.sql))
            .collect::<Vec<_>>()
            .join("\n");
        panic!(
            "upstream {relative_path} DuckDB-file provider-read case count changed: expected {expected_cases}, found {}\nadmitted cases:\n{admitted}",
            cases.len()
        );
    }

    for case in cases {
        let prefix = duckdb_file_replay_prefix_before(&blocks, case.block_index);
        let fixture =
            DuckDbFileUpstreamFixture::try_new(&prefix, catalog_filename).unwrap_or_else(|err| {
                panic!(
                    "failed to replay upstream DuckDB-file setup before line {}: {err}",
                    case.line
                )
            });
        let mut rows = fixture.datafusion_query_rows(&case).await;
        let mut expected_rows = if case.expected_via_duckdb {
            duckdb_file_sqllogic_rows_after_replay(&prefix, catalog_filename, &case.source_sql)
                .unwrap_or_else(|err| {
                    panic!(
                        "failed to get DuckDB expected rows for upstream DuckDB-file provider-read query at line {}: {err}",
                        case.line
                    )
                })
        } else {
            case.expected_rows
        };
        if case.rowsort {
            rows.sort();
            expected_rows.sort();
        }
        assert_eq!(
            rows, expected_rows,
            "DataFusion rows did not match upstream expected rows for {relative_path} line {}\nsource SQL:\n{}",
            case.line, case.sql
        );
    }
}

fn parse_duckdb_file_sqllogic_blocks(source: &str) -> Vec<DuckDbFileSqllogicBlock> {
    let expanded = expand_duckdb_file_sqllogic_foreach(source);
    let lines: Vec<_> = expanded.lines().collect();
    let mut blocks = Vec::new();
    let mut index = 0;

    while index < lines.len() {
        let trimmed = lines[index].trim();
        if trimmed.is_empty()
            || trimmed.starts_with('#')
            || trimmed.starts_with("require ")
            || trimmed.starts_with("require-env ")
            || trimmed.starts_with("test-env ")
            || trimmed.starts_with("mode ")
        {
            index += 1;
            continue;
        }

        if trimmed.starts_with("statement ") {
            let expected_success = trimmed
                .split_whitespace()
                .nth(1)
                .is_some_and(|status| status == "ok");
            index += 1;
            let mut sql_lines = Vec::new();
            while index < lines.len() && !lines[index].trim().is_empty() {
                sql_lines.push(lines[index]);
                index += 1;
            }
            blocks.push(DuckDbFileSqllogicBlock::Statement {
                sql: sql_lines.join("\n").trim().to_string(),
                expected_success,
            });
            continue;
        }

        if trimmed.starts_with("query ") {
            let line = index + 1;
            let rowsort = trimmed.split_whitespace().any(|part| part == "rowsort");
            let label = duckdb_file_sqllogic_query_label(trimmed);
            index += 1;
            let mut sql_lines = Vec::new();
            while index < lines.len() && lines[index].trim() != "----" {
                sql_lines.push(lines[index]);
                index += 1;
            }
            assert!(
                index < lines.len(),
                "query block at line {line} has no ----"
            );
            index += 1;
            let mut expected_rows = Vec::new();
            while index < lines.len() && !lines[index].trim().is_empty() {
                expected_rows.push(parse_duckdb_file_sqllogic_expected_row(lines[index]));
                index += 1;
            }
            blocks.push(DuckDbFileSqllogicBlock::Query {
                sql: sql_lines.join("\n").trim().to_string(),
                expected_via_duckdb: label.is_some() && expected_rows.is_empty(),
                expected_rows,
                rowsort,
                line,
            });
            continue;
        }

        panic!(
            "unsupported sqllogictest line {}: {}",
            index + 1,
            lines[index]
        );
    }

    blocks
}

fn duckdb_file_sqllogic_query_label(header: &str) -> Option<String> {
    let mut parts = header.split_whitespace();
    if parts.next()? != "query" {
        return None;
    }
    parts.next()?;
    for part in parts {
        if matches!(part, "nosort" | "rowsort" | "valuesort") {
            continue;
        }
        return Some(part.to_string());
    }
    None
}

fn expand_duckdb_file_sqllogic_foreach(source: &str) -> String {
    let lines: Vec<_> = source.lines().collect();
    let mut expanded = Vec::new();
    let mut index = 0;

    while index < lines.len() {
        let trimmed = lines[index].trim();
        if trimmed.starts_with("foreach ") || trimmed.starts_with("loop ") {
            let loop_line = index + 1;
            let (variable, values) = duckdb_file_sqllogic_loop_values(trimmed, loop_line);
            index += 1;
            let body_start = index;
            let mut depth = 1usize;
            while index < lines.len() {
                let nested = lines[index].trim();
                if nested.starts_with("foreach ") || nested.starts_with("loop ") {
                    depth += 1;
                } else if nested == "endloop" {
                    depth -= 1;
                    if depth == 0 {
                        break;
                    }
                }
                index += 1;
            }
            assert!(
                index < lines.len(),
                "foreach at source line {} has no matching endloop",
                loop_line
            );
            let body = &lines[body_start..index];
            for value in values {
                for line in body {
                    expanded.push(line.replace(&format!("${{{variable}}}"), &value));
                }
            }
            index += 1;
            continue;
        }

        if trimmed == "endloop" {
            panic!("unmatched endloop at source line {}", index + 1);
        }

        expanded.push(lines[index].to_string());
        index += 1;
    }

    expanded.join("\n")
}

fn duckdb_file_sqllogic_loop_values(line: &str, source_line: usize) -> (String, Vec<String>) {
    if let Some(rest) = line.strip_prefix("foreach ") {
        let mut parts = rest.split_whitespace();
        let variable = parts
            .next()
            .unwrap_or_else(|| panic!("malformed foreach at source line {source_line}"));
        let values = parts.map(str::to_string).collect::<Vec<_>>();
        assert!(
            !values.is_empty(),
            "foreach at source line {source_line} has no values"
        );
        return (variable.to_string(), values);
    }

    let rest = line
        .strip_prefix("loop ")
        .unwrap_or_else(|| panic!("malformed sqllogictest loop at source line {source_line}"));
    let mut parts = rest.split_whitespace();
    let variable = parts
        .next()
        .unwrap_or_else(|| panic!("malformed loop at source line {source_line}"));
    let start = parts
        .next()
        .unwrap_or_else(|| panic!("loop at source line {source_line} has no start bound"))
        .parse::<i64>()
        .unwrap_or_else(|err| panic!("loop at source line {source_line} has invalid start: {err}"));
    let end = parts
        .next()
        .unwrap_or_else(|| panic!("loop at source line {source_line} has no end bound"))
        .parse::<i64>()
        .unwrap_or_else(|err| panic!("loop at source line {source_line} has invalid end: {err}"));
    assert!(
        parts.next().is_none(),
        "loop at source line {source_line} has too many bounds"
    );
    assert!(
        start <= end,
        "loop at source line {source_line} has descending bounds"
    );
    (
        variable.to_string(),
        (start..end).map(|value| value.to_string()).collect(),
    )
}

fn parse_duckdb_file_sqllogic_expected_row(line: &str) -> Vec<String> {
    line.split('\t')
        .map(|value| {
            if value == "(empty)" {
                String::new()
            } else {
                value.to_string()
            }
        })
        .collect()
}

fn duckdb_file_provider_read_cases(
    blocks: &[DuckDbFileSqllogicBlock],
    options: DuckDbFileUpstreamReadOptions,
) -> Vec<DuckDbFileUpstreamReadCase> {
    let mut cases = Vec::new();
    let mut transaction_depth = 0usize;
    let mut active_catalog_suffix = String::new();
    let mut catalog_aliases = vec![DuckDbFileCatalogAlias {
        alias: "ducklake".to_string(),
        catalog_suffix: String::new(),
        snapshot: None,
    }];
    for (block_index, block) in blocks.iter().enumerate() {
        if let DuckDbFileSqllogicBlock::Query {
            sql,
            expected_rows,
            expected_via_duckdb,
            rowsort,
            line,
        } = block
            && transaction_depth == 0
        {
            if *expected_via_duckdb
                && !duckdb_file_query_references_catalog_alias(sql, &catalog_aliases)
            {
                apply_duckdb_file_transaction_marker(block, &mut transaction_depth);
                apply_duckdb_file_catalog_alias_marker(
                    block,
                    &mut active_catalog_suffix,
                    &mut catalog_aliases,
                );
                continue;
            }
            if let Some((rewritten_sql, table_registrations)) =
                normalize_duckdb_file_provider_read_query(
                    sql,
                    &active_catalog_suffix,
                    &catalog_aliases,
                    options,
                )
            {
                let rowsort = *rowsort || duckdb_file_is_unordered_provider_read(&rewritten_sql);
                cases.push(DuckDbFileUpstreamReadCase {
                    block_index,
                    line: *line,
                    sql: rewritten_sql,
                    source_sql: sql.clone(),
                    table_registrations,
                    expected_rows: expected_rows.clone(),
                    expected_via_duckdb: *expected_via_duckdb,
                    rowsort,
                    order_by_all_limit: duckdb_file_order_by_all_limit(sql),
                });
            }
        }
        apply_duckdb_file_transaction_marker(block, &mut transaction_depth);
        apply_duckdb_file_catalog_alias_marker(
            block,
            &mut active_catalog_suffix,
            &mut catalog_aliases,
        );
    }
    cases
}

fn duckdb_file_query_references_catalog_alias(
    sql: &str,
    catalog_aliases: &[DuckDbFileCatalogAlias],
) -> bool {
    let lower = sql.to_ascii_lowercase();
    find_next_duckdb_file_catalog_reference(&lower, 0, catalog_aliases).is_some()
}

fn duckdb_file_is_unordered_provider_read(sql: &str) -> bool {
    let lower = sql.to_ascii_lowercase();
    !lower.contains(" order by ") && !lower.contains(" limit ")
}

fn normalize_duckdb_file_provider_read_query(
    sql: &str,
    active_catalog_suffix: &str,
    catalog_aliases: &[DuckDbFileCatalogAlias],
    options: DuckDbFileUpstreamReadOptions,
) -> Option<(String, Vec<DuckDbFileUpstreamTableRegistration>)> {
    let sql = strip_duckdb_file_order_by_all(sql);
    let sql = rewrite_duckdb_file_subscript_dot_field_access(&sql);
    let sql = rewrite_duckdb_file_function_aliases(&sql);
    let sql = rewrite_duckdb_file_timestamp_special_literals(&sql);
    let sql = rewrite_duckdb_file_from_first_select(&sql);
    let lower = sql.trim_start().to_ascii_lowercase();
    let uses_virtual_columns = references_duckdb_file_virtual_column(&lower);
    let rewrite_virtual_column_wildcard = uses_virtual_columns
        && has_duckdb_file_virtual_column_wildcard_shape(&lower)
        && options.rewrite_virtual_column_wildcard;
    if uses_virtual_columns
        && (!options.allow_virtual_columns
            || (has_duckdb_file_virtual_column_wildcard_shape(&lower)
                && !rewrite_virtual_column_wildcard))
    {
        return None;
    }
    if lower.contains("glob(")
        || lower.contains("stats(")
        || lower.contains("typeof(")
        || lower.contains("ducklake_metadata.")
        || lower.contains("__ducklake_metadata")
        || contains_duckdb_file_pattern_outside_strings(&lower, "ducklake_")
        || lower.contains("created_at < now()")
        || lower.starts_with("show ")
        || is_duckdb_file_mutating_query(&sql)
    {
        return None;
    }

    if lower.starts_with("select ") || lower.starts_with("from ") {
        if let Some((rewritten, registrations)) =
            rewrite_duckdb_file_ducklake_references(&sql, catalog_aliases)
        {
            let registrations =
                mark_duckdb_file_virtual_column_registrations(registrations, uses_virtual_columns);
            let datafusion_sql = if lower.starts_with("from ") {
                format!("SELECT * {rewritten}")
            } else {
                rewritten
            };
            return Some((datafusion_sql, registrations));
        }

        if let Some((rewritten, registrations)) =
            rewrite_duckdb_file_schema_qualified_table_references(&sql, active_catalog_suffix)
        {
            let registrations =
                mark_duckdb_file_virtual_column_registrations(registrations, uses_virtual_columns);
            let datafusion_sql = if lower.starts_with("from ") {
                format!("SELECT * {rewritten}")
            } else {
                rewritten
            };
            return Some((datafusion_sql, registrations));
        }

        if let Some((rewritten, registrations)) =
            rewrite_duckdb_file_simple_unqualified_table_references(&sql, active_catalog_suffix)
        {
            let registrations =
                mark_duckdb_file_virtual_column_registrations(registrations, uses_virtual_columns);
            let datafusion_sql = if lower.starts_with("from ") {
                format!("SELECT * {rewritten}")
            } else {
                rewritten
            };
            return Some((datafusion_sql, registrations));
        }
    }

    None
}

fn references_duckdb_file_virtual_column(lower_sql: &str) -> bool {
    lower_sql.contains("rowid")
        || lower_sql.contains("snapshot_id")
        || lower_sql.contains("filename")
        || lower_sql.contains("file_row_number")
        || lower_sql.contains("file_index")
}

fn has_duckdb_file_virtual_column_wildcard_shape(lower_sql: &str) -> bool {
    lower_sql.contains("select *") || lower_sql.contains(", *") || lower_sql.contains(".*")
}

const DUCKDB_FILE_UPSTREAM_VIRTUAL_COLUMN_NAMES: &[&str] = &[
    "filename",
    "file_row_number",
    "file_index",
    "rowid",
    "snapshot_id",
];

fn duckdb_file_physical_columns_from_virtual_schema(schema: &SchemaRef) -> Option<Vec<String>> {
    let fields = schema.fields();
    let virtual_len = DUCKDB_FILE_UPSTREAM_VIRTUAL_COLUMN_NAMES.len();
    if fields.len() < virtual_len {
        return None;
    }

    let physical_len = fields.len() - virtual_len;
    let has_virtual_suffix = fields[physical_len..]
        .iter()
        .map(|field| field.name().as_str())
        .eq(DUCKDB_FILE_UPSTREAM_VIRTUAL_COLUMN_NAMES.iter().copied());
    has_virtual_suffix.then(|| {
        fields[..physical_len]
            .iter()
            .map(|field| field.name().to_string())
            .collect()
    })
}

fn rewrite_duckdb_file_virtual_column_wildcard_projection(
    sql: &str,
    virtual_table_columns: &[(String, Vec<String>)],
) -> String {
    if virtual_table_columns.is_empty() {
        return sql.to_string();
    }

    let trimmed = sql.trim_start();
    let leading_len = sql.len() - trimmed.len();
    let lower = trimmed.to_ascii_lowercase();
    if !lower.starts_with("select ") {
        return sql.to_string();
    }
    let Some(from_index) = lower.find(" from ") else {
        return sql.to_string();
    };

    let projection = &trimmed["select ".len()..from_index];
    if !projection.split(',').any(|item| item.trim() == "*") {
        return sql.to_string();
    }

    let from_clause = &trimmed[from_index + " from ".len()..];
    let Some((_, physical_columns)) = virtual_table_columns
        .iter()
        .find(|(table_name, _)| duckdb_file_from_clause_starts_with_table(from_clause, table_name))
    else {
        return sql.to_string();
    };

    let expanded_columns = physical_columns
        .iter()
        .map(|column| duckdb_file_quote_sql_identifier(column))
        .collect::<Vec<_>>()
        .join(", ");
    let rewritten_projection = projection
        .split(',')
        .map(|item| {
            if item.trim() == "*" {
                expanded_columns.as_str()
            } else {
                item.trim()
            }
        })
        .collect::<Vec<_>>()
        .join(", ");

    format!(
        "{}SELECT {rewritten_projection}{}",
        &sql[..leading_len],
        &trimmed[from_index..]
    )
}

fn duckdb_file_from_clause_starts_with_table(from_clause: &str, table_name: &str) -> bool {
    let trimmed = from_clause.trim_start();
    let Some(rest) = trimmed.strip_prefix(table_name) else {
        return false;
    };
    rest.chars()
        .next()
        .is_none_or(|ch| ch.is_ascii_whitespace() || matches!(ch, ',' | ')' | ';'))
}

fn duckdb_file_quote_sql_identifier(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

fn mark_duckdb_file_virtual_column_registrations(
    mut registrations: Vec<DuckDbFileUpstreamTableRegistration>,
    include_virtual_columns: bool,
) -> Vec<DuckDbFileUpstreamTableRegistration> {
    if include_virtual_columns {
        for registration in &mut registrations {
            registration.include_virtual_columns = true;
        }
    }
    registrations
}

fn contains_duckdb_file_pattern_outside_strings(sql: &str, pattern: &str) -> bool {
    let bytes = sql.as_bytes();
    let pattern = pattern.as_bytes();
    let mut cursor = 0usize;
    let mut in_single_quote = false;

    while cursor < bytes.len() {
        if bytes[cursor] == b'\'' {
            if in_single_quote && bytes.get(cursor + 1) == Some(&b'\'') {
                cursor += 2;
                continue;
            }
            in_single_quote = !in_single_quote;
            cursor += 1;
            continue;
        }

        if !in_single_quote && bytes[cursor..].starts_with(pattern) {
            return true;
        }
        cursor += 1;
    }

    false
}

fn rewrite_duckdb_file_subscript_dot_field_access(sql: &str) -> String {
    let bytes = sql.as_bytes();
    let mut rewritten = String::with_capacity(sql.len());
    let mut cursor = 0usize;
    let mut in_single_quote = false;

    while cursor < bytes.len() {
        if bytes[cursor] == b'\'' {
            rewritten.push('\'');
            if in_single_quote && bytes.get(cursor + 1) == Some(&b'\'') {
                rewritten.push('\'');
                cursor += 2;
                continue;
            }
            in_single_quote = !in_single_quote;
            cursor += 1;
            continue;
        }

        if !in_single_quote && bytes[cursor] == b']' {
            rewritten.push(']');
            let mut dot = cursor + 1;
            while dot < bytes.len() && bytes[dot].is_ascii_whitespace() {
                dot += 1;
            }
            if bytes.get(dot) == Some(&b'.') {
                let mut field_start = dot + 1;
                while field_start < bytes.len() && bytes[field_start].is_ascii_whitespace() {
                    field_start += 1;
                }
                if field_start < bytes.len() && is_duckdb_file_identifier_start(bytes[field_start])
                {
                    let mut field_end = field_start + 1;
                    while field_end < bytes.len()
                        && is_duckdb_file_identifier_part(bytes[field_end])
                    {
                        field_end += 1;
                    }
                    rewritten.push_str("['");
                    rewritten.push_str(&sql[field_start..field_end]);
                    rewritten.push_str("']");
                    cursor = field_end;
                    continue;
                }
            }
            cursor += 1;
            continue;
        }

        rewritten.push(bytes[cursor] as char);
        cursor += 1;
    }

    rewritten
}

fn rewrite_duckdb_file_function_aliases(sql: &str) -> String {
    let sql =
        replace_duckdb_file_function_prefix_outside_strings(sql, "year", "date_part('year', ");
    let sql =
        replace_duckdb_file_function_prefix_outside_strings(&sql, "month", "date_part('month', ");
    let sql = replace_duckdb_file_function_prefix_outside_strings(&sql, "day", "date_part('day', ");
    let sql =
        replace_duckdb_file_function_prefix_outside_strings(&sql, "hour", "date_part('hour', ");
    let sql =
        replace_duckdb_file_function_prefix_outside_strings(&sql, "strlen", "character_length(");
    replace_duckdb_file_expression_outside_strings(
        &sql,
        "day + interval 1 day",
        "CAST(day AS TIMESTAMP) + INTERVAL 1 DAY",
    )
}

fn rewrite_duckdb_file_timestamp_special_literals(sql: &str) -> String {
    let mut rewritten = String::with_capacity(sql.len());
    let mut cursor = 0usize;

    while cursor < sql.len() {
        if !sql[cursor..].starts_with('\'') {
            let ch = sql[cursor..].chars().next().expect("cursor is in bounds");
            rewritten.push(ch);
            cursor += ch.len_utf8();
            continue;
        }

        let literal_start = cursor;
        cursor += 1;
        let mut literal = String::new();
        let mut closed = false;
        while cursor < sql.len() {
            let ch = sql[cursor..].chars().next().expect("cursor is in bounds");
            if ch == '\'' {
                let next = cursor + ch.len_utf8();
                if sql[next..].starts_with('\'') {
                    literal.push('\'');
                    cursor = next + 1;
                    continue;
                }
                cursor = next;
                closed = true;
                break;
            }
            literal.push(ch);
            cursor += ch.len_utf8();
        }

        if !closed {
            rewritten.push_str(&sql[literal_start..cursor]);
            continue;
        }

        match literal.to_ascii_lowercase().as_str() {
            "infinity" | "+infinity" => {
                rewritten.push_str("to_timestamp_micros(9223372036854775807)")
            }
            "-infinity" => rewritten.push_str("to_timestamp_micros(-9223372036854775807)"),
            _ => rewritten.push_str(&sql[literal_start..cursor]),
        }
    }

    rewritten
}

fn rewrite_duckdb_file_from_first_select(sql: &str) -> String {
    let trimmed = sql.trim_start();
    if !trimmed.to_ascii_lowercase().starts_with("from ") {
        return sql.to_string();
    }

    let Some(select_start) = find_duckdb_file_from_first_select_keyword(trimmed) else {
        return sql.to_string();
    };
    let from_body = trimmed["from".len()..select_start].trim();
    let projection = trimmed[select_start + "select".len()..].trim();
    if from_body.is_empty() || projection.is_empty() {
        return sql.to_string();
    }

    format!("SELECT {projection} FROM {from_body}")
}

fn find_duckdb_file_from_first_select_keyword(sql: &str) -> Option<usize> {
    let bytes = sql.as_bytes();
    let lower = sql.to_ascii_lowercase();
    let lower_bytes = lower.as_bytes();
    let mut cursor = "from".len();
    let mut in_single_quote = false;
    let mut paren_depth = 0usize;

    while cursor < bytes.len() {
        match bytes[cursor] {
            b'\'' => {
                if in_single_quote && bytes.get(cursor + 1) == Some(&b'\'') {
                    cursor += 2;
                    continue;
                }
                in_single_quote = !in_single_quote;
                cursor += 1;
                continue;
            }
            b'(' if !in_single_quote => {
                paren_depth += 1;
            }
            b')' if !in_single_quote => {
                paren_depth = paren_depth.saturating_sub(1);
            }
            _ => {}
        }

        if !in_single_quote
            && paren_depth == 0
            && lower_bytes[cursor..].starts_with(b"select")
            && (cursor == 0 || !duckdb_file_is_ascii_identifier_char(bytes[cursor - 1] as char))
            && bytes
                .get(cursor + "select".len())
                .is_none_or(|byte| !duckdb_file_is_ascii_identifier_char(*byte as char))
        {
            return Some(cursor);
        }

        cursor += 1;
    }

    None
}

fn replace_duckdb_file_function_prefix_outside_strings(
    sql: &str,
    function_name: &str,
    replacement: &str,
) -> String {
    let bytes = sql.as_bytes();
    let lower = sql.to_ascii_lowercase();
    let lower_bytes = lower.as_bytes();
    let pattern = format!("{function_name}(");
    let pattern = pattern.as_bytes();
    let mut rewritten = String::with_capacity(sql.len());
    let mut cursor = 0usize;
    let mut in_single_quote = false;

    while cursor < bytes.len() {
        if bytes[cursor] == b'\'' {
            rewritten.push('\'');
            if in_single_quote && bytes.get(cursor + 1) == Some(&b'\'') {
                rewritten.push('\'');
                cursor += 2;
                continue;
            }
            in_single_quote = !in_single_quote;
            cursor += 1;
            continue;
        }

        if !in_single_quote
            && lower_bytes[cursor..].starts_with(pattern)
            && (cursor == 0 || !is_duckdb_file_identifier_part(lower_bytes[cursor - 1]))
        {
            rewritten.push_str(replacement);
            cursor += pattern.len();
            continue;
        }

        rewritten.push(bytes[cursor] as char);
        cursor += 1;
    }

    rewritten
}

fn replace_duckdb_file_expression_outside_strings(
    sql: &str,
    expression: &str,
    replacement: &str,
) -> String {
    let bytes = sql.as_bytes();
    let lower = sql.to_ascii_lowercase();
    let lower_bytes = lower.as_bytes();
    let pattern = expression.as_bytes();
    let mut rewritten = String::with_capacity(sql.len());
    let mut cursor = 0usize;
    let mut in_single_quote = false;

    while cursor < bytes.len() {
        if bytes[cursor] == b'\'' {
            rewritten.push('\'');
            if in_single_quote && bytes.get(cursor + 1) == Some(&b'\'') {
                rewritten.push('\'');
                cursor += 2;
                continue;
            }
            in_single_quote = !in_single_quote;
            cursor += 1;
            continue;
        }

        if !in_single_quote && lower_bytes[cursor..].starts_with(pattern) {
            rewritten.push_str(replacement);
            cursor += pattern.len();
            continue;
        }

        rewritten.push(bytes[cursor] as char);
        cursor += 1;
    }

    rewritten
}

fn strip_duckdb_file_order_by_all(sql: &str) -> String {
    let trimmed = sql.trim_end().trim_end_matches(';').trim_end();
    let lower = trimmed.to_ascii_lowercase();
    if let Some(order_start) = lower.rfind(" order by all limit ") {
        trimmed[..order_start].trim_end().to_string()
    } else if lower.ends_with(" order by all") {
        let cutoff = trimmed.len() - " order by all".len();
        trimmed[..cutoff].trim_end().to_string()
    } else {
        trimmed.to_string()
    }
}

fn duckdb_file_order_by_all_limit(sql: &str) -> Option<usize> {
    let trimmed = sql.trim_end().trim_end_matches(';').trim_end();
    let lower = trimmed.to_ascii_lowercase();
    let marker = " order by all limit ";
    let order_start = lower.rfind(marker)?;
    let limit = trimmed[order_start + marker.len()..].trim_start();
    let limit_end = limit
        .char_indices()
        .find_map(|(idx, ch)| (!ch.is_ascii_digit()).then_some(idx))
        .unwrap_or(limit.len());
    if limit_end == 0 {
        return None;
    }
    limit[..limit_end].parse().ok()
}

fn rewrite_duckdb_file_ducklake_references(
    sql: &str,
    catalog_aliases: &[DuckDbFileCatalogAlias],
) -> Option<(String, Vec<DuckDbFileUpstreamTableRegistration>)> {
    let lower = sql.to_ascii_lowercase();
    let mut rewritten = String::with_capacity(sql.len());
    let mut registrations = Vec::new();
    let mut cursor = 0usize;

    while let Some((start, alias_len, catalog_suffix, catalog_snapshot)) =
        find_next_duckdb_file_catalog_reference(&lower, cursor, catalog_aliases)
    {
        if start > 0 && is_duckdb_file_identifier_part(lower.as_bytes()[start - 1]) {
            cursor = start + 1;
            continue;
        }
        rewritten.push_str(&sql[cursor..start]);
        let parsed = parse_duckdb_file_table_reference(
            sql,
            start,
            alias_len,
            catalog_suffix,
            catalog_snapshot,
        )?;
        rewritten.push_str(&parsed.registration.registration_name);
        push_unique_duckdb_file_registration(&mut registrations, parsed.registration);
        cursor = parsed.end;
    }

    if registrations.is_empty() {
        return None;
    }
    rewritten.push_str(&sql[cursor..]);
    Some((rewritten, registrations))
}

fn find_next_duckdb_file_catalog_reference(
    lower_sql: &str,
    cursor: usize,
    catalog_aliases: &[DuckDbFileCatalogAlias],
) -> Option<(usize, usize, String, Option<SnapshotSelector>)> {
    catalog_aliases
        .iter()
        .filter_map(|catalog_alias| {
            let alias = catalog_alias.alias.to_ascii_lowercase();
            let needle = format!("{alias}.");
            lower_sql[cursor..].find(&needle).map(|relative_start| {
                (
                    cursor + relative_start,
                    alias.len(),
                    catalog_alias.catalog_suffix.clone(),
                    catalog_alias.snapshot,
                )
            })
        })
        .min_by_key(|(start, _, _, _)| *start)
}

fn rewrite_duckdb_file_schema_qualified_table_references(
    sql: &str,
    catalog_suffix: &str,
) -> Option<(String, Vec<DuckDbFileUpstreamTableRegistration>)> {
    let mut rewritten = String::with_capacity(sql.len());
    let mut registrations = Vec::new();
    let mut cursor = 0usize;
    let tokens = duckdb_file_sql_reference_tokens(sql);

    for index in 0..tokens.len() {
        let token = &tokens[index];
        if !token.text.eq_ignore_ascii_case("from") && !token.text.eq_ignore_ascii_case("join") {
            continue;
        }
        let Some(candidate) = tokens.get(index + 1) else {
            continue;
        };
        let Some((schema_name, table_name)) = parse_duckdb_file_schema_table_token(candidate.text)
        else {
            continue;
        };
        if cursor > candidate.start {
            return None;
        }
        rewritten.push_str(&sql[cursor..candidate.start]);
        let registration_name = duckdb_file_local_table_name(&schema_name, &table_name);
        rewritten.push_str(&registration_name);
        push_unique_duckdb_file_registration(
            &mut registrations,
            DuckDbFileUpstreamTableRegistration {
                registration_name,
                catalog_suffix: catalog_suffix.to_string(),
                schema_name,
                table_name,
                snapshot: None,
                include_virtual_columns: false,
            },
        );
        cursor = candidate.end;
    }

    if registrations.is_empty() {
        return None;
    }

    rewritten.push_str(&sql[cursor..]);
    Some((rewritten, registrations))
}

fn rewrite_duckdb_file_simple_unqualified_table_references(
    sql: &str,
    catalog_suffix: &str,
) -> Option<(String, Vec<DuckDbFileUpstreamTableRegistration>)> {
    let lower = sql.to_ascii_lowercase();
    let mut rewritten = String::with_capacity(sql.len());
    let mut registrations = Vec::new();
    let mut cursor = 0usize;
    let tokens = duckdb_file_sql_reference_tokens(sql);

    for index in 0..tokens.len() {
        let token = &tokens[index];
        if !token.text.eq_ignore_ascii_case("from") && !token.text.eq_ignore_ascii_case("join") {
            continue;
        }
        let Some(candidate) = tokens.get(index + 1) else {
            continue;
        };
        let Some(table_name) = parse_duckdb_file_simple_table_token(candidate.text) else {
            continue;
        };
        if sql[skip_duckdb_file_ascii_whitespace(sql, candidate.end)..].starts_with('(') {
            continue;
        }
        if cursor > candidate.start {
            return None;
        }
        let (snapshot, end) = parse_duckdb_file_optional_at_clause(sql, &lower, candidate.end)?;
        let registration_name =
            duckdb_file_registration_name_for_snapshot("main", &table_name, snapshot);
        rewritten.push_str(&sql[cursor..candidate.start]);
        rewritten.push_str(&registration_name);
        push_unique_duckdb_file_registration(
            &mut registrations,
            DuckDbFileUpstreamTableRegistration {
                catalog_suffix: catalog_suffix.to_string(),
                registration_name,
                schema_name: "main".to_string(),
                table_name,
                snapshot,
                include_virtual_columns: false,
            },
        );
        cursor = end;
    }

    if registrations.is_empty() {
        return None;
    }

    rewritten.push_str(&sql[cursor..]);
    Some((rewritten, registrations))
}

struct DuckDbFileSqlReferenceToken<'a> {
    text: &'a str,
    start: usize,
    end: usize,
}

fn duckdb_file_sql_reference_tokens(sql: &str) -> Vec<DuckDbFileSqlReferenceToken<'_>> {
    let mut tokens = Vec::new();
    let mut token_start = None;

    for (index, ch) in sql.char_indices() {
        if ch.is_ascii_whitespace() || matches!(ch, ',' | ';' | '(' | ')') {
            if let Some(start) = token_start.take() {
                tokens.push(DuckDbFileSqlReferenceToken {
                    text: &sql[start..index],
                    start,
                    end: index,
                });
            }
        } else if token_start.is_none() {
            token_start = Some(index);
        }
    }

    if let Some(start) = token_start {
        tokens.push(DuckDbFileSqlReferenceToken {
            text: &sql[start..],
            start,
            end: sql.len(),
        });
    }

    tokens
}

fn parse_duckdb_file_schema_table_token(token: &str) -> Option<(String, String)> {
    if token.starts_with('\'')
        || token.contains('/')
        || token.contains('\\')
        || token.starts_with("ducklake.")
    {
        return None;
    }
    let token = token.trim_matches('"');
    let mut parts = token.split('.');
    let schema_name = parts.next()?;
    let table_name = parts.next()?;
    if parts.next().is_some() {
        return None;
    }
    if schema_name.is_empty() || table_name.is_empty() {
        return None;
    }
    if is_duckdb_file_metadata_catalog_reference(schema_name, table_name) {
        return None;
    }
    if !schema_name
        .chars()
        .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
        || !table_name
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
    {
        return None;
    }
    Some((schema_name.to_string(), table_name.to_string()))
}

fn parse_duckdb_file_simple_table_token(token: &str) -> Option<String> {
    if token.contains('.')
        || token.contains('/')
        || token.contains('\\')
        || token.contains('(')
        || token.starts_with('\'')
        || token.eq_ignore_ascii_case("select")
    {
        return None;
    }
    let candidate = token.trim_matches('"');
    if candidate
        .chars()
        .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
    {
        Some(candidate.to_string())
    } else {
        None
    }
}

fn is_duckdb_file_metadata_catalog_reference(schema_name: &str, table_name: &str) -> bool {
    let schema = schema_name.to_ascii_lowercase();
    let table = table_name.to_ascii_lowercase();
    matches!(schema.as_str(), "metadata" | "dl" | "xx" | "ducklake_meta")
        || schema.starts_with("__ducklake_metadata")
        || table.starts_with("ducklake_")
}

struct ParsedDuckDbFileReference {
    registration: DuckDbFileUpstreamTableRegistration,
    end: usize,
}

fn parse_duckdb_file_table_reference(
    sql: &str,
    start: usize,
    catalog_alias_len: usize,
    catalog_suffix: String,
    catalog_snapshot: Option<SnapshotSelector>,
) -> Option<ParsedDuckDbFileReference> {
    let mut cursor = start + catalog_alias_len + 1;
    let first = read_duckdb_file_sql_identifier(sql, cursor)?;
    cursor = first.end;

    let (schema_name, table_name) = if sql[cursor..].starts_with('.') {
        cursor += 1;
        let second = read_duckdb_file_sql_identifier(sql, cursor)?;
        cursor = second.end;
        (first.value, second.value)
    } else {
        ("main".to_string(), first.value)
    };

    if matches!(
        sql[cursor..].chars().next(),
        Some(ch) if ch.is_ascii_alphanumeric() || ch == '_' || ch == '.'
    ) {
        return None;
    }
    let after_name = skip_duckdb_file_ascii_whitespace(sql, cursor);
    if sql[after_name..].starts_with('(') {
        return None;
    }

    let lower = sql.to_ascii_lowercase();
    let (snapshot, end) = parse_duckdb_file_optional_at_clause(sql, &lower, cursor)?;
    let snapshot = snapshot.or(catalog_snapshot);
    let registration_name =
        duckdb_file_registration_name_for_snapshot(&schema_name, &table_name, snapshot);
    Some(ParsedDuckDbFileReference {
        registration: DuckDbFileUpstreamTableRegistration {
            catalog_suffix,
            registration_name,
            schema_name,
            table_name,
            snapshot,
            include_virtual_columns: false,
        },
        end,
    })
}

fn parse_duckdb_file_optional_at_clause(
    sql: &str,
    lower: &str,
    cursor: usize,
) -> Option<(Option<SnapshotSelector>, usize)> {
    let after_name = skip_duckdb_file_ascii_whitespace(sql, cursor);
    if !lower[after_name..].starts_with("at")
        || lower[after_name + "at".len()..]
            .chars()
            .next()
            .is_some_and(duckdb_file_is_ascii_identifier_char)
    {
        return Some((None, cursor));
    }

    let after_at = skip_duckdb_file_ascii_whitespace(sql, after_name + "at".len());
    if !sql[after_at..].starts_with('(') {
        return None;
    }
    let close = find_duckdb_file_matching_parenthesis(sql, after_at)?;
    let selector = sql[after_at + 1..close].trim();
    let selector_lower = selector.to_ascii_lowercase();
    if let Some(version_literal) = selector_lower.strip_prefix("version") {
        let version_literal = version_literal.trim_start();
        let version_literal = version_literal.strip_prefix("=>")?.trim();
        let version = version_literal.parse::<i64>().ok()?;
        return Some((
            Some(SnapshotSelector::Version(SnapshotId(version))),
            close + 1,
        ));
    }
    if let Some(timestamp_expr) = selector_lower.strip_prefix("timestamp") {
        let timestamp_expr = timestamp_expr.trim_start();
        let timestamp_expr = timestamp_expr.strip_prefix("=>")?.trim();
        if timestamp_expr == "now()" {
            return Some((None, close + 1));
        }
    }
    None
}

fn duckdb_file_registration_name_for_snapshot(
    schema_name: &str,
    table_name: &str,
    snapshot: Option<SnapshotSelector>,
) -> String {
    match snapshot {
        Some(SnapshotSelector::Version(SnapshotId(version))) => {
            format!(
                "{}_at_v{}",
                duckdb_file_local_table_name(schema_name, table_name),
                version
            )
        }
        _ => duckdb_file_local_table_name(schema_name, table_name),
    }
}

fn duckdb_file_is_ascii_identifier_char(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || ch == '_'
}

fn duckdb_file_sql_tokens(sql: &str) -> Vec<String> {
    sql.split_whitespace()
        .map(|token| {
            token
                .trim_matches(',')
                .trim_end_matches(';')
                .trim_end_matches(')')
                .to_string()
        })
        .filter(|token| !token.is_empty())
        .collect()
}

struct DuckDbFileSqlIdentifier {
    value: String,
    end: usize,
}

fn read_duckdb_file_sql_identifier(sql: &str, start: usize) -> Option<DuckDbFileSqlIdentifier> {
    if sql[start..].starts_with('"') {
        let mut value = String::new();
        let mut cursor = start + 1;
        while cursor < sql.len() {
            let ch = sql[cursor..].chars().next()?;
            if ch == '"' {
                let next = cursor + 1;
                if sql[next..].starts_with('"') {
                    value.push('"');
                    cursor = next + 1;
                    continue;
                }
                return Some(DuckDbFileSqlIdentifier {
                    value,
                    end: cursor + 1,
                });
            }
            value.push(ch);
            cursor += ch.len_utf8();
        }
        return None;
    }

    let value: String = sql[start..]
        .chars()
        .take_while(|ch| ch.is_ascii_alphanumeric() || *ch == '_')
        .collect();
    if value.is_empty() {
        None
    } else {
        Some(DuckDbFileSqlIdentifier {
            end: start + value.len(),
            value,
        })
    }
}

fn skip_duckdb_file_ascii_whitespace(sql: &str, start: usize) -> usize {
    start
        + sql[start..]
            .chars()
            .take_while(|ch| ch.is_ascii_whitespace())
            .map(char::len_utf8)
            .sum::<usize>()
}

fn find_duckdb_file_matching_parenthesis(sql: &str, open: usize) -> Option<usize> {
    if !sql[open..].starts_with('(') {
        return None;
    }
    let mut cursor = open;
    let mut depth = 0usize;
    let mut in_single_quote = false;

    while cursor < sql.len() {
        let ch = sql[cursor..].chars().next()?;
        if ch == '\'' {
            if in_single_quote && sql[cursor + ch.len_utf8()..].starts_with('\'') {
                cursor += ch.len_utf8() * 2;
                continue;
            }
            in_single_quote = !in_single_quote;
        } else if !in_single_quote {
            if ch == '(' {
                depth += 1;
            } else if ch == ')' {
                depth = depth.checked_sub(1)?;
                if depth == 0 {
                    return Some(cursor);
                }
            }
        }
        cursor += ch.len_utf8();
    }

    None
}

fn duckdb_file_local_table_name(schema_name: &str, table_name: &str) -> String {
    let candidate = if schema_name == "main" {
        table_name.to_string()
    } else {
        format!("{schema_name}__{table_name}")
    };
    let sanitized = duckdb_file_sanitize_identifier(&candidate);
    if sanitized == candidate {
        candidate
    } else {
        format!("__ducklake_{sanitized}")
    }
}

fn duckdb_file_sanitize_identifier(value: &str) -> String {
    let mut sanitized = String::new();
    for ch in value.chars() {
        if ch.is_ascii_alphanumeric() || ch == '_' {
            sanitized.push(ch);
        } else {
            sanitized.push('_');
        }
    }
    if sanitized.is_empty()
        || sanitized
            .chars()
            .next()
            .is_some_and(|ch| ch.is_ascii_digit())
    {
        sanitized.insert_str(0, "t_");
    }
    sanitized
}

fn push_unique_duckdb_file_registration(
    registrations: &mut Vec<DuckDbFileUpstreamTableRegistration>,
    registration: DuckDbFileUpstreamTableRegistration,
) {
    if registrations.iter().any(|existing| {
        existing.registration_name == registration.registration_name
            && existing.catalog_suffix == registration.catalog_suffix
            && existing.schema_name == registration.schema_name
            && existing.table_name == registration.table_name
            && existing.snapshot.map(duckdb_file_snapshot_selector_key)
                == registration.snapshot.map(duckdb_file_snapshot_selector_key)
            && existing.include_virtual_columns == registration.include_virtual_columns
    }) {
        return;
    }
    registrations.push(registration);
}

fn duckdb_file_snapshot_selector_key(selector: SnapshotSelector) -> String {
    match selector {
        SnapshotSelector::Latest => "latest".to_string(),
        SnapshotSelector::Version(SnapshotId(version)) => format!("version:{version}"),
        SnapshotSelector::AsOf(timestamp) => format!("as_of:{timestamp}"),
    }
}

fn is_duckdb_file_identifier_part(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_'
}

fn is_duckdb_file_identifier_start(byte: u8) -> bool {
    byte.is_ascii_alphabetic() || byte == b'_'
}

fn apply_duckdb_file_transaction_marker(
    block: &DuckDbFileSqllogicBlock,
    transaction_depth: &mut usize,
) {
    let sql = match block {
        DuckDbFileSqllogicBlock::Statement { sql, .. }
        | DuckDbFileSqllogicBlock::Query { sql, .. } => sql,
    };
    let lower = sql.trim_start().to_ascii_lowercase();
    if lower.starts_with("begin") || lower.starts_with("start transaction") {
        *transaction_depth += 1;
    } else if lower.starts_with("commit") || lower.starts_with("rollback") {
        *transaction_depth = transaction_depth.saturating_sub(1);
    }
}

fn apply_duckdb_file_catalog_alias_marker(
    block: &DuckDbFileSqllogicBlock,
    active_catalog_suffix: &mut String,
    catalog_aliases: &mut Vec<DuckDbFileCatalogAlias>,
) {
    let sql = match block {
        DuckDbFileSqllogicBlock::Statement { sql, .. }
        | DuckDbFileSqllogicBlock::Query { sql, .. } => sql,
    };
    let tokens = duckdb_file_sql_tokens(sql);
    let Some(command) = tokens.first() else {
        return;
    };

    if command.eq_ignore_ascii_case("attach") {
        let Some(as_index) = tokens
            .iter()
            .position(|token| token.eq_ignore_ascii_case("as"))
        else {
            return;
        };
        let Some(alias) = tokens.get(as_index + 1) else {
            return;
        };
        let alias = alias.trim_matches('"').to_string();
        let catalog_suffix = duckdb_file_catalog_suffix_from_attach(sql);
        let snapshot = duckdb_file_snapshot_version_from_attach_options(sql)
            .map(|version| SnapshotSelector::Version(SnapshotId(version)));
        if alias.is_empty() {
            return;
        }
        *active_catalog_suffix = catalog_suffix.clone();
        if let Some(existing) = catalog_aliases
            .iter_mut()
            .find(|existing| existing.alias == alias)
        {
            existing.catalog_suffix = catalog_suffix;
            existing.snapshot = snapshot;
        } else {
            catalog_aliases.push(DuckDbFileCatalogAlias {
                alias,
                catalog_suffix,
                snapshot,
            });
        }
    } else if command.eq_ignore_ascii_case("detach") {
        let Some(alias) = tokens.get(1) else {
            return;
        };
        let alias = alias.trim_matches('"');
        catalog_aliases.retain(|existing| existing.alias == "ducklake" || existing.alias != alias);
    } else if command.eq_ignore_ascii_case("use") {
        let Some(alias) = tokens.get(1) else {
            return;
        };
        let alias = alias.trim_matches('"');
        if let Some(catalog_suffix) = catalog_aliases
            .iter()
            .find(|existing| existing.alias.eq_ignore_ascii_case(alias))
            .map(|existing| existing.catalog_suffix.as_str())
        {
            *active_catalog_suffix = catalog_suffix.to_string();
        }
    }
}

fn duckdb_file_snapshot_version_from_attach_options(sql: &str) -> Option<i64> {
    let lower = sql.to_ascii_lowercase();
    let marker = "snapshot_version";
    let marker_start = lower.find(marker)?;
    let value_start = skip_duckdb_file_ascii_whitespace(sql, marker_start + marker.len());
    let value_start = sql[value_start..]
        .strip_prefix("=>")
        .map(|_| skip_duckdb_file_ascii_whitespace(sql, value_start + "=>".len()))
        .unwrap_or(value_start);
    let value = sql[value_start..]
        .chars()
        .take_while(|ch| ch.is_ascii_digit() || *ch == '-')
        .collect::<String>();
    value.parse().ok()
}

fn duckdb_file_catalog_suffix_from_attach(sql: &str) -> String {
    let lower = sql.to_ascii_lowercase();
    let marker = "${ducklake_connection}";
    if let Some(marker_start) = lower.find(marker) {
        let suffix_start = marker_start + marker.len();
        return sql[suffix_start..]
            .chars()
            .take_while(|ch| ch.is_ascii_alphanumeric() || *ch == '_' || *ch == '-')
            .collect();
    }
    duckdb_file_test_dir_catalog_suffix_from_attach(sql, &lower).unwrap_or_default()
}

fn duckdb_file_test_dir_catalog_suffix_from_attach(sql: &str, lower: &str) -> Option<String> {
    for marker in ["ducklake:__test_dir__/", "ducklake:sqlite:__test_dir__/"] {
        let Some(marker_start) = lower.find(marker) else {
            continue;
        };
        let path_start = marker_start + marker.len();
        let relative = sql[path_start..]
            .chars()
            .take_while(|ch| *ch != '\'' && *ch != '"' && !ch.is_ascii_whitespace() && *ch != ')')
            .collect::<String>();
        if relative.is_empty()
            || relative.starts_with('/')
            || relative.split('/').any(|part| part == "." || part == "..")
            || !relative
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | '.' | '/'))
        {
            return None;
        }
        return Some(format!("__TEST_DIR__/{relative}"));
    }
    None
}

fn is_duckdb_file_mutating_query(sql: &str) -> bool {
    let lower = sql.trim_start().to_ascii_lowercase();
    lower.starts_with("insert ") || lower.starts_with("update ") || lower.starts_with("delete ")
}

fn is_duckdb_file_setup_query(sql: &str) -> bool {
    let lower = sql.trim_start().to_ascii_lowercase();
    is_duckdb_file_mutating_query(sql) || lower.contains("ducklake_flush_inlined_data")
}

fn duckdb_file_replay_prefix_before(
    blocks: &[DuckDbFileSqllogicBlock],
    block_index: usize,
) -> Vec<String> {
    blocks
        .iter()
        .take(block_index)
        .filter_map(|block| match block {
            DuckDbFileSqllogicBlock::Statement {
                sql,
                expected_success: true,
            } => Some(sql.clone()),
            DuckDbFileSqllogicBlock::Query { sql, .. } if is_duckdb_file_setup_query(sql) => {
                Some(sql.clone())
            }
            _ => None,
        })
        .collect()
}

fn record_batches_to_sqllogic_rows(
    batches: &[datafusion_ducklake_provider::datafusion::arrow::record_batch::RecordBatch],
) -> Vec<Vec<String>> {
    let mut rows = Vec::new();
    for batch in batches {
        let schema = batch.schema();
        for row_index in 0..batch.num_rows() {
            let mut row = Vec::with_capacity(batch.num_columns());
            for (column_index, column) in batch.columns().iter().enumerate() {
                row.push(array_value_to_sqllogic(
                    column.as_ref(),
                    row_index,
                    Some(schema.field(column_index)),
                    false,
                ));
            }
            rows.push(row);
        }
    }
    rows
}

fn array_value_to_sqllogic(
    array: &dyn Array,
    row_index: usize,
    field: Option<&Field>,
    nested: bool,
) -> String {
    if array.is_null(row_index) {
        return "NULL".to_string();
    }
    match array.data_type() {
        DataType::Struct(_) => {
            let structs = array.as_any().downcast_ref::<StructArray>().unwrap();
            let fields = structs.fields();
            let parts = structs
                .columns()
                .iter()
                .enumerate()
                .map(|(index, column)| {
                    let child_field = fields[index].as_ref();
                    format!(
                        "'{}': {}",
                        child_field.name(),
                        array_value_to_sqllogic(
                            column.as_ref(),
                            row_index,
                            Some(child_field),
                            true
                        )
                    )
                })
                .collect::<Vec<_>>();
            return format!("{{{}}}", parts.join(", "));
        }
        DataType::List(item_field) => {
            let lists = array.as_any().downcast_ref::<ListArray>().unwrap();
            let values = lists.value(row_index);
            let parts = (0..values.len())
                .map(|index| {
                    array_value_to_sqllogic(values.as_ref(), index, Some(item_field.as_ref()), true)
                })
                .collect::<Vec<_>>();
            return format!("[{}]", parts.join(", "));
        }
        DataType::Map(_, _) => {
            let maps = array.as_any().downcast_ref::<MapArray>().unwrap();
            let entries = maps.value(row_index);
            let keys = entries.column(0);
            let values = entries.column(1);
            let (key_field, value_field) = match entries.data_type() {
                DataType::Struct(fields) if fields.len() >= 2 => {
                    (Some(fields[0].as_ref()), Some(fields[1].as_ref()))
                }
                _ => (None, None),
            };
            let parts = (0..entries.len())
                .map(|index| {
                    format!(
                        "{}={}",
                        array_value_to_sqllogic(keys.as_ref(), index, key_field, true),
                        array_value_to_sqllogic(values.as_ref(), index, value_field, true)
                    )
                })
                .collect::<Vec<_>>();
            return format!("{{{}}}", parts.join(", "));
        }
        DataType::Binary => {
            let binary = array.as_any().downcast_ref::<BinaryArray>().unwrap();
            return sqllogic_binary_or_logical_value(field, binary.value(row_index));
        }
        DataType::LargeBinary => {
            let binary = array.as_any().downcast_ref::<LargeBinaryArray>().unwrap();
            return sqllogic_binary_value(binary.value(row_index));
        }
        DataType::FixedSizeBinary(_) => {
            let binary = array
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .unwrap();
            return sqllogic_fixed_binary_or_logical_value(field, binary.value(row_index));
        }
        _ => {}
    }

    if let Some(values) = array.as_any().downcast_ref::<Int8Array>() {
        values.value(row_index).to_string()
    } else if let Some(values) = array.as_any().downcast_ref::<Int16Array>() {
        values.value(row_index).to_string()
    } else if let Some(values) = array.as_any().downcast_ref::<Int32Array>() {
        values.value(row_index).to_string()
    } else if let Some(values) = array.as_any().downcast_ref::<BooleanArray>() {
        values.value(row_index).to_string()
    } else if let Some(values) = array.as_any().downcast_ref::<Int64Array>() {
        values.value(row_index).to_string()
    } else if let Some(values) = array.as_any().downcast_ref::<UInt8Array>() {
        values.value(row_index).to_string()
    } else if let Some(values) = array.as_any().downcast_ref::<UInt16Array>() {
        values.value(row_index).to_string()
    } else if let Some(values) = array.as_any().downcast_ref::<UInt32Array>() {
        values.value(row_index).to_string()
    } else if let Some(values) = array.as_any().downcast_ref::<UInt64Array>() {
        values.value(row_index).to_string()
    } else if let Some(values) = array.as_any().downcast_ref::<Float32Array>() {
        sqllogic_float32_value(values.value(row_index))
    } else if let Some(values) = array.as_any().downcast_ref::<Float64Array>() {
        sqllogic_float_value(values.value(row_index))
    } else if let Some(values) = array.as_any().downcast_ref::<Decimal128Array>() {
        let DataType::Decimal128(_, scale) = array.data_type() else {
            unreachable!("Decimal128Array must have Decimal128 data type")
        };
        sqllogic_decimal128_value(values.value(row_index), *scale)
    } else if let Some(values) = array.as_any().downcast_ref::<Date32Array>() {
        sqllogic_date32_value(values.value(row_index))
    } else if let Some(values) = array.as_any().downcast_ref::<Time32SecondArray>() {
        sqllogic_time_value(i128::from(values.value(row_index)), 1)
    } else if let Some(values) = array.as_any().downcast_ref::<Time32MillisecondArray>() {
        sqllogic_time_value(i128::from(values.value(row_index)), 1_000)
    } else if let Some(values) = array.as_any().downcast_ref::<Time64MicrosecondArray>() {
        sqllogic_time_value(i128::from(values.value(row_index)), 1_000_000)
    } else if let Some(values) = array.as_any().downcast_ref::<Time64NanosecondArray>() {
        sqllogic_time_value(i128::from(values.value(row_index)), 1_000_000_000)
    } else if let Some(values) = array.as_any().downcast_ref::<TimestampSecondArray>() {
        sqllogic_timestamp_value(
            i128::from(values.value(row_index)),
            1,
            matches!(array.data_type(), DataType::Timestamp(_, Some(_))),
            nested,
        )
    } else if let Some(values) = array.as_any().downcast_ref::<TimestampMillisecondArray>() {
        sqllogic_timestamp_value(
            i128::from(values.value(row_index)),
            1_000,
            matches!(array.data_type(), DataType::Timestamp(_, Some(_))),
            nested,
        )
    } else if let Some(values) = array.as_any().downcast_ref::<TimestampMicrosecondArray>() {
        sqllogic_timestamp_value(
            i128::from(values.value(row_index)),
            1_000_000,
            matches!(array.data_type(), DataType::Timestamp(_, Some(_))),
            nested,
        )
    } else if let Some(values) = array.as_any().downcast_ref::<TimestampNanosecondArray>() {
        sqllogic_timestamp_value(
            i128::from(values.value(row_index)),
            1_000_000_000,
            matches!(array.data_type(), DataType::Timestamp(_, Some(_))),
            nested,
        )
    } else if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        sqllogic_string_value(array.data_type(), values.value(row_index), nested)
    } else if let Some(values) = array.as_any().downcast_ref::<StringViewArray>() {
        sqllogic_string_value(array.data_type(), values.value(row_index), nested)
    } else {
        panic!(
            "unsupported upstream DuckDB-file adapter array type {}",
            array.data_type()
        );
    }
}

fn sqllogic_binary_value(bytes: &[u8]) -> String {
    let mut value = String::new();
    for byte in bytes {
        match byte {
            b' '..=b'~' if *byte != b'\\' => value.push(*byte as char),
            b'\\' => value.push_str("\\\\"),
            _ => value.push_str(&format!("\\x{byte:02x}")),
        }
    }
    value
}

fn sqllogic_binary_or_logical_value(field: Option<&Field>, bytes: &[u8]) -> String {
    match ducklake_logical_type(field) {
        Some("geometry") => {
            geometry_wkb_to_wkt(bytes).unwrap_or_else(|| sqllogic_binary_value(bytes))
        }
        _ => sqllogic_binary_value(bytes),
    }
}

fn sqllogic_fixed_binary_or_logical_value(field: Option<&Field>, bytes: &[u8]) -> String {
    match ducklake_logical_type(field) {
        Some("uuid") if bytes.len() == 16 => sqllogic_uuid_value(bytes),
        _ => sqllogic_binary_value(bytes),
    }
}

fn ducklake_logical_type(field: Option<&Field>) -> Option<&str> {
    field?
        .metadata()
        .get("datafusion_ducklake_provider.logical_type")
        .map(String::as_str)
}

fn sqllogic_uuid_value(bytes: &[u8]) -> String {
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0],
        bytes[1],
        bytes[2],
        bytes[3],
        bytes[4],
        bytes[5],
        bytes[6],
        bytes[7],
        bytes[8],
        bytes[9],
        bytes[10],
        bytes[11],
        bytes[12],
        bytes[13],
        bytes[14],
        bytes[15],
    )
}

fn geometry_wkb_to_wkt(bytes: &[u8]) -> Option<String> {
    let mut reader = WkbReader { bytes, offset: 0 };
    let geometry = reader.read_geometry().ok()?;
    (reader.offset == bytes.len()).then(|| geometry.to_wkt())
}

struct WkbReader<'a> {
    bytes: &'a [u8],
    offset: usize,
}

#[derive(Clone, Copy)]
enum WkbEndian {
    Big,
    Little,
}

enum WkbGeometry {
    Point(Option<(f64, f64)>),
    LineString(Vec<(f64, f64)>),
    Polygon(Vec<Vec<(f64, f64)>>),
    MultiPoint(Vec<Option<(f64, f64)>>),
    MultiLineString(Vec<Vec<(f64, f64)>>),
    MultiPolygon(Vec<Vec<Vec<(f64, f64)>>>),
    GeometryCollection(Vec<WkbGeometry>),
}

impl<'a> WkbReader<'a> {
    fn read_geometry(&mut self) -> Result<WkbGeometry, ()> {
        let endian = match self.read_u8()? {
            0 => WkbEndian::Big,
            1 => WkbEndian::Little,
            _ => return Err(()),
        };
        let geometry_type = self.read_u32(endian)? % 1_000;
        match geometry_type {
            1 => self.read_point(endian).map(WkbGeometry::Point),
            2 => self.read_line_string(endian).map(WkbGeometry::LineString),
            3 => self.read_polygon(endian).map(WkbGeometry::Polygon),
            4 => {
                let count = self.read_u32(endian)? as usize;
                let mut points = Vec::with_capacity(count);
                for _ in 0..count {
                    match self.read_geometry()? {
                        WkbGeometry::Point(point) => points.push(point),
                        _ => return Err(()),
                    }
                }
                Ok(WkbGeometry::MultiPoint(points))
            }
            5 => {
                let count = self.read_u32(endian)? as usize;
                let mut lines = Vec::with_capacity(count);
                for _ in 0..count {
                    match self.read_geometry()? {
                        WkbGeometry::LineString(line) => lines.push(line),
                        _ => return Err(()),
                    }
                }
                Ok(WkbGeometry::MultiLineString(lines))
            }
            6 => {
                let count = self.read_u32(endian)? as usize;
                let mut polygons = Vec::with_capacity(count);
                for _ in 0..count {
                    match self.read_geometry()? {
                        WkbGeometry::Polygon(polygon) => polygons.push(polygon),
                        _ => return Err(()),
                    }
                }
                Ok(WkbGeometry::MultiPolygon(polygons))
            }
            7 => {
                let count = self.read_u32(endian)? as usize;
                let mut geometries = Vec::with_capacity(count);
                for _ in 0..count {
                    geometries.push(self.read_geometry()?);
                }
                Ok(WkbGeometry::GeometryCollection(geometries))
            }
            _ => Err(()),
        }
    }

    fn read_point(&mut self, endian: WkbEndian) -> Result<Option<(f64, f64)>, ()> {
        let x = self.read_f64(endian)?;
        let y = self.read_f64(endian)?;
        Ok((x.is_finite() && y.is_finite()).then_some((x, y)))
    }

    fn read_line_string(&mut self, endian: WkbEndian) -> Result<Vec<(f64, f64)>, ()> {
        let count = self.read_u32(endian)? as usize;
        self.read_points(endian, count)
    }

    fn read_polygon(&mut self, endian: WkbEndian) -> Result<Vec<Vec<(f64, f64)>>, ()> {
        let count = self.read_u32(endian)? as usize;
        let mut rings = Vec::with_capacity(count);
        for _ in 0..count {
            let point_count = self.read_u32(endian)? as usize;
            rings.push(self.read_points(endian, point_count)?);
        }
        Ok(rings)
    }

    fn read_points(&mut self, endian: WkbEndian, count: usize) -> Result<Vec<(f64, f64)>, ()> {
        let mut points = Vec::with_capacity(count);
        for _ in 0..count {
            points.push((self.read_f64(endian)?, self.read_f64(endian)?));
        }
        Ok(points)
    }

    fn read_u8(&mut self) -> Result<u8, ()> {
        let byte = *self.bytes.get(self.offset).ok_or(())?;
        self.offset += 1;
        Ok(byte)
    }

    fn read_u32(&mut self, endian: WkbEndian) -> Result<u32, ()> {
        let bytes = self.read_array::<4>()?;
        Ok(match endian {
            WkbEndian::Big => u32::from_be_bytes(bytes),
            WkbEndian::Little => u32::from_le_bytes(bytes),
        })
    }

    fn read_f64(&mut self, endian: WkbEndian) -> Result<f64, ()> {
        let bytes = self.read_array::<8>()?;
        Ok(match endian {
            WkbEndian::Big => f64::from_be_bytes(bytes),
            WkbEndian::Little => f64::from_le_bytes(bytes),
        })
    }

    fn read_array<const N: usize>(&mut self) -> Result<[u8; N], ()> {
        let end = self.offset.checked_add(N).ok_or(())?;
        let slice = self.bytes.get(self.offset..end).ok_or(())?;
        self.offset = end;
        slice.try_into().map_err(|_| ())
    }
}

impl WkbGeometry {
    fn to_wkt(&self) -> String {
        match self {
            Self::Point(point) => point
                .map(|point| format!("POINT ({})", wkt_point(point)))
                .unwrap_or_else(|| "POINT EMPTY".to_string()),
            Self::LineString(points) => {
                if points.is_empty() {
                    "LINESTRING EMPTY".to_string()
                } else {
                    format!("LINESTRING ({})", wkt_points(points))
                }
            }
            Self::Polygon(rings) => {
                if rings.is_empty() {
                    "POLYGON EMPTY".to_string()
                } else {
                    format!("POLYGON ({})", wkt_rings(rings))
                }
            }
            Self::MultiPoint(points) => {
                if points.is_empty() {
                    "MULTIPOINT EMPTY".to_string()
                } else {
                    let parts = points
                        .iter()
                        .map(|point| point.map(wkt_point).unwrap_or_else(|| "EMPTY".to_string()))
                        .collect::<Vec<_>>();
                    format!("MULTIPOINT ({})", parts.join(", "))
                }
            }
            Self::MultiLineString(lines) => {
                if lines.is_empty() {
                    "MULTILINESTRING EMPTY".to_string()
                } else {
                    let parts = lines
                        .iter()
                        .map(|line| {
                            if line.is_empty() {
                                "EMPTY".to_string()
                            } else {
                                format!("({})", wkt_points(line))
                            }
                        })
                        .collect::<Vec<_>>();
                    format!("MULTILINESTRING ({})", parts.join(", "))
                }
            }
            Self::MultiPolygon(polygons) => {
                if polygons.is_empty() {
                    "MULTIPOLYGON EMPTY".to_string()
                } else {
                    let parts = polygons
                        .iter()
                        .map(|polygon| {
                            if polygon.is_empty() {
                                "EMPTY".to_string()
                            } else {
                                format!("({})", wkt_rings(polygon))
                            }
                        })
                        .collect::<Vec<_>>();
                    format!("MULTIPOLYGON ({})", parts.join(", "))
                }
            }
            Self::GeometryCollection(geometries) => {
                if geometries.is_empty() {
                    "GEOMETRYCOLLECTION EMPTY".to_string()
                } else {
                    let parts = geometries
                        .iter()
                        .map(WkbGeometry::to_wkt)
                        .collect::<Vec<_>>();
                    format!("GEOMETRYCOLLECTION ({})", parts.join(", "))
                }
            }
        }
    }
}

fn wkt_rings(rings: &[Vec<(f64, f64)>]) -> String {
    rings
        .iter()
        .map(|ring| format!("({})", wkt_points(ring)))
        .collect::<Vec<_>>()
        .join(", ")
}

fn wkt_points(points: &[(f64, f64)]) -> String {
    points
        .iter()
        .copied()
        .map(wkt_point)
        .collect::<Vec<_>>()
        .join(", ")
}

fn wkt_point(point: (f64, f64)) -> String {
    format!("{} {}", wkt_number(point.0), wkt_number(point.1))
}

fn wkt_number(value: f64) -> String {
    if value == 0.0 {
        return "0".to_string();
    }
    if value.fract() == 0.0 {
        format!("{value:.0}")
    } else {
        value.to_string()
    }
}

fn sqllogic_date32_value(days: i32) -> String {
    if days == i32::MAX {
        return "infinity".to_string();
    }
    if days == -i32::MAX {
        return "-infinity".to_string();
    }

    let (mut year, month, day) = civil_from_days_duckdb(i128::from(days));
    let add_bc = year <= 0;
    if add_bc {
        year = -year + 1;
    }
    let year_width = if year >= 10_000_000 {
        8
    } else if year >= 1_000_000 {
        7
    } else if year >= 100_000 {
        6
    } else if year >= 10_000 {
        5
    } else {
        4
    };
    let mut value = format!("{year:0year_width$}-{month:02}-{day:02}");
    if add_bc {
        value.push_str(" (BC)");
    }
    value
}

fn sqllogic_time_value(value: i128, units_per_second: i128) -> String {
    let total_seconds = value.div_euclid(units_per_second);
    let fraction = value.rem_euclid(units_per_second);
    let hours = total_seconds / 3_600;
    let minutes = (total_seconds % 3_600) / 60;
    let seconds = total_seconds % 60;
    let mut result = format!("{hours:02}:{minutes:02}:{seconds:02}");
    if fraction != 0 {
        let width = match units_per_second {
            1 => 0,
            1_000 => 3,
            1_000_000 => 6,
            1_000_000_000 => 9,
            _ => 0,
        };
        if width > 0 {
            let mut fraction = format!("{fraction:0width$}");
            while fraction.ends_with('0') {
                fraction.pop();
            }
            result.push('.');
            result.push_str(&fraction);
        }
    }
    result
}

fn sqllogic_timestamp_value(
    value: i128,
    units_per_second: i128,
    timezone: bool,
    nested: bool,
) -> String {
    if value == i128::from(i64::MAX) {
        return "infinity".to_string();
    }
    if value == i128::from(i64::MIN) || value == -i128::from(i64::MAX) {
        return "-infinity".to_string();
    }

    let day_units = 86_400 * units_per_second;
    let days = value.div_euclid(day_units);
    let time_units = value.rem_euclid(day_units);
    let (mut year, month, day) = civil_from_days_duckdb(days);
    let add_bc = year <= 0;
    if add_bc {
        year = -year + 1;
    }
    let year_width = if year >= 10_000_000 {
        8
    } else if year >= 1_000_000 {
        7
    } else if year >= 100_000 {
        6
    } else if year >= 10_000 {
        5
    } else {
        4
    };
    let mut result = format!("{year:0year_width$}-{month:02}-{day:02}");
    if add_bc {
        result.push_str(" (BC)");
    }
    result.push(' ');
    result.push_str(&sqllogic_time_value(time_units, units_per_second));
    if timezone {
        result.push_str("+00");
    }
    if nested {
        format!("'{result}'")
    } else {
        result
    }
}

fn civil_from_days_duckdb(days_since_epoch: i128) -> (i128, i128, i128) {
    let (year, _, _) = civil_from_days_i128(days_since_epoch);
    if year <= 0 {
        civil_from_days_i128(days_since_epoch - 1)
    } else {
        civil_from_days_i128(days_since_epoch)
    }
}

fn civil_from_days_i128(days_since_epoch: i128) -> (i128, i128, i128) {
    let z = days_since_epoch + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 }.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let mut year = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    if month <= 2 {
        year += 1;
    }
    (year, month, day)
}

fn sqllogic_string_value(data_type: &DataType, value: &str, nested: bool) -> String {
    let mut value = match data_type {
        DataType::Timestamp(_, _) => value.replace('T', " "),
        _ => value.to_string(),
    };
    if matches!(data_type, DataType::Timestamp(_, Some(_))) {
        if let Some(prefix) = value.strip_suffix('Z') {
            value = format!("{prefix}+00");
        } else if let Some(prefix) = value.strip_suffix("+00:00") {
            value = format!("{prefix}+00");
        }
    }
    value = value.replace('\0', "\\0");
    if nested && value.is_empty() {
        "''".to_string()
    } else {
        value
    }
}

fn sqllogic_float_value(value: f64) -> String {
    if value.is_nan() {
        return "nan".to_string();
    }
    if value.is_infinite() {
        return if value.is_sign_positive() {
            "inf".to_string()
        } else {
            "-inf".to_string()
        };
    }
    if value != 0.0 && (value.abs() >= 1e16 || value.abs() < 1e-4) {
        normalize_positive_exponent(format!("{value:e}"))
    } else if value.is_finite() && value.fract() == 0.0 {
        format!("{value:.1}")
    } else {
        normalize_positive_exponent(value.to_string())
    }
}

fn sqllogic_float32_value(value: f32) -> String {
    if value.is_nan() {
        return "nan".to_string();
    }
    if value.is_infinite() {
        return if value.is_sign_positive() {
            "inf".to_string()
        } else {
            "-inf".to_string()
        };
    }
    if value != 0.0 && (value.abs() >= 1e16 || value.abs() < 1e-4) {
        normalize_positive_exponent(format!("{value:e}"))
    } else if value.is_finite() && value.fract() == 0.0 {
        format!("{value:.1}")
    } else {
        normalize_positive_exponent(value.to_string())
    }
}

fn normalize_positive_exponent(rendered: String) -> String {
    if let Some((mantissa, exponent)) = rendered.split_once('e')
        && !exponent.starts_with('-')
        && !exponent.starts_with('+')
    {
        return format!("{mantissa}e+{exponent}");
    }
    rendered
}

fn sqllogic_decimal128_value(value: i128, scale: i8) -> String {
    if scale <= 0 {
        return value.to_string();
    }

    let scale = scale as usize;
    let digits = value.to_string();
    let (sign, digits) = digits
        .strip_prefix('-')
        .map_or(("", digits.as_str()), |digits| ("-", digits));
    if digits.len() <= scale {
        let zeros = "0".repeat(scale - digits.len());
        format!("{sign}0.{zeros}{digits}")
    } else {
        let split_at = digits.len() - scale;
        format!("{sign}{}.{}", &digits[..split_at], &digits[split_at..])
    }
}

fn duckdb_ducklake_extension_available() -> bool {
    run_duckdb_script("INSTALL ducklake; LOAD ducklake;").is_ok()
}

/// Returns true when the DuckDB oracle must be present, i.e. a missing or failing
/// oracle has to fail the test instead of skipping it. CI sets
/// `DUCKLAKE_REQUIRE_ORACLE=1` so oracle regressions cannot pass silently.
fn oracle_required() -> bool {
    std::env::var_os("DUCKLAKE_REQUIRE_ORACLE").is_some_and(|value| {
        let value = value.to_string_lossy();
        let value = value.trim();
        !value.is_empty() && value != "0" && !value.eq_ignore_ascii_case("false")
    })
}

/// Central policy for a missing or failing DuckDB oracle.
///
/// Returns `None` so availability checks can `?`-propagate a skip, but first
/// enforces the requirement policy: when the oracle is required this panics
/// loudly instead of letting a run pass without validating anything; otherwise it
/// prints a prominent banner so a skipped run is never mistaken for a pass.
/// DuckLake format version DuckDB uses for catalogs it creates as oracle fixtures.
///
/// Defaults to DuckLake 1.1, which DuckDB 2.0 also creates by default. Set
/// `DUCKLAKE_ORACLE_FORMAT_VERSION=1.0` to run the oracles against 1.0
/// catalogs instead.
fn duckdb_oracle_format_version() -> String {
    std::env::var("DUCKLAKE_ORACLE_FORMAT_VERSION").unwrap_or_else(|_| "1.1".to_string())
}

/// Name of an inlined data table system column (`row_id`, `begin_snapshot`,
/// `end_snapshot`) in the catalog format the oracle fixtures use.
fn inlined_system_column(name: &str) -> String {
    if duckdb_oracle_format_version() == "1.0" {
        name.to_string()
    } else {
        format!("_ducklake_{name}")
    }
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

fn run_duckdb_script(sql: &str) -> Result<String, String> {
    let output = duckdb_oracle_command()
        .args(["-c", sql])
        .output()
        .map_err(|err| {
            if oracle_required() {
                panic!(
                    "DuckLake oracle required (DUCKLAKE_REQUIRE_ORACLE is set) but duckdb CLI \
                     could not be launched: {err}"
                );
            }
            err.to_string()
        })?;
    if !output.status.success() {
        return Err(String::from_utf8_lossy(&output.stderr).to_string());
    }
    Ok(String::from_utf8_lossy(&output.stdout).to_string())
}

fn duckdb_file_sqllogic_rows_after_replay(
    statements: &[String],
    catalog_filename: &str,
    query: &str,
) -> Result<Vec<Vec<String>>, String> {
    let tmp = TempDir::new().map_err(|err| err.to_string())?;
    let test_dir = tmp.path().display().to_string().replace('\'', "''");
    let catalog_path = tmp.path().join(catalog_filename);
    let catalog_path_sql = catalog_path.display().to_string().replace('\'', "''");
    let upstream_data_parquet_sql_prefix = upstream_data_parquet_sql_prefix();

    let mut sql = String::from("INSTALL ducklake; LOAD ducklake; SET timezone = 'UTC';");
    for statement in statements {
        sql.push_str(&duckdb_file_substitute_upstream_sql(
            statement,
            &test_dir,
            &catalog_path_sql,
            &upstream_data_parquet_sql_prefix,
        ));
        if !statement.trim_end().ends_with(';') {
            sql.push(';');
        }
    }
    let query = duckdb_file_copy_query_body(&duckdb_file_substitute_upstream_sql(
        query,
        &test_dir,
        &catalog_path_sql,
        &upstream_data_parquet_sql_prefix,
    ));
    let output_path = tmp.path().join("duckdb_expected.tsv");
    let output_path_sql = escape_sql_path(&output_path);
    sql.push_str(&duckdb_file_copy_to_tsv_sql(&query, &output_path_sql));
    run_duckdb_script(&sql)?;
    fs::read_to_string(&output_path)
        .map(|output| parse_duckdb_file_tsv_rows(&output))
        .map_err(|err| err.to_string())
}

fn duckdb_file_substitute_upstream_sql(
    sql: &str,
    test_dir: &str,
    catalog_path_sql: &str,
    upstream_data_parquet_sql_prefix: &str,
) -> String {
    sql.replace("__TEST_DIR__", test_dir)
        .replace("${DATA_PATH}", test_dir)
        .replace("{DATA_PATH}", test_dir)
        .replace("{TEST_DIR}", test_dir)
        .replace("${DUCKLAKE_CONNECTION}", catalog_path_sql)
        .replace("{DUCKLAKE_CONNECTION}", catalog_path_sql)
        .replace("data/parquet/", upstream_data_parquet_sql_prefix)
}

fn duckdb_file_copy_query_body(query: &str) -> String {
    let trimmed = query.trim().trim_end_matches(';').trim();
    if trimmed.to_ascii_lowercase().starts_with("from ") {
        format!("SELECT * {trimmed}")
    } else {
        trimmed.to_string()
    }
}

fn duckdb_file_copy_to_tsv_sql(query: &str, output_path_sql: &str) -> String {
    format!(
        "COPY ({query}) TO '{output_path_sql}' (FORMAT CSV, HEADER false, DELIMITER '\t', NULL 'NULL')"
    )
}

fn parse_duckdb_file_tsv_rows(output: &str) -> Vec<Vec<String>> {
    let mut rows = Vec::new();
    let mut row = Vec::new();
    let mut field = String::new();
    let mut chars = output.chars().peekable();
    let mut in_quotes = false;
    let mut at_field_start = true;

    while let Some(ch) = chars.next() {
        if in_quotes {
            if ch == '"' {
                if chars.peek() == Some(&'"') {
                    field.push('"');
                    chars.next();
                } else {
                    in_quotes = false;
                }
            } else {
                push_duckdb_file_tsv_char(&mut field, ch);
            }
            at_field_start = false;
            continue;
        }

        match ch {
            '"' if at_field_start => {
                in_quotes = true;
                at_field_start = false;
            }
            '\t' => {
                row.push(std::mem::take(&mut field));
                at_field_start = true;
            }
            '\n' => {
                row.push(std::mem::take(&mut field));
                rows.push(std::mem::take(&mut row));
                at_field_start = true;
            }
            '\r' => {}
            _ => {
                push_duckdb_file_tsv_char(&mut field, ch);
                at_field_start = false;
            }
        }
    }

    if !field.is_empty() || !row.is_empty() {
        row.push(field);
        rows.push(row);
    }

    rows
}

fn push_duckdb_file_tsv_char(field: &mut String, ch: char) {
    if ch == '\0' {
        field.push_str("\\0");
    } else {
        field.push(ch);
    }
}

fn workspace_path(relative: &str) -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(relative)
}

fn upstream_data_parquet_sql_prefix() -> String {
    let mut prefix = escape_sql_path(&workspace_path("external-projects/ducklake/data/parquet"));
    prefix.push('/');
    prefix
}

async fn datafusion_query_rows(
    catalog_path: &std::path::Path,
    table_name: &str,
    projection: &str,
    order_by: &str,
) -> Vec<(i32, String)> {
    datafusion_query_rows_with_selector(catalog_path, table_name, projection, order_by, None).await
}

async fn assert_duckdb_file_snapshot_queries_match_datafusion(
    fixture: &DuckDbFileFixture,
    datafusion_table_name: &str,
    duckdb_table_ref: &str,
    projection: &str,
    order_by: &str,
    min_matches: usize,
    require_distinct_rows: bool,
    label: &str,
) {
    let backend = DuckDbCatalog::new(fixture.catalog_path());
    let snapshots = backend.snapshots().await.unwrap();
    let mut matched_versions = Vec::new();
    let mut matched_timestamps = Vec::new();

    for snapshot in snapshots {
        let version_query = format!(
            "SELECT {projection} FROM {duckdb_table_ref} AT (VERSION => {}) ORDER BY {order_by}",
            snapshot.snapshot_id.0
        );
        let Some(duckdb_rows) = fixture.try_duckdb_query_rows(&version_query) else {
            continue;
        };
        let datafusion_rows = datafusion_query_rows_with_selector(
            fixture.catalog_path(),
            datafusion_table_name,
            projection,
            order_by,
            Some(SnapshotSelector::Version(snapshot.snapshot_id)),
        )
        .await;

        assert_eq!(
            datafusion_rows, duckdb_rows,
            "{label} version snapshot {}",
            snapshot.snapshot_id.0
        );
        matched_versions.push((snapshot.snapshot_id, duckdb_rows));

        let timestamp_query = format!(
            "SELECT {projection} FROM {duckdb_table_ref} AT (TIMESTAMP => make_timestamptz({})) ORDER BY {order_by}",
            snapshot.snapshot_time
        );
        let Some(duckdb_timestamp_rows) = fixture.try_duckdb_query_rows(&timestamp_query) else {
            continue;
        };
        let datafusion_timestamp_rows = datafusion_query_rows_with_selector(
            fixture.catalog_path(),
            datafusion_table_name,
            projection,
            order_by,
            Some(SnapshotSelector::AsOf(snapshot.snapshot_time)),
        )
        .await;

        assert_eq!(
            datafusion_timestamp_rows, duckdb_timestamp_rows,
            "{label} timestamp {} at snapshot {}",
            snapshot.snapshot_time, snapshot.snapshot_id.0
        );
        matched_timestamps.push((snapshot.snapshot_time, duckdb_timestamp_rows));
    }

    assert!(
        matched_versions.len() >= min_matches,
        "{label} expected at least {min_matches} DuckDB-readable table versions, got {matched_versions:?}"
    );
    assert!(
        matched_timestamps.len() >= min_matches,
        "{label} expected at least {min_matches} DuckDB-readable table timestamps, got {matched_timestamps:?}"
    );

    if require_distinct_rows {
        assert!(
            matched_versions
                .windows(2)
                .any(|versions| versions[0].1 != versions[1].1),
            "{label} fixture did not produce distinct version row sets: {matched_versions:?}"
        );
        assert!(
            matched_timestamps
                .windows(2)
                .any(|timestamps| timestamps[0].1 != timestamps[1].1),
            "{label} fixture did not produce distinct timestamp row sets: {matched_timestamps:?}"
        );
    }
}

async fn duckdb_file_catalog_settings_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let catalog = DuckDbCatalog::new(catalog_path);
    let settings = catalog_settings(&catalog).await.unwrap();
    vec![
        vec![
            settings.catalog_type,
            "true".to_string(),
            (!settings.data_path.is_empty()).to_string(),
        ],
        vec![(!settings.data_path.is_empty()).to_string()],
    ]
}

async fn duckdb_file_default_path_layout_rows(fixture: &DuckDbFileFixture) -> Vec<Vec<String>> {
    let catalog = DuckDbCatalog::new(fixture.catalog_path());
    let settings = catalog_settings(&catalog).await.unwrap();
    let configured_data_path = duckdb_file_resolve_catalog_relative_path(
        fixture.catalog_path(),
        std::path::Path::new(&settings.data_path),
    );
    vec![
        vec![duckdb_file_paths_equal(&configured_data_path, fixture.data_path()).to_string()],
        vec![duckdb_file_count_files_containing(fixture.data_path(), "main/test/").to_string()],
        vec![duckdb_file_count_files_containing(fixture.data_path(), "s1/test/").to_string()],
    ]
}

fn duckdb_file_resolve_catalog_relative_path(
    catalog_path: &std::path::Path,
    data_path: &std::path::Path,
) -> std::path::PathBuf {
    if data_path.is_absolute() {
        data_path.to_path_buf()
    } else {
        catalog_path.parent().unwrap().join(data_path)
    }
}

fn duckdb_file_paths_equal(left: &std::path::Path, right: &std::path::Path) -> bool {
    match (fs::canonicalize(left), fs::canonicalize(right)) {
        (Ok(left), Ok(right)) => left == right,
        _ => left == right,
    }
}

fn duckdb_file_count_files_containing(root: &std::path::Path, needle: &str) -> usize {
    let Ok(entries) = fs::read_dir(root) else {
        return 0;
    };
    entries
        .flatten()
        .map(|entry| {
            let path = entry.path();
            if path.is_dir() {
                duckdb_file_count_files_containing(&path, needle)
            } else {
                let normalized = path.to_string_lossy().replace('\\', "/");
                usize::from(normalized.contains(needle))
            }
        })
        .sum()
}

async fn datafusion_query_rows_with_selector(
    catalog_path: &std::path::Path,
    table_name: &str,
    projection: &str,
    order_by: &str,
    selector: Option<SnapshotSelector>,
) -> Vec<(i32, String)> {
    let ctx = SessionContext::new();
    let backend = Arc::new(DuckDbCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", table_name, selector)
        .await
        .unwrap();
    ctx.register_table(table_name, Arc::new(table)).unwrap();

    let batches = ctx
        .sql(&format!(
            "SELECT {projection} FROM {table_name} ORDER BY {order_by}"
        ))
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
        let names = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((ids.value(row), names.value(row).to_string()));
        }
    }
    rows
}

async fn datafusion_query_duckdb_file_external_nested_struct_rows(
    catalog_path: &std::path::Path,
) -> Vec<(i32, i32, i32)> {
    let ctx = SessionContext::new();
    let backend = Arc::new(DuckDbCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "external_nested", None)
        .await
        .unwrap();
    ctx.register_table("external_nested", Arc::new(table))
        .unwrap();

    let batches = ctx
        .sql("SELECT id, s FROM external_nested ORDER BY id")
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
        let renamed = structs
            .column_by_name("renamed")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let added = structs
            .column_by_name("c")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((ids.value(row), renamed.value(row), added.value(row)));
        }
    }
    rows
}

async fn datafusion_query_duckdb_file_external_nested_list_rows(
    catalog_path: &std::path::Path,
) -> Vec<(i32, i32, i32)> {
    let ctx = SessionContext::new();
    let backend = Arc::new(DuckDbCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "external_nested", None)
        .await
        .unwrap();
    ctx.register_table("external_nested", Arc::new(table))
        .unwrap();

    let batches = ctx
        .sql("SELECT id, items FROM external_nested ORDER BY id")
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
            let structs = values.as_any().downcast_ref::<StructArray>().unwrap();
            let renamed = structs
                .column_by_name("renamed")
                .unwrap()
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            let added = structs
                .column_by_name("b")
                .unwrap()
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            for item in 0..structs.len() {
                rows.push((ids.value(row), renamed.value(item), added.value(item)));
            }
        }
    }
    rows.sort();
    rows
}

async fn datafusion_query_duckdb_file_external_nested_map_rows(
    catalog_path: &std::path::Path,
) -> Vec<(i32, String, i32, i32)> {
    let ctx = SessionContext::new();
    let backend = Arc::new(DuckDbCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "external_nested", None)
        .await
        .unwrap();
    ctx.register_table("external_nested", Arc::new(table))
        .unwrap();

    let batches = ctx
        .sql("SELECT id, attrs FROM external_nested ORDER BY id")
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
        let keys = maps.keys().as_any().downcast_ref::<StringArray>().unwrap();
        let values = maps
            .values()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let renamed = values
            .column_by_name("renamed")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let added = values
            .column_by_name("b")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        for row in 0..maps.len() {
            let start = maps.offsets()[row] as usize;
            let end = maps.offsets()[row + 1] as usize;
            for item in start..end {
                rows.push((
                    ids.value(row),
                    keys.value(item).to_string(),
                    renamed.value(item),
                    added.value(item),
                ));
            }
        }
    }
    rows.sort();
    rows
}

async fn datafusion_query_duckdb_file_sqllogic_rows(
    catalog_path: &std::path::Path,
    table_name: &str,
    query: &str,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(DuckDbCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", table_name, None)
        .await
        .unwrap();
    ctx.register_table(table_name, Arc::new(table)).unwrap();
    let batches = ctx.sql(query).await.unwrap().collect().await.unwrap();
    record_batches_to_sqllogic_rows(&batches)
}

async fn duckdb_file_factory_query_strings_with_metadata_schema(
    catalog_path: &std::path::Path,
    metadata_schema: &str,
    registration_name: &str,
    query: &str,
) -> Vec<String> {
    let ctx = SessionContext::new();
    let factory = DuckLakeTableFactory;
    let cmd = CreateExternalTable::builder(
        TableReference::bare(registration_name),
        catalog_path.display().to_string(),
        "ducklake",
        Arc::new(DFSchema::empty()),
    )
    .with_options(HashMap::from([
        ("backend".to_string(), "duckdb".to_string()),
        ("schema".to_string(), "main".to_string()),
        ("table".to_string(), "tbl".to_string()),
        ("metadata_schema".to_string(), metadata_schema.to_string()),
    ]))
    .build();

    let table = factory.create(&ctx.state(), &cmd).await.unwrap();
    ctx.register_table(registration_name, table).unwrap();
    let batches = ctx.sql(query).await.unwrap().collect().await.unwrap();
    record_batches_to_sqllogic_rows(&batches)
        .into_iter()
        .map(|mut row| {
            assert_eq!(row.len(), 1);
            row.remove(0)
        })
        .collect()
}

async fn catalog_provider_rows(ctx: &SessionContext, table_ref: &str) -> Vec<(i32, String)> {
    catalog_provider_rows_for_columns(ctx, table_ref, "id", "name").await
}

async fn catalog_provider_rows_for_columns(
    ctx: &SessionContext,
    table_ref: &str,
    id_column: &str,
    label_column: &str,
) -> Vec<(i32, String)> {
    let batches = ctx
        .sql(&format!(
            "SELECT {id_column}, {label_column} FROM {table_ref} ORDER BY {id_column}, {label_column}"
        ))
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

const DUCKDB_FILE_MEMORY_STORE_URL: &str = "memory://duckdb-file-lake";
const DUCKDB_FILE_MEMORY_DATA_PATH: &str = "memory://duckdb-file-lake/";

async fn move_duckdb_file_fixture_data_to_memory_store(
    fixture: &DuckDbFileFixture,
) -> Arc<InMemory> {
    move_duckdb_file_fixture_table_data_to_memory_store(fixture, "numbers").await
}

async fn move_duckdb_file_fixture_table_data_to_memory_store(
    fixture: &DuckDbFileFixture,
    table: &str,
) -> Arc<InMemory> {
    let backend = DuckDbCatalog::new(fixture.catalog_path());
    let plan = plan_table_scan(&backend, "main", table, SnapshotSelector::Latest)
        .await
        .unwrap();
    assert!(!plan.files.is_empty());

    let store = Arc::new(InMemory::new());
    for file in plan.files {
        let local_path = std::path::PathBuf::from(&file.resolved_path);
        let object_path =
            duckdb_file_memory_path_from_resolved_local(fixture.data_path(), &file.resolved_path);
        store
            .put(
                &duckdb_file_memory_object_path(&object_path),
                PutPayload::from(fs::read(&local_path).unwrap()),
            )
            .await
            .unwrap();
        fs::remove_file(&local_path).unwrap();
    }

    fixture
        .run_catalog_sql(&format!(
            "UPDATE ducklake_metadata \
             SET value = '{}' \
             WHERE key = 'data_path' AND scope IS NULL",
            DUCKDB_FILE_MEMORY_DATA_PATH
        ))
        .expect("DuckDB-file catalog data_path update should succeed");

    store
}

fn register_duckdb_file_memory_store(ctx: &SessionContext, store: Arc<InMemory>) {
    let store_url = ObjectStoreUrl::parse(DUCKDB_FILE_MEMORY_STORE_URL).unwrap();
    ctx.register_object_store(store_url.as_ref(), store);
}

async fn duckdb_file_visible_data_file_paths(backend: &DuckDbCatalog) -> Vec<String> {
    duckdb_file_visible_table_data_file_paths(backend, "numbers").await
}

async fn duckdb_file_visible_table_data_file_paths(
    backend: &DuckDbCatalog,
    table: &str,
) -> Vec<String> {
    let mut paths = plan_table_scan(backend, "main", table, SnapshotSelector::Latest)
        .await
        .unwrap()
        .files
        .into_iter()
        .map(|file| duckdb_file_memory_path_from_resolved_store(&file.resolved_path))
        .collect::<Vec<_>>();
    paths.sort();
    paths
}

async fn duckdb_file_visible_delete_file_paths(backend: &DuckDbCatalog) -> Vec<String> {
    duckdb_file_visible_table_delete_file_paths(backend, "numbers").await
}

async fn duckdb_file_visible_table_delete_file_paths(
    backend: &DuckDbCatalog,
    table: &str,
) -> Vec<String> {
    let mut paths = plan_table_scan(backend, "main", table, SnapshotSelector::Latest)
        .await
        .unwrap()
        .files
        .into_iter()
        .filter_map(|file| file.resolved_delete_path)
        .map(|path| duckdb_file_memory_path_from_resolved_store(&path))
        .collect::<Vec<_>>();
    paths.sort();
    paths
}

async fn duckdb_file_visible_partition_values(
    backend: &DuckDbCatalog,
    table: &str,
) -> Vec<Option<String>> {
    let plan = plan_table_scan(backend, "main", table, SnapshotSelector::Latest)
        .await
        .unwrap();
    let active_file_ids = plan
        .files
        .iter()
        .map(|file| file.data.data_file_id)
        .collect::<HashSet<_>>();
    let mut values = plan
        .partition_values
        .iter()
        .filter(|value| active_file_ids.contains(&value.data_file_id))
        .map(|value| value.partition_value.clone())
        .collect::<Vec<_>>();
    values.sort();
    values.dedup();
    values
}

async fn duckdb_file_scheduled_paths(backend: &DuckDbCatalog) -> Vec<String> {
    let mut paths = backend
        .files_scheduled_for_deletion()
        .await
        .unwrap()
        .into_iter()
        .map(|file| file.path)
        .collect::<Vec<_>>();
    paths.sort();
    paths
}

fn duckdb_file_latest_snapshot(snapshots: &[Snapshot]) -> SnapshotId {
    snapshots
        .iter()
        .map(|snapshot| snapshot.snapshot_id)
        .max_by_key(|snapshot_id| snapshot_id.0)
        .expect("DuckDB-file fixture should have at least one snapshot")
}

async fn assert_duckdb_file_memory_object_exists(store: &InMemory, path: &str) {
    let bytes = store
        .get(&duckdb_file_memory_object_path(path))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert!(!bytes.is_empty());
}

async fn assert_duckdb_file_memory_object_missing(store: &InMemory, path: &str) {
    let result = store.get(&duckdb_file_memory_object_path(path)).await;
    assert!(result.is_err(), "expected object {path:?} to be missing");
}

fn duckdb_file_memory_object_path(path: &str) -> ObjectStorePath {
    ObjectStorePath::from(duckdb_file_memory_object_path_string(path))
}

fn duckdb_file_memory_object_path_string(path: &str) -> String {
    path.strip_prefix(DUCKDB_FILE_MEMORY_DATA_PATH)
        .or_else(|| path.strip_prefix(DUCKDB_FILE_MEMORY_STORE_URL))
        .unwrap_or(path)
        .trim_start_matches('/')
        .to_string()
}

fn duckdb_file_memory_path_from_resolved_local(root: &std::path::Path, resolved: &str) -> String {
    std::path::Path::new(resolved)
        .strip_prefix(root)
        .unwrap()
        .to_string_lossy()
        .replace('\\', "/")
}

fn duckdb_file_memory_path_from_resolved_store(resolved: &str) -> String {
    resolved
        .strip_prefix(DUCKDB_FILE_MEMORY_DATA_PATH)
        .or_else(|| resolved.strip_prefix(DUCKDB_FILE_MEMORY_STORE_URL))
        .unwrap_or(resolved)
        .trim_start_matches('/')
        .to_string()
}

async fn datafusion_append_numbers(catalog_path: &std::path::Path) -> Vec<(i32, String)> {
    let ctx = SessionContext::new();
    let backend = Arc::new(DuckDbCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "numbers", None)
        .await
        .unwrap();
    ctx.register_table("numbers", Arc::new(table)).unwrap();

    let inserted = ctx
        .sql("INSERT INTO numbers VALUES (4, 'delta'), (5, 'epsilon')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_dml_count(&inserted, 2);

    datafusion_query_rows(catalog_path, "numbers", "id, name", "id").await
}

async fn datafusion_append_partitioned_rows(catalog_path: &std::path::Path) -> Vec<(i32, String)> {
    let ctx = SessionContext::new();
    let backend = Arc::new(DuckDbCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "partitioned", None)
        .await
        .unwrap();
    ctx.register_table("partitioned", Arc::new(table)).unwrap();

    let inserted = ctx
        .sql(
            "INSERT INTO partitioned VALUES \
             (0, 'df-zero'), (1, 'df-one'), (2, 'df-two')",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_dml_count(&inserted, 3);

    datafusion_query_rows(
        catalog_path,
        "partitioned",
        "part_key, value",
        "part_key, value",
    )
    .await
}

async fn datafusion_delete_partitioned_row(catalog_path: &std::path::Path) -> Vec<(i32, String)> {
    let ctx = SessionContext::new();
    let backend = Arc::new(DuckDbCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "partitioned", None)
        .await
        .unwrap();
    ctx.register_table("partitioned", Arc::new(table)).unwrap();

    let deleted = ctx
        .sql("DELETE FROM partitioned WHERE part_key = 0")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_dml_count(&deleted, 1);

    datafusion_query_rows(
        catalog_path,
        "partitioned",
        "part_key, value",
        "part_key, value",
    )
    .await
}

async fn datafusion_update_partitioned_row(catalog_path: &std::path::Path) -> Vec<(i32, String)> {
    let ctx = SessionContext::new();
    let backend = Arc::new(DuckDbCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "partitioned", None)
        .await
        .unwrap();
    ctx.register_table("partitioned", Arc::new(table)).unwrap();

    let updated = ctx
        .sql("UPDATE partitioned SET part_key = 2, value = 'ONE' WHERE part_key = 1")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_dml_count(&updated, 1);

    datafusion_query_rows(
        catalog_path,
        "partitioned",
        "part_key, value",
        "part_key, value",
    )
    .await
}

async fn latest_written_partition_values(catalog_path: &std::path::Path) -> Vec<Option<String>> {
    let backend = DuckDbCatalog::new(catalog_path);
    let plan = plan_table_scan(&backend, "main", "partitioned", SnapshotSelector::Latest)
        .await
        .unwrap();
    let latest_file_ids: HashSet<_> = plan
        .files
        .iter()
        .filter(|file| file.data.validity.begin == plan.snapshot)
        .map(|file| file.data.data_file_id)
        .collect();
    let mut values: Vec<_> = plan
        .partition_values
        .iter()
        .filter(|value| latest_file_ids.contains(&value.data_file_id))
        .map(|value| value.partition_value.clone())
        .collect();
    values.sort();
    values
}

async fn datafusion_delete_number(catalog_path: &std::path::Path) -> Vec<(i32, String)> {
    let ctx = SessionContext::new();
    let backend = Arc::new(DuckDbCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "numbers", None)
        .await
        .unwrap();
    ctx.register_table("numbers", Arc::new(table)).unwrap();

    let deleted = ctx
        .sql("DELETE FROM numbers WHERE id = 2")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_dml_count(&deleted, 1);

    datafusion_query_rows(catalog_path, "numbers", "id, name", "id").await
}

async fn datafusion_truncate_inlined_numbers(catalog_path: &std::path::Path) -> Vec<(i32, String)> {
    let ctx = SessionContext::new();
    let backend = Arc::new(DuckDbCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "numbers", None)
        .await
        .unwrap();
    ctx.register_table("numbers", Arc::new(table)).unwrap();

    let deleted = ctx
        .sql("DELETE FROM numbers")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_dml_count(&deleted, 3);

    let deleted_again = ctx
        .sql("DELETE FROM numbers")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_dml_count(&deleted_again, 0);

    datafusion_query_rows(catalog_path, "numbers", "id, name", "id").await
}

async fn datafusion_update_number(catalog_path: &std::path::Path) -> Vec<(i32, String)> {
    let ctx = SessionContext::new();
    let backend = Arc::new(DuckDbCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "numbers", None)
        .await
        .unwrap();
    ctx.register_table("numbers", Arc::new(table)).unwrap();

    let updated = ctx
        .sql("UPDATE numbers SET name = 'BETA' WHERE id = 2")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_dml_count(&updated, 1);

    datafusion_query_rows(catalog_path, "numbers", "id, name", "id").await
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

fn duckdb_file_inlined_truncate_counts(catalog_path: &std::path::Path) -> (i64, i64, i64) {
    let latest_snapshot = duckdb_file_catalog_scalar_i64(
        catalog_path,
        "SELECT COALESCE(MAX(snapshot_id), 0) FROM ducklake_snapshot",
    );
    let table_name = duckdb_file_catalog_scalar_string(
        catalog_path,
        "SELECT table_name FROM ducklake_inlined_data_tables \
         WHERE table_id = 1 ORDER BY schema_version DESC LIMIT 1",
    );
    let quoted_table = duckdb_file_quote_sql_identifier(&table_name);
    let active_inlined_rows = duckdb_file_catalog_scalar_i64(
        catalog_path,
        &format!(
            "SELECT COUNT(*) FROM {quoted_table} WHERE {} IS NULL",
            inlined_system_column("end_snapshot")
        ),
    );
    let closed_at_latest = duckdb_file_catalog_scalar_i64(
        catalog_path,
        &format!(
            "SELECT COUNT(*) FROM {quoted_table} WHERE {} = {latest_snapshot}",
            inlined_system_column("end_snapshot")
        ),
    );
    (latest_snapshot, active_inlined_rows, closed_at_latest)
}

fn duckdb_file_inlined_delete_count(catalog_path: &std::path::Path, table_id: i64) -> i64 {
    duckdb_file_catalog_scalar_i64(
        catalog_path,
        &format!("SELECT COUNT(*) FROM ducklake_inlined_delete_{table_id}"),
    )
}

fn duckdb_file_active_delete_file_summary(
    catalog_path: &std::path::Path,
) -> (i64, i64, i64, i64, String) {
    let active_files = duckdb_file_catalog_scalar_i64(
        catalog_path,
        "SELECT COUNT(*) FROM ducklake_delete_file WHERE end_snapshot IS NULL",
    );
    let delete_count = duckdb_file_catalog_scalar_i64(
        catalog_path,
        "SELECT COALESCE(SUM(delete_count), 0) FROM ducklake_delete_file WHERE end_snapshot IS NULL",
    );
    let begin_snapshot = duckdb_file_catalog_scalar_i64(
        catalog_path,
        "SELECT COALESCE(MIN(begin_snapshot), 0) FROM ducklake_delete_file WHERE end_snapshot IS NULL",
    );
    let partial_max = duckdb_file_catalog_scalar_i64(
        catalog_path,
        "SELECT COALESCE(MAX(partial_max), 0) FROM ducklake_delete_file WHERE end_snapshot IS NULL",
    );
    let format = duckdb_file_catalog_scalar_string(
        catalog_path,
        "SELECT format FROM ducklake_delete_file WHERE end_snapshot IS NULL ORDER BY delete_file_id LIMIT 1",
    );
    (
        active_files,
        delete_count,
        begin_snapshot,
        partial_max,
        format,
    )
}

fn duckdb_file_catalog_scalar_i64(catalog_path: &std::path::Path, sql: &str) -> i64 {
    duckdb_file_catalog_scalar_string(catalog_path, sql)
        .parse()
        .unwrap()
}

fn duckdb_file_catalog_scalar_string(catalog_path: &std::path::Path, sql: &str) -> String {
    let output = Command::new("duckdb")
        .args([
            "-no-init",
            "-batch",
            "-csv",
            "-noheader",
            catalog_path.to_str().unwrap(),
            "-c",
            sql,
        ])
        .output()
        .expect("duckdb catalog metadata query should start");
    assert!(
        output.status.success(),
        "duckdb catalog metadata query failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_string()
}

fn parse_csv_rows(output: &str) -> Vec<(i32, String)> {
    output
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| {
            let (id, name) = line
                .split_once(',')
                .unwrap_or_else(|| panic!("unexpected DuckDB CSV row: {line}"));
            (id.parse().unwrap(), name.trim_matches('"').to_string())
        })
        .collect()
}

fn parse_csv_strings(output: &str) -> Vec<String> {
    output
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| line.trim_matches('"').replace("\"\"", "\""))
        .collect()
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

fn escape_sql_path(path: &std::path::Path) -> String {
    path.display().to_string().replace('\'', "''")
}
