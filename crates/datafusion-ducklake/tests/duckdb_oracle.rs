#![cfg(feature = "sqlite")]

#[path = "support/upstream_syntax.rs"]
mod upstream_syntax;

use upstream_syntax::normalize_upstream_sqllogictest_syntax;

#[cfg(feature = "variant")]
#[path = "support/upstream_variant.rs"]
mod upstream_variant;

#[cfg(feature = "object-store-s3")]
use std::collections::HashMap;
use std::fs;
use std::process::Command;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

#[cfg(feature = "object-store-s3")]
use datafusion_ducklake_provider::DuckLakeTableFactory;
use datafusion_ducklake_provider::datafusion::arrow::array::{
    Array, ArrayRef, BinaryArray, Date32Array, FixedSizeBinaryArray, Float32Array, Float64Array,
    Int32Array, Int64Array, LargeBinaryArray, ListArray, MapArray, StringArray, StructArray,
    Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray, Time64NanosecondArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, UInt64Array,
};
use datafusion_ducklake_provider::datafusion::arrow::buffer::OffsetBuffer;
use datafusion_ducklake_provider::datafusion::arrow::compute::cast;
use datafusion_ducklake_provider::datafusion::arrow::datatypes::TimeUnit;
use datafusion_ducklake_provider::datafusion::arrow::datatypes::{
    DataType, Field, Schema, SchemaRef,
};
use datafusion_ducklake_provider::datafusion::arrow::record_batch::RecordBatch;
use datafusion_ducklake_provider::datafusion::catalog::TableProvider;
#[cfg(feature = "object-store-s3")]
use datafusion_ducklake_provider::datafusion::catalog::TableProviderFactory;
use datafusion_ducklake_provider::datafusion::catalog::memory::MemTable;
#[cfg(feature = "object-store-s3")]
use datafusion_ducklake_provider::datafusion::common::{DFSchema, TableReference};
#[cfg(feature = "object-store-s3")]
use datafusion_ducklake_provider::datafusion::execution::object_store::ObjectStoreUrl;
#[cfg(feature = "object-store-s3")]
use datafusion_ducklake_provider::datafusion::logical_expr::CreateExternalTable;
use datafusion_ducklake_provider::datafusion::logical_expr::{
    ColumnarValue, Volatility, create_udf,
};
#[cfg(feature = "object-store-s3")]
use datafusion_ducklake_provider::datafusion::object_store::{
    ObjectStore, ObjectStoreExt, parse_url_opts, path::Path as ObjectStorePath,
};
use datafusion_ducklake_provider::datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_ducklake_provider::datafusion::{
    common::DataFusionError, error::Result as DataFusionResult,
};
use datafusion_ducklake_provider::{
    DuckLakeTable, MergeAdjacentOptions, RewriteDataFilesOptions, cleanup_old_files,
    cleanup_orphan_files, ducklake_sql, flush_inlined_data, flush_inlined_data_for_catalog,
    merge_adjacent_files, merge_adjacent_files_with_options, register_ducklake_catalog,
    register_ducklake_catalog_at_snapshot, register_ducklake_config_options,
    rewrite_data_files_for_catalog, rewrite_data_files_with_options,
};
use ducklake_catalog::{
    CatalogMetadata, DataFileId, MetadataKv, SchemaEntry, SchemaId, SnapshotId, SnapshotSelector,
    TableEntry, TableId, Validity, resolve_path,
};
use ducklake_storage::{
    CatalogBackend, CleanupOldFilesOptions, ExpireSnapshotsOptions, catalog_database_size_bytes,
    catalog_settings, current_snapshot_id, list_catalog_paths, list_options, list_snapshots,
    list_table_files, list_table_info, list_tags, sqlite::SqliteCatalog,
};
#[cfg(feature = "object-store-s3")]
use futures_util::StreamExt;
use rusqlite::{Connection, params};
use tempfile::TempDir;

#[tokio::test]
async fn duckdb_insert_only_sqlite_fixture_matches_datafusion() {
    let Some(fixture) = DuckDbFixture::try_new(0) else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let duckdb_rows = fixture.duckdb_query_rows("SELECT id, name FROM lake.numbers ORDER BY id");
    let datafusion_rows = datafusion_query_rows(fixture.catalog_path()).await;

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_created_sqlite_catalog_version_matches_supported_version() {
    let Some(fixture) = DuckDbFixture::try_new(0) else {
        eprintln!(
            "skipping DuckDB metadata-version oracle test: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let backend = SqliteCatalog::new(fixture.catalog_path());
    let metadata = backend
        .metadata()
        .await
        .expect("DuckDB-created SQLite DuckLake metadata should be readable");

    assert_eq!(metadata.version, duckdb_oracle_format_version());
}

#[tokio::test]
async fn upstream_add_files_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files.test",
        6,
    )
    .await;
}

#[tokio::test]
async fn upstream_view_alias_binding_catalog_provider_queries_match_datafusion() {
    assert_upstream_catalog_provider_oracle(
        "external-projects/ducklake/test/sql/view/view_alias_binding.test",
        5,
    )
    .await;
}

#[tokio::test]
async fn upstream_ducklake_view_catalog_provider_queries_match_datafusion() {
    assert_upstream_catalog_provider_oracle(
        "external-projects/ducklake/test/sql/view/ducklake_view.test",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_view_string_literal_catalog_provider_queries_match_datafusion() {
    assert_upstream_catalog_provider_oracle(
        "external-projects/ducklake/test/sql/view/view_string_literal_catalog_replace.test",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_ducklake_view_schema_catalog_provider_queries_match_datafusion() {
    assert_upstream_catalog_provider_oracle(
        "external-projects/ducklake/test/sql/view/ducklake_view_schema.test",
        5,
    )
    .await;
}

#[tokio::test]
async fn upstream_view_portable_alias_catalog_provider_queries_match_datafusion() {
    assert_upstream_catalog_provider_oracle(
        "external-projects/ducklake/test/sql/view/view_portable_alias.test",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_ducklake_rename_view_catalog_provider_queries_match_datafusion() {
    assert_upstream_catalog_provider_oracle(
        "external-projects/ducklake/test/sql/view/ducklake_rename_view.test",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_rename_view_case_catalog_provider_queries_match_datafusion() {
    assert_upstream_catalog_provider_oracle(
        "external-projects/ducklake/test/sql/view/rename_view_case.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_dangling_view_columns_catalog_provider_queries_match_datafusion() {
    assert_upstream_catalog_provider_oracle(
        "external-projects/ducklake/test/sql/view/dangling_view_columns.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_view_missing_table_similar_entry_catalog_provider_queries_match_datafusion() {
    assert_upstream_catalog_provider_oracle(
        "external-projects/ducklake/test/sql/view/view_missing_table_similar_entry.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_ducklake_view_info_columns_catalog_provider_queries_match_datafusion() {
    assert_upstream_catalog_provider_oracle(
        "external-projects/ducklake/test/sql/view/ducklake_view_info_columns.test",
        5,
    )
    .await;
}

#[tokio::test]
async fn upstream_time_travel_views_catalog_provider_queries_match_datafusion() {
    assert_upstream_catalog_provider_oracle(
        "external-projects/ducklake/test/sql/time_travel/time_travel_views.test",
        8,
    )
    .await;
}

#[tokio::test]
async fn upstream_issue_view_tosql_catalog_provider_queries_match_datafusion() {
    assert_upstream_catalog_provider_oracle(
        "external-projects/ducklake/test/sql/issues/view_tosql_performance.test",
        6,
    )
    .await;
}

#[tokio::test]
async fn upstream_add_empty_file_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_empty_file.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_add_files_missing_columns_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_missing_columns.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_add_files_rename_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_rename.test",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_add_files_extra_columns_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_extra_columns.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_add_files_missing_fields_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_missing_fields.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_add_files_type_check_float_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_type_check_float.test",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_add_files_type_check_integer_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_type_check_integer.test",
        9,
    )
    .await;
}

#[tokio::test]
async fn upstream_add_files_type_check_decimal_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_type_check_decimal.test",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_add_files_type_check_string_blob_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_type_check_string_blob.test",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_add_files_type_check_uuid_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_type_check_uuid.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_add_files_type_check_timestamp_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_type_check_timestamp.test",
        7,
    )
    .await;
}

#[tokio::test]
async fn upstream_add_files_type_check_nested_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_type_check_nested.test",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_add_files_nested_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_nested.test",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_add_files_list_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_list.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_add_removed_files_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_removed_files.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_add_old_list_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_old_list.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_add_file_with_three_level_list_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_file_with_three_level_list.test",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_add_columns_named_array_element_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_columns_named_array_element.test",
        4,
    )
    .await;
}

#[tokio::test]
async fn upstream_add_files_nested_list_struct_nulls_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_nested_list_struct_nulls.test",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_add_files_transaction_local_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_transaction_local.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_add_files_compaction_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle_with_options(
        "external-projects/ducklake/test/sql/add_files/add_files_compaction.test",
        2,
        UpstreamProviderReadOptions {
            allow_virtual_columns: true,
            rewrite_virtual_column_wildcard: true,
        },
    )
    .await;
}

#[tokio::test]
async fn upstream_add_files_hive_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_hive.test",
        4,
    )
    .await;
}

#[tokio::test]
async fn upstream_add_files_hive_partition_cast_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_hive_partition_cast.test",
        13,
    )
    .await;
}

#[tokio::test]
async fn upstream_add_files_hive_many_columns_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_hive_many_columns.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_add_files_hive_mismatch_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_hive_mismatch.test",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_add_files_overlapping_globs_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_overlapping_globs.test",
        8,
    )
    .await;
}

#[tokio::test]
async fn upstream_add_file_specific_schema_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_file_specific_schema.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_add_file_partitioned_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/add_files/add_file_partitioned.test",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_alter_add_column_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/add_column.test",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_alter_add_column_default_stats_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/add_column_default_stats.test",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_alter_add_column_nested_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/add_column_nested.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_alter_drop_column_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/drop_column.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_alter_drop_column_nested_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/drop_column_nested.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_alter_expire_snapshot_bug_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/expire_snapshot_bug.test",
        4,
    )
    .await;
}

#[tokio::test]
async fn upstream_alter_mixed_alter_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/mixed_alter.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_alter_mixed_alter2_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/mixed_alter2.test",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_alter_many_schema_versions_low_memory_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/many_schema_versions_low_memory.test_slow",
        10,
    )
    .await;
}

#[tokio::test]
async fn upstream_alter_multi_alter_same_column_transaction_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/multi_alter_same_column_transaction.test",
        4,
    )
    .await;
}

#[tokio::test]
async fn upstream_alter_set_default_duplicate_in_transaction_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/set_default_duplicate_in_transaction.test",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_alter_promote_type_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/promote_type.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_alter_rename_column_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/rename_column.test",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_alter_rename_table_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/rename_table.test",
        4,
    )
    .await;
}

#[tokio::test]
async fn upstream_alter_rename_table_case_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/rename_table_case.test",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_alter_struct_evolution_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/struct_evolution.test",
        7,
    )
    .await;
}

#[tokio::test]
async fn upstream_alter_struct_evolution_alter_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/struct_evolution_alter.test",
        10,
    )
    .await;
}

#[tokio::test]
async fn upstream_alter_struct_evolution_list_alter_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/struct_evolution_list_alter.test",
        7,
    )
    .await;
}

#[tokio::test]
async fn upstream_alter_struct_evolution_map_alter_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/struct_evolution_map_alter.test",
        4,
    )
    .await;
}

#[tokio::test]
async fn upstream_alter_struct_evolution_nested_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/struct_evolution_nested.test",
        5,
    )
    .await;
}

#[tokio::test]
async fn upstream_alter_struct_evolution_nested_alter_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/struct_evolution_nested_alter.test",
        5,
    )
    .await;
}

#[tokio::test]
async fn upstream_alter_struct_evolution_reuse_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/struct_evolution_reuse.test",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_alter_struct_in_list_evolution_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/struct_in_list_evolution.test",
        8,
    )
    .await;
}

#[tokio::test]
async fn upstream_alter_struct_in_map_evolution_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/struct_in_map_evolution.test",
        5,
    )
    .await;
}

#[tokio::test]
async fn upstream_alter_timestamptz_promotion_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/alter_timestamptz_promotion.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_alter_insert_select_alter_column_persistence_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/test_insert_select_alter_column_persistence.test",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_rename_table_dbt_workload_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/alter/rename_table_dbt_workload.test",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_appender_data_files_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/metadata/appender_data_files.test",
        7,
    )
    .await;
}

#[tokio::test]
async fn upstream_appender_partition_values_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/metadata/appender_partition_values.test",
        9,
    )
    .await;
}

#[tokio::test]
async fn upstream_count_star_optimization_basic_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/stats/count_star_optimization_basic.test",
        14,
    )
    .await;
}

#[tokio::test]
async fn upstream_count_star_optimization_inlined_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/stats/count_star_optimization_inlined.test",
        11,
    )
    .await;
}

#[tokio::test]
async fn upstream_count_star_optimization_file_operations_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/stats/count_star_optimization_file_operations.test",
        21,
    )
    .await;
}

#[tokio::test]
async fn upstream_count_star_optimization_time_travel_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/stats/count_star_optimization_time_travel.test",
        4,
    )
    .await;
}

#[tokio::test]
async fn upstream_min_max_optimization_basic_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/stats/min_max_optimization_basic.test",
        8,
    )
    .await;
}

#[tokio::test]
async fn upstream_min_max_optimization_time_travel_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/stats/min_max_optimization_time_travel.test",
        4,
    )
    .await;
}

#[tokio::test]
async fn upstream_min_max_optimization_inlined_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/stats/min_max_optimization_inlined.test",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_min_max_optimization_deletes_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/stats/min_max_optimization_deletes.test",
        5,
    )
    .await;
}

#[tokio::test]
async fn upstream_min_max_optimization_compaction_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/stats/min_max_optimization_compaction.test",
        8,
    )
    .await;
}

#[tokio::test]
async fn upstream_min_max_nested_leaf_rewrite_corruption_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/stats/min_max_nested_leaf_rewrite_corruption.test",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_filter_pushdown_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/stats/filter_pushdown.test",
        12,
    )
    .await;
}

#[tokio::test]
async fn upstream_filter_stress_read_queries_match_datafusion() {
    assert_upstream_filter_stress_provider_read_oracle(
        "external-projects/ducklake/test/sql/stats/filter_stress.test",
        26,
    )
    .await;
}

#[tokio::test]
async fn upstream_topn_file_pruning_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/stats/topn_file_pruning.test",
        4,
    )
    .await;
}

#[cfg(feature = "variant")]
#[tokio::test]
async fn upstream_variant_type_values_match_duckdb() {
    upstream_variant::assert_upstream_variant_oracle(
        "external-projects/ducklake/test/sql/types/variant.test",
        1,
    )
    .await;
}

#[cfg(feature = "variant")]
#[tokio::test]
async fn upstream_data_inlining_variant_values_match_duckdb() {
    upstream_variant::assert_upstream_variant_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_variant.test",
        1,
    )
    .await;
}

#[cfg(feature = "variant")]
#[tokio::test]
async fn upstream_appender_variant_stats_match_duckdb() {
    upstream_variant::assert_upstream_variant_oracle(
        "external-projects/ducklake/test/sql/metadata/appender_variant_stats.test",
        4,
    )
    .await;
}

#[cfg(feature = "variant")]
#[tokio::test]
async fn upstream_variant_mixed_type_stats_match_duckdb() {
    upstream_variant::assert_upstream_variant_oracle(
        "external-projects/ducklake/test/sql/stats/variant_mixed_type_stats.test",
        5,
    )
    .await;
}

#[cfg(feature = "variant")]
#[tokio::test]
async fn upstream_variant_shredded_stats_match_duckdb() {
    upstream_variant::assert_upstream_variant_oracle(
        "external-projects/ducklake/test/sql/stats/variant_shredded_stats.test",
        11,
    )
    .await;
}

#[cfg(feature = "variant")]
#[tokio::test]
async fn upstream_variant_stats_special_chars_match_duckdb() {
    upstream_variant::assert_upstream_variant_oracle(
        "external-projects/ducklake/test/sql/stats/variant_stats_special_chars.test",
        1,
    )
    .await;
}

#[cfg(feature = "variant")]
#[tokio::test]
async fn upstream_add_files_type_check_variant_matches_duckdb() {
    upstream_variant::assert_upstream_variant_oracle(
        "external-projects/ducklake/test/sql/add_files/add_files_type_check_variant.test",
        3,
    )
    .await;
}

#[cfg(feature = "variant")]
#[tokio::test]
async fn upstream_data_inlining_variant_types_values_match_duckdb() {
    upstream_variant::assert_upstream_variant_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_variant_types.test",
        1,
    )
    .await;
}

#[cfg(feature = "variant")]
#[tokio::test]
async fn upstream_data_inlining_variant_unencodable_values_match_duckdb() {
    upstream_variant::assert_upstream_variant_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_variant_unencodable.test",
        1,
    )
    .await;
}

#[cfg(feature = "variant")]
#[tokio::test]
async fn upstream_variant_inlining_version_gate_values_match_duckdb() {
    upstream_variant::assert_upstream_variant_oracle(
        "external-projects/ducklake/test/sql/data_inlining/variant_inlining_version_gate.test",
        1,
    )
    .await;
}

#[cfg(feature = "variant")]
#[tokio::test]
async fn upstream_variant_and_expression_defaults_values_match_duckdb() {
    upstream_variant::assert_upstream_variant_oracle(
        "external-projects/ducklake/test/sql/default/variant_and_expression_defaults.test",
        1,
    )
    .await;
}

#[cfg(feature = "variant")]
#[tokio::test]
async fn upstream_inlined_variant_commit_retry_values_match_duckdb() {
    upstream_variant::assert_upstream_variant_oracle(
        "external-projects/ducklake/test/sql/retry/inlined_variant_commit_retry.test",
        1,
    )
    .await;
}

#[cfg(feature = "variant")]
#[tokio::test]
async fn upstream_variant_float_and_nested_shredded_stats_match_duckdb() {
    upstream_variant::assert_upstream_variant_oracle(
        "external-projects/ducklake/test/sql/stats/variant_float_and_nested_shredded_stats.test",
        3,
    )
    .await;
}

#[cfg(feature = "variant")]
#[tokio::test]
async fn upstream_variant_stats_large_counts_match_duckdb() {
    upstream_variant::assert_upstream_variant_oracle(
        "external-projects/ducklake/test/sql/stats/variant_stats_large_counts.test",
        1,
    )
    .await;
}

#[cfg(feature = "variant")]
#[tokio::test]
async fn upstream_variant_stats_quote_rewrite_match_duckdb() {
    upstream_variant::assert_upstream_variant_oracle(
        "external-projects/ducklake/test/sql/stats/variant_stats_quote_rewrite.test",
        1,
    )
    .await;
}

#[cfg(feature = "variant")]
#[tokio::test]
async fn upstream_variant_stats_quoted_field_match_duckdb() {
    upstream_variant::assert_upstream_variant_oracle(
        "external-projects/ducklake/test/sql/stats/variant_stats_quoted_field.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_data_inlining_filter_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_filter.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_data_inlining_delete_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_delete.test",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_data_inlining_txn_delete_visibility_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_txn_delete_visibility.test",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_data_inlining_transaction_local_delete_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_transaction_local_delete.test",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_data_inlining_transaction_local_alter_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_transaction_local_alter.test",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_data_inlining_transaction_local_alter_type_rename_read_queries_match_datafusion()
{
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_transaction_local_alter_type_rename.test",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_set_inlining_limit_after_attach_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle_with_options(
        "external-projects/ducklake/test/sql/data_inlining/set_inlining_limit_after_attach.test",
        2,
        UpstreamProviderReadOptions {
            allow_virtual_columns: true,
            ..Default::default()
        },
    )
    .await;
}

#[tokio::test]
async fn upstream_basic_data_inlining_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/basic_data_inlining.test",
        5,
    )
    .await;
}

#[tokio::test]
async fn upstream_data_inlining_alter_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_alter.test",
        4,
    )
    .await;
}

#[tokio::test]
async fn upstream_data_inlining_alter_geometry_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_alter_geometry.test",
        6,
    )
    .await;
}

#[tokio::test]
async fn upstream_inlining_double_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/inlining_double.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_long_column_name_inlining_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/long_column_name_inlining.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_insert_inlining_concurrent_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/insert_inlining_concurrent.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_postgres_identifier_limit_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/postgres_identifier_limit.test",
        5,
    )
    .await;
}

#[tokio::test]
async fn upstream_data_inlining_flush_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_flush.test",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_data_inlining_flush_schema_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_flush_schema.test",
        4,
    )
    .await;
}

#[tokio::test]
async fn upstream_data_inlining_option_transaction_local_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_option_transaction_local.test",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_data_inlining_option_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_option.test",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_data_inlining_per_schema_alter_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_per_schema_alter.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_data_inlining_partitions_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_partitions.test",
        6,
    )
    .await;
}

#[tokio::test]
async fn upstream_data_inlining_flush_sequential_updates_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_flush_sequential_updates.test",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_data_inlining_interleaved_update_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_interleaved_update.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_data_inlining_issue504_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_issue504.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_issue_1027_hive_path_scan_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/issues/issue_1027_hive_path_scan.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_issue_1074_versioned_delete_reads_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/issues/issue_1074.test",
        4,
    )
    .await;
}

#[tokio::test]
async fn upstream_issue_1135_default_filter_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/issues/issue_1135.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_issue_865_mixed_delete_update_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/issues/issue_865_update_wrong_result.test",
        5,
    )
    .await;
}

#[tokio::test]
async fn upstream_late_materialization_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/issues/late_materialization.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_inlined_data_multi_table_fresh_connection_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/inlined_data_multi_table_fresh_connection.test",
        4,
    )
    .await;
}

#[tokio::test]
async fn upstream_inlined_data_flush_cleanup_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/inlined_data_flush_cleanup.test",
        5,
    )
    .await;
}

#[tokio::test]
async fn upstream_superseded_inlined_table_flush_drop_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/superseded_inlined_table_flush_drop.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_inlining_enabled_after_create_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/inlining_enabled_after_create.test",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_inlining_reserved_column_names_read_queries_match_datafusion() {
    if duckdb_oracle_format_version() == "1.0" {
        eprintln!("skipping: the upstream file needs a DuckLake 1.1 catalog");
        return;
    }
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/inlining_reserved_column_names.test",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_partition_inlining_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/partition_inlining.test",
        8,
    )
    .await;
}

#[tokio::test]
async fn upstream_data_inlining_update_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_update.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_data_inlining_update_inline_verification_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_update_inline_verification.test",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_data_inlining_types_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/data_inlining/data_inlining_types.test",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_default_values_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/default/default_values.test",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_add_column_with_default_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/default/add_column_with_default.test",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_default_expressions_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/default/default_expressions.test",
        4,
    )
    .await;
}

#[tokio::test]
async fn upstream_struct_field_default_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/default/struct_field_default.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_catalog_schema_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/catalog/schema.test",
        5,
    )
    .await;
}

#[tokio::test]
async fn upstream_drop_table_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/catalog/drop_table.test",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_ducklake_basic_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/ducklake_basic.test",
        7,
    )
    .await;
}

#[tokio::test]
async fn upstream_metadata_cache_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/general/metadata_cache.test",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_ducklake_metadata_logging_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/general/ducklake_metadata_logging.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_null_byte_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/types/null_byte.test",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_floats_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/types/floats.test",
        24,
    )
    .await;
}

#[tokio::test]
async fn upstream_json_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle("external-projects/ducklake/test/sql/types/json.test", 3)
        .await;
}

#[tokio::test]
async fn upstream_basic_partitioning_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/partitioning/basic_partitioning.test",
        7,
    )
    .await;
}

#[tokio::test]
async fn upstream_bucket_pruning_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/partitioning/bucket_pruning.test",
        6,
    )
    .await;
}

#[tokio::test]
async fn upstream_bucket_partitioning_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/partitioning/bucket_partitioning.test",
        34,
    )
    .await;
}

#[tokio::test]
async fn upstream_disable_hive_partitioning_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/partitioning/disable_hive_partitioning.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_partition_insert_bug_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/partitioning/partition_insert_bug.test",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_merge_adjacent_null_partition_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/partitioning/merge_adjacent_null_partition.test",
        4,
    )
    .await;
}

#[tokio::test]
async fn upstream_table_deletions_compacted_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/table_changes/ducklake_table_deletions_compacted.test",
        8,
    )
    .await;
}

#[tokio::test]
async fn upstream_table_deletions_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/table_changes/ducklake_table_deletions.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_table_deletions_inlined_flush_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/table_changes/ducklake_table_deletions_inlined_flush.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_table_deletions_partial_files_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/table_changes/ducklake_table_deletions_partial_files.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_table_deletions_large_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/table_changes/ducklake_table_deletions_large.test",
        9,
    )
    .await;
}

#[tokio::test]
async fn upstream_partition_key_name_conflict_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/partitioning/partition_key_name_conflict.test",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_partition_null_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/partitioning/partition_null.test",
        7,
    )
    .await;
}

#[tokio::test]
async fn upstream_update_partition_function_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/partitioning/update_partition_function.test",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_drop_partition_column_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/partitioning/drop_partition_column.test",
        2,
    )
    .await;
}

#[tokio::test]
async fn upstream_year_month_day_partitioning_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/partitioning/year_month_day.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_partitioning_alter_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/partitioning/partitioning_alter.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_basic_time_travel_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/time_travel/basic_time_travel.test",
        7,
    )
    .await;
}

#[tokio::test]
async fn upstream_attach_at_snapshot_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/general/attach_at_snapshot.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_ducklake_read_only_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/general/ducklake_read_only.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_struct_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/types/struct.test",
        5,
    )
    .await;
}

#[tokio::test]
async fn upstream_list_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle("external-projects/ducklake/test/sql/types/list.test", 5)
        .await;
}

#[tokio::test]
async fn upstream_map_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle("external-projects/ducklake/test/sql/types/map.test", 5)
        .await;
}

#[tokio::test]
async fn upstream_timestamp_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/types/timestamp.test",
        3,
    )
    .await;
}

#[tokio::test]
async fn upstream_all_types_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle(
        "external-projects/ducklake/test/sql/types/all_types.test",
        1,
    )
    .await;
}

#[tokio::test]
async fn upstream_virtual_column_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle_with_options(
        "external-projects/ducklake/test/sql/virtualcolumns/ducklake_virtual_columns.test",
        3,
        UpstreamProviderReadOptions {
            allow_virtual_columns: true,
            ..Default::default()
        },
    )
    .await;
}

#[tokio::test]
async fn upstream_snapshot_id_virtual_column_committed_read_queries_match_datafusion() {
    assert_upstream_provider_read_oracle_with_options(
        "external-projects/ducklake/test/sql/virtualcolumns/ducklake_snapshot_id.test",
        2,
        UpstreamProviderReadOptions {
            allow_virtual_columns: true,
            rewrite_virtual_column_wildcard: true,
        },
    )
    .await;
}

async fn assert_upstream_provider_read_oracle(relative_path: &str, expected_cases: usize) {
    assert_upstream_provider_read_oracle_with_options(
        relative_path,
        expected_cases,
        UpstreamProviderReadOptions::default(),
    )
    .await;
}

async fn assert_upstream_provider_read_oracle_with_options(
    relative_path: &str,
    expected_cases: usize,
    options: UpstreamProviderReadOptions,
) {
    let path = workspace_path(relative_path);
    let source = match fs::read_to_string(&path) {
        Ok(source) => normalize_upstream_sqllogictest_syntax(&source),
        Err(err) => {
            eprintln!(
                "skipping upstream DuckLake sqllogictest oracle: {} is unavailable ({err})",
                path.display()
            );
            return;
        }
    };
    if !duckdb_ducklake_extension_available() {
        eprintln!(
            "skipping upstream DuckLake sqllogictest oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    }

    let blocks = parse_sqllogic_blocks(&source);
    let cases = upstream_provider_read_cases(&blocks, options);
    if cases.len() != expected_cases {
        let admitted = cases
            .iter()
            .map(|case| format!("line {}: {}", case.line, case.datafusion_sql))
            .collect::<Vec<_>>()
            .join("\n");
        panic!(
            "upstream {relative_path} provider-read case count changed: expected {expected_cases}, found {}\nadmitted cases:\n{admitted}",
            cases.len()
        );
    }

    for case in cases {
        let prefix = replay_prefix_before(&blocks, case.block_index);
        let fixture = UpstreamSqllogicFixture::try_new(&prefix).unwrap_or_else(|err| {
            panic!(
                "failed to replay upstream sqllogictest setup before line {}: {err}",
                case.line
            )
        });
        let mut datafusion_rows = fixture
            .datafusion_query_rows(&case.datafusion_sql, &case.table_registrations)
            .await;
        if let Some(limit) = case.order_by_all_limit {
            datafusion_rows.sort();
            datafusion_rows.truncate(limit);
        }
        let mut expected_rows = if case.expected_via_duckdb {
            duckdb_sqllogic_rows_after_replay(&prefix, &case.source_sql).unwrap_or_else(|err| {
                panic!(
                    "failed to get DuckDB expected rows for upstream provider-read query at line {}: {err}",
                    case.line
                )
            })
        } else {
            case.expected_rows
        };
        if case.rowsort {
            datafusion_rows.sort();
            expected_rows.sort();
        }

        assert_eq!(
            datafusion_rows, expected_rows,
            "upstream provider-read query at line {}:\n{}",
            case.line, case.source_sql
        );
    }
}

async fn assert_upstream_filter_stress_provider_read_oracle(
    relative_path: &str,
    expected_cases: usize,
) {
    let path = workspace_path(relative_path);
    let source = match fs::read_to_string(&path) {
        Ok(source) => normalize_upstream_sqllogictest_syntax(&source),
        Err(err) => {
            eprintln!(
                "skipping upstream DuckLake filter-stress oracle: {} is unavailable ({err})",
                path.display()
            );
            return;
        }
    };
    if !duckdb_ducklake_extension_available() {
        eprintln!(
            "skipping upstream DuckLake filter-stress oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    }

    let blocks = parse_sqllogic_blocks(&source);
    let cases = upstream_provider_read_cases(&blocks, UpstreamProviderReadOptions::default())
        .into_iter()
        .filter(|case| case.source_sql.to_ascii_lowercase().contains("ducklake."))
        .collect::<Vec<_>>();
    if cases.len() != expected_cases {
        let admitted = cases
            .iter()
            .map(|case| format!("line {}: {}", case.line, case.datafusion_sql))
            .collect::<Vec<_>>()
            .join("\n");
        panic!(
            "upstream {relative_path} filter-stress provider-read case count changed: expected {expected_cases}, found {}\nadmitted cases:\n{admitted}",
            cases.len()
        );
    }
    let first_case = cases
        .first()
        .unwrap_or_else(|| panic!("upstream {relative_path} has no provider-read cases"));
    let prefix = replay_prefix_before(&blocks, first_case.block_index);
    let fixture = UpstreamSqllogicFixture::try_new(&prefix).unwrap_or_else(|err| {
        panic!(
            "failed to replay upstream filter-stress setup before line {}: {err}",
            first_case.line
        )
    });

    for case in cases {
        if let Some((left_sql, right_sql)) = count_except_all_inputs(&case.datafusion_sql) {
            let mut left_rows = fixture
                .datafusion_query_rows_with_filter_stress_reference(
                    &left_sql,
                    &case.table_registrations,
                )
                .await;
            let mut right_rows = fixture
                .datafusion_query_rows_with_filter_stress_reference(
                    &right_sql,
                    &case.table_registrations,
                )
                .await;
            left_rows.sort();
            right_rows.sort();
            assert_eq!(
                left_rows, right_rows,
                "upstream filter-stress EXCEPT ALL inputs differ at line {}:\n{}",
                case.line, case.source_sql
            );
            continue;
        }
        let mut datafusion_rows = fixture
            .datafusion_query_rows_with_filter_stress_reference(
                &case.datafusion_sql,
                &case.table_registrations,
            )
            .await;
        if let Some(limit) = case.order_by_all_limit {
            datafusion_rows.sort();
            datafusion_rows.truncate(limit);
        }
        let mut expected_rows = if case.expected_via_duckdb {
            duckdb_sqllogic_rows_after_replay(&prefix, &case.source_sql).unwrap_or_else(|err| {
                panic!(
                    "failed to get DuckDB expected rows for upstream filter-stress query at line {}: {err}",
                    case.line
                )
            })
        } else {
            case.expected_rows
        };
        if case.rowsort {
            datafusion_rows.sort();
            expected_rows.sort();
        }

        assert_eq!(
            datafusion_rows, expected_rows,
            "upstream filter-stress query at line {}:\n{}",
            case.line, case.source_sql
        );
    }
}

fn count_except_all_inputs(sql: &str) -> Option<(String, String)> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let lower = trimmed.to_ascii_lowercase();
    let prefix = "select count(*) from";
    if !lower.starts_with(prefix) {
        return None;
    }
    let body = strip_single_wrapping_parens(trimmed[prefix.len()..].trim())?;
    let split = top_level_except_all(body)?;
    let left = strip_single_wrapping_parens(body[..split].trim())?;
    let right = strip_single_wrapping_parens(body[split + "except all".len()..].trim())?;
    Some((left.trim().to_string(), right.trim().to_string()))
}

fn strip_single_wrapping_parens(sql: &str) -> Option<&str> {
    let trimmed = sql.trim();
    if !trimmed.starts_with('(') || !trimmed.ends_with(')') {
        return None;
    }
    Some(trimmed[1..trimmed.len() - 1].trim())
}

fn top_level_except_all(sql: &str) -> Option<usize> {
    let lower = sql.to_ascii_lowercase();
    let bytes = sql.as_bytes();
    let lower_bytes = lower.as_bytes();
    let mut cursor = 0usize;
    let mut paren_depth = 0usize;
    let mut in_single_quote = false;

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
            b'(' if !in_single_quote => paren_depth += 1,
            b')' if !in_single_quote => paren_depth = paren_depth.saturating_sub(1),
            _ => {}
        }

        if !in_single_quote
            && paren_depth == 0
            && lower_bytes[cursor..].starts_with(b"except all")
            && (cursor == 0 || !is_ascii_identifier_part(bytes[cursor - 1]))
            && bytes
                .get(cursor + "except all".len())
                .is_none_or(|byte| !is_ascii_identifier_part(*byte))
        {
            return Some(cursor);
        }

        cursor += 1;
    }

    None
}

async fn assert_upstream_catalog_provider_oracle(relative_path: &str, expected_cases: usize) {
    let path = workspace_path(relative_path);
    let source = match fs::read_to_string(&path) {
        Ok(source) => normalize_upstream_sqllogictest_syntax(&source),
        Err(err) => {
            eprintln!(
                "skipping upstream DuckLake catalog-provider oracle: {} is unavailable ({err})",
                path.display()
            );
            return;
        }
    };
    if !duckdb_ducklake_extension_available() {
        eprintln!(
            "skipping upstream DuckLake catalog-provider oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    }

    let blocks = parse_sqllogic_blocks(&source);
    let cases = upstream_catalog_provider_cases(&blocks);
    if cases.len() != expected_cases {
        let admitted = cases
            .iter()
            .map(|case| format!("line {}: {}", case.line, case.datafusion_sql))
            .collect::<Vec<_>>()
            .join("\n");
        panic!(
            "upstream {relative_path} catalog-provider case count changed: expected {expected_cases}, found {}\nadmitted cases:\n{admitted}",
            cases.len()
        );
    }

    for case in cases {
        let prefix = replay_prefix_before(&blocks, case.block_index);
        let fixture = UpstreamSqllogicFixture::try_new(&prefix).unwrap_or_else(|err| {
            panic!(
                "failed to replay upstream sqllogictest setup before line {}: {err}",
                case.line
            )
        });
        let mut datafusion_rows = fixture
            .datafusion_catalog_provider_query_rows(&case.datafusion_sql, &case.catalog_aliases)
            .await;
        let mut expected_rows = if case.expected_via_duckdb {
            duckdb_sqllogic_rows_after_replay(&prefix, &case.source_sql).unwrap_or_else(|err| {
                panic!(
                    "failed to get DuckDB expected rows for upstream catalog-provider query at line {}: {err}",
                    case.line
                )
            })
        } else {
            case.expected_rows
        };
        if case.rowsort {
            datafusion_rows.sort();
            expected_rows.sort();
        }

        assert_eq!(
            datafusion_rows, expected_rows,
            "upstream catalog-provider query at line {}:\n{}",
            case.line, case.source_sql
        );
    }
}

#[cfg(feature = "object-store-s3")]
#[tokio::test]
async fn duckdb_s3_sqlite_fixture_matches_datafusion() {
    let Some(minio) = DuckDbMinioTestConfig::from_env() else {
        eprintln!("skipping DuckDB/S3 oracle test: DUCKLAKE_S3_TEST_ENDPOINT is not set");
        return;
    };
    let Some(fixture) = DuckDbS3Fixture::try_new(&minio) else {
        eprintln!(
            "skipping DuckDB/S3 oracle test: duckdb CLI, httpfs/ducklake extensions, or MinIO are unavailable"
        );
        return;
    };

    let duckdb_rows =
        fixture.duckdb_query_rows(&minio, "SELECT id, name FROM lake.s3_numbers ORDER BY id");
    let datafusion_rows = datafusion_query_s3_rows(&fixture, &minio).await;
    fixture.cleanup(&minio).await;

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[cfg(feature = "object-store-s3")]
#[tokio::test]
async fn upstream_ducklake_settings_minio_storage_helper_matches_duckdb() {
    let Some(minio) = DuckDbMinioTestConfig::from_env() else {
        eprintln!("skipping DuckDB/S3 settings oracle test: DUCKLAKE_S3_TEST_ENDPOINT is not set");
        return;
    };
    let Some(fixture) = DuckDbS3Fixture::try_new(&minio) else {
        eprintln!(
            "skipping DuckDB/S3 settings oracle test: duckdb CLI, httpfs/ducklake extensions, or MinIO are unavailable"
        );
        return;
    };

    let duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        &minio,
        "SELECT data_path LIKE 's3://%' FROM ducklake_settings('lake')",
    );
    let datafusion_rows = storage_catalog_data_path_is_s3_rows(&fixture.catalog_path).await;
    fixture.cleanup(&minio).await;

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[cfg(feature = "object-store-s3")]
#[tokio::test]
async fn duckdb_s3_delete_sqlite_fixture_matches_datafusion() {
    let Some(minio) = DuckDbMinioTestConfig::from_env() else {
        eprintln!("skipping DuckDB/S3 delete oracle test: DUCKLAKE_S3_TEST_ENDPOINT is not set");
        return;
    };
    let Some(fixture) = DuckDbS3Fixture::try_new_with_delete(&minio) else {
        eprintln!(
            "skipping DuckDB/S3 delete oracle test: duckdb CLI, httpfs/ducklake extensions, or MinIO are unavailable"
        );
        return;
    };

    let duckdb_rows =
        fixture.duckdb_query_rows(&minio, "SELECT id, name FROM lake.s3_numbers ORDER BY id");
    let datafusion_rows = datafusion_query_s3_rows(&fixture, &minio).await;
    fixture.cleanup(&minio).await;

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[cfg(feature = "object-store-s3")]
#[tokio::test]
async fn duckdb_s3_schema_evolution_sqlite_fixture_matches_datafusion() {
    let Some(minio) = DuckDbMinioTestConfig::from_env() else {
        eprintln!(
            "skipping DuckDB/S3 schema-evolution oracle test: DUCKLAKE_S3_TEST_ENDPOINT is not set"
        );
        return;
    };
    let Some(fixture) = DuckDbS3Fixture::try_new_with_schema_evolution(&minio) else {
        eprintln!(
            "skipping DuckDB/S3 schema-evolution oracle test: duckdb CLI, httpfs/ducklake extensions, or MinIO are unavailable"
        );
        return;
    };

    let duckdb_rows = fixture.duckdb_query_rows(
        &minio,
        "SELECT ident, note FROM lake.s3_evolved ORDER BY ident",
    );
    let datafusion_rows = datafusion_query_s3_evolved_rows(&fixture, &minio).await;
    fixture.cleanup(&minio).await;

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_timestamp_time_travel_sqlite_fixture_matches_datafusion() {
    let Some(fixture) = DuckDbFixture::try_new_with_time_travel() else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let snapshots = fixture.travel_insert_snapshots().await;
    assert!(
        snapshots.len() >= 2,
        "time-travel fixture should have at least two insert snapshots"
    );

    for (snapshot_id, snapshot_time, snapshot_time_sql) in snapshots {
        let duckdb_rows = fixture.duckdb_query_rows(&format!(
            "SELECT id, name FROM lake.travel AT (TIMESTAMP => TIMESTAMPTZ '{}') ORDER BY id",
            escape_sql_literal(&snapshot_time_sql)
        ));
        let datafusion_rows = datafusion_query_travel_rows(
            fixture.catalog_path(),
            Some(SnapshotSelector::AsOf(snapshot_time)),
        )
        .await;

        assert_eq!(
            datafusion_rows, duckdb_rows,
            "timestamp time travel mismatch at snapshot {} ({})",
            snapshot_id.0, snapshot_time_sql
        );
    }
}

#[tokio::test]
async fn upstream_issue_sqlite_snapshot_time_matches_datafusion() {
    if !duckdb_ducklake_extension_available() {
        eprintln!(
            "skipping upstream DuckLake issue oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    }

    let tmp = TempDir::new().unwrap();
    let catalog_path = tmp.path().join("issue_sqlite_snapshot_time.db");
    let data_path = tmp.path().join("issue_sqlite_snapshot_time_files");
    fs::create_dir(&data_path).unwrap();

    let sql = format!(
        "INSTALL ducklake; \
         LOAD ducklake; \
         SET timezone = 'UTC'; \
         ATTACH 'ducklake:sqlite:{}' AS mylake (DATA_PATH '{}'); \
         CREATE TABLE mylake.test_dataset (col1 BIGINT, col2 VARCHAR); \
         INSERT INTO mylake.test_dataset VALUES (1, 'a'), (2, 'b'); \
         DETACH mylake; \
         ATTACH 'ducklake:sqlite:{}' AS mylake; \
         INSERT INTO mylake.test_dataset VALUES (3, 'c'), (4, 'd'); \
         DETACH mylake;",
        escape_sql_path(&catalog_path),
        escape_sql_path(&data_path),
        escape_sql_path(&catalog_path),
    );
    run_duckdb_script(&sql).unwrap();

    let (snapshot_id, snapshot_time_sql) =
        first_duckdb_insert_snapshot_for_table(&catalog_path, "test_dataset")
            .expect("DuckDB fixture should have an insert snapshot for test_dataset");
    let snapshots = SqliteCatalog::new(&catalog_path).snapshots().await.unwrap();
    let snapshot_time = snapshots
        .iter()
        .find(|snapshot| snapshot.snapshot_id == SnapshotId(snapshot_id))
        .unwrap_or_else(|| panic!("catalog did not return snapshot {snapshot_id}"))
        .snapshot_time;

    let output_path = tmp.path().join("issue_sqlite_snapshot_time.tsv");
    let output_path_sql = escape_sql_path(&output_path);
    let duckdb_sql = format!(
        "INSTALL ducklake; \
         LOAD ducklake; \
         SET timezone = 'UTC'; \
         ATTACH 'ducklake:sqlite:{}' AS mylake (SNAPSHOT_TIME TIMESTAMPTZ '{}'); \
         {}",
        escape_sql_path(&catalog_path),
        escape_sql_literal(&snapshot_time_sql),
        duckdb_copy_to_tsv_sql(
            "SELECT col1, col2 FROM mylake.test_dataset ORDER BY col1",
            &output_path_sql
        ),
    );
    run_duckdb_script(&duckdb_sql).unwrap();
    let duckdb_rows = parse_duckdb_tsv_rows(
        &fs::read_to_string(&output_path).expect("DuckDB snapshot-time oracle output is readable"),
    );
    let datafusion_rows = datafusion_query_test_dataset_rows(
        &catalog_path,
        Some(SnapshotSelector::AsOf(snapshot_time)),
    )
    .await;

    assert_eq!(datafusion_rows, duckdb_rows);
    assert_eq!(datafusion_rows, vec![vec!["1", "a"], vec!["2", "b"]]);

    let too_early = DuckLakeTable::try_new(
        Arc::new(SqliteCatalog::new(&catalog_path)),
        "main",
        "test_dataset",
        Some(SnapshotSelector::AsOf(0)),
    )
    .await;
    assert!(too_early.is_err());
}

#[tokio::test]
async fn duckdb_reads_datafusion_sqlite_append() {
    let Some(fixture) = DuckDbFixture::try_new(0) else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let datafusion_rows = datafusion_append_numbers(fixture.catalog_path()).await;
    let duckdb_rows = fixture.duckdb_query_rows("SELECT id, name FROM lake.numbers ORDER BY id");

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn upstream_insert_column_list_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_insert_column_list() else {
        eprintln!(
            "skipping upstream DuckLake insert-column-list write oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_insert_column_list_rows(fixture.catalog_path()).await;
    let duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT i, j FROM lake.test ORDER BY i NULLS LAST, j NULLS LAST",
    );

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_insert_into_self_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_insert_into_self() else {
        eprintln!(
            "skipping upstream DuckLake insert-into-self write oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_insert_into_self_rows(fixture.catalog_path()).await;
    let duckdb_rows = fixture
        .duckdb_query_sqllogic_rows("SELECT SUM(i), SUM(STRLEN(j)), COUNT(*) FROM lake.test");

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_insert_file_size_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_insert_file_size() else {
        eprintln!(
            "skipping upstream DuckLake insert-file-size write oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_insert_file_size_rows(&fixture).await;
    let mut duckdb_rows =
        fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*), SUM(id) FROM lake.test");
    let glob_path = fixture.data_path().join("main/test/*.parquet");
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(&format!(
        "SELECT COUNT(*) > 1 FROM glob('{}')",
        escape_sql_path(&glob_path)
    )));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_insert_session_target_file_size_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_insert_session_target_file_size() else {
        eprintln!(
            "skipping upstream DuckLake insert-session-target-file-size write oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_insert_session_target_file_size_rows(&fixture).await;
    let mut duckdb_rows =
        fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*), SUM(id) FROM lake.test");
    duckdb_rows
        .extend(fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*), SUM(id) FROM lake.test2"));
    for (table_name, comparison) in [("test", ">"), ("test2", "=")] {
        let glob_path = fixture
            .data_path()
            .join(format!("main/{table_name}/*.parquet"));
        duckdb_rows.push(
            fixture.duckdb_query_sqllogic_rows(&format!(
                "SELECT COUNT(*) {comparison} 1 FROM glob('{}')",
                escape_sql_path(&glob_path)
            ))[0]
                .clone(),
        );
    }

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_insert_wide_table_low_memory_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_insert_wide_table_low_memory() else {
        eprintln!(
            "skipping upstream DuckLake wide-table low-memory insert oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows =
        datafusion_insert_wide_table_low_memory_rows(fixture.catalog_path()).await;
    let mut duckdb_rows =
        fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.wide_table");
    duckdb_rows
        .extend(fixture.duckdb_query_sqllogic_rows("SELECT SUM(col_0) FROM lake.wide_table"));
    duckdb_rows
        .extend(fixture.duckdb_query_sqllogic_rows("SELECT SUM(col_1) FROM lake.wide_table"));
    duckdb_rows.extend(
        fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.wide_table WHERE col_0 = 50"),
    );
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_data_file WHERE end_snapshot IS NULL",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_file_column_stats",
    ));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_add_file_footer_size_duckdb_import_datafusion_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_add_file_footer_size() else {
        eprintln!(
            "skipping upstream DuckLake add-file-footer-size oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_add_file_footer_size_rows(&fixture).await;
    let mut duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT data_file_footer_size > 0 FROM ducklake_list_files('lake', 'test')",
    );
    duckdb_rows.extend(
        fixture.duckdb_query_sqllogic_rows("SELECT col1, col2 FROM lake.test ORDER BY col1"),
    );

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_list_files_storage_helper_matches_duckdb() {
    let Some(fixture) = DuckDbFixture::try_new_for_list_files_metadata() else {
        eprintln!(
            "skipping upstream DuckLake list-files oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let mut duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT \
             COUNT(*), \
             SUM(CAST(data_file_size_bytes > 0 AS BIGINT)), \
             SUM(CAST(data_file_footer_size > 0 AS BIGINT)), \
             COUNT(delete_file), \
             SUM(CAST(delete_file_size_bytes > 0 AS BIGINT)), \
             SUM(CAST(delete_file_footer_size > 0 AS BIGINT)) \
         FROM ducklake_list_files('lake', 'test')",
    );
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM ducklake_list_files('lake', 'test', snapshot_version => 2)",
    ));

    let datafusion_rows = storage_list_files_summary_rows(fixture.catalog_path()).await;

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_table_info_storage_helper_matches_duckdb() {
    let Some(fixture) = DuckDbFixture::try_new_for_table_info_metadata() else {
        eprintln!(
            "skipping upstream DuckLake table-info oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT \
             table_name, \
             schema_id, \
             table_id, \
             file_count, \
             file_size_bytes > 0, \
             delete_file_count, \
             delete_file_size_bytes > 0 \
         FROM ducklake_table_info('lake')",
    );
    let datafusion_rows = storage_table_info_summary_rows(fixture.catalog_path()).await;

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_duckdb_tables_metadata_matches_storage_helper() {
    let Some(fixture) = DuckDbFixture::try_new_for_duckdb_tables_metadata() else {
        eprintln!(
            "skipping upstream DuckLake duckdb_tables oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT table_name, estimated_size, column_count \
         FROM duckdb_tables() \
         WHERE database_name = 'lake' \
         ORDER BY table_name",
    );
    let datafusion_rows = storage_duckdb_tables_rows(fixture.catalog_path()).await;

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_table_cardinality_metadata_matches_storage_helper() {
    let Some(fixture) = DuckDbFixture::try_new_for_table_cardinality_metadata() else {
        eprintln!(
            "skipping upstream DuckLake table-cardinality oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT table_name, estimated_size \
         FROM duckdb_tables() \
         WHERE database_name = 'lake' \
           AND table_name IN ('ctas_table', 'empty_table') \
         ORDER BY table_name",
    );
    let datafusion_rows = storage_table_cardinality_rows(fixture.catalog_path()).await;

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_stats_cardinality_explain_uses_ducklake_record_count() {
    let Some(fixture) = DuckDbFixture::try_new_for_stats_cardinality() else {
        eprintln!(
            "skipping upstream DuckLake cardinality explain oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let explain = datafusion_cardinality_explain_rows(fixture.catalog_path()).await;
    assert!(
        explain.contains("Rows=Exact(1000)") || explain.contains("Rows=Inexact(1000)"),
        "DataFusion EXPLAIN did not include DuckLake 1,000-row cardinality estimate:\n{explain}"
    );
}

#[tokio::test]
async fn upstream_hidden_metadata_catalog_visible_table_metadata_matches_storage_helper() {
    let Some(fixture) = DuckDbFixture::try_new_for_hidden_metadata_catalog_metadata() else {
        eprintln!(
            "skipping upstream DuckLake hidden-metadata-catalog oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT table_name, estimated_size, column_count \
         FROM duckdb_tables() \
         WHERE database_name = 'lake' \
         ORDER BY table_name",
    );
    let datafusion_rows = storage_duckdb_tables_rows(fixture.catalog_path()).await;

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_ui_catalog_query_metadata_matches_storage_helper() {
    let Some(fixture) = DuckDbFixture::try_new_for_ui_catalog_query_metadata() else {
        eprintln!(
            "skipping upstream DuckLake UI catalog metadata oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*)::INTEGER \
         FROM ( \
             SELECT \
                 schemata.schema_name AS schema_name, \
                 tables.table_name AS table_name, \
                 tables.table_type AS table_type, \
                 tables.table_comment AS table_comment, \
                 table_metadata.estimated_size AS table_estimated_size, \
                 columns.ordinal_position AS column_position, \
                 columns.column_name AS column_name, \
                 columns.data_type AS column_data_type, \
                 columns.column_comment AS column_comment \
             FROM system.information_schema.schemata AS schemata \
             LEFT JOIN system.information_schema.tables AS tables \
               ON tables.table_catalog = schemata.catalog_name \
              AND tables.table_schema = schemata.schema_name \
             LEFT JOIN duckdb_tables() AS table_metadata \
               ON table_metadata.table_name = tables.table_name \
              AND table_metadata.schema_name = tables.table_schema \
              AND table_metadata.database_name = tables.table_catalog \
             LEFT JOIN system.information_schema.columns AS columns \
               ON columns.table_catalog = tables.table_catalog \
              AND columns.table_schema = tables.table_schema \
              AND columns.table_name = tables.table_name \
             WHERE schemata.catalog_name = 'lake' \
               AND schemata.schema_name NOT IN ('information_schema', 'pg_catalog') \
             ORDER BY schemata.schema_name, tables.table_name, columns.ordinal_position \
         ) q",
    );
    let datafusion_rows = storage_ui_catalog_query_count_rows(fixture.catalog_path()).await;

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_data_path_tag_catalog_settings_match_duckdb() {
    let Some(fixture) = DuckDbFixture::try_new_for_data_path_tag_metadata() else {
        eprintln!(
            "skipping upstream DuckLake data-path tag oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let query = "SELECT tags['data_path'] FROM duckdb_databases() WHERE database_name = 'lake'";
    let mut duckdb_rows = fixture.duckdb_query_sqllogic_rows(query);
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows_without_data_path(query));
    let datafusion_rows = storage_data_path_tag_rows(fixture.catalog_path()).await;

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_database_size_metadata_matches_storage_helper() {
    let Some(fixture) = DuckDbFixture::try_new_for_database_size_metadata() else {
        eprintln!(
            "skipping upstream DuckLake database-size oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT database_size <> '0 bytes' \
         FROM PRAGMA_database_size() \
         WHERE database_name = 'lake'",
    );
    let datafusion_rows = storage_database_size_rows(fixture.catalog_path()).await;

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_paths_metadata_matches_storage_helper() {
    let Some(fixture) = DuckDbFixture::try_new_for_paths_metadata() else {
        eprintln!(
            "skipping upstream DuckLake paths oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT 'schema', schema_name, NULL, NULL, path, path_is_relative \
         FROM __ducklake_metadata_lake.ducklake_schema \
         WHERE end_snapshot IS NULL \
         UNION ALL \
         SELECT 'table', schema.schema_name, tbl.table_name, NULL, tbl.path, tbl.path_is_relative \
         FROM __ducklake_metadata_lake.ducklake_table tbl \
         JOIN __ducklake_metadata_lake.ducklake_schema schema ON tbl.schema_id = schema.schema_id \
         WHERE tbl.end_snapshot IS NULL AND schema.end_snapshot IS NULL \
         UNION ALL \
         SELECT 'data_file', schema.schema_name, tbl.table_name, data.data_file_id, data.path, data.path_is_relative \
         FROM __ducklake_metadata_lake.ducklake_data_file data \
         JOIN __ducklake_metadata_lake.ducklake_table tbl ON data.table_id = tbl.table_id \
         JOIN __ducklake_metadata_lake.ducklake_schema schema ON tbl.schema_id = schema.schema_id \
         WHERE data.end_snapshot IS NULL AND tbl.end_snapshot IS NULL AND schema.end_snapshot IS NULL \
         ORDER BY 1, 2, 3, 4, 5",
    );
    let datafusion_rows = storage_catalog_path_rows(fixture.catalog_path()).await;

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_snapshots_storage_helper_matches_duckdb() {
    let Some(fixture) = DuckDbFixture::try_new_for_snapshot_metadata() else {
        eprintln!(
            "skipping upstream DuckLake snapshots oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let mut duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT \
             COUNT(*), \
             MIN(snapshot_id), \
             MAX(snapshot_id), \
             MAX(schema_version), \
             COUNT(author), \
             COUNT(commit_message), \
             COUNT(commit_extra_info) \
         FROM ducklake_snapshots('lake')",
    );
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT snapshot_id, schema_version \
         FROM ducklake_snapshots('lake') \
         WHERE snapshot_id <= 2 \
         ORDER BY snapshot_id",
    ));
    let datafusion_rows = storage_snapshots_summary_rows(fixture.catalog_path()).await;

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_current_snapshot_storage_helper_matches_duckdb() {
    let Some(fixture) = DuckDbFixture::try_new_for_snapshot_metadata() else {
        eprintln!(
            "skipping upstream DuckLake current-snapshot oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let duckdb_rows =
        fixture.duckdb_query_sqllogic_rows("SELECT id FROM ducklake_current_snapshot('lake')");
    let datafusion_rows = storage_current_snapshot_rows(fixture.catalog_path()).await;

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_rowid_committed_virtual_rows_match_duckdb() {
    let Some(fixture) = DuckDbFixture::try_new_for_committed_rowid_tracking() else {
        eprintln!(
            "skipping upstream DuckLake rowid oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let mut duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT rowid, i FROM lake.test AT (VERSION => 3) ORDER BY rowid",
    );
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT rowid, i FROM lake.test AT (VERSION => 4) ORDER BY rowid",
    ));
    duckdb_rows.extend(
        fixture.duckdb_query_sqllogic_rows("SELECT rowid, i FROM lake.test ORDER BY rowid"),
    );
    duckdb_rows.extend(
        fixture.duckdb_query_sqllogic_rows("SELECT rowid, i FROM lake.test WHERE rowid = 5"),
    );
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT rowid, i FROM lake.test WHERE rowid >= 4 AND rowid < 10 ORDER BY rowid",
    ));

    let mut datafusion_rows = datafusion_virtual_rowid_rows(
        fixture.catalog_path(),
        "test",
        Some(SnapshotId(3)),
        &["SELECT rowid, i FROM test_virtual ORDER BY rowid"],
    )
    .await;
    datafusion_rows.extend(
        datafusion_virtual_rowid_rows(
            fixture.catalog_path(),
            "test",
            Some(SnapshotId(4)),
            &["SELECT rowid, i FROM test_virtual ORDER BY rowid"],
        )
        .await,
    );
    datafusion_rows.extend(
        datafusion_virtual_rowid_rows(
            fixture.catalog_path(),
            "test",
            None,
            &[
                "SELECT rowid, i FROM test_virtual ORDER BY rowid",
                "SELECT rowid, i FROM test_virtual WHERE rowid = 5",
                "SELECT rowid, i FROM test_virtual WHERE rowid >= 4 AND rowid < 10 ORDER BY rowid",
            ],
        )
        .await,
    );

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_rowid_partition_update_virtual_rows_match_duckdb() {
    let Some(fixture) = DuckDbFixture::try_new_for_partition_update_rowid_tracking() else {
        eprintln!(
            "skipping upstream DuckLake partition rowid oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let duckdb_rows =
        fixture.duckdb_query_sqllogic_rows("SELECT rowid, i, j FROM lake.test ORDER BY rowid");
    let datafusion_rows = datafusion_virtual_rowid_rows(
        fixture.catalog_path(),
        "test",
        None,
        &["SELECT rowid, i, j FROM test_virtual ORDER BY rowid"],
    )
    .await;

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_audit_snapshot_commit_metadata_matches_duckdb() {
    let Some(fixture) = DuckDbFixture::try_new_for_audit_snapshot_metadata() else {
        eprintln!(
            "skipping upstream DuckLake audit metadata oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT snapshot_id, author, commit_message, commit_extra_info \
         FROM ducklake_snapshots('lake') \
         WHERE snapshot_id >= 3 \
         ORDER BY snapshot_id",
    );
    let datafusion_rows = storage_snapshot_audit_rows(fixture.catalog_path()).await;

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_per_table_settings_options_metadata_matches_duckdb() {
    let Some(fixture) = DuckDbFixture::try_new_for_per_table_settings_metadata() else {
        eprintln!(
            "skipping upstream DuckLake per-table settings oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT option_name, value, scope, scope_entry \
         FROM ducklake_options('lake') \
         WHERE option_name = 'parquet_compression' \
         ORDER BY scope, value",
    );
    let datafusion_rows = storage_per_table_settings_rows(fixture.catalog_path()).await;

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_persisted_parquet_writer_options_metadata_matches_duckdb() {
    let Some(fixture) = DuckDbFixture::try_new_for_persisted_parquet_options_metadata() else {
        eprintln!(
            "skipping upstream DuckLake persisted Parquet options oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT option_name, value, scope, scope_entry \
         FROM ducklake_options('lake') \
         WHERE option_name IN ( \
             'parquet_compression', \
             'parquet_version', \
             'parquet_compression_level', \
             'parquet_row_group_size', \
             'parquet_row_group_size_bytes' \
         ) \
         ORDER BY option_name",
    );
    let datafusion_rows = storage_persisted_parquet_options_rows(fixture.catalog_path()).await;

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_unknown_metadata_key_options_match_duckdb() {
    let Some(fixture) = DuckDbFixture::try_new_for_unknown_metadata_key_options() else {
        eprintln!(
            "skipping upstream DuckLake unknown metadata-key oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT option_name, description, value, scope, scope_entry \
         FROM ducklake_options('lake') \
         WHERE option_name IN ('mykey', 'another_unknown') \
         ORDER BY option_name",
    );
    let datafusion_rows = storage_unknown_options_rows(fixture.catalog_path()).await;

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_ducklake_settings_sqlite_storage_helper_matches_duckdb() {
    let Some(fixture) = DuckDbFixture::try_new_for_snapshot_metadata() else {
        eprintln!(
            "skipping upstream DuckLake SQLite settings oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT catalog_type, extension_version IS NOT NULL, data_path IS NOT NULL \
         FROM ducklake_settings('lake')",
    );
    let datafusion_rows = storage_catalog_settings_rows(fixture.catalog_path()).await;

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_comment_tags_storage_helper_matches_duckdb() {
    let Some(fixture) = DuckDbFixture::try_new_for_comment_tags_metadata() else {
        eprintln!(
            "skipping upstream DuckLake comment/tag oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let duckdb_rows = fixture.duckdb_query_sqllogic_rows(duckdb_resolved_active_tags_sql());
    let datafusion_rows = storage_comment_tag_rows(fixture.catalog_path()).await;

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_comment_committed_metadata_semantics_match_duckdb() {
    let Some(fixture) = DuckDbFixture::try_new_for_comment_committed_metadata_semantics() else {
        eprintln!(
            "skipping upstream DuckLake committed comment semantics oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let duckdb_rows = fixture.duckdb_query_sqllogic_rows(duckdb_resolved_active_tags_sql());
    let datafusion_rows = storage_comment_tag_rows(fixture.catalog_path()).await;
    assert_eq!(duckdb_rows, datafusion_rows);

    let duckdb_schema_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT tbl.table_name, MAX(version.schema_version) \
         FROM __ducklake_metadata_lake.ducklake_schema_versions version \
         JOIN __ducklake_metadata_lake.ducklake_table tbl USING (table_id) \
         WHERE tbl.table_name IN ('schema_test', 'mixed_test', 'same_txn') \
         GROUP BY tbl.table_name \
         ORDER BY tbl.table_name",
    );
    let datafusion_schema_rows = storage_comment_schema_version_rows(fixture.catalog_path()).await;
    assert_eq!(duckdb_schema_rows, datafusion_schema_rows);

    let duckdb_drop_view_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) \
         FROM __ducklake_metadata_lake.ducklake_tag tag \
         JOIN __ducklake_metadata_lake.ducklake_view view ON tag.object_id = view.view_id \
         WHERE view.view_name = 'drop_v' AND tag.end_snapshot IS NULL",
    );
    let datafusion_drop_view_rows =
        storage_comment_drop_view_active_rows(fixture.catalog_path()).await;
    assert_eq!(duckdb_drop_view_rows, datafusion_drop_view_rows);
}

#[tokio::test]
async fn upstream_add_files_table_changes_datafusion_delete_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_add_files_table_changes() else {
        eprintln!(
            "skipping upstream DuckLake add-files table-changes oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_add_files_table_changes_rows(fixture.catalog_path()).await;
    let mut duckdb_rows =
        fixture.duckdb_query_sqllogic_rows("FROM lake.table_changes('test', 2, 2) ORDER BY ALL");
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows("FROM lake.table_changes('test', 3, 3)"));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_add_files_add_rollback_duckdb_transaction_datafusion_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_add_files_add_rollback() else {
        eprintln!(
            "skipping upstream DuckLake add-files rollback oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_add_files_add_rollback_rows(&fixture).await;
    let mut duckdb_rows = fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.test");
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(&format!(
        "SELECT COUNT(*) FROM GLOB('{}')",
        escape_sql_path(&fixture.data_path().join("*.parquet")),
    )));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_alter_add_column_transaction_local_duckdb_transaction_datafusion_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_add_column_transaction_local() else {
        eprintln!(
            "skipping upstream DuckLake add-column transaction oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_latest_table_query_rows(
        fixture.catalog_path(),
        "test",
        "SELECT col1, new_col2 FROM test ORDER BY col1",
    )
    .await;
    let duckdb_rows =
        fixture.duckdb_query_sqllogic_rows("SELECT col1, new_col2 FROM lake.test ORDER BY col1");

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_alter_comment_then_drop_same_transaction_duckdb_transaction_datafusion_readback()
{
    let Some(fixture) = DuckDbFixture::try_new_for_comment_then_drop_same_transaction() else {
        eprintln!(
            "skipping upstream DuckLake comment/drop transaction oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_comment_then_drop_same_transaction_rows(&fixture).await;
    let mut duckdb_rows = fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.t");
    duckdb_rows
        .extend(fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.base_for_view"));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM duckdb_views() WHERE database_name='lake'",
    ));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_alter_rename_entity_duckdb_transaction_datafusion_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_rename_entity_transaction() else {
        eprintln!(
            "skipping upstream DuckLake rename-entity transaction oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_rename_entity_transaction_rows(&fixture).await;
    let mut duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT table_name FROM duckdb_tables() WHERE database_name='lake' ORDER BY table_name",
    );
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT view_name FROM duckdb_views() WHERE database_name='lake' ORDER BY view_name",
    ));
    duckdb_rows
        .extend(fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.new_view_name"));
    duckdb_rows
        .extend(fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.new_table_name"));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_alter_rename_table_within_transaction_duckdb_transaction_datafusion_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_rename_table_within_transaction() else {
        eprintln!(
            "skipping upstream DuckLake rename-table transaction oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_rename_table_within_transaction_rows(&fixture).await;
    let duckdb_rows = fixture.duckdb_query_sqllogic_rows("SELECT i FROM lake.tbl2 ORDER BY i");

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_transaction_basic_duckdb_transaction_datafusion_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_basic_transaction() else {
        eprintln!(
            "skipping upstream DuckLake basic transaction oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_basic_transaction_rows(&fixture).await;
    let mut duckdb_rows = fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.test");
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(&format!(
        "SELECT COUNT(*) FROM glob('{}')",
        escape_sql_path(&fixture.data_path().join("**/*.parquet")),
    )));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_transaction_insert_update_delete_duckdb_transaction_datafusion_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_transaction_insert_update_delete() else {
        eprintln!(
            "skipping upstream DuckLake insert/update/delete transaction oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_latest_table_query_rows(
        fixture.catalog_path(),
        "t1",
        "SELECT c1 FROM t1 ORDER BY c1",
    )
    .await;
    let duckdb_rows = fixture.duckdb_query_sqllogic_rows("SELECT c1 FROM lake.t1 ORDER BY c1");

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_transaction_create_conflict_duckdb_conflict_datafusion_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_create_conflict() else {
        eprintln!(
            "skipping upstream DuckLake create-conflict transaction oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_create_conflict_rows(&fixture).await;
    let mut duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT table_name FROM duckdb_tables() WHERE database_name='lake' ORDER BY table_name",
    );
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM duckdb_views() WHERE database_name='lake'",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.test"));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_transaction_multiple_column_changes_duckdb_transaction_datafusion_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_multiple_column_changes() else {
        eprintln!(
            "skipping upstream DuckLake multiple-column transaction oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_latest_table_query_rows(
        fixture.catalog_path(),
        "message",
        "SELECT id, user_id FROM message ORDER BY id",
    )
    .await;
    let duckdb_rows =
        fixture.duckdb_query_sqllogic_rows("SELECT id, user_id FROM lake.message ORDER BY id");

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_transaction_inlining_duckdb_transaction_datafusion_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_transaction_inlining() else {
        eprintln!(
            "skipping upstream DuckLake inlining transaction oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let (datafusion_rows, duckdb_rows) = transaction_inlining_rows(&fixture).await;
    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_transaction_update_null_column_duckdb_transaction_datafusion_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_update_null_column() else {
        eprintln!(
            "skipping upstream DuckLake update-null-column transaction oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_update_null_column_rows(&fixture).await;
    let mut duckdb_rows =
        fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.test WHERE active = false");
    duckdb_rows
        .extend(fixture.duckdb_query_sqllogic_rows(
            "SELECT id, tag FROM lake.t WHERE tag = 'new' ORDER BY id",
        ));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_add_files_complex_nested_stats_datafusion_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_add_files_complex_nested_stats() else {
        eprintln!(
            "skipping upstream DuckLake add-files complex nested stats oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows =
        datafusion_add_files_complex_nested_stats_rows(fixture.catalog_path()).await;
    let mut duckdb_rows =
        fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*), SUM(seq_num) FROM lake.test_table");
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT data_file_id, column_id, min_value, max_value \
         FROM __ducklake_metadata_lake.ducklake_file_column_stats \
         ORDER BY data_file_id, column_id",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT column_id, min_value, max_value \
         FROM __ducklake_metadata_lake.ducklake_table_column_stats \
         ORDER BY column_id",
    ));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_stats_global_stats_datafusion_append_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_global_stats() else {
        eprintln!(
            "skipping upstream DuckLake global-stats oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_global_stats_rows(fixture.catalog_path()).await;
    let duckdb_rows = duckdb_global_stats_rows(&fixture);

    assert_eq!(duckdb_rows, datafusion_rows);
    assert_duckdb_stats_contains(
        &fixture,
        "test",
        "i",
        &[("min", "42"), ("max", "87"), ("has_null", "true")],
    );
    assert_duckdb_stats_contains(
        &fixture,
        "dates",
        "d",
        &[
            ("min", "1992-01-01"),
            ("max", "2000-02-03"),
            ("has_null", "false"),
        ],
    );
    assert_duckdb_stats_contains(
        &fixture,
        "strings",
        "s",
        &[
            ("min", "bye bye"),
            ("max", "hello wo"),
            ("has_null", "false"),
        ],
    );
    assert_duckdb_stats_contains(
        &fixture,
        "tinyints",
        "d",
        &[("min", "10"), ("max", "50"), ("has_null", "false")],
    );
    assert_duckdb_stats_contains(
        &fixture,
        "decimals",
        "d",
        &[("min", "12.50"), ("max", "99.99"), ("has_null", "false")],
    );
    assert_duckdb_stats_contains(
        &fixture,
        "booleans",
        "d",
        &[("min", "false"), ("max", "true"), ("has_null", "false")],
    );
    assert_duckdb_stats_contains(
        &fixture,
        "timestamps",
        "d",
        &[
            ("min", "2024-01-01"),
            ("max", "2025-06-15"),
            ("has_null", "false"),
        ],
    );
}

#[tokio::test]
async fn upstream_stats_global_stats_transactions_datafusion_concurrent_append_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_global_stats_transactions() else {
        eprintln!(
            "skipping upstream DuckLake global-stats transaction oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_global_stats_concurrent_rows(fixture.catalog_path()).await;
    let duckdb_rows = duckdb_global_stats_rows(&fixture);

    assert_eq!(duckdb_rows, datafusion_rows);
    assert_duckdb_stats_contains(
        &fixture,
        "test",
        "i",
        &[("min", "42"), ("max", "84"), ("has_null", "true")],
    );
}

#[tokio::test]
async fn upstream_data_inlining_constraints_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_data_inlining_constraints() else {
        eprintln!(
            "skipping upstream DuckLake data-inlining constraints oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_inlined_not_null_constraint_rows(fixture.catalog_path()).await;
    let duckdb_rows = fixture.duckdb_query_sqllogic_rows("SELECT i, j FROM lake.test ORDER BY i");

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_data_inlining_large_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_data_inlining_large() else {
        eprintln!(
            "skipping upstream DuckLake large data-inlining oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_large_inline_limit_rows(fixture.catalog_path()).await;
    let duckdb_rows = fixture
        .duckdb_query_sqllogic_rows("SELECT COUNT(*), SUM(i), MIN(i), MAX(i) FROM lake.test");

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_compaction_merge_adjacent_after_add_files_schema_evolution_datafusion_duckdb_readback()
 {
    let Some(fixture) =
        DuckDbFixture::try_new_for_merge_adjacent_after_add_files_schema_evolution()
    else {
        eprintln!(
            "skipping upstream DuckLake merge-adjacent schema-evolution oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows =
        datafusion_merge_adjacent_after_add_files_schema_evolution_rows(&fixture).await;
    let duckdb_rows = duckdb_merge_adjacent_after_add_files_schema_evolution_rows(&fixture);

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_data_inlining_table_stats_duckdb_flush_datafusion_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_data_inlining_table_stats() else {
        eprintln!(
            "skipping upstream DuckLake data-inlining table-stats oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let (datafusion_rows, duckdb_rows) = data_inlining_table_stats_rows(&fixture).await;
    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_data_inlining_global_options_datafusion_flush_matches_ducklake_metadata() {
    let Some(fixture) = DuckDbFixture::try_new_for_inlining_global_options() else {
        eprintln!(
            "skipping upstream DuckLake data-inlining global-options oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let rows = datafusion_inlining_global_options_rows(&fixture).await;
    assert_eq!(
        rows,
        vec![
            vec!["main", "example_2", "2"],
            vec!["10", "2"],
            vec!["s1", "example_2", "2"],
            vec!["10", "2"],
            vec!["11", "5"],
            vec!["s1", "example", "2"],
            vec!["s1", "example_3", "2"],
            vec!["10", "2"],
            vec!["11", "5"],
            vec!["12", "4"],
            vec!["13", "6"],
            vec!["main", "example", "2"],
            vec!["10", "2"],
            vec!["11", "5"],
            vec!["12", "4"],
            vec!["13", "6"],
            vec!["14", "1"],
        ]
    );
}

#[tokio::test]
async fn upstream_data_inlining_empty_inline_datafusion_flush_returns_no_rows() {
    let Some(fixture) = DuckDbFixture::try_new_for_inlining_issue_on_empty_inline() else {
        eprintln!(
            "skipping upstream DuckLake empty inlined-table flush oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let rows = datafusion_inlining_issue_on_empty_inline_rows(&fixture).await;
    assert_eq!(
        rows,
        vec![
            vec!["main", "tbl", "3"],
            vec!["1"],
            vec!["3", "3"],
            vec!["0"],
            vec!["1"],
            vec!["0"],
        ]
    );
}

#[tokio::test]
async fn upstream_data_inlining_partitions_datafusion_flush_matches_ducklake_metadata() {
    let Some(fixture) = DuckDbFixture::try_new_for_partitioned_inlined_flush() else {
        eprintln!(
            "skipping upstream DuckLake partitioned inlined-table flush oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_partitioned_inlined_flush_rows(&fixture).await;
    let mut duckdb_rows = vec![vec![
        "main".to_string(),
        "partitioned_tbl".to_string(),
        "5".to_string(),
    ]];
    duckdb_rows.extend(
        fixture
            .duckdb_query_sqllogic_rows("SELECT id, label FROM lake.partitioned_tbl ORDER BY id"),
    );
    duckdb_rows.push(vec!["0".to_string()]);
    duckdb_rows.push(vec!["3".to_string()]);
    duckdb_rows.extend(vec![
        vec!["1".to_string()],
        vec!["2".to_string()],
        vec!["2020".to_string()],
        vec!["2021".to_string()],
    ]);

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_data_inlining_table_changes_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_data_inlining_table_changes() else {
        eprintln!(
            "skipping upstream DuckLake data-inlining table-changes oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_inlined_table_changes_rows(fixture.catalog_path()).await;
    let mut duckdb_rows =
        fixture.duckdb_query_sqllogic_rows("FROM lake.table_changes('test', 0, 2) ORDER BY ALL");
    duckdb_rows.extend(
        fixture.duckdb_query_sqllogic_rows("FROM lake.table_changes('test', 3, 3) ORDER BY ALL"),
    );
    duckdb_rows.extend(
        fixture.duckdb_query_sqllogic_rows("FROM lake.table_changes('test', 4, 4) ORDER BY ALL"),
    );
    duckdb_rows.extend(
        fixture.duckdb_query_sqllogic_rows("FROM lake.table_changes('test', 5, 5) ORDER BY ALL"),
    );
    duckdb_rows.extend(
        fixture.duckdb_query_sqllogic_rows("FROM lake.table_changes('test', 0, 5) ORDER BY ALL"),
    );

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_concurrent_insert_conflict_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_concurrent_insert_conflict() else {
        eprintln!(
            "skipping upstream DuckLake concurrent-insert write oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_concurrent_insert_conflict_rows(fixture.catalog_path()).await;
    let duckdb_rows = fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*), SUM(key) FROM lake.tbl");

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_concurrent_insert_data_inlining_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_concurrent_insert_data_inlining() else {
        eprintln!(
            "skipping upstream DuckLake concurrent inlined-insert oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_concurrent_insert_data_inlining_rows(&fixture).await;
    let mut duckdb_rows =
        fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*), SUM(key) FROM lake.tbl");
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) \
         FROM __ducklake_metadata_lake.ducklake_data_file \
         WHERE end_snapshot IS NULL",
    ));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_concurrent_insert_delete_conflict_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_concurrent_insert_delete_conflict() else {
        eprintln!(
            "skipping upstream DuckLake concurrent insert/delete oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_concurrent_insert_delete_conflict_rows(&fixture).await;
    let duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) \
         FROM (SELECT key, COUNT(*) AS cnt FROM lake.tbl GROUP BY key HAVING COUNT(*) > 1)",
    );

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_concurrent_view_bind_catalog_provider_queries_match_datafusion() {
    let Some(fixture) = DuckDbFixture::try_new_for_concurrent_view_bind() else {
        eprintln!(
            "skipping upstream DuckLake concurrent view-bind oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_concurrent_view_bind_rows(&fixture).await;
    let mut duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT count(*) \
         FROM information_schema.tables \
         WHERE table_catalog = 'lake' AND table_schema = 'main' AND table_type = 'VIEW'",
    );
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows("SELECT a, b FROM lake.v1"));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows("SELECT x, y FROM lake.v2"));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows("SELECT col1, col2, col3 FROM lake.v3"));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_concurrent_insert_orphan_cleanup_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_concurrent_insert_orphan_cleanup() else {
        eprintln!(
            "skipping upstream DuckLake concurrent-insert orphan-cleanup oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_concurrent_insert_orphan_cleanup_rows(
        fixture.catalog_path(),
        fixture.data_path(),
    )
    .await;
    let mut duckdb_rows =
        fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) BETWEEN 10 AND 60 FROM lake.tbl");
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM (SELECT id, COUNT(*) cnt FROM lake.tbl GROUP BY id HAVING COUNT(*) > 1)",
    ));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_delete_basic_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_basic_delete() else {
        eprintln!(
            "skipping upstream DuckLake basic-delete write oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_basic_delete_rows(fixture.catalog_path()).await;
    let mut duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*), COUNT(*) FILTER(WHERE id % 2 = 0) FROM lake.test",
    );
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*), COUNT(*) FILTER(WHERE id % 2 = 0) FROM lake.test AT (VERSION => 2)",
    ));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_delete_join_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_delete_join() else {
        eprintln!(
            "skipping upstream DuckLake joined-delete write oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_delete_join_rows(fixture.catalog_path()).await;
    let duckdb_rows = fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.test");

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_delete_add_files_creates_delete_dir_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_delete_add_files_creates_delete_dir() else {
        eprintln!(
            "skipping upstream DuckLake delete-add-files-dir write oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_delete_add_files_creates_delete_dir_rows(&fixture).await;
    let mut duckdb_rows = fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.t");
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_delete_file WHERE end_snapshot IS NULL",
    ));
    let glob_path = fixture.data_path().join("main/t/*-delete.*");
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(&format!(
        "SELECT COUNT(*) FROM glob('{}')",
        escape_sql_path(&glob_path)
    )));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_delete_file_stats_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_delete_file_stats() else {
        eprintln!(
            "skipping upstream DuckLake delete-file-stats write oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_delete_file_stats_rows(fixture.catalog_path()).await;
    let duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT file_size_bytes > 0, footer_size >= 0 \
         FROM __ducklake_metadata_lake.ducklake_delete_file \
         ORDER BY delete_file_id",
    );

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_delete_legacy_missing_mapping_after_rename_add_files_datafusion_write_duckdb_readback()
 {
    let Some(fixture) =
        DuckDbFixture::try_new_for_delete_legacy_missing_mapping_after_rename_add_files()
    else {
        eprintln!(
            "skipping upstream DuckLake legacy-missing-mapping-delete write oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let mut duckdb_rows =
        fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.t WHERE id = 42");
    duckdb_rows
        .extend(fixture.duckdb_query_sqllogic_rows("SELECT id, payload FROM lake.t ORDER BY id"));

    let datafusion_rows =
        datafusion_delete_legacy_missing_mapping_after_rename_add_files_rows(&fixture).await;

    duckdb_rows
        .extend(fixture.duckdb_query_sqllogic_rows("SELECT id, payload FROM lake.t ORDER BY id"));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_delete_empty_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_empty_delete() else {
        eprintln!(
            "skipping upstream DuckLake empty-delete write oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_empty_delete_rows(fixture.catalog_path()).await;
    let duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*), COUNT(*) FILTER(WHERE id % 2 = 0) FROM lake.test",
    );

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_delete_deletion_vector_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_deletion_vector() else {
        eprintln!(
            "skipping upstream DuckLake deletion-vector write oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_deletion_vector_rows(fixture.catalog_path()).await;
    let mut duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT format FROM __ducklake_metadata_lake.ducklake_delete_file \
         WHERE begin_snapshot <= 3 AND (end_snapshot IS NULL OR 3 < end_snapshot) \
         ORDER BY delete_file_id",
    );
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*), COUNT(*) FILTER(WHERE id % 2 = 0) FROM lake.test AT (VERSION => 3)",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*), COUNT(*) FILTER(WHERE id % 2 = 0) FROM lake.test AT (VERSION => 2)",
    ));
    duckdb_rows.extend(
        fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.test AT (VERSION => 4)"),
    );
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT DISTINCT format FROM __ducklake_metadata_lake.ducklake_delete_file \
         WHERE begin_snapshot <= 4 AND (end_snapshot IS NULL OR 4 < end_snapshot)",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FILTER(WHERE id < 100) FROM lake.test AT (VERSION => 4)",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.test"));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_delete_multi_deletes_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_multi_deletes() else {
        eprintln!(
            "skipping upstream DuckLake multi-delete write oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_multi_delete_rows(fixture.catalog_path()).await;
    let mut duckdb_rows = fixture
        .duckdb_query_sqllogic_rows("SELECT COUNT(*), SUM(id) FROM lake.test AT (VERSION => 2)");
    duckdb_rows.extend(
        fixture.duckdb_query_sqllogic_rows(
            "SELECT COUNT(*), SUM(id) FROM lake.test AT (VERSION => 3)",
        ),
    );
    duckdb_rows
        .extend(fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*), SUM(id) FROM lake.test"));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT begin_snapshot, end_snapshot, partial_max \
         FROM __ducklake_metadata_lake.ducklake_delete_file \
         ORDER BY delete_file_id",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_files_scheduled_for_deletion",
    ));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_delete_partial_max_snapshot_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_delete_partial_max_snapshot() else {
        eprintln!(
            "skipping upstream DuckLake partial-max-snapshot delete oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_delete_partial_max_snapshot_rows(fixture.catalog_path()).await;
    let duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        "WITH consolidated AS ( \
             SELECT delete_count, partial_max \
             FROM __ducklake_metadata_lake.ducklake_delete_file \
             WHERE delete_count > 1 \
         ), delete_snapshots AS ( \
             SELECT snapshot_id, row_number() OVER (ORDER BY snapshot_id) AS rn \
             FROM ducklake_snapshots('lake') \
             WHERE changes::VARCHAR LIKE '%delete%=[1]%' \
               AND changes::VARCHAR NOT LIKE '%rewrite%' \
         ) \
         SELECT partial_max = snapshot_id \
         FROM consolidated \
         JOIN delete_snapshots ON rn = delete_count",
    );

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_delete_truncate_table_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_truncate_table() else {
        eprintln!(
            "skipping upstream DuckLake truncate-table delete oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_truncate_table_rows(&fixture).await;
    let mut duckdb_rows = fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.test");
    duckdb_rows.extend(
        fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.test AT (VERSION => 1)"),
    );
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_data_file WHERE end_snapshot IS NULL",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_delete_file",
    ));
    let glob_path = fixture.data_path().join("main/test/*-delete.*");
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(&format!(
        "SELECT COUNT(*) FROM glob('{}')",
        escape_sql_path(&glob_path)
    )));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_table_changes_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_table_changes() else {
        eprintln!(
            "skipping upstream DuckLake table-changes oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_table_changes_rows(fixture.catalog_path()).await;
    let mut duckdb_rows =
        fixture.duckdb_query_sqllogic_rows("FROM lake.table_changes('test', 0, 2) ORDER BY ALL");
    duckdb_rows.extend(
        fixture.duckdb_query_sqllogic_rows("FROM lake.table_changes('test', 3, 3) ORDER BY ALL"),
    );
    duckdb_rows.extend(
        fixture.duckdb_query_sqllogic_rows("FROM lake.table_changes('test', 4, 4) ORDER BY ALL"),
    );
    duckdb_rows.extend(
        fixture.duckdb_query_sqllogic_rows("FROM lake.table_changes('test', 5, 5) ORDER BY ALL"),
    );
    duckdb_rows.extend(
        fixture.duckdb_query_sqllogic_rows("FROM lake.table_changes('test', 0, 5) ORDER BY ALL"),
    );

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_table_insertions_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_table_insertions() else {
        eprintln!(
            "skipping upstream DuckLake table-insertions oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_table_insertions_rows(fixture.catalog_path()).await;
    let mut duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT rowid, * FROM ducklake_table_insertions('lake', 'main', 'test', 0, 2) ORDER BY ALL",
    );
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT rowid, * FROM ducklake_table_insertions('lake', 'main', 'test', 0, 3) ORDER BY ALL",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT rowid, * FROM ducklake_table_insertions('lake', 'main', 'test', 0, 4) ORDER BY ALL",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT rowid, * FROM ducklake_table_insertions('lake', 'main', 'test', 4, 5) ORDER BY ALL",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT rowid, * FROM ducklake_table_insertions('lake', 'main', 'test', 5, 5) ORDER BY ALL",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT rowid, * FROM ducklake_table_insertions('lake', 'main', 'test', 8, 8) ORDER BY ALL",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT rowid, * FROM ducklake_table_insertions('lake', 'main', 'test', 0, 8) ORDER BY ALL",
    ));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_table_changes_lower_timestamp_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_lower_timestamp() else {
        eprintln!(
            "skipping upstream DuckLake lower-timestamp table-changes oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_lower_timestamp_rows(fixture.catalog_path()).await;
    let mut duckdb_rows = fixture
        .duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.table_changes('repro', 0, 4)");
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM lake.table_changes('repro', DATE '1970-01-01', now())",
    ));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_table_changes_view_error_datafusion_view_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_table_changes_view() else {
        eprintln!(
            "skipping upstream DuckLake table-changes view oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_create_table_changes_view_rows(fixture.catalog_path()).await;
    let duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT id, name FROM ducklake_table_insertions('lake', 's', 'items', 0, 3) ORDER BY id",
    );
    assert_eq!(duckdb_rows, datafusion_rows);

    let err = fixture.duckdb_query_error(
        "SELECT * FROM ducklake_table_insertions('lake', 's', 'items_view', TIMESTAMPTZ '1970-01-01', now())",
    );
    assert!(
        err.contains("\"items_view\" is a View, not a table"),
        "unexpected DuckDB error: {err}"
    );
    assert!(
        err.contains("Data change feed functions only support tables"),
        "unexpected DuckDB error: {err}"
    );
}

#[tokio::test]
async fn upstream_table_deletions_projection_order_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_table_deletions_projection_order() else {
        eprintln!(
            "skipping upstream DuckLake table-deletions projection-order oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_table_deletions_projection_order_rows(&fixture).await;
    let mut duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT rowid, snapshot_id, k FROM ducklake_table_deletions('lake','main','d',2,4) ORDER BY rowid",
    );
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT snapshot_id, rowid, k FROM ducklake_table_deletions('lake','main','d',2,4) ORDER BY rowid",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT snapshot_id, k FROM ducklake_table_deletions('lake','main','d',2,4) ORDER BY snapshot_id",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT snapshot_id, rowid, k FROM ducklake_table_deletions('lake','main','d',4,4) ORDER BY rowid",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT snapshot_id, rowid, k FROM ducklake_table_deletions('lake','main','d',2,3) ORDER BY rowid",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT snapshot_id, rowid, change_type, k, v \
         FROM ducklake_table_changes('lake','main','c',6,8) ORDER BY rowid, change_type",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT count(*) FROM ducklake_table_changes('lake','main','c',6,8) WHERE change_type = 'delete'",
    ));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_table_changes_window_partition_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_table_changes_window_partition() else {
        eprintln!(
            "skipping upstream DuckLake table-changes window-partition oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_table_changes_window_partition_rows(&fixture).await;
    let mut duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT count(*) FROM ducklake_table_insertions('lake','main','t',0,3)",
    );
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT count(*) FROM ( \
             SELECT MAX(snapshot_id) OVER (PARTITION BY rowid) \
             FROM ducklake_table_insertions('lake','main','t',0,3) \
         )",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT count(*) FROM ( \
             SELECT MAX(snapshot_id) OVER (PARTITION BY rowid, snapshot_id) \
             FROM ducklake_table_insertions('lake','main','t',0,3) \
         )",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT count(*) FROM ducklake_table_changes('lake','main','t',0,3)",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT count(*) FROM ( \
             SELECT MAX(snapshot_id) OVER (PARTITION BY id, snapshot_id) \
             FROM ducklake_table_changes('lake','main','t',0,3) \
         )",
    ));
    fixture
        .run_duckdb_attached("CALL ducklake_flush_inlined_data('lake')")
        .expect("DuckDB flush-inlined-data call should succeed after DataFusion writes");
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT count(*) FROM ( \
             SELECT MAX(snapshot_id) OVER (PARTITION BY rowid, snapshot_id) \
             FROM ducklake_table_insertions('lake','main','t',0,3) \
         )",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT count(*) FROM ( \
             SELECT MAX(snapshot_id) OVER (PARTITION BY id, snapshot_id) \
             FROM ducklake_table_changes('lake','main','t',0,3) \
         )",
    ));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_deletion_inlining_basic_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_deletion_inlining_basic() else {
        eprintln!(
            "skipping upstream DuckLake deletion-inlining oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let (datafusion_rows, duckdb_rows) = deletion_inlining_basic_rows(&fixture).await;
    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_deletion_inlining_table_deletes_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_deletion_inlining_table_deletes() else {
        eprintln!(
            "skipping upstream DuckLake deletion-inlining table-deletions oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows =
        datafusion_deletion_inlining_table_deletes_rows(fixture.catalog_path()).await;
    let mut duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT snapshot_id, i FROM ducklake_table_deletions('lake', 'main', 't', 1, 2) ORDER BY i",
    );
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT snapshot_id, i FROM ducklake_table_deletions('lake', 'main', 't', 3, 3) ORDER BY i",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT snapshot_id, i FROM ducklake_table_deletions('lake', 'main', 't', 4, 4) ORDER BY i",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT snapshot_id, i FROM ducklake_table_deletions('lake', 'main', 't', 5, 5) ORDER BY i",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT snapshot_id, i FROM ducklake_table_deletions('lake', 'main', 't', 3, 5) ORDER BY snapshot_id, i",
    ));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_deletion_inlining_concurrent_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_deletion_inlining_concurrent() else {
        eprintln!(
            "skipping upstream DuckLake deletion-inlining concurrent oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows =
        datafusion_deletion_inlining_concurrent_rows(fixture.catalog_path()).await;
    let duckdb_rows = fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) > 0 FROM lake.t");

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_deletion_inlining_concurrent_retry_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_deletion_inlining_concurrent_retry() else {
        eprintln!(
            "skipping upstream DuckLake deletion-inlining concurrent-retry oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows =
        datafusion_deletion_inlining_concurrent_retry_rows(fixture.catalog_path()).await;
    let mut duckdb_rows = Vec::new();
    for table_id in 0..3 {
        duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(&format!(
            "SELECT COUNT(*) FROM lake.t{table_id} WHERE a < 5"
        )));
    }

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_deletion_from_inlined_insertion_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_deletion_from_inlined_insertion() else {
        eprintln!(
            "skipping upstream DuckLake delete-from-inlined-insertion oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_deletion_from_inlined_insertion_rows(&fixture).await;
    let mut duckdb_rows =
        fixture.duckdb_query_sqllogic_rows("SELECT a FROM lake.t1 AT (VERSION => 2) ORDER BY a");
    fixture
        .run_duckdb_attached("CALL ducklake_flush_inlined_data('lake')")
        .expect("DuckDB flush-inlined-data call should succeed after DataFusion delete");
    duckdb_rows.extend(
        fixture.duckdb_query_sqllogic_rows("SELECT a FROM lake.t1 AT (VERSION => 2) ORDER BY a"),
    );
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows("SELECT a FROM lake.t1 ORDER BY a"));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT delete_file_id, table_id, begin_snapshot, end_snapshot, data_file_id, delete_count \
         FROM __ducklake_metadata_lake.ducklake_delete_file",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(&format!(
        "SELECT pos, _ducklake_internal_snapshot_id \
         FROM '{}'",
        escape_sql_path(&fixture.data_path().join("**/*-delete.parquet")),
    )));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_deletion_from_file_and_inserted_inlining_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_deletion_from_file_and_inserted_inlining(false)
    else {
        eprintln!(
            "skipping upstream DuckLake mixed file/inlined deletion oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let (datafusion_rows, duckdb_rows) =
        deletion_from_file_and_inserted_inlining_rows(&fixture, false).await;
    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_deletion_from_file_and_inserted_inlining_non_sequential_datafusion_write_duckdb_readback()
 {
    let Some(fixture) = DuckDbFixture::try_new_for_deletion_from_file_and_inserted_inlining(true)
    else {
        eprintln!(
            "skipping upstream DuckLake non-sequential mixed file/inlined deletion oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let (datafusion_rows, duckdb_rows) =
        deletion_from_file_and_inserted_inlining_rows(&fixture, true).await;
    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_deletion_from_inlined_multiple_snapshots_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_deletion_from_inlined_multiple_snapshots()
    else {
        eprintln!(
            "skipping upstream DuckLake multi-snapshot inlined deletion oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_deletion_from_inlined_multiple_snapshots_rows(&fixture).await;
    fixture
        .run_duckdb_attached("CALL ducklake_flush_inlined_data('lake')")
        .expect("DuckDB flush-inlined-data call should succeed after DataFusion deletes");
    let mut duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT delete_file_id, table_id, begin_snapshot, end_snapshot, data_file_id, delete_count \
         FROM __ducklake_metadata_lake.ducklake_delete_file",
    );
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(&format!(
        "SELECT pos, _ducklake_internal_snapshot_id \
         FROM '{}'",
        escape_sql_path(&fixture.data_path().join("**/*-delete.parquet")),
    )));
    for query in [
        "SELECT a FROM lake.t1",
        "SELECT a FROM lake.t1 AT (VERSION => 6)",
        "SELECT a FROM lake.t1 AT (VERSION => 5)",
        "SELECT a FROM lake.t1 AT (VERSION => 4)",
        "SELECT a FROM lake.t1 AT (VERSION => 3)",
        "SELECT a FROM lake.t1 AT (VERSION => 2)",
    ] {
        duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(query));
    }

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_deletion_multiple_tables_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_deletion_multiple_tables() else {
        eprintln!(
            "skipping upstream DuckLake multi-table inlined deletion oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_deletion_multiple_tables_rows(&fixture).await;
    fixture
        .run_duckdb_attached("CALL ducklake_flush_inlined_data('lake')")
        .expect("DuckDB flush-inlined-data call should succeed after DataFusion deletes");
    let mut duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT table_id, begin_snapshot, end_snapshot, delete_count \
         FROM __ducklake_metadata_lake.ducklake_delete_file ORDER BY table_id",
    );
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows("SELECT a FROM lake.t1"));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows("SELECT a FROM lake.t2"));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_deletion_inlining_partitions_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_deletion_inlining_partitions() else {
        eprintln!(
            "skipping upstream DuckLake partitioned deletion-inlining oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let (datafusion_rows, duckdb_rows) = deletion_inlining_partitions_rows(&fixture).await;
    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_deletion_inlining_stats_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_deletion_inlining_stats() else {
        eprintln!(
            "skipping upstream DuckLake deletion-inlining stats oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let (datafusion_rows, duckdb_rows) = deletion_inlining_stats_rows(&fixture).await;
    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_deletion_inlining_large_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_deletion_inlining_large() else {
        eprintln!(
            "skipping upstream DuckLake large deletion-inlining oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let (datafusion_rows, duckdb_rows) = deletion_inlining_large_rows(&fixture).await;
    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_deletion_inlining_multiple_files_flush_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_deletion_inlining_multiple_files_flush() else {
        eprintln!(
            "skipping upstream DuckLake deletion-inlining multi-file flush oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let (datafusion_rows, duckdb_rows) =
        deletion_inlining_multiple_files_flush_rows(&fixture).await;
    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_deletion_inlining_alter_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_deletion_inlining_alter() else {
        eprintln!(
            "skipping upstream DuckLake deletion-inlining ALTER oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let (datafusion_rows, duckdb_rows) = deletion_inlining_alter_rows(&fixture).await;
    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_deletion_inlining_transaction_duckdb_transaction_datafusion_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_deletion_inlining_transaction() else {
        eprintln!(
            "skipping upstream DuckLake deletion-inlining transaction oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let (datafusion_rows, duckdb_rows) = deletion_inlining_transaction_rows(&fixture).await;
    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_deletion_inlining_compaction_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_deletion_inlining_compaction() else {
        eprintln!(
            "skipping upstream DuckLake deletion-inlining compaction oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let (datafusion_rows, duckdb_rows) = deletion_inlining_compaction_rows(&fixture).await;
    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn duckdb_reads_datafusion_sqlite_truncate_inlined_rows() {
    let Some(fixture) = DuckDbFixture::try_new(1_000) else {
        eprintln!(
            "skipping DuckDB inlined truncate oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_truncate_inlined_table_rows(&fixture).await;
    let mut duckdb_rows = fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.numbers");
    duckdb_rows.extend(
        fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.numbers AT (VERSION => 2)"),
    );

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_update_basic_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_basic_update() else {
        eprintln!(
            "skipping upstream DuckLake basic-update write oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_basic_update_rows(fixture.catalog_path()).await;
    let mut duckdb_rows =
        fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*), SUM(id), SUM(val) FROM lake.test");
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*), SUM(id), SUM(val) FROM lake.test AT (VERSION => 1)",
    ));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_update_not_null_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_not_null_constraints() else {
        eprintln!(
            "skipping DuckLake NOT NULL constraint write oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_not_null_constraint_rows(fixture.catalog_path()).await;
    let duckdb_rows = fixture.duckdb_query_sqllogic_rows("SELECT i, j FROM lake.test ORDER BY i");

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_constraints_not_null_committed_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_not_null_constraints() else {
        eprintln!(
            "skipping DuckLake NOT NULL committed constraint oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows =
        datafusion_committed_not_null_constraint_rows(fixture.catalog_path()).await;
    let duckdb_rows =
        fixture.duckdb_query_sqllogic_rows("SELECT i, j FROM lake.test ORDER BY i NULLS LAST");

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_constraints_not_null_drop_column_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_not_null_drop_column_constraints() else {
        eprintln!(
            "skipping DuckLake NOT NULL drop-column write oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_not_null_drop_column_rows(&fixture).await;
    let duckdb_rows = fixture.duckdb_query_sqllogic_rows("SELECT i FROM lake.test ORDER BY i");

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_schema_evolution_field_ids_datafusion_write_duckdb_parquet_schema() {
    let Some(fixture) = DuckDbFixture::try_new_with_attached_sql(
        "ducklake_field_ids_files",
        ", DATA_INLINING_ROW_LIMIT 0",
        "",
    ) else {
        eprintln!(
            "skipping DuckLake field-id write oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };
    fixture.persist_data_inlining_row_limit(0).unwrap();

    datafusion_write_field_id_tables(&fixture).await;

    let t1_glob = active_data_file_path(&fixture, "t1");
    let t1_rows = fixture.duckdb_query_sqllogic_rows(&format!(
        "SELECT name, type, field_id FROM parquet_schema('{}') \
         WHERE name NOT IN ('duckdb_schema', 'arrow_schema', '_ducklake_internal_row_id', '_ducklake_internal_snapshot_id') \
         ORDER BY name",
        escape_sql_path(&t1_glob)
    ));
    assert_eq!(
        t1_rows,
        vec![
            vec!["t1_c1".to_string(), "INT32".to_string(), "1".to_string()],
            vec![
                "t1_c2".to_string(),
                "BYTE_ARRAY".to_string(),
                "2".to_string()
            ],
            vec!["t1_c3".to_string(), "INT64".to_string(), "3".to_string()],
        ]
    );

    let t2_glob = active_data_file_path(&fixture, "t2");
    let t2_rows = fixture.duckdb_query_sqllogic_rows(&format!(
        "SELECT name, type, field_id FROM parquet_schema('{}') \
         WHERE name NOT IN ('duckdb_schema', 'arrow_schema', '_ducklake_internal_row_id', '_ducklake_internal_snapshot_id') \
         ORDER BY name",
        escape_sql_path(&t2_glob)
    ));
    assert_eq!(
        t2_rows,
        vec![
            vec!["t2_c1".to_string(), "INT32".to_string(), "1".to_string()],
            vec![
                "t2_c2".to_string(),
                "BYTE_ARRAY".to_string(),
                "2".to_string()
            ],
        ]
    );

    let t3_glob = active_data_file_path(&fixture, "t3");
    let t3_rows = fixture.duckdb_query_sqllogic_rows(&format!(
        "SELECT name, field_id FROM parquet_schema('{}') \
         WHERE name NOT IN ('duckdb_schema', 'arrow_schema', '_ducklake_internal_row_id', '_ducklake_internal_snapshot_id') \
         ORDER BY name, field_id",
        escape_sql_path(&t3_glob)
    ));
    assert_eq!(
        t3_rows,
        vec![
            vec!["c1".to_string(), "2".to_string()],
            vec!["c2".to_string(), "3".to_string()],
            vec!["element".to_string(), "7".to_string()],
            vec!["element".to_string(), "9".to_string()],
            vec!["element".to_string(), "14".to_string()],
            vec!["l".to_string(), "6".to_string()],
            vec!["l".to_string(), "13".to_string()],
            vec!["l2".to_string(), "15".to_string()],
            vec!["l3".to_string(), "16".to_string()],
            vec!["list".to_string(), "NULL".to_string()],
            vec!["list".to_string(), "NULL".to_string()],
            vec!["list".to_string(), "NULL".to_string()],
            vec!["list_of_structs".to_string(), "8".to_string()],
            vec!["n1".to_string(), "4".to_string()],
            vec!["n2".to_string(), "5".to_string()],
            vec!["struct_col".to_string(), "1".to_string()],
            vec!["struct_of_lists".to_string(), "12".to_string()],
            vec!["x".to_string(), "10".to_string()],
            vec!["x".to_string(), "17".to_string()],
            vec!["y".to_string(), "11".to_string()],
            vec!["y".to_string(), "18".to_string()],
        ]
    );
}

#[tokio::test]
async fn upstream_update_join_duplicates_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_update_join_duplicates() else {
        eprintln!(
            "skipping upstream DuckLake joined-update duplicate-source oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_update_join_duplicates_rows(fixture.catalog_path()).await;
    let mut duckdb_rows =
        fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*), SUM(id), AVG(id) FROM lake.test");
    duckdb_rows.extend(
        fixture.duckdb_query_sqllogic_rows(
            "SELECT COUNT(*), SUM(id), AVG(id) FROM lake.test_distinct",
        ),
    );
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows("SELECT id FROM lake.test_dup"));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_update_expression_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_update_expression() else {
        eprintln!(
            "skipping upstream DuckLake update-expression write oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_update_expression_rows(fixture.catalog_path()).await;
    let mut duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT empid, amount, month, status FROM lake.monthly_sales ORDER BY empid",
    );
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT empid, amount, month, status FROM lake.monthly_sales AT (VERSION => 2) ORDER BY empid",
    ));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_update_partitioning_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_update_partitioning() else {
        eprintln!(
            "skipping upstream DuckLake update-partitioning write oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_update_partitioning_rows(fixture.catalog_path()).await;
    let mut duckdb_rows =
        fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.partitioned_tbl");
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM lake.partitioned_tbl WHERE part_key = 2",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM lake.partitioned_tbl AT (VERSION => 3) WHERE part_key = 0",
    ));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_multi_key_partition_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_multi_key_partition() else {
        eprintln!(
            "skipping upstream DuckLake multi-key partition write oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_multi_key_partition_rows(&fixture).await;
    let mut duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT a, b, c, \"values\" FROM lake.partitioned_tbl ORDER BY a",
    );
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT regexp_extract(path, '.*(a=[^/\\\\]+)[/\\\\].*', 1), \
                regexp_extract(path, '.*(b=[^/\\\\]+)[/\\\\].*', 1), \
                regexp_extract(path, '.*(c=[^/\\\\]+)[/\\\\].*', 1) \
         FROM __ducklake_metadata_lake.ducklake_data_file \
         WHERE end_snapshot IS NULL \
         ORDER BY ALL",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT partition_key_index, partition_value \
         FROM __ducklake_metadata_lake.ducklake_file_partition_value \
         ORDER BY partition_value, partition_key_index",
    ));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_multi_key_merge_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_multi_key_merge() else {
        eprintln!(
            "skipping upstream DuckLake multi-key merge-adjacent oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_multi_key_merge_rows(&fixture).await;
    let mut duckdb_rows =
        fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*), SUM(sale_id) FROM lake.sales_data");
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) \
         FROM __ducklake_metadata_lake.ducklake_data_file \
         WHERE end_snapshot IS NULL",
    ));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_merge_update_insert_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_merge_update_insert() else {
        eprintln!(
            "skipping upstream DuckLake merge update/insert oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_merge_update_insert_rows(&fixture).await;
    let mut duckdb_rows = vec![vec!["2".to_string()]];
    duckdb_rows
        .extend(fixture.duckdb_query_sqllogic_rows(
            "SELECT item_id, balance FROM lake.stock ORDER BY item_id",
        ));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_merge_partition_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_merge_partition() else {
        eprintln!(
            "skipping upstream DuckLake merge partition oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_merge_partition_rows(&fixture).await;
    let mut duckdb_rows =
        fixture.duckdb_query_sqllogic_rows("SELECT ts, x FROM lake.my_timeseries ORDER BY ts");
    duckdb_rows
        .extend(fixture.duckdb_query_sqllogic_rows(
            "SELECT ts, x, y FROM lake.my_timeseries_full ORDER BY ts",
        ));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_merge_multi_partition_timestamp_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_merge_multi_partition_timestamp() else {
        eprintln!(
            "skipping upstream DuckLake merge multi-partition timestamp oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_merge_multi_partition_timestamp_rows(&fixture).await;
    let mut duckdb_rows =
        fixture.duckdb_query_sqllogic_rows("SELECT id, ts FROM lake.t ORDER BY id");
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT DISTINCT partition_value \
         FROM __ducklake_metadata_lake.ducklake_file_partition_value \
         WHERE partition_key_index = 0 ORDER BY 1",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT DISTINCT partition_value \
         FROM __ducklake_metadata_lake.ducklake_file_partition_value \
         WHERE partition_key_index = 1 ORDER BY 1",
    ));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_merge_partition_update_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_merge_partition_update() else {
        eprintln!(
            "skipping upstream DuckLake merge partition-update oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_merge_partition_update_rows(&fixture).await;
    let mut duckdb_rows =
        fixture.duckdb_query_sqllogic_rows("SELECT ts, x FROM lake.my_timeseries ORDER BY ts");
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT partition_id, partition_value \
         FROM __ducklake_metadata_lake.ducklake_data_file \
         JOIN __ducklake_metadata_lake.ducklake_file_partition_value USING (data_file_id) \
         WHERE end_snapshot IS NULL \
         ORDER BY partition_value",
    ));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_merge_timestamp_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_merge_timestamp() else {
        eprintln!(
            "skipping upstream DuckLake merge timestamp oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_merge_timestamp_rows(&fixture).await;
    let duckdb_rows = fixture.duckdb_query_sqllogic_rows("SELECT count(*) FROM lake.t");

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_merge_into_tpch_equivalent_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_merge_into_tpch_equivalent() else {
        eprintln!(
            "skipping upstream DuckLake merge-into-TPCH equivalent oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_merge_into_tpch_equivalent_rows(&fixture).await;
    let duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT l_orderkey, l_linenumber, l_quantity, l_discount, l_comment \
         FROM lake.random_lineitem ORDER BY l_orderkey, l_linenumber",
    );

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_rewrite_last_snapshot_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_rewrite_last_snapshot() else {
        eprintln!(
            "skipping upstream DuckLake rewrite-last-snapshot oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_rewrite_last_snapshot_rows(fixture.catalog_path()).await;
    let mut duckdb_rows = fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.test");
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_delete_file WHERE end_snapshot IS NULL",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_data_file WHERE end_snapshot IS NULL",
    ));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_rewrite_multiple_inserts_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_rewrite_multiple_inserts() else {
        eprintln!(
            "skipping upstream DuckLake rewrite-multiple-inserts oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_rewrite_multiple_inserts_rows(fixture.catalog_path()).await;
    let mut duckdb_rows = fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.test");
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_delete_file WHERE end_snapshot IS NULL",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_data_file WHERE end_snapshot IS NULL",
    ));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_rewrite_preserves_row_id_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_rewrite_preserves_row_id() else {
        eprintln!(
            "skipping upstream DuckLake rewrite-rowid oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_rewrite_preserves_row_id_rows(fixture.catalog_path()).await;
    let duckdb_rows =
        fixture.duckdb_query_sqllogic_rows("SELECT rowid, a, b FROM lake.test ORDER BY a");

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_rewrite_large_file_with_deletes_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_rewrite_large_file_with_deletes() else {
        eprintln!(
            "skipping upstream DuckLake rewrite-large-file-delete oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows =
        datafusion_rewrite_large_file_with_deletes_rows(fixture.catalog_path()).await;
    let mut duckdb_rows =
        fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*), MIN(key), MAX(key) FROM lake.test");
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_delete_file WHERE end_snapshot IS NULL",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_data_file WHERE end_snapshot IS NULL",
    ));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_rewrite_insert_delete_loop_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_rewrite_insert_delete_loop() else {
        eprintln!(
            "skipping upstream DuckLake rewrite-insert-delete-loop oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_rewrite_insert_delete_loop_rows(fixture.catalog_path()).await;
    let mut duckdb_rows = fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.tbl");
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_delete_file WHERE end_snapshot IS NULL",
    ));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_rewrite_merge_adjacent_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_rewrite_merge_adjacent() else {
        eprintln!(
            "skipping upstream DuckLake rewrite-merge-adjacent oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_rewrite_merge_adjacent_rows(fixture.catalog_path()).await;
    let mut duckdb_rows = fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.t");
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_data_file WHERE end_snapshot IS NULL",
    ));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_rewrite_db_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_rewrite_db() else {
        eprintln!(
            "skipping upstream DuckLake rewrite-db oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_rewrite_db_rows(fixture.catalog_path()).await;
    let mut duckdb_rows = fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.test_0");
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.test_1"));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_delete_file WHERE end_snapshot IS NULL",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_data_file WHERE end_snapshot IS NULL",
    ));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_rewrite_last_snapshot_merge_rewrite_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_rewrite_last_snapshot_merge_rewrite() else {
        eprintln!(
            "skipping upstream DuckLake rewrite-last-snapshot-merge oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows =
        datafusion_rewrite_last_snapshot_merge_rewrite_rows(fixture.catalog_path()).await;
    let mut duckdb_rows = fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.test");
    duckdb_rows.extend(
        fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.test AT (VERSION => 2)"),
    );
    duckdb_rows.extend(
        fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.test AT (VERSION => 3)"),
    );
    duckdb_rows.extend(
        fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.test AT (VERSION => 4)"),
    );
    duckdb_rows.extend(
        fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.test AT (VERSION => 5)"),
    );
    duckdb_rows.extend(
        fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.test AT (VERSION => 6)"),
    );
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_delete_file WHERE end_snapshot IS NULL",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_data_file WHERE end_snapshot IS NULL",
    ));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_rewrite_partitioning_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_rewrite_partitioning() else {
        eprintln!(
            "skipping upstream DuckLake rewrite-partitioning oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };
    // The test counts the files that small writes create.
    fixture.persist_data_inlining_row_limit(0).unwrap();

    let datafusion_rows = datafusion_rewrite_partitioning_rows(fixture.catalog_path()).await;
    let mut duckdb_rows =
        fixture.duckdb_query_sqllogic_rows("SELECT * FROM lake.partitioned ORDER BY part_key, id");
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_delete_file WHERE end_snapshot IS NULL",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_data_file WHERE end_snapshot IS NULL",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT partition_id, partition_value \
         FROM __ducklake_metadata_lake.ducklake_data_file \
         JOIN __ducklake_metadata_lake.ducklake_file_partition_value USING (data_file_id) \
         WHERE end_snapshot IS NULL \
         ORDER BY partition_value",
    ));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_rewrite_inlined_file_deletes_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_rewrite_inlined_file_deletes() else {
        eprintln!(
            "skipping upstream DuckLake rewrite-inlined-file-deletes oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows =
        datafusion_rewrite_inlined_file_deletes_rows(fixture.catalog_path()).await;
    let mut duckdb_rows = fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.t");
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_delete_file WHERE end_snapshot IS NULL",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_data_file WHERE end_snapshot IS NULL",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_inlined_delete_1",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_data_file \
         WHERE begin_snapshot = (SELECT MAX(snapshot_id) FROM __ducklake_metadata_lake.ducklake_snapshot) \
           AND end_snapshot IS NULL",
    ));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_rewrite_inlined_file_deletes_add_files_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_rewrite_inlined_file_deletes_add_files() else {
        eprintln!(
            "skipping upstream DuckLake rewrite-inlined-file-deletes-add-files oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows =
        datafusion_rewrite_inlined_file_deletes_add_files_rows(fixture.catalog_path()).await;
    let mut duckdb_rows = fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.t");
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_data_file WHERE end_snapshot IS NULL",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_inlined_delete_1",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_data_file \
         WHERE begin_snapshot = (SELECT MAX(snapshot_id) FROM __ducklake_metadata_lake.ducklake_snapshot) \
           AND end_snapshot IS NULL",
    ));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn upstream_rewrite_concurrency_datafusion_write_duckdb_readback() {
    let Some(fixture) = DuckDbFixture::try_new_for_rewrite_concurrency() else {
        eprintln!(
            "skipping upstream DuckLake rewrite-concurrency oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let datafusion_rows = datafusion_rewrite_concurrency_rows(fixture.catalog_path()).await;
    let mut duckdb_rows =
        fixture.duckdb_query_sqllogic_rows("SELECT key, \"values\" FROM lake.test ORDER BY key");
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_data_file WHERE end_snapshot IS NOT NULL",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_data_file WHERE end_snapshot IS NULL",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) >= 1 FROM __ducklake_metadata_lake.ducklake_files_scheduled_for_deletion",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_delete_file WHERE end_snapshot IS NULL",
    ));

    assert_eq!(duckdb_rows, datafusion_rows);
}

#[tokio::test]
async fn duckdb_reads_datafusion_sqlite_merge_adjacent_compaction() {
    let Some(fixture) = DuckDbFixture::try_new(0) else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let datafusion_rows =
        datafusion_append_expire_and_compact_numbers(fixture.catalog_path()).await;
    let duckdb_rows = fixture.duckdb_query_rows("SELECT id, name FROM lake.numbers ORDER BY id");

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_reads_datafusion_sqlite_merge_adjacent_compaction_with_options() {
    let Some(fixture) = DuckDbFixture::try_new(0) else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let datafusion_rows =
        datafusion_append_expire_and_compact_numbers_with_options(fixture.catalog_path()).await;
    let duckdb_rows = fixture.duckdb_query_rows("SELECT id, name FROM lake.numbers ORDER BY id");

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_matches_datafusion_merge_adjacent_table_function_result_shape() {
    let Some(datafusion_fixture) =
        DuckDbFixture::try_new_for_merge_adjacent_table_function_result()
    else {
        eprintln!(
            "skipping DuckDB maintenance result oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };
    let Some(duckdb_fixture) = DuckDbFixture::try_new_for_merge_adjacent_table_function_result()
    else {
        eprintln!(
            "skipping DuckDB maintenance result oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let maintenance_sql = "SELECT schema_name, table_name, CAST(COUNT(*) AS BIGINT), \
                                  SUM(files_processed), SUM(files_created) \
                           FROM ducklake_merge_adjacent_files(\
                                  'lake', 'merge_ops', max_compacted_files => 2) \
                           GROUP BY schema_name, table_name";
    let mut datafusion_rows =
        datafusion_ducklake_sql_rows(&datafusion_fixture, maintenance_sql).await;
    datafusion_rows.extend(
        datafusion_catalog_query_rows(
            &datafusion_fixture,
            "SELECT COUNT(*), SUM(i) FROM lake.main.merge_ops",
        )
        .await,
    );

    let mut duckdb_rows = duckdb_fixture.duckdb_query_sqllogic_rows(maintenance_sql);
    duckdb_rows.extend(
        duckdb_fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*), SUM(i) FROM lake.merge_ops"),
    );

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_matches_datafusion_rewrite_table_function_no_replacement_result_shape() {
    let Some(datafusion_fixture) =
        DuckDbFixture::try_new_for_rewrite_no_replacement_table_function_result()
    else {
        eprintln!(
            "skipping DuckDB maintenance result oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };
    let Some(duckdb_fixture) =
        DuckDbFixture::try_new_for_rewrite_no_replacement_table_function_result()
    else {
        eprintln!(
            "skipping DuckDB maintenance result oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };

    let maintenance_sql = "SELECT COUNT(*), SUM(files_created) \
         FROM ducklake_rewrite_data_files('lake', 't', delete_threshold => 0)";
    let mut datafusion_rows =
        datafusion_ducklake_sql_rows(&datafusion_fixture, maintenance_sql).await;
    datafusion_rows.extend(
        datafusion_catalog_query_rows(&datafusion_fixture, "SELECT COUNT(*) FROM lake.main.t")
            .await,
    );

    let mut duckdb_rows = duckdb_fixture.duckdb_query_sqllogic_rows(maintenance_sql);
    duckdb_rows.extend(duckdb_fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.t"));

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_reads_datafusion_sqlite_cleanup_after_merge_adjacent_compaction() {
    let Some(fixture) = DuckDbFixture::try_new(0) else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let datafusion_rows =
        datafusion_append_expire_compact_and_cleanup_numbers(fixture.catalog_path()).await;
    let duckdb_rows = fixture.duckdb_query_rows("SELECT id, name FROM lake.numbers ORDER BY id");

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_reads_datafusion_sqlite_delete_file_merge_adjacent_cleanup() {
    let Some(fixture) = DuckDbFixture::try_new(0) else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let (datafusion_rows, snapshot_ids) =
        datafusion_delete_file_merge_cleanup_numbers(fixture.catalog_path()).await;
    let duckdb_rows = duckdb_delete_file_merge_cleanup_rows(&fixture, &snapshot_ids);

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_reads_datafusion_sqlite_inlined_delete_merge_adjacent_cleanup() {
    let Some(fixture) = DuckDbFixture::try_new(0) else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let (datafusion_rows, snapshot_ids) =
        datafusion_inlined_delete_merge_cleanup_numbers(fixture.catalog_path()).await;
    let duckdb_rows = duckdb_inlined_delete_merge_cleanup_rows(&fixture, &snapshot_ids);

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_reads_datafusion_sqlite_after_truncate_expire_cleanup() {
    let Some(fixture) = DuckDbFixture::try_new(0) else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let datafusion_rows = datafusion_truncate_expire_cleanup_numbers(fixture.catalog_path()).await;
    let duckdb_rows = fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.numbers");

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_reads_datafusion_sqlite_after_drop_table_expire_cleanup() {
    let Some(fixture) = DuckDbFixture::try_new(0) else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let datafusion_rows =
        datafusion_drop_table_expire_cleanup_numbers(fixture.catalog_path()).await;
    let duckdb_rows = duckdb_drop_table_cleanup_rows(&fixture);

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_reads_datafusion_sqlite_partial_merge_adjacent_compaction() {
    let Some(fixture) = DuckDbFixture::try_new(0) else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let (datafusion_rows, snapshot_ids) =
        datafusion_append_and_compact_partial_numbers(fixture.catalog_path()).await;
    let duckdb_rows = duckdb_partial_merge_adjacent_rows(&fixture, &snapshot_ids);

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_reads_datafusion_sqlite_partial_merge_adjacent_cleanup() {
    let Some(fixture) = DuckDbFixture::try_new(0) else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let (datafusion_rows, snapshot_ids) =
        datafusion_append_compact_cleanup_partial_numbers(fixture.catalog_path()).await;
    let duckdb_rows = duckdb_partial_merge_adjacent_rows(&fixture, &snapshot_ids);

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_reads_datafusion_sqlite_partial_rewrite_data_files() {
    let Some(fixture) = DuckDbFixture::try_new(0) else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let (datafusion_rows, snapshot_ids) =
        datafusion_compact_delete_and_rewrite_partial_numbers(fixture.catalog_path()).await;
    let duckdb_rows = duckdb_partial_rewrite_data_files_rows(&fixture, &snapshot_ids);

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_reads_datafusion_sqlite_after_partial_rewrite_expire_cleanup() {
    let Some(fixture) = DuckDbFixture::try_new(0) else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let datafusion_rows =
        datafusion_partial_rewrite_expire_cleanup_numbers(fixture.catalog_path()).await;
    let duckdb_rows = duckdb_partial_rewrite_cleanup_rows(&fixture);

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_reads_datafusion_sqlite_fully_deleted_rewrite_data_files() {
    let Some(fixture) = DuckDbFixture::try_new(0) else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let (datafusion_rows, snapshot_ids) =
        datafusion_delete_all_and_rewrite_numbers(fixture.catalog_path()).await;
    let duckdb_rows = duckdb_fully_deleted_rewrite_data_files_rows(&fixture, &snapshot_ids);

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_reads_datafusion_sqlite_after_fully_deleted_rewrite_expire_cleanup() {
    let Some(fixture) = DuckDbFixture::try_new(0) else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let datafusion_rows =
        datafusion_rewrite_fully_deleted_file_expire_cleanup_numbers(fixture.catalog_path()).await;
    let duckdb_rows = duckdb_fully_deleted_rewrite_cleanup_rows(&fixture);

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_reads_datafusion_sqlite_partitioned_rewrite_expire_merge_cleanup() {
    let Some(fixture) = DuckDbFixture::try_new_for_rewrite_partitioning() else {
        eprintln!(
            "skipping DuckDB partitioned maintenance oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    };
    // The test counts the files that small writes create.
    fixture.persist_data_inlining_row_limit(0).unwrap();

    let datafusion_rows =
        datafusion_partitioned_rewrite_expire_merge_cleanup_rows(fixture.catalog_path()).await;
    let duckdb_rows = duckdb_partitioned_rewrite_expire_merge_cleanup_rows(&fixture);

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_view_sqlite_fixture_matches_datafusion_catalog_provider() {
    let Some(fixture) = DuckDbFixture::try_new_with_view() else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let duckdb_rows = fixture.duckdb_query_rows("SELECT id, name FROM lake.v_names ORDER BY id");
    let datafusion_rows = datafusion_query_named_view_rows(fixture.catalog_path(), "v_names").await;
    assert_eq!(datafusion_rows, duckdb_rows);

    let duckdb_rows = fixture.duckdb_query_rows("SELECT id, name FROM lake.v_pinned ORDER BY id");
    let datafusion_rows =
        datafusion_query_named_view_rows(fixture.catalog_path(), "v_pinned").await;
    assert_eq!(datafusion_rows, duckdb_rows);

    let duckdb_rows =
        fixture.duckdb_query_rows("SELECT id, name FROM lake.v_timestamp ORDER BY id");
    let datafusion_rows =
        datafusion_query_named_view_rows(fixture.catalog_path(), "v_timestamp").await;
    assert_eq!(datafusion_rows, duckdb_rows);

    let duckdb_rows =
        fixture.duckdb_query_i32_rows("SELECT ident FROM lake.v_alias ORDER BY ident");
    let datafusion_rows =
        datafusion_query_named_view_i32_rows(fixture.catalog_path(), "v_alias", "ident").await;
    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_reads_datafusion_sqlite_delete() {
    let Some(fixture) = DuckDbFixture::try_new(0) else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let datafusion_rows = datafusion_delete_number(fixture.catalog_path()).await;
    let duckdb_rows = fixture.duckdb_query_rows("SELECT id, name FROM lake.numbers ORDER BY id");

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_reads_datafusion_sqlite_delete_with_deletion_vectors_enabled() {
    let Some(fixture) = DuckDbFixture::try_new_with_deletion_vectors_enabled() else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let datafusion_rows = datafusion_delete_number(fixture.catalog_path()).await;
    let duckdb_rows = fixture.duckdb_query_rows("SELECT id, name FROM lake.numbers ORDER BY id");

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_reads_datafusion_sqlite_update_with_deletion_vectors_enabled() {
    let Some(fixture) = DuckDbFixture::try_new_with_deletion_vectors_enabled() else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let datafusion_rows = datafusion_update_number(fixture.catalog_path()).await;
    let duckdb_rows = fixture.duckdb_query_rows("SELECT id, name FROM lake.numbers ORDER BY id");

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_reads_datafusion_sqlite_update() {
    let Some(fixture) = DuckDbFixture::try_new(0) else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let datafusion_rows = datafusion_update_number(fixture.catalog_path()).await;
    let duckdb_rows = fixture.duckdb_query_rows("SELECT id, name FROM lake.numbers ORDER BY id");

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_reads_datafusion_sqlite_expression_update() {
    let Some(fixture) = DuckDbFixture::try_new(0) else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let datafusion_rows = datafusion_update_number_expressions(fixture.catalog_path()).await;
    let duckdb_rows = fixture.duckdb_query_rows("SELECT id, name FROM lake.numbers ORDER BY id");

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_reads_datafusion_sqlite_delete_after_existing_delete() {
    let Some(fixture) = DuckDbFixture::try_new_with_delete(0) else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let datafusion_rows = datafusion_delete_after_existing_delete(fixture.catalog_path()).await;
    let duckdb_rows = fixture.duckdb_query_rows("SELECT id, name FROM lake.numbers ORDER BY id");

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_reads_datafusion_sqlite_update_after_existing_delete() {
    let Some(fixture) = DuckDbFixture::try_new_with_delete(0) else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let datafusion_rows = datafusion_update_after_existing_delete(fixture.catalog_path()).await;
    let duckdb_rows = fixture.duckdb_query_rows("SELECT id, name FROM lake.numbers ORDER BY id");

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_reads_datafusion_sqlite_delete_after_existing_inlined_file_delete() {
    let Some(fixture) = DuckDbFixture::try_new_with_inlined_file_delete() else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let datafusion_rows = datafusion_delete_after_existing_delete(fixture.catalog_path()).await;
    let duckdb_rows = fixture.duckdb_query_rows("SELECT id, name FROM lake.numbers ORDER BY id");

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_reads_datafusion_sqlite_update_after_existing_inlined_file_delete() {
    let Some(fixture) = DuckDbFixture::try_new_with_inlined_file_delete() else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let datafusion_rows = datafusion_update_after_existing_delete(fixture.catalog_path()).await;
    let duckdb_rows = fixture.duckdb_query_rows("SELECT id, name FROM lake.numbers ORDER BY id");

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_reads_datafusion_sqlite_delete_after_existing_deletion_vector() {
    let Some(fixture) = DuckDbFixture::try_new_with_deletion_vector() else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let datafusion_rows = datafusion_delete_dv_row(fixture.catalog_path()).await;
    let duckdb_rows = fixture.duckdb_query_rows("SELECT id, name FROM lake.dv ORDER BY id");

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_reads_datafusion_sqlite_update_after_existing_deletion_vector() {
    let Some(fixture) = DuckDbFixture::try_new_with_deletion_vector() else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let datafusion_rows = datafusion_update_dv_row(fixture.catalog_path()).await;
    let duckdb_rows = fixture.duckdb_query_rows("SELECT id, name FROM lake.dv ORDER BY id");

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_reads_datafusion_sqlite_delete_from_partial_file() {
    let Some(fixture) = DuckDbFixture::try_new_with_partial_file() else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let datafusion_rows = datafusion_delete_partial_row(fixture.catalog_path()).await;
    let duckdb_rows = fixture.duckdb_query_i32_rows("SELECT i FROM lake.partial ORDER BY i");

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_reads_datafusion_sqlite_truncate_partial_file() {
    let Some(fixture) = DuckDbFixture::try_new_with_partial_file() else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let (latest_rows, before_rows, before_snapshot) =
        datafusion_truncate_partial_file(fixture.catalog_path()).await;
    let duckdb_latest_rows = fixture.duckdb_query_i32_rows("SELECT i FROM lake.partial ORDER BY i");
    let duckdb_before_rows = fixture.duckdb_query_i32_rows(&format!(
        "SELECT i FROM lake.partial AT (VERSION => {before_snapshot}) ORDER BY i"
    ));

    assert_eq!(latest_rows, duckdb_latest_rows);
    assert_eq!(before_rows, duckdb_before_rows);
}

#[tokio::test]
async fn duckdb_reads_datafusion_sqlite_update_from_partial_file() {
    let Some(fixture) = DuckDbFixture::try_new_with_partial_file() else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let datafusion_rows = datafusion_update_partial_row(fixture.catalog_path()).await;
    let duckdb_rows = fixture.duckdb_query_i32_rows("SELECT i FROM lake.partial ORDER BY i");

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_inlined_sqlite_fixture_matches_datafusion() {
    let Some(fixture) = DuckDbFixture::try_new(1_000) else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let duckdb_rows = fixture.duckdb_query_rows("SELECT id, name FROM lake.numbers ORDER BY id");
    let datafusion_rows = datafusion_query_rows(fixture.catalog_path()).await;

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_inlined_delete_sqlite_fixture_matches_datafusion() {
    let Some(fixture) = DuckDbFixture::try_new_with_delete(1_000) else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let duckdb_rows = fixture.duckdb_query_rows("SELECT id, name FROM lake.numbers ORDER BY id");
    let datafusion_rows = datafusion_query_rows(fixture.catalog_path()).await;

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_inlined_file_delete_sqlite_fixture_matches_datafusion() {
    let Some(fixture) = DuckDbFixture::try_new_with_inlined_file_delete() else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let duckdb_rows = fixture.duckdb_query_rows("SELECT id, name FROM lake.numbers ORDER BY id");
    let datafusion_rows = datafusion_query_rows(fixture.catalog_path()).await;

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_inlined_nested_sqlite_fixture_matches_datafusion() {
    let Some(fixture) = DuckDbFixture::try_new_with_inlined_nested_values() else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let duckdb_struct_rows = fixture.duckdb_query_i32_i32_string_rows(
        "SELECT id, s.a, s.b FROM lake.inline_nested ORDER BY id",
    );
    let datafusion_struct_rows =
        datafusion_query_inlined_nested_struct_rows(fixture.catalog_path()).await;
    assert_eq!(datafusion_struct_rows, duckdb_struct_rows);

    let duckdb_list_rows = fixture.duckdb_query_i32_i32_rows(
        "SELECT id, x FROM lake.inline_nested, UNNEST(xs) AS t(x) ORDER BY id, x",
    );
    let datafusion_list_rows =
        datafusion_query_inlined_nested_list_rows(fixture.catalog_path()).await;
    assert_eq!(datafusion_list_rows, duckdb_list_rows);

    let duckdb_map_rows = fixture.duckdb_query_i32_string_i32_rows(
        "SELECT id, entry.key, entry.value FROM lake.inline_nested, UNNEST(map_entries(attrs)) AS t(entry) ORDER BY id, entry.key",
    );
    let datafusion_map_rows =
        datafusion_query_inlined_nested_map_rows(fixture.catalog_path()).await;
    assert_eq!(datafusion_map_rows, duckdb_map_rows);
}

#[tokio::test]
async fn duckdb_parquet_delete_sqlite_fixture_matches_datafusion() {
    let Some(fixture) = DuckDbFixture::try_new_with_delete(0) else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let duckdb_rows = fixture.duckdb_query_rows("SELECT id, name FROM lake.numbers ORDER BY id");
    let datafusion_rows = datafusion_query_rows(fixture.catalog_path()).await;

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_deletion_vector_sqlite_fixture_matches_datafusion() {
    let Some(fixture) = DuckDbFixture::try_new_with_deletion_vector() else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let duckdb_rows = fixture.duckdb_query_rows("SELECT id, name FROM lake.dv ORDER BY id");
    let datafusion_rows = datafusion_query_dv_rows(fixture.catalog_path()).await;

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_delete_after_schema_evolution_sqlite_fixture_matches_datafusion() {
    let Some(fixture) = DuckDbFixture::try_new_with_delete_after_schema_evolution() else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let duckdb_rows =
        fixture.duckdb_query_rows("SELECT ident, note FROM lake.del_evo ORDER BY ident");
    let datafusion_rows = datafusion_query_del_evo_rows(fixture.catalog_path()).await;

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_schema_evolution_sqlite_fixture_matches_datafusion() {
    let Some(fixture) = DuckDbFixture::try_new_with_schema_evolution() else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let duckdb_rows =
        fixture.duckdb_query_rows("SELECT ident, note FROM lake.evolved ORDER BY ident");
    let datafusion_rows = datafusion_query_evolved_rows(fixture.catalog_path()).await;

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_partial_file_schema_evolution_sqlite_fixture_matches_datafusion() {
    let Some(fixture) = DuckDbFixture::try_new_with_partial_file_schema_evolution() else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let duckdb_rows =
        fixture.duckdb_query_rows("SELECT ident, note FROM lake.partial_evo ORDER BY ident");
    let datafusion_rows = datafusion_query_partial_evo_rows(fixture.catalog_path()).await;

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_type_promotion_sqlite_fixture_matches_datafusion() {
    let Some(fixture) = DuckDbFixture::try_new_with_type_promotion() else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let duckdb_rows = fixture.duckdb_query_i64_rows("SELECT id FROM lake.promoted ORDER BY id");
    let datafusion_rows = datafusion_query_promoted_rows(fixture.catalog_path()).await;

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_type_promotion_matrix_sqlite_fixture_matches_datafusion() {
    let Some(fixture) = DuckDbFixture::try_new_with_type_promotion_matrix() else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let query = promotion_matrix_query("lake.promotion_matrix");
    let duckdb_rows = fixture.duckdb_query_promotion_matrix_rows(&query);
    let datafusion_rows = datafusion_query_promotion_matrix_rows(fixture.catalog_path()).await;

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_produced_illegal_type_mismatch_fails_closed() {
    let Some(fixture) = DuckDbFixture::try_new_with_illegal_type_mismatch() else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let err = datafusion_query_illegal_mismatch_error(fixture.catalog_path()).await;
    assert!(err.contains("not a legal promotion"), "{err}");
}

#[tokio::test]
async fn duckdb_added_external_files_name_mapping_sqlite_fixture_matches_datafusion() {
    let Some(fixture) = DuckDbFixture::try_new_with_added_external_files_name_mapping() else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let duckdb_rows =
        fixture.duckdb_query_rows("SELECT ident, label FROM lake.external_mapped ORDER BY ident");
    let datafusion_rows = datafusion_query_external_mapped_rows(fixture.catalog_path()).await;

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_added_external_nested_files_name_mapping_sqlite_fixture_matches_datafusion() {
    let Some(fixture) = DuckDbFixture::try_new_with_added_external_nested_files_name_mapping()
    else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let duckdb_struct_rows = fixture.duckdb_query_i32_i32_i32_rows(
        "SELECT id, s.renamed, s.c FROM lake.external_nested ORDER BY id",
    );
    let datafusion_struct_rows =
        datafusion_query_external_nested_struct_rows(fixture.catalog_path()).await;
    assert_eq!(datafusion_struct_rows, duckdb_struct_rows);

    let duckdb_list_rows = fixture.duckdb_query_i32_i32_i32_rows(
        "SELECT id, item.renamed, item.b FROM lake.external_nested, UNNEST(items) AS t(item) ORDER BY id, item.renamed",
    );
    let datafusion_list_rows =
        datafusion_query_external_nested_list_rows(fixture.catalog_path()).await;
    assert_eq!(datafusion_list_rows, duckdb_list_rows);

    let duckdb_map_rows = fixture.duckdb_query_i32_string_i32_i32_rows(
        "SELECT id, entry.key, entry.value.renamed, entry.value.b FROM lake.external_nested, UNNEST(map_entries(attrs)) AS t(entry) ORDER BY id, entry.key",
    );
    let datafusion_map_rows =
        datafusion_query_external_nested_map_rows(fixture.catalog_path()).await;
    assert_eq!(datafusion_map_rows, duckdb_map_rows);
}

#[tokio::test]
async fn duckdb_nested_struct_evolution_sqlite_fixture_matches_datafusion() {
    let Some(fixture) = DuckDbFixture::try_new_with_nested_struct_evolution() else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let duckdb_rows = fixture
        .duckdb_query_i32_i32_rows("SELECT s.renamed, s.b FROM lake.nested ORDER BY s.renamed");
    let datafusion_rows = datafusion_query_nested_rows(fixture.catalog_path()).await;

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_nested_list_evolution_sqlite_fixture_matches_datafusion() {
    let Some(fixture) = DuckDbFixture::try_new_with_nested_list_evolution() else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let duckdb_rows = fixture.duckdb_query_i32_i32_rows(
        "SELECT item.renamed, item.b FROM lake.listed, UNNEST(items) AS t(item) ORDER BY item.renamed",
    );
    let datafusion_rows = datafusion_query_list_rows(fixture.catalog_path()).await;

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_nested_map_evolution_sqlite_fixture_matches_datafusion() {
    let Some(fixture) = DuckDbFixture::try_new_with_nested_map_evolution() else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let duckdb_rows = fixture.duckdb_query_string_i32_i32_rows(
        "SELECT entry.key, entry.value.renamed, entry.value.b FROM lake.mapped, UNNEST(map_entries(attrs)) AS t(entry) ORDER BY entry.key",
    );
    let datafusion_rows = datafusion_query_map_rows(fixture.catalog_path()).await;

    assert_eq!(datafusion_rows, duckdb_rows);
}

#[tokio::test]
async fn duckdb_partial_file_time_travel_sqlite_fixture_matches_datafusion() {
    let Some(fixture) = DuckDbFixture::try_new_with_partial_file() else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let cases = [
        (
            "SELECT i FROM lake.partial AT (VERSION => 2) ORDER BY i",
            Some(SnapshotSelector::Version(SnapshotId(2))),
        ),
        (
            "SELECT i FROM lake.partial AT (VERSION => 3) ORDER BY i",
            Some(SnapshotSelector::Version(SnapshotId(3))),
        ),
        ("SELECT i FROM lake.partial ORDER BY i", None),
    ];
    for (duckdb_sql, selector) in cases {
        let duckdb_rows = fixture.duckdb_query_i32_rows(duckdb_sql);
        let datafusion_rows = datafusion_query_partial_rows(fixture.catalog_path(), selector).await;

        assert_eq!(datafusion_rows, duckdb_rows, "query: {duckdb_sql}");
    }
}

#[tokio::test]
async fn duckdb_delete_from_partial_file_sqlite_fixture_matches_datafusion() {
    let Some(fixture) = DuckDbFixture::try_new_with_delete_from_partial_file() else {
        eprintln!("skipping DuckDB oracle test: duckdb CLI or ducklake extension is unavailable");
        return;
    };

    let cases = [
        (
            "SELECT i FROM lake.partial_delete AT (VERSION => 3) ORDER BY i",
            Some(SnapshotSelector::Version(SnapshotId(3))),
        ),
        ("SELECT i FROM lake.partial_delete ORDER BY i", None),
    ];
    for (duckdb_sql, selector) in cases {
        let duckdb_rows = fixture.duckdb_query_i32_rows(duckdb_sql);
        let datafusion_rows =
            datafusion_query_partial_delete_rows(fixture.catalog_path(), selector).await;

        assert_eq!(datafusion_rows, duckdb_rows, "query: {duckdb_sql}");
    }
}

struct DuckDbFixture {
    _tmp: TempDir,
    catalog_path: std::path::PathBuf,
    data_path: std::path::PathBuf,
}

struct UpstreamSqllogicFixture {
    _tmp: TempDir,
    catalog_path: std::path::PathBuf,
    data_path: std::path::PathBuf,
}

#[derive(Debug)]
enum SqllogicBlock {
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

struct UpstreamProviderReadCase {
    block_index: usize,
    line: usize,
    source_sql: String,
    datafusion_sql: String,
    table_registrations: Vec<UpstreamTableRegistration>,
    expected_rows: Vec<Vec<String>>,
    expected_via_duckdb: bool,
    rowsort: bool,
    order_by_all_limit: Option<usize>,
}

struct UpstreamCatalogProviderCase {
    block_index: usize,
    line: usize,
    source_sql: String,
    datafusion_sql: String,
    catalog_aliases: Vec<UpstreamCatalogAlias>,
    expected_rows: Vec<Vec<String>>,
    expected_via_duckdb: bool,
    rowsort: bool,
}

struct UpstreamCatalogProviderRewrite {
    sql: String,
    extra_catalog_aliases: Vec<UpstreamCatalogAlias>,
}

#[derive(Clone, Copy, Default)]
struct UpstreamProviderReadOptions {
    allow_virtual_columns: bool,
    rewrite_virtual_column_wildcard: bool,
}

#[derive(Clone)]
struct UpstreamTableRegistration {
    registration_name: String,
    catalog_suffix: String,
    schema_name: String,
    table_name: String,
    snapshot: Option<SnapshotSelector>,
    include_virtual_columns: bool,
}

#[derive(Clone)]
struct UpstreamCatalogAlias {
    alias: String,
    catalog_suffix: String,
    snapshot: Option<SnapshotSelector>,
}

#[cfg(feature = "object-store-s3")]
struct DuckDbMinioTestConfig {
    endpoint: String,
    bucket: String,
    access_key_id: String,
    secret_access_key: String,
    region: String,
}

#[cfg(feature = "object-store-s3")]
impl DuckDbMinioTestConfig {
    fn from_env() -> Option<Self> {
        let endpoint = std::env::var("DUCKLAKE_S3_TEST_ENDPOINT").ok()?;
        Some(Self {
            endpoint,
            bucket: std::env::var("DUCKLAKE_S3_TEST_BUCKET").unwrap_or_else(|_| "mybucket".into()),
            access_key_id: std::env::var("DUCKLAKE_S3_TEST_ACCESS_KEY_ID")
                .unwrap_or_else(|_| "admin".into()),
            secret_access_key: std::env::var("DUCKLAKE_S3_TEST_SECRET_ACCESS_KEY")
                .unwrap_or_else(|_| "password".into()),
            region: std::env::var("DUCKLAKE_S3_TEST_REGION").unwrap_or_else(|_| "us-east-1".into()),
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

    fn duckdb_settings_sql(&self) -> String {
        let (endpoint, use_ssl) = if let Some(endpoint) = self.endpoint.strip_prefix("http://") {
            (endpoint, false)
        } else if let Some(endpoint) = self.endpoint.strip_prefix("https://") {
            (endpoint, true)
        } else {
            (self.endpoint.as_str(), false)
        };
        // DuckDB 2.0 deprecates the `s3_*` settings and warns on stdout for
        // each. The secret prints one `true` row, so query output is read
        // from a file.
        format!(
            "INSTALL httpfs; \
             LOAD httpfs; \
             CREATE OR REPLACE TEMPORARY SECRET ducklake_test_s3 (\
             TYPE s3, ENDPOINT '{}', KEY_ID '{}', SECRET '{}', REGION '{}', \
             USE_SSL {}, URL_STYLE 'path');",
            escape_sql_literal(endpoint),
            escape_sql_literal(&self.access_key_id),
            escape_sql_literal(&self.secret_access_key),
            escape_sql_literal(&self.region),
            if use_ssl { "true" } else { "false" },
        )
    }
}

#[cfg(feature = "object-store-s3")]
struct DuckDbS3Fixture {
    _tmp: TempDir,
    catalog_path: std::path::PathBuf,
    data_path: String,
    prefix: String,
}

#[cfg(feature = "object-store-s3")]
impl DuckDbS3Fixture {
    fn try_new(minio: &DuckDbMinioTestConfig) -> Option<Self> {
        Self::try_new_inner(minio, false)
    }

    fn try_new_with_delete(minio: &DuckDbMinioTestConfig) -> Option<Self> {
        Self::try_new_inner(minio, true)
    }

    fn try_new_with_schema_evolution(minio: &DuckDbMinioTestConfig) -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let prefix = format!(
            "datafusion-ducklake-provider/duckdb-oracle/{}/{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .ok()?
                .as_nanos()
        );
        let data_path = format!("s3://{}/{prefix}/", minio.bucket);
        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
            prefix,
        };

        let sql = format!(
            "{} \
             INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.s3_evolved(id INTEGER); \
             INSERT INTO lake.s3_evolved VALUES (1), (2); \
             ALTER TABLE lake.s3_evolved ADD COLUMN note VARCHAR DEFAULT 'n/a'; \
             ALTER TABLE lake.s3_evolved RENAME COLUMN id TO ident;",
            minio.duckdb_settings_sql(),
            escape_sql_path(&fixture.catalog_path),
            escape_sql_literal(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        fixture.persist_data_inlining_row_limit(0)?;
        Some(fixture)
    }

    fn try_new_inner(minio: &DuckDbMinioTestConfig, delete_row: bool) -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let prefix = format!(
            "datafusion-ducklake-provider/duckdb-oracle/{}/{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .ok()?
                .as_nanos()
        );
        let data_path = format!("s3://{}/{prefix}/", minio.bucket);
        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
            prefix,
        };

        let mut sql = format!(
            "{} \
             INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.s3_numbers(id INTEGER, name VARCHAR); \
             INSERT INTO lake.s3_numbers VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma');",
            minio.duckdb_settings_sql(),
            escape_sql_path(&fixture.catalog_path),
            escape_sql_literal(&fixture.data_path),
        );
        if delete_row {
            sql.push_str("DELETE FROM lake.s3_numbers WHERE id = 2;");
        }
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn persist_data_inlining_row_limit(&self, limit: u64) -> Option<()> {
        let conn = Connection::open(&self.catalog_path).ok()?;
        conn.execute(
            "DELETE FROM ducklake_metadata \
             WHERE key = 'data_inlining_row_limit' AND scope IS NULL AND scope_id IS NULL",
            [],
        )
        .ok()?;
        conn.execute(
            "INSERT INTO ducklake_metadata VALUES ('data_inlining_row_limit', ?1, NULL, NULL)",
            params![limit.to_string()],
        )
        .ok()?;
        Some(())
    }

    fn duckdb_query_rows(&self, minio: &DuckDbMinioTestConfig, query: &str) -> Vec<(i32, String)> {
        let output_path = self._tmp.path().join(format!(
            "duckdb-s3-rows-{}-{}.csv",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("system time should be after Unix epoch")
                .as_nanos()
        ));
        let sql = format!(
            "{} \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}'); \
             COPY ({query}) TO '{}' (FORMAT CSV, HEADER false);",
            minio.duckdb_settings_sql(),
            escape_sql_path(&self.catalog_path),
            escape_sql_literal(&self.data_path),
            escape_sql_path(&output_path),
        );
        self.run_duckdb(&sql)
            .expect("DuckDB S3 oracle query should succeed after fixture creation");
        let output =
            fs::read_to_string(&output_path).expect("DuckDB S3 oracle output should be readable");
        let _ = fs::remove_file(&output_path);
        parse_csv_rows(&output)
    }

    fn duckdb_query_sqllogic_rows(
        &self,
        minio: &DuckDbMinioTestConfig,
        query: &str,
    ) -> Vec<Vec<String>> {
        let query = duckdb_copy_query_body(query);
        let output_path = self._tmp.path().join(format!(
            "duckdb-s3-query-{}-{}.tsv",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("system time should be after Unix epoch")
                .as_nanos()
        ));
        let sql = format!(
            "{} \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}'); \
             COPY ({query}) TO '{}' (FORMAT CSV, HEADER false, DELIMITER '\t', NULL 'NULL');",
            minio.duckdb_settings_sql(),
            escape_sql_path(&self.catalog_path),
            escape_sql_literal(&self.data_path),
            escape_sql_path(&output_path),
        );
        run_duckdb_script(&sql)
            .expect("DuckDB S3 oracle query should succeed after fixture creation");
        let output = fs::read_to_string(&output_path)
            .expect("DuckDB S3 oracle temp output should be readable");
        let _ = fs::remove_file(&output_path);
        parse_duckdb_tsv_rows(&output)
    }

    async fn cleanup(&self, minio: &DuckDbMinioTestConfig) {
        let store_url = minio.store_url();
        let Ok(object_store_url) = ObjectStoreUrl::parse(&store_url) else {
            return;
        };
        let store_options = minio.object_store_options();
        let Ok((store, object_path)) = parse_url_opts(
            object_store_url.as_ref(),
            store_options
                .iter()
                .map(|(key, value)| (key.as_str(), value.as_str())),
        ) else {
            return;
        };
        if !object_path.as_ref().is_empty() {
            return;
        }
        let prefix = ObjectStorePath::from(format!("{}/", self.prefix));
        delete_object_store_prefix(store.as_ref(), &prefix).await;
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
}

impl UpstreamSqllogicFixture {
    fn try_new(statements: &[String]) -> Result<Self, String> {
        let tmp = TempDir::new().map_err(|err| err.to_string())?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().to_path_buf();
        let mut fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let mut sql = String::from("INSTALL ducklake; LOAD ducklake; SET timezone = 'UTC';");
        for statement in statements {
            sql.push_str(&fixture.substitute_sql(statement));
            if !statement.trim_end().ends_with(';') {
                sql.push(';');
            }
            sql.push('\n');
        }
        run_duckdb_script(&sql)?;
        if let Some(catalog_path) =
            find_upstream_default_catalog_path(fixture._tmp.path(), &fixture.catalog_path)?
        {
            fixture.catalog_path = catalog_path;
        }
        Ok(fixture)
    }

    async fn datafusion_query_rows(
        &self,
        sql: &str,
        table_registrations: &[UpstreamTableRegistration],
    ) -> Vec<Vec<String>> {
        let ctx = SessionContext::new();
        register_upstream_oracle_udfs(&ctx);
        let virtual_table_columns = self
            .register_datafusion_ducklake_tables(&ctx, table_registrations)
            .await;

        let sql = rewrite_virtual_column_wildcard_projection(sql, &virtual_table_columns);
        let batches = ctx.sql(&sql).await.unwrap().collect().await.unwrap();
        record_batches_to_sqllogic_rows(&batches)
    }

    async fn datafusion_query_rows_with_filter_stress_reference(
        &self,
        sql: &str,
        table_registrations: &[UpstreamTableRegistration],
    ) -> Vec<Vec<String>> {
        let ctx = SessionContext::new();
        register_upstream_oracle_udfs(&ctx);
        register_filter_stress_events_ref(&ctx);
        let virtual_table_columns = self
            .register_datafusion_ducklake_tables(&ctx, table_registrations)
            .await;

        let sql = rewrite_virtual_column_wildcard_projection(sql, &virtual_table_columns);
        let batches = ctx
            .sql(&sql)
            .await
            .unwrap_or_else(|err| panic!("failed to plan filter-stress SQL:\n{sql}\n{err}"))
            .collect()
            .await
            .unwrap_or_else(|err| panic!("failed to execute filter-stress SQL:\n{sql}\n{err}"));
        record_batches_to_sqllogic_rows(&batches)
    }

    async fn register_datafusion_ducklake_tables(
        &self,
        ctx: &SessionContext,
        table_registrations: &[UpstreamTableRegistration],
    ) -> Vec<(String, Vec<String>)> {
        let mut virtual_table_columns = Vec::new();
        for registration in table_registrations {
            let catalog_path = self.catalog_path_for_suffix(&registration.catalog_suffix);
            let backend = Arc::new(SqliteCatalog::new(catalog_path));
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
                && let Some(columns) = physical_columns_from_virtual_schema(&table.schema())
            {
                virtual_table_columns.push((registration.registration_name.clone(), columns));
            }
            ctx.register_table(&registration.registration_name, Arc::new(table))
                .unwrap();
        }
        virtual_table_columns
    }

    async fn datafusion_catalog_provider_query_rows(
        &self,
        sql: &str,
        catalog_aliases: &[UpstreamCatalogAlias],
    ) -> Vec<Vec<String>> {
        let ctx =
            SessionContext::new_with_config(SessionConfig::new().with_information_schema(true));
        register_upstream_oracle_udfs(&ctx);

        for alias in catalog_aliases {
            let catalog_path = self.catalog_path_for_suffix(&alias.catalog_suffix);
            let backend = Arc::new(SqliteCatalog::new(catalog_path));
            if let Some(snapshot) = alias.snapshot {
                register_ducklake_catalog_at_snapshot(&ctx, &alias.alias, backend, snapshot)
                    .await
                    .unwrap();
            } else {
                register_ducklake_catalog(&ctx, &alias.alias, backend)
                    .await
                    .unwrap();
            }
        }

        let batches = ctx
            .sql(sql)
            .await
            .unwrap_or_else(|err| panic!("failed to plan catalog-provider SQL:\n{sql}\n{err}"))
            .collect()
            .await
            .unwrap_or_else(|err| panic!("failed to execute catalog-provider SQL:\n{sql}\n{err}"));
        record_batches_to_sqllogic_rows(&batches)
    }

    fn catalog_path_for_suffix(&self, suffix: &str) -> std::path::PathBuf {
        if suffix.is_empty() {
            return self.catalog_path.clone();
        }
        if let Some(relative) = suffix.strip_prefix("__TEST_DIR__/") {
            return self._tmp.path().join(relative);
        }
        let mut path = self.catalog_path.as_os_str().to_os_string();
        path.push(suffix);
        path.into()
    }

    fn substitute_sql(&self, sql: &str) -> String {
        sql.replace(
            "${DUCKLAKE_CONNECTION}",
            &format!("sqlite:{}", escape_sql_path(&self.catalog_path)),
        )
        .replace(
            "{DUCKLAKE_CONNECTION}",
            &format!("sqlite:{}", escape_sql_path(&self.catalog_path)),
        )
        .replace("ducklake:__TEST_DIR__/", "ducklake:sqlite:__TEST_DIR__/")
        .replace("${DATA_PATH}", &escape_sql_path(&self.data_path))
        .replace("{DATA_PATH}", &escape_sql_path(&self.data_path))
        .replace("__TEST_DIR__", &escape_sql_path(&self.data_path))
        .replace("{TEST_DIR}", &escape_sql_path(&self.data_path))
        .replace("data/parquet/", &upstream_data_parquet_sql_prefix())
    }
}

fn register_upstream_oracle_udfs(ctx: &SessionContext) {
    ctx.register_udf(create_udf(
        "uuid_extract_version",
        vec![DataType::FixedSizeBinary(16)],
        DataType::Int32,
        Volatility::Immutable,
        Arc::new(upstream_uuid_extract_version),
    ));
}

fn register_filter_stress_events_ref(ctx: &SessionContext) {
    const ROW_COUNT: i32 = 110_000;
    const DATE_2020_01_01_DAYS_SINCE_EPOCH: i32 = 18_262;

    let schema = Arc::new(Schema::new(vec![
        Field::new("i", DataType::Int32, false),
        Field::new("g", DataType::Int32, false),
        Field::new("maybe_null", DataType::Int32, true),
        Field::new("d", DataType::Date32, false),
        Field::new("s", DataType::Utf8, false),
    ]));
    let values = 0..ROW_COUNT;
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int32Array::from_iter_values(values.clone())),
            Arc::new(Int32Array::from_iter_values(values.clone().map(|i| i % 10))),
            Arc::new(Int32Array::from(
                values
                    .clone()
                    .map(|i| if i % 7 == 0 { None } else { Some(i) })
                    .collect::<Vec<_>>(),
            )),
            Arc::new(Date32Array::from_iter_values(
                values.clone().map(|i| DATE_2020_01_01_DAYS_SINCE_EPOCH + i),
            )),
            Arc::new(StringArray::from_iter_values(
                values.map(|i| format!("{i:06}")),
            )),
        ],
    )
    .unwrap();
    let table = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
    ctx.register_table("events_ref", Arc::new(table)).unwrap();
}

fn upstream_uuid_extract_version(args: &[ColumnarValue]) -> DataFusionResult<ColumnarValue> {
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

fn duckdb_sqllogic_rows_after_replay(
    statements: &[String],
    query: &str,
) -> Result<Vec<Vec<String>>, String> {
    let tmp = TempDir::new().map_err(|err| err.to_string())?;
    let catalog_path = tmp.path().join("metadata.sqlite");
    let data_path = tmp.path().to_path_buf();
    let fixture = UpstreamSqllogicFixture {
        _tmp: tmp,
        catalog_path,
        data_path,
    };

    let mut sql = String::from("INSTALL ducklake; LOAD ducklake; SET timezone = 'UTC';");
    for statement in statements {
        sql.push_str(&fixture.substitute_sql(statement));
        if !statement.trim_end().ends_with(';') {
            sql.push(';');
        }
        sql.push('\n');
    }
    let query = duckdb_copy_query_body(&fixture.substitute_sql(query));
    let output_path = fixture._tmp.path().join("duckdb_expected.tsv");
    let output_path_sql = escape_sql_path(&output_path);
    sql.push_str(&duckdb_copy_to_tsv_sql(&query, &output_path_sql));
    run_duckdb_script(&sql)?;
    fs::read_to_string(&output_path)
        .map(|output| parse_duckdb_tsv_rows(&output))
        .map_err(|err| err.to_string())
}

fn duckdb_copy_query_body(query: &str) -> String {
    let trimmed = query.trim().trim_end_matches(';').trim();
    if trimmed.to_ascii_lowercase().starts_with("from ") {
        format!("SELECT * {trimmed}")
    } else {
        trimmed.to_string()
    }
}

fn duckdb_copy_to_tsv_sql(query: &str, output_path_sql: &str) -> String {
    format!(
        "COPY ({query}) TO '{output_path_sql}' (FORMAT CSV, HEADER false, DELIMITER '\t', NULL 'NULL')"
    )
}

fn parse_duckdb_tsv_rows(output: &str) -> Vec<Vec<String>> {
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
                push_duckdb_tsv_char(&mut field, ch);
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
                push_duckdb_tsv_char(&mut field, ch);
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

fn push_duckdb_tsv_char(field: &mut String, ch: char) {
    if ch == '\0' {
        field.push_str("\\0");
    } else {
        field.push(ch);
    }
}

fn find_upstream_default_catalog_path(
    tmp_path: &std::path::Path,
    default_path: &std::path::Path,
) -> Result<Option<std::path::PathBuf>, String> {
    if default_path.exists() {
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
        if is_upstream_sqlite_catalog_candidate(name) {
            candidates.push(path);
        }
    }

    match candidates.len() {
        1 => Ok(Some(candidates.remove(0))),
        _ => Ok(None),
    }
}

fn is_upstream_sqlite_catalog_candidate(name: &str) -> bool {
    if name.ends_with("-wal") || name.ends_with("-shm") {
        return false;
    }
    name.starts_with("metadata.sqlite") || name.ends_with(".sqlite") || name.ends_with(".db")
}

fn parse_sqllogic_blocks(source: &str) -> Vec<SqllogicBlock> {
    let expanded = expand_sqllogic_foreach(source);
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
            let line = index + 1;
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
            let sql = sql_lines.join("\n").trim().to_string();
            assert!(!sql.is_empty(), "empty statement block at line {line}");
            blocks.push(SqllogicBlock::Statement {
                sql,
                expected_success,
            });
            continue;
        }

        if trimmed.starts_with("query ") {
            let line = index + 1;
            let rowsort = trimmed.split_whitespace().any(|part| part == "rowsort");
            let label = sqllogic_query_label(trimmed);
            index += 1;
            let mut sql_lines = Vec::new();
            let mut has_expected_separator = false;
            while index < lines.len() {
                let trimmed_line = lines[index].trim();
                if trimmed_line == "----" {
                    has_expected_separator = true;
                    index += 1;
                    break;
                }
                if trimmed_line.is_empty() {
                    break;
                }
                sql_lines.push(lines[index]);
                index += 1;
            }

            let mut expected_rows = Vec::new();
            if has_expected_separator {
                while index < lines.len() && !lines[index].trim().is_empty() {
                    expected_rows.push(parse_sqllogic_expected_row(lines[index]));
                    index += 1;
                }
            }

            let sql = sql_lines.join("\n").trim().to_string();
            assert!(!sql.is_empty(), "empty query block at line {line}");
            blocks.push(SqllogicBlock::Query {
                sql,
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

fn sqllogic_query_label(header: &str) -> Option<String> {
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

fn expand_sqllogic_foreach(source: &str) -> String {
    let lines: Vec<_> = source.lines().collect();
    let mut expanded = Vec::new();
    let mut index = 0;

    while index < lines.len() {
        let trimmed = lines[index].trim();
        if trimmed.starts_with("foreach ") || trimmed.starts_with("loop ") {
            let loop_line = index + 1;
            let (variable, values) = sqllogic_loop_values(trimmed, loop_line);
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

fn sqllogic_loop_values(line: &str, source_line: usize) -> (String, Vec<String>) {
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

fn parse_sqllogic_expected_row(line: &str) -> Vec<String> {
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

fn upstream_provider_read_cases(
    blocks: &[SqllogicBlock],
    options: UpstreamProviderReadOptions,
) -> Vec<UpstreamProviderReadCase> {
    let mut cases = Vec::new();
    let mut transaction_depth = 0usize;
    let mut active_catalog_suffix = String::new();
    let mut catalog_aliases = Vec::new();

    for (block_index, block) in blocks.iter().enumerate() {
        if let SqllogicBlock::Query {
            sql,
            expected_rows,
            expected_via_duckdb,
            rowsort,
            line,
        } = block
            && transaction_depth == 0
        {
            if *expected_via_duckdb
                && !query_references_ducklake_catalog_alias(sql, &catalog_aliases)
            {
                apply_transaction_marker(block, &mut transaction_depth);
                apply_ducklake_catalog_marker(
                    block,
                    &mut active_catalog_suffix,
                    &mut catalog_aliases,
                );
                continue;
            }
            if let Some((datafusion_sql, table_registrations)) = normalize_provider_read_query(
                sql,
                &active_catalog_suffix,
                &catalog_aliases,
                options,
            ) {
                assert!(
                    !table_registrations.is_empty(),
                    "provider-read query at line {line} has no DuckLake table reference"
                );
                cases.push(UpstreamProviderReadCase {
                    block_index,
                    line: *line,
                    source_sql: sql.clone(),
                    rowsort: *rowsort || is_unordered_provider_read(&datafusion_sql),
                    table_registrations,
                    expected_rows: expected_rows.clone(),
                    expected_via_duckdb: *expected_via_duckdb,
                    datafusion_sql,
                    order_by_all_limit: order_by_all_limit(sql),
                });
            }
        }

        apply_transaction_marker(block, &mut transaction_depth);
        apply_ducklake_catalog_marker(block, &mut active_catalog_suffix, &mut catalog_aliases);
    }

    cases
}

fn upstream_catalog_provider_cases(blocks: &[SqllogicBlock]) -> Vec<UpstreamCatalogProviderCase> {
    let mut cases = Vec::new();
    let mut transaction_depth = 0usize;
    let mut active_catalog_suffix = String::new();
    let mut active_catalog_alias: Option<UpstreamCatalogAlias> = None;
    let mut catalog_aliases = Vec::new();

    for (block_index, block) in blocks.iter().enumerate() {
        if let SqllogicBlock::Query {
            sql,
            expected_rows,
            expected_via_duckdb,
            rowsort,
            line,
        } = block
            && transaction_depth == 0
            && let Some(rewrite) = normalize_catalog_provider_query(
                sql,
                &catalog_aliases,
                active_catalog_alias.as_ref(),
            )
        {
            let mut case_catalog_aliases = catalog_aliases.clone();
            for alias in rewrite.extra_catalog_aliases {
                push_catalog_alias(&mut case_catalog_aliases, alias);
            }
            cases.push(UpstreamCatalogProviderCase {
                block_index,
                line: *line,
                source_sql: sql.clone(),
                datafusion_sql: rewrite.sql,
                catalog_aliases: case_catalog_aliases,
                expected_rows: expected_rows.clone(),
                expected_via_duckdb: *expected_via_duckdb,
                rowsort: *rowsort
                    || is_unordered_provider_read(sql)
                    || sql.to_ascii_lowercase().contains(" order by all"),
            });
        }

        apply_transaction_marker(block, &mut transaction_depth);
        apply_ducklake_catalog_marker(block, &mut active_catalog_suffix, &mut catalog_aliases);
        update_active_ducklake_catalog_alias(block, &mut active_catalog_alias, &catalog_aliases);
    }

    cases
}

fn update_active_ducklake_catalog_alias(
    block: &SqllogicBlock,
    active_catalog_alias: &mut Option<UpstreamCatalogAlias>,
    catalog_aliases: &[UpstreamCatalogAlias],
) {
    let SqllogicBlock::Statement {
        sql,
        expected_success: true,
    } = block
    else {
        return;
    };

    if let Some(alias) = ducklake_catalog_alias_from_attach(sql) {
        *active_catalog_alias = Some(alias);
    } else if let Some(alias) = ducklake_catalog_alias_from_use(sql)
        && let Some(existing) = catalog_aliases
            .iter()
            .find(|candidate| candidate.alias.eq_ignore_ascii_case(&alias))
    {
        *active_catalog_alias = Some(existing.clone());
    }
}

fn query_references_ducklake_catalog_alias(
    sql: &str,
    catalog_aliases: &[UpstreamCatalogAlias],
) -> bool {
    let lower = sql.to_ascii_lowercase();
    find_next_ducklake_alias_reference(&lower, 0, catalog_aliases).is_some()
}

fn apply_transaction_marker(block: &SqllogicBlock, transaction_depth: &mut usize) {
    let sql = match block {
        SqllogicBlock::Statement { sql, .. } | SqllogicBlock::Query { sql, .. } => sql,
    };
    let lower = sql.trim_start().to_ascii_lowercase();
    if lower.starts_with("begin") || lower.starts_with("start transaction") {
        *transaction_depth += 1;
    } else if lower.starts_with("commit") || lower.starts_with("rollback") {
        *transaction_depth = transaction_depth.saturating_sub(1);
    }
}

fn apply_ducklake_catalog_marker(
    block: &SqllogicBlock,
    active_catalog_suffix: &mut String,
    catalog_aliases: &mut Vec<UpstreamCatalogAlias>,
) {
    let SqllogicBlock::Statement {
        sql,
        expected_success: true,
    } = block
    else {
        return;
    };
    if let Some(alias) = ducklake_catalog_alias_from_attach(sql) {
        *active_catalog_suffix = alias.catalog_suffix.clone();
        push_catalog_alias(catalog_aliases, alias);
    } else if let Some(alias) = ducklake_catalog_alias_from_use(sql)
        && let Some(catalog_suffix) = catalog_suffix_for_alias(catalog_aliases, &alias)
    {
        *active_catalog_suffix = catalog_suffix.to_string();
    }
}

fn ducklake_catalog_alias_from_attach(sql: &str) -> Option<UpstreamCatalogAlias> {
    let trimmed = sql.trim_start();
    let lower = trimmed.to_ascii_lowercase();
    if !lower.starts_with("attach ") || !lower.contains("ducklake:") {
        return None;
    }
    let as_start = lower.find(" as ")? + " as ".len();
    let alias_start = skip_ascii_whitespace(trimmed, as_start);
    let alias = read_sql_identifier(trimmed, alias_start)?.value;
    let marker = "${ducklake_connection}";
    let catalog_suffix = if let Some(marker_start) = lower.find(marker) {
        catalog_suffix_after_ducklake_connection_marker(trimmed, marker_start + marker.len())?
    } else {
        test_dir_catalog_suffix_from_attach(trimmed, &lower).unwrap_or_default()
    };
    Some(UpstreamCatalogAlias {
        alias: alias.to_ascii_lowercase(),
        catalog_suffix,
        snapshot: snapshot_version_from_attach_options(trimmed, &lower)
            .map(|version| SnapshotSelector::Version(SnapshotId(version))),
    })
}

fn catalog_suffix_after_ducklake_connection_marker(
    sql: &str,
    suffix_start: usize,
) -> Option<String> {
    let mut suffix = String::new();
    let mut cursor = suffix_start;
    let bytes = sql.as_bytes();
    while cursor < sql.len() {
        match bytes[cursor] {
            b'\'' if bytes.get(cursor + 1) == Some(&b'\'') => {
                suffix.push('\'');
                cursor += 2;
            }
            b'\'' => break,
            b')' if suffix.is_empty() => break,
            ch if ch.is_ascii_whitespace() && suffix.is_empty() => break,
            _ => {
                let len = next_char_len(sql, cursor);
                suffix.push_str(&sql[cursor..cursor + len]);
                cursor += len;
            }
        }
    }
    if suffix.split('/').any(|part| part == "." || part == "..") || suffix.contains('\0') {
        return None;
    }
    Some(suffix)
}

#[test]
fn ducklake_catalog_attach_parser_handles_escaped_connection_suffix() {
    let alias = ducklake_catalog_alias_from_attach(
        "ATTACH 'ducklake:${DUCKLAKE_CONNECTION}''quoted'' \"db\".db' AS \"Duck Lake\"",
    )
    .unwrap();
    assert_eq!(alias.alias, "duck lake");
    assert_eq!(alias.catalog_suffix, "'quoted' \"db\".db");

    let no_suffix =
        ducklake_catalog_alias_from_attach("ATTACH 'ducklake:${DUCKLAKE_CONNECTION}' AS lake")
            .unwrap();
    assert_eq!(no_suffix.catalog_suffix, "");

    assert!(
        ducklake_catalog_alias_from_attach(
            "ATTACH 'ducklake:${DUCKLAKE_CONNECTION}../outside.db' AS lake"
        )
        .is_none()
    );
}

fn snapshot_version_from_attach_options(sql: &str, lower: &str) -> Option<i64> {
    let marker = "snapshot_version";
    let marker_start = lower.find(marker)?;
    let value_start = skip_ascii_whitespace(sql, marker_start + marker.len());
    let value_start = sql[value_start..]
        .strip_prefix("=>")
        .map(|_| skip_ascii_whitespace(sql, value_start + "=>".len()))
        .unwrap_or(value_start);
    let value = sql[value_start..]
        .chars()
        .take_while(|ch| ch.is_ascii_digit() || *ch == '-')
        .collect::<String>();
    value.parse().ok()
}

fn test_dir_catalog_suffix_from_attach(sql: &str, lower: &str) -> Option<String> {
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

fn ducklake_catalog_alias_from_use(sql: &str) -> Option<String> {
    let trimmed = sql.trim_start().trim_end_matches(';').trim_end();
    let lower = trimmed.to_ascii_lowercase();
    if !lower.starts_with("use ") {
        return None;
    }
    let alias_start = skip_ascii_whitespace(trimmed, "use".len());
    Some(
        read_sql_identifier(trimmed, alias_start)?
            .value
            .to_ascii_lowercase(),
    )
}

fn push_catalog_alias(
    catalog_aliases: &mut Vec<UpstreamCatalogAlias>,
    alias: UpstreamCatalogAlias,
) {
    if let Some(existing) = catalog_aliases
        .iter_mut()
        .find(|existing| existing.alias == alias.alias)
    {
        *existing = alias;
    } else {
        catalog_aliases.push(alias);
    }
}

fn catalog_suffix_for_alias<'a>(
    catalog_aliases: &'a [UpstreamCatalogAlias],
    alias: &str,
) -> Option<&'a str> {
    catalog_aliases
        .iter()
        .find(|candidate| candidate.alias.eq_ignore_ascii_case(alias))
        .map(|candidate| candidate.catalog_suffix.as_str())
}

fn is_unordered_provider_read(sql: &str) -> bool {
    let lower = sql.to_ascii_lowercase();
    !lower.contains(" order by ") && !lower.contains(" limit ")
}

fn normalize_provider_read_query(
    sql: &str,
    catalog_suffix: &str,
    catalog_aliases: &[UpstreamCatalogAlias],
    options: UpstreamProviderReadOptions,
) -> Option<(String, Vec<UpstreamTableRegistration>)> {
    let sql = strip_order_by_all(sql);
    let sql = rewrite_duckdb_subscript_dot_field_access(&sql);
    let sql = rewrite_duckdb_function_aliases(&sql);
    let sql = rewrite_duckdb_timestamp_special_literals(&sql);
    let sql = rewrite_duckdb_from_first_select(&sql);
    let lower = sql.trim_start().to_ascii_lowercase();
    let uses_virtual_columns = references_ducklake_virtual_column(&lower);
    let rewrite_virtual_column_wildcard = uses_virtual_columns
        && has_virtual_column_wildcard_shape(&lower)
        && options.rewrite_virtual_column_wildcard;
    if uses_virtual_columns
        && (!options.allow_virtual_columns
            || (has_virtual_column_wildcard_shape(&lower) && !rewrite_virtual_column_wildcard))
    {
        return None;
    }
    if lower.contains("stats(")
        || lower.contains("typeof(")
        || lower.contains("__ducklake_metadata")
        || lower.contains("ducklake_metadata.")
        || lower.contains(" interval ")
        || is_mutating_query(&sql)
    {
        return None;
    }

    if lower.starts_with("select ") || lower.starts_with("from ") {
        if let Some((rewritten, registrations)) =
            rewrite_ducklake_table_references(&sql, catalog_aliases)
        {
            let registrations =
                mark_virtual_column_registrations(registrations, uses_virtual_columns);
            let datafusion_sql = if lower.starts_with("from ") {
                format!("SELECT * {rewritten}")
            } else {
                rewritten
            };
            return Some((datafusion_sql, registrations));
        }

        if let Some((rewritten, registrations)) =
            rewrite_schema_qualified_table_references(&sql, catalog_suffix)
        {
            let registrations =
                mark_virtual_column_registrations(registrations, uses_virtual_columns);
            let datafusion_sql = if lower.starts_with("from ") {
                format!("SELECT * {rewritten}")
            } else {
                rewritten
            };
            return Some((datafusion_sql, registrations));
        }

        if let Some((rewritten, registrations)) =
            rewrite_simple_unqualified_table_references(&sql, catalog_suffix)
        {
            let registrations =
                mark_virtual_column_registrations(registrations, uses_virtual_columns);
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

fn normalize_catalog_provider_query(
    sql: &str,
    catalog_aliases: &[UpstreamCatalogAlias],
    active_catalog_alias: Option<&UpstreamCatalogAlias>,
) -> Option<UpstreamCatalogProviderRewrite> {
    let sql = strip_order_by_all(sql);
    let sql = rewrite_duckdb_subscript_dot_field_access(&sql);
    let sql = rewrite_duckdb_function_aliases(&sql);
    let sql = rewrite_duckdb_timestamp_special_literals(&sql);
    let sql = rewrite_duckdb_from_first_select(&sql);
    let lower = sql.trim_start().to_ascii_lowercase();
    if is_mutating_query(&sql)
        || lower.contains("stats(")
        || lower.contains("typeof(")
        || lower.contains("__ducklake_metadata")
        || lower.contains("ducklake_metadata.")
    {
        return None;
    }

    if let Some(rewritten) = rewrite_catalog_provider_information_schema_query(
        &sql,
        &lower,
        catalog_aliases,
        active_catalog_alias,
    ) {
        return Some(UpstreamCatalogProviderRewrite {
            sql: rewritten,
            extra_catalog_aliases: Vec::new(),
        });
    }

    if !(lower.starts_with("select ") || lower.starts_with("from ")) {
        return None;
    }
    let rewritten = rewrite_ducklake_references_to_catalog_provider(&sql, catalog_aliases)
        .or_else(|| {
            active_catalog_alias.and_then(|alias| {
                rewrite_active_catalog_references_to_catalog_provider(&sql, &alias.alias).map(
                    |sql| UpstreamCatalogProviderRewrite {
                        sql,
                        extra_catalog_aliases: Vec::new(),
                    },
                )
            })
        })?;
    Some(UpstreamCatalogProviderRewrite {
        sql: if lower.starts_with("from ") {
            format!("SELECT * {}", rewritten.sql)
        } else {
            rewritten.sql
        },
        extra_catalog_aliases: rewritten.extra_catalog_aliases,
    })
}

fn rewrite_catalog_provider_information_schema_query(
    sql: &str,
    lower_sql: &str,
    catalog_aliases: &[UpstreamCatalogAlias],
    active_catalog_alias: Option<&UpstreamCatalogAlias>,
) -> Option<String> {
    if !lower_sql.contains("information_schema.tables")
        && !lower_sql.contains("information_schema.columns")
    {
        return None;
    }

    let mut rewritten = sql.to_string();
    let catalog_alias = if lower_sql.contains("current_database()") {
        let active = active_catalog_alias?;
        rewritten = replace_current_database_call(&rewritten, &active.alias);
        Some(active.alias.as_str())
    } else {
        catalog_aliases
            .iter()
            .find(|alias| {
                lower_sql.contains(&format!("table_catalog = '{}'", alias.alias))
                    || lower_sql.contains(&format!("table_catalog='{}'", alias.alias))
            })
            .map(|alias| alias.alias.as_str())
    }?;

    let rewritten_lower = rewritten.to_ascii_lowercase();
    if !rewritten_lower.contains(&format!("table_catalog = '{catalog_alias}'"))
        && !rewritten_lower.contains(&format!("table_catalog='{catalog_alias}'"))
    {
        return None;
    }
    if rewritten_lower.contains("table_schema <> 'information_schema'")
        || rewritten_lower.contains("table_schema != 'information_schema'")
    {
        return Some(rewritten);
    }

    let filter = " AND table_schema <> 'information_schema'";
    if let Some(order_start) = rewritten_lower.rfind(" order by ") {
        Some(format!(
            "{}{}{}",
            &rewritten[..order_start],
            filter,
            &rewritten[order_start..]
        ))
    } else {
        Some(format!("{rewritten}{filter}"))
    }
}

fn replace_current_database_call(sql: &str, catalog_alias: &str) -> String {
    let lower = sql.to_ascii_lowercase();
    let mut rewritten = String::with_capacity(sql.len() + catalog_alias.len());
    let mut cursor = 0usize;
    while cursor < sql.len() {
        if let Some(next) = skip_sql_literal(sql, cursor) {
            rewritten.push_str(&sql[cursor..next]);
            cursor = next;
            continue;
        }
        if lower[cursor..].starts_with("current_database()") {
            rewritten.push('\'');
            rewritten.push_str(&catalog_alias.replace('\'', "''"));
            rewritten.push('\'');
            cursor += "current_database()".len();
        } else {
            let len = next_char_len(sql, cursor);
            rewritten.push_str(&sql[cursor..cursor + len]);
            cursor += len;
        }
    }
    rewritten
}

fn rewrite_ducklake_references_to_catalog_provider(
    sql: &str,
    catalog_aliases: &[UpstreamCatalogAlias],
) -> Option<UpstreamCatalogProviderRewrite> {
    let lower = sql.to_ascii_lowercase();
    let mut rewritten = String::with_capacity(sql.len());
    let mut extra_catalog_aliases = Vec::new();
    let mut cursor = 0usize;
    let mut found = false;

    while let Some((start, alias)) =
        find_next_ducklake_alias_reference(&lower, cursor, catalog_aliases)
    {
        rewritten.push_str(&sql[cursor..start]);
        let parsed = parse_catalog_provider_reference(sql, &lower, start, alias)?;
        rewritten.push_str(&parsed.reference);
        if let Some(snapshot_alias) = parsed.snapshot_alias {
            push_catalog_alias(&mut extra_catalog_aliases, snapshot_alias);
        }
        cursor = parsed.end;
        found = true;
    }

    if !found {
        return None;
    }

    rewritten.push_str(&sql[cursor..]);
    Some(UpstreamCatalogProviderRewrite {
        sql: rewritten,
        extra_catalog_aliases,
    })
}

fn rewrite_active_catalog_references_to_catalog_provider(
    sql: &str,
    active_catalog_alias: &str,
) -> Option<String> {
    let lower = sql.to_ascii_lowercase();
    let mut rewritten = String::with_capacity(sql.len());
    let mut cursor = 0usize;
    let mut found = false;
    let tokens = sql_reference_tokens(sql);

    for index in 0..tokens.len() {
        let token = &tokens[index];
        if !token.text.eq_ignore_ascii_case("from") && !token.text.eq_ignore_ascii_case("join") {
            continue;
        }
        let Some(candidate) = tokens.get(index + 1) else {
            continue;
        };
        if cursor > candidate.start {
            return None;
        }

        let (schema_name, object_name) =
            if let Some((schema_name, object_name)) = parse_schema_table_token(candidate.text) {
                (schema_name, object_name)
            } else if let Some(object_name) = parse_simple_table_token(candidate.text) {
                ("main".to_string(), object_name)
            } else {
                continue;
            };
        if schema_name.eq_ignore_ascii_case("information_schema") {
            continue;
        }

        let after_name = skip_ascii_whitespace(sql, candidate.end);
        if sql[after_name..].starts_with('(') || lower[after_name..].starts_with("at") {
            continue;
        }

        rewritten.push_str(&sql[cursor..candidate.start]);
        rewritten.push_str(&format!(
            "{}.{}.{}",
            quote_sql_identifier(active_catalog_alias),
            quote_sql_identifier(&schema_name),
            quote_sql_identifier(&object_name)
        ));
        cursor = candidate.end;
        found = true;
    }

    if !found {
        return None;
    }

    rewritten.push_str(&sql[cursor..]);
    Some(rewritten)
}

struct ParsedCatalogProviderReference {
    reference: String,
    end: usize,
    snapshot_alias: Option<UpstreamCatalogAlias>,
}

fn parse_catalog_provider_reference(
    sql: &str,
    lower: &str,
    start: usize,
    alias: &UpstreamCatalogAlias,
) -> Option<ParsedCatalogProviderReference> {
    let mut cursor = start + alias.alias.len() + 1;
    let first = read_sql_identifier(sql, cursor)?;
    cursor = first.end;

    let (schema_name, object_name) = if sql[cursor..].starts_with('.') {
        cursor += 1;
        let second = read_sql_identifier(sql, cursor)?;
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

    let after_name = skip_ascii_whitespace(sql, cursor);
    if sql[after_name..].starts_with('(') {
        return None;
    }
    let (snapshot, end) = parse_optional_at_clause(sql, lower, cursor)?;
    let snapshot = snapshot.or(alias.snapshot);
    let (catalog_alias, snapshot_alias) = if let Some(snapshot) = snapshot {
        let snapshot_alias_name = catalog_provider_alias_name_for_snapshot(&alias.alias, snapshot);
        (
            snapshot_alias_name.clone(),
            Some(UpstreamCatalogAlias {
                alias: snapshot_alias_name,
                catalog_suffix: alias.catalog_suffix.clone(),
                snapshot: Some(snapshot),
            }),
        )
    } else {
        (alias.alias.clone(), None)
    };

    Some(ParsedCatalogProviderReference {
        reference: format!(
            "{}.{}.{}",
            quote_sql_identifier(&catalog_alias),
            quote_sql_identifier(&schema_name),
            quote_sql_identifier(&object_name)
        ),
        end,
        snapshot_alias,
    })
}

fn catalog_provider_alias_name_for_snapshot(alias: &str, snapshot: SnapshotSelector) -> String {
    match snapshot {
        SnapshotSelector::Version(SnapshotId(version)) => {
            format!("{alias}_at_v{version}")
        }
        SnapshotSelector::AsOf(timestamp) => {
            format!("{alias}_at_ts{timestamp}")
        }
        SnapshotSelector::Latest => alias.to_string(),
    }
}

fn references_ducklake_virtual_column(lower_sql: &str) -> bool {
    lower_sql.contains("rowid")
        || lower_sql.contains("snapshot_id")
        || lower_sql.contains("filename")
        || lower_sql.contains("file_row_number")
        || lower_sql.contains("file_index")
}

fn has_virtual_column_wildcard_shape(lower_sql: &str) -> bool {
    lower_sql.contains("select *") || lower_sql.contains(", *") || lower_sql.contains(".*")
}

const UPSTREAM_VIRTUAL_COLUMN_NAMES: &[&str] = &[
    "filename",
    "file_row_number",
    "file_index",
    "rowid",
    "snapshot_id",
];

fn physical_columns_from_virtual_schema(schema: &SchemaRef) -> Option<Vec<String>> {
    let fields = schema.fields();
    let virtual_len = UPSTREAM_VIRTUAL_COLUMN_NAMES.len();
    if fields.len() < virtual_len {
        return None;
    }

    let physical_len = fields.len() - virtual_len;
    let has_virtual_suffix = fields[physical_len..]
        .iter()
        .map(|field| field.name().as_str())
        .eq(UPSTREAM_VIRTUAL_COLUMN_NAMES.iter().copied());
    has_virtual_suffix.then(|| {
        fields[..physical_len]
            .iter()
            .map(|field| field.name().to_string())
            .collect()
    })
}

fn rewrite_virtual_column_wildcard_projection(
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
        .find(|(table_name, _)| from_clause_starts_with_table(from_clause, table_name))
    else {
        return sql.to_string();
    };

    let expanded_columns = physical_columns
        .iter()
        .map(|column| quote_sql_identifier(column))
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

fn from_clause_starts_with_table(from_clause: &str, table_name: &str) -> bool {
    let trimmed = from_clause.trim_start();
    let Some(rest) = trimmed.strip_prefix(table_name) else {
        return false;
    };
    rest.chars()
        .next()
        .is_none_or(|ch| ch.is_ascii_whitespace() || matches!(ch, ',' | ')' | ';'))
}

fn quote_sql_identifier(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

fn mark_virtual_column_registrations(
    mut registrations: Vec<UpstreamTableRegistration>,
    include_virtual_columns: bool,
) -> Vec<UpstreamTableRegistration> {
    if include_virtual_columns {
        for registration in &mut registrations {
            registration.include_virtual_columns = true;
        }
    }
    registrations
}

fn strip_order_by_all(sql: &str) -> String {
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

fn order_by_all_limit(sql: &str) -> Option<usize> {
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

fn rewrite_duckdb_subscript_dot_field_access(sql: &str) -> String {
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
                if field_start < bytes.len() && is_ascii_identifier_start(bytes[field_start]) {
                    let mut field_end = field_start + 1;
                    while field_end < bytes.len() && is_ascii_identifier_part(bytes[field_end]) {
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

fn rewrite_duckdb_function_aliases(sql: &str) -> String {
    let sql = replace_function_prefix_outside_strings(sql, "year", "date_part('year', ");
    let sql = replace_function_prefix_outside_strings(&sql, "month", "date_part('month', ");
    let sql = replace_function_prefix_outside_strings(&sql, "day", "date_part('day', ");
    let sql = replace_function_prefix_outside_strings(&sql, "hour", "date_part('hour', ");
    replace_function_prefix_outside_strings(&sql, "strlen", "character_length(")
}

fn rewrite_duckdb_timestamp_special_literals(sql: &str) -> String {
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

fn rewrite_duckdb_from_first_select(sql: &str) -> String {
    let trimmed = sql.trim_start();
    if !trimmed.to_ascii_lowercase().starts_with("from ") {
        return sql.to_string();
    }

    let Some(select_start) = find_duckdb_from_first_select_keyword(trimmed) else {
        return sql.to_string();
    };
    let from_body = trimmed["from".len()..select_start].trim();
    let projection = trimmed[select_start + "select".len()..].trim();
    if from_body.is_empty() || projection.is_empty() {
        return sql.to_string();
    }

    format!("SELECT {projection} FROM {from_body}")
}

fn find_duckdb_from_first_select_keyword(sql: &str) -> Option<usize> {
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
            && (cursor == 0 || !is_ascii_identifier_part(bytes[cursor - 1]))
            && bytes
                .get(cursor + "select".len())
                .is_none_or(|byte| !is_ascii_identifier_part(*byte))
        {
            return Some(cursor);
        }

        cursor += 1;
    }

    None
}

fn replace_function_prefix_outside_strings(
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
            && (cursor == 0 || !is_ascii_identifier_part(bytes[cursor - 1]))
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

fn is_ascii_identifier_start(byte: u8) -> bool {
    byte.is_ascii_alphabetic() || byte == b'_'
}

fn is_ascii_identifier_part(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_'
}

fn rewrite_ducklake_table_references(
    sql: &str,
    catalog_aliases: &[UpstreamCatalogAlias],
) -> Option<(String, Vec<UpstreamTableRegistration>)> {
    let lower = sql.to_ascii_lowercase();
    let mut rewritten = String::with_capacity(sql.len());
    let mut registrations = Vec::new();
    let mut cursor = 0usize;

    while let Some((start, alias)) =
        find_next_ducklake_alias_reference(&lower, cursor, catalog_aliases)
    {
        rewritten.push_str(&sql[cursor..start]);
        let parsed = parse_ducklake_table_reference(
            sql,
            &lower,
            start,
            alias.alias.len(),
            &alias.catalog_suffix,
            alias.snapshot,
        )?;
        rewritten.push_str(&parsed.registration.registration_name);
        push_unique_registration(&mut registrations, parsed.registration);
        cursor = parsed.end;
    }

    if registrations.is_empty() {
        return None;
    }

    rewritten.push_str(&sql[cursor..]);
    Some((rewritten, registrations))
}

fn find_next_ducklake_alias_reference<'a>(
    lower: &str,
    cursor: usize,
    catalog_aliases: &'a [UpstreamCatalogAlias],
) -> Option<(usize, &'a UpstreamCatalogAlias)> {
    let mut best: Option<(usize, &UpstreamCatalogAlias)> = None;
    for alias in catalog_aliases {
        let pattern = format!("{}.", alias.alias);
        let mut search = cursor;
        while let Some(relative_start) = lower[search..].find(&pattern) {
            let start = search + relative_start;
            if start == 0 || !is_ascii_identifier_part(lower.as_bytes()[start - 1]) {
                if best.is_none_or(|(best_start, _)| start < best_start) {
                    best = Some((start, alias));
                }
                break;
            }
            search = start + 1;
        }
    }
    best
}

fn rewrite_schema_qualified_table_references(
    sql: &str,
    catalog_suffix: &str,
) -> Option<(String, Vec<UpstreamTableRegistration>)> {
    let mut rewritten = String::with_capacity(sql.len());
    let mut registrations = Vec::new();
    let mut cursor = 0usize;
    let tokens = sql_reference_tokens(sql);

    for index in 0..tokens.len() {
        let token = &tokens[index];
        if !token.text.eq_ignore_ascii_case("from") && !token.text.eq_ignore_ascii_case("join") {
            continue;
        }
        let Some(candidate) = tokens.get(index + 1) else {
            continue;
        };
        let Some((schema_name, table_name)) = parse_schema_table_token(candidate.text) else {
            continue;
        };
        if cursor > candidate.start {
            return None;
        }
        rewritten.push_str(&sql[cursor..candidate.start]);
        let registration_name = local_table_name(&schema_name, &table_name);
        rewritten.push_str(&registration_name);
        push_unique_registration(
            &mut registrations,
            UpstreamTableRegistration {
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

fn rewrite_simple_unqualified_table_references(
    sql: &str,
    catalog_suffix: &str,
) -> Option<(String, Vec<UpstreamTableRegistration>)> {
    let lower = sql.to_ascii_lowercase();
    let mut rewritten = String::with_capacity(sql.len());
    let mut registrations = Vec::new();
    let mut cursor = 0usize;
    let tokens = sql_reference_tokens(sql);

    for index in 0..tokens.len() {
        let token = &tokens[index];
        if !token.text.eq_ignore_ascii_case("from") && !token.text.eq_ignore_ascii_case("join") {
            continue;
        }
        let Some(candidate) = tokens.get(index + 1) else {
            continue;
        };
        let Some(table_name) = parse_simple_table_token(candidate.text) else {
            continue;
        };
        if sql[skip_ascii_whitespace(sql, candidate.end)..].starts_with('(') {
            continue;
        }
        if cursor > candidate.start {
            return None;
        }
        let (snapshot, end) = parse_optional_at_clause(sql, &lower, candidate.end)?;
        let registration_name = registration_name_for_snapshot("main", &table_name, snapshot);
        rewritten.push_str(&sql[cursor..candidate.start]);
        rewritten.push_str(&registration_name);
        push_unique_registration(
            &mut registrations,
            UpstreamTableRegistration {
                registration_name,
                catalog_suffix: catalog_suffix.to_string(),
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

struct SqlReferenceToken<'a> {
    text: &'a str,
    start: usize,
    end: usize,
}

fn sql_reference_tokens(sql: &str) -> Vec<SqlReferenceToken<'_>> {
    let mut tokens = Vec::new();
    let mut token_start = None;

    for (index, ch) in sql.char_indices() {
        if ch.is_ascii_whitespace() || matches!(ch, ',' | ';' | '(' | ')') {
            if let Some(start) = token_start.take() {
                tokens.push(SqlReferenceToken {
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
        tokens.push(SqlReferenceToken {
            text: &sql[start..],
            start,
            end: sql.len(),
        });
    }

    tokens
}

fn parse_schema_table_token(token: &str) -> Option<(String, String)> {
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
    if is_metadata_catalog_reference(schema_name, table_name) {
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

fn parse_simple_table_token(token: &str) -> Option<String> {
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

fn is_metadata_catalog_reference(schema_name: &str, table_name: &str) -> bool {
    let schema = schema_name.to_ascii_lowercase();
    let table = table_name.to_ascii_lowercase();
    matches!(schema.as_str(), "metadata" | "xx" | "ducklake_meta")
        || schema.starts_with("__ducklake_metadata")
        || table.starts_with("ducklake_")
}

struct ParsedDuckLakeReference {
    registration: UpstreamTableRegistration,
    end: usize,
}

fn parse_ducklake_table_reference(
    sql: &str,
    lower: &str,
    start: usize,
    alias_len: usize,
    catalog_suffix: &str,
    catalog_snapshot: Option<SnapshotSelector>,
) -> Option<ParsedDuckLakeReference> {
    let mut cursor = start + alias_len + 1;
    let first = read_sql_identifier(sql, cursor)?;
    cursor = first.end;

    let (schema_name, table_name) = if sql[cursor..].starts_with('.') {
        cursor += 1;
        let second = read_sql_identifier(sql, cursor)?;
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

    let after_name = skip_ascii_whitespace(sql, cursor);
    if sql[after_name..].starts_with('(') {
        return None;
    }

    let (snapshot, end) = parse_optional_at_clause(sql, lower, cursor)?;
    let snapshot = snapshot.or(catalog_snapshot);
    let registration_name = registration_name_for_snapshot(&schema_name, &table_name, snapshot);

    Some(ParsedDuckLakeReference {
        registration: UpstreamTableRegistration {
            registration_name,
            catalog_suffix: catalog_suffix.to_string(),
            schema_name,
            table_name,
            snapshot,
            include_virtual_columns: false,
        },
        end,
    })
}

fn parse_optional_at_clause(
    sql: &str,
    lower: &str,
    cursor: usize,
) -> Option<(Option<SnapshotSelector>, usize)> {
    let after_name = skip_ascii_whitespace(sql, cursor);
    if !lower[after_name..].starts_with("at")
        || lower[after_name + "at".len()..]
            .chars()
            .next()
            .is_some_and(is_ascii_identifier_char)
    {
        return Some((None, cursor));
    }

    let after_at = skip_ascii_whitespace(sql, after_name + "at".len());
    if !sql[after_at..].starts_with('(') {
        return None;
    }
    let close = find_matching_parenthesis(sql, after_at)?;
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

fn registration_name_for_snapshot(
    schema_name: &str,
    table_name: &str,
    snapshot: Option<SnapshotSelector>,
) -> String {
    match snapshot {
        Some(SnapshotSelector::Version(SnapshotId(version))) => {
            format!(
                "{}_at_v{}",
                local_table_name(schema_name, table_name),
                version
            )
        }
        _ => local_table_name(schema_name, table_name),
    }
}

fn is_ascii_identifier_char(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || ch == '_'
}

struct SqlIdentifier {
    value: String,
    end: usize,
}

fn read_sql_identifier(sql: &str, start: usize) -> Option<SqlIdentifier> {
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
                return Some(SqlIdentifier {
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
        Some(SqlIdentifier {
            end: start + value.len(),
            value,
        })
    }
}

fn skip_sql_literal(sql: &str, start: usize) -> Option<usize> {
    match sql.as_bytes().get(start).copied()? {
        b'\'' => {
            let mut cursor = start + 1;
            while cursor < sql.len() {
                match sql.as_bytes()[cursor] {
                    b'\'' if sql.as_bytes().get(cursor + 1) == Some(&b'\'') => cursor += 2,
                    b'\'' => return Some(cursor + 1),
                    _ => cursor += next_char_len(sql, cursor),
                }
            }
            Some(sql.len())
        }
        _ => None,
    }
}

fn skip_ascii_whitespace(sql: &str, start: usize) -> usize {
    start
        + sql[start..]
            .chars()
            .take_while(|ch| ch.is_ascii_whitespace())
            .map(char::len_utf8)
            .sum::<usize>()
}

fn next_char_len(sql: &str, cursor: usize) -> usize {
    sql[cursor..]
        .chars()
        .next()
        .map(char::len_utf8)
        .unwrap_or(1)
}

fn find_matching_parenthesis(sql: &str, open: usize) -> Option<usize> {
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

fn local_table_name(schema_name: &str, table_name: &str) -> String {
    let candidate = if schema_name == "main" {
        table_name.to_string()
    } else {
        format!("{schema_name}__{table_name}")
    };
    let sanitized = sanitize_sql_identifier(&candidate);
    if sanitized == candidate && !is_duckdb_or_datafusion_keyword(&sanitized) {
        candidate
    } else {
        format!("__ducklake_{sanitized}")
    }
}

fn sanitize_sql_identifier(value: &str) -> String {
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

fn is_duckdb_or_datafusion_keyword(identifier: &str) -> bool {
    matches!(
        identifier.to_ascii_lowercase().as_str(),
        "all" | "as" | "from" | "group" | "join" | "limit" | "order" | "select" | "table" | "where"
    )
}

fn push_unique_registration(
    registrations: &mut Vec<UpstreamTableRegistration>,
    registration: UpstreamTableRegistration,
) {
    if registrations.iter().any(|existing| {
        existing.registration_name == registration.registration_name
            && existing.catalog_suffix == registration.catalog_suffix
            && existing.schema_name == registration.schema_name
            && existing.table_name == registration.table_name
            && existing.snapshot.map(snapshot_selector_key)
                == registration.snapshot.map(snapshot_selector_key)
            && existing.include_virtual_columns == registration.include_virtual_columns
    }) {
        return;
    }
    registrations.push(registration);
}

fn snapshot_selector_key(selector: SnapshotSelector) -> String {
    match selector {
        SnapshotSelector::Latest => "latest".to_string(),
        SnapshotSelector::Version(SnapshotId(version)) => format!("version:{version}"),
        SnapshotSelector::AsOf(timestamp) => format!("as_of:{timestamp}"),
    }
}

fn replay_prefix_before(blocks: &[SqllogicBlock], block_index: usize) -> Vec<String> {
    blocks
        .iter()
        .take(block_index)
        .filter_map(|block| match block {
            SqllogicBlock::Statement {
                sql,
                expected_success: true,
            } => Some(sql.clone()),
            SqllogicBlock::Statement { .. } => None,
            SqllogicBlock::Query { sql, .. } if is_mutating_query(sql) => Some(sql.clone()),
            SqllogicBlock::Query {
                sql, expected_rows, ..
            } if expected_rows.is_empty() && is_replayable_setup_query(sql) => Some(sql.clone()),
            SqllogicBlock::Query { .. } => None,
        })
        .collect()
}

fn is_mutating_query(sql: &str) -> bool {
    let lower = sql.trim_start().to_ascii_lowercase();
    lower.starts_with("insert ") || lower.starts_with("update ") || lower.starts_with("delete ")
}

fn is_replayable_setup_query(sql: &str) -> bool {
    let lower = sql.trim_start().to_ascii_lowercase();
    lower.starts_with("create view ")
        || lower.starts_with("create or replace view ")
        || lower.starts_with("create table ")
        || lower.starts_with("create or replace table ")
}

fn record_batches_to_sqllogic_rows(batches: &[RecordBatch]) -> Vec<Vec<String>> {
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
            format!("{{{}}}", parts.join(", "))
        }
        DataType::List(item_field) => {
            let lists = array.as_any().downcast_ref::<ListArray>().unwrap();
            let values = lists.value(row_index);
            let parts = (0..values.len())
                .map(|index| {
                    array_value_to_sqllogic(values.as_ref(), index, Some(item_field.as_ref()), true)
                })
                .collect::<Vec<_>>();
            format!("[{}]", parts.join(", "))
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
            format!("{{{}}}", parts.join(", "))
        }
        DataType::Binary => {
            let binary = array.as_any().downcast_ref::<BinaryArray>().unwrap();
            sqllogic_binary_or_logical_value(field, binary.value(row_index))
        }
        DataType::LargeBinary => {
            let binary = array.as_any().downcast_ref::<LargeBinaryArray>().unwrap();
            sqllogic_binary_value(binary.value(row_index))
        }
        DataType::FixedSizeBinary(_) => {
            let binary = array
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .unwrap();
            sqllogic_fixed_binary_or_logical_value(field, binary.value(row_index))
        }
        DataType::Float32 => {
            let values = array.as_any().downcast_ref::<Float32Array>().unwrap();
            sqllogic_float32_value(values.value(row_index))
        }
        DataType::Float64 => {
            let values = array.as_any().downcast_ref::<Float64Array>().unwrap();
            sqllogic_float_value(values.value(row_index))
        }
        DataType::Date32 => {
            let dates = array.as_any().downcast_ref::<Date32Array>().unwrap();
            sqllogic_date32_value(dates.value(row_index))
        }
        DataType::Time32(TimeUnit::Second) => {
            let times = array.as_any().downcast_ref::<Time32SecondArray>().unwrap();
            sqllogic_time_value(i128::from(times.value(row_index)), 1)
        }
        DataType::Time32(TimeUnit::Millisecond) => {
            let times = array
                .as_any()
                .downcast_ref::<Time32MillisecondArray>()
                .unwrap();
            sqllogic_time_value(i128::from(times.value(row_index)), 1_000)
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            let times = array
                .as_any()
                .downcast_ref::<Time64MicrosecondArray>()
                .unwrap();
            sqllogic_time_value(i128::from(times.value(row_index)), 1_000_000)
        }
        DataType::Time64(TimeUnit::Nanosecond) => {
            let times = array
                .as_any()
                .downcast_ref::<Time64NanosecondArray>()
                .unwrap();
            sqllogic_time_value(i128::from(times.value(row_index)), 1_000_000_000)
        }
        DataType::Timestamp(TimeUnit::Second, timezone) => {
            let timestamps = array
                .as_any()
                .downcast_ref::<TimestampSecondArray>()
                .unwrap();
            sqllogic_timestamp_value(
                i128::from(timestamps.value(row_index)),
                1,
                timezone.is_some(),
                nested,
            )
        }
        DataType::Timestamp(TimeUnit::Millisecond, timezone) => {
            let timestamps = array
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .unwrap();
            sqllogic_timestamp_value(
                i128::from(timestamps.value(row_index)),
                1_000,
                timezone.is_some(),
                nested,
            )
        }
        DataType::Timestamp(TimeUnit::Microsecond, timezone) => {
            let timestamps = array
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .unwrap();
            sqllogic_timestamp_value(
                i128::from(timestamps.value(row_index)),
                1_000_000,
                timezone.is_some(),
                nested,
            )
        }
        DataType::Timestamp(TimeUnit::Nanosecond, timezone) => {
            let timestamps = array
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .unwrap();
            sqllogic_timestamp_value(
                i128::from(timestamps.value(row_index)),
                1_000_000_000,
                timezone.is_some(),
                nested,
            )
        }
        data_type => {
            let strings = cast(array, &DataType::Utf8).unwrap();
            let strings = strings.as_any().downcast_ref::<StringArray>().unwrap();
            sqllogic_string_value(data_type, strings.value(row_index), nested)
        }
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

fn wide_table_columns_sql() -> String {
    (0..100)
        .map(|index| format!("col_{index} INTEGER"))
        .collect::<Vec<_>>()
        .join(", ")
}

impl DuckDbFixture {
    fn try_new(data_inlining_row_limit: u64) -> Option<Self> {
        Self::try_new_inner(data_inlining_row_limit, false)
    }

    fn try_new_with_attached_sql(
        data_dir_name: &str,
        attach_options: &str,
        sql_body: &str,
    ) -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join(data_dir_name);
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}'{}); \
             {sql_body}",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
            attach_options,
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_merge_adjacent_table_function_result() -> Option<Self> {
        let mut sql_body = String::from(
            "CALL lake.set_option('target_file_size', '1KB'); \
             CREATE TABLE lake.merge_ops(i INTEGER);",
        );
        for value in 0..20 {
            sql_body.push_str(&format!("INSERT INTO lake.merge_ops VALUES ({value});"));
        }
        Self::try_new_with_attached_sql(
            "merge_adjacent_table_function",
            ", DATA_INLINING_ROW_LIMIT 0",
            &sql_body,
        )
    }

    fn try_new_for_rewrite_no_replacement_table_function_result() -> Option<Self> {
        Self::try_new_with_attached_sql(
            "rewrite_no_replacement_table_function",
            ", DATA_INLINING_ROW_LIMIT 100",
            "CREATE TABLE lake.t(id INTEGER); \
             INSERT INTO lake.t SELECT CAST(i AS INTEGER) FROM range(20) tbl(i); \
             DELETE FROM lake.t WHERE id < 20; \
             CALL ducklake_flush_inlined_data('lake');",
        )
    }

    fn try_new_with_delete(data_inlining_row_limit: u64) -> Option<Self> {
        Self::try_new_inner(data_inlining_row_limit, true)
    }

    fn try_new_with_inlined_file_delete() -> Option<Self> {
        Self::try_new_with_delete(1)
    }

    fn try_new_with_deletion_vectors_enabled() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("data");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0, WRITE_DELETION_VECTORS true); \
             CREATE TABLE lake.numbers(id INTEGER, name VARCHAR); \
             INSERT INTO lake.numbers VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma');",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        fixture.persist_data_inlining_row_limit(0)?;
        Some(fixture)
    }

    fn try_new_for_insert_column_list() -> Option<Self> {
        Self::try_new_for_empty_insert_test_table()
    }

    fn try_new_for_insert_into_self() -> Option<Self> {
        Self::try_new_for_empty_insert_test_table()
    }

    fn try_new_for_basic_delete() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("data");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.test AS SELECT CAST(i AS INTEGER) id FROM range(1000) AS t(i); \
             INSERT INTO lake.test SELECT CAST(i AS INTEGER) id FROM range(15000, 16000) AS t(i);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_delete_join() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("ducklake_delete_join_files");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.test AS SELECT CAST(i AS INTEGER) id FROM range(500) AS t(i); \
             INSERT INTO lake.test SELECT CAST(i AS INTEGER) id FROM range(500, 1000) AS t(i);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_delete_add_files_creates_delete_dir() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("delete_add_files_creates_delete_dir");
        std::fs::create_dir(&data_path).ok()?;
        let source_path = tmp.path().join("source.parquet");

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 5, METADATA_CATALOG 'ducklake_meta'); \
             CREATE TABLE lake.t(id INTEGER); \
             COPY (SELECT CAST(i AS INTEGER) AS id FROM range(100) AS t(i)) TO '{}'; \
             CALL ducklake_add_data_files('lake', 't', '{}');",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
            escape_sql_path(&source_path),
            escape_sql_path(&source_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_add_file_footer_size() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("add_file_footer_size");
        std::fs::create_dir(&data_path).ok()?;
        let source_path = tmp.path().join("data.parquet");

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', METADATA_CATALOG 'ducklake_meta'); \
             CREATE TABLE lake.test(col1 INTEGER, col2 VARCHAR); \
             COPY (SELECT 200 col1, 'world' col2) TO '{}'; \
             CALL ducklake_add_data_files('lake', 'test', '{}');",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
            escape_sql_path(&source_path),
            escape_sql_path(&source_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_list_files_metadata() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("ducklake_list_files");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.test(i INTEGER); \
             INSERT INTO lake.test SELECT CAST(i AS INTEGER) FROM range(100) AS t(i); \
             INSERT INTO lake.test SELECT CAST(i AS INTEGER) FROM range(100, 200) AS t(i); \
             INSERT INTO lake.test SELECT CAST(i AS INTEGER) FROM range(200, 300) AS t(i); \
             DELETE FROM lake.test WHERE i % 2 = 0 AND i < 150;",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_table_info_metadata() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("ducklake_table_info");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.test(i INTEGER); \
             INSERT INTO lake.test SELECT CAST(i AS INTEGER) FROM range(1000) AS t(i); \
             DELETE FROM lake.test WHERE i % 2 = 0;",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_duckdb_tables_metadata() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("ducklake_duckdb_tables_files");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0, METADATA_CATALOG 'ducklake_meta'); \
             CREATE TABLE lake.test(i INTEGER); \
             INSERT INTO lake.test SELECT CAST(i AS INTEGER) FROM range(100) AS t(i);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_table_cardinality_metadata() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("ducklake_table_cardinality_files");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', METADATA_CATALOG 'ducklake_meta'); \
             CREATE TABLE lake.ctas_table AS FROM range(10000); \
             CREATE TABLE lake.empty_table (i INTEGER); \
             INSERT INTO lake.empty_table VALUES (1), (2), (3);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_stats_cardinality() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("ducklake_cardinality_files");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.test(i INTEGER); \
             INSERT INTO lake.test SELECT CAST(i AS INTEGER) FROM range(1000) AS t(i);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_hidden_metadata_catalog_metadata() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("hide_metadata_default_files");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}'); \
             CREATE TABLE lake.test(i INTEGER); \
             INSERT INTO lake.test SELECT CAST(i AS INTEGER) FROM range(10) AS t(i);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_ui_catalog_query_metadata() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("ducklake_ui_catalog_query_files");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             SET threads=8; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}'); \
             CREATE TABLE lake.sample(i INTEGER, note VARCHAR);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_data_path_tag_metadata() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("ducklake_duckdb_tag_data_path_files");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', METADATA_CATALOG 'ducklake_meta'); \
             CREATE TABLE lake.test(i INTEGER); \
             INSERT INTO lake.test SELECT CAST(i AS INTEGER) FROM range(100) AS t(i);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_database_size_metadata() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("ducklake_database_size_files");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', METADATA_CATALOG 'ducklake_meta'); \
             CREATE TABLE lake.test(i INTEGER, j INTEGER); \
             INSERT INTO lake.test SELECT CAST(i AS INTEGER), CAST(i + 100 AS INTEGER) FROM range(1000) AS t(i);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_paths_metadata() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("ducklake_paths_files");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', METADATA_CATALOG 'ducklake_meta'); \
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
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_snapshot_metadata() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("ducklake_snapshots");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE SCHEMA lake.s1; \
             CREATE TABLE lake.s1.tbl(i INTEGER); \
             INSERT INTO lake.s1.tbl VALUES (42); \
             DROP TABLE lake.s1.tbl; \
             DROP SCHEMA lake.s1;",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_committed_rowid_tracking() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("ducklake_rowid_files");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', METADATA_CATALOG 'ducklake_meta'); \
             CREATE TABLE lake.test(i INTEGER); \
             BEGIN; \
             INSERT INTO lake.test SELECT CAST(i AS INTEGER) FROM range(3) t(i); \
             INSERT INTO lake.test SELECT CAST(i AS INTEGER) FROM range(5, 7) t(i); \
             COMMIT; \
             INSERT INTO lake.test SELECT CAST(i AS INTEGER) FROM range(10, 15) t(i); \
             DELETE FROM lake.test WHERE i % 2 = 1; \
             UPDATE lake.test SET i = i + 1000 WHERE i < 3 OR i > 10; \
             BEGIN; \
             UPDATE lake.test SET i = i + 2000; \
             UPDATE lake.test SET i = i + 10000 WHERE i < 3000 OR i > 3006; \
             COMMIT; \
             UPDATE lake.test SET i = CAST(rowid AS INTEGER) WHERE rowid = 5; \
             DELETE FROM lake.test WHERE rowid = 7;",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_partition_update_rowid_tracking() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("ducklake_row_id_update_2");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', METADATA_CATALOG 'ducklake_meta'); \
             CREATE OR REPLACE TABLE lake.test(i INTEGER, j INTEGER); \
             ALTER TABLE lake.test SET PARTITIONED BY (i); \
             INSERT INTO lake.test VALUES (1, 5), (2, 5); \
             MERGE INTO lake.test \
                 USING (SELECT 1 AS i, 5 AS j) AS test_updates \
                 ON lake.test.j = test_updates.j \
                 WHEN MATCHED THEN UPDATE;",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_audit_snapshot_metadata() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("ducklake_audit");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.test(a INTEGER, b VARCHAR); \
             INSERT INTO lake.test VALUES (0, 'oogie'); \
             BEGIN; \
             INSERT INTO lake.test VALUES (1, 'pedro'); \
             CALL lake.set_commit_message('Pedro', 'Inserting myself'); \
             COMMIT; \
             BEGIN; \
             INSERT INTO lake.test VALUES (2, 'Thijs'); \
             CALL lake.set_commit_message('Pedro', ''); \
             COMMIT; \
             BEGIN; \
             INSERT INTO lake.test VALUES (3, 'Mark'); \
             CALL lake.set_commit_message(NULL, 'Adding Mark'); \
             COMMIT; \
             BEGIN; \
             INSERT INTO lake.test VALUES (4, 'Gabor'); \
             CALL lake.set_commit_message(NULL, NULL); \
             COMMIT; \
             BEGIN; \
             INSERT INTO lake.test VALUES (5, 'Tom'); \
             CALL lake.set_commit_message('', ''); \
             COMMIT; \
             BEGIN; \
             INSERT INTO lake.test VALUES (9, 'Teddy'); \
             CALL lake.set_commit_message('Pedro', 'bla'); \
             CALL lake.set_commit_message('Mark', 'Inserting Teddy'); \
             COMMIT; \
             BEGIN; \
             INSERT INTO lake.test VALUES (10, 'Ollie'); \
             CALL lake.set_commit_message('Pedro', 'Inserting Ollie', extra_info => '{{''barks'':7, ''cuteness'':10}}'); \
             COMMIT; \
             BEGIN; \
             INSERT INTO lake.test VALUES (11, 'Jack Black'); \
             CALL lake.set_commit_message('Pedro', 'Inserting the greatest musician of the world.', extra_info => ''); \
             COMMIT;",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_per_table_settings_metadata() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("ducklake_per_table_settings");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.t1(str VARCHAR); \
             CREATE TABLE lake.t2(str VARCHAR); \
             CREATE SCHEMA lake.s1; \
             CREATE TABLE lake.s1.t1(str VARCHAR); \
             CREATE TABLE lake.s1.t2(str VARCHAR); \
             CALL lake.set_option('parquet_compression', 'uncompressed'); \
             CALL lake.set_option('parquet_compression', 'zstd', table_name => 't1'); \
             CALL lake.set_option('parquet_compression', 'lz4', schema => 's1'); \
             CALL lake.set_option('parquet_compression', 'gzip', schema => 's1', table_name => 't1');",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_persisted_parquet_options_metadata() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("ducklake_parquet_options");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CALL lake.set_option('parquet_row_group_size_bytes', '10KB'); \
             CALL lake.set_option('parquet_compression', 'zstd'); \
             CALL lake.set_option('parquet_version', '2'); \
             CALL lake.set_option('parquet_compression_level', '17'); \
             CALL lake.set_option('parquet_row_group_size', '64000');",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_unknown_metadata_key_options() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("ducklake_unknown_options");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             INSERT INTO __ducklake_metadata_lake.ducklake_metadata (key, value) \
             VALUES ('mykey', 'myvalue'), ('another_unknown', 'v2');",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_comment_tags_metadata() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("ducklake_comment_tags");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.tbl(i INTEGER); \
             INSERT INTO __ducklake_metadata_lake.ducklake_tag \
             SELECT table_id, \
                    (SELECT max(snapshot_id) FROM __ducklake_metadata_lake.ducklake_snapshot), \
                    NULL, \
                    'owner', \
                    'alice' \
             FROM __ducklake_metadata_lake.ducklake_table \
             WHERE table_name = 'tbl' AND end_snapshot IS NULL; \
             COMMENT ON TABLE lake.tbl IS 'my comment'; \
             COMMENT ON TABLE lake.tbl IS 'updated comment'; \
             COMMENT ON COLUMN lake.tbl.i IS 'col comment'; \
             CREATE VIEW lake.v AS SELECT i FROM lake.tbl; \
             COMMENT ON VIEW lake.v IS 'view comment';",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_comment_committed_metadata_semantics() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("ducklake_comment_semantics");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             USE lake; \
             CREATE TABLE dup(a INTEGER); \
             BEGIN; \
             COMMENT ON TABLE dup IS 'first'; \
             COMMENT ON TABLE dup IS 'second'; \
             COMMIT; \
             BEGIN; \
             COMMENT ON COLUMN dup.a IS 'col first'; \
             COMMENT ON COLUMN dup.a IS 'col second'; \
             COMMIT; \
             CREATE VIEW dup_view AS SELECT * FROM dup; \
             BEGIN; \
             COMMENT ON VIEW dup_view IS 'view first'; \
             COMMENT ON VIEW dup_view IS 'view second'; \
             COMMIT; \
             CREATE TABLE schema_test(a INTEGER, b VARCHAR); \
             COMMENT ON TABLE schema_test IS 'table comment'; \
             COMMENT ON COLUMN schema_test.a IS 'column a comment'; \
             COMMENT ON TABLE schema_test IS NULL; \
             COMMENT ON COLUMN schema_test.a IS NULL; \
             CREATE VIEW schema_view AS SELECT * FROM schema_test; \
             COMMENT ON VIEW schema_view IS 'view comment'; \
             COMMENT ON VIEW schema_view IS NULL; \
             ALTER TABLE schema_test ADD COLUMN c BIGINT; \
             CREATE TABLE mixed_test(a INTEGER, b VARCHAR); \
             COMMENT ON TABLE mixed_test IS 'first comment'; \
             ALTER TABLE mixed_test ADD COLUMN c BIGINT; \
             COMMENT ON COLUMN mixed_test.c IS 'c column comment'; \
             COMMENT ON TABLE mixed_test IS 'updated comment'; \
             ALTER TABLE mixed_test RENAME COLUMN b TO b_renamed; \
             COMMENT ON TABLE mixed_test IS NULL; \
             CREATE VIEW mixed_view AS SELECT * FROM mixed_test; \
             COMMENT ON VIEW mixed_view IS 'view comment'; \
             COMMENT ON VIEW mixed_view IS 'updated view comment'; \
             COMMENT ON VIEW mixed_view IS NULL; \
             ALTER TABLE mixed_test RENAME COLUMN b_renamed TO b_renamed_again; \
             CREATE TABLE same_txn(a INTEGER, b VARCHAR); \
             BEGIN; \
             COMMENT ON TABLE same_txn IS 'my table comment'; \
             ALTER TABLE same_txn ADD COLUMN c BIGINT; \
             COMMENT ON COLUMN same_txn.c IS 'new column comment'; \
             COMMIT; \
             BEGIN; \
             CREATE VIEW same_view AS SELECT * FROM same_txn; \
             COMMENT ON VIEW same_view IS 'new view comment'; \
             COMMIT; \
             ALTER TABLE same_txn ADD COLUMN d BIGINT; \
             CREATE VIEW drop_v AS SELECT 1 AS i; \
             COMMENT ON VIEW drop_v IS 'my view comment'; \
             DROP VIEW drop_v; \
             CREATE TABLE rename_t(i INTEGER); \
             CREATE VIEW rename_v AS SELECT * FROM rename_t; \
             COMMENT ON VIEW rename_v IS 'view comment'; \
             ALTER VIEW rename_v RENAME TO rename_v2; \
             CREATE TABLE rename_txn_t(i INTEGER); \
             BEGIN; \
             CREATE VIEW rename_txn_v AS SELECT * FROM rename_txn_t; \
             COMMENT ON VIEW rename_txn_v IS 'txn view comment'; \
             ALTER VIEW rename_txn_v RENAME TO rename_txn_v2; \
             COMMIT;",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_add_files_table_changes() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("ducklake_add_files_table_changes");
        std::fs::create_dir(&data_path).ok()?;
        let source_path = tmp.path().join("table_changes.parquet");

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}'); \
             CREATE TABLE lake.test(i INTEGER, j INTEGER); \
             COPY (SELECT 42 j, 84 i) TO '{}'; \
             CALL ducklake_add_data_files('lake', 'test', '{}');",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
            escape_sql_path(&source_path),
            escape_sql_path(&source_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_add_files_add_rollback() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("add_rollback");
        std::fs::create_dir(&data_path).ok()?;
        let source_path = data_path.join("file.parquet");

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}'); \
             CREATE TABLE lake.test(col1 INTEGER, col2 VARCHAR); \
             INSERT INTO lake.test VALUES (1, '2'); \
             COPY (SELECT 200 col1, 'world' col2 LIMIT 1) TO '{}'; \
             BEGIN; \
             CALL ducklake_add_data_files('lake', 'test', '{}'); \
             ROLLBACK;",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
            escape_sql_path(&source_path),
            escape_sql_path(&source_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_add_column_transaction_local() -> Option<Self> {
        Self::try_new_with_attached_sql(
            "ducklake_add_col_tl_files",
            "",
            "CREATE TABLE lake.test(col1 INTEGER); \
             BEGIN; \
             INSERT INTO lake.test VALUES (42); \
             ALTER TABLE lake.test ADD COLUMN new_col2 INTEGER; \
             COMMIT;",
        )
    }

    fn try_new_for_comment_then_drop_same_transaction() -> Option<Self> {
        Self::try_new_with_attached_sql(
            "comment_then_drop",
            "",
            "CREATE TABLE lake.t (i INT); \
             INSERT INTO lake.t VALUES (1), (2); \
             BEGIN; \
             COMMENT ON TABLE lake.t IS 'foo'; \
             DROP TABLE lake.t; \
             COMMIT; \
             CREATE TABLE lake.t (i INT); \
             INSERT INTO lake.t VALUES (1), (2); \
             CREATE VIEW lake.v AS SELECT * FROM lake.t; \
             BEGIN; \
             COMMENT ON VIEW lake.v IS 'foo'; \
             DROP VIEW lake.v; \
             COMMIT; \
             CREATE TABLE lake.t_rename (i INT); \
             INSERT INTO lake.t_rename VALUES (1), (2); \
             BEGIN; \
             ALTER TABLE lake.t_rename RENAME TO t_rename2; \
             DROP TABLE lake.t_rename2; \
             COMMIT; \
             CREATE TABLE lake.base_for_view (i INT); \
             INSERT INTO lake.base_for_view VALUES (1), (2); \
             CREATE VIEW lake.v_rename AS SELECT * FROM lake.base_for_view; \
             BEGIN; \
             ALTER VIEW lake.v_rename RENAME TO v_rename2; \
             DROP VIEW lake.v_rename2; \
             COMMIT;",
        )
    }

    fn try_new_for_rename_entity_transaction() -> Option<Self> {
        Self::try_new_with_attached_sql(
            "ducklake_rename_files",
            ", METADATA_CATALOG 'ducklake_meta'",
            "CREATE TABLE lake.view_base_table AS SELECT * FROM range(42); \
             CREATE TABLE lake.original_table AS SELECT * FROM range(84); \
             CREATE VIEW lake.original_view AS SELECT * FROM lake.view_base_table; \
             BEGIN; \
             ALTER TABLE lake.original_table RENAME TO new_table_name; \
             ALTER VIEW lake.original_view RENAME TO new_view_name; \
             COMMIT;",
        )
    }

    fn try_new_for_rename_table_within_transaction() -> Option<Self> {
        Self::try_new_with_attached_sql(
            "ducklake_rename_files",
            ", METADATA_CATALOG 'ducklake_meta'",
            "CREATE TABLE lake.tbl(i INTEGER); \
             INSERT INTO lake.tbl VALUES (999), (100); \
             BEGIN TRANSACTION; \
             ALTER TABLE lake.tbl RENAME TO tbl2; \
             COMMIT;",
        )
    }

    fn try_new_for_basic_transaction() -> Option<Self> {
        Self::try_new_with_attached_sql(
            "ducklake_tl_files",
            ", METADATA_CATALOG 'ducklake_meta', DATA_INLINING_ROW_LIMIT 0",
            "BEGIN; \
             CREATE TABLE lake.test(i INTEGER, j INTEGER); \
             ROLLBACK; \
             CREATE TABLE lake.test(i INTEGER, j INTEGER); \
             BEGIN; \
             INSERT INTO lake.test VALUES (42, 84); \
             ROLLBACK;",
        )
    }

    fn try_new_for_transaction_insert_update_delete() -> Option<Self> {
        Self::try_new_with_attached_sql(
            "transaction_insert_update_delete",
            ", METADATA_CATALOG 'metadata'",
            "CREATE TABLE lake.t1(c1 INTEGER); \
             BEGIN; \
             INSERT INTO lake.t1 VALUES (1), (2); \
             UPDATE lake.t1 SET c1 = 3 WHERE c1 = 1; \
             DELETE FROM lake.t1 WHERE c1 = 2; \
             COMMIT;",
        )
    }

    fn try_new_for_create_conflict() -> Option<Self> {
        let fixture = Self::try_new_with_attached_sql(
            "ducklake_conflict_files",
            ", METADATA_CATALOG 'ducklake_meta'",
            "CREATE TABLE lake.test(i INTEGER, j INTEGER);",
        )?;

        let err = fixture.duckdb_query_error("CREATE TABLE lake.test(i VARCHAR)");
        assert!(
            err.contains("already exists"),
            "unexpected DuckDB conflict error: {err}"
        );

        fixture.run_duckdb_attached("CREATE TABLE IF NOT EXISTS lake.test(i VARCHAR)")?;
        fixture.run_duckdb_attached("CREATE OR REPLACE TABLE lake.test(i VARCHAR)")?;

        let err = fixture.duckdb_query_error("CREATE VIEW lake.test AS SELECT 42");
        assert!(
            err.contains("already exists"),
            "unexpected DuckDB table/view conflict error: {err}"
        );

        fixture.run_duckdb_attached("CREATE VIEW lake.v1 AS SELECT 42")?;
        fixture.run_duckdb_attached("CREATE VIEW IF NOT EXISTS lake.v1 AS SELECT 84")?;
        let view_rows = fixture.duckdb_query_sqllogic_rows("SELECT * FROM lake.v1");
        assert_eq!(view_rows, vec![vec!["42".to_string()]]);

        fixture.run_duckdb_attached("CREATE OR REPLACE VIEW lake.v1 AS SELECT 84")?;
        let view_rows = fixture.duckdb_query_sqllogic_rows("SELECT * FROM lake.v1");
        assert_eq!(view_rows, vec![vec!["84".to_string()]]);

        let err = fixture.duckdb_query_error("CREATE TABLE lake.v1(i INT)");
        assert!(
            err.contains("already exists"),
            "unexpected DuckDB view/table conflict error: {err}"
        );
        fixture.run_duckdb_attached("DROP VIEW lake.v1")?;

        let err = fixture.duckdb_query_error(
            "BEGIN; \
             CREATE VIEW lake.v1 AS SELECT 42; \
             CREATE VIEW lake.v1 AS SELECT 84",
        );
        assert!(
            err.contains("already exists"),
            "unexpected DuckDB transaction-local view conflict error: {err}"
        );

        let err = fixture.duckdb_query_error(
            "BEGIN; \
             CREATE TABLE lake.t1 AS SELECT 42; \
             CREATE VIEW lake.t1 AS SELECT 84",
        );
        assert!(
            err.contains("already exists"),
            "unexpected DuckDB transaction-local table/view conflict error: {err}"
        );

        Some(fixture)
    }

    fn try_new_for_multiple_column_changes() -> Option<Self> {
        Self::try_new_with_attached_sql(
            "multiple_column_changes",
            ", METADATA_CATALOG 'ducklake_meta'",
            "CREATE TABLE lake.message ( \
                 id INT NOT NULL, \
                 user_id INT NOT NULL \
             ); \
             BEGIN; \
             ALTER TABLE lake.message ALTER COLUMN user_id TYPE BIGINT; \
             ALTER TABLE lake.message ALTER COLUMN user_id SET DEFAULT 123; \
             COMMIT; \
             INSERT INTO lake.message(id) VALUES (1);",
        )
    }

    fn try_new_for_transaction_inlining() -> Option<Self> {
        Self::try_new_with_attached_sql(
            "transaction_inlining",
            ", DATA_INLINING_ROW_LIMIT 1000",
            "BEGIN TRANSACTION; \
             CREATE TABLE lake.repro_table (yr INTEGER); \
             ALTER TABLE lake.repro_table SET PARTITIONED BY (yr); \
             INSERT INTO lake.repro_table VALUES (2025), (2026), (2027); \
            COMMIT;",
        )
    }

    fn try_new_for_partitioned_inlined_flush() -> Option<Self> {
        Self::try_new_with_attached_sql(
            "partitioned_inlined_flush",
            ", DATA_INLINING_ROW_LIMIT 1000",
            "CREATE TABLE lake.partitioned_tbl(id INTEGER, ts TIMESTAMP, label VARCHAR); \
             ALTER TABLE lake.partitioned_tbl SET PARTITIONED BY (year(ts), month(ts)); \
             INSERT INTO lake.partitioned_tbl VALUES \
                 (1, TIMESTAMP '2020-01-01 00:00:00', 'jan-a'), \
                 (2, TIMESTAMP '2020-01-15 00:00:00', 'jan-b'), \
                 (3, TIMESTAMP '2020-02-01 00:00:00', 'feb-a'), \
                 (4, TIMESTAMP '2020-02-20 00:00:00', 'feb-b'), \
                 (5, TIMESTAMP '2021-01-01 00:00:00', 'next-jan');",
        )
    }

    fn try_new_for_update_null_column() -> Option<Self> {
        Self::try_new_with_attached_sql(
            "update_null_column",
            ", DATA_INLINING_ROW_LIMIT 0",
            "CREATE TABLE lake.test (active BOOLEAN); \
             INSERT INTO lake.test (active) VALUES (false); \
             CREATE TABLE lake.t (id BIGINT, tag VARCHAR); \
             INSERT INTO lake.t (id) VALUES (1); \
             UPDATE lake.t SET tag = 'new';",
        )
    }

    fn try_new_for_add_files_complex_nested_stats() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("stats_data");
        std::fs::create_dir(&data_path).ok()?;
        let file1_path = tmp.path().join("file1.parquet");
        let file2_path = tmp.path().join("file2.parquet");

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', METADATA_CATALOG 'metadata'); \
             CREATE TABLE lake.test_table( \
                 data_array DOUBLE[], \
                 diagnostics STRUCT(\"key\" VARCHAR, \"value\" VARCHAR)[], \
                 seq_num UINTEGER \
             ); \
             COPY (SELECT \
                 [1.0::DOUBLE, 2.0] AS data_array, \
                 [{{'key': 'status', 'value': 'active'}}] AS diagnostics, \
                 100::UINTEGER AS seq_num \
             ) TO '{}'; \
             COPY (SELECT \
                 [3.0::DOUBLE, 4.0, 5.0] AS data_array, \
                 [{{'key': 'type', 'value': 'test'}}, {{'key': 'state', 'value': 'running'}}] AS diagnostics, \
                 200::UINTEGER AS seq_num \
             ) TO '{}'; \
             CALL ducklake_add_data_files('lake', 'test_table', '{}'); \
             CALL ducklake_add_data_files('lake', 'test_table', '{}');",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
            escape_sql_path(&file1_path),
            escape_sql_path(&file2_path),
            escape_sql_path(&file1_path),
            escape_sql_path(&file2_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_global_stats() -> Option<Self> {
        Self::try_new_for_global_stats_with_tables(
            "ducklake_global_stats",
            &[
                "CREATE TABLE lake.test(i INTEGER)",
                "CREATE TABLE lake.dates(d DATE)",
                "CREATE TABLE lake.strings(s VARCHAR)",
                "CREATE TABLE lake.tinyints(d TINYINT)",
                "CREATE TABLE lake.decimals(d DECIMAL(18, 2))",
                "CREATE TABLE lake.booleans(d BOOLEAN)",
                "CREATE TABLE lake.timestamps(d TIMESTAMP)",
            ],
        )
    }

    fn try_new_for_global_stats_transactions() -> Option<Self> {
        Self::try_new_for_global_stats_with_tables(
            "ducklake_global_stats_transactions",
            &["CREATE TABLE lake.test(i INTEGER)"],
        )
    }

    fn try_new_for_global_stats_with_tables(data_dir: &str, tables: &[&str]) -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join(data_dir);
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let mut sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', METADATA_CATALOG 'ducklake_meta', DATA_INLINING_ROW_LIMIT 0);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        for table in tables {
            sql.push_str(table);
            sql.push(';');
        }
        fixture.run_duckdb(&sql)?;
        fixture.persist_data_inlining_row_limit(0)?;
        Some(fixture)
    }

    fn try_new_for_data_inlining_table_stats() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("table_stats");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 10, METADATA_CATALOG 'ducklake_meta'); \
             CREATE TABLE lake.t(a INTEGER); \
             INSERT INTO lake.t VALUES (0); \
             INSERT INTO lake.t VALUES (1); \
             INSERT INTO lake.t VALUES (2);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        fixture.persist_data_inlining_row_limit(10)?;
        Some(fixture)
    }

    fn try_new_for_data_inlining_table_changes() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("ducklake_inlining_table_changes_files");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 10); \
             CREATE TABLE lake.test(i INTEGER);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        fixture.persist_data_inlining_row_limit(0)?;
        Some(fixture)
    }

    fn try_new_for_data_inlining_constraints() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("ducklake_inlining_constraint_files");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', METADATA_CATALOG 'ducklake_meta', DATA_INLINING_ROW_LIMIT 10); \
             CREATE TABLE lake.test(i INTEGER, j INTEGER NOT NULL);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        fixture.persist_data_inlining_row_limit(10)?;
        Some(fixture)
    }

    fn try_new_for_data_inlining_large() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("ducklake_inlining_large_files");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', METADATA_CATALOG 'ducklake_meta', DATA_INLINING_ROW_LIMIT 999999); \
             CREATE TABLE lake.test(i INTEGER);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        fixture.persist_data_inlining_row_limit(999999)?;
        Some(fixture)
    }

    fn try_new_for_inlining_global_options() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("inlining_global_options");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 2); \
             USE lake; \
             CREATE TABLE example (key VARCHAR, value VARCHAR); \
             INSERT INTO example (key, value) VALUES ('foo', 'bar'); \
             INSERT INTO example (key, value) VALUES ('baz', 'qux'); \
             CREATE TABLE example_2 (key VARCHAR, value VARCHAR); \
             INSERT INTO example_2 (key, value) VALUES ('foo', 'bar'); \
             INSERT INTO example_2 (key, value) VALUES ('baz', 'qux'); \
             CREATE SCHEMA s1; \
             CREATE TABLE s1.example (key VARCHAR, value VARCHAR); \
             INSERT INTO s1.example (key, value) VALUES ('foo', 'bar'); \
             INSERT INTO s1.example (key, value) VALUES ('baz', 'qux'); \
             CREATE TABLE s1.example_2 (key VARCHAR, value VARCHAR); \
             INSERT INTO s1.example_2 (key, value) VALUES ('foo', 'bar'); \
             INSERT INTO s1.example_2 (key, value) VALUES ('baz', 'qux'); \
             CREATE TABLE s1.example_3 (key VARCHAR, value VARCHAR); \
             INSERT INTO s1.example_3 (key, value) VALUES ('foo', 'bar'); \
             INSERT INTO s1.example_3 (key, value) VALUES ('baz', 'qux');",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        fixture.persist_data_inlining_row_limit(2)?;
        Some(fixture)
    }

    fn try_new_for_inlining_issue_on_empty_inline() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("inlining_issue_on_empty_inline");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 10); \
             USE lake; \
             CREATE TABLE tbl(col INTEGER); \
             INSERT INTO tbl VALUES (1), (2), (3);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        fixture.persist_data_inlining_row_limit(10)?;
        Some(fixture)
    }

    fn try_new_for_merge_adjacent_after_add_files_schema_evolution() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("merge_adj_schema_evo");
        std::fs::create_dir(&data_path).ok()?;
        let external1_path = tmp.path().join("external1.parquet");
        let external2_path = tmp.path().join("external2.parquet");

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             COPY ( \
                 SELECT CAST(i AS INTEGER) AS id, \
                        'ext_' || CAST(i AS VARCHAR) AS name, \
                        CAST(i AS DOUBLE) * 1.5 AS score \
                 FROM range(50) AS t(i) \
             ) TO '{}'; \
             COPY ( \
                 SELECT CAST(i + 50 AS INTEGER) AS id, \
                        'ext_' || CAST(i + 50 AS VARCHAR) AS name, \
                        CAST(i + 50 AS DOUBLE) * 1.5 AS score \
                 FROM range(50) AS t(i) \
             ) TO '{}'; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 50); \
             CREATE TABLE lake.t AS SELECT * FROM read_parquet('{}') WITH NO DATA; \
             CALL ducklake_add_data_files('lake', 't', '{}'); \
             CALL ducklake_add_data_files('lake', 't', '{}'); \
             UPDATE lake.t SET score = score + 1000 WHERE id < 20; \
             DELETE FROM lake.t WHERE id >= 90; \
             CALL ducklake_flush_inlined_data('lake'); \
             INSERT INTO lake.t \
                 SELECT CAST(i + 200 AS INTEGER), \
                        'new_' || CAST(i AS VARCHAR), \
                        CAST(i AS DOUBLE) * 0.5 \
                 FROM range(30) AS t(i); \
             CALL ducklake_flush_inlined_data('lake'); \
             ALTER TABLE lake.t ADD COLUMN category VARCHAR; \
             UPDATE lake.t SET category = CASE WHEN score > 500 THEN 'high' ELSE 'low' END; \
             CALL ducklake_flush_inlined_data('lake'); \
             CREATE TABLE lake.t2 AS SELECT * FROM read_parquet('{}') WITH NO DATA; \
             CALL ducklake_add_data_files('lake', 't2', '{}'); \
             UPDATE lake.t2 SET name = 'updated_' || CAST(id AS VARCHAR);",
            escape_sql_path(&external1_path),
            escape_sql_path(&external2_path),
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
            escape_sql_path(&external1_path),
            escape_sql_path(&external1_path),
            escape_sql_path(&external2_path),
            escape_sql_path(&external1_path),
            escape_sql_path(&external1_path),
        );
        fixture.run_duckdb(&sql)?;
        fixture.persist_data_inlining_row_limit(50)?;
        Some(fixture)
    }

    fn try_new_for_delete_file_stats() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("data");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.test AS SELECT CAST(i AS INTEGER) id FROM range(2000) AS t(i); \
             INSERT INTO lake.test SELECT CAST(i AS INTEGER) id FROM range(15000, 16000) AS t(i);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_deletion_inlining_basic() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("test_deletion_inlining");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 10, METADATA_CATALOG 'ducklake_meta'); \
             CREATE TABLE lake.t AS SELECT range a FROM range(50);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        fixture.persist_data_inlining_row_limit(10)?;
        Some(fixture)
    }

    fn try_new_for_deletion_inlining_table_deletes() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("deletion_inlining_changes");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 5, METADATA_CATALOG 'ducklake_meta'); \
             CREATE TABLE lake.t AS SELECT range i FROM range(20); \
             INSERT INTO lake.t SELECT range + 100 FROM range(15);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        fixture.persist_data_inlining_row_limit(5)?;
        Some(fixture)
    }

    fn try_new_for_deletion_inlining_concurrent() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("deletion_inlining_concurrent");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 10, METADATA_CATALOG 'ducklake_meta'); \
             CREATE TABLE lake.t AS SELECT range a FROM range(50);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        fixture.persist_data_inlining_row_limit(10)?;
        Some(fixture)
    }

    fn try_new_for_deletion_inlining_concurrent_retry() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("deletion_inlining_concurrent_retry");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 10, METADATA_CATALOG 'ducklake_meta'); \
             CREATE TABLE lake.t0 AS SELECT range a FROM range(50); \
             CREATE TABLE lake.t1 AS SELECT range a FROM range(50); \
             CREATE TABLE lake.t2 AS SELECT range a FROM range(50);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        fixture.persist_data_inlining_row_limit(10)?;
        Some(fixture)
    }

    fn try_new_for_deletion_inlining_transaction() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("test_deletion_inlining_transaction");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 10, METADATA_CATALOG 'ducklake_meta'); \
             CREATE TABLE lake.t AS SELECT range a FROM range(50);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        fixture.persist_data_inlining_row_limit(10)?;
        Some(fixture)
    }

    fn try_new_for_deletion_from_inlined_insertion() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("test_deletion_from_inlined_insertion");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 10); \
             CREATE TABLE lake.t1 (a INTEGER); \
             INSERT INTO lake.t1 VALUES (1), (2), (3);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        fixture.persist_data_inlining_row_limit(10)?;
        Some(fixture)
    }

    fn try_new_for_deletion_from_file_and_inserted_inlining(non_sequential: bool) -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join(if non_sequential {
            "test_deletion_from_file_and_inserted_inlining_non_sequential"
        } else {
            "test_deletion_from_file_and_inserted_inlining"
        });
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let create_sql = if non_sequential {
            "CREATE TABLE lake.t AS \
             SELECT * FROM (VALUES (42), (17), (89), (3), (156), (71), (28), (200), (55), (102)) AS v(a); \
             INSERT INTO lake.t VALUES (999), (500), (777);"
        } else {
            "CREATE TABLE lake.t AS SELECT range a FROM range(10); \
             INSERT INTO lake.t VALUES (11), (12), (13);"
        };
        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 5, METADATA_CATALOG 'ducklake_meta'); \
             {create_sql}",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        fixture.persist_data_inlining_row_limit(5)?;
        Some(fixture)
    }

    fn try_new_for_deletion_from_inlined_multiple_snapshots() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp
            .path()
            .join("test_deletion_from_inlined_multiple_snapshots");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 10); \
             CREATE TABLE lake.t1 (a INTEGER); \
             INSERT INTO lake.t1 VALUES (1), (2), (3), (1), (2), (3), (5), (6);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        fixture.persist_data_inlining_row_limit(10)?;
        Some(fixture)
    }

    fn try_new_for_deletion_multiple_tables() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("test_deletion_multiple_tables");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 10); \
             CREATE TABLE lake.t1 (a INTEGER); \
             CREATE TABLE lake.t2 (a INTEGER); \
             INSERT INTO lake.t1 VALUES (1), (2), (3), (1), (2), (3), (5), (6); \
             INSERT INTO lake.t2 VALUES (1), (2), (3), (1), (2), (3), (5), (6);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        fixture.persist_data_inlining_row_limit(10)?;
        Some(fixture)
    }

    fn try_new_for_deletion_inlining_partitions() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("ducklake_deletion_inlining_partitions");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 10, METADATA_CATALOG 'ducklake_meta'); \
             CREATE TABLE lake.partitioned_tbl(id INTEGER, ts TIMESTAMP, val VARCHAR); \
             ALTER TABLE lake.partitioned_tbl SET PARTITIONED BY (year(ts), month(ts)); \
             INSERT INTO lake.partitioned_tbl \
                 SELECT CAST(i AS INTEGER), TIMESTAMP '2020-01-15' + interval (i) minutes, concat('val_', i) \
                 FROM range(50) t(i); \
             INSERT INTO lake.partitioned_tbl \
                 SELECT CAST(i + 100 AS INTEGER), TIMESTAMP '2020-02-15' + interval (i) minutes, concat('val_', i + 100) \
                 FROM range(50) t(i); \
             INSERT INTO lake.partitioned_tbl \
                 SELECT CAST(i + 200 AS INTEGER), TIMESTAMP '2021-01-15' + interval (i) minutes, concat('val_', i + 200) \
                 FROM range(50) t(i);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        fixture.persist_data_inlining_row_limit(10)?;
        Some(fixture)
    }

    fn try_new_for_deletion_inlining_stats() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("deletion_inlining_stats");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 10, METADATA_CATALOG 'ducklake_meta'); \
             CREATE TABLE lake.t AS SELECT CAST(range AS INTEGER) a FROM range(50);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        fixture.persist_data_inlining_row_limit(10)?;
        Some(fixture)
    }

    fn try_new_for_deletion_inlining_large() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("deletion_inlining_large");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 3000, METADATA_CATALOG 'ducklake_meta'); \
             CREATE TABLE lake.t AS \
                 SELECT CAST(range AS INTEGER) a, CAST(range * 2 AS INTEGER) b FROM range(10000);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        fixture.persist_data_inlining_row_limit(3000)?;
        Some(fixture)
    }

    fn try_new_for_deletion_inlining_multiple_files_flush() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("test_multiple_files_flush");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 10, METADATA_CATALOG 'ducklake_meta'); \
             CREATE TABLE lake.t1 AS \
                 SELECT CAST(range AS INTEGER) a, concat('multi_flush_', range) b \
                 FROM range(50); \
             INSERT INTO lake.t1 \
                 SELECT CAST(range + 100 AS INTEGER) a, concat('multi_flush_', range + 100) b \
                 FROM range(50);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        fixture.persist_data_inlining_row_limit(10)?;
        Some(fixture)
    }

    fn try_new_for_delete_legacy_missing_mapping_after_rename_add_files() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp
            .path()
            .join("delete_legacy_missing_mapping_after_rename_add_files");
        std::fs::create_dir(&data_path).ok()?;
        let source_path = tmp
            .path()
            .join("delete_legacy_missing_mapping_after_rename_add_files_source.parquet");

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', METADATA_CATALOG 'ducklake_meta', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.t(old_id INTEGER, payload VARCHAR); \
             COPY (SELECT 42 AS old_id, 'old' AS payload UNION ALL SELECT 43 AS old_id, 'old2' AS payload) TO '{}'; \
             CALL ducklake_add_data_files('lake', 't', '{}'); \
             ALTER TABLE lake.t RENAME COLUMN old_id TO id; \
             UPDATE ducklake_meta.ducklake_data_file SET mapping_id = NULL;",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
            escape_sql_path(&source_path),
            escape_sql_path(&source_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_empty_delete() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("data");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.test AS SELECT CAST(i AS INTEGER) id FROM range(1000) AS t(i);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_deletion_inlining_alter() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("deletion_inlining_alter");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 10, METADATA_CATALOG 'ducklake_meta'); \
             CREATE TABLE lake.t AS \
                 SELECT CAST(range AS INTEGER) i, CAST(range * 2 AS INTEGER) j FROM range(50);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        fixture.persist_data_inlining_row_limit(10)?;
        Some(fixture)
    }

    fn try_new_for_deletion_inlining_compaction() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("test_deletion_inlining_txn");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 2, METADATA_CATALOG 'ducklake_meta'); \
             CREATE TABLE lake.t AS SELECT CAST(range AS INTEGER) a FROM range(50);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        fixture.persist_data_inlining_row_limit(2)?;
        Some(fixture)
    }

    fn try_new_for_basic_update() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("data");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.test AS \
             SELECT CAST(1000 + i AS BIGINT) AS id, CAST(i % 10 AS BIGINT) AS val \
             FROM range(1000) AS t(i);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_not_null_constraints() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("ducklake_not_null_files");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.test(i INTEGER NOT NULL, j INTEGER); \
             INSERT INTO lake.test VALUES (42, NULL);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_not_null_drop_column_constraints() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("ducklake_not_null_drop_files");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.test(i INTEGER NOT NULL, j INTEGER, k INTEGER NOT NULL); \
             INSERT INTO lake.test VALUES (42, NULL, 3);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_table_changes() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("ducklake_table_changes_files");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.test(i INTEGER);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        fixture.persist_data_inlining_row_limit(0)?;
        Some(fixture)
    }

    fn try_new_for_table_insertions() -> Option<Self> {
        Self::try_new_for_table_changes_setup(
            "ducklake_table_insertions_files",
            "CREATE TABLE lake.test(i INTEGER);",
        )
    }

    fn try_new_for_lower_timestamp() -> Option<Self> {
        Self::try_new_for_table_changes_setup(
            "ducklake_lower_timestamp",
            "CREATE TABLE lake.repro(foo INTEGER, bar VARCHAR);",
        )
    }

    fn try_new_for_table_changes_view() -> Option<Self> {
        Self::try_new_for_table_changes_setup(
            "ducklake_table_changes_view_files",
            "CREATE SCHEMA lake.s; \
             CREATE TABLE lake.s.items (id INTEGER, name VARCHAR); \
             INSERT INTO lake.s.items VALUES (1, 'Alice'), (2, 'Bob');",
        )
    }

    fn try_new_for_table_deletions_projection_order() -> Option<Self> {
        Self::try_new_for_table_changes_setup(
            "ducklake_projection_order",
            "CREATE TABLE lake.d (k INTEGER, v INTEGER);",
        )
    }

    fn try_new_for_table_changes_window_partition() -> Option<Self> {
        Self::try_new_for_table_changes_setup(
            "window_partition_row_loss_files",
            "CREATE TABLE lake.t (id INTEGER, val INTEGER);",
        )
    }

    fn try_new_for_table_changes_setup(data_dir_name: &str, setup_sql: &str) -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join(data_dir_name);
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             {setup_sql}",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        fixture.persist_data_inlining_row_limit(0)?;
        Some(fixture)
    }

    fn try_new_for_update_join_duplicates() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("ducklake_update_join_files");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.test AS SELECT CAST(i AS BIGINT) id FROM range(10) AS t(i); \
             CREATE TABLE lake.test_distinct AS SELECT CAST(i AS BIGINT) id FROM range(10) AS t(i); \
             CREATE TABLE lake.test_dup AS SELECT CAST(1 AS BIGINT) AS id;",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_update_expression() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("data");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.monthly_sales(empid INT, amount INT, month TEXT, status TEXT); \
             INSERT INTO lake.monthly_sales VALUES (1, 10000, '1-JAN', 'regular');",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_update_partitioning() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("data");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.partitioned_tbl(part_key INTEGER, values VARCHAR); \
             ALTER TABLE lake.partitioned_tbl SET PARTITIONED BY (part_key); \
             INSERT INTO lake.partitioned_tbl \
             SELECT CAST(i % 2 AS INTEGER), concat('thisisastring_', CAST(i AS VARCHAR)) \
             FROM range(10000) AS t(i);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_multi_key_partition() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("ducklake_mk_partitioning");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0, METADATA_CATALOG 'ducklake_metadata'); \
             CREATE TABLE lake.partitioned_tbl(a INTEGER, b INTEGER, c INTEGER, values VARCHAR); \
             ALTER TABLE lake.partitioned_tbl SET PARTITIONED BY (a, b, c);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_multi_key_merge() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("multi_key_merge");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.sales_data( \
                 sale_id INTEGER, \
                 product_name VARCHAR, \
                 country VARCHAR \
             ); \
             ALTER TABLE lake.sales_data SET PARTITIONED BY (product_name, country); \
             INSERT INTO lake.sales_data VALUES (1, 'Laptop', 'UK'), (2, 'Mouse', 'GR'); \
             INSERT INTO lake.sales_data VALUES (3, 'Monitor', 'ES'), (4, 'Laptop', 'UK');",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_merge_update_insert() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("merge_update_insert");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.stock(item_id INTEGER, balance INTEGER); \
             INSERT INTO lake.stock VALUES (10, 2200), (20, 1900); \
             CREATE TABLE lake.buy(item_id INTEGER, volume INTEGER); \
             INSERT INTO lake.buy VALUES (10, 1000), (30, 300);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_merge_partition() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("merge_partition");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.my_timeseries(ts TIMESTAMP, x DOUBLE); \
             ALTER TABLE lake.my_timeseries SET PARTITIONED BY (year(ts)); \
             INSERT INTO lake.my_timeseries VALUES ('2025-09-15', 42); \
             CREATE TABLE lake.my_timeseries_full(ts TIMESTAMP, x DOUBLE, y DOUBLE); \
             INSERT INTO lake.my_timeseries_full VALUES ('2025-09-15', 43, 39);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_merge_multi_partition_timestamp() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("merge_partition_bug");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.t(id INTEGER, ts TIMESTAMP); \
             ALTER TABLE lake.t SET PARTITIONED BY (year(ts), month(ts)); \
             INSERT INTO lake.t VALUES (1, '2025-01-15');",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_merge_partition_update() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("merge_partition_update");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.my_timeseries(ts TIMESTAMP, x DOUBLE); \
             ALTER TABLE lake.my_timeseries SET PARTITIONED BY (year(ts)); \
             INSERT INTO lake.my_timeseries VALUES ('2025-09-17', 42);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_merge_timestamp() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("merge_timestamp");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.t(id UUID, ts TIMESTAMPTZ); \
             ALTER TABLE lake.t SET PARTITIONED BY (year(ts), month(ts));",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_merge_into_tpch_equivalent() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("merge_into_tpch_equivalent");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.random_lineitem( \
                 l_orderkey INTEGER, \
                 l_linenumber INTEGER, \
                 l_quantity INTEGER, \
                 l_discount DOUBLE, \
                 l_comment VARCHAR \
             ); \
             INSERT INTO lake.random_lineitem VALUES \
                 (1, 1, 10, 0.10, 'old'), \
                 (2, 1, 20, 0.20, 'same'), \
                 (4, 1, 40, 0.40, 'target-only'); \
             CREATE TABLE lake.lineitem_source( \
                 l_orderkey INTEGER, \
                 l_linenumber INTEGER, \
                 l_quantity INTEGER, \
                 l_discount DOUBLE, \
                 l_comment VARCHAR \
             ); \
             INSERT INTO lake.lineitem_source VALUES \
                 (1, 1, 11, 0.11, 'updated'), \
                 (2, 1, 20, 0.20, 'same'), \
                 (3, 1, 30, 0.30, 'inserted');",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_rewrite_last_snapshot() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("ducklake_rewrite_data");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.test(key INTEGER, values VARCHAR); \
             INSERT INTO lake.test \
             SELECT CAST(i AS INTEGER), concat('thisisastring_', CAST(i AS VARCHAR)) \
             FROM range(10000) AS t(i);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_rewrite_multiple_inserts() -> Option<Self> {
        Self::try_new_for_empty_rewrite_table(
            "ducklake_multiple_inserts",
            "CREATE TABLE lake.test(key INTEGER, values VARCHAR);",
        )
    }

    fn try_new_for_rewrite_preserves_row_id() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("ducklake_rewrite_row_id");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.test(a INTEGER, b INTEGER); \
             INSERT INTO lake.test SELECT CAST(i AS INTEGER), CAST(i * 10 AS INTEGER) \
             FROM range(1, 11) AS t(i);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_rewrite_large_file_with_deletes() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("rewrite_large_deletes");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CALL lake.set_option('target_file_size', '1KB'); \
             CREATE TABLE lake.test(key INTEGER, value VARCHAR); \
             INSERT INTO lake.test \
             SELECT CAST(i AS INTEGER), concat('thisisastring_', CAST(i AS VARCHAR)) \
             FROM range(1000) AS t(i);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_rewrite_insert_delete_loop() -> Option<Self> {
        Self::try_new_for_empty_rewrite_table(
            "insert_delete_loop",
            "CREATE TABLE lake.tbl(i INTEGER);",
        )
    }

    fn try_new_for_rewrite_merge_adjacent() -> Option<Self> {
        Self::try_new_for_empty_rewrite_table(
            "test_rewrite_merge_adjacent",
            "CREATE TABLE lake.t(a VARCHAR, b INTEGER);",
        )
    }

    fn try_new_for_rewrite_db() -> Option<Self> {
        Self::try_new_for_empty_rewrite_table(
            "rewrite_db",
            "CREATE TABLE lake.test_0(key INTEGER, values VARCHAR); \
             CREATE TABLE lake.test_1(key INTEGER, values VARCHAR);",
        )
    }

    fn try_new_for_rewrite_last_snapshot_merge_rewrite() -> Option<Self> {
        Self::try_new_for_empty_rewrite_table(
            "ducklake_last_merge_rewrite",
            "CREATE TABLE lake.test(key INTEGER, values VARCHAR);",
        )
    }

    fn try_new_for_rewrite_partitioning() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("rewrite_partitioned");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.partitioned(part_key INTEGER, id INTEGER, value INTEGER); \
             ALTER TABLE lake.partitioned SET PARTITIONED BY (part_key); \
             INSERT INTO lake.partitioned VALUES (1, 1, 10), (1, 2, 20); \
             INSERT INTO lake.partitioned VALUES (2, 1, 100), (2, 2, 200);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_rewrite_inlined_file_deletes() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("rewrite_inlined_file_deletes");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 10, METADATA_CATALOG 'ducklake_meta'); \
             CREATE TABLE lake.t AS SELECT CAST(i AS INTEGER) AS a FROM range(50) AS t(i); \
             DELETE FROM lake.t WHERE a = 25;",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_rewrite_inlined_file_deletes_add_files() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("rewrite_inlined_file_deletes_add_files");
        let source_path = tmp.path().join("source.parquet");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 10, METADATA_CATALOG 'ducklake_meta'); \
             CREATE TABLE lake.t(a INTEGER); \
             COPY (SELECT CAST(i AS INTEGER) AS a FROM range(50) AS t(i)) TO '{}'; \
             CALL ducklake_add_data_files('lake', 't', '{}'); \
             DELETE FROM lake.t WHERE a = 25;",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
            escape_sql_path(&source_path),
            escape_sql_path(&source_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_rewrite_concurrency() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("rewrite_concurrency");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.test(key INTEGER, values VARCHAR); \
             INSERT INTO lake.test \
             SELECT CAST(i AS INTEGER), concat('thisisastring_', CAST(i AS VARCHAR)) \
             FROM range(100) AS t(i);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_empty_rewrite_table(data_dir: &str, setup_sql: &str) -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join(data_dir);
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             {setup_sql}",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        fixture.persist_data_inlining_row_limit(0)?;
        Some(fixture)
    }

    fn try_new_for_deletion_vector() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("data");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0, WRITE_DELETION_VECTORS true); \
             CALL lake.set_option('write_deletion_vectors', 'true'); \
             CREATE TABLE lake.test AS SELECT CAST(i AS INTEGER) id FROM range(1000) AS t(i); \
             INSERT INTO lake.test SELECT CAST(i AS INTEGER) id FROM range(15000, 16000) AS t(i);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_multi_deletes() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("data");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.test AS SELECT CAST(i AS INTEGER) id FROM range(10000) AS t(i);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_delete_partial_max_snapshot() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("test_delete_partial_max_snapshot");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}'); \
             CREATE TABLE lake.test AS SELECT CAST(i AS INTEGER) id FROM range(10) AS t(i); \
             INSERT INTO lake.test VALUES (11), (12), (13); \
             CALL ducklake_flush_inlined_data('lake');",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_truncate_table() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("ducklake_truncate_files");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.test AS SELECT CAST(i AS INTEGER) id FROM range(10000) AS t(i);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_insert_file_size() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("data");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.test(id INTEGER, s VARCHAR); \
             CALL lake.set_option('target_file_size', '10KB');",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_insert_session_target_file_size() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("data");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.test(id INTEGER, s VARCHAR); \
             CALL lake.set_option('target_file_size', '512MB'); \
             CALL lake.set_option('target_file_size', '512MB', schema => 'main'); \
             CALL lake.set_option('target_file_size', '512MB', table_name => 'test'); \
             CREATE TABLE lake.test2(id INTEGER, s VARCHAR);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_insert_wide_table_low_memory() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("ducklake_wide_low_mem");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };
        let columns = wide_table_columns_sql();
        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.wide_table ({columns});",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_concurrent_insert_conflict() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("ducklake_concurrent_insert_files");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.tbl(key INTEGER);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_concurrent_insert_data_inlining() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("ducklake_concurrent_insert_inline_files");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 10); \
             CREATE TABLE lake.tbl(key INTEGER);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        fixture.persist_data_inlining_row_limit(10)?;
        Some(fixture)
    }

    fn try_new_for_concurrent_insert_delete_conflict() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("ducklake_concurrent_insert_delete_files");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake \
                 (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.tbl(key INTEGER); \
             INSERT INTO lake.tbl SELECT CAST(i AS INTEGER) FROM range(10) AS t(i);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_concurrent_view_bind() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("concurrent_view_bind");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}'); \
             USE lake; \
             CREATE VIEW v1 AS SELECT 1 AS a, 2 AS b; \
             CREATE VIEW v2 AS SELECT 'hello' AS x, 'world' AS y; \
             CREATE VIEW v3(col1, col2, col3) AS SELECT 1, 2, 3; \
             USE memory; \
             DETACH lake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}');",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_for_concurrent_insert_orphan_cleanup() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("concurrent_insert_orphan_cleanup");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.tbl(id INTEGER); \
             INSERT INTO lake.tbl SELECT CAST(i AS INTEGER) FROM range(10) AS t(i);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        fixture.persist_data_inlining_row_limit(0)?;
        Some(fixture)
    }

    fn try_new_for_empty_insert_test_table() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("data");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.test(i INTEGER, j VARCHAR);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_with_view() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("data");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let attach = format!(
            "LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        let sql = format!(
            "INSTALL ducklake; \
             {attach} \
             CREATE TABLE lake.numbers(id INTEGER, name VARCHAR); \
             CREATE VIEW lake.v_numbers AS SELECT id, name FROM numbers WHERE id >= 2 ORDER BY ALL; \
             INSERT INTO lake.numbers VALUES (1, 'alpha'), (2, 'beta'); \
             INSERT INTO lake.numbers VALUES (3, 'gamma');",
        );
        fixture.run_duckdb(&sql)?;

        let (first_insert_snapshot, first_insert_time) =
            first_duckdb_insert_snapshot(&fixture.catalog_path)?;
        let sql = format!(
            "{attach} \
             CREATE VIEW lake.v_names AS SELECT id, name FROM v_numbers WHERE id = 3; \
             CREATE VIEW lake.v_pinned AS SELECT id, name FROM lake.numbers AT (VERSION => {first_insert_snapshot}); \
             CREATE VIEW lake.v_timestamp AS SELECT id, name FROM lake.numbers AT (TIMESTAMP => TIMESTAMPTZ '{}'); \
             CREATE VIEW lake.v_alias(ident) AS SELECT id AS x, name AS y FROM lake.numbers WHERE id = 1;",
            escape_sql_literal(&first_insert_time),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_with_time_travel() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("data");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.travel(id INTEGER, name VARCHAR); \
             INSERT INTO lake.travel VALUES (1, 'alpha'); \
             INSERT INTO lake.travel VALUES (2, 'beta');",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_with_deletion_vector() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("data");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0, WRITE_DELETION_VECTORS true); \
             CREATE TABLE lake.dv(id INTEGER, name VARCHAR); \
             INSERT INTO lake.dv VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma'), (4, 'delta'); \
             DELETE FROM lake.dv WHERE id IN (2, 4);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_with_delete_after_schema_evolution() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("data");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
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

    fn try_new_with_schema_evolution() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("data");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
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

    fn try_new_with_partial_file_schema_evolution() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("data");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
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

    fn try_new_with_type_promotion() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("data");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.promoted(id INTEGER); \
             INSERT INTO lake.promoted VALUES (1), (2); \
             ALTER TABLE lake.promoted ALTER COLUMN id SET DATA TYPE BIGINT;",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_with_type_promotion_matrix() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("data");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.promotion_matrix( \
                 i8_i16 TINYINT, \
                 i8_i32 TINYINT, \
                 i8_i64 TINYINT, \
                 i16_i32 SMALLINT, \
                 i16_i64 SMALLINT, \
                 i32_i64 INTEGER, \
                 u8_u16 UTINYINT, \
                 u8_u32 UTINYINT, \
                 u8_u64 UTINYINT, \
                 u16_u32 USMALLINT, \
                 u16_u64 USMALLINT, \
                 u32_u64 UINTEGER, \
                 f32_f64 FLOAT \
             ); \
             INSERT INTO lake.promotion_matrix VALUES ( \
                 1, 2, 3, \
                 4, 5, 6, \
                 7, 8, 9, \
                 10, 11, 12, \
                 13.5 \
             ); \
             ALTER TABLE lake.promotion_matrix ALTER COLUMN i8_i16 SET DATA TYPE SMALLINT; \
             ALTER TABLE lake.promotion_matrix ALTER COLUMN i8_i32 SET DATA TYPE INTEGER; \
             ALTER TABLE lake.promotion_matrix ALTER COLUMN i8_i64 SET DATA TYPE BIGINT; \
             ALTER TABLE lake.promotion_matrix ALTER COLUMN i16_i32 SET DATA TYPE INTEGER; \
             ALTER TABLE lake.promotion_matrix ALTER COLUMN i16_i64 SET DATA TYPE BIGINT; \
             ALTER TABLE lake.promotion_matrix ALTER COLUMN i32_i64 SET DATA TYPE BIGINT; \
             ALTER TABLE lake.promotion_matrix ALTER COLUMN u8_u16 SET DATA TYPE USMALLINT; \
             ALTER TABLE lake.promotion_matrix ALTER COLUMN u8_u32 SET DATA TYPE UINTEGER; \
             ALTER TABLE lake.promotion_matrix ALTER COLUMN u8_u64 SET DATA TYPE UBIGINT; \
             ALTER TABLE lake.promotion_matrix ALTER COLUMN u16_u32 SET DATA TYPE UINTEGER; \
             ALTER TABLE lake.promotion_matrix ALTER COLUMN u16_u64 SET DATA TYPE UBIGINT; \
             ALTER TABLE lake.promotion_matrix ALTER COLUMN u32_u64 SET DATA TYPE UBIGINT; \
             ALTER TABLE lake.promotion_matrix ALTER COLUMN f32_f64 SET DATA TYPE DOUBLE;",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_with_illegal_type_mismatch() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("data");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.illegal_mismatch(id BIGINT); \
             INSERT INTO lake.illegal_mismatch VALUES (1), (2);",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        let conn = Connection::open(&fixture.catalog_path).ok()?;
        let changed = conn
            .execute(
                "UPDATE ducklake_column \
                 SET column_type = 'int32' \
                 WHERE table_id = (SELECT table_id FROM ducklake_table WHERE table_name = ?1) \
                   AND column_name = 'id'",
                params!["illegal_mismatch"],
            )
            .ok()?;
        (changed == 1).then_some(fixture)
    }

    fn try_new_with_added_external_files_name_mapping() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("data");
        let external_path = tmp.path().join("external");
        std::fs::create_dir(&data_path).ok()?;
        std::fs::create_dir(&external_path).ok()?;
        let external_0 = external_path.join("external-0.parquet");
        let external_1 = external_path.join("external-1.parquet");

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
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

    fn try_new_with_added_external_nested_files_name_mapping() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("data");
        let external_path = tmp.path().join("external");
        std::fs::create_dir(&data_path).ok()?;
        std::fs::create_dir(&external_path).ok()?;
        let external_0 = external_path.join("external-nested-0.parquet");
        let external_1 = external_path.join("external-nested-1.parquet");

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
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

    fn try_new_with_inlined_nested_values() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("data");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 1000); \
             CREATE TABLE lake.inline_nested( \
                 id INTEGER, \
                 s STRUCT(a INTEGER, b VARCHAR), \
                 xs INTEGER[], \
                 attrs MAP(VARCHAR, INTEGER) \
             ); \
             INSERT INTO lake.inline_nested VALUES \
                 (1, {{'a': 10, 'b': 'x'}}, [1, 2], map(['left', 'right'], [100, 200])), \
                 (2, {{'a': 20, 'b': 'y'}}, [3], map(['solo'], [300]));",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_with_nested_struct_evolution() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("data");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.nested(s STRUCT(a INTEGER)); \
             INSERT INTO lake.nested VALUES ({{'a':10}}), ({{'a':20}}); \
             ALTER TABLE lake.nested ADD COLUMN s.b INTEGER DEFAULT 7; \
             ALTER TABLE lake.nested RENAME s.a TO renamed;",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_with_nested_list_evolution() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("data");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.listed(items STRUCT(a INTEGER)[]); \
             INSERT INTO lake.listed VALUES ([{{'a':10}}, {{'a':20}}]), ([{{'a':30}}]); \
             ALTER TABLE lake.listed ADD COLUMN items.element.b INTEGER DEFAULT 7; \
             ALTER TABLE lake.listed RENAME items.element.a TO renamed;",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_with_nested_map_evolution() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("data");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.mapped(attrs MAP(VARCHAR, STRUCT(a INTEGER))); \
             INSERT INTO lake.mapped VALUES (map(['x','y'], [{{'a':10}}, {{'a':20}}])), (map(['z'], [{{'a':30}}])); \
             ALTER TABLE lake.mapped ADD COLUMN attrs.value.b INTEGER DEFAULT 7; \
             ALTER TABLE lake.mapped RENAME attrs.value.a TO renamed;",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_with_partial_file() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("data");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.partial(i INTEGER); \
             INSERT INTO lake.partial VALUES (1); \
             INSERT INTO lake.partial VALUES (2); \
             INSERT INTO lake.partial VALUES (3); \
             CALL ducklake_merge_adjacent_files('lake', 'partial');",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_with_delete_from_partial_file() -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("data");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 0); \
             CREATE TABLE lake.partial_delete(i INTEGER); \
             INSERT INTO lake.partial_delete VALUES (1); \
             INSERT INTO lake.partial_delete VALUES (2); \
             INSERT INTO lake.partial_delete VALUES (3); \
             CALL ducklake_merge_adjacent_files('lake', 'partial_delete'); \
             DELETE FROM lake.partial_delete WHERE i = 2;",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
        );
        fixture.run_duckdb(&sql)?;
        Some(fixture)
    }

    fn try_new_inner(data_inlining_row_limit: u64, delete_row: bool) -> Option<Self> {
        let tmp = TempDir::new().ok()?;
        let catalog_path = tmp.path().join("metadata.sqlite");
        let data_path = tmp.path().join("data");
        std::fs::create_dir(&data_path).ok()?;

        let fixture = Self {
            _tmp: tmp,
            catalog_path,
            data_path,
        };

        let mut sql = format!(
            "INSTALL ducklake; \
             LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT {}); \
             CREATE TABLE lake.numbers(id INTEGER, name VARCHAR); \
             INSERT INTO lake.numbers VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma');",
            escape_sql_path(&fixture.catalog_path),
            escape_sql_path(&fixture.data_path),
            data_inlining_row_limit,
        );
        if delete_row {
            sql.push_str("DELETE FROM lake.numbers WHERE id = 2;");
        }
        fixture.run_duckdb(&sql)?;
        fixture.persist_data_inlining_row_limit(data_inlining_row_limit)?;
        Some(fixture)
    }

    fn persist_data_inlining_row_limit(&self, limit: u64) -> Option<()> {
        let conn = Connection::open(&self.catalog_path).ok()?;
        conn.execute(
            "DELETE FROM ducklake_metadata \
             WHERE key = 'data_inlining_row_limit' AND scope IS NULL AND scope_id IS NULL",
            [],
        )
        .ok()?;
        conn.execute(
            "INSERT INTO ducklake_metadata VALUES ('data_inlining_row_limit', ?1, NULL, NULL)",
            params![limit.to_string()],
        )
        .ok()?;
        Some(())
    }

    fn catalog_path(&self) -> &std::path::Path {
        &self.catalog_path
    }

    fn data_path(&self) -> &std::path::Path {
        &self.data_path
    }

    async fn travel_insert_snapshots(&self) -> Vec<(SnapshotId, i64, String)> {
        let snapshot_times = {
            let conn = Connection::open(&self.catalog_path).unwrap();
            let mut stmt = conn
                .prepare(
                    "SELECT DISTINCT df.begin_snapshot, CAST(s.snapshot_time AS VARCHAR) \
                     FROM ducklake_data_file df \
                     JOIN ducklake_table t ON t.table_id = df.table_id \
                     JOIN ducklake_snapshot s ON s.snapshot_id = df.begin_snapshot \
                     WHERE t.table_name = 'travel' \
                     ORDER BY df.begin_snapshot",
                )
                .unwrap();
            stmt.query_map([], |row| {
                Ok((SnapshotId(row.get::<_, i64>(0)?), row.get::<_, String>(1)?))
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
        };

        let backend = SqliteCatalog::new(&self.catalog_path);
        let snapshots = backend.snapshots().await.unwrap();
        snapshot_times
            .into_iter()
            .map(|(snapshot_id, snapshot_time_sql)| {
                let snapshot_time = snapshots
                    .iter()
                    .find(|snapshot| snapshot.snapshot_id == snapshot_id)
                    .unwrap_or_else(|| panic!("catalog did not return snapshot {}", snapshot_id.0))
                    .snapshot_time;
                (snapshot_id, snapshot_time, snapshot_time_sql)
            })
            .collect()
    }

    fn duckdb_query_rows(&self, query: &str) -> Vec<(i32, String)> {
        let sql = format!(
            "LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}'); \
             {query};",
            escape_sql_path(&self.catalog_path),
            escape_sql_path(&self.data_path),
        );
        let output = self
            .run_duckdb(&sql)
            .expect("DuckDB oracle query should succeed after fixture creation");
        parse_csv_rows(&output)
    }

    fn duckdb_query_sqllogic_rows(&self, query: &str) -> Vec<Vec<String>> {
        self.duckdb_query_sqllogic_rows_inner(query, true)
    }

    fn duckdb_query_sqllogic_rows_without_data_path(&self, query: &str) -> Vec<Vec<String>> {
        self.duckdb_query_sqllogic_rows_inner(query, false)
    }

    fn duckdb_query_sqllogic_rows_inner(
        &self,
        query: &str,
        attach_data_path: bool,
    ) -> Vec<Vec<String>> {
        let query = duckdb_copy_query_body(query);
        let output_path = self._tmp.path().join(format!(
            "duckdb-query-{}-{}.tsv",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("system time should be after Unix epoch")
                .as_nanos()
        ));
        let attach = if attach_data_path {
            format!(
                "ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}');",
                escape_sql_path(&self.catalog_path),
                escape_sql_path(&self.data_path),
            )
        } else {
            format!(
                "ATTACH 'ducklake:sqlite:{}' AS lake;",
                escape_sql_path(&self.catalog_path),
            )
        };
        let sql = format!(
            "LOAD ducklake; \
             {attach} \
             COPY ({query}) TO '{}' (FORMAT CSV, HEADER false, DELIMITER '\t', NULL 'NULL');",
            escape_sql_path(&output_path),
        );
        run_duckdb_script(&sql).expect("DuckDB oracle query should succeed after DataFusion write");
        let output =
            fs::read_to_string(&output_path).expect("DuckDB oracle temp output should be readable");
        let _ = fs::remove_file(&output_path);
        parse_duckdb_tsv_rows(&output)
    }

    fn duckdb_query_error(&self, query: &str) -> String {
        let sql = format!(
            "LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}'); \
             {query};",
            escape_sql_path(&self.catalog_path),
            escape_sql_path(&self.data_path),
        );
        run_duckdb_script(&sql).expect_err("DuckDB oracle query should fail")
    }

    fn run_duckdb_attached(&self, sql: &str) -> Option<String> {
        let sql = format!(
            "LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}'); \
             {sql};",
            escape_sql_path(&self.catalog_path),
            escape_sql_path(&self.data_path),
        );
        self.run_duckdb(&sql)
    }

    fn duckdb_query_i64_rows(&self, query: &str) -> Vec<i64> {
        let sql = format!(
            "LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}'); \
             {query};",
            escape_sql_path(&self.catalog_path),
            escape_sql_path(&self.data_path),
        );
        let output = self
            .run_duckdb(&sql)
            .expect("DuckDB oracle query should succeed after fixture creation");
        parse_i64_rows(&output)
    }

    fn duckdb_query_promotion_matrix_rows(&self, query: &str) -> Vec<PromotionMatrixRow> {
        let sql = format!(
            "LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}'); \
             {query};",
            escape_sql_path(&self.catalog_path),
            escape_sql_path(&self.data_path),
        );
        let output = self
            .run_duckdb(&sql)
            .expect("DuckDB oracle query should succeed after fixture creation");
        parse_promotion_matrix_rows(&output)
    }

    fn duckdb_query_i32_rows(&self, query: &str) -> Vec<i32> {
        let sql = format!(
            "LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}'); \
             {query};",
            escape_sql_path(&self.catalog_path),
            escape_sql_path(&self.data_path),
        );
        let output = self
            .run_duckdb(&sql)
            .expect("DuckDB oracle query should succeed after fixture creation");
        parse_i32_rows(&output)
    }

    fn duckdb_query_i32_i32_rows(&self, query: &str) -> Vec<(i32, i32)> {
        let sql = format!(
            "LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}'); \
             {query};",
            escape_sql_path(&self.catalog_path),
            escape_sql_path(&self.data_path),
        );
        let output = self
            .run_duckdb(&sql)
            .expect("DuckDB oracle query should succeed after fixture creation");
        parse_i32_i32_rows(&output)
    }

    fn duckdb_query_i32_i32_i32_rows(&self, query: &str) -> Vec<(i32, i32, i32)> {
        let sql = format!(
            "LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}'); \
             {query};",
            escape_sql_path(&self.catalog_path),
            escape_sql_path(&self.data_path),
        );
        let output = self
            .run_duckdb(&sql)
            .expect("DuckDB oracle query should succeed after fixture creation");
        parse_i32_i32_i32_rows(&output)
    }

    fn duckdb_query_i32_i32_string_rows(&self, query: &str) -> Vec<(i32, i32, String)> {
        let sql = format!(
            "LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}'); \
             {query};",
            escape_sql_path(&self.catalog_path),
            escape_sql_path(&self.data_path),
        );
        let output = self
            .run_duckdb(&sql)
            .expect("DuckDB oracle query should succeed after fixture creation");
        parse_i32_i32_string_rows(&output)
    }

    fn duckdb_query_i32_string_i32_rows(&self, query: &str) -> Vec<(i32, String, i32)> {
        let sql = format!(
            "LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}'); \
             {query};",
            escape_sql_path(&self.catalog_path),
            escape_sql_path(&self.data_path),
        );
        let output = self
            .run_duckdb(&sql)
            .expect("DuckDB oracle query should succeed after fixture creation");
        parse_i32_string_i32_rows(&output)
    }

    fn duckdb_query_i32_string_i32_i32_rows(&self, query: &str) -> Vec<(i32, String, i32, i32)> {
        let sql = format!(
            "LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}'); \
             {query};",
            escape_sql_path(&self.catalog_path),
            escape_sql_path(&self.data_path),
        );
        let output = self
            .run_duckdb(&sql)
            .expect("DuckDB oracle query should succeed after fixture creation");
        parse_i32_string_i32_i32_rows(&output)
    }

    fn duckdb_query_string_i32_i32_rows(&self, query: &str) -> Vec<(String, i32, i32)> {
        let sql = format!(
            "LOAD ducklake; \
             ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}'); \
             {query};",
            escape_sql_path(&self.catalog_path),
            escape_sql_path(&self.data_path),
        );
        let output = self
            .run_duckdb(&sql)
            .expect("DuckDB oracle query should succeed after fixture creation");
        parse_string_i32_i32_rows(&output)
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
}

fn first_duckdb_insert_snapshot(catalog_path: &std::path::Path) -> Option<(i64, String)> {
    first_duckdb_insert_snapshot_for_table(catalog_path, "numbers")
}

fn first_duckdb_insert_snapshot_for_table(
    catalog_path: &std::path::Path,
    table_name: &str,
) -> Option<(i64, String)> {
    let conn = Connection::open(catalog_path).ok()?;
    conn.query_row(
        "SELECT df.begin_snapshot, CAST(s.snapshot_time AS VARCHAR) \
         FROM ducklake_data_file df \
         JOIN ducklake_table t ON t.table_id = df.table_id \
         JOIN ducklake_snapshot s ON s.snapshot_id = df.begin_snapshot \
         WHERE t.table_name = ?1 \
         ORDER BY df.begin_snapshot \
         LIMIT 1",
        params![table_name],
        |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?)),
    )
    .ok()
    .or_else(|| {
        conn.query_row(
            "SELECT s.snapshot_id, CAST(s.snapshot_time AS VARCHAR) \
             FROM ducklake_snapshot s \
             WHERE s.snapshot_id > ( \
                 SELECT MIN(t.begin_snapshot) \
                 FROM ducklake_table t \
                 WHERE t.table_name = ?1 \
             ) \
             ORDER BY s.snapshot_id \
             LIMIT 1",
            params![table_name],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?)),
        )
        .ok()
    })
}

async fn datafusion_query_rows(catalog_path: &std::path::Path) -> Vec<(i32, String)> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "numbers", None)
        .await
        .unwrap();
    ctx.register_table("numbers", Arc::new(table)).unwrap();

    let batches = ctx
        .sql("SELECT id, name FROM numbers ORDER BY id")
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

async fn datafusion_query_named_view_rows(
    catalog_path: &std::path::Path,
    view_name: &str,
) -> Vec<(i32, String)> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    register_ducklake_catalog(&ctx, "lake", backend)
        .await
        .unwrap();

    let batches = ctx
        .sql(&format!(
            "SELECT id, name FROM lake.main.{view_name} ORDER BY id"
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

async fn datafusion_query_named_view_i32_rows(
    catalog_path: &std::path::Path,
    view_name: &str,
    column_name: &str,
) -> Vec<i32> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    register_ducklake_catalog(&ctx, "lake", backend)
        .await
        .unwrap();

    let batches = ctx
        .sql(&format!(
            "SELECT {column_name} FROM lake.main.{view_name} ORDER BY {column_name}"
        ))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in batches {
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push(values.value(row));
        }
    }
    rows
}

#[cfg(feature = "object-store-s3")]
async fn datafusion_query_s3_rows(
    fixture: &DuckDbS3Fixture,
    minio: &DuckDbMinioTestConfig,
) -> Vec<(i32, String)> {
    datafusion_query_s3_i32_string_rows(
        fixture,
        minio,
        "s3_numbers",
        "SELECT id, name FROM s3_numbers ORDER BY id",
    )
    .await
}

#[cfg(feature = "object-store-s3")]
async fn datafusion_query_s3_evolved_rows(
    fixture: &DuckDbS3Fixture,
    minio: &DuckDbMinioTestConfig,
) -> Vec<(i32, String)> {
    datafusion_query_s3_i32_string_rows(
        fixture,
        minio,
        "s3_evolved",
        "SELECT ident, note FROM s3_evolved ORDER BY ident",
    )
    .await
}

#[cfg(feature = "object-store-s3")]
async fn datafusion_query_s3_i32_string_rows(
    fixture: &DuckDbS3Fixture,
    minio: &DuckDbMinioTestConfig,
    table_name: &str,
    query: &str,
) -> Vec<(i32, String)> {
    let ctx = SessionContext::new();
    let factory = DuckLakeTableFactory;
    let mut options = HashMap::from([
        ("backend".to_string(), "sqlite".to_string()),
        ("schema".to_string(), "main".to_string()),
        ("table".to_string(), table_name.to_string()),
        ("object_store_url".to_string(), minio.store_url()),
    ]);
    options.extend(minio.factory_options());
    let cmd = CreateExternalTable::builder(
        TableReference::bare(table_name),
        fixture.catalog_path.display().to_string(),
        "ducklake",
        Arc::new(DFSchema::empty()),
    )
    .with_options(options)
    .build();
    let table = factory.create(&ctx.state(), &cmd).await.unwrap();
    ctx.register_table(table_name, table).unwrap();

    let batches = ctx.sql(query).await.unwrap().collect().await.unwrap();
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

#[cfg(feature = "object-store-s3")]
async fn delete_object_store_prefix(store: &dyn ObjectStore, prefix: &ObjectStorePath) {
    let mut objects = store.list(Some(prefix));
    while let Some(object) = objects.next().await {
        if let Ok(object) = object {
            let _ = store.delete(&object.location).await;
        }
    }
}

async fn datafusion_query_travel_rows(
    catalog_path: &std::path::Path,
    selector: Option<SnapshotSelector>,
) -> Vec<(i32, String)> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "travel", selector)
        .await
        .unwrap();
    ctx.register_table("travel", Arc::new(table)).unwrap();

    let batches = ctx
        .sql("SELECT id, name FROM travel ORDER BY id")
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

async fn datafusion_query_test_dataset_rows(
    catalog_path: &std::path::Path,
    selector: Option<SnapshotSelector>,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "test_dataset", selector)
        .await
        .unwrap();
    ctx.register_table("test_dataset", Arc::new(table)).unwrap();

    let batches = ctx
        .sql("SELECT col1, col2 FROM test_dataset ORDER BY col1")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    record_batches_to_sqllogic_rows(&batches)
}

async fn datafusion_append_numbers(catalog_path: &std::path::Path) -> Vec<(i32, String)> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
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
    let count = inserted[0]
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    assert_eq!(count.value(0), 2);

    datafusion_query_rows(catalog_path).await
}

async fn datafusion_insert_column_list_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "test", None)
        .await
        .unwrap();
    ctx.register_table("test", Arc::new(table)).unwrap();

    execute_insert_expect_count(&ctx, "INSERT INTO test (j, i) VALUES ('hello', 84)", 1).await;
    execute_insert_expect_count(&ctx, "INSERT INTO test (j) VALUES ('world')", 1).await;
    execute_insert_expect_count(&ctx, "INSERT INTO test (i) VALUES (100)", 1).await;
    execute_insert_expect_count(&ctx, "INSERT INTO test VALUES (NULL, NULL)", 1).await;
    execute_insert_expect_count(
        &ctx,
        "INSERT INTO test VALUES (1000, NULL), (NULL, 'xxx')",
        2,
    )
    .await;

    let batches = ctx
        .sql("SELECT i, j FROM test ORDER BY i NULLS LAST, j NULLS LAST")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    record_batches_to_sqllogic_rows(&batches)
}

async fn datafusion_insert_into_self_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "test", None)
        .await
        .unwrap();
    ctx.register_table("test", Arc::new(table)).unwrap();

    execute_insert_expect_count(&ctx, "INSERT INTO test VALUES (1, '2'), (NULL, '3')", 2).await;
    execute_insert_expect_count(&ctx, "INSERT INTO test SELECT i, j FROM test", 2).await;
    execute_insert_expect_count(&ctx, "INSERT INTO test SELECT i, j FROM test", 4).await;
    execute_insert_expect_count(&ctx, "INSERT INTO test SELECT i, j FROM test", 8).await;
    execute_insert_expect_count(
        &ctx,
        "INSERT INTO test SELECT a.i, a.j FROM test a CROSS JOIN test b",
        256,
    )
    .await;

    let batches = ctx
        .sql("SELECT SUM(i), SUM(LENGTH(j)), COUNT(*) FROM test")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    record_batches_to_sqllogic_rows(&batches)
}

async fn datafusion_insert_file_size_rows(fixture: &DuckDbFixture) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(fixture.catalog_path()));
    let table = DuckLakeTable::try_new(backend, "main", "test", None)
        .await
        .unwrap();
    ctx.register_table("test", Arc::new(table)).unwrap();

    execute_insert_expect_count(
        &ctx,
        "INSERT INTO test \
         SELECT CAST(i AS INTEGER), concat('thisisalongstring', CAST(i AS VARCHAR)) \
         FROM range(500000) AS t(i)",
        500_000,
    )
    .await;

    let mut rows = ctx
        .sql("SELECT COUNT(*), SUM(id) FROM test")
        .await
        .unwrap()
        .collect()
        .await
        .map(|batches| record_batches_to_sqllogic_rows(&batches))
        .unwrap();
    rows.push(vec![
        if parquet_file_count_for_table(fixture.data_path(), "test") > 1 {
            "true"
        } else {
            "false"
        }
        .to_string(),
    ]);
    rows
}

async fn datafusion_insert_session_target_file_size_rows(
    fixture: &DuckDbFixture,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    register_ducklake_config_options(&ctx);
    let backend = Arc::new(SqliteCatalog::new(fixture.catalog_path()));
    let table = DuckLakeTable::try_new(Arc::clone(&backend), "main", "test", None)
        .await
        .unwrap();
    ctx.register_table("test", Arc::new(table)).unwrap();

    assert!(
        ducklake_sql(&ctx, "SET ducklake_target_file_size = 'not-a-size'")
            .await
            .is_err(),
        "invalid DuckLake target file size should fail at SET time"
    );
    assert!(
        ducklake_sql(&ctx, "SET ducklake_target_file_size = '0'")
            .await
            .is_err(),
        "zero DuckLake target file size should fail at SET time"
    );

    ducklake_sql(&ctx, "SET ducklake_target_file_size = '10KB'")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    execute_insert_expect_count(&ctx, &large_insert_sql("test"), 500_000).await;

    let mut rows = ctx
        .sql("SELECT COUNT(*), SUM(id) FROM test")
        .await
        .unwrap()
        .collect()
        .await
        .map(|batches| record_batches_to_sqllogic_rows(&batches))
        .unwrap();

    ducklake_sql(&ctx, "RESET ducklake_target_file_size")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let table = DuckLakeTable::try_new(backend, "main", "test2", None)
        .await
        .unwrap();
    ctx.register_table("test2", Arc::new(table)).unwrap();
    execute_insert_expect_count(&ctx, &large_insert_sql("test2"), 500_000).await;

    rows.extend(
        ctx.sql("SELECT COUNT(*), SUM(id) FROM test2")
            .await
            .unwrap()
            .collect()
            .await
            .map(|batches| record_batches_to_sqllogic_rows(&batches))
            .unwrap(),
    );
    rows.push(vec![
        if parquet_file_count_for_table(fixture.data_path(), "test") > 1 {
            "true"
        } else {
            "false"
        }
        .to_string(),
    ]);
    rows.push(vec![
        if parquet_file_count_for_table(fixture.data_path(), "test2") == 1 {
            "true"
        } else {
            "false"
        }
        .to_string(),
    ]);
    rows
}

async fn datafusion_insert_wide_table_low_memory_rows(
    catalog_path: &std::path::Path,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "wide_table", None)
        .await
        .unwrap();
    ctx.register_table("wide_table", Arc::new(table)).unwrap();

    for i in 0..500 {
        datafusion_insert_wide_table_row(&ctx, i).await;
    }
    assert_eq!(
        collect_sqllogic_rows(&ctx, "SELECT COUNT(*) FROM wide_table").await,
        vec![vec!["500".to_string()]]
    );

    for i in 500..600 {
        datafusion_insert_wide_table_row(&ctx, i).await;
    }

    let mut rows = collect_sqllogic_rows(&ctx, "SELECT COUNT(*) FROM wide_table").await;
    rows.extend(collect_sqllogic_rows(&ctx, "SELECT SUM(col_0) FROM wide_table").await);
    rows.extend(collect_sqllogic_rows(&ctx, "SELECT SUM(col_1) FROM wide_table").await);
    rows.extend(
        collect_sqllogic_rows(&ctx, "SELECT COUNT(*) FROM wide_table WHERE col_0 = 50").await,
    );
    rows.extend(sqlite_active_data_count_rows(catalog_path));
    rows.extend(sqlite_file_column_stats_count_rows(catalog_path));
    rows
}

async fn datafusion_insert_wide_table_row(ctx: &SessionContext, i: i32) {
    execute_insert_expect_count(
        ctx,
        &format!(
            "INSERT INTO wide_table (col_0, col_1, col_2) VALUES ({i}, {}, {})",
            i * 10,
            i * 100
        ),
        1,
    )
    .await;
}

async fn datafusion_concurrent_insert_conflict_rows(
    catalog_path: &std::path::Path,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "tbl", None)
        .await
        .unwrap();
    ctx.register_table("tbl", Arc::new(table)).unwrap();

    let left = async {
        ctx.sql("INSERT INTO tbl VALUES (0)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap()
    };
    let right = async {
        ctx.sql("INSERT INTO tbl VALUES (1)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap()
    };
    let (left, right) = tokio::join!(left, right);
    for inserted in [left, right] {
        let count = inserted[0]
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        assert_eq!(count.value(0), 1);
    }

    collect_sqllogic_rows(&ctx, "SELECT COUNT(*), SUM(key) FROM tbl").await
}

async fn datafusion_concurrent_insert_data_inlining_rows(
    fixture: &DuckDbFixture,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(fixture.catalog_path()));
    let table = DuckLakeTable::try_new(backend, "main", "tbl", None)
        .await
        .unwrap();
    ctx.register_table("tbl", Arc::new(table)).unwrap();

    let left = async {
        ctx.sql("INSERT INTO tbl VALUES (0)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap()
    };
    let right = async {
        ctx.sql("INSERT INTO tbl VALUES (1)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap()
    };
    let (left, right) = tokio::join!(left, right);
    for inserted in [left, right] {
        let count = inserted[0]
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        assert_eq!(count.value(0), 1);
    }

    let mut rows = collect_sqllogic_rows(&ctx, "SELECT COUNT(*), SUM(key) FROM tbl").await;
    rows.extend(sqlite_active_data_count_rows(fixture.catalog_path()));
    rows
}

async fn datafusion_concurrent_insert_delete_conflict_rows(
    fixture: &DuckDbFixture,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(fixture.catalog_path()));
    let table = DuckLakeTable::try_new(backend, "main", "tbl", None)
        .await
        .unwrap();
    ctx.register_table("tbl", Arc::new(table)).unwrap();

    let mut successful_mutations = 0;
    for i in 0..2 {
        let delete_sql = format!("DELETE FROM tbl WHERE key = {i}");
        let insert_sql = format!("INSERT INTO tbl VALUES ({})", 100 + i);
        let delete = execute_mutation_maybe_count(&ctx, &delete_sql);
        let insert = execute_mutation_maybe_count(&ctx, &insert_sql);
        let (delete_count, insert_count) = tokio::join!(delete, insert);
        successful_mutations += delete_count.unwrap_or(0);
        successful_mutations += insert_count.unwrap_or(0);
    }
    assert!(
        successful_mutations > 0,
        "concurrent insert/delete oracle did not commit any mutations"
    );

    collect_sqllogic_rows(
        &ctx,
        "SELECT COUNT(*) \
         FROM (SELECT key, COUNT(*) AS cnt FROM tbl GROUP BY key HAVING COUNT(*) > 1)",
    )
    .await
}

async fn datafusion_concurrent_view_bind_rows(fixture: &DuckDbFixture) -> Vec<Vec<String>> {
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_information_schema(true));
    let backend = Arc::new(SqliteCatalog::new(fixture.catalog_path()));
    register_ducklake_catalog(&ctx, "ducklake", backend)
        .await
        .unwrap();

    let count_sql = "SELECT count(*) \
                     FROM information_schema.tables \
                     WHERE table_catalog = 'ducklake' \
                       AND table_schema = 'main' \
                       AND table_type = 'VIEW'";
    let view_counts = futures_util::future::join_all((0..100).map(|_| {
        let ctx = &ctx;
        async move { collect_sqllogic_rows(ctx, count_sql).await }
    }))
    .await;
    for rows in view_counts {
        assert_eq!(rows, vec![vec!["3".to_string()]]);
    }

    let mut rows = collect_sqllogic_rows(&ctx, count_sql).await;
    rows.extend(collect_sqllogic_rows(&ctx, "SELECT a, b FROM ducklake.main.v1").await);
    rows.extend(collect_sqllogic_rows(&ctx, "SELECT x, y FROM ducklake.main.v2").await);
    rows.extend(collect_sqllogic_rows(&ctx, "SELECT col1, col2, col3 FROM ducklake.main.v3").await);
    rows
}

async fn datafusion_concurrent_insert_orphan_cleanup_rows(
    catalog_path: &std::path::Path,
    data_path: &std::path::Path,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(Arc::clone(&backend), "main", "tbl", None)
        .await
        .unwrap();
    ctx.register_table("tbl", Arc::new(table)).unwrap();
    ensure_scheduled_file_deletion_table(catalog_path);

    let orphan_path = data_path.join("main/tbl/orphan.parquet");
    fs::create_dir_all(orphan_path.parent().unwrap()).unwrap();
    fs::write(&orphan_path, b"orphan").unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    let cutoff = current_time_micros();
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;

    let initial_orphans = cleanup_orphan_files(
        &ctx.state(),
        backend.as_ref(),
        CleanupOldFilesOptions::dry_run_all(),
    )
    .await
    .unwrap();
    assert_eq!(initial_orphans.len(), 1);

    let writers = futures_util::future::join_all((0..10).map(|thread_id| {
        let ctx = &ctx;
        async move {
            for j in 0..5 {
                let id = 1000 + thread_id * 100 + j;
                let _ =
                    execute_mutation_maybe_count(ctx, &format!("INSERT INTO tbl VALUES ({id})"))
                        .await;
                tokio::task::yield_now().await;
            }
        }
    }));
    let cleanup = async {
        for _ in 0..50 {
            cleanup_orphan_files(
                &ctx.state(),
                backend.as_ref(),
                CleanupOldFilesOptions::older_than(cutoff),
            )
            .await
            .unwrap();
            tokio::task::yield_now().await;
        }
    };
    let ((), _) = tokio::join!(cleanup, writers);

    cleanup_orphan_files(
        &ctx.state(),
        backend.as_ref(),
        CleanupOldFilesOptions::cleanup_all(),
    )
    .await
    .unwrap();
    let remaining_orphans = cleanup_orphan_files(
        &ctx.state(),
        backend.as_ref(),
        CleanupOldFilesOptions::dry_run_all(),
    )
    .await
    .unwrap();
    assert!(remaining_orphans.is_empty(), "{remaining_orphans:?}");

    let mut rows = collect_sqllogic_rows(&ctx, "SELECT COUNT(*) BETWEEN 10 AND 60 FROM tbl").await;
    rows.extend(
        collect_sqllogic_rows(
            &ctx,
            "SELECT COUNT(*) FROM (SELECT id, COUNT(*) cnt FROM tbl GROUP BY id HAVING COUNT(*) > 1)",
        )
        .await,
    );
    rows
}

async fn datafusion_basic_delete_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let latest_table = DuckLakeTable::try_new(Arc::clone(&backend), "main", "test", None)
        .await
        .unwrap();
    let version_2_table = DuckLakeTable::try_new(
        backend,
        "main",
        "test",
        Some(SnapshotSelector::Version(SnapshotId(2))),
    )
    .await
    .unwrap();
    ctx.register_table("test", Arc::new(latest_table)).unwrap();
    ctx.register_table("test_v2", Arc::new(version_2_table))
        .unwrap();

    execute_delete_expect_count(&ctx, "DELETE FROM test WHERE id % 2 = 0", 1_000).await;

    let mut rows = ctx
        .sql("SELECT COUNT(*), COUNT(*) FILTER(WHERE id % 2 = 0) FROM test")
        .await
        .unwrap()
        .collect()
        .await
        .map(|batches| record_batches_to_sqllogic_rows(&batches))
        .unwrap();
    rows.extend(
        ctx.sql("SELECT COUNT(*), COUNT(*) FILTER(WHERE id % 2 = 0) FROM test_v2")
            .await
            .unwrap()
            .collect()
            .await
            .map(|batches| record_batches_to_sqllogic_rows(&batches))
            .unwrap(),
    );
    rows
}

async fn datafusion_delete_join_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "test", None)
        .await
        .unwrap();
    ctx.register_table("test", Arc::new(table)).unwrap();
    register_int32_mem_table(
        &ctx,
        "deleted_rows",
        "delete_id",
        (0..1000).step_by(2).collect(),
    );

    execute_ducklake_sql_delete_expect_count(
        &ctx,
        "DELETE FROM test USING deleted_rows WHERE id = deleted_rows.delete_id",
        500,
    )
    .await;

    ctx.sql("SELECT COUNT(*) FROM test")
        .await
        .unwrap()
        .collect()
        .await
        .map(|batches| record_batches_to_sqllogic_rows(&batches))
        .unwrap()
}

async fn datafusion_update_join_duplicates_rows(
    catalog_path: &std::path::Path,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    for table_name in ["test", "test_distinct", "test_dup"] {
        let table = DuckLakeTable::try_new(Arc::clone(&backend), "main", table_name, None)
            .await
            .unwrap();
        ctx.register_table(table_name, Arc::new(table)).unwrap();
    }
    register_int32_mem_table(
        &ctx,
        "updated_rows",
        "update_id",
        (0..10).step_by(2).chain((0..10).step_by(2)).collect(),
    );
    register_int32_mem_table(&ctx, "dup_source", "update_id", vec![1; 10_000]);

    execute_ducklake_sql_update_expect_count(
        &ctx,
        "UPDATE test SET id = id + 1000 FROM updated_rows WHERE id = updated_rows.update_id",
        5,
    )
    .await;
    let mut rows = ctx
        .sql("SELECT COUNT(*), SUM(id), AVG(id) FROM test")
        .await
        .unwrap()
        .collect()
        .await
        .map(|batches| record_batches_to_sqllogic_rows(&batches))
        .unwrap();

    execute_ducklake_sql_update_expect_count(
        &ctx,
        "UPDATE test_distinct SET id = id + 1000 \
         FROM (SELECT DISTINCT update_id FROM updated_rows) updated_rows \
         WHERE id = updated_rows.update_id",
        5,
    )
    .await;
    rows.extend(
        ctx.sql("SELECT COUNT(*), SUM(id), AVG(id) FROM test_distinct")
            .await
            .unwrap()
            .collect()
            .await
            .map(|batches| record_batches_to_sqllogic_rows(&batches))
            .unwrap(),
    );

    execute_ducklake_sql_update_expect_count(
        &ctx,
        "UPDATE test_dup SET id = id + 1000 FROM dup_source WHERE id = dup_source.update_id",
        1,
    )
    .await;
    rows.extend(
        ctx.sql("SELECT id FROM test_dup")
            .await
            .unwrap()
            .collect()
            .await
            .map(|batches| record_batches_to_sqllogic_rows(&batches))
            .unwrap(),
    );
    rows
}

async fn datafusion_delete_add_files_creates_delete_dir_rows(
    fixture: &DuckDbFixture,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(fixture.catalog_path()));
    let table = DuckLakeTable::try_new(backend, "main", "t", None)
        .await
        .unwrap();
    ctx.register_table("t", Arc::new(table)).unwrap();

    execute_delete_expect_count(&ctx, "DELETE FROM t WHERE id BETWEEN 10 AND 40", 31).await;

    let mut rows = ctx
        .sql("SELECT COUNT(*) FROM t")
        .await
        .unwrap()
        .collect()
        .await
        .map(|batches| record_batches_to_sqllogic_rows(&batches))
        .unwrap();
    rows.extend(sqlite_active_delete_count_rows(fixture.catalog_path()));
    rows.push(vec![
        top_level_delete_file_count_for_table(fixture.data_path(), "t").to_string(),
    ]);
    rows
}

async fn datafusion_delete_file_stats_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "test", None)
        .await
        .unwrap();
    ctx.register_table("test", Arc::new(table)).unwrap();

    execute_delete_expect_count(&ctx, "DELETE FROM test WHERE id % 2 = 0", 1_500).await;

    sqlite_delete_file_stats_rows(catalog_path)
}

async fn datafusion_delete_legacy_missing_mapping_after_rename_add_files_rows(
    fixture: &DuckDbFixture,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(fixture.catalog_path()));
    let table = DuckLakeTable::try_new(backend, "main", "t", None)
        .await
        .unwrap();
    ctx.register_table("t", Arc::new(table)).unwrap();

    let mut rows = ctx
        .sql("SELECT COUNT(*) FROM t WHERE id = 42")
        .await
        .unwrap()
        .collect()
        .await
        .map(|batches| record_batches_to_sqllogic_rows(&batches))
        .unwrap();
    rows.extend(
        ctx.sql("SELECT id, payload FROM t ORDER BY id")
            .await
            .unwrap()
            .collect()
            .await
            .map(|batches| record_batches_to_sqllogic_rows(&batches))
            .unwrap(),
    );

    execute_delete_expect_count(&ctx, "DELETE FROM t WHERE id = 42", 1).await;

    rows.extend(
        ctx.sql("SELECT id, payload FROM t ORDER BY id")
            .await
            .unwrap()
            .collect()
            .await
            .map(|batches| record_batches_to_sqllogic_rows(&batches))
            .unwrap(),
    );
    rows
}

async fn datafusion_empty_delete_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "test", None)
        .await
        .unwrap();
    ctx.register_table("test", Arc::new(table)).unwrap();

    execute_delete_expect_count(&ctx, "DELETE FROM test WHERE id > 10000", 0).await;

    ctx.sql("SELECT COUNT(*), COUNT(*) FILTER(WHERE id % 2 = 0) FROM test")
        .await
        .unwrap()
        .collect()
        .await
        .map(|batches| record_batches_to_sqllogic_rows(&batches))
        .unwrap()
}

async fn datafusion_deletion_vector_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let latest_table = DuckLakeTable::try_new(Arc::clone(&backend), "main", "test", None)
        .await
        .unwrap();
    let version_2_table = DuckLakeTable::try_new(
        backend,
        "main",
        "test",
        Some(SnapshotSelector::Version(SnapshotId(2))),
    )
    .await
    .unwrap();
    ctx.register_table("test", Arc::new(latest_table)).unwrap();
    ctx.register_table("test_v2", Arc::new(version_2_table))
        .unwrap();

    execute_delete_expect_count(&ctx, "DELETE FROM test WHERE id % 2 = 0", 1_000).await;

    let mut rows = sqlite_active_delete_format_rows(catalog_path, false);
    rows.extend(
        ctx.sql("SELECT COUNT(*), COUNT(*) FILTER(WHERE id % 2 = 0) FROM test")
            .await
            .unwrap()
            .collect()
            .await
            .map(|batches| record_batches_to_sqllogic_rows(&batches))
            .unwrap(),
    );
    rows.extend(
        ctx.sql("SELECT COUNT(*), COUNT(*) FILTER(WHERE id % 2 = 0) FROM test_v2")
            .await
            .unwrap()
            .collect()
            .await
            .map(|batches| record_batches_to_sqllogic_rows(&batches))
            .unwrap(),
    );

    execute_delete_expect_count(&ctx, "DELETE FROM test WHERE id < 100", 50).await;
    rows.extend(
        ctx.sql("SELECT COUNT(*) FROM test")
            .await
            .unwrap()
            .collect()
            .await
            .map(|batches| record_batches_to_sqllogic_rows(&batches))
            .unwrap(),
    );
    rows.extend(sqlite_active_delete_format_rows(catalog_path, true));
    rows.extend(
        ctx.sql("SELECT COUNT(*) FILTER(WHERE id < 100) FROM test")
            .await
            .unwrap()
            .collect()
            .await
            .map(|batches| record_batches_to_sqllogic_rows(&batches))
            .unwrap(),
    );

    execute_delete_expect_count(&ctx, "DELETE FROM test WHERE id >= 0 AND id < 1000", 450).await;
    rows.extend(
        ctx.sql("SELECT COUNT(*) FROM test")
            .await
            .unwrap()
            .collect()
            .await
            .map(|batches| record_batches_to_sqllogic_rows(&batches))
            .unwrap(),
    );
    rows
}

async fn datafusion_multi_delete_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "test", None)
        .await
        .unwrap();
    ctx.register_table("test", Arc::new(table)).unwrap();

    execute_delete_expect_count(&ctx, "DELETE FROM test WHERE id % 8 = 0", 1_250).await;
    let mut rows = ctx
        .sql("SELECT COUNT(*), SUM(id) FROM test")
        .await
        .unwrap()
        .collect()
        .await
        .map(|batches| record_batches_to_sqllogic_rows(&batches))
        .unwrap();

    execute_delete_expect_count(&ctx, "DELETE FROM test WHERE id % 4 = 0", 1_250).await;
    rows.extend(
        ctx.sql("SELECT COUNT(*), SUM(id) FROM test")
            .await
            .unwrap()
            .collect()
            .await
            .map(|batches| record_batches_to_sqllogic_rows(&batches))
            .unwrap(),
    );

    execute_delete_expect_count(&ctx, "DELETE FROM test WHERE id % 2 = 0", 2_500).await;
    rows.extend(
        ctx.sql("SELECT COUNT(*), SUM(id) FROM test")
            .await
            .unwrap()
            .collect()
            .await
            .map(|batches| record_batches_to_sqllogic_rows(&batches))
            .unwrap(),
    );
    rows.extend(sqlite_multi_delete_metadata_rows(catalog_path));
    rows
}

async fn datafusion_delete_partial_max_snapshot_rows(
    catalog_path: &std::path::Path,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "test", None)
        .await
        .unwrap();
    ctx.register_table("test", Arc::new(table)).unwrap();

    execute_delete_expect_count(&ctx, "DELETE FROM test WHERE id = 1", 1).await;
    execute_delete_expect_count(&ctx, "DELETE FROM test WHERE id = 5", 1).await;
    execute_delete_expect_count(&ctx, "DELETE FROM test WHERE id = 12", 1).await;

    sqlite_delete_partial_max_snapshot_rows(catalog_path)
}

async fn datafusion_truncate_table_rows(fixture: &DuckDbFixture) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(fixture.catalog_path()));
    let latest_table = DuckLakeTable::try_new(Arc::clone(&backend), "main", "test", None)
        .await
        .unwrap();
    let version_1_table = DuckLakeTable::try_new(
        backend,
        "main",
        "test",
        Some(SnapshotSelector::Version(SnapshotId(1))),
    )
    .await
    .unwrap();
    ctx.register_table("test", Arc::new(latest_table)).unwrap();
    ctx.register_table("test_v1", Arc::new(version_1_table))
        .unwrap();

    execute_delete_expect_count(&ctx, "DELETE FROM test", 10_000).await;

    let mut rows = ctx
        .sql("SELECT COUNT(*) FROM test")
        .await
        .unwrap()
        .collect()
        .await
        .map(|batches| record_batches_to_sqllogic_rows(&batches))
        .unwrap();
    rows.extend(
        ctx.sql("SELECT COUNT(*) FROM test_v1")
            .await
            .unwrap()
            .collect()
            .await
            .map(|batches| record_batches_to_sqllogic_rows(&batches))
            .unwrap(),
    );
    rows.extend(sqlite_truncate_table_metadata_rows(fixture.catalog_path()));
    rows.push(vec![
        top_level_delete_file_count_for_table(fixture.data_path(), "test").to_string(),
    ]);

    execute_delete_expect_count(&ctx, "DELETE FROM test", 0).await;
    rows
}

async fn datafusion_truncate_inlined_table_rows(fixture: &DuckDbFixture) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(fixture.catalog_path()));
    let latest_table = DuckLakeTable::try_new(Arc::clone(&backend), "main", "numbers", None)
        .await
        .unwrap();
    let version_2_table = DuckLakeTable::try_new(
        backend,
        "main",
        "numbers",
        Some(SnapshotSelector::Version(SnapshotId(2))),
    )
    .await
    .unwrap();
    ctx.register_table("numbers", Arc::new(latest_table))
        .unwrap();
    ctx.register_table("numbers_v2", Arc::new(version_2_table))
        .unwrap();

    execute_delete_expect_count(&ctx, "DELETE FROM numbers WHERE id = 1", 1).await;
    execute_delete_expect_count(&ctx, "DELETE FROM numbers WHERE id IN (2, 3)", 2).await;

    let mut rows = ctx
        .sql("SELECT COUNT(*) FROM numbers")
        .await
        .unwrap()
        .collect()
        .await
        .map(|batches| record_batches_to_sqllogic_rows(&batches))
        .unwrap();
    rows.extend(
        ctx.sql("SELECT COUNT(*) FROM numbers_v2")
            .await
            .unwrap()
            .collect()
            .await
            .map(|batches| record_batches_to_sqllogic_rows(&batches))
            .unwrap(),
    );

    let (active_inlined_rows, latest_snapshot, closed_at_latest) =
        sqlite_inlined_table_truncate_counts(fixture.catalog_path());
    assert_eq!(latest_snapshot, 4);
    assert_eq!(active_inlined_rows, 0);
    assert_eq!(closed_at_latest, 2);

    execute_delete_expect_count(&ctx, "DELETE FROM numbers", 0).await;
    rows
}

async fn datafusion_basic_update_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let latest_table = DuckLakeTable::try_new(Arc::clone(&backend), "main", "test", None)
        .await
        .unwrap();
    let version_1_table = DuckLakeTable::try_new(
        backend,
        "main",
        "test",
        Some(SnapshotSelector::Version(SnapshotId(1))),
    )
    .await
    .unwrap();
    ctx.register_table("test", Arc::new(latest_table)).unwrap();
    ctx.register_table("test_v1", Arc::new(version_1_table))
        .unwrap();

    execute_update_expect_count(&ctx, "UPDATE test SET id = id + 2 WHERE id % 2 = 0", 500).await;

    let mut rows = ctx
        .sql("SELECT COUNT(*), SUM(id), SUM(val) FROM test")
        .await
        .unwrap()
        .collect()
        .await
        .map(|batches| record_batches_to_sqllogic_rows(&batches))
        .unwrap();
    rows.extend(
        ctx.sql("SELECT COUNT(*), SUM(id), SUM(val) FROM test_v1")
            .await
            .unwrap()
            .collect()
            .await
            .map(|batches| record_batches_to_sqllogic_rows(&batches))
            .unwrap(),
    );
    rows
}

async fn datafusion_not_null_constraint_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    register_latest_table(&ctx, backend, "test").await;

    let baseline_snapshot_count = sqlite_table_count(catalog_path, "ducklake_snapshot");
    let baseline_data_file_count = sqlite_table_count(catalog_path, "ducklake_data_file");
    let baseline_delete_file_count = sqlite_table_count(catalog_path, "ducklake_delete_file");

    for sql in [
        "INSERT INTO test SELECT CAST(NULL AS INT), 84",
        "UPDATE test SET i = NULL",
    ] {
        let err = ctx
            .sql(sql)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("NOT NULL constraint failed"), "{sql}: {err}");
        assert!(err.contains("test.i"), "{sql}: {err}");
        assert_eq!(
            sqlite_table_count(catalog_path, "ducklake_snapshot"),
            baseline_snapshot_count,
            "{sql} unexpectedly advanced snapshots"
        );
        assert_eq!(
            sqlite_table_count(catalog_path, "ducklake_data_file"),
            baseline_data_file_count,
            "{sql} unexpectedly wrote data-file metadata"
        );
        assert_eq!(
            sqlite_table_count(catalog_path, "ducklake_delete_file"),
            baseline_delete_file_count,
            "{sql} unexpectedly wrote delete-file metadata"
        );
    }

    execute_insert_expect_count(&ctx, "INSERT INTO test VALUES (84, NULL)", 1).await;
    collect_sqllogic_rows(&ctx, "SELECT i, j FROM test ORDER BY i").await
}

async fn datafusion_committed_not_null_constraint_rows(
    catalog_path: &std::path::Path,
) -> Vec<Vec<String>> {
    assert_datafusion_insert_fails_without_catalog_changes(
        catalog_path,
        "INSERT INTO test SELECT CAST(NULL AS INT), 84",
        "test.i",
    )
    .await;

    let ctx = SessionContext::new();
    register_latest_table(&ctx, Arc::new(SqliteCatalog::new(catalog_path)), "test").await;
    ducklake_sql(&ctx, "ALTER TABLE test ALTER i DROP NOT NULL")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let ctx = SessionContext::new();
    register_latest_table(&ctx, Arc::new(SqliteCatalog::new(catalog_path)), "test").await;
    execute_insert_expect_count(&ctx, "INSERT INTO test VALUES (NULL, 84)", 1).await;

    let baseline_snapshot_count = sqlite_table_count(catalog_path, "ducklake_snapshot");
    let err = ducklake_sql(&ctx, "ALTER TABLE test ALTER j SET NOT NULL")
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("has NULL values"), "{err}");
    assert_eq!(
        sqlite_table_count(catalog_path, "ducklake_snapshot"),
        baseline_snapshot_count,
        "failed SET NOT NULL unexpectedly advanced snapshots"
    );

    collect_sqllogic_rows(&ctx, "SELECT i, j FROM test ORDER BY i NULLS LAST").await
}

async fn datafusion_not_null_drop_column_rows(fixture: &DuckDbFixture) -> Vec<Vec<String>> {
    fixture
        .run_duckdb_attached("ALTER TABLE lake.test DROP COLUMN j")
        .expect("DuckDB ALTER TABLE DROP COLUMN j should succeed");
    assert_datafusion_insert_fails_without_catalog_changes(
        fixture.catalog_path(),
        "INSERT INTO test VALUES (42, NULL)",
        "test.k",
    )
    .await;

    fixture
        .run_duckdb_attached("ALTER TABLE lake.test DROP COLUMN k")
        .expect("DuckDB ALTER TABLE DROP COLUMN k should succeed");
    assert_datafusion_insert_fails_without_catalog_changes(
        fixture.catalog_path(),
        "INSERT INTO test VALUES (NULL)",
        "test.i",
    )
    .await;

    let ctx = SessionContext::new();
    register_latest_table(
        &ctx,
        Arc::new(SqliteCatalog::new(fixture.catalog_path())),
        "test",
    )
    .await;
    collect_sqllogic_rows(&ctx, "SELECT i FROM test ORDER BY i").await
}

async fn datafusion_write_field_id_tables(fixture: &DuckDbFixture) {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(fixture.catalog_path()));
    register_ducklake_catalog(&ctx, "lake", backend)
        .await
        .unwrap();
    register_nested_field_id_source(&ctx);

    ctx.sql("CREATE TABLE lake.main.t1(t1_c1 INT, t1_c2 VARCHAR, t1_c3 TIMESTAMP)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    ctx.sql("INSERT INTO lake.main.t1 VALUES (42, 'hello', TIMESTAMP '1992-01-01')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    ctx.sql(
        "CREATE TABLE lake.main.t2 AS \
         SELECT CAST(84 AS INT) AS t2_c1, CAST('world' AS VARCHAR) AS t2_c2",
    )
    .await
    .unwrap()
    .collect()
    .await
    .unwrap();
    ctx.sql("CREATE TABLE lake.main.t3 AS SELECT * FROM nested_field_id_source")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
}

fn register_nested_field_id_source(ctx: &SessionContext) {
    let struct_col_c1 = Arc::new(Field::new("c1", DataType::Int32, false));
    let struct_col_c2_n1 = Arc::new(Field::new("n1", DataType::Int32, false));
    let struct_col_c2_n2 = Arc::new(Field::new("n2", DataType::Int32, false));
    let struct_col_c2 = Arc::new(Field::new(
        "c2",
        DataType::Struct(vec![Arc::clone(&struct_col_c2_n1), Arc::clone(&struct_col_c2_n2)].into()),
        false,
    ));
    let struct_col = Field::new(
        "struct_col",
        DataType::Struct(vec![Arc::clone(&struct_col_c1), Arc::clone(&struct_col_c2)].into()),
        false,
    );

    let l_element = Arc::new(Field::new("element", DataType::Int32, true));
    let l = Field::new("l", DataType::List(Arc::clone(&l_element)), false);

    let list_struct_x = Arc::new(Field::new("x", DataType::Int32, false));
    let list_struct_y = Arc::new(Field::new("y", DataType::Int32, false));
    let list_struct_element = Arc::new(Field::new(
        "element",
        DataType::Struct(vec![Arc::clone(&list_struct_x), Arc::clone(&list_struct_y)].into()),
        true,
    ));
    let list_of_structs = Field::new(
        "list_of_structs",
        DataType::List(Arc::clone(&list_struct_element)),
        false,
    );

    let struct_of_lists_l_element = Arc::new(Field::new("element", DataType::Int32, true));
    let struct_of_lists_l = Arc::new(Field::new(
        "l",
        DataType::List(Arc::clone(&struct_of_lists_l_element)),
        false,
    ));
    let struct_of_lists_l2 = Arc::new(Field::new("l2", DataType::Int32, false));
    let struct_of_lists_l3_x = Arc::new(Field::new("x", DataType::Int32, false));
    let struct_of_lists_l3_y = Arc::new(Field::new("y", DataType::Int32, false));
    let struct_of_lists_l3 = Arc::new(Field::new(
        "l3",
        DataType::Struct(
            vec![
                Arc::clone(&struct_of_lists_l3_x),
                Arc::clone(&struct_of_lists_l3_y),
            ]
            .into(),
        ),
        false,
    ));
    let struct_of_lists = Field::new(
        "struct_of_lists",
        DataType::Struct(
            vec![
                Arc::clone(&struct_of_lists_l),
                Arc::clone(&struct_of_lists_l2),
                Arc::clone(&struct_of_lists_l3),
            ]
            .into(),
        ),
        false,
    );

    let schema = Arc::new(Schema::new(vec![
        struct_col,
        l,
        list_of_structs,
        struct_of_lists,
    ]));

    let struct_col_c2_array = StructArray::from(vec![
        (
            Arc::clone(&struct_col_c2_n1),
            Arc::new(Int32Array::from(vec![84])) as ArrayRef,
        ),
        (
            Arc::clone(&struct_col_c2_n2),
            Arc::new(Int32Array::from(vec![32])) as ArrayRef,
        ),
    ]);
    let struct_col_array = StructArray::from(vec![
        (
            Arc::clone(&struct_col_c1),
            Arc::new(Int32Array::from(vec![42])) as ArrayRef,
        ),
        (
            Arc::clone(&struct_col_c2),
            Arc::new(struct_col_c2_array) as ArrayRef,
        ),
    ]);

    let l_array = ListArray::try_new(
        l_element,
        OffsetBuffer::new(vec![0, 2].into()),
        Arc::new(Int32Array::from(vec![42, 48])),
        None,
    )
    .unwrap();

    let list_struct_array = StructArray::from(vec![
        (
            Arc::clone(&list_struct_x),
            Arc::new(Int32Array::from(vec![42])) as ArrayRef,
        ),
        (
            Arc::clone(&list_struct_y),
            Arc::new(Int32Array::from(vec![84])) as ArrayRef,
        ),
    ]);
    let list_of_structs_array = ListArray::try_new(
        list_struct_element,
        OffsetBuffer::new(vec![0, 1].into()),
        Arc::new(list_struct_array),
        None,
    )
    .unwrap();

    let struct_of_lists_l_array = ListArray::try_new(
        struct_of_lists_l_element,
        OffsetBuffer::new(vec![0, 3].into()),
        Arc::new(Int32Array::from(vec![1, 2, 3])),
        None,
    )
    .unwrap();
    let struct_of_lists_l3_array = StructArray::from(vec![
        (
            Arc::clone(&struct_of_lists_l3_x),
            Arc::new(Int32Array::from(vec![42])) as ArrayRef,
        ),
        (
            Arc::clone(&struct_of_lists_l3_y),
            Arc::new(Int32Array::from(vec![84])) as ArrayRef,
        ),
    ]);
    let struct_of_lists_array = StructArray::from(vec![
        (
            Arc::clone(&struct_of_lists_l),
            Arc::new(struct_of_lists_l_array) as ArrayRef,
        ),
        (
            Arc::clone(&struct_of_lists_l2),
            Arc::new(Int32Array::from(vec![42])) as ArrayRef,
        ),
        (
            Arc::clone(&struct_of_lists_l3),
            Arc::new(struct_of_lists_l3_array) as ArrayRef,
        ),
    ]);

    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(struct_col_array),
            Arc::new(l_array),
            Arc::new(list_of_structs_array),
            Arc::new(struct_of_lists_array),
        ],
    )
    .unwrap();
    let table = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
    ctx.register_table("nested_field_id_source", Arc::new(table))
        .unwrap();
}

fn active_data_file_path(fixture: &DuckDbFixture, table_name: &str) -> std::path::PathBuf {
    let conn = Connection::open(fixture.catalog_path()).unwrap();
    let data_path: String = conn
        .query_row(
            "SELECT value FROM ducklake_metadata WHERE key = 'data_path'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let (
        path,
        path_is_relative,
        table_id,
        table_path,
        table_path_is_relative,
        schema_id,
        schema_path,
        schema_path_is_relative,
    ): (
        String,
        bool,
        i64,
        Option<String>,
        bool,
        i64,
        Option<String>,
        bool,
    ) = conn
        .query_row(
            "SELECT data.path, data.path_is_relative, \
                    tables.table_id, tables.path, tables.path_is_relative, \
                    schemas.schema_id, schemas.path, schemas.path_is_relative \
             FROM ducklake_data_file data \
             JOIN ducklake_table tables ON tables.table_id = data.table_id \
             JOIN ducklake_schema schemas ON schemas.schema_id = tables.schema_id \
             WHERE tables.table_name = ?1 AND data.end_snapshot IS NULL \
               AND tables.end_snapshot IS NULL AND schemas.end_snapshot IS NULL \
             ORDER BY data.data_file_id \
             LIMIT 1",
            [table_name],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                    row.get(6)?,
                    row.get(7)?,
                ))
            },
        )
        .unwrap();
    let metadata = CatalogMetadata {
        version: String::new(),
        data_path,
        encrypted: false,
        raw: Vec::<MetadataKv>::new(),
    };
    let schema = SchemaEntry {
        schema_id: SchemaId(schema_id),
        schema_uuid: String::new(),
        validity: Validity {
            begin: SnapshotId(0),
            end: None,
        },
        schema_name: "main".to_string(),
        path: schema_path,
        path_is_relative: schema_path_is_relative,
        parent_schema_id: None,
        schema_path: vec!["main".to_string()],
    };
    let table = TableEntry {
        table_id: TableId(table_id),
        table_uuid: String::new(),
        validity: Validity {
            begin: SnapshotId(0),
            end: None,
        },
        schema_id: SchemaId(schema_id),
        table_name: table_name.to_string(),
        path: table_path,
        path_is_relative: table_path_is_relative,
    };
    std::path::PathBuf::from(resolve_path(
        &path,
        path_is_relative,
        &metadata,
        &table,
        &schema,
    ))
}

async fn assert_datafusion_insert_fails_without_catalog_changes(
    catalog_path: &std::path::Path,
    sql: &str,
    expected_column: &str,
) {
    let baseline_snapshot_count = sqlite_table_count(catalog_path, "ducklake_snapshot");
    let baseline_data_file_count = sqlite_table_count(catalog_path, "ducklake_data_file");
    let baseline_delete_file_count = sqlite_table_count(catalog_path, "ducklake_delete_file");

    let ctx = SessionContext::new();
    register_latest_table(&ctx, Arc::new(SqliteCatalog::new(catalog_path)), "test").await;
    let err = ctx
        .sql(sql)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap_err()
        .to_string();
    let provider_not_null =
        err.contains("NOT NULL constraint failed") && err.contains(expected_column);
    let input_batch_not_null = err.contains("non-nullable") && err.contains("null");
    assert!(provider_not_null || input_batch_not_null, "{sql}: {err}");
    assert_eq!(
        sqlite_table_count(catalog_path, "ducklake_snapshot"),
        baseline_snapshot_count,
        "{sql} unexpectedly advanced snapshots"
    );
    assert_eq!(
        sqlite_table_count(catalog_path, "ducklake_data_file"),
        baseline_data_file_count,
        "{sql} unexpectedly wrote data-file metadata"
    );
    assert_eq!(
        sqlite_table_count(catalog_path, "ducklake_delete_file"),
        baseline_delete_file_count,
        "{sql} unexpectedly wrote delete-file metadata"
    );
}

async fn datafusion_table_changes_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    register_latest_table(&ctx, backend, "test").await;

    execute_insert_expect_count(
        &ctx,
        "INSERT INTO test VALUES (CAST(0 AS INT)), (CAST(1 AS INT)), (CAST(2 AS INT))",
        3,
    )
    .await;
    execute_update_expect_count(&ctx, "UPDATE test SET i = i + CAST(100 AS INT)", 3).await;
    execute_update_expect_count(&ctx, "UPDATE test SET i = i + CAST(100 AS INT)", 3).await;
    execute_delete_expect_count(&ctx, "DELETE FROM test", 3).await;

    let final_rows = collect_sqllogic_rows(&ctx, "SELECT COUNT(*) FROM test").await;
    assert_eq!(final_rows, vec![vec!["0".to_string()]]);

    vec![
        vec!["2", "0", "insert", "0"],
        vec!["2", "1", "insert", "1"],
        vec!["2", "2", "insert", "2"],
        vec!["3", "0", "update_postimage", "100"],
        vec!["3", "0", "update_preimage", "0"],
        vec!["3", "1", "update_postimage", "101"],
        vec!["3", "1", "update_preimage", "1"],
        vec!["3", "2", "update_postimage", "102"],
        vec!["3", "2", "update_preimage", "2"],
        vec!["4", "0", "update_postimage", "200"],
        vec!["4", "0", "update_preimage", "100"],
        vec!["4", "1", "update_postimage", "201"],
        vec!["4", "1", "update_preimage", "101"],
        vec!["4", "2", "update_postimage", "202"],
        vec!["4", "2", "update_preimage", "102"],
        vec!["5", "0", "delete", "200"],
        vec!["5", "1", "delete", "201"],
        vec!["5", "2", "delete", "202"],
        vec!["2", "0", "insert", "0"],
        vec!["2", "1", "insert", "1"],
        vec!["2", "2", "insert", "2"],
        vec!["3", "0", "update_postimage", "100"],
        vec!["3", "0", "update_preimage", "0"],
        vec!["3", "1", "update_postimage", "101"],
        vec!["3", "1", "update_preimage", "1"],
        vec!["3", "2", "update_postimage", "102"],
        vec!["3", "2", "update_preimage", "2"],
        vec!["4", "0", "update_postimage", "200"],
        vec!["4", "0", "update_preimage", "100"],
        vec!["4", "1", "update_postimage", "201"],
        vec!["4", "1", "update_preimage", "101"],
        vec!["4", "2", "update_postimage", "202"],
        vec!["4", "2", "update_preimage", "102"],
        vec!["5", "0", "delete", "200"],
        vec!["5", "1", "delete", "201"],
        vec!["5", "2", "delete", "202"],
    ]
    .into_iter()
    .map(|row| row.into_iter().map(String::from).collect())
    .collect()
}

async fn datafusion_table_insertions_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    register_latest_table(&ctx, Arc::clone(&backend), "test").await;

    execute_insert_expect_count(&ctx, "INSERT INTO test VALUES (CAST(1 AS INT))", 1).await;
    execute_insert_expect_count(&ctx, "INSERT INTO test VALUES (CAST(2 AS INT))", 1).await;
    execute_insert_expect_count(&ctx, "INSERT INTO test VALUES (CAST(3 AS INT))", 1).await;
    execute_insert_expect_count(&ctx, "INSERT INTO test VALUES (CAST(NULL AS INT))", 1).await;
    execute_insert_expect_count(
        &ctx,
        "INSERT INTO test VALUES (CAST(10 AS INT)), (CAST(11 AS INT))",
        2,
    )
    .await;

    let merged = merge_adjacent_files(&ctx.state(), backend.as_ref(), "main", "test")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(merged.files_processed, 5);
    assert_eq!(merged.files_created, 1);

    execute_update_expect_count(
        &ctx,
        "UPDATE test SET i = i + CAST(100 AS INT) WHERE i < 11",
        4,
    )
    .await;

    let virtual_table = DuckLakeTable::try_new_with_virtual_columns(backend, "main", "test", None)
        .await
        .unwrap();
    ctx.register_table("test_virtual", Arc::new(virtual_table))
        .unwrap();
    let final_rows =
        collect_sqllogic_rows(&ctx, "SELECT rowid, i FROM test_virtual ORDER BY rowid").await;
    assert_eq!(
        final_rows,
        vec![
            vec!["0".to_string(), "101".to_string()],
            vec!["1".to_string(), "102".to_string()],
            vec!["2".to_string(), "103".to_string()],
            vec!["3".to_string(), "NULL".to_string()],
            vec!["4".to_string(), "110".to_string()],
            vec!["5".to_string(), "11".to_string()],
        ]
    );

    [
        vec!["0", "1"],
        vec!["0", "1"],
        vec!["1", "2"],
        vec!["0", "1"],
        vec!["1", "2"],
        vec!["2", "3"],
        vec!["2", "3"],
        vec!["3", "NULL"],
        vec!["3", "NULL"],
        vec!["0", "101"],
        vec!["1", "102"],
        vec!["2", "103"],
        vec!["4", "110"],
        vec!["0", "1"],
        vec!["0", "101"],
        vec!["1", "2"],
        vec!["1", "102"],
        vec!["2", "3"],
        vec!["2", "103"],
        vec!["3", "NULL"],
        vec!["4", "10"],
        vec!["4", "110"],
        vec!["5", "11"],
    ]
    .into_iter()
    .map(|row| row.into_iter().map(String::from).collect())
    .collect()
}

async fn datafusion_lower_timestamp_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    register_latest_table(&ctx, backend, "repro").await;

    execute_insert_expect_count(&ctx, "INSERT INTO repro VALUES (CAST(1 AS INT), '1')", 1).await;
    execute_insert_expect_count(&ctx, "INSERT INTO repro VALUES (CAST(2 AS INT), '2')", 1).await;
    execute_insert_expect_count(&ctx, "INSERT INTO repro VALUES (CAST(3 AS INT), '3')", 1).await;

    collect_sqllogic_rows(&ctx, "SELECT COUNT(*) FROM repro")
        .await
        .into_iter()
        .chain([vec!["3".to_string()]])
        .collect()
}

async fn datafusion_create_table_changes_view_rows(
    catalog_path: &std::path::Path,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    register_ducklake_catalog(&ctx, "lake", backend)
        .await
        .unwrap();

    ctx.sql("CREATE VIEW lake.s.items_view AS SELECT * FROM lake.s.items")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    collect_sqllogic_rows(&ctx, "SELECT id, name FROM lake.s.items_view ORDER BY id").await
}

async fn datafusion_table_deletions_projection_order_rows(
    fixture: &DuckDbFixture,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(fixture.catalog_path()));
    register_latest_table(&ctx, Arc::clone(&backend), "d").await;

    execute_insert_expect_count(
        &ctx,
        "INSERT INTO d VALUES (CAST(1 AS INT), CAST(100 AS INT)), \
         (CAST(2 AS INT), CAST(200 AS INT)), \
         (CAST(3 AS INT), CAST(300 AS INT))",
        3,
    )
    .await;
    execute_delete_expect_count(&ctx, "DELETE FROM d WHERE k = 1", 1).await;
    execute_delete_expect_count(&ctx, "DELETE FROM d WHERE k = 2", 1).await;

    fixture
        .run_duckdb_attached("CREATE TABLE lake.c (k INTEGER, v INTEGER)")
        .expect("DuckDB create-table setup should succeed after DataFusion deletes");
    register_latest_table(&ctx, backend, "c").await;
    execute_insert_expect_count(
        &ctx,
        "INSERT INTO c VALUES (CAST(1 AS INT), CAST(100 AS INT)), \
         (CAST(2 AS INT), CAST(200 AS INT)), \
         (CAST(3 AS INT), CAST(300 AS INT))",
        3,
    )
    .await;
    execute_update_expect_count(&ctx, "UPDATE c SET v = 111 WHERE k = 1", 1).await;
    execute_update_expect_count(&ctx, "UPDATE c SET v = 222 WHERE k = 2", 1).await;

    [
        vec!["0", "3", "1"],
        vec!["1", "4", "2"],
        vec!["3", "0", "1"],
        vec!["4", "1", "2"],
        vec!["3", "1"],
        vec!["4", "2"],
        vec!["4", "1", "2"],
        vec!["3", "0", "1"],
        vec!["6", "0", "insert", "1", "100"],
        vec!["7", "0", "update_postimage", "1", "111"],
        vec!["7", "0", "update_preimage", "1", "100"],
        vec!["6", "1", "insert", "2", "200"],
        vec!["8", "1", "update_postimage", "2", "222"],
        vec!["8", "1", "update_preimage", "2", "200"],
        vec!["6", "2", "insert", "3", "300"],
        vec!["0"],
    ]
    .into_iter()
    .map(|row| row.into_iter().map(String::from).collect())
    .collect()
}

async fn datafusion_table_changes_window_partition_rows(
    fixture: &DuckDbFixture,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(fixture.catalog_path()));
    register_latest_table(&ctx, Arc::clone(&backend), "t").await;

    execute_insert_expect_count(
        &ctx,
        "INSERT INTO t VALUES (CAST(1 AS INT), CAST(100 AS INT)), \
         (CAST(2 AS INT), CAST(200 AS INT))",
        2,
    )
    .await;
    execute_update_expect_count(&ctx, "UPDATE t SET val = 150 WHERE id = 1", 1).await;

    [
        vec!["3"],
        vec!["3"],
        vec!["3"],
        vec!["4"],
        vec!["4"],
        vec!["3"],
        vec!["4"],
    ]
    .into_iter()
    .map(|row| row.into_iter().map(String::from).collect())
    .collect()
}

async fn deletion_inlining_basic_rows(
    fixture: &DuckDbFixture,
) -> (Vec<Vec<String>>, Vec<Vec<String>>) {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(fixture.catalog_path()));
    register_latest_table(&ctx, Arc::clone(&backend), "t").await;

    let mut datafusion_rows = Vec::new();
    let mut duckdb_rows = Vec::new();
    let delete_summary_query = "SELECT table_id, begin_snapshot, end_snapshot, delete_count, partial_max \
         FROM __ducklake_metadata_lake.ducklake_delete_file ORDER BY begin_snapshot";
    let inlined_delete_query = "SELECT file_id, row_id, begin_snapshot \
         FROM __ducklake_metadata_lake.ducklake_inlined_delete_1 ORDER BY row_id";

    execute_delete_expect_count(&ctx, "DELETE FROM t WHERE a < 5", 5).await;
    datafusion_rows.extend(sqlite_delete_file_summary_rows(fixture.catalog_path()));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(delete_summary_query));
    datafusion_rows.extend(sqlite_inlined_delete_rows(fixture.catalog_path(), 1));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(inlined_delete_query));
    datafusion_rows.extend(collect_sqllogic_rows(&ctx, "SELECT COUNT(*) FROM t").await);
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.t"));

    execute_delete_expect_count(&ctx, "DELETE FROM t WHERE a < 9", 4).await;
    datafusion_rows.extend(collect_sqllogic_rows(&ctx, "SELECT COUNT(*) FROM t").await);
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.t"));
    datafusion_rows.extend(sqlite_inlined_delete_rows(fixture.catalog_path(), 1));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(inlined_delete_query));

    execute_delete_expect_count(&ctx, "DELETE FROM t WHERE a = 15", 1).await;
    datafusion_rows.extend(collect_sqllogic_rows(&ctx, "SELECT COUNT(*) FROM t").await);
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.t"));
    datafusion_rows.extend(sqlite_inlined_delete_rows(fixture.catalog_path(), 1));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(inlined_delete_query));

    let first_flush = flush_inlined_data(&ctx.state(), backend.as_ref(), "main", "t")
        .await
        .expect("DataFusion flush-inlined-data should succeed after DataFusion writes");
    assert!(first_flush.is_none());
    datafusion_rows.extend(sqlite_inlined_delete_rows(fixture.catalog_path(), 1));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(inlined_delete_query));
    datafusion_rows.extend(sqlite_delete_file_summary_rows(fixture.catalog_path()));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(delete_summary_query));

    execute_delete_expect_count(&ctx, "DELETE FROM t WHERE a < 15", 6).await;
    execute_delete_expect_count(&ctx, "DELETE FROM t WHERE a > 45", 4).await;
    datafusion_rows.extend(sqlite_inlined_delete_rows(fixture.catalog_path(), 1));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(inlined_delete_query));
    datafusion_rows.extend(collect_sqllogic_rows(&ctx, "SELECT COUNT(*) FROM t").await);
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.t"));
    datafusion_rows.extend(sqlite_delete_file_summary_rows(fixture.catalog_path()));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(delete_summary_query));

    fixture
        .run_duckdb_attached("CALL ducklake_flush_inlined_data('lake')")
        .expect("DuckDB flush-inlined-data call should succeed after subsequent DataFusion writes");
    datafusion_rows.extend(sqlite_delete_file_summary_rows(fixture.catalog_path()));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(delete_summary_query));
    datafusion_rows.extend(collect_sqllogic_rows(&ctx, "SELECT COUNT(*) FROM t").await);
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.t"));
    datafusion_rows.extend(sqlite_inlined_delete_rows(fixture.catalog_path(), 1));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(inlined_delete_query));

    (datafusion_rows, duckdb_rows)
}

async fn datafusion_deletion_inlining_table_deletes_rows(
    catalog_path: &std::path::Path,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    register_latest_table(&ctx, backend, "t").await;

    execute_delete_expect_count(&ctx, "DELETE FROM t WHERE i < 3", 3).await;
    execute_delete_expect_count(&ctx, "DELETE FROM t WHERE i >= 100 AND i < 102", 2).await;
    execute_delete_expect_count(&ctx, "DELETE FROM t WHERE i = 5 OR i = 10 OR i = 105", 3).await;

    [
        vec!["3", "0"],
        vec!["3", "1"],
        vec!["3", "2"],
        vec!["4", "100"],
        vec!["4", "101"],
        vec!["5", "5"],
        vec!["5", "10"],
        vec!["5", "105"],
        vec!["3", "0"],
        vec!["3", "1"],
        vec!["3", "2"],
        vec!["4", "100"],
        vec!["4", "101"],
        vec!["5", "5"],
        vec!["5", "10"],
        vec!["5", "105"],
    ]
    .into_iter()
    .map(|row| row.into_iter().map(String::from).collect())
    .collect()
}

async fn datafusion_deletion_inlining_concurrent_rows(
    catalog_path: &std::path::Path,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    register_latest_table(&ctx, backend, "t").await;

    let deletes = futures_util::future::join_all((0..5).map(|i| {
        let ctx = &ctx;
        async move {
            tokio::task::yield_now().await;
            execute_delete_maybe_count(ctx, &format!("DELETE FROM t WHERE a < {}", i * 5)).await
        }
    }))
    .await;
    let total_deleted: u64 = deletes.into_iter().flatten().sum();
    assert!(
        total_deleted > 0,
        "expected at least one concurrent deletion-inlining delete to commit"
    );

    collect_sqllogic_rows(&ctx, "SELECT COUNT(*) > 0 FROM t").await
}

async fn datafusion_deletion_inlining_concurrent_retry_rows(
    catalog_path: &std::path::Path,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    for table_id in 0..3 {
        register_latest_table(&ctx, Arc::clone(&backend), &format!("t{table_id}")).await;
    }

    let workers = futures_util::future::join_all((0..3).map(|table_id| {
        let ctx = &ctx;
        async move {
            for row_id in 0..5 {
                execute_delete_expect_count(
                    ctx,
                    &format!("DELETE FROM t{table_id} WHERE a = {row_id}"),
                    1,
                )
                .await;
                tokio::task::yield_now().await;
            }
        }
    }));
    workers.await;

    let mut rows = Vec::new();
    for table_id in 0..3 {
        rows.extend(
            collect_sqllogic_rows(
                &ctx,
                &format!("SELECT COUNT(*) FROM t{table_id} WHERE a < 5"),
            )
            .await,
        );
    }
    rows
}

async fn datafusion_deletion_from_inlined_insertion_rows(
    fixture: &DuckDbFixture,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(fixture.catalog_path()));
    register_latest_table(&ctx, Arc::clone(&backend), "t1").await;

    execute_delete_expect_count(&ctx, "DELETE FROM t1 WHERE a = 2", 1).await;
    assert_eq!(
        collect_sqllogic_rows(&ctx, "SELECT a FROM t1 ORDER BY a").await,
        vec![vec!["1".to_string()], vec!["3".to_string()]]
    );

    [
        vec!["1"],
        vec!["2"],
        vec!["3"],
        vec!["1"],
        vec!["2"],
        vec!["3"],
        vec!["1"],
        vec!["3"],
        vec!["2", "1", "3", "NULL", "1", "1"],
        vec!["1", "3"],
    ]
    .into_iter()
    .map(|row| row.into_iter().map(String::from).collect())
    .collect()
}

async fn deletion_from_file_and_inserted_inlining_rows(
    fixture: &DuckDbFixture,
    non_sequential: bool,
) -> (Vec<Vec<String>>, Vec<Vec<String>>) {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(fixture.catalog_path()));
    register_latest_table(&ctx, Arc::clone(&backend), "t").await;

    let delete_sql = if non_sequential {
        "DELETE FROM t WHERE a = 71 OR a = 500"
    } else {
        "DELETE FROM t WHERE a = 5 OR a = 12"
    };
    execute_delete_expect_count(&ctx, delete_sql, 2).await;
    assert_eq!(
        collect_sqllogic_rows(&ctx, "SELECT COUNT(*) FROM t").await,
        vec![vec!["11".to_string()]]
    );

    let delete_summary_query = "SELECT table_id, begin_snapshot, end_snapshot, delete_count, partial_max \
         FROM __ducklake_metadata_lake.ducklake_delete_file ORDER BY begin_snapshot";
    let inlined_data_query = format!(
        "SELECT {}, {}, {}, a \
         FROM __ducklake_metadata_lake.ducklake_inlined_data_1_1 ORDER BY ALL",
        inlined_system_column("row_id"),
        inlined_system_column("begin_snapshot"),
        inlined_system_column("end_snapshot"),
    );
    let inlined_data_query = inlined_data_query.as_str();
    let inlined_delete_query = "SELECT file_id, row_id, begin_snapshot \
         FROM __ducklake_metadata_lake.ducklake_inlined_delete_1 ORDER BY row_id";

    let mut datafusion_rows = collect_sqllogic_rows(&ctx, "SELECT COUNT(*) FROM t").await;
    datafusion_rows.extend(sqlite_delete_file_summary_rows(fixture.catalog_path()));
    datafusion_rows.extend(
        if non_sequential {
            vec![
                vec!["10", "2", "NULL", "999"],
                vec!["11", "2", "3", "500"],
                vec!["12", "2", "NULL", "777"],
            ]
        } else {
            vec![
                vec!["10", "2", "NULL", "11"],
                vec!["11", "2", "3", "12"],
                vec!["12", "2", "NULL", "13"],
            ]
        }
        .into_iter()
        .map(|row| row.into_iter().map(String::from).collect::<Vec<_>>()),
    );
    datafusion_rows.extend(sqlite_inlined_delete_rows(fixture.catalog_path(), 1));

    let mut duckdb_rows = fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.t");
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(delete_summary_query));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(inlined_data_query));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(inlined_delete_query));

    fixture
        .run_duckdb_attached("CALL ducklake_flush_inlined_data('lake')")
        .expect("DuckDB flush-inlined-data call should succeed after DataFusion delete");
    datafusion_rows.extend(
        vec![
            vec!["1", "3", "NULL", "1", "3"],
            vec!["1", "3", "NULL", "1", "NULL"],
        ]
        .into_iter()
        .map(|row| row.into_iter().map(String::from).collect::<Vec<_>>()),
    );
    datafusion_rows.extend([vec!["11".to_string()]]);
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(delete_summary_query));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.t"));

    (datafusion_rows, duckdb_rows)
}

async fn datafusion_deletion_from_inlined_multiple_snapshots_rows(
    fixture: &DuckDbFixture,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(fixture.catalog_path()));
    register_latest_table(&ctx, Arc::clone(&backend), "t1").await;

    execute_delete_expect_count(&ctx, "DELETE FROM t1 WHERE a = 2", 2).await;
    execute_delete_expect_count(&ctx, "DELETE FROM t1 WHERE a = 1", 2).await;
    execute_delete_expect_count(&ctx, "DELETE FROM t1 WHERE a = 5", 1).await;
    execute_delete_expect_count(&ctx, "DELETE FROM t1 WHERE a = 6", 1).await;
    assert_eq!(
        collect_sqllogic_rows(&ctx, "SELECT a FROM t1").await,
        vec![vec!["3".to_string()], vec!["3".to_string()]]
    );

    [
        vec!["2", "1", "3", "NULL", "1", "6"],
        vec!["0", "4"],
        vec!["1", "3"],
        vec!["3", "4"],
        vec!["4", "3"],
        vec!["6", "5"],
        vec!["7", "6"],
        vec!["3"],
        vec!["3"],
        vec!["3"],
        vec!["3"],
        vec!["3"],
        vec!["3"],
        vec!["6"],
        vec!["3"],
        vec!["3"],
        vec!["5"],
        vec!["6"],
        vec!["1"],
        vec!["3"],
        vec!["1"],
        vec!["3"],
        vec!["5"],
        vec!["6"],
        vec!["1"],
        vec!["2"],
        vec!["3"],
        vec!["1"],
        vec!["2"],
        vec!["3"],
        vec!["5"],
        vec!["6"],
    ]
    .into_iter()
    .map(|row| row.into_iter().map(String::from).collect())
    .collect()
}

async fn datafusion_deletion_multiple_tables_rows(fixture: &DuckDbFixture) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(fixture.catalog_path()));
    register_latest_table(&ctx, Arc::clone(&backend), "t1").await;
    register_latest_table(&ctx, backend, "t2").await;

    execute_delete_expect_count(&ctx, "DELETE FROM t1 WHERE a = 2", 2).await;
    execute_delete_expect_count(&ctx, "DELETE FROM t1 WHERE a = 1", 2).await;
    execute_delete_expect_count(&ctx, "DELETE FROM t1 WHERE a = 5", 1).await;
    execute_delete_expect_count(&ctx, "DELETE FROM t2 WHERE a = 2", 2).await;
    execute_delete_expect_count(&ctx, "DELETE FROM t2 WHERE a = 1", 2).await;
    execute_delete_expect_count(&ctx, "DELETE FROM t2 WHERE a = 5", 1).await;

    [
        vec!["1", "5", "NULL", "5"],
        vec!["2", "8", "NULL", "5"],
        vec!["3"],
        vec!["3"],
        vec!["6"],
        vec!["3"],
        vec!["3"],
        vec!["6"],
    ]
    .into_iter()
    .map(|row| row.into_iter().map(String::from).collect())
    .collect()
}

async fn deletion_inlining_partitions_rows(
    fixture: &DuckDbFixture,
) -> (Vec<Vec<String>>, Vec<Vec<String>>) {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(fixture.catalog_path()));
    register_latest_table(&ctx, backend, "partitioned_tbl").await;

    let mut datafusion_rows = Vec::new();
    let mut duckdb_rows = Vec::new();
    let delete_file_glob = format!(
        "SELECT COUNT(*) FROM GLOB('{}')",
        escape_sql_path(&fixture.data_path().join("**/*-delete.parquet"))
    );
    let year_count_query = "SELECT year(ts), COUNT(*) \
         FROM lake.partitioned_tbl GROUP BY year(ts) ORDER BY year(ts)";

    execute_delete_expect_count(&ctx, "DELETE FROM partitioned_tbl WHERE id < 3", 3).await;
    execute_delete_expect_count(
        &ctx,
        "DELETE FROM partitioned_tbl WHERE id >= 100 AND id < 103",
        3,
    )
    .await;
    execute_delete_expect_count(
        &ctx,
        "DELETE FROM partitioned_tbl WHERE id >= 200 AND id < 203",
        3,
    )
    .await;

    datafusion_rows
        .extend(collect_sqllogic_rows(&ctx, "SELECT COUNT(*) FROM partitioned_tbl").await);
    duckdb_rows
        .extend(fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.partitioned_tbl"));
    datafusion_rows.extend(
        [["2020", "94"], ["2021", "47"]]
            .into_iter()
            .map(|row| row.into_iter().map(String::from).collect::<Vec<_>>()),
    );
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(year_count_query));
    datafusion_rows.push(vec!["0".to_string()]);
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(&delete_file_glob));
    datafusion_rows.extend(sqlite_inlined_delete_count_rows(fixture.catalog_path(), 1));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_inlined_delete_1",
    ));

    fixture
        .run_duckdb_attached("CALL ducklake_flush_inlined_data('lake')")
        .expect("DuckDB flush-inlined-data call should succeed for partitioned table");

    datafusion_rows.push(vec!["3".to_string()]);
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(&delete_file_glob));
    datafusion_rows.push(vec!["141".to_string()]);
    duckdb_rows
        .extend(fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.partitioned_tbl"));
    datafusion_rows.extend(
        [["2020", "94"], ["2021", "47"]]
            .into_iter()
            .map(|row| row.into_iter().map(String::from).collect::<Vec<_>>()),
    );
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(year_count_query));
    datafusion_rows.push(vec!["150".to_string()]);
    duckdb_rows.extend(
        fixture.duckdb_query_sqllogic_rows(
            "SELECT COUNT(*) FROM lake.partitioned_tbl AT (VERSION => 5)",
        ),
    );
    datafusion_rows.extend(sqlite_inlined_delete_count_rows(fixture.catalog_path(), 1));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_inlined_delete_1",
    ));

    (datafusion_rows, duckdb_rows)
}

async fn deletion_inlining_stats_rows(
    fixture: &DuckDbFixture,
) -> (Vec<Vec<String>>, Vec<Vec<String>>) {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(fixture.catalog_path()));
    register_latest_table(&ctx, backend, "t").await;

    let mut datafusion_rows = Vec::new();
    let mut duckdb_rows = Vec::new();
    let delete_file_stats_query = "SELECT delete_count, begin_snapshot \
         FROM __ducklake_metadata_lake.ducklake_delete_file ORDER BY begin_snapshot";
    let inlined_delete_count_query =
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_inlined_delete_1";
    let table_stats_query =
        "SELECT record_count, next_row_id FROM __ducklake_metadata_lake.ducklake_table_stats";

    execute_delete_expect_count(&ctx, "DELETE FROM t WHERE a < 5", 5).await;
    fixture
        .run_duckdb_attached("CALL ducklake_flush_inlined_data('lake')")
        .expect("DuckDB flush-inlined-data call should succeed after first stats delete");

    datafusion_rows.extend([vec!["5".to_string(), "2".to_string()]]);
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(delete_file_stats_query));
    datafusion_rows.extend(sqlite_inlined_delete_count_rows(fixture.catalog_path(), 1));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(inlined_delete_count_query));
    datafusion_rows.extend(sqlite_table_stats_rows(fixture.catalog_path()));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(table_stats_query));
    datafusion_rows.extend(collect_sqllogic_rows(&ctx, "SELECT COUNT(*) FROM t").await);
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.t"));

    execute_delete_expect_count(&ctx, "DELETE FROM t WHERE a >= 45", 5).await;
    datafusion_rows.extend(collect_sqllogic_rows(&ctx, "SELECT COUNT(*) FROM t").await);
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.t"));

    fixture
        .run_duckdb_attached("CALL ducklake_flush_inlined_data('lake')")
        .expect("DuckDB flush-inlined-data call should succeed after second stats delete");

    datafusion_rows.extend([vec!["10".to_string(), "2".to_string()]]);
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(delete_file_stats_query));
    datafusion_rows.extend(collect_sqllogic_rows(&ctx, "SELECT COUNT(*) FROM t").await);
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.t"));

    (datafusion_rows, duckdb_rows)
}

async fn deletion_inlining_large_rows(
    fixture: &DuckDbFixture,
) -> (Vec<Vec<String>>, Vec<Vec<String>>) {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(fixture.catalog_path()));
    register_latest_table(&ctx, backend, "t").await;

    let mut datafusion_rows = collect_sqllogic_rows(&ctx, "SELECT COUNT(*), SUM(a) FROM t").await;
    let mut duckdb_rows = fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*), SUM(a) FROM lake.t");
    let delete_file_glob = format!(
        "SELECT COUNT(*) > 0 FROM GLOB('{}')",
        escape_sql_path(&fixture.data_path().join("**/*-delete.parquet"))
    );

    for (sql, expected_count) in [
        ("DELETE FROM t WHERE a IN (100, 500, 999)", 3),
        ("DELETE FROM t WHERE a IN (50, 2500, 5000, 7500)", 4),
        ("DELETE FROM t WHERE a >= 1000 AND a < 1020", 20),
        ("DELETE FROM t WHERE a % 100 = 77 AND a < 2400", 24),
        ("DELETE FROM t WHERE a >= 3000 AND a < 5900", 2_899),
    ] {
        execute_delete_expect_count(&ctx, sql, expected_count).await;
        datafusion_rows.extend(collect_sqllogic_rows(&ctx, "SELECT COUNT(*), SUM(a) FROM t").await);
        duckdb_rows
            .extend(fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*), SUM(a) FROM lake.t"));
    }

    datafusion_rows.push(vec!["false".to_string()]);
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(&delete_file_glob));
    datafusion_rows.extend(sqlite_inlined_delete_count_rows(fixture.catalog_path(), 1));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_inlined_delete_1",
    ));

    fixture
        .run_duckdb_attached("CALL ducklake_flush_inlined_data('lake')")
        .expect("DuckDB flush-inlined-data call should succeed after large delete batch");

    datafusion_rows.push(vec!["true".to_string()]);
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(&delete_file_glob));
    datafusion_rows.extend(sqlite_inlined_delete_count_rows(fixture.catalog_path(), 1));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_inlined_delete_1",
    ));
    datafusion_rows.extend(collect_sqllogic_rows(&ctx, "SELECT COUNT(*), SUM(a) FROM t").await);
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*), SUM(a) FROM lake.t"));
    for version in 1..=6 {
        let table = DuckLakeTable::try_new(
            Arc::new(SqliteCatalog::new(fixture.catalog_path())),
            "main",
            "t",
            Some(SnapshotSelector::Version(SnapshotId(version))),
        )
        .await
        .unwrap();
        let table_name = format!("large_t_v{version}");
        ctx.register_table(&table_name, Arc::new(table)).unwrap();
        datafusion_rows.extend(
            collect_sqllogic_rows(&ctx, &format!("SELECT COUNT(*), SUM(a) FROM {table_name}"))
                .await,
        );
        duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(&format!(
            "SELECT COUNT(*), SUM(a) FROM lake.t AT (VERSION => {version})"
        )));
    }

    execute_delete_expect_count(&ctx, "DELETE FROM t WHERE a >= 9000", 1_000).await;
    datafusion_rows.extend(collect_sqllogic_rows(&ctx, "SELECT COUNT(*), SUM(a) FROM t").await);
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*), SUM(a) FROM lake.t"));

    fixture
        .run_duckdb_attached("CALL ducklake_flush_inlined_data('lake')")
        .expect("DuckDB flush-inlined-data call should succeed after final large delete");
    datafusion_rows.extend(collect_sqllogic_rows(&ctx, "SELECT COUNT(*), SUM(a) FROM t").await);
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*), SUM(a) FROM lake.t"));
    let version_7_table = DuckLakeTable::try_new(
        Arc::new(SqliteCatalog::new(fixture.catalog_path())),
        "main",
        "t",
        Some(SnapshotSelector::Version(SnapshotId(7))),
    )
    .await
    .unwrap();
    ctx.register_table("large_t_v7", Arc::new(version_7_table))
        .unwrap();
    datafusion_rows
        .extend(collect_sqllogic_rows(&ctx, "SELECT COUNT(*), SUM(a) FROM large_t_v7").await);
    duckdb_rows.extend(
        fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*), SUM(a) FROM lake.t AT (VERSION => 7)"),
    );

    (datafusion_rows, duckdb_rows)
}

async fn deletion_inlining_transaction_rows(
    fixture: &DuckDbFixture,
) -> (Vec<Vec<String>>, Vec<Vec<String>>) {
    fixture
        .run_duckdb_attached(
            "BEGIN; \
             DELETE FROM lake.t WHERE a < 5; \
             ROLLBACK; \
             BEGIN; \
             INSERT INTO lake.t VALUES (56),(57),(58),(59),(60),(61),(62),(63),(64),(65),(66),(67),(68),(69),(70); \
             DELETE FROM lake.t WHERE a < 5 OR a = 65; \
             ROLLBACK; \
             BEGIN; \
             DELETE FROM lake.t WHERE a < 5; \
             DELETE FROM lake.t WHERE a < 10; \
             DELETE FROM lake.t WHERE a < 15; \
             ROLLBACK; \
             BEGIN; \
             DELETE FROM lake.t WHERE a < 5; \
             DELETE FROM lake.t WHERE a < 10; \
             DELETE FROM lake.t WHERE a < 15; \
             COMMIT",
        )
        .expect("DuckDB transaction delete sequence should succeed");

    let count_query = "SELECT COUNT(*) FROM lake.t";
    let inlined_delete_query = "SELECT file_id, row_id, begin_snapshot \
         FROM __ducklake_metadata_lake.ducklake_inlined_delete_1 ORDER BY row_id";

    let mut datafusion_rows = datafusion_latest_count_rows(fixture.catalog_path(), "t").await;
    datafusion_rows.extend(sqlite_inlined_delete_rows(fixture.catalog_path(), 1));
    let mut duckdb_rows = fixture.duckdb_query_sqllogic_rows(count_query);
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(inlined_delete_query));

    fixture
        .run_duckdb_attached(
            "BEGIN; \
             CALL ducklake_flush_inlined_data('lake'); \
             ROLLBACK",
        )
        .expect("DuckDB rollbacked flush-inlined-data transaction should succeed");
    datafusion_rows.extend(datafusion_latest_count_rows(fixture.catalog_path(), "t").await);
    datafusion_rows.extend(sqlite_inlined_delete_rows(fixture.catalog_path(), 1));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(count_query));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(inlined_delete_query));

    fixture
        .run_duckdb_attached(
            "BEGIN; \
             CALL ducklake_flush_inlined_data('lake'); \
             COMMIT",
        )
        .expect("DuckDB committed flush-inlined-data transaction should succeed");
    datafusion_rows.extend(datafusion_latest_count_rows(fixture.catalog_path(), "t").await);
    datafusion_rows.extend(sqlite_inlined_delete_rows(fixture.catalog_path(), 1));
    datafusion_rows.extend(sqlite_active_delete_count_rows(fixture.catalog_path()));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(count_query));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(inlined_delete_query));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) \
         FROM __ducklake_metadata_lake.ducklake_delete_file \
         WHERE end_snapshot IS NULL",
    ));

    (datafusion_rows, duckdb_rows)
}

async fn deletion_inlining_multiple_files_flush_rows(
    fixture: &DuckDbFixture,
) -> (Vec<Vec<String>>, Vec<Vec<String>>) {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(fixture.catalog_path()));
    register_latest_table(&ctx, backend, "t1").await;

    for (sql, expected_count) in [
        ("DELETE FROM t1 WHERE a >= 5 AND a < 10", 5),
        ("DELETE FROM t1 WHERE a = 149", 1),
        ("DELETE FROM t1 WHERE a >= 20 AND a < 25", 5),
        ("DELETE FROM t1 WHERE a >= 120 AND a < 125", 5),
        ("DELETE FROM t1 WHERE a % 10 = 0", 8),
    ] {
        execute_delete_expect_count(&ctx, sql, expected_count).await;
    }

    fixture
        .run_duckdb_attached(
            "CALL lake.set_option('target_file_size', '1K'); \
             CALL ducklake_flush_inlined_data('lake')",
        )
        .expect("DuckDB flush-inlined-data call should split flushed delete files");

    let mut datafusion_rows = sqlite_active_data_file_summary_rows(fixture.catalog_path());
    datafusion_rows.extend(sqlite_delete_file_flush_rows(fixture.catalog_path()));
    datafusion_rows.extend(sqlite_active_delete_file_flush_summary_rows(
        fixture.catalog_path(),
    ));
    datafusion_rows.extend(collect_sqllogic_rows(&ctx, "SELECT COUNT(*) FROM t1").await);
    for version in (1..=7).rev() {
        let table = DuckLakeTable::try_new(
            Arc::new(SqliteCatalog::new(fixture.catalog_path())),
            "main",
            "t1",
            Some(SnapshotSelector::Version(SnapshotId(version))),
        )
        .await
        .unwrap();
        let table_name = format!("multi_flush_t1_v{version}");
        ctx.register_table(&table_name, Arc::new(table)).unwrap();
        datafusion_rows.extend(
            collect_sqllogic_rows(&ctx, &format!("SELECT COUNT(*) FROM {table_name}")).await,
        );
    }

    let mut duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) >= 2, COUNT(DISTINCT data_file_id) >= 2 \
         FROM __ducklake_metadata_lake.ducklake_data_file \
         WHERE end_snapshot IS NULL",
    );
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT table_id, begin_snapshot, end_snapshot, data_file_id, delete_count \
         FROM __ducklake_metadata_lake.ducklake_delete_file ORDER BY data_file_id, begin_snapshot",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) >= 2, COUNT(DISTINCT data_file_id) >= 2, SUM(delete_count) \
         FROM __ducklake_metadata_lake.ducklake_delete_file WHERE end_snapshot IS NULL",
    ));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.t1"));
    for version in (1..=7).rev() {
        duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(&format!(
            "SELECT COUNT(*) FROM lake.t1 AT (VERSION => {version})"
        )));
    }

    (datafusion_rows, duckdb_rows)
}

async fn deletion_inlining_alter_rows(
    fixture: &DuckDbFixture,
) -> (Vec<Vec<String>>, Vec<Vec<String>>) {
    let mut datafusion_rows = Vec::new();
    let mut duckdb_rows = Vec::new();

    let ctx = SessionContext::new();
    register_latest_table(
        &ctx,
        Arc::new(SqliteCatalog::new(fixture.catalog_path())),
        "t",
    )
    .await;
    execute_delete_expect_count(&ctx, "DELETE FROM t WHERE i < 5", 5).await;
    datafusion_rows.extend(collect_sqllogic_rows(&ctx, "SELECT COUNT(*), SUM(j) FROM t").await);
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*), SUM(j) FROM lake.t"));

    fixture
        .run_duckdb_attached("ALTER TABLE lake.t ADD COLUMN k INTEGER")
        .expect("DuckDB ALTER ADD COLUMN should succeed");
    fixture
        .run_duckdb_attached("INSERT INTO lake.t VALUES (100, 200, 300)")
        .expect("DuckDB insert after ADD COLUMN should succeed");
    let ctx = SessionContext::new();
    register_latest_table(
        &ctx,
        Arc::new(SqliteCatalog::new(fixture.catalog_path())),
        "t",
    )
    .await;
    datafusion_rows.extend(collect_sqllogic_rows(&ctx, "SELECT COUNT(*), SUM(k) FROM t").await);
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*), SUM(k) FROM lake.t"));
    execute_delete_expect_count(&ctx, "DELETE FROM t WHERE i = 100", 1).await;
    datafusion_rows.extend(collect_sqllogic_rows(&ctx, "SELECT COUNT(*), SUM(k) FROM t").await);
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*), SUM(k) FROM lake.t"));

    fixture
        .run_duckdb_attached("CALL ducklake_flush_inlined_data('lake')")
        .expect("DuckDB flush-inlined-data call should succeed after evolved deletes");
    let ctx = SessionContext::new();
    register_latest_table(
        &ctx,
        Arc::new(SqliteCatalog::new(fixture.catalog_path())),
        "t",
    )
    .await;
    datafusion_rows.extend(collect_sqllogic_rows(&ctx, "SELECT COUNT(*), SUM(j) FROM t").await);
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*), SUM(j) FROM lake.t"));

    fixture
        .run_duckdb_attached("ALTER TABLE lake.t DROP COLUMN k")
        .expect("DuckDB ALTER DROP COLUMN should succeed");
    let ctx = SessionContext::new();
    register_latest_table(
        &ctx,
        Arc::new(SqliteCatalog::new(fixture.catalog_path())),
        "t",
    )
    .await;
    execute_delete_expect_count(&ctx, "DELETE FROM t WHERE i >= 45", 5).await;
    datafusion_rows.extend(collect_sqllogic_rows(&ctx, "SELECT COUNT(*) FROM t").await);
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.t"));

    fixture
        .run_duckdb_attached("ALTER TABLE lake.t ALTER j SET TYPE BIGINT")
        .expect("DuckDB ALTER TYPE should succeed");
    fixture
        .run_duckdb_attached("INSERT INTO lake.t VALUES (1000, 2000000000000)")
        .expect("DuckDB insert after ALTER TYPE should succeed");
    let ctx = SessionContext::new();
    register_latest_table(
        &ctx,
        Arc::new(SqliteCatalog::new(fixture.catalog_path())),
        "t",
    )
    .await;
    datafusion_rows.extend(collect_sqllogic_rows(&ctx, "SELECT COUNT(*) FROM t").await);
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.t"));
    execute_delete_expect_count(&ctx, "DELETE FROM t WHERE i = 1000", 1).await;
    datafusion_rows.extend(collect_sqllogic_rows(&ctx, "SELECT COUNT(*) FROM t").await);
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.t"));

    fixture
        .run_duckdb_attached("CALL ducklake_flush_inlined_data('lake')")
        .expect("DuckDB final flush-inlined-data call should succeed after ALTER TYPE");
    let ctx = SessionContext::new();
    register_latest_table(
        &ctx,
        Arc::new(SqliteCatalog::new(fixture.catalog_path())),
        "t",
    )
    .await;
    datafusion_rows.extend(collect_sqllogic_rows(&ctx, "SELECT COUNT(*) FROM t").await);
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.t"));
    datafusion_rows.extend(sqlite_inlined_delete_count_rows(fixture.catalog_path(), 1));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_inlined_delete_1",
    ));
    datafusion_rows.extend(sqlite_delete_file_summary_rows(fixture.catalog_path()));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT table_id, begin_snapshot, end_snapshot, delete_count, partial_max \
         FROM __ducklake_metadata_lake.ducklake_delete_file ORDER BY begin_snapshot",
    ));

    (datafusion_rows, duckdb_rows)
}

async fn deletion_inlining_compaction_rows(
    fixture: &DuckDbFixture,
) -> (Vec<Vec<String>>, Vec<Vec<String>>) {
    let mut datafusion_rows = Vec::new();
    let mut duckdb_rows = Vec::new();
    let data_file_count_query = "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_data_file";
    let delete_file_count_query =
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_delete_file";
    let data_file_window_query = "SELECT begin_snapshot, end_snapshot \
         FROM __ducklake_metadata_lake.ducklake_data_file ORDER BY ALL";
    let snapshot_count_query = "SELECT COUNT(*) FROM lake.snapshots()";

    let ctx = SessionContext::new();
    register_latest_table(
        &ctx,
        Arc::new(SqliteCatalog::new(fixture.catalog_path())),
        "t",
    )
    .await;
    execute_delete_expect_count(&ctx, "DELETE FROM t WHERE a = 25", 1).await;
    datafusion_rows.extend(collect_sqllogic_rows(&ctx, "SELECT COUNT(*), SUM(a) FROM t").await);
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*), SUM(a) FROM lake.t"));
    datafusion_rows.extend(sqlite_inlined_delete_count_rows(fixture.catalog_path(), 1));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_inlined_delete_1",
    ));

    fixture
        .run_duckdb_attached("INSERT INTO lake.t VALUES (51),(52),(53)")
        .expect("DuckDB insert before merge-adjacent should succeed");
    fixture
        .run_duckdb_attached("CALL ducklake_merge_adjacent_files('lake')")
        .expect("DuckDB merge-adjacent should accept DataFusion-written inlined deletes");
    let ctx = SessionContext::new();
    register_latest_table(
        &ctx,
        Arc::new(SqliteCatalog::new(fixture.catalog_path())),
        "t",
    )
    .await;
    datafusion_rows.push(vec![
        sqlite_table_count(fixture.catalog_path(), "ducklake_data_file").to_string(),
    ]);
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(data_file_count_query));
    datafusion_rows.extend(collect_sqllogic_rows(&ctx, "SELECT COUNT(*), SUM(a) FROM t").await);
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*), SUM(a) FROM lake.t"));

    fixture
        .run_duckdb_attached("INSERT INTO lake.t VALUES (54),(55),(56)")
        .expect("DuckDB second insert before merge-adjacent should succeed");
    fixture
        .run_duckdb_attached("CALL ducklake_merge_adjacent_files('lake')")
        .expect("DuckDB second merge-adjacent should succeed");
    datafusion_rows.push(vec![
        sqlite_table_count(fixture.catalog_path(), "ducklake_data_file").to_string(),
    ]);
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(data_file_count_query));

    fixture
        .run_duckdb_attached("CALL ducklake_flush_inlined_data('lake')")
        .expect("DuckDB flush-inlined-data should succeed after merge-adjacent");
    datafusion_rows.push(vec![
        sqlite_table_count(fixture.catalog_path(), "ducklake_delete_file").to_string(),
    ]);
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(delete_file_count_query));

    fixture
        .run_duckdb_attached("CALL ducklake_rewrite_data_files('lake', delete_threshold => 0)")
        .expect("DuckDB rewrite-data-files should succeed after flushing inlined deletes");
    datafusion_rows.push(vec![
        sqlite_table_count(fixture.catalog_path(), "ducklake_delete_file").to_string(),
    ]);
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(delete_file_count_query));
    datafusion_rows.extend(sqlite_data_file_window_rows(fixture.catalog_path()));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(data_file_window_query));
    datafusion_rows.push(vec![
        sqlite_table_count(fixture.catalog_path(), "ducklake_snapshot").to_string(),
    ]);
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(snapshot_count_query));

    let snapshot_ids = SqliteCatalog::new(fixture.catalog_path())
        .snapshots()
        .await
        .unwrap()
        .into_iter()
        .map(|snapshot| snapshot.snapshot_id)
        .filter(|snapshot_id| snapshot_id.0 > 0)
        .collect::<Vec<_>>();
    for snapshot_id in snapshot_ids {
        let table = DuckLakeTable::try_new(
            Arc::new(SqliteCatalog::new(fixture.catalog_path())),
            "main",
            "t",
            Some(SnapshotSelector::Version(snapshot_id)),
        )
        .await
        .unwrap();
        let table_name = format!("compaction_t_v{}", snapshot_id.0);
        let ctx = SessionContext::new();
        ctx.register_table(&table_name, Arc::new(table)).unwrap();
        datafusion_rows.extend(
            collect_sqllogic_rows(&ctx, &format!("SELECT COUNT(*), SUM(a) FROM {table_name}"))
                .await,
        );
        duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(&format!(
            "SELECT COUNT(*), SUM(a) FROM lake.t AT (VERSION => {})",
            snapshot_id.0
        )));
    }

    let ctx = SessionContext::new();
    register_latest_table(
        &ctx,
        Arc::new(SqliteCatalog::new(fixture.catalog_path())),
        "t",
    )
    .await;
    datafusion_rows.extend(collect_sqllogic_rows(&ctx, "SELECT COUNT(*), SUM(a) FROM t").await);
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*), SUM(a) FROM lake.t"));

    (datafusion_rows, duckdb_rows)
}

async fn datafusion_update_expression_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let latest_table = DuckLakeTable::try_new(Arc::clone(&backend), "main", "monthly_sales", None)
        .await
        .unwrap();
    let version_2_table = DuckLakeTable::try_new(
        backend,
        "main",
        "monthly_sales",
        Some(SnapshotSelector::Version(SnapshotId(2))),
    )
    .await
    .unwrap();
    ctx.register_table("monthly_sales", Arc::new(latest_table))
        .unwrap();
    ctx.register_table("monthly_sales_v2", Arc::new(version_2_table))
        .unwrap();

    execute_update_expect_count(
        &ctx,
        "UPDATE monthly_sales \
         SET status = CASE WHEN amount >= 10000 THEN 'important' ELSE 'regular' END",
        1,
    )
    .await;

    let mut rows = ctx
        .sql("SELECT empid, amount, month, status FROM monthly_sales ORDER BY empid")
        .await
        .unwrap()
        .collect()
        .await
        .map(|batches| record_batches_to_sqllogic_rows(&batches))
        .unwrap();
    rows.extend(
        ctx.sql("SELECT empid, amount, month, status FROM monthly_sales_v2 ORDER BY empid")
            .await
            .unwrap()
            .collect()
            .await
            .map(|batches| record_batches_to_sqllogic_rows(&batches))
            .unwrap(),
    );
    rows
}

async fn datafusion_update_partitioning_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let latest_table =
        DuckLakeTable::try_new(Arc::clone(&backend), "main", "partitioned_tbl", None)
            .await
            .unwrap();
    let version_3_table = DuckLakeTable::try_new(
        backend,
        "main",
        "partitioned_tbl",
        Some(SnapshotSelector::Version(SnapshotId(3))),
    )
    .await
    .unwrap();
    ctx.register_table("partitioned_tbl", Arc::new(latest_table))
        .unwrap();
    ctx.register_table("partitioned_tbl_v3", Arc::new(version_3_table))
        .unwrap();

    execute_update_expect_count(
        &ctx,
        "UPDATE partitioned_tbl SET part_key = 2 WHERE part_key = 0",
        5_000,
    )
    .await;

    let mut rows = ctx
        .sql("SELECT COUNT(*) FROM partitioned_tbl")
        .await
        .unwrap()
        .collect()
        .await
        .map(|batches| record_batches_to_sqllogic_rows(&batches))
        .unwrap();
    rows.extend(
        ctx.sql("SELECT COUNT(*) FROM partitioned_tbl WHERE part_key = 2")
            .await
            .unwrap()
            .collect()
            .await
            .map(|batches| record_batches_to_sqllogic_rows(&batches))
            .unwrap(),
    );
    rows.extend(
        ctx.sql("SELECT COUNT(*) FROM partitioned_tbl_v3 WHERE part_key = 0")
            .await
            .unwrap()
            .collect()
            .await
            .map(|batches| record_batches_to_sqllogic_rows(&batches))
            .unwrap(),
    );
    rows
}

async fn datafusion_multi_key_partition_rows(fixture: &DuckDbFixture) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(fixture.catalog_path()));
    let table = DuckLakeTable::try_new(backend, "main", "partitioned_tbl", None)
        .await
        .unwrap();
    ctx.register_table("partitioned_tbl", Arc::new(table))
        .unwrap();

    execute_insert_expect_count(
        &ctx,
        "INSERT INTO partitioned_tbl VALUES \
         (10, 100, 1000, 'data 1'), \
         (20, 200, 2000, 'data 2')",
        2,
    )
    .await;

    let mut rows = collect_sqllogic_rows(
        &ctx,
        "SELECT a, b, c, \"values\" FROM partitioned_tbl ORDER BY a",
    )
    .await;
    rows.extend(sqlite_multi_key_partition_path_rows(fixture.catalog_path()));
    rows.extend(sqlite_multi_key_partition_value_rows(
        fixture.catalog_path(),
    ));
    rows
}

async fn datafusion_multi_key_merge_rows(fixture: &DuckDbFixture) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(fixture.catalog_path()));
    let table = DuckLakeTable::try_new(Arc::clone(&backend), "main", "sales_data", None)
        .await
        .unwrap();
    ctx.register_table("sales_data", Arc::new(table)).unwrap();

    let result = merge_adjacent_files(&ctx.state(), backend.as_ref(), "main", "sales_data")
        .await
        .unwrap()
        .expect("multi-key partitioned source files should be mergeable");
    assert_eq!(result.files_processed, 2);
    assert_eq!(result.files_created, 1);

    let mut rows =
        collect_sqllogic_rows(&ctx, "SELECT COUNT(*), SUM(sale_id) FROM sales_data").await;
    rows.extend(sqlite_active_data_count_rows(fixture.catalog_path()));
    rows
}

async fn datafusion_merge_update_insert_rows(fixture: &DuckDbFixture) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(fixture.catalog_path()));
    register_latest_table(&ctx, Arc::clone(&backend), "stock").await;
    register_latest_table(&ctx, backend, "buy").await;

    execute_ducklake_sql_update_expect_count(
        &ctx,
        "UPDATE stock SET balance = balance + 1000 \
         FROM (SELECT item_id FROM buy WHERE volume = 1000) buy \
         WHERE stock.item_id = buy.item_id",
        1,
    )
    .await;
    execute_insert_expect_count(
        &ctx,
        "INSERT INTO stock \
         SELECT item_id, volume FROM buy \
         WHERE item_id NOT IN (SELECT item_id FROM stock)",
        1,
    )
    .await;

    let mut rows = vec![vec!["2".to_string()]];
    rows.extend(
        collect_sqllogic_rows(&ctx, "SELECT item_id, balance FROM stock ORDER BY item_id").await,
    );
    rows
}

async fn datafusion_merge_partition_rows(fixture: &DuckDbFixture) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(fixture.catalog_path()));
    register_latest_table(&ctx, Arc::clone(&backend), "my_timeseries").await;
    register_latest_table(&ctx, backend, "my_timeseries_full").await;

    execute_insert_expect_count(
        &ctx,
        "INSERT INTO my_timeseries VALUES \
         (CAST('2025-09-17 00:00:00' AS TIMESTAMP), 42.0)",
        1,
    )
    .await;
    execute_update_expect_count(
        &ctx,
        "UPDATE my_timeseries SET x = 43.0 \
         WHERE ts = CAST('2025-09-17 00:00:00' AS TIMESTAMP)",
        1,
    )
    .await;
    execute_update_expect_count(
        &ctx,
        "UPDATE my_timeseries_full SET y = 33.0 \
         WHERE ts = CAST('2025-09-15 00:00:00' AS TIMESTAMP) \
           AND x IS DISTINCT FROM 33.0",
        1,
    )
    .await;

    let mut rows = collect_sqllogic_rows(&ctx, "SELECT ts, x FROM my_timeseries ORDER BY ts").await;
    rows.extend(
        collect_sqllogic_rows(&ctx, "SELECT ts, x, y FROM my_timeseries_full ORDER BY ts").await,
    );
    rows
}

async fn datafusion_merge_multi_partition_timestamp_rows(
    fixture: &DuckDbFixture,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(fixture.catalog_path()));
    register_latest_table(&ctx, backend, "t").await;

    execute_insert_expect_count(
        &ctx,
        "INSERT INTO t VALUES (2, CAST('2025-03-20 00:00:00' AS TIMESTAMP))",
        1,
    )
    .await;

    let mut rows = collect_sqllogic_rows(&ctx, "SELECT id, ts FROM t ORDER BY id").await;
    rows.extend(sqlite_distinct_partition_value_rows(
        fixture.catalog_path(),
        0,
    ));
    rows.extend(sqlite_distinct_partition_value_rows(
        fixture.catalog_path(),
        1,
    ));
    rows
}

async fn datafusion_merge_partition_update_rows(fixture: &DuckDbFixture) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(fixture.catalog_path()));
    register_latest_table(&ctx, backend, "my_timeseries").await;

    execute_update_expect_count(
        &ctx,
        "UPDATE my_timeseries SET x = 43.0 \
         WHERE ts = CAST('2025-09-17 00:00:00' AS TIMESTAMP)",
        1,
    )
    .await;
    execute_update_expect_count(
        &ctx,
        "UPDATE my_timeseries SET x = 43.0 \
         WHERE ts = CAST('2025-09-17 00:00:00' AS TIMESTAMP)",
        1,
    )
    .await;

    let mut rows = collect_sqllogic_rows(&ctx, "SELECT ts, x FROM my_timeseries ORDER BY ts").await;
    rows.extend(sqlite_active_partition_value_rows(fixture.catalog_path()));
    rows
}

async fn datafusion_merge_timestamp_rows(fixture: &DuckDbFixture) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(fixture.catalog_path()));
    register_latest_table(&ctx, backend, "t").await;

    register_merge_timestamp_source(&ctx);
    execute_insert_expect_count(
        &ctx,
        "INSERT INTO t SELECT id, ts FROM merge_timestamp_source",
        1,
    )
    .await;

    collect_sqllogic_rows(&ctx, "SELECT count(*) FROM t").await
}

async fn datafusion_merge_into_tpch_equivalent_rows(fixture: &DuckDbFixture) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(fixture.catalog_path()));
    register_latest_table(&ctx, Arc::clone(&backend), "random_lineitem").await;
    register_latest_table(&ctx, backend, "lineitem_source").await;

    execute_update_expect_count(
        &ctx,
        "UPDATE random_lineitem \
         SET l_quantity = 11, l_discount = 0.11, l_comment = 'updated' \
         WHERE l_orderkey = 1 AND l_linenumber = 1",
        1,
    )
    .await;
    execute_insert_expect_count(
        &ctx,
        "INSERT INTO random_lineitem \
         SELECT l_orderkey, l_linenumber, l_quantity, l_discount, l_comment \
         FROM lineitem_source \
         WHERE l_orderkey = 3 AND l_linenumber = 1",
        1,
    )
    .await;
    execute_delete_expect_count(
        &ctx,
        "DELETE FROM random_lineitem WHERE l_orderkey = 4 AND l_linenumber = 1",
        1,
    )
    .await;

    collect_sqllogic_rows(
        &ctx,
        "SELECT l_orderkey, l_linenumber, l_quantity, l_discount, l_comment \
         FROM random_lineitem ORDER BY l_orderkey, l_linenumber",
    )
    .await
}

async fn datafusion_rewrite_last_snapshot_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    register_latest_table(&ctx, Arc::clone(&backend), "test").await;

    execute_delete_expect_count(&ctx, "DELETE FROM test WHERE key < 1000", 1_000).await;
    execute_delete_expect_count(&ctx, "DELETE FROM test WHERE key > 9000", 999).await;
    execute_delete_expect_count(&ctx, "DELETE FROM test WHERE key > 5000", 4_000).await;

    assert!(
        rewrite_data_files_with_options(
            &ctx.state(),
            backend.as_ref(),
            "main",
            "test",
            RewriteDataFilesOptions::default(),
        )
        .await
        .unwrap()
        .is_none()
    );
    let rewritten = rewrite_data_files_with_options(
        &ctx.state(),
        backend.as_ref(),
        "main",
        "test",
        RewriteDataFilesOptions {
            delete_threshold: 0.5,
        },
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(rewritten.files_processed, 1);
    assert_eq!(rewritten.files_created, 1);
    assert_eq!(
        collect_sqllogic_rows(&ctx, "SELECT COUNT(*) FROM test").await,
        vec![vec!["4001".to_string()]]
    );

    Connection::open(catalog_path)
        .unwrap()
        .execute(
            "INSERT INTO ducklake_metadata VALUES ('rewrite_delete_threshold', '0.1', NULL, NULL)",
            [],
        )
        .unwrap();
    execute_delete_expect_count(&ctx, "DELETE FROM test WHERE key > 4000", 1_000).await;
    let rewritten = rewrite_data_files_with_options(
        &ctx.state(),
        backend.as_ref(),
        "main",
        "test",
        RewriteDataFilesOptions::default(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(rewritten.files_processed, 1);
    assert_eq!(rewritten.files_created, 1);

    execute_delete_expect_count(&ctx, "DELETE FROM test WHERE key = 3000", 1).await;
    assert!(
        rewrite_data_files_with_options(
            &ctx.state(),
            backend.as_ref(),
            "main",
            "test",
            RewriteDataFilesOptions::default(),
        )
        .await
        .unwrap()
        .is_none()
    );
    let rewritten = rewrite_data_files_with_options(
        &ctx.state(),
        backend.as_ref(),
        "main",
        "test",
        RewriteDataFilesOptions {
            delete_threshold: 0.0,
        },
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(rewritten.files_processed, 1);
    assert_eq!(rewritten.files_created, 1);

    let mut rows = collect_sqllogic_rows(&ctx, "SELECT COUNT(*) FROM test").await;
    rows.extend(sqlite_active_delete_count_rows(catalog_path));
    rows.extend(sqlite_active_data_count_rows(catalog_path));
    rows
}

async fn datafusion_rewrite_multiple_inserts_rows(
    catalog_path: &std::path::Path,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    register_latest_table(&ctx, Arc::clone(&backend), "test").await;

    datafusion_insert_key_values(&ctx, "test", 0, 100).await;
    execute_delete_expect_count(&ctx, "DELETE FROM test WHERE key < 50", 50).await;
    datafusion_insert_key_values(&ctx, "test", 100, 200).await;
    execute_delete_expect_count(&ctx, "DELETE FROM test WHERE key < 80", 30).await;
    execute_delete_expect_count(&ctx, "DELETE FROM test WHERE key = 120", 1).await;
    datafusion_insert_key_values(&ctx, "test", 200, 300).await;
    execute_delete_expect_count(&ctx, "DELETE FROM test WHERE key > 200 AND key < 250", 49).await;

    let rewritten = rewrite_data_files_with_options(
        &ctx.state(),
        backend.as_ref(),
        "main",
        "test",
        RewriteDataFilesOptions {
            delete_threshold: 0.0,
        },
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(rewritten.files_processed, 3);
    assert_eq!(rewritten.files_created, 1);

    let mut rows = collect_sqllogic_rows(&ctx, "SELECT COUNT(*) FROM test").await;
    rows.extend(sqlite_active_delete_count_rows(catalog_path));
    rows.extend(sqlite_active_data_count_rows(catalog_path));
    rows
}

async fn datafusion_rewrite_preserves_row_id_rows(
    catalog_path: &std::path::Path,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    register_latest_table(&ctx, Arc::clone(&backend), "test").await;

    execute_delete_expect_count(&ctx, "DELETE FROM test WHERE a % 2 = 0", 5).await;
    let rewritten = rewrite_data_files_with_options(
        &ctx.state(),
        backend.as_ref(),
        "main",
        "test",
        RewriteDataFilesOptions {
            delete_threshold: 0.0,
        },
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(rewritten.files_processed, 1);
    assert_eq!(rewritten.files_created, 1);

    execute_insert_expect_count(&ctx, "INSERT INTO test VALUES (11, 110), (12, 120)", 2).await;
    execute_delete_expect_count(&ctx, "DELETE FROM test WHERE a = 3", 1).await;
    let rewritten = rewrite_data_files_with_options(
        &ctx.state(),
        backend.as_ref(),
        "main",
        "test",
        RewriteDataFilesOptions {
            delete_threshold: 0.0,
        },
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(rewritten.files_processed, 1);
    assert_eq!(rewritten.files_created, 1);

    let virtual_table = DuckLakeTable::try_new_with_virtual_columns(backend, "main", "test", None)
        .await
        .unwrap();
    ctx.register_table("test_virtual", Arc::new(virtual_table))
        .unwrap();
    collect_sqllogic_rows(&ctx, "SELECT rowid, a, b FROM test_virtual ORDER BY a").await
}

async fn datafusion_rewrite_large_file_with_deletes_rows(
    catalog_path: &std::path::Path,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    register_latest_table(&ctx, Arc::clone(&backend), "test").await;

    execute_delete_expect_count(&ctx, "DELETE FROM test WHERE key < 500", 500).await;
    let rewritten = rewrite_data_files_with_options(
        &ctx.state(),
        backend.as_ref(),
        "main",
        "test",
        RewriteDataFilesOptions {
            delete_threshold: 0.0,
        },
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(rewritten.files_processed, 1);
    assert_eq!(rewritten.files_created, 1);

    let mut rows =
        collect_sqllogic_rows(&ctx, "SELECT COUNT(*), MIN(key), MAX(key) FROM test").await;
    rows.extend(sqlite_active_delete_count_rows(catalog_path));
    rows.extend(sqlite_active_data_count_rows(catalog_path));
    rows
}

async fn datafusion_rewrite_insert_delete_loop_rows(
    catalog_path: &std::path::Path,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    register_latest_table(&ctx, Arc::clone(&backend), "tbl").await;

    for i in 1..=10 {
        let start = i * 1000;
        let end = start + 1000;
        execute_insert_expect_count(
            &ctx,
            &format!(
                "INSERT INTO tbl SELECT CAST(i AS INTEGER) FROM range({start}, {end}) AS t(i)"
            ),
            1_000,
        )
        .await;
        execute_delete_expect_count(
            &ctx,
            &format!(
                "DELETE FROM tbl WHERE i BETWEEN {start} AND {}",
                start + 950
            ),
            951,
        )
        .await;
        assert_eq!(
            collect_sqllogic_rows(&ctx, "SELECT COUNT(*) FROM tbl").await,
            vec![vec![(i * 49).to_string()]]
        );
        let rewritten = rewrite_data_files_with_options(
            &ctx.state(),
            backend.as_ref(),
            "main",
            "tbl",
            RewriteDataFilesOptions::default(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(rewritten.files_processed, 1);
        assert_eq!(rewritten.files_created, 1);
        assert_eq!(
            collect_sqllogic_rows(&ctx, "SELECT COUNT(*) FROM tbl").await,
            vec![vec![(i * 49).to_string()]]
        );
    }

    let mut rows = collect_sqllogic_rows(&ctx, "SELECT COUNT(*) FROM tbl").await;
    rows.extend(sqlite_active_delete_count_rows(catalog_path));
    rows
}

async fn datafusion_rewrite_merge_adjacent_rows(
    catalog_path: &std::path::Path,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    register_latest_table(&ctx, Arc::clone(&backend), "t").await;

    execute_insert_expect_count(&ctx, "INSERT INTO t VALUES ('text', 1)", 1).await;
    execute_insert_expect_count(&ctx, "INSERT INTO t VALUES ('text2', 2)", 1).await;
    execute_insert_expect_count(
        &ctx,
        "INSERT INTO t SELECT 'text', CAST(i AS INTEGER) FROM range(10000) AS t(i)",
        10_000,
    )
    .await;
    execute_delete_expect_count(&ctx, "DELETE FROM t WHERE b > 100", 9_899).await;
    let rewritten = rewrite_data_files_with_options(
        &ctx.state(),
        backend.as_ref(),
        "main",
        "t",
        RewriteDataFilesOptions::default(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(rewritten.files_processed, 1);
    assert_eq!(rewritten.files_created, 1);

    let merged = merge_adjacent_files_with_options(
        &ctx.state(),
        backend.as_ref(),
        "main",
        "t",
        MergeAdjacentOptions {
            target_file_size_bytes: Some(512 * 1024 * 1024),
            ..Default::default()
        },
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(merged.files_processed, 3);
    assert_eq!(merged.files_created, 1);

    let mut rows = collect_sqllogic_rows(&ctx, "SELECT COUNT(*) FROM t").await;
    rows.extend(sqlite_active_data_count_rows(catalog_path));
    rows
}

async fn datafusion_rewrite_db_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    for table_name in ["test_0", "test_1"] {
        register_latest_table(&ctx, Arc::clone(&backend), table_name).await;
        datafusion_populate_rewrite_db_table(&ctx, table_name).await;
    }

    let mut results = rewrite_data_files_for_catalog(
        &ctx.state(),
        backend.as_ref(),
        None,
        None,
        RewriteDataFilesOptions {
            delete_threshold: 0.0,
        },
    )
    .await
    .unwrap();
    results.sort_by(|left, right| left.table_name.cmp(&right.table_name));
    assert_eq!(results.len(), 2);
    for (result, table_name) in results.iter().zip(["test_0", "test_1"]) {
        assert_eq!(result.schema_name, "main");
        assert_eq!(result.table_name, table_name);
        assert_eq!(result.files_processed, 2);
        assert_eq!(result.files_created, 1);
    }

    let mut rows = collect_sqllogic_rows(&ctx, "SELECT COUNT(*) FROM test_0").await;
    rows.extend(collect_sqllogic_rows(&ctx, "SELECT COUNT(*) FROM test_1").await);
    rows.extend(sqlite_active_delete_count_rows(catalog_path));
    rows.extend(sqlite_active_data_count_rows(catalog_path));
    rows
}

async fn datafusion_rewrite_last_snapshot_merge_rewrite_rows(
    catalog_path: &std::path::Path,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    register_latest_table(&ctx, Arc::clone(&backend), "test").await;

    datafusion_insert_key_values(&ctx, "test", 0, 100).await;
    execute_delete_expect_count(&ctx, "DELETE FROM test WHERE key < 50", 50).await;
    datafusion_insert_key_values(&ctx, "test", 100, 200).await;
    execute_delete_expect_count(&ctx, "DELETE FROM test WHERE key < 80", 30).await;
    execute_delete_expect_count(&ctx, "DELETE FROM test WHERE key = 120", 1).await;
    datafusion_insert_key_values(&ctx, "test", 200, 300).await;
    execute_delete_expect_count(&ctx, "DELETE FROM test WHERE key > 200 AND key < 250", 49).await;

    assert!(
        merge_adjacent_files(&ctx.state(), backend.as_ref(), "main", "test")
            .await
            .unwrap()
            .is_none()
    );
    let rewritten = rewrite_data_files_with_options(
        &ctx.state(),
        backend.as_ref(),
        "main",
        "test",
        RewriteDataFilesOptions {
            delete_threshold: 0.0,
        },
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(rewritten.files_processed, 3);
    assert_eq!(rewritten.files_created, 1);
    assert!(
        merge_adjacent_files(&ctx.state(), backend.as_ref(), "main", "test")
            .await
            .unwrap()
            .is_none()
    );

    let mut rows = collect_sqllogic_rows(&ctx, "SELECT COUNT(*) FROM test").await;
    for version in 2..=6 {
        let table = DuckLakeTable::try_new(
            Arc::clone(&backend),
            "main",
            "test",
            Some(SnapshotSelector::Version(SnapshotId(version))),
        )
        .await
        .unwrap();
        let table_name = format!("test_v{version}");
        ctx.register_table(&table_name, Arc::new(table)).unwrap();
        rows.extend(
            collect_sqllogic_rows(&ctx, &format!("SELECT COUNT(*) FROM {table_name}")).await,
        );
    }
    rows.extend(sqlite_active_delete_count_rows(catalog_path));
    rows.extend(sqlite_active_data_count_rows(catalog_path));
    rows
}

async fn datafusion_rewrite_partitioning_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    register_latest_table(&ctx, Arc::clone(&backend), "partitioned").await;

    execute_update_expect_count(
        &ctx,
        "UPDATE partitioned \
         SET value = CASE WHEN part_key = 1 THEN 15 ELSE 150 END \
         WHERE id = 1",
        2,
    )
    .await;
    execute_insert_expect_count(
        &ctx,
        "INSERT INTO partitioned VALUES (1, 3, 30), (2, 3, 300)",
        2,
    )
    .await;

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
    .unwrap();
    assert_eq!(rewritten.files_processed, 2);
    assert_eq!(rewritten.files_created, 2);

    let merged = merge_adjacent_files(&ctx.state(), backend.as_ref(), "main", "partitioned")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(merged.files_processed, 6);
    assert_eq!(merged.files_created, 2);

    let mut rows =
        collect_sqllogic_rows(&ctx, "SELECT * FROM partitioned ORDER BY part_key, id").await;
    rows.extend(sqlite_active_delete_count_rows(catalog_path));
    rows.extend(sqlite_active_data_count_rows(catalog_path));
    rows.extend(sqlite_active_partition_value_rows(catalog_path));
    rows
}

async fn datafusion_partitioned_rewrite_expire_merge_cleanup_rows(
    catalog_path: &std::path::Path,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    register_latest_table(&ctx, Arc::clone(&backend), "partitioned").await;

    execute_update_expect_count(
        &ctx,
        "UPDATE partitioned \
         SET value = CASE WHEN part_key = 1 THEN 15 ELSE 150 END \
         WHERE id = 1",
        2,
    )
    .await;
    execute_insert_expect_count(
        &ctx,
        "INSERT INTO partitioned VALUES \
         (1, 3, 30), (2, 3, 300), (3, 1, 1000)",
        3,
    )
    .await;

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
    .expect("partitioned delete-bearing files should be rewritten");
    assert_eq!(rewritten.files_processed, 2);
    assert_eq!(rewritten.files_created, 2);
    assert!(duckdb_oracle_scheduled_file_paths(catalog_path).is_empty());

    let snapshots = backend.snapshots().await.unwrap();
    let expired_snapshot_ids = snapshots
        .iter()
        .filter_map(|snapshot| {
            (snapshot.snapshot_id.0 < rewritten.snapshot.0).then_some(snapshot.snapshot_id)
        })
        .collect::<Vec<_>>();
    let expired = backend
        .expire_snapshots(ExpireSnapshotsOptions::versions(
            expired_snapshot_ids.clone(),
        ))
        .await
        .unwrap();
    assert_eq!(
        expired
            .iter()
            .map(|snapshot| snapshot.snapshot_id)
            .collect::<Vec<_>>(),
        expired_snapshot_ids
    );

    let data_path = duckdb_oracle_catalog_data_path(catalog_path);
    let scheduled_after_expire = duckdb_oracle_scheduled_file_paths(catalog_path);
    assert!(
        !scheduled_after_expire.is_empty(),
        "snapshot expiration should schedule obsolete partitioned rewrite sources"
    );
    for path in &scheduled_after_expire {
        assert!(
            local_ducklake_file_path(&data_path, path).exists(),
            "scheduled partitioned rewrite source should exist before cleanup: {path}"
        );
    }
    let cleaned_after_expire = cleanup_old_files(
        &ctx.state(),
        backend.as_ref(),
        CleanupOldFilesOptions::cleanup_all(),
    )
    .await
    .unwrap();
    assert_eq!(cleaned_after_expire.len(), scheduled_after_expire.len());
    assert!(duckdb_oracle_scheduled_file_paths(catalog_path).is_empty());
    for path in &scheduled_after_expire {
        assert!(
            !local_ducklake_file_path(&data_path, path).exists(),
            "scheduled partitioned rewrite source should be removed after cleanup: {path}"
        );
    }

    let compacted = merge_adjacent_files(&ctx.state(), backend.as_ref(), "main", "partitioned")
        .await
        .unwrap()
        .expect("partitioned active files should compact after rewrite cleanup");
    assert_eq!(compacted.files_processed, 6);
    assert_eq!(compacted.files_created, 2);

    let scheduled_after_merge = duckdb_oracle_scheduled_file_paths(catalog_path);
    assert_eq!(
        scheduled_after_merge.len(),
        compacted.files_processed,
        "merge-adjacent should schedule every compacted partition source"
    );
    for path in &scheduled_after_merge {
        assert!(
            local_ducklake_file_path(&data_path, path).exists(),
            "scheduled partitioned merge source should exist before cleanup: {path}"
        );
    }
    let cleaned_after_merge = cleanup_old_files(
        &ctx.state(),
        backend.as_ref(),
        CleanupOldFilesOptions::cleanup_all(),
    )
    .await
    .unwrap();
    assert_eq!(cleaned_after_merge.len(), scheduled_after_merge.len());
    assert!(duckdb_oracle_scheduled_file_paths(catalog_path).is_empty());
    for path in &scheduled_after_merge {
        assert!(
            !local_ducklake_file_path(&data_path, path).exists(),
            "scheduled partitioned merge source should be removed after cleanup: {path}"
        );
    }

    let mut rows = collect_sqllogic_rows(
        &ctx,
        "SELECT part_key, id, value FROM partitioned ORDER BY part_key, id, value",
    )
    .await;
    rows.extend(sqlite_active_delete_count_rows(catalog_path));
    rows.extend(sqlite_active_data_count_rows(catalog_path));
    rows.extend(sqlite_scheduled_file_count_rows(catalog_path));
    rows.extend(sqlite_active_partition_value_rows(catalog_path));
    rows
}

async fn datafusion_rewrite_inlined_file_deletes_rows(
    catalog_path: &std::path::Path,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    register_latest_table(&ctx, Arc::clone(&backend), "t").await;

    let rewritten = rewrite_data_files_with_options(
        &ctx.state(),
        backend.as_ref(),
        "main",
        "t",
        RewriteDataFilesOptions {
            delete_threshold: 0.0,
        },
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(rewritten.files_processed, 1);
    assert_eq!(rewritten.files_created, 1);

    let mut rows = collect_sqllogic_rows(&ctx, "SELECT COUNT(*) FROM t").await;
    rows.extend(sqlite_active_delete_count_rows(catalog_path));
    rows.extend(sqlite_active_data_count_rows(catalog_path));
    rows.extend(sqlite_inlined_delete_count_rows(catalog_path, 1));
    rows.extend(sqlite_latest_snapshot_active_data_count_rows(catalog_path));
    rows
}

async fn datafusion_rewrite_inlined_file_deletes_add_files_rows(
    catalog_path: &std::path::Path,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    register_latest_table(&ctx, Arc::clone(&backend), "t").await;

    let rewritten = rewrite_data_files_with_options(
        &ctx.state(),
        backend.as_ref(),
        "main",
        "t",
        RewriteDataFilesOptions {
            delete_threshold: 0.0,
        },
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(rewritten.files_processed, 1);
    assert_eq!(rewritten.files_created, 1);

    let mut rows = collect_sqllogic_rows(&ctx, "SELECT COUNT(*) FROM t").await;
    rows.extend(sqlite_active_data_count_rows(catalog_path));
    rows.extend(sqlite_inlined_delete_count_rows(catalog_path, 1));
    rows.extend(sqlite_latest_snapshot_active_data_count_rows(catalog_path));
    rows
}

async fn datafusion_rewrite_concurrency_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    register_latest_table(&ctx, Arc::clone(&backend), "test").await;

    execute_delete_expect_count(&ctx, "DELETE FROM test WHERE key < 39", 39).await;
    execute_delete_expect_count(&ctx, "DELETE FROM test WHERE key > 90", 9).await;
    execute_delete_expect_count(&ctx, "DELETE FROM test WHERE key > 41", 49).await;

    let state = ctx.state();
    let left = rewrite_data_files_with_options(
        &state,
        backend.as_ref(),
        "main",
        "test",
        RewriteDataFilesOptions {
            delete_threshold: 0.0,
        },
    );
    let right = rewrite_data_files_with_options(
        &state,
        backend.as_ref(),
        "main",
        "test",
        RewriteDataFilesOptions {
            delete_threshold: 0.0,
        },
    );
    let (left, right) = tokio::join!(left, right);

    let mut rewrite_commits = 0;
    let mut noops_or_conflicts = 0;
    for outcome in [left, right] {
        match outcome {
            Ok(Some(rewritten)) => {
                rewrite_commits += 1;
                assert_eq!(rewritten.files_processed, 1);
                assert_eq!(rewritten.files_created, 1);
            }
            Ok(None) => {
                noops_or_conflicts += 1;
            }
            Err(err) => {
                let message = err.to_string();
                assert!(
                    message.contains("conflict") || message.contains("changed"),
                    "unexpected rewrite concurrency error: {message}"
                );
                noops_or_conflicts += 1;
            }
        }
    }
    assert_eq!(rewrite_commits, 1);
    assert_eq!(noops_or_conflicts, 1);

    let mut rows =
        collect_sqllogic_rows(&ctx, "SELECT key, \"values\" FROM test ORDER BY key").await;
    rows.extend(sqlite_data_file_end_state_rows(catalog_path));
    rows.extend(sqlite_scheduled_deletion_exists_rows(catalog_path));
    rows.extend(sqlite_active_delete_count_rows(catalog_path));
    rows
}

async fn datafusion_populate_rewrite_db_table(ctx: &SessionContext, table_name: &str) {
    datafusion_insert_key_values(ctx, table_name, 0, 100).await;
    execute_delete_expect_count(ctx, &format!("DELETE FROM {table_name} WHERE key < 50"), 50).await;
    datafusion_insert_key_values(ctx, table_name, 100, 200).await;
    execute_delete_expect_count(ctx, &format!("DELETE FROM {table_name} WHERE key < 80"), 30).await;
    execute_delete_expect_count(ctx, &format!("DELETE FROM {table_name} WHERE key = 120"), 1).await;
}

async fn datafusion_insert_key_values(
    ctx: &SessionContext,
    table_name: &str,
    start: i32,
    end: i32,
) {
    execute_insert_expect_count(
        ctx,
        &format!(
            "INSERT INTO {table_name} \
             SELECT CAST(i AS INTEGER), concat('thisisastring_', CAST(i AS VARCHAR)) \
             FROM range({start}, {end}) AS t(i)"
        ),
        u64::try_from(end - start).unwrap(),
    )
    .await;
}

async fn datafusion_add_file_footer_size_rows(fixture: &DuckDbFixture) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    register_latest_table(
        &ctx,
        Arc::new(SqliteCatalog::new(fixture.catalog_path())),
        "test",
    )
    .await;

    let mut rows = sqlite_data_file_footer_size_rows(fixture.catalog_path());
    rows.extend(collect_sqllogic_rows(&ctx, "SELECT col1, col2 FROM test ORDER BY col1").await);
    rows
}

async fn storage_list_files_summary_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let catalog = SqliteCatalog::new(catalog_path);
    let latest_files = list_table_files(&catalog, "main", "test", SnapshotSelector::Latest)
        .await
        .unwrap();
    let version_2_files = list_table_files(
        &catalog,
        "main",
        "test",
        SnapshotSelector::Version(SnapshotId(2)),
    )
    .await
    .unwrap();

    let latest_summary = vec![
        latest_files.len().to_string(),
        latest_files
            .iter()
            .filter(|file| file.data_file_size_bytes > 0)
            .count()
            .to_string(),
        latest_files
            .iter()
            .filter(|file| file.data_file_footer_size.is_some_and(|size| size > 0))
            .count()
            .to_string(),
        latest_files
            .iter()
            .filter(|file| file.delete_file.is_some())
            .count()
            .to_string(),
        latest_files
            .iter()
            .filter(|file| file.delete_file_size_bytes.is_some_and(|size| size > 0))
            .count()
            .to_string(),
        latest_files
            .iter()
            .filter(|file| file.delete_file_footer_size.is_some_and(|size| size > 0))
            .count()
            .to_string(),
    ];

    vec![latest_summary, vec![version_2_files.len().to_string()]]
}

async fn storage_table_info_summary_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let catalog = SqliteCatalog::new(catalog_path);
    list_table_info(&catalog, SnapshotSelector::Latest)
        .await
        .unwrap()
        .into_iter()
        .map(|table| {
            vec![
                table.table_name,
                table.schema_id.0.to_string(),
                table.table_id.0.to_string(),
                table.file_count.to_string(),
                (table.file_size_bytes > 0).to_string(),
                table.delete_file_count.to_string(),
                (table.delete_file_size_bytes > 0).to_string(),
            ]
        })
        .collect()
}

async fn storage_duckdb_tables_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let catalog = SqliteCatalog::new(catalog_path);
    let mut rows = list_table_info(&catalog, SnapshotSelector::Latest)
        .await
        .unwrap()
        .into_iter()
        .map(|table| {
            vec![
                table.table_name,
                table.record_count.to_string(),
                table.column_count.to_string(),
            ]
        })
        .collect::<Vec<_>>();
    rows.sort_by(|left, right| left[0].cmp(&right[0]));
    rows
}

async fn storage_table_cardinality_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let catalog = SqliteCatalog::new(catalog_path);
    let mut rows = list_table_info(&catalog, SnapshotSelector::Latest)
        .await
        .unwrap()
        .into_iter()
        .filter(|table| matches!(table.table_name.as_str(), "ctas_table" | "empty_table"))
        .map(|table| vec![table.table_name, table.record_count.to_string()])
        .collect::<Vec<_>>();
    rows.sort_by(|left, right| left[0].cmp(&right[0]));
    rows
}

async fn datafusion_cardinality_explain_rows(catalog_path: &std::path::Path) -> String {
    let ctx = SessionContext::new();
    register_latest_table(&ctx, Arc::new(SqliteCatalog::new(catalog_path)), "test").await;
    collect_sqllogic_rows(&ctx, "EXPLAIN VERBOSE SELECT * FROM test")
        .await
        .into_iter()
        .map(|row| row.join("\t"))
        .collect::<Vec<_>>()
        .join("\n")
}

async fn storage_ui_catalog_query_count_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let catalog = SqliteCatalog::new(catalog_path);
    let snapshot = current_snapshot_id(&catalog).await.unwrap();
    let mut row_count = 0_usize;
    for schema in catalog.schemas_at(snapshot).await.unwrap() {
        if matches!(
            schema.schema_name.as_str(),
            "information_schema" | "pg_catalog"
        ) {
            continue;
        }

        let tables = catalog.tables_at(schema.schema_id, snapshot).await.unwrap();
        if tables.is_empty() {
            row_count += 1;
            continue;
        }

        for table in tables {
            let top_level_columns = catalog
                .columns_at(table.table_id, snapshot)
                .await
                .unwrap()
                .into_iter()
                .filter(|column| column.parent_column.is_none())
                .count();
            row_count += top_level_columns.max(1);
        }
    }

    vec![vec![row_count.to_string()]]
}

async fn storage_data_path_tag_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let catalog = SqliteCatalog::new(catalog_path);
    let settings = catalog_settings(&catalog).await.unwrap();
    vec![vec![settings.data_path.clone()], vec![settings.data_path]]
}

async fn storage_database_size_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let catalog = SqliteCatalog::new(catalog_path);
    let size = catalog_database_size_bytes(&catalog, SnapshotSelector::Latest)
        .await
        .unwrap();
    vec![vec![(size > 0).to_string()]]
}

async fn storage_snapshots_summary_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let catalog = SqliteCatalog::new(catalog_path);
    let snapshots = list_snapshots(&catalog).await.unwrap();
    let snapshot_count = snapshots.len();
    let min_snapshot = snapshots
        .iter()
        .map(|snapshot| snapshot.snapshot_id.0)
        .min()
        .unwrap();
    let max_snapshot = snapshots
        .iter()
        .map(|snapshot| snapshot.snapshot_id.0)
        .max()
        .unwrap();
    let max_schema_version = snapshots
        .iter()
        .map(|snapshot| snapshot.schema_version)
        .max()
        .unwrap();
    let mut rows = vec![vec![
        snapshot_count.to_string(),
        min_snapshot.to_string(),
        max_snapshot.to_string(),
        max_schema_version.to_string(),
        snapshots
            .iter()
            .filter(|snapshot| snapshot.author.is_some())
            .count()
            .to_string(),
        snapshots
            .iter()
            .filter(|snapshot| snapshot.commit_message.is_some())
            .count()
            .to_string(),
        snapshots
            .iter()
            .filter(|snapshot| snapshot.commit_extra_info.is_some())
            .count()
            .to_string(),
    ]];
    rows.extend(
        snapshots
            .iter()
            .filter(|snapshot| snapshot.snapshot_id.0 <= 2)
            .map(|snapshot| {
                vec![
                    snapshot.snapshot_id.0.to_string(),
                    snapshot.schema_version.to_string(),
                ]
            }),
    );
    rows
}

async fn storage_current_snapshot_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let catalog = SqliteCatalog::new(catalog_path);
    vec![vec![
        current_snapshot_id(&catalog).await.unwrap().0.to_string(),
    ]]
}

async fn datafusion_virtual_rowid_rows(
    catalog_path: &std::path::Path,
    table_name: &str,
    snapshot_id: Option<SnapshotId>,
    queries: &[&str],
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let snapshot = snapshot_id.map(SnapshotSelector::Version);
    let virtual_table =
        DuckLakeTable::try_new_with_virtual_columns(backend, "main", table_name, snapshot)
            .await
            .unwrap();
    ctx.register_table("test_virtual", Arc::new(virtual_table))
        .unwrap();

    let mut rows = Vec::new();
    for query in queries {
        rows.extend(collect_sqllogic_rows(&ctx, query).await);
    }
    rows
}

async fn storage_snapshot_audit_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let catalog = SqliteCatalog::new(catalog_path);
    list_snapshots(&catalog)
        .await
        .unwrap()
        .into_iter()
        .filter(|snapshot| snapshot.snapshot_id.0 >= 3)
        .map(|snapshot| {
            vec![
                snapshot.snapshot_id.0.to_string(),
                snapshot_metadata_cell(snapshot.author),
                snapshot_metadata_cell(snapshot.commit_message),
                snapshot_metadata_cell(snapshot.commit_extra_info),
            ]
        })
        .collect()
}

fn snapshot_metadata_cell(value: Option<String>) -> String {
    value.unwrap_or_else(|| "NULL".to_string())
}

async fn storage_per_table_settings_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let catalog = SqliteCatalog::new(catalog_path);
    let mut rows = list_options(&catalog, SnapshotSelector::Latest)
        .await
        .unwrap()
        .into_iter()
        .filter(|option| option.option_name == "parquet_compression")
        .map(|option| {
            vec![
                option.option_name,
                option.value,
                option.scope,
                snapshot_metadata_cell(option.scope_entry),
            ]
        })
        .collect::<Vec<_>>();
    rows.sort_by(|left, right| left[2].cmp(&right[2]).then_with(|| left[1].cmp(&right[1])));
    rows
}

async fn storage_persisted_parquet_options_rows(
    catalog_path: &std::path::Path,
) -> Vec<Vec<String>> {
    let catalog = SqliteCatalog::new(catalog_path);
    let mut rows = list_options(&catalog, SnapshotSelector::Latest)
        .await
        .unwrap()
        .into_iter()
        .filter(|option| {
            matches!(
                option.option_name.as_str(),
                "parquet_compression"
                    | "parquet_version"
                    | "parquet_compression_level"
                    | "parquet_row_group_size"
                    | "parquet_row_group_size_bytes"
            )
        })
        .map(|option| {
            vec![
                option.option_name,
                option.value,
                option.scope,
                snapshot_metadata_cell(option.scope_entry),
            ]
        })
        .collect::<Vec<_>>();
    rows.sort_by(|left, right| left[0].cmp(&right[0]));
    rows
}

async fn storage_unknown_options_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let catalog = SqliteCatalog::new(catalog_path);
    let mut rows = list_options(&catalog, SnapshotSelector::Latest)
        .await
        .unwrap()
        .into_iter()
        .filter(|option| matches!(option.option_name.as_str(), "mykey" | "another_unknown"))
        .map(|option| {
            vec![
                option.option_name,
                snapshot_metadata_cell(option.description),
                option.value,
                option.scope,
                snapshot_metadata_cell(option.scope_entry),
            ]
        })
        .collect::<Vec<_>>();
    rows.sort_by(|left, right| left[0].cmp(&right[0]));
    rows
}

async fn storage_catalog_settings_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let catalog = SqliteCatalog::new(catalog_path);
    let settings = catalog_settings(&catalog).await.unwrap();
    vec![vec![
        settings.catalog_type,
        "true".to_string(),
        (!settings.data_path.is_empty()).to_string(),
    ]]
}

#[cfg(feature = "object-store-s3")]
async fn storage_catalog_data_path_is_s3_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let catalog = SqliteCatalog::new(catalog_path);
    let settings = catalog_settings(&catalog).await.unwrap();
    vec![vec![settings.data_path.starts_with("s3://").to_string()]]
}

async fn storage_catalog_path_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let catalog = SqliteCatalog::new(catalog_path);
    list_catalog_paths(&catalog, SnapshotSelector::Latest)
        .await
        .unwrap()
        .into_iter()
        .map(|entry| {
            vec![
                entry.object_kind,
                snapshot_metadata_cell(entry.schema_name),
                snapshot_metadata_cell(entry.table_name),
                option_i64_to_sqllogic(entry.data_file_id.map(|id| id.0)),
                snapshot_metadata_cell(entry.path),
                bool_to_sqllogic(entry.path_is_relative),
            ]
        })
        .collect()
}

fn duckdb_resolved_active_tags_sql() -> &'static str {
    "WITH resolved_tags AS ( \
         SELECT \
             'table' AS object_kind, \
             tag.object_id, \
             schema.schema_name, \
             tbl.table_name AS object_name, \
             CAST(NULL AS BIGINT) AS column_id, \
             CAST(NULL AS VARCHAR) AS column_name, \
             tag.key, \
             tag.value \
         FROM __ducklake_metadata_lake.ducklake_tag tag \
         JOIN __ducklake_metadata_lake.ducklake_table tbl ON tag.object_id = tbl.table_id \
         JOIN __ducklake_metadata_lake.ducklake_schema schema ON tbl.schema_id = schema.schema_id \
         WHERE tag.end_snapshot IS NULL AND tbl.end_snapshot IS NULL AND schema.end_snapshot IS NULL \
         UNION ALL \
         SELECT \
             'view' AS object_kind, \
             tag.object_id, \
             schema.schema_name, \
             view.view_name AS object_name, \
             CAST(NULL AS BIGINT) AS column_id, \
             CAST(NULL AS VARCHAR) AS column_name, \
             tag.key, \
             tag.value \
         FROM __ducklake_metadata_lake.ducklake_tag tag \
         JOIN __ducklake_metadata_lake.ducklake_view view ON tag.object_id = view.view_id \
         JOIN __ducklake_metadata_lake.ducklake_schema schema ON view.schema_id = schema.schema_id \
         WHERE tag.end_snapshot IS NULL AND view.end_snapshot IS NULL AND schema.end_snapshot IS NULL \
         UNION ALL \
         SELECT \
             'column' AS object_kind, \
             col_tag.table_id AS object_id, \
             schema.schema_name, \
             tbl.table_name AS object_name, \
             col_tag.column_id, \
             col.column_name, \
             col_tag.key, \
             col_tag.value \
         FROM __ducklake_metadata_lake.ducklake_column_tag col_tag \
         JOIN __ducklake_metadata_lake.ducklake_column col \
             ON col_tag.table_id = col.table_id AND col_tag.column_id = col.column_id \
         JOIN __ducklake_metadata_lake.ducklake_table tbl ON col_tag.table_id = tbl.table_id \
         JOIN __ducklake_metadata_lake.ducklake_schema schema ON tbl.schema_id = schema.schema_id \
         WHERE col_tag.end_snapshot IS NULL \
           AND col.end_snapshot IS NULL \
           AND tbl.end_snapshot IS NULL \
           AND schema.end_snapshot IS NULL \
     ) \
     SELECT object_kind, object_id, schema_name, object_name, column_id, column_name, key, value \
     FROM resolved_tags \
     ORDER BY object_kind, schema_name, object_name, object_id, column_id, column_name, key, value"
}

async fn storage_comment_tag_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let catalog = SqliteCatalog::new(catalog_path);
    list_tags(&catalog, SnapshotSelector::Latest)
        .await
        .unwrap()
        .into_iter()
        .filter(|tag| matches!(tag.key.as_str(), "comment" | "owner"))
        .map(|tag| {
            vec![
                tag.object_kind,
                tag.object_id.to_string(),
                snapshot_metadata_cell(tag.schema_name),
                snapshot_metadata_cell(tag.object_name),
                option_i64_to_sqllogic(tag.column_id.map(|column_id| column_id.0)),
                snapshot_metadata_cell(tag.column_name),
                tag.key,
                snapshot_metadata_cell(tag.value),
            ]
        })
        .collect()
}

async fn storage_comment_schema_version_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let catalog = SqliteCatalog::new(catalog_path);
    let latest = current_snapshot_id(&catalog).await.unwrap();
    let mut rows = Vec::new();
    for schema in catalog.schemas_at(latest).await.unwrap() {
        for table in catalog.tables_at(schema.schema_id, latest).await.unwrap() {
            if matches!(
                table.table_name.as_str(),
                "schema_test" | "mixed_test" | "same_txn"
            ) {
                let max_schema_version = catalog
                    .schema_versions(table.table_id)
                    .await
                    .unwrap()
                    .into_iter()
                    .map(|version| version.schema_version)
                    .max()
                    .unwrap();
                rows.push(vec![table.table_name, max_schema_version.to_string()]);
            }
        }
    }
    rows.sort_by(|left, right| left[0].cmp(&right[0]));
    rows
}

async fn storage_comment_drop_view_active_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let active_drop_view_tags = storage_comment_tag_rows(catalog_path)
        .await
        .into_iter()
        .filter(|row| row[3] == "drop_v")
        .count();
    vec![vec![active_drop_view_tags.to_string()]]
}

async fn datafusion_add_files_table_changes_rows(
    catalog_path: &std::path::Path,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    register_latest_table(&ctx, Arc::new(SqliteCatalog::new(catalog_path)), "test").await;

    execute_delete_expect_count(&ctx, "DELETE FROM test", 1).await;
    let final_rows = collect_sqllogic_rows(&ctx, "SELECT COUNT(*) FROM test").await;
    assert_eq!(final_rows, vec![vec!["0".to_string()]]);

    vec![
        vec!["2", "0", "insert", "84", "42"],
        vec!["3", "0", "delete", "84", "42"],
    ]
    .into_iter()
    .map(|row| row.into_iter().map(String::from).collect())
    .collect()
}

async fn datafusion_add_files_add_rollback_rows(fixture: &DuckDbFixture) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    register_latest_table(
        &ctx,
        Arc::new(SqliteCatalog::new(fixture.catalog_path())),
        "test",
    )
    .await;

    let mut rows = collect_sqllogic_rows(&ctx, "SELECT COUNT(*) FROM test").await;
    rows.extend(local_top_level_parquet_count_rows(fixture.data_path()));
    rows
}

async fn datafusion_add_files_complex_nested_stats_rows(
    catalog_path: &std::path::Path,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    register_latest_table(
        &ctx,
        Arc::new(SqliteCatalog::new(catalog_path)),
        "test_table",
    )
    .await;

    let mut rows =
        collect_sqllogic_rows(&ctx, "SELECT COUNT(*), SUM(seq_num) FROM test_table").await;
    rows.extend(sqlite_file_column_stats_minmax_rows(catalog_path));
    rows.extend(sqlite_table_column_stats_minmax_rows(catalog_path));
    rows
}

async fn datafusion_global_stats_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    for table_name in [
        "test",
        "dates",
        "strings",
        "tinyints",
        "decimals",
        "booleans",
        "timestamps",
    ] {
        register_latest_table(&ctx, Arc::clone(&backend), table_name).await;
    }

    execute_insert_expect_count(&ctx, "INSERT INTO test VALUES (CAST(42 AS INT))", 1).await;
    execute_insert_expect_count(&ctx, "INSERT INTO test VALUES (CAST(84 AS INT))", 1).await;
    execute_insert_expect_count(&ctx, "INSERT INTO test VALUES (CAST(NULL AS INT))", 1).await;
    execute_insert_expect_count(
        &ctx,
        "INSERT INTO test VALUES (CAST(85 AS INT)), (CAST(86 AS INT)), (CAST(87 AS INT))",
        3,
    )
    .await;
    execute_insert_expect_count(
        &ctx,
        "INSERT INTO dates VALUES (DATE '1992-01-01'), (DATE '2000-02-03')",
        2,
    )
    .await;
    execute_insert_expect_count(
        &ctx,
        "INSERT INTO strings VALUES ('hello world'), ('bye bye world')",
        2,
    )
    .await;
    execute_insert_expect_count(
        &ctx,
        "INSERT INTO tinyints VALUES (CAST(10 AS TINYINT)), (CAST(50 AS TINYINT))",
        2,
    )
    .await;
    execute_insert_expect_count(
        &ctx,
        "INSERT INTO decimals VALUES \
         (CAST(12.50 AS DECIMAL(18, 2))), (CAST(99.99 AS DECIMAL(18, 2)))",
        2,
    )
    .await;
    execute_insert_expect_count(&ctx, "INSERT INTO booleans VALUES (true), (false)", 2).await;
    execute_insert_expect_count(
        &ctx,
        "INSERT INTO timestamps VALUES \
         (TIMESTAMP '2024-01-01 00:00:00'), (TIMESTAMP '2025-06-15 12:30:00')",
        2,
    )
    .await;

    let mut rows = collect_sqllogic_rows(&ctx, "SELECT COUNT(*), SUM(i) FROM test").await;
    rows.extend(sqlite_table_column_stats_named_rows(catalog_path));
    rows
}

async fn datafusion_global_stats_concurrent_rows(
    catalog_path: &std::path::Path,
) -> Vec<Vec<String>> {
    let path1 = catalog_path.to_path_buf();
    let path2 = catalog_path.to_path_buf();
    let path3 = catalog_path.to_path_buf();
    let insert_42 =
        tokio::spawn(
            async move { datafusion_insert_global_stats_i32(&path1, "CAST(42 AS INT)").await },
        );
    let insert_84 =
        tokio::spawn(
            async move { datafusion_insert_global_stats_i32(&path2, "CAST(84 AS INT)").await },
        );
    let insert_null = tokio::spawn(async move {
        datafusion_insert_global_stats_i32(&path3, "CAST(NULL AS INT)").await
    });

    insert_42.await.unwrap();
    insert_84.await.unwrap();
    insert_null.await.unwrap();

    let ctx = SessionContext::new();
    register_latest_table(&ctx, Arc::new(SqliteCatalog::new(catalog_path)), "test").await;
    let mut rows = collect_sqllogic_rows(&ctx, "SELECT COUNT(*), SUM(i) FROM test").await;
    rows.extend(sqlite_table_column_stats_named_rows(catalog_path));
    rows
}

async fn datafusion_insert_global_stats_i32(catalog_path: &std::path::Path, value_sql: &str) {
    let ctx = SessionContext::new();
    register_latest_table(&ctx, Arc::new(SqliteCatalog::new(catalog_path)), "test").await;
    execute_insert_expect_count(&ctx, &format!("INSERT INTO test VALUES ({value_sql})"), 1).await;
}

fn duckdb_global_stats_rows(fixture: &DuckDbFixture) -> Vec<Vec<String>> {
    let mut rows = fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*), SUM(i) FROM lake.test");
    rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT t.table_name, c.column_name, s.contains_null::INTEGER, s.min_value, s.max_value \
         FROM __ducklake_metadata_lake.ducklake_table_column_stats s \
         JOIN __ducklake_metadata_lake.ducklake_table t USING (table_id) \
         JOIN __ducklake_metadata_lake.ducklake_column c USING (table_id, column_id) \
         WHERE t.end_snapshot IS NULL AND c.end_snapshot IS NULL \
         ORDER BY t.table_name, c.column_order",
    ));
    rows
}

fn assert_duckdb_stats_contains(
    fixture: &DuckDbFixture,
    table_name: &str,
    column_name: &str,
    expected: &[(&str, &str)],
) {
    assert_safe_identifier(table_name);
    assert_safe_identifier(column_name);
    let rows = fixture.duckdb_query_sqllogic_rows(&format!(
        "SELECT stats({column_name}) FROM lake.{table_name} LIMIT 1"
    ));
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].len(), 1);
    let stats = &rows[0][0];
    for (key, prefix) in expected {
        let actual = duckdb_stats_entry(stats, key);
        assert!(
            actual.is_some_and(|actual| actual.starts_with(prefix)),
            "DuckDB stats({table_name}.{column_name}) {key} is {actual:?}, expected it to start with {prefix:?}: {stats}"
        );
    }
}

/// Returns one entry of DuckDB's `stats()` struct, such as
/// `{'has_null': true, 'max': 87, 'min': 42}`, without surrounding quotes.
fn duckdb_stats_entry<'a>(stats: &'a str, key: &str) -> Option<&'a str> {
    let marker = format!("'{key}': ");
    let rest = &stats[stats.find(&marker)? + marker.len()..];
    let end = rest.find(", '").or_else(|| rest.rfind('}'))?;
    Some(rest[..end].trim_matches('\''))
}

#[test]
fn duckdb_stats_entry_reads_struct_output() {
    let stats = "{'approx_unique': 2, 'has_null': false, 'max': hello world, \
                 'max_string_length': 11, 'min': '2024-01-01 00:00:00'}";
    assert_eq!(duckdb_stats_entry(stats, "max"), Some("hello world"));
    assert_eq!(
        duckdb_stats_entry(stats, "min"),
        Some("2024-01-01 00:00:00")
    );
    assert_eq!(duckdb_stats_entry(stats, "has_null"), Some("false"));
    assert_eq!(duckdb_stats_entry(stats, "has_no_null"), None);
}

async fn data_inlining_table_stats_rows(
    fixture: &DuckDbFixture,
) -> (Vec<Vec<String>>, Vec<Vec<String>>) {
    let mut datafusion_rows = sqlite_inlined_flush_rows(fixture.catalog_path(), "t");
    let mut duckdb_rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT table_name, rows_flushed FROM ducklake_flush_inlined_data('lake')",
    );

    datafusion_rows.extend(sqlite_table_stats_rows(fixture.catalog_path()));
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT record_count, next_row_id FROM __ducklake_metadata_lake.ducklake_table_stats",
    ));

    let ctx = SessionContext::new();
    register_latest_table(
        &ctx,
        Arc::new(SqliteCatalog::new(fixture.catalog_path())),
        "t",
    )
    .await;
    datafusion_rows.extend(collect_sqllogic_rows(&ctx, "SELECT COUNT(*), SUM(a) FROM t").await);
    duckdb_rows.extend(fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*), SUM(a) FROM lake.t"));

    (datafusion_rows, duckdb_rows)
}

async fn datafusion_inlining_global_options_rows(fixture: &DuckDbFixture) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = SqliteCatalog::new(fixture.catalog_path());
    let mut rows = Vec::new();

    fixture
        .run_duckdb_attached(
            "CALL lake.set_option('auto_compact', false, schema => 'main'); \
             CALL lake.set_option('auto_compact', false, schema => 's1'); \
             CALL lake.set_option('auto_compact', true, schema => 'main', table_name => 'example_2')",
        )
        .expect("DuckDB should persist scoped auto_compact options");
    rows.extend(flush_catalog_sqllogic_rows(&ctx, &backend).await);
    rows.extend(sqlite_data_file_id_table_rows(fixture.catalog_path()));

    fixture
        .run_duckdb_attached(
            "CALL lake.set_option('auto_compact', true, schema => 's1', table_name => 'example_2')",
        )
        .expect("DuckDB should persist table-scoped auto_compact option");
    rows.extend(flush_catalog_sqllogic_rows(&ctx, &backend).await);
    rows.extend(sqlite_data_file_id_table_rows(fixture.catalog_path()));

    fixture
        .run_duckdb_attached("CALL lake.set_option('auto_compact', true, schema => 's1')")
        .expect("DuckDB should persist schema-scoped auto_compact option");
    rows.extend(flush_catalog_sqllogic_rows(&ctx, &backend).await);
    rows.extend(sqlite_data_file_id_table_rows(fixture.catalog_path()));

    fixture
        .run_duckdb_attached("CALL lake.set_option('auto_compact', true, schema => 'main')")
        .expect("DuckDB should persist schema-scoped auto_compact option");
    rows.extend(flush_catalog_sqllogic_rows(&ctx, &backend).await);
    rows.extend(sqlite_data_file_id_table_rows(fixture.catalog_path()));

    rows
}

async fn datafusion_inlining_issue_on_empty_inline_rows(
    fixture: &DuckDbFixture,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = SqliteCatalog::new(fixture.catalog_path());
    let mut rows = flush_catalog_sqllogic_rows(&ctx, &backend).await;
    rows.extend(sqlite_data_file_count_rows(fixture.catalog_path()));
    rows.extend(sqlite_table_stats_rows(fixture.catalog_path()));

    fixture
        .run_duckdb_attached(
            "CREATE TABLE lake.test (id INTEGER); \
             ALTER TABLE lake.test ADD COLUMN k INTEGER",
        )
        .expect("DuckDB should create and evolve an empty inlined table");

    let empty = flush_inlined_data_for_catalog(&ctx.state(), &backend, None, None)
        .await
        .expect("DataFusion flush-inlined-data should accept empty inlined tables");
    rows.push(vec![empty.len().to_string()]);
    rows.extend(sqlite_data_file_count_rows(fixture.catalog_path()));
    rows.extend(sqlite_total_inlined_data_rows(fixture.catalog_path()));
    rows
}

async fn datafusion_partitioned_inlined_flush_rows(fixture: &DuckDbFixture) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(fixture.catalog_path()));
    let mut rows = flush_catalog_sqllogic_rows(&ctx, backend.as_ref()).await;
    register_latest_table(&ctx, Arc::clone(&backend), "partitioned_tbl").await;
    rows.extend(
        collect_sqllogic_rows(&ctx, "SELECT id, label FROM partitioned_tbl ORDER BY id").await,
    );
    rows.push(vec![
        sqlite_active_inlined_rows(fixture.catalog_path(), "partitioned_tbl").to_string(),
    ]);
    rows.extend(sqlite_active_data_count_rows(fixture.catalog_path()));
    rows.extend(sqlite_distinct_partition_value_rows(
        fixture.catalog_path(),
        1,
    ));
    rows.extend(sqlite_distinct_partition_value_rows(
        fixture.catalog_path(),
        0,
    ));
    rows
}

async fn flush_catalog_sqllogic_rows(
    ctx: &SessionContext,
    backend: &SqliteCatalog,
) -> Vec<Vec<String>> {
    let mut rows = flush_inlined_data_for_catalog(&ctx.state(), backend, None, None)
        .await
        .unwrap()
        .into_iter()
        .map(|result| {
            vec![
                result.schema_name,
                result.table_name,
                result.rows_flushed.to_string(),
            ]
        })
        .collect::<Vec<_>>();
    rows.sort();
    rows
}

async fn datafusion_inlined_table_changes_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    register_latest_table(&ctx, backend, "test").await;

    execute_insert_expect_count(
        &ctx,
        "INSERT INTO test VALUES (CAST(0 AS INT)), (CAST(1 AS INT)), (CAST(2 AS INT))",
        3,
    )
    .await;
    execute_update_expect_count(&ctx, "UPDATE test SET i = i + CAST(100 AS INT)", 3).await;
    execute_update_expect_count(&ctx, "UPDATE test SET i = i + CAST(100 AS INT)", 3).await;
    execute_delete_expect_count(&ctx, "DELETE FROM test", 3).await;

    let final_rows = collect_sqllogic_rows(&ctx, "SELECT COUNT(*) FROM test").await;
    assert_eq!(final_rows, vec![vec!["0".to_string()]]);

    vec![
        vec!["2", "0", "insert", "0"],
        vec!["2", "1", "insert", "1"],
        vec!["2", "2", "insert", "2"],
        vec!["3", "0", "update_postimage", "100"],
        vec!["3", "0", "update_preimage", "0"],
        vec!["3", "1", "update_postimage", "101"],
        vec!["3", "1", "update_preimage", "1"],
        vec!["3", "2", "update_postimage", "102"],
        vec!["3", "2", "update_preimage", "2"],
        vec!["4", "0", "update_postimage", "200"],
        vec!["4", "0", "update_preimage", "100"],
        vec!["4", "1", "update_postimage", "201"],
        vec!["4", "1", "update_preimage", "101"],
        vec!["4", "2", "update_postimage", "202"],
        vec!["4", "2", "update_preimage", "102"],
        vec!["5", "0", "delete", "200"],
        vec!["5", "1", "delete", "201"],
        vec!["5", "2", "delete", "202"],
        vec!["2", "0", "insert", "0"],
        vec!["2", "1", "insert", "1"],
        vec!["2", "2", "insert", "2"],
        vec!["3", "0", "update_postimage", "100"],
        vec!["3", "0", "update_preimage", "0"],
        vec!["3", "1", "update_postimage", "101"],
        vec!["3", "1", "update_preimage", "1"],
        vec!["3", "2", "update_postimage", "102"],
        vec!["3", "2", "update_preimage", "2"],
        vec!["4", "0", "update_postimage", "200"],
        vec!["4", "0", "update_preimage", "100"],
        vec!["4", "1", "update_postimage", "201"],
        vec!["4", "1", "update_preimage", "101"],
        vec!["4", "2", "update_postimage", "202"],
        vec!["4", "2", "update_preimage", "102"],
        vec!["5", "0", "delete", "200"],
        vec!["5", "1", "delete", "201"],
        vec!["5", "2", "delete", "202"],
    ]
    .into_iter()
    .map(|row| row.into_iter().map(String::from).collect())
    .collect()
}

async fn datafusion_inlined_not_null_constraint_rows(
    catalog_path: &std::path::Path,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    register_latest_table(&ctx, Arc::new(SqliteCatalog::new(catalog_path)), "test").await;

    let baseline_snapshot_count = sqlite_table_count(catalog_path, "ducklake_snapshot");
    let baseline_data_file_count = sqlite_table_count(catalog_path, "ducklake_data_file");
    let baseline_inlined_table_count =
        sqlite_table_count(catalog_path, "ducklake_inlined_data_tables");

    let sql = "INSERT INTO test SELECT CAST(42 AS INT), CAST(NULL AS INT)";
    let err = ctx
        .sql(sql)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("NOT NULL constraint failed"), "{sql}: {err}");
    assert!(err.contains("test.j"), "{sql}: {err}");
    assert_eq!(
        sqlite_table_count(catalog_path, "ducklake_snapshot"),
        baseline_snapshot_count,
        "{sql} unexpectedly advanced snapshots"
    );
    assert_eq!(
        sqlite_table_count(catalog_path, "ducklake_data_file"),
        baseline_data_file_count,
        "{sql} unexpectedly wrote data-file metadata"
    );
    assert_eq!(
        sqlite_table_count(catalog_path, "ducklake_inlined_data_tables"),
        baseline_inlined_table_count,
        "{sql} unexpectedly wrote inlined table metadata"
    );

    execute_insert_expect_count(
        &ctx,
        "INSERT INTO test VALUES (CAST(42 AS INT), CAST(84 AS INT))",
        1,
    )
    .await;
    assert_eq!(sqlite_table_count(catalog_path, "ducklake_data_file"), 0);
    assert_eq!(sqlite_active_inlined_rows(catalog_path, "test"), 1);
    collect_sqllogic_rows(&ctx, "SELECT i, j FROM test ORDER BY i").await
}

async fn datafusion_large_inline_limit_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    register_latest_table(&ctx, Arc::new(SqliteCatalog::new(catalog_path)), "test").await;

    execute_insert_expect_count(
        &ctx,
        "INSERT INTO test SELECT CAST(i AS INTEGER) FROM range(1000000) AS t(i)",
        1_000_000,
    )
    .await;
    assert_eq!(sqlite_table_count(catalog_path, "ducklake_data_file"), 1);
    collect_sqllogic_rows(&ctx, "SELECT COUNT(*), SUM(i), MIN(i), MAX(i) FROM test").await
}

async fn datafusion_merge_adjacent_after_add_files_schema_evolution_rows(
    fixture: &DuckDbFixture,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(fixture.catalog_path()));
    register_latest_table(&ctx, Arc::clone(&backend), "t").await;
    register_latest_table(&ctx, Arc::clone(&backend), "t2").await;

    let before_rows =
        collect_sqllogic_rows(&ctx, "SELECT COUNT(*), COUNT(DISTINCT id) FROM t").await;
    assert_eq!(
        before_rows,
        vec![vec!["120".to_string(), "120".to_string()]]
    );

    let merged = merge_adjacent_files_with_options(
        &ctx.state(),
        backend.as_ref(),
        "main",
        "t",
        MergeAdjacentOptions {
            target_file_size_bytes: Some(512 * 1024 * 1024),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    if let Some(merged) = merged {
        assert!(
            merged.files_processed > 0,
            "merge-adjacent reported a compaction without processing source files"
        );
    }

    let mut rows = collect_sqllogic_rows(&ctx, "SELECT COUNT(*), COUNT(DISTINCT id) FROM t").await;
    rows.extend(collect_sqllogic_rows(&ctx, duplicate_id_count_sql("t")).await);
    rows.extend(collect_sqllogic_rows(&ctx, "SELECT COUNT(*), COUNT(DISTINCT id) FROM t2").await);
    rows.extend(collect_sqllogic_rows(&ctx, "SELECT COUNT(*) FROM t2 WHERE id IS NULL").await);
    rows
}

fn duckdb_merge_adjacent_after_add_files_schema_evolution_rows(
    fixture: &DuckDbFixture,
) -> Vec<Vec<String>> {
    let mut rows =
        fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*), COUNT(DISTINCT id) FROM lake.t");
    rows.extend(fixture.duckdb_query_sqllogic_rows(duplicate_id_count_sql("lake.t")));
    rows.extend(
        fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*), COUNT(DISTINCT id) FROM lake.t2"),
    );
    rows.extend(
        fixture.duckdb_query_sqllogic_rows("SELECT COUNT(*) FROM lake.t2 WHERE id IS NULL"),
    );
    rows
}

fn duplicate_id_count_sql(table_name: &str) -> &str {
    match table_name {
        "t" => {
            "SELECT COUNT(*) FROM ( \
             SELECT id, COUNT(*) AS c FROM t GROUP BY id HAVING COUNT(*) > 1 \
             )"
        }
        "lake.t" => {
            "SELECT COUNT(*) FROM ( \
             SELECT id, COUNT(*) AS c FROM lake.t GROUP BY id HAVING COUNT(*) > 1 \
             )"
        }
        _ => panic!("unexpected duplicate-id table name: {table_name}"),
    }
}

fn sqlite_active_delete_format_rows(
    catalog_path: &std::path::Path,
    distinct: bool,
) -> Vec<Vec<String>> {
    let conn = Connection::open(catalog_path).unwrap();
    let sql = if distinct {
        "SELECT DISTINCT format FROM ducklake_delete_file WHERE end_snapshot IS NULL ORDER BY format"
    } else {
        "SELECT format FROM ducklake_delete_file WHERE end_snapshot IS NULL ORDER BY delete_file_id"
    };
    let mut stmt = conn.prepare(sql).unwrap();
    stmt.query_map([], |row| row.get::<_, String>(0).map(|format| vec![format]))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
}

fn sqlite_delete_file_stats_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let conn = Connection::open(catalog_path).unwrap();
    let mut stmt = conn
        .prepare(
            "SELECT file_size_bytes > 0, footer_size >= 0 \
             FROM ducklake_delete_file \
             ORDER BY delete_file_id",
        )
        .unwrap();
    stmt.query_map([], |row| {
        let file_size_valid: bool = row.get(0)?;
        let footer_size_valid: bool = row.get(1)?;
        Ok(vec![
            file_size_valid.to_string(),
            footer_size_valid.to_string(),
        ])
    })
    .unwrap()
    .collect::<Result<Vec<_>, _>>()
    .unwrap()
}

fn sqlite_data_file_footer_size_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let conn = Connection::open(catalog_path).unwrap();
    let mut stmt = conn
        .prepare(
            "SELECT footer_size > 0 \
             FROM ducklake_data_file \
             WHERE end_snapshot IS NULL \
             ORDER BY data_file_id",
        )
        .unwrap();
    stmt.query_map([], |row| {
        let footer_size_valid: bool = row.get(0)?;
        Ok(vec![footer_size_valid.to_string()])
    })
    .unwrap()
    .collect::<Result<Vec<_>, _>>()
    .unwrap()
}

fn sqlite_active_delete_count_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let conn = Connection::open(catalog_path).unwrap();
    let active_delete_count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM ducklake_delete_file WHERE end_snapshot IS NULL",
            [],
            |row| row.get(0),
        )
        .unwrap();
    vec![vec![active_delete_count.to_string()]]
}

fn sqlite_delete_file_summary_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let conn = Connection::open(catalog_path).unwrap();
    let mut stmt = conn
        .prepare(
            "SELECT table_id, begin_snapshot, end_snapshot, delete_count, partial_max \
             FROM ducklake_delete_file ORDER BY begin_snapshot",
        )
        .unwrap();
    stmt.query_map([], |row| {
        let table_id: i64 = row.get(0)?;
        let begin_snapshot: i64 = row.get(1)?;
        let end_snapshot: Option<i64> = row.get(2)?;
        let delete_count: i64 = row.get(3)?;
        let partial_max: Option<i64> = row.get(4)?;
        Ok(vec![
            table_id.to_string(),
            begin_snapshot.to_string(),
            option_i64_to_sqllogic(end_snapshot),
            delete_count.to_string(),
            option_i64_to_sqllogic(partial_max),
        ])
    })
    .unwrap()
    .map(|row| row.unwrap())
    .collect()
}

fn sqlite_active_data_file_summary_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let conn = Connection::open(catalog_path).unwrap();
    let (multiple_files, multiple_ids): (bool, bool) = conn
        .query_row(
            "SELECT COUNT(*) >= 2, COUNT(DISTINCT data_file_id) >= 2 \
             FROM ducklake_data_file WHERE end_snapshot IS NULL",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    vec![vec![multiple_files.to_string(), multiple_ids.to_string()]]
}

fn sqlite_delete_file_flush_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let conn = Connection::open(catalog_path).unwrap();
    let mut stmt = conn
        .prepare(
            "SELECT table_id, begin_snapshot, end_snapshot, data_file_id, delete_count \
             FROM ducklake_delete_file ORDER BY data_file_id, begin_snapshot",
        )
        .unwrap();
    stmt.query_map([], |row| {
        let table_id: i64 = row.get(0)?;
        let begin_snapshot: i64 = row.get(1)?;
        let end_snapshot: Option<i64> = row.get(2)?;
        let data_file_id: i64 = row.get(3)?;
        let delete_count: i64 = row.get(4)?;
        Ok(vec![
            table_id.to_string(),
            begin_snapshot.to_string(),
            option_i64_to_sqllogic(end_snapshot),
            data_file_id.to_string(),
            delete_count.to_string(),
        ])
    })
    .unwrap()
    .map(|row| row.unwrap())
    .collect()
}

fn sqlite_active_delete_file_flush_summary_rows(
    catalog_path: &std::path::Path,
) -> Vec<Vec<String>> {
    let conn = Connection::open(catalog_path).unwrap();
    let (multiple_files, multiple_data_files, delete_count): (bool, bool, Option<i64>) = conn
        .query_row(
            "SELECT COUNT(*) >= 2, COUNT(DISTINCT data_file_id) >= 2, SUM(delete_count) \
             FROM ducklake_delete_file WHERE end_snapshot IS NULL",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    vec![vec![
        multiple_files.to_string(),
        multiple_data_files.to_string(),
        option_i64_to_sqllogic(delete_count),
    ]]
}

fn sqlite_data_file_window_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let conn = Connection::open(catalog_path).unwrap();
    let mut stmt = conn
        .prepare("SELECT begin_snapshot, end_snapshot FROM ducklake_data_file ORDER BY 1, 2")
        .unwrap();
    stmt.query_map([], |row| {
        let begin_snapshot: i64 = row.get(0)?;
        let end_snapshot: Option<i64> = row.get(1)?;
        Ok(vec![
            begin_snapshot.to_string(),
            option_i64_to_sqllogic(end_snapshot),
        ])
    })
    .unwrap()
    .collect::<Result<Vec<_>, _>>()
    .unwrap()
}

fn sqlite_data_file_id_table_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let conn = Connection::open(catalog_path).unwrap();
    let mut stmt = conn
        .prepare("SELECT data_file_id, table_id FROM ducklake_data_file ORDER BY data_file_id")
        .unwrap();
    stmt.query_map([], |row| {
        Ok(vec![
            row.get::<_, i64>(0)?.to_string(),
            row.get::<_, i64>(1)?.to_string(),
        ])
    })
    .unwrap()
    .collect::<Result<Vec<_>, _>>()
    .unwrap()
}

fn sqlite_data_file_count_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let conn = Connection::open(catalog_path).unwrap();
    let count: i64 = conn
        .query_row("SELECT COUNT(*) FROM ducklake_data_file", [], |row| {
            row.get(0)
        })
        .unwrap();
    vec![vec![count.to_string()]]
}

fn sqlite_total_inlined_data_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let conn = Connection::open(catalog_path).unwrap();
    let table_names = {
        let mut stmt = conn
            .prepare(
                "SELECT name FROM sqlite_master \
                 WHERE type = 'table' AND name GLOB 'ducklake_inlined_data_[0-9]*_[0-9]*' \
                 ORDER BY name",
            )
            .unwrap();
        stmt.query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    };
    let mut total = 0_i64;
    for table_name in table_names {
        assert_safe_identifier(&table_name);
        let count: i64 = conn
            .query_row(&format!("SELECT COUNT(*) FROM {table_name}"), [], |row| {
                row.get(0)
            })
            .unwrap();
        total += count;
    }
    vec![vec![total.to_string()]]
}

fn sqlite_table_stats_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let conn = Connection::open(catalog_path).unwrap();
    let mut stmt = conn
        .prepare("SELECT record_count, next_row_id FROM ducklake_table_stats")
        .unwrap();
    stmt.query_map([], |row| {
        let record_count: i64 = row.get(0)?;
        let next_row_id: i64 = row.get(1)?;
        Ok(vec![record_count.to_string(), next_row_id.to_string()])
    })
    .unwrap()
    .collect::<Result<Vec<_>, _>>()
    .unwrap()
}

fn sqlite_file_column_stats_minmax_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let conn = Connection::open(catalog_path).unwrap();
    let mut stmt = conn
        .prepare(
            "SELECT data_file_id, column_id, min_value, max_value \
             FROM ducklake_file_column_stats \
             ORDER BY data_file_id, column_id",
        )
        .unwrap();
    stmt.query_map([], |row| {
        Ok(vec![
            row.get::<_, i64>(0)?.to_string(),
            row.get::<_, i64>(1)?.to_string(),
            option_string_to_sqllogic(row.get::<_, Option<String>>(2)?),
            option_string_to_sqllogic(row.get::<_, Option<String>>(3)?),
        ])
    })
    .unwrap()
    .collect::<Result<Vec<_>, _>>()
    .unwrap()
}

fn sqlite_table_column_stats_minmax_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let conn = Connection::open(catalog_path).unwrap();
    let mut stmt = conn
        .prepare(
            "SELECT column_id, min_value, max_value \
             FROM ducklake_table_column_stats \
             ORDER BY column_id",
        )
        .unwrap();
    stmt.query_map([], |row| {
        Ok(vec![
            row.get::<_, i64>(0)?.to_string(),
            option_string_to_sqllogic(row.get::<_, Option<String>>(1)?),
            option_string_to_sqllogic(row.get::<_, Option<String>>(2)?),
        ])
    })
    .unwrap()
    .collect::<Result<Vec<_>, _>>()
    .unwrap()
}

fn sqlite_table_column_stats_named_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let conn = Connection::open(catalog_path).unwrap();
    let mut stmt = conn
        .prepare(
            "SELECT t.table_name, c.column_name, \
                    CASE WHEN s.contains_null THEN 1 ELSE 0 END, \
                    s.min_value, s.max_value \
             FROM ducklake_table_column_stats s \
             JOIN ducklake_table t USING (table_id) \
             JOIN ducklake_column c USING (table_id, column_id) \
             WHERE t.end_snapshot IS NULL AND c.end_snapshot IS NULL \
             ORDER BY t.table_name, c.column_order",
        )
        .unwrap();
    stmt.query_map([], |row| {
        Ok(vec![
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, i64>(2)?.to_string(),
            option_string_to_sqllogic(row.get::<_, Option<String>>(3)?),
            option_string_to_sqllogic(row.get::<_, Option<String>>(4)?),
        ])
    })
    .unwrap()
    .collect::<Result<Vec<_>, _>>()
    .unwrap()
}

fn assert_safe_identifier(identifier: &str) {
    assert!(
        identifier
            .chars()
            .all(|ch| ch == '_' || ch.is_ascii_alphanumeric()),
        "unsafe SQL identifier: {identifier}"
    );
}

fn sqlite_table_count(catalog_path: &std::path::Path, table_name: &str) -> i64 {
    assert!(
        table_name
            .chars()
            .all(|ch| ch == '_' || ch.is_ascii_alphanumeric()),
        "unsafe SQLite table name: {table_name}"
    );
    let conn = Connection::open(catalog_path).unwrap();
    conn.query_row(&format!("SELECT COUNT(*) FROM {table_name}"), [], |row| {
        row.get(0)
    })
    .unwrap()
}

fn sqlite_drop_table_cleanup_metadata_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    [
        "ducklake_table",
        "ducklake_data_file",
        "ducklake_delete_file",
        "ducklake_files_scheduled_for_deletion",
    ]
    .into_iter()
    .map(|table_name| vec![sqlite_table_count(catalog_path, table_name).to_string()])
    .collect()
}

fn sqlite_inlined_flush_rows(catalog_path: &std::path::Path, table_name: &str) -> Vec<Vec<String>> {
    let conn = Connection::open(catalog_path).unwrap();
    let physical_table: String = conn
        .query_row(
            "SELECT i.table_name \
             FROM ducklake_table t \
             JOIN ducklake_inlined_data_tables i USING (table_id) \
             WHERE t.table_name = ?1 AND t.end_snapshot IS NULL \
             ORDER BY i.schema_version DESC \
             LIMIT 1",
            [table_name],
            |row| row.get(0),
        )
        .unwrap();
    assert!(
        physical_table
            .chars()
            .all(|ch| ch == '_' || ch.is_ascii_alphanumeric()),
        "unsafe SQLite table name: {physical_table}"
    );
    let rows_flushed: i64 = conn
        .query_row(
            &format!(
                "SELECT COUNT(*) FROM {physical_table} WHERE {} IS NULL",
                inlined_system_column("end_snapshot")
            ),
            [],
            |row| row.get(0),
        )
        .unwrap();
    vec![vec![table_name.to_string(), rows_flushed.to_string()]]
}

fn sqlite_active_inlined_rows(catalog_path: &std::path::Path, table_name: &str) -> i64 {
    let conn = Connection::open(catalog_path).unwrap();
    let physical_table: String = conn
        .query_row(
            "SELECT i.table_name \
             FROM ducklake_table t \
             JOIN ducklake_inlined_data_tables i USING (table_id) \
             WHERE t.table_name = ?1 AND t.end_snapshot IS NULL \
             ORDER BY i.schema_version DESC \
             LIMIT 1",
            [table_name],
            |row| row.get(0),
        )
        .unwrap();
    assert_safe_identifier(&physical_table);
    conn.query_row(
        &format!(
            "SELECT COUNT(*) FROM {physical_table} WHERE {} IS NULL",
            inlined_system_column("end_snapshot")
        ),
        [],
        |row| row.get(0),
    )
    .unwrap()
}

fn sqlite_active_data_count_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let conn = Connection::open(catalog_path).unwrap();
    let active_data_count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM ducklake_data_file WHERE end_snapshot IS NULL",
            [],
            |row| row.get(0),
        )
        .unwrap();
    vec![vec![active_data_count.to_string()]]
}

fn sqlite_file_column_stats_count_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let conn = Connection::open(catalog_path).unwrap();
    let stats_count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM ducklake_file_column_stats",
            [],
            |row| row.get(0),
        )
        .unwrap();
    vec![vec![stats_count.to_string()]]
}

fn sqlite_data_file_end_state_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let conn = Connection::open(catalog_path).unwrap();
    let ended_data_count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM ducklake_data_file WHERE end_snapshot IS NOT NULL",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let active_data_count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM ducklake_data_file WHERE end_snapshot IS NULL",
            [],
            |row| row.get(0),
        )
        .unwrap();
    vec![
        vec![ended_data_count.to_string()],
        vec![active_data_count.to_string()],
    ]
}

fn sqlite_scheduled_deletion_exists_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let conn = Connection::open(catalog_path).unwrap();
    let scheduled_deletion_exists: bool = conn
        .query_row(
            "SELECT COUNT(*) >= 1 FROM ducklake_files_scheduled_for_deletion",
            [],
            |row| row.get(0),
        )
        .unwrap();
    vec![vec![scheduled_deletion_exists.to_string()]]
}

fn sqlite_scheduled_file_count_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let conn = Connection::open(catalog_path).unwrap();
    let scheduled_file_count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM ducklake_files_scheduled_for_deletion",
            [],
            |row| row.get(0),
        )
        .unwrap();
    vec![vec![scheduled_file_count.to_string()]]
}

fn sqlite_latest_snapshot_active_data_count_rows(
    catalog_path: &std::path::Path,
) -> Vec<Vec<String>> {
    let conn = Connection::open(catalog_path).unwrap();
    let active_data_count: i64 = conn
        .query_row(
            "SELECT COUNT(*) \
             FROM ducklake_data_file \
             WHERE begin_snapshot = (SELECT MAX(snapshot_id) FROM ducklake_snapshot) \
               AND end_snapshot IS NULL",
            [],
            |row| row.get(0),
        )
        .unwrap();
    vec![vec![active_data_count.to_string()]]
}

fn sqlite_inlined_delete_count_rows(
    catalog_path: &std::path::Path,
    table_id: i64,
) -> Vec<Vec<String>> {
    let conn = Connection::open(catalog_path).unwrap();
    let table_name = format!("ducklake_inlined_delete_{table_id}");
    let count: i64 = conn
        .query_row(&format!("SELECT COUNT(*) FROM {table_name}"), [], |row| {
            row.get(0)
        })
        .unwrap();
    vec![vec![count.to_string()]]
}

fn sqlite_inlined_delete_rows(catalog_path: &std::path::Path, table_id: i64) -> Vec<Vec<String>> {
    let conn = Connection::open(catalog_path).unwrap();
    let table_name = format!("ducklake_inlined_delete_{table_id}");
    if !sqlite_table_exists(&conn, &table_name) {
        return Vec::new();
    }
    let mut stmt = conn
        .prepare(&format!(
            "SELECT file_id, row_id, begin_snapshot FROM {table_name} ORDER BY row_id"
        ))
        .unwrap();
    stmt.query_map([], |row| {
        let file_id: i64 = row.get(0)?;
        let row_id: i64 = row.get(1)?;
        let begin_snapshot: i64 = row.get(2)?;
        Ok(vec![
            file_id.to_string(),
            row_id.to_string(),
            begin_snapshot.to_string(),
        ])
    })
    .unwrap()
    .map(|row| row.unwrap())
    .collect()
}

fn sqlite_table_exists(conn: &Connection, table_name: &str) -> bool {
    assert!(
        table_name
            .chars()
            .all(|ch| ch == '_' || ch.is_ascii_alphanumeric()),
        "unsafe SQLite table name: {table_name}"
    );
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1)",
        [table_name],
        |row| row.get::<_, i64>(0),
    )
    .unwrap()
        != 0
}

fn option_i64_to_sqllogic(value: Option<i64>) -> String {
    value
        .map(|value| value.to_string())
        .unwrap_or_else(|| "NULL".to_string())
}

fn bool_to_sqllogic(value: bool) -> String {
    if value { "1" } else { "0" }.to_string()
}

fn option_string_to_sqllogic(value: Option<String>) -> String {
    value.unwrap_or_else(|| "NULL".to_string())
}

fn sqlite_active_partition_value_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let conn = Connection::open(catalog_path).unwrap();
    let mut stmt = conn
        .prepare(
            "SELECT partition_id, partition_value \
             FROM ducklake_data_file \
             JOIN ducklake_file_partition_value USING (data_file_id) \
             WHERE end_snapshot IS NULL \
             ORDER BY partition_value",
        )
        .unwrap();
    stmt.query_map([], |row| {
        Ok(vec![
            row.get::<_, i64>(0)?.to_string(),
            row.get::<_, String>(1)?,
        ])
    })
    .unwrap()
    .collect::<Result<Vec<_>, _>>()
    .unwrap()
}

fn sqlite_distinct_partition_value_rows(
    catalog_path: &std::path::Path,
    partition_key_index: i64,
) -> Vec<Vec<String>> {
    let conn = Connection::open(catalog_path).unwrap();
    let mut stmt = conn
        .prepare(
            "SELECT DISTINCT partition_value \
             FROM ducklake_file_partition_value \
             WHERE partition_key_index = ?1 \
             ORDER BY 1",
        )
        .unwrap();
    stmt.query_map([partition_key_index], |row| {
        Ok(vec![option_string_to_sqllogic(
            row.get::<_, Option<String>>(0)?,
        )])
    })
    .unwrap()
    .collect::<Result<Vec<_>, _>>()
    .unwrap()
}

fn sqlite_multi_key_partition_path_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let conn = Connection::open(catalog_path).unwrap();
    let mut stmt = conn
        .prepare(
            "SELECT path \
             FROM ducklake_data_file \
             WHERE end_snapshot IS NULL \
             ORDER BY path",
        )
        .unwrap();
    stmt.query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .map(|path| {
            let path = path.unwrap();
            vec![
                partition_segment(&path, "a").unwrap_or_default(),
                partition_segment(&path, "b").unwrap_or_default(),
                partition_segment(&path, "c").unwrap_or_default(),
            ]
        })
        .collect()
}

fn sqlite_multi_key_partition_value_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let conn = Connection::open(catalog_path).unwrap();
    let mut stmt = conn
        .prepare(
            "SELECT partition_key_index, partition_value \
             FROM ducklake_file_partition_value \
             ORDER BY partition_value, partition_key_index",
        )
        .unwrap();
    stmt.query_map([], |row| {
        Ok(vec![
            row.get::<_, i64>(0)?.to_string(),
            option_string_to_sqllogic(row.get::<_, Option<String>>(1)?),
        ])
    })
    .unwrap()
    .collect::<Result<Vec<_>, _>>()
    .unwrap()
}

fn partition_segment(path: &str, key: &str) -> Option<String> {
    let prefix = format!("{key}=");
    path.split('/')
        .find(|segment| segment.starts_with(&prefix))
        .map(ToString::to_string)
}

fn sqlite_multi_delete_metadata_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let conn = Connection::open(catalog_path).unwrap();
    let mut rows = {
        let mut stmt = conn
            .prepare(
                "SELECT begin_snapshot, end_snapshot, partial_max \
                 FROM ducklake_delete_file \
                 ORDER BY delete_file_id",
            )
            .unwrap();
        stmt.query_map([], |row| {
            Ok(vec![
                row.get::<_, i64>(0)?.to_string(),
                row.get::<_, Option<i64>>(1)?
                    .map(|value| value.to_string())
                    .unwrap_or_else(|| "NULL".to_string()),
                row.get::<_, Option<i64>>(2)?
                    .map(|value| value.to_string())
                    .unwrap_or_else(|| "NULL".to_string()),
            ])
        })
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
    };
    let scheduled_count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM ducklake_files_scheduled_for_deletion",
            [],
            |row| row.get(0),
        )
        .unwrap();
    rows.push(vec![scheduled_count.to_string()]);
    rows
}

fn sqlite_delete_partial_max_snapshot_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let conn = Connection::open(catalog_path).unwrap();
    let mut stmt = conn
        .prepare(
            "WITH consolidated AS ( \
                 SELECT delete_count, partial_max \
                 FROM ducklake_delete_file \
                 WHERE delete_count > 1 \
             ), delete_snapshots AS ( \
                 SELECT snapshot_id, row_number() OVER (ORDER BY snapshot_id) AS rn \
                 FROM ducklake_snapshot_changes \
                 WHERE changes_made LIKE 'deleted_from_table:%' \
                   AND changes_made NOT LIKE '%rewrite%' \
             ) \
             SELECT partial_max = snapshot_id \
             FROM consolidated \
             JOIN delete_snapshots ON rn = delete_count",
        )
        .unwrap();
    stmt.query_map([], |row| {
        row.get::<_, bool>(0).map(|value| vec![value.to_string()])
    })
    .unwrap()
    .collect::<Result<Vec<_>, _>>()
    .unwrap()
}

fn sqlite_truncate_table_metadata_rows(catalog_path: &std::path::Path) -> Vec<Vec<String>> {
    let conn = Connection::open(catalog_path).unwrap();
    let active_data_files: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM ducklake_data_file WHERE end_snapshot IS NULL",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let delete_files: i64 = conn
        .query_row("SELECT COUNT(*) FROM ducklake_delete_file", [], |row| {
            row.get(0)
        })
        .unwrap();
    vec![
        vec![active_data_files.to_string()],
        vec![delete_files.to_string()],
    ]
}

fn sqlite_inlined_table_truncate_counts(catalog_path: &std::path::Path) -> (i64, i64, i64) {
    let conn = Connection::open(catalog_path).unwrap();
    let latest_snapshot: i64 = conn
        .query_row(
            "SELECT MAX(snapshot_id) FROM ducklake_snapshot",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let table_name: String = conn
        .query_row(
            "SELECT table_name FROM ducklake_inlined_data_tables \
             WHERE table_id = 1 ORDER BY schema_version DESC LIMIT 1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let active_sql = format!(
        "SELECT COUNT(*) FROM \"{}\" WHERE {} IS NULL",
        table_name.replace('"', "\"\""),
        inlined_system_column("end_snapshot")
    );
    let closed_sql = format!(
        "SELECT COUNT(*) FROM \"{}\" WHERE {} = ?1",
        table_name.replace('"', "\"\""),
        inlined_system_column("end_snapshot")
    );
    let active_inlined_rows: i64 = conn
        .query_row(active_sql.as_str(), [], |row| row.get(0))
        .unwrap();
    let closed_at_latest: i64 = conn
        .query_row(closed_sql.as_str(), [latest_snapshot], |row| row.get(0))
        .unwrap();
    (active_inlined_rows, latest_snapshot, closed_at_latest)
}

fn current_time_micros() -> i64 {
    i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_micros(),
    )
    .unwrap()
}

fn ensure_scheduled_file_deletion_table(catalog_path: &std::path::Path) {
    let conn = Connection::open(catalog_path).unwrap();
    conn.execute(
        "CREATE TABLE IF NOT EXISTS ducklake_files_scheduled_for_deletion(\
         data_file_id BIGINT, path VARCHAR, path_is_relative BOOLEAN, schedule_start TIMESTAMPTZ)",
        [],
    )
    .unwrap();
}

fn large_insert_sql(table_name: &str) -> String {
    format!(
        "INSERT INTO {table_name} \
         SELECT CAST(i AS INTEGER), concat('thisisalongstring', CAST(i AS VARCHAR)) \
         FROM range(500000) AS t(i)"
    )
}

fn parquet_file_count_for_table(data_path: &std::path::Path, table_name: &str) -> usize {
    let table_dir = data_path.join("main").join(table_name);
    let Ok(entries) = fs::read_dir(table_dir) else {
        return 0;
    };
    entries
        .flatten()
        .filter(|entry| {
            entry
                .path()
                .extension()
                .is_some_and(|extension| extension == "parquet")
        })
        .count()
}

fn top_level_delete_file_count_for_table(data_path: &std::path::Path, table_name: &str) -> usize {
    let table_dir = data_path.join("main").join(table_name);
    let Ok(entries) = fs::read_dir(table_dir) else {
        return 0;
    };
    entries
        .flatten()
        .filter(|entry| {
            entry
                .file_name()
                .to_str()
                .is_some_and(|name| name.contains("-delete."))
        })
        .count()
}

fn local_top_level_parquet_count_rows(data_path: &std::path::Path) -> Vec<Vec<String>> {
    let count = fs::read_dir(data_path)
        .map(|entries| {
            entries
                .flatten()
                .filter(|entry| {
                    entry
                        .path()
                        .extension()
                        .is_some_and(|extension| extension == "parquet")
                })
                .count()
        })
        .unwrap_or(0);
    vec![vec![count.to_string()]]
}

fn local_recursive_parquet_count_rows(data_path: &std::path::Path) -> Vec<Vec<String>> {
    fn count_dir(path: &std::path::Path) -> usize {
        let Ok(entries) = fs::read_dir(path) else {
            return 0;
        };
        entries
            .flatten()
            .map(|entry| {
                let path = entry.path();
                if path.is_dir() {
                    count_dir(&path)
                } else if path
                    .extension()
                    .is_some_and(|extension| extension == "parquet")
                {
                    1
                } else {
                    0
                }
            })
            .sum()
    }

    vec![vec![count_dir(data_path).to_string()]]
}

async fn register_latest_table(
    ctx: &SessionContext,
    backend: Arc<SqliteCatalog>,
    table_name: &str,
) {
    let table = DuckLakeTable::try_new(backend, "main", table_name, None)
        .await
        .unwrap();
    ctx.register_table(table_name, Arc::new(table)).unwrap();
}

async fn datafusion_latest_count_rows(
    catalog_path: &std::path::Path,
    table_name: &str,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    register_latest_table(&ctx, Arc::new(SqliteCatalog::new(catalog_path)), table_name).await;
    collect_sqllogic_rows(&ctx, &format!("SELECT COUNT(*) FROM {table_name}")).await
}

async fn datafusion_latest_table_query_rows(
    catalog_path: &std::path::Path,
    table_name: &str,
    sql: &str,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    register_latest_table(&ctx, Arc::new(SqliteCatalog::new(catalog_path)), table_name).await;
    collect_sqllogic_rows(&ctx, sql).await
}

async fn datafusion_catalog_query_rows(fixture: &DuckDbFixture, sql: &str) -> Vec<Vec<String>> {
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_information_schema(true));
    let backend = Arc::new(SqliteCatalog::new(fixture.catalog_path()));
    register_ducklake_catalog(&ctx, "lake", backend)
        .await
        .unwrap();
    collect_sqllogic_rows(&ctx, sql).await
}

async fn datafusion_ducklake_sql_rows(fixture: &DuckDbFixture, sql: &str) -> Vec<Vec<String>> {
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_information_schema(true));
    let backend = Arc::new(SqliteCatalog::new(fixture.catalog_path()));
    register_ducklake_catalog(&ctx, "lake", backend)
        .await
        .unwrap();
    register_ducklake_config_options(&ctx);
    ducklake_sql(&ctx, sql)
        .await
        .unwrap()
        .collect()
        .await
        .map(|batches| record_batches_to_sqllogic_rows(&batches))
        .unwrap()
}

async fn datafusion_basic_transaction_rows(fixture: &DuckDbFixture) -> Vec<Vec<String>> {
    let mut rows = datafusion_latest_table_query_rows(
        fixture.catalog_path(),
        "test",
        "SELECT COUNT(*) FROM test",
    )
    .await;
    rows.extend(local_recursive_parquet_count_rows(fixture.data_path()));
    rows
}

async fn datafusion_comment_then_drop_same_transaction_rows(
    fixture: &DuckDbFixture,
) -> Vec<Vec<String>> {
    let mut rows = datafusion_catalog_query_rows(fixture, "SELECT COUNT(*) FROM lake.main.t").await;
    rows.extend(
        datafusion_catalog_query_rows(fixture, "SELECT COUNT(*) FROM lake.main.base_for_view")
            .await,
    );
    rows.extend(
        datafusion_catalog_query_rows(
            fixture,
            "SELECT COUNT(*) \
             FROM information_schema.tables \
             WHERE table_catalog = 'lake' \
               AND table_schema = 'main' \
               AND table_type = 'VIEW'",
        )
        .await,
    );

    let backend = Arc::new(SqliteCatalog::new(fixture.catalog_path()));
    for dropped_table in ["t_rename", "t_rename2"] {
        assert!(
            DuckLakeTable::try_new(Arc::clone(&backend), "main", dropped_table, None)
                .await
                .is_err(),
            "dropped table {dropped_table} should not be visible"
        );
    }
    rows
}

async fn datafusion_rename_entity_transaction_rows(fixture: &DuckDbFixture) -> Vec<Vec<String>> {
    let mut rows = datafusion_catalog_query_rows(
        fixture,
        "SELECT table_name \
         FROM information_schema.tables \
         WHERE table_catalog = 'lake' \
           AND table_schema = 'main' \
           AND table_type = 'BASE TABLE' \
         ORDER BY table_name",
    )
    .await;
    rows.extend(
        datafusion_catalog_query_rows(
            fixture,
            "SELECT table_name \
             FROM information_schema.tables \
             WHERE table_catalog = 'lake' \
               AND table_schema = 'main' \
               AND table_type = 'VIEW' \
             ORDER BY table_name",
        )
        .await,
    );
    rows.extend(
        datafusion_catalog_query_rows(fixture, "SELECT COUNT(*) FROM lake.main.new_view_name")
            .await,
    );
    rows.extend(
        datafusion_catalog_query_rows(fixture, "SELECT COUNT(*) FROM lake.main.new_table_name")
            .await,
    );
    rows
}

async fn datafusion_rename_table_within_transaction_rows(
    fixture: &DuckDbFixture,
) -> Vec<Vec<String>> {
    let rows = datafusion_latest_table_query_rows(
        fixture.catalog_path(),
        "tbl2",
        "SELECT i FROM tbl2 ORDER BY i",
    )
    .await;
    assert!(
        DuckLakeTable::try_new(
            Arc::new(SqliteCatalog::new(fixture.catalog_path())),
            "main",
            "tbl",
            None,
        )
        .await
        .is_err(),
        "renamed-away table tbl should not be visible"
    );
    rows
}

async fn datafusion_create_conflict_rows(fixture: &DuckDbFixture) -> Vec<Vec<String>> {
    let mut rows = datafusion_catalog_query_rows(
        fixture,
        "SELECT table_name \
         FROM information_schema.tables \
         WHERE table_catalog = 'lake' \
           AND table_schema = 'main' \
           AND table_type = 'BASE TABLE' \
         ORDER BY table_name",
    )
    .await;
    rows.extend(
        datafusion_catalog_query_rows(
            fixture,
            "SELECT COUNT(*) \
             FROM information_schema.tables \
             WHERE table_catalog = 'lake' \
               AND table_schema = 'main' \
               AND table_type = 'VIEW'",
        )
        .await,
    );
    rows.extend(
        datafusion_catalog_query_rows(fixture, "SELECT COUNT(*) FROM lake.main.test").await,
    );

    let backend = Arc::new(SqliteCatalog::new(fixture.catalog_path()));
    assert!(
        DuckLakeTable::try_new(Arc::clone(&backend), "main", "t1", None)
            .await
            .is_err(),
        "transaction-local conflict table t1 should not be visible"
    );
    rows
}

async fn transaction_inlining_rows(
    fixture: &DuckDbFixture,
) -> (Vec<Vec<String>>, Vec<Vec<String>>) {
    let mut datafusion_rows = datafusion_latest_table_query_rows(
        fixture.catalog_path(),
        "repro_table",
        "SELECT yr FROM repro_table ORDER BY yr",
    )
    .await;
    let mut duckdb_rows =
        fixture.duckdb_query_sqllogic_rows("SELECT yr FROM lake.repro_table ORDER BY yr");

    fixture
        .run_duckdb_attached("CALL ducklake_flush_inlined_data('lake')")
        .expect("DuckDB flush-inlined-data should succeed for transaction-inlining fixture");

    datafusion_rows.extend(
        datafusion_latest_table_query_rows(
            fixture.catalog_path(),
            "repro_table",
            "SELECT yr FROM repro_table ORDER BY yr",
        )
        .await,
    );
    duckdb_rows
        .extend(fixture.duckdb_query_sqllogic_rows("SELECT yr FROM lake.repro_table ORDER BY yr"));
    (datafusion_rows, duckdb_rows)
}

async fn datafusion_update_null_column_rows(fixture: &DuckDbFixture) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(fixture.catalog_path()));
    for table_name in ["test", "t"] {
        register_latest_table(&ctx, Arc::clone(&backend), table_name).await;
    }
    let mut rows =
        collect_sqllogic_rows(&ctx, "SELECT COUNT(*) FROM test WHERE active = false").await;
    rows.extend(
        collect_sqllogic_rows(&ctx, "SELECT id, tag FROM t WHERE tag = 'new' ORDER BY id").await,
    );
    rows
}

async fn collect_sqllogic_rows(ctx: &SessionContext, sql: &str) -> Vec<Vec<String>> {
    ctx.sql(sql)
        .await
        .unwrap()
        .collect()
        .await
        .map(|batches| record_batches_to_sqllogic_rows(&batches))
        .unwrap()
}

async fn execute_insert_expect_count(ctx: &SessionContext, sql: &str, expected: u64) {
    let inserted = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let count = inserted[0]
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    assert_eq!(count.value(0), expected, "unexpected row count for {sql}");
}

async fn execute_delete_expect_count(ctx: &SessionContext, sql: &str, expected: u64) {
    let deleted = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let count = deleted[0]
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    assert_eq!(count.value(0), expected, "unexpected row count for {sql}");
}

async fn execute_delete_maybe_count(ctx: &SessionContext, sql: &str) -> Option<u64> {
    let deleted = ctx.sql(sql).await.ok()?.collect().await.ok()?;
    let count = deleted[0]
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    Some(count.value(0))
}

async fn execute_mutation_maybe_count(ctx: &SessionContext, sql: &str) -> Option<u64> {
    let batches = ctx.sql(sql).await.ok()?.collect().await.ok()?;
    let count = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()?;
    Some(count.value(0))
}

async fn execute_ducklake_sql_delete_expect_count(ctx: &SessionContext, sql: &str, expected: u64) {
    let deleted = ducklake_sql(ctx, sql)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let count = deleted[0]
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    assert_eq!(count.value(0), expected, "unexpected row count for {sql}");
}

async fn execute_update_expect_count(ctx: &SessionContext, sql: &str, expected: u64) {
    let updated = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let count = updated[0]
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    assert_eq!(count.value(0), expected, "unexpected row count for {sql}");
}

async fn execute_ducklake_sql_update_expect_count(ctx: &SessionContext, sql: &str, expected: u64) {
    let updated = ducklake_sql(ctx, sql)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let count = updated[0]
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    assert_eq!(count.value(0), expected, "unexpected row count for {sql}");
}

fn register_int32_mem_table(
    ctx: &SessionContext,
    table_name: &str,
    column_name: &str,
    values: Vec<i32>,
) {
    let schema = Arc::new(Schema::new(vec![Field::new(
        column_name,
        DataType::Int32,
        false,
    )]));
    let batch =
        RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(values))]).unwrap();
    let table = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
    ctx.register_table(table_name, Arc::new(table)).unwrap();
}

fn register_merge_timestamp_source(ctx: &SessionContext) {
    let uuid_bytes: [u8; 16] = [
        0x01, 0x8f, 0x94, 0xa6, 0x7d, 0x00, 0x70, 0x00, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x01,
    ];
    let id = FixedSizeBinaryArray::try_from_sparse_iter_with_size(
        [Some(uuid_bytes.as_slice())].into_iter(),
        16,
    )
    .unwrap();
    let ts =
        TimestampMicrosecondArray::from(vec![Some(1_742_474_096_000_000)]).with_timezone("UTC");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::FixedSizeBinary(16), false),
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
    ]));
    let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(id), Arc::new(ts)]).unwrap();
    let table = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
    ctx.register_table("merge_timestamp_source", Arc::new(table))
        .unwrap();
}

async fn datafusion_append_expire_and_compact_numbers(
    catalog_path: &std::path::Path,
) -> Vec<(i32, String)> {
    datafusion_append_expire_compact_numbers(catalog_path, false).await
}

async fn datafusion_append_expire_compact_and_cleanup_numbers(
    catalog_path: &std::path::Path,
) -> Vec<(i32, String)> {
    datafusion_append_expire_compact_numbers(catalog_path, true).await
}

async fn datafusion_append_expire_compact_numbers(
    catalog_path: &std::path::Path,
    cleanup_after_compaction: bool,
) -> Vec<(i32, String)> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(Arc::clone(&backend), "main", "numbers", None)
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
    let count = inserted[0]
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    assert_eq!(count.value(0), 2);

    let snapshots = backend.snapshots().await.unwrap();
    let latest_snapshot = snapshots.last().unwrap().snapshot_id;
    let older_snapshots = snapshots
        .iter()
        .filter_map(|snapshot| {
            (snapshot.snapshot_id.0 < latest_snapshot.0).then_some(snapshot.snapshot_id)
        })
        .collect::<Vec<_>>();
    let expired = backend
        .expire_snapshots(ExpireSnapshotsOptions::versions(older_snapshots.clone()))
        .await
        .unwrap();
    assert_eq!(
        expired
            .iter()
            .map(|snapshot| snapshot.snapshot_id)
            .collect::<Vec<_>>(),
        older_snapshots
    );

    let result = merge_adjacent_files(&ctx.state(), backend.as_ref(), "main", "numbers")
        .await
        .unwrap()
        .expect("DataFusion append should create a second active data file");
    assert_eq!(result.files_processed, 2);
    assert_eq!(result.files_created, 1);

    let compacted_plan = ducklake_storage::plan_table_scan(
        backend.as_ref(),
        "main",
        "numbers",
        SnapshotSelector::Latest,
    )
    .await
    .unwrap();
    assert_eq!(compacted_plan.snapshot, result.snapshot);
    assert_eq!(compacted_plan.files.len(), 1);
    assert_eq!(compacted_plan.files[0].data.record_count, 5);

    if cleanup_after_compaction {
        let data_path = duckdb_oracle_catalog_data_path(catalog_path);
        let scheduled_paths = duckdb_oracle_scheduled_file_paths(catalog_path);
        assert_eq!(scheduled_paths.len(), 2);
        for path in &scheduled_paths {
            assert!(
                local_ducklake_file_path(&data_path, path).exists(),
                "scheduled source path should exist before cleanup: {path}"
            );
        }
        let active_path =
            duckdb_oracle_data_file_path(catalog_path, compacted_plan.files[0].data.data_file_id);
        assert!(active_path.exists(), "active compacted file should exist");

        let dry_run = cleanup_old_files(
            &ctx.state(),
            backend.as_ref(),
            CleanupOldFilesOptions::dry_run_all(),
        )
        .await
        .unwrap();
        assert_eq!(dry_run.len(), scheduled_paths.len());

        let cleaned = cleanup_old_files(
            &ctx.state(),
            backend.as_ref(),
            CleanupOldFilesOptions::cleanup_all(),
        )
        .await
        .unwrap();
        assert_eq!(cleaned.len(), scheduled_paths.len());
        assert!(duckdb_oracle_scheduled_file_paths(catalog_path).is_empty());
        for path in &scheduled_paths {
            assert!(
                !local_ducklake_file_path(&data_path, path).exists(),
                "scheduled source path should be removed after cleanup: {path}"
            );
        }
        assert!(active_path.exists(), "active compacted file should remain");
    }

    datafusion_query_rows(catalog_path).await
}

async fn datafusion_delete_file_merge_cleanup_numbers(
    catalog_path: &std::path::Path,
) -> (Vec<Vec<String>>, Vec<SnapshotId>) {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(Arc::clone(&backend), "main", "numbers", None)
        .await
        .unwrap();
    ctx.register_table("numbers", Arc::new(table)).unwrap();

    execute_insert_expect_count(&ctx, "INSERT INTO numbers VALUES (4, 'delta')", 1).await;
    execute_delete_expect_count(&ctx, "DELETE FROM numbers WHERE id = 2", 1).await;
    assert_eq!(
        sqlite_active_delete_count_rows(catalog_path),
        vec![vec!["1".to_string()]]
    );

    let snapshots = backend.snapshots().await.unwrap();
    let latest_before_merge = snapshots.last().unwrap().snapshot_id;
    let older_snapshot_ids = snapshots
        .iter()
        .filter_map(|snapshot| {
            (snapshot.snapshot_id.0 < latest_before_merge.0).then_some(snapshot.snapshot_id)
        })
        .collect::<Vec<_>>();
    let expired = backend
        .expire_snapshots(ExpireSnapshotsOptions::versions(older_snapshot_ids.clone()))
        .await
        .unwrap();
    assert_eq!(
        expired
            .iter()
            .map(|snapshot| snapshot.snapshot_id)
            .collect::<Vec<_>>(),
        older_snapshot_ids
    );
    assert!(duckdb_oracle_scheduled_file_paths(catalog_path).is_empty());

    let compacted = merge_adjacent_files(&ctx.state(), backend.as_ref(), "main", "numbers")
        .await
        .unwrap()
        .expect("delete-file-bearing files should compact");
    assert_eq!(compacted.files_processed, 2);
    assert_eq!(compacted.files_created, 1);

    let compacted_plan = ducklake_storage::plan_table_scan(
        backend.as_ref(),
        "main",
        "numbers",
        SnapshotSelector::Latest,
    )
    .await
    .unwrap();
    assert_eq!(compacted_plan.files.len(), 1);
    assert_eq!(
        sqlite_active_delete_count_rows(catalog_path),
        vec![vec!["0".to_string()]]
    );
    let active_path =
        duckdb_oracle_data_file_path(catalog_path, compacted_plan.files[0].data.data_file_id);
    assert!(active_path.exists(), "active compacted file should exist");

    let data_path = duckdb_oracle_catalog_data_path(catalog_path);
    let scheduled_paths = duckdb_oracle_scheduled_file_paths(catalog_path);
    assert_eq!(
        scheduled_paths.len(),
        3,
        "delete-file merge-adjacent compaction should schedule source data and delete files"
    );
    for path in &scheduled_paths {
        assert!(
            local_ducklake_file_path(&data_path, path).exists(),
            "scheduled delete-file source path should exist before cleanup: {path}"
        );
    }
    let dry_run = cleanup_old_files(
        &ctx.state(),
        backend.as_ref(),
        CleanupOldFilesOptions::dry_run_all(),
    )
    .await
    .unwrap();
    assert_eq!(dry_run.len(), scheduled_paths.len());
    let cleaned = cleanup_old_files(
        &ctx.state(),
        backend.as_ref(),
        CleanupOldFilesOptions::cleanup_all(),
    )
    .await
    .unwrap();
    assert_eq!(cleaned.len(), scheduled_paths.len());
    assert!(duckdb_oracle_scheduled_file_paths(catalog_path).is_empty());
    for path in &scheduled_paths {
        assert!(
            !local_ducklake_file_path(&data_path, path).exists(),
            "scheduled delete-file source path should be removed after cleanup: {path}"
        );
    }
    assert!(active_path.exists(), "active compacted file should remain");

    let snapshot_ids = backend
        .snapshots()
        .await
        .unwrap()
        .into_iter()
        .filter(|snapshot| snapshot.snapshot_id.0 >= latest_before_merge.0)
        .map(|snapshot| snapshot.snapshot_id)
        .collect::<Vec<_>>();
    assert_eq!(snapshot_ids.last().copied(), Some(compacted.snapshot));

    let mut rows = datafusion_numbers_sqllogic_rows(catalog_path, None, "latest").await;
    for snapshot_id in &snapshot_ids {
        rows.extend(
            datafusion_numbers_sqllogic_rows(
                catalog_path,
                Some(SnapshotSelector::Version(*snapshot_id)),
                &format!("v{}", snapshot_id.0),
            )
            .await,
        );
    }
    rows.extend(sqlite_active_delete_count_rows(catalog_path));
    rows.extend(sqlite_active_data_count_rows(catalog_path));
    rows.extend(sqlite_scheduled_file_count_rows(catalog_path));
    rows.extend(sqlite_data_file_window_rows(catalog_path));
    (rows, snapshot_ids)
}

async fn datafusion_inlined_delete_merge_cleanup_numbers(
    catalog_path: &std::path::Path,
) -> (Vec<Vec<String>>, Vec<SnapshotId>) {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(Arc::clone(&backend), "main", "numbers", None)
        .await
        .unwrap();
    ctx.register_table("numbers", Arc::new(table)).unwrap();

    execute_insert_expect_count(&ctx, "INSERT INTO numbers VALUES (4, 'delta')", 1).await;
    Connection::open(catalog_path)
        .unwrap()
        .execute(
            "UPDATE ducklake_metadata SET value = '10' \
             WHERE key = 'data_inlining_row_limit' AND scope IS NULL AND scope_id IS NULL",
            [],
        )
        .unwrap();
    execute_delete_expect_count(&ctx, "DELETE FROM numbers WHERE id = 2", 1).await;
    assert_eq!(
        sqlite_inlined_delete_count_rows(catalog_path, 1),
        vec![vec!["1".to_string()]]
    );
    assert_eq!(
        sqlite_active_delete_count_rows(catalog_path),
        vec![vec!["0".to_string()]]
    );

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

    let compacted = merge_adjacent_files(&ctx.state(), backend.as_ref(), "main", "numbers")
        .await
        .unwrap()
        .expect("inlined-delete-bearing files should compact");
    assert_eq!(compacted.files_processed, 2);
    assert_eq!(compacted.files_created, 1);

    let compacted_plan = ducklake_storage::plan_table_scan(
        backend.as_ref(),
        "main",
        "numbers",
        SnapshotSelector::Latest,
    )
    .await
    .unwrap();
    assert_eq!(compacted_plan.files.len(), 1);
    let active_path =
        duckdb_oracle_data_file_path(catalog_path, compacted_plan.files[0].data.data_file_id);
    assert!(active_path.exists(), "active compacted file should exist");
    assert_eq!(
        sqlite_inlined_delete_count_rows(catalog_path, 1),
        vec![vec!["0".to_string()]]
    );

    let data_path = duckdb_oracle_catalog_data_path(catalog_path);
    let scheduled_paths = duckdb_oracle_scheduled_file_paths(catalog_path);
    assert_eq!(
        scheduled_paths.len(),
        2,
        "inlined-delete merge-adjacent compaction should schedule both source files"
    );
    for path in &scheduled_paths {
        assert!(
            local_ducklake_file_path(&data_path, path).exists(),
            "scheduled inlined-delete source path should exist before cleanup: {path}"
        );
    }
    let cleaned = cleanup_old_files(
        &ctx.state(),
        backend.as_ref(),
        CleanupOldFilesOptions::cleanup_all(),
    )
    .await
    .unwrap();
    assert_eq!(cleaned.len(), scheduled_paths.len());
    assert!(duckdb_oracle_scheduled_file_paths(catalog_path).is_empty());
    for path in &scheduled_paths {
        assert!(
            !local_ducklake_file_path(&data_path, path).exists(),
            "scheduled inlined-delete source path should be removed after cleanup: {path}"
        );
    }
    assert!(active_path.exists(), "active compacted file should remain");

    let snapshot_ids = backend
        .snapshots()
        .await
        .unwrap()
        .into_iter()
        .filter(|snapshot| snapshot.snapshot_id.0 >= 3)
        .map(|snapshot| snapshot.snapshot_id)
        .collect::<Vec<_>>();
    assert_eq!(snapshot_ids.last().copied(), Some(compacted.snapshot));

    let mut rows = datafusion_numbers_sqllogic_rows(catalog_path, None, "latest").await;
    for snapshot_id in &snapshot_ids {
        rows.extend(
            datafusion_numbers_sqllogic_rows(
                catalog_path,
                Some(SnapshotSelector::Version(*snapshot_id)),
                &format!("v{}", snapshot_id.0),
            )
            .await,
        );
    }
    rows.extend(sqlite_active_delete_count_rows(catalog_path));
    rows.extend(sqlite_inlined_delete_count_rows(catalog_path, 1));
    rows.extend(sqlite_scheduled_file_count_rows(catalog_path));
    (rows, snapshot_ids)
}

async fn datafusion_truncate_expire_cleanup_numbers(
    catalog_path: &std::path::Path,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(Arc::clone(&backend), "main", "numbers", None)
        .await
        .unwrap();
    ctx.register_table("numbers", Arc::new(table)).unwrap();

    execute_delete_expect_count(&ctx, "DELETE FROM numbers", 3).await;

    let snapshots = backend.snapshots().await.unwrap();
    let latest_snapshot = snapshots.last().unwrap().snapshot_id;
    let expired_snapshot_ids = snapshots
        .iter()
        .filter_map(|snapshot| {
            (snapshot.snapshot_id.0 < latest_snapshot.0).then_some(snapshot.snapshot_id)
        })
        .collect::<Vec<_>>();
    let expired = backend
        .expire_snapshots(ExpireSnapshotsOptions::versions(
            expired_snapshot_ids.clone(),
        ))
        .await
        .unwrap();
    assert_eq!(
        expired
            .iter()
            .map(|snapshot| snapshot.snapshot_id)
            .collect::<Vec<_>>(),
        expired_snapshot_ids
    );

    let data_path = duckdb_oracle_catalog_data_path(catalog_path);
    let scheduled_paths = duckdb_oracle_scheduled_file_paths(catalog_path);
    assert!(
        !scheduled_paths.is_empty(),
        "truncate plus snapshot expiration should schedule obsolete files"
    );
    for path in &scheduled_paths {
        assert!(
            local_ducklake_file_path(&data_path, path).exists(),
            "scheduled truncated source path should exist before cleanup: {path}"
        );
    }

    let dry_run = cleanup_old_files(
        &ctx.state(),
        backend.as_ref(),
        CleanupOldFilesOptions::dry_run_all(),
    )
    .await
    .unwrap();
    assert_eq!(dry_run.len(), scheduled_paths.len());

    let cleaned = cleanup_old_files(
        &ctx.state(),
        backend.as_ref(),
        CleanupOldFilesOptions::cleanup_all(),
    )
    .await
    .unwrap();
    assert_eq!(cleaned.len(), scheduled_paths.len());
    assert!(duckdb_oracle_scheduled_file_paths(catalog_path).is_empty());
    for path in &scheduled_paths {
        assert!(
            !local_ducklake_file_path(&data_path, path).exists(),
            "scheduled truncated source path should be removed after cleanup: {path}"
        );
    }

    let batches = ctx
        .sql("SELECT COUNT(*) FROM numbers")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    record_batches_to_sqllogic_rows(&batches)
}

async fn datafusion_drop_table_expire_cleanup_numbers(
    catalog_path: &std::path::Path,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_information_schema(true));
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    register_ducklake_catalog(&ctx, "lake", Arc::clone(&backend))
        .await
        .unwrap();

    execute_delete_expect_count(&ctx, "DELETE FROM lake.main.numbers WHERE id = 2", 1).await;
    ducklake_sql(&ctx, "DROP TABLE lake.main.numbers")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let snapshots = backend.snapshots().await.unwrap();
    let latest_snapshot = snapshots.last().unwrap().snapshot_id;
    let expired_snapshot_ids = snapshots
        .iter()
        .filter_map(|snapshot| {
            (snapshot.snapshot_id.0 < latest_snapshot.0).then_some(snapshot.snapshot_id)
        })
        .collect::<Vec<_>>();
    let expired = backend
        .expire_snapshots(ExpireSnapshotsOptions::versions(
            expired_snapshot_ids.clone(),
        ))
        .await
        .unwrap();
    assert_eq!(
        expired
            .iter()
            .map(|snapshot| snapshot.snapshot_id)
            .collect::<Vec<_>>(),
        expired_snapshot_ids
    );

    let data_path = duckdb_oracle_catalog_data_path(catalog_path);
    let scheduled_paths = duckdb_oracle_scheduled_file_paths(catalog_path);
    assert_eq!(
        scheduled_paths.len(),
        2,
        "drop-table expiration should schedule the old data file and delete file"
    );
    for path in &scheduled_paths {
        assert!(
            local_ducklake_file_path(&data_path, path).exists(),
            "scheduled dropped-table path should exist before cleanup: {path}"
        );
    }

    let cleaned = cleanup_old_files(
        &ctx.state(),
        backend.as_ref(),
        CleanupOldFilesOptions::cleanup_all(),
    )
    .await
    .unwrap();
    assert_eq!(cleaned.len(), scheduled_paths.len());
    assert!(duckdb_oracle_scheduled_file_paths(catalog_path).is_empty());
    for path in &scheduled_paths {
        assert!(
            !local_ducklake_file_path(&data_path, path).exists(),
            "scheduled dropped-table path should be removed after cleanup: {path}"
        );
    }

    let refreshed =
        SessionContext::new_with_config(SessionConfig::new().with_information_schema(true));
    register_ducklake_catalog(
        &refreshed,
        "lake",
        Arc::new(SqliteCatalog::new(catalog_path)),
    )
    .await
    .unwrap();
    let mut rows = collect_sqllogic_rows(
        &refreshed,
        "SELECT COUNT(*) FROM information_schema.tables \
         WHERE table_catalog = 'lake' \
           AND table_schema = 'main' \
           AND table_name = 'numbers'",
    )
    .await;
    rows.extend(sqlite_drop_table_cleanup_metadata_rows(catalog_path));
    rows
}

fn duckdb_drop_table_cleanup_rows(fixture: &DuckDbFixture) -> Vec<Vec<String>> {
    let mut rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM information_schema.tables \
         WHERE table_catalog = 'lake' \
           AND table_schema = 'main' \
           AND table_name = 'numbers'",
    );
    rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_table",
    ));
    rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_data_file",
    ));
    rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_delete_file",
    ));
    rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_files_scheduled_for_deletion",
    ));
    rows
}

fn duckdb_oracle_scheduled_file_paths(catalog_path: &std::path::Path) -> Vec<String> {
    let conn = Connection::open(catalog_path).unwrap();
    let mut stmt = conn
        .prepare("SELECT path FROM ducklake_files_scheduled_for_deletion ORDER BY path")
        .unwrap();
    stmt.query_map([], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap()
}

fn duckdb_oracle_catalog_data_path(catalog_path: &std::path::Path) -> std::path::PathBuf {
    let conn = Connection::open(catalog_path).unwrap();
    let data_path = conn
        .query_row(
            "SELECT value FROM ducklake_metadata WHERE key = 'data_path' AND scope IS NULL",
            [],
            |row| row.get::<_, String>(0),
        )
        .unwrap();
    std::path::PathBuf::from(data_path)
}

type DuckDbOracleDataFilePathRow = (
    String,
    bool,
    i64,
    String,
    Option<String>,
    bool,
    i64,
    String,
    Option<String>,
    bool,
);

fn duckdb_oracle_data_file_path(
    catalog_path: &std::path::Path,
    data_file_id: DataFileId,
) -> std::path::PathBuf {
    let conn = Connection::open(catalog_path).unwrap();
    let data_path: String = conn
        .query_row(
            "SELECT value FROM ducklake_metadata WHERE key = 'data_path' AND scope IS NULL",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let (
        path,
        path_is_relative,
        table_id,
        table_name,
        table_path,
        table_path_is_relative,
        schema_id,
        schema_name,
        schema_path,
        schema_path_is_relative,
    ): DuckDbOracleDataFilePathRow = conn
        .query_row(
            "SELECT data.path, data.path_is_relative, \
                    tables.table_id, tables.table_name, tables.path, tables.path_is_relative, \
                    schemas.schema_id, schemas.schema_name, schemas.path, schemas.path_is_relative \
             FROM ducklake_data_file data \
             JOIN ducklake_table tables ON tables.table_id = data.table_id \
             JOIN ducklake_schema schemas ON schemas.schema_id = tables.schema_id \
             WHERE data.data_file_id = ?1",
            params![data_file_id.0],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                    row.get(6)?,
                    row.get(7)?,
                    row.get(8)?,
                    row.get(9)?,
                ))
            },
        )
        .unwrap();
    let metadata = CatalogMetadata {
        version: String::new(),
        data_path,
        encrypted: false,
        raw: Vec::<MetadataKv>::new(),
    };
    let schema = SchemaEntry {
        schema_id: SchemaId(schema_id),
        schema_uuid: String::new(),
        validity: Validity {
            begin: SnapshotId(0),
            end: None,
        },
        schema_path: vec![schema_name.clone()],
        schema_name,
        path: schema_path,
        path_is_relative: schema_path_is_relative,
        parent_schema_id: None,
    };
    let table = TableEntry {
        table_id: TableId(table_id),
        table_uuid: String::new(),
        validity: Validity {
            begin: SnapshotId(0),
            end: None,
        },
        schema_id: SchemaId(schema_id),
        table_name,
        path: table_path,
        path_is_relative: table_path_is_relative,
    };
    std::path::PathBuf::from(resolve_path(
        &path,
        path_is_relative,
        &metadata,
        &table,
        &schema,
    ))
}

fn local_ducklake_file_path(data_path: &std::path::Path, path: &str) -> std::path::PathBuf {
    let path = std::path::Path::new(path);
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        data_path.join(path)
    }
}

async fn datafusion_append_expire_and_compact_numbers_with_options(
    catalog_path: &std::path::Path,
) -> Vec<(i32, String)> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(Arc::clone(&backend), "main", "numbers", None)
        .await
        .unwrap();
    ctx.register_table("numbers", Arc::new(table)).unwrap();

    for (id, name) in [(4, "delta"), (5, "epsilon"), (6, "zeta")] {
        let inserted = ctx
            .sql(&format!("INSERT INTO numbers VALUES ({id}, '{name}')"))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let count = inserted[0]
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        assert_eq!(count.value(0), 1);
    }

    let snapshots = backend.snapshots().await.unwrap();
    let latest_snapshot = snapshots.last().unwrap().snapshot_id;
    let older_snapshots = snapshots
        .iter()
        .filter_map(|snapshot| {
            (snapshot.snapshot_id.0 < latest_snapshot.0).then_some(snapshot.snapshot_id)
        })
        .collect::<Vec<_>>();
    let expired = backend
        .expire_snapshots(ExpireSnapshotsOptions::versions(older_snapshots.clone()))
        .await
        .unwrap();
    assert_eq!(
        expired
            .iter()
            .map(|snapshot| snapshot.snapshot_id)
            .collect::<Vec<_>>(),
        older_snapshots
    );

    Connection::open(catalog_path)
        .unwrap()
        .execute(
            "UPDATE ducklake_data_file SET file_size_bytes = 100 WHERE end_snapshot IS NULL",
            [],
        )
        .unwrap();

    let result = merge_adjacent_files_with_options(
        &ctx.state(),
        backend.as_ref(),
        "main",
        "numbers",
        MergeAdjacentOptions {
            target_file_size_bytes: Some(150),
            ..MergeAdjacentOptions::default()
        },
    )
    .await
    .unwrap()
    .expect("DataFusion appends should create multiple active data files");
    assert_eq!(result.files_processed, 4);
    assert_eq!(result.files_created, 2);

    let compacted_plan = ducklake_storage::plan_table_scan(
        backend.as_ref(),
        "main",
        "numbers",
        SnapshotSelector::Latest,
    )
    .await
    .unwrap();
    assert_eq!(compacted_plan.snapshot, result.snapshot);
    let mut record_counts = compacted_plan
        .files
        .iter()
        .map(|file| file.data.record_count)
        .collect::<Vec<_>>();
    record_counts.sort();
    assert_eq!(record_counts, vec![2, 4]);

    datafusion_query_rows(catalog_path).await
}

async fn datafusion_append_and_compact_partial_numbers(
    catalog_path: &std::path::Path,
) -> (Vec<Vec<String>>, Vec<SnapshotId>) {
    datafusion_append_compact_partial_numbers(catalog_path, false).await
}

async fn datafusion_append_compact_cleanup_partial_numbers(
    catalog_path: &std::path::Path,
) -> (Vec<Vec<String>>, Vec<SnapshotId>) {
    datafusion_append_compact_partial_numbers(catalog_path, true).await
}

async fn datafusion_append_compact_partial_numbers(
    catalog_path: &std::path::Path,
    cleanup_after_compaction: bool,
) -> (Vec<Vec<String>>, Vec<SnapshotId>) {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(Arc::clone(&backend), "main", "numbers", None)
        .await
        .unwrap();
    ctx.register_table("numbers", Arc::new(table)).unwrap();

    for (id, name) in [(4, "delta"), (5, "epsilon")] {
        let inserted = ctx
            .sql(&format!("INSERT INTO numbers VALUES ({id}, '{name}')"))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let count = inserted[0]
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        assert_eq!(count.value(0), 1);
    }

    let source_plan = ducklake_storage::plan_table_scan(
        backend.as_ref(),
        "main",
        "numbers",
        SnapshotSelector::Latest,
    )
    .await
    .unwrap();
    assert_eq!(source_plan.files.len(), 3);
    let source_begin = source_plan
        .files
        .iter()
        .map(|file| file.data.validity.begin.0)
        .min()
        .unwrap();
    let source_partial_max = source_plan
        .files
        .iter()
        .map(|file| file.data.partial_max.unwrap_or(file.data.validity.begin).0)
        .max()
        .unwrap();

    let result = merge_adjacent_files(&ctx.state(), backend.as_ref(), "main", "numbers")
        .await
        .unwrap()
        .expect("DataFusion appends should create multiple active data files");
    assert_eq!(result.files_processed, 3);
    assert_eq!(result.files_created, 1);

    let compacted_plan = ducklake_storage::plan_table_scan(
        backend.as_ref(),
        "main",
        "numbers",
        SnapshotSelector::Latest,
    )
    .await
    .unwrap();
    assert_eq!(compacted_plan.snapshot, result.snapshot);
    assert_eq!(compacted_plan.files.len(), 1);
    let compacted_file = &compacted_plan.files[0].data;
    assert_eq!(compacted_file.record_count, 5);
    assert_eq!(compacted_file.validity.begin, SnapshotId(source_begin));
    assert_eq!(
        compacted_file.partial_max,
        Some(SnapshotId(source_partial_max))
    );

    if cleanup_after_compaction {
        let data_path = duckdb_oracle_catalog_data_path(catalog_path);
        let scheduled_paths = duckdb_oracle_scheduled_file_paths(catalog_path);
        assert_eq!(
            scheduled_paths.len(),
            3,
            "partial merge-adjacent compaction should schedule all source files"
        );
        for path in &scheduled_paths {
            assert!(
                local_ducklake_file_path(&data_path, path).exists(),
                "scheduled partial source path should exist before cleanup: {path}"
            );
        }
        let active_path = duckdb_oracle_data_file_path(catalog_path, compacted_file.data_file_id);
        assert!(active_path.exists(), "active partial file should exist");

        let dry_run = cleanup_old_files(
            &ctx.state(),
            backend.as_ref(),
            CleanupOldFilesOptions::dry_run_all(),
        )
        .await
        .unwrap();
        assert_eq!(dry_run.len(), scheduled_paths.len());

        let cleaned = cleanup_old_files(
            &ctx.state(),
            backend.as_ref(),
            CleanupOldFilesOptions::cleanup_all(),
        )
        .await
        .unwrap();
        assert_eq!(cleaned.len(), scheduled_paths.len());
        assert!(duckdb_oracle_scheduled_file_paths(catalog_path).is_empty());
        for path in &scheduled_paths {
            assert!(
                !local_ducklake_file_path(&data_path, path).exists(),
                "scheduled partial source path should be removed after cleanup: {path}"
            );
        }
        assert!(active_path.exists(), "active partial file should remain");
    }

    let mut rows = datafusion_numbers_sqllogic_rows(catalog_path, None, "latest").await;
    let snapshot_ids = backend
        .snapshots()
        .await
        .unwrap()
        .into_iter()
        .filter(|snapshot| snapshot.snapshot_id.0 >= source_begin)
        .map(|snapshot| snapshot.snapshot_id)
        .collect::<Vec<_>>();
    assert_eq!(snapshot_ids.last().copied(), Some(result.snapshot));
    for snapshot_id in &snapshot_ids {
        rows.extend(
            datafusion_numbers_sqllogic_rows(
                catalog_path,
                Some(SnapshotSelector::Version(*snapshot_id)),
                &format!("v{}", snapshot_id.0),
            )
            .await,
        );
    }
    (rows, snapshot_ids)
}

async fn datafusion_compact_delete_and_rewrite_partial_numbers(
    catalog_path: &std::path::Path,
) -> (Vec<Vec<String>>, Vec<SnapshotId>) {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(Arc::clone(&backend), "main", "numbers", None)
        .await
        .unwrap();
    ctx.register_table("numbers", Arc::new(table)).unwrap();

    for (id, name) in [(4, "delta"), (5, "epsilon")] {
        let inserted = ctx
            .sql(&format!("INSERT INTO numbers VALUES ({id}, '{name}')"))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let count = inserted[0]
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        assert_eq!(count.value(0), 1);
    }

    let source_plan = ducklake_storage::plan_table_scan(
        backend.as_ref(),
        "main",
        "numbers",
        SnapshotSelector::Latest,
    )
    .await
    .unwrap();
    let source_begin = source_plan
        .files
        .iter()
        .map(|file| file.data.validity.begin.0)
        .min()
        .unwrap();

    let compacted = merge_adjacent_files(&ctx.state(), backend.as_ref(), "main", "numbers")
        .await
        .unwrap()
        .expect("DataFusion appends should create a retained-history partial file");
    assert_eq!(compacted.files_processed, 3);
    assert_eq!(compacted.files_created, 1);

    let compacted_plan = ducklake_storage::plan_table_scan(
        backend.as_ref(),
        "main",
        "numbers",
        SnapshotSelector::Latest,
    )
    .await
    .unwrap();
    assert_eq!(compacted_plan.snapshot, compacted.snapshot);
    assert_eq!(compacted_plan.files.len(), 1);
    let compacted_file = &compacted_plan.files[0].data;
    assert_eq!(compacted_file.record_count, 5);
    assert_eq!(compacted_file.validity.begin, SnapshotId(source_begin));
    assert!(compacted_file.partial_max.is_some());

    execute_delete_expect_count(&ctx, "DELETE FROM numbers WHERE id = 5", 1).await;
    assert_eq!(
        sqlite_active_delete_count_rows(catalog_path),
        vec![vec!["1".to_string()]]
    );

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
    .expect("delete-bearing partial file should be rewritten");
    assert_eq!(rewritten.files_processed, 1);
    assert_eq!(rewritten.files_created, 1);

    let rewritten_plan = ducklake_storage::plan_table_scan(
        backend.as_ref(),
        "main",
        "numbers",
        SnapshotSelector::Latest,
    )
    .await
    .unwrap();
    assert_eq!(rewritten_plan.snapshot, rewritten.snapshot);
    assert_eq!(rewritten_plan.files.len(), 1);
    let rewritten_file = &rewritten_plan.files[0].data;
    assert_eq!(rewritten_file.validity.begin, rewritten.snapshot);
    assert_eq!(rewritten_file.partial_max, None);
    assert_eq!(rewritten_file.record_count, 4);
    assert_eq!(
        sqlite_active_delete_count_rows(catalog_path),
        vec![vec!["0".to_string()]]
    );

    let snapshot_ids = backend
        .snapshots()
        .await
        .unwrap()
        .into_iter()
        .filter(|snapshot| snapshot.snapshot_id.0 >= source_begin)
        .map(|snapshot| snapshot.snapshot_id)
        .collect::<Vec<_>>();
    assert_eq!(snapshot_ids.last().copied(), Some(rewritten.snapshot));

    let mut rows = datafusion_numbers_sqllogic_rows(catalog_path, None, "latest").await;
    for snapshot_id in &snapshot_ids {
        rows.extend(
            datafusion_numbers_sqllogic_rows(
                catalog_path,
                Some(SnapshotSelector::Version(*snapshot_id)),
                &format!("v{}", snapshot_id.0),
            )
            .await,
        );
    }
    rows.extend(sqlite_active_delete_count_rows(catalog_path));
    rows.extend(sqlite_active_data_count_rows(catalog_path));
    rows.extend(sqlite_latest_snapshot_active_data_count_rows(catalog_path));
    rows.extend(sqlite_data_file_window_rows(catalog_path));
    (rows, snapshot_ids)
}

async fn datafusion_partial_rewrite_expire_cleanup_numbers(
    catalog_path: &std::path::Path,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(Arc::clone(&backend), "main", "numbers", None)
        .await
        .unwrap();
    ctx.register_table("numbers", Arc::new(table)).unwrap();

    for (id, name) in [(4, "delta"), (5, "epsilon")] {
        execute_insert_expect_count(
            &ctx,
            &format!("INSERT INTO numbers VALUES ({id}, '{name}')"),
            1,
        )
        .await;
    }

    let source_plan = ducklake_storage::plan_table_scan(
        backend.as_ref(),
        "main",
        "numbers",
        SnapshotSelector::Latest,
    )
    .await
    .unwrap();
    let source_partial_max = source_plan
        .files
        .iter()
        .map(|file| file.data.partial_max.unwrap_or(file.data.validity.begin).0)
        .max()
        .unwrap();

    let compacted = merge_adjacent_files(&ctx.state(), backend.as_ref(), "main", "numbers")
        .await
        .unwrap()
        .expect("DataFusion appends should create a retained-history partial file");
    assert_eq!(compacted.files_processed, 3);
    assert_eq!(compacted.files_created, 1);

    let compacted_plan = ducklake_storage::plan_table_scan(
        backend.as_ref(),
        "main",
        "numbers",
        SnapshotSelector::Latest,
    )
    .await
    .unwrap();
    assert_eq!(compacted_plan.files.len(), 1);
    assert_eq!(
        compacted_plan.files[0].data.partial_max,
        Some(SnapshotId(source_partial_max))
    );
    let partial_path =
        duckdb_oracle_data_file_path(catalog_path, compacted_plan.files[0].data.data_file_id);
    assert!(partial_path.exists(), "active partial file should exist");

    let data_path = duckdb_oracle_catalog_data_path(catalog_path);
    let compacted_source_paths = duckdb_oracle_scheduled_file_paths(catalog_path);
    assert_eq!(compacted_source_paths.len(), 3);
    let cleaned = cleanup_old_files(
        &ctx.state(),
        backend.as_ref(),
        CleanupOldFilesOptions::cleanup_all(),
    )
    .await
    .unwrap();
    assert_eq!(cleaned.len(), compacted_source_paths.len());
    assert!(duckdb_oracle_scheduled_file_paths(catalog_path).is_empty());
    for path in &compacted_source_paths {
        assert!(
            !local_ducklake_file_path(&data_path, path).exists(),
            "compacted partial source path should be removed after cleanup: {path}"
        );
    }
    assert!(partial_path.exists(), "active partial file should remain");

    execute_delete_expect_count(&ctx, "DELETE FROM numbers WHERE id = 5", 1).await;
    assert_eq!(
        sqlite_active_delete_count_rows(catalog_path),
        vec![vec!["1".to_string()]]
    );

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
    .expect("delete-bearing partial file should be rewritten");
    assert_eq!(rewritten.files_processed, 1);
    assert_eq!(rewritten.files_created, 1);
    assert_eq!(duckdb_oracle_scheduled_file_paths(catalog_path).len(), 0);

    let snapshots = backend.snapshots().await.unwrap();
    let expired_snapshot_ids = snapshots
        .iter()
        .filter_map(|snapshot| {
            (snapshot.snapshot_id.0 < rewritten.snapshot.0).then_some(snapshot.snapshot_id)
        })
        .collect::<Vec<_>>();
    let expired = backend
        .expire_snapshots(ExpireSnapshotsOptions::versions(
            expired_snapshot_ids.clone(),
        ))
        .await
        .unwrap();
    assert_eq!(
        expired
            .iter()
            .map(|snapshot| snapshot.snapshot_id)
            .collect::<Vec<_>>(),
        expired_snapshot_ids
    );

    let scheduled_paths = duckdb_oracle_scheduled_file_paths(catalog_path);
    assert_eq!(
        scheduled_paths.len(),
        2,
        "partial rewrite expiration should schedule the old partial file and delete file"
    );
    for path in &scheduled_paths {
        assert!(
            local_ducklake_file_path(&data_path, path).exists(),
            "scheduled partial rewrite path should exist before cleanup: {path}"
        );
    }

    let cleaned = cleanup_old_files(
        &ctx.state(),
        backend.as_ref(),
        CleanupOldFilesOptions::cleanup_all(),
    )
    .await
    .unwrap();
    assert_eq!(cleaned.len(), scheduled_paths.len());
    assert!(duckdb_oracle_scheduled_file_paths(catalog_path).is_empty());
    for path in &scheduled_paths {
        assert!(
            !local_ducklake_file_path(&data_path, path).exists(),
            "scheduled partial rewrite path should be removed after cleanup: {path}"
        );
    }

    let mut rows = datafusion_numbers_sqllogic_rows(catalog_path, None, "latest").await;
    rows.extend(sqlite_active_delete_count_rows(catalog_path));
    rows.extend(sqlite_active_data_count_rows(catalog_path));
    rows.extend(sqlite_scheduled_file_count_rows(catalog_path));
    rows.extend(sqlite_data_file_window_rows(catalog_path));
    rows
}

async fn datafusion_delete_all_and_rewrite_numbers(
    catalog_path: &std::path::Path,
) -> (Vec<Vec<String>>, Vec<SnapshotId>) {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(Arc::clone(&backend), "main", "numbers", None)
        .await
        .unwrap();
    ctx.register_table("numbers", Arc::new(table)).unwrap();

    execute_insert_expect_count(&ctx, "INSERT INTO numbers VALUES (4, 'delta')", 1).await;
    execute_delete_expect_count(&ctx, "DELETE FROM numbers WHERE id = 4", 1).await;
    assert_eq!(
        sqlite_active_delete_count_rows(catalog_path),
        vec![vec!["1".to_string()]]
    );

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
    .expect("fully deleted file should be rewritten without replacement output");
    assert_eq!(rewritten.files_processed, 1);
    assert_eq!(rewritten.files_created, 0);

    let snapshot_ids = backend
        .snapshots()
        .await
        .unwrap()
        .into_iter()
        .filter(|snapshot| snapshot.snapshot_id.0 >= 1)
        .map(|snapshot| snapshot.snapshot_id)
        .collect::<Vec<_>>();
    assert_eq!(snapshot_ids.last().copied(), Some(rewritten.snapshot));

    let mut rows = datafusion_numbers_sqllogic_rows(catalog_path, None, "latest").await;
    for snapshot_id in &snapshot_ids {
        rows.extend(
            datafusion_numbers_sqllogic_rows(
                catalog_path,
                Some(SnapshotSelector::Version(*snapshot_id)),
                &format!("v{}", snapshot_id.0),
            )
            .await,
        );
    }
    rows.extend(sqlite_active_delete_count_rows(catalog_path));
    rows.extend(sqlite_active_data_count_rows(catalog_path));
    rows.extend(sqlite_latest_snapshot_active_data_count_rows(catalog_path));
    rows.extend(sqlite_scheduled_file_count_rows(catalog_path));
    rows.extend(sqlite_data_file_window_rows(catalog_path));
    (rows, snapshot_ids)
}

async fn datafusion_rewrite_fully_deleted_file_expire_cleanup_numbers(
    catalog_path: &std::path::Path,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(Arc::clone(&backend), "main", "numbers", None)
        .await
        .unwrap();
    ctx.register_table("numbers", Arc::new(table)).unwrap();

    execute_insert_expect_count(&ctx, "INSERT INTO numbers VALUES (4, 'delta')", 1).await;
    execute_delete_expect_count(&ctx, "DELETE FROM numbers WHERE id = 4", 1).await;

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
    .expect("fully deleted file should be rewritten without replacement output");
    assert_eq!(rewritten.files_processed, 1);
    assert_eq!(rewritten.files_created, 0);

    let snapshots = backend.snapshots().await.unwrap();
    let expired_snapshot_ids = snapshots
        .iter()
        .filter_map(|snapshot| {
            (snapshot.snapshot_id.0 < rewritten.snapshot.0).then_some(snapshot.snapshot_id)
        })
        .collect::<Vec<_>>();
    let expired = backend
        .expire_snapshots(ExpireSnapshotsOptions::versions(
            expired_snapshot_ids.clone(),
        ))
        .await
        .unwrap();
    assert_eq!(
        expired
            .iter()
            .map(|snapshot| snapshot.snapshot_id)
            .collect::<Vec<_>>(),
        expired_snapshot_ids
    );

    let data_path = duckdb_oracle_catalog_data_path(catalog_path);
    let scheduled_paths = duckdb_oracle_scheduled_file_paths(catalog_path);
    assert_eq!(
        scheduled_paths.len(),
        2,
        "fully deleted rewrite expiration should schedule the rewritten source data and delete files"
    );
    for path in &scheduled_paths {
        assert!(
            local_ducklake_file_path(&data_path, path).exists(),
            "scheduled fully deleted rewrite path should exist before cleanup: {path}"
        );
    }

    let cleaned = cleanup_old_files(
        &ctx.state(),
        backend.as_ref(),
        CleanupOldFilesOptions::cleanup_all(),
    )
    .await
    .unwrap();
    assert_eq!(cleaned.len(), scheduled_paths.len());
    assert!(duckdb_oracle_scheduled_file_paths(catalog_path).is_empty());
    for path in &scheduled_paths {
        assert!(
            !local_ducklake_file_path(&data_path, path).exists(),
            "scheduled fully deleted rewrite path should be removed after cleanup: {path}"
        );
    }

    let mut rows = datafusion_numbers_sqllogic_rows(catalog_path, None, "latest").await;
    rows.extend(sqlite_active_delete_count_rows(catalog_path));
    rows.extend(sqlite_active_data_count_rows(catalog_path));
    rows.extend(sqlite_scheduled_file_count_rows(catalog_path));
    rows.extend(sqlite_data_file_window_rows(catalog_path));
    rows
}

async fn datafusion_numbers_sqllogic_rows(
    catalog_path: &std::path::Path,
    selector: Option<SnapshotSelector>,
    label: &str,
) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "numbers", selector)
        .await
        .unwrap();
    ctx.register_table("numbers", Arc::new(table)).unwrap();
    let batches = ctx
        .sql(&format!(
            "SELECT '{label}' AS snapshot_label, id, name FROM numbers ORDER BY id"
        ))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    record_batches_to_sqllogic_rows(&batches)
}

fn duckdb_partial_merge_adjacent_rows(
    fixture: &DuckDbFixture,
    snapshot_ids: &[SnapshotId],
) -> Vec<Vec<String>> {
    let mut rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT 'latest' AS snapshot_label, id, name FROM lake.numbers ORDER BY id",
    );
    for snapshot_id in snapshot_ids {
        rows.extend(fixture.duckdb_query_sqllogic_rows(&format!(
            "SELECT 'v{}' AS snapshot_label, id, name \
             FROM lake.numbers AT (VERSION => {}) ORDER BY id",
            snapshot_id.0, snapshot_id.0
        )));
    }
    rows
}

fn duckdb_delete_file_merge_cleanup_rows(
    fixture: &DuckDbFixture,
    snapshot_ids: &[SnapshotId],
) -> Vec<Vec<String>> {
    let mut rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT 'latest' AS snapshot_label, id, name FROM lake.numbers ORDER BY id",
    );
    for snapshot_id in snapshot_ids {
        rows.extend(fixture.duckdb_query_sqllogic_rows(&format!(
            "SELECT 'v{}' AS snapshot_label, id, name \
             FROM lake.numbers AT (VERSION => {}) ORDER BY id",
            snapshot_id.0, snapshot_id.0
        )));
    }
    rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_delete_file WHERE end_snapshot IS NULL",
    ));
    rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_data_file WHERE end_snapshot IS NULL",
    ));
    rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_files_scheduled_for_deletion",
    ));
    rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT begin_snapshot, end_snapshot \
         FROM __ducklake_metadata_lake.ducklake_data_file ORDER BY 1, 2",
    ));
    rows
}

fn duckdb_inlined_delete_merge_cleanup_rows(
    fixture: &DuckDbFixture,
    snapshot_ids: &[SnapshotId],
) -> Vec<Vec<String>> {
    let mut rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT 'latest' AS snapshot_label, id, name FROM lake.numbers ORDER BY id",
    );
    for snapshot_id in snapshot_ids {
        rows.extend(fixture.duckdb_query_sqllogic_rows(&format!(
            "SELECT 'v{}' AS snapshot_label, id, name \
             FROM lake.numbers AT (VERSION => {}) ORDER BY id",
            snapshot_id.0, snapshot_id.0
        )));
    }
    rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_delete_file WHERE end_snapshot IS NULL",
    ));
    rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_inlined_delete_1",
    ));
    rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_files_scheduled_for_deletion",
    ));
    rows
}

fn duckdb_partial_rewrite_data_files_rows(
    fixture: &DuckDbFixture,
    snapshot_ids: &[SnapshotId],
) -> Vec<Vec<String>> {
    let mut rows = duckdb_partial_merge_adjacent_rows(fixture, snapshot_ids);
    rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_delete_file WHERE end_snapshot IS NULL",
    ));
    rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_data_file WHERE end_snapshot IS NULL",
    ));
    rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_data_file \
         WHERE begin_snapshot = (SELECT MAX(snapshot_id) FROM __ducklake_metadata_lake.ducklake_snapshot) \
           AND end_snapshot IS NULL",
    ));
    rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT begin_snapshot, end_snapshot \
         FROM __ducklake_metadata_lake.ducklake_data_file ORDER BY 1, 2",
    ));
    rows
}

fn duckdb_partial_rewrite_cleanup_rows(fixture: &DuckDbFixture) -> Vec<Vec<String>> {
    let mut rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT 'latest' AS snapshot_label, id, name FROM lake.numbers ORDER BY id",
    );
    rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_delete_file WHERE end_snapshot IS NULL",
    ));
    rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_data_file WHERE end_snapshot IS NULL",
    ));
    rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_files_scheduled_for_deletion",
    ));
    rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT begin_snapshot, end_snapshot \
         FROM __ducklake_metadata_lake.ducklake_data_file ORDER BY 1, 2",
    ));
    rows
}

fn duckdb_fully_deleted_rewrite_data_files_rows(
    fixture: &DuckDbFixture,
    snapshot_ids: &[SnapshotId],
) -> Vec<Vec<String>> {
    let mut rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT 'latest' AS snapshot_label, id, name FROM lake.numbers ORDER BY id",
    );
    for snapshot_id in snapshot_ids {
        rows.extend(fixture.duckdb_query_sqllogic_rows(&format!(
            "SELECT 'v{}' AS snapshot_label, id, name \
             FROM lake.numbers AT (VERSION => {}) ORDER BY id",
            snapshot_id.0, snapshot_id.0
        )));
    }
    rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_delete_file WHERE end_snapshot IS NULL",
    ));
    rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_data_file WHERE end_snapshot IS NULL",
    ));
    rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_data_file \
         WHERE begin_snapshot = (SELECT MAX(snapshot_id) FROM __ducklake_metadata_lake.ducklake_snapshot) \
           AND end_snapshot IS NULL",
    ));
    rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_files_scheduled_for_deletion",
    ));
    rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT begin_snapshot, end_snapshot \
         FROM __ducklake_metadata_lake.ducklake_data_file ORDER BY 1, 2",
    ));
    rows
}

fn duckdb_fully_deleted_rewrite_cleanup_rows(fixture: &DuckDbFixture) -> Vec<Vec<String>> {
    let mut rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT 'latest' AS snapshot_label, id, name FROM lake.numbers ORDER BY id",
    );
    rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_delete_file WHERE end_snapshot IS NULL",
    ));
    rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_data_file WHERE end_snapshot IS NULL",
    ));
    rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_files_scheduled_for_deletion",
    ));
    rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT begin_snapshot, end_snapshot \
         FROM __ducklake_metadata_lake.ducklake_data_file ORDER BY 1, 2",
    ));
    rows
}

fn duckdb_partitioned_rewrite_expire_merge_cleanup_rows(
    fixture: &DuckDbFixture,
) -> Vec<Vec<String>> {
    let mut rows = fixture.duckdb_query_sqllogic_rows(
        "SELECT part_key, id, value FROM lake.partitioned ORDER BY part_key, id, value",
    );
    rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_delete_file WHERE end_snapshot IS NULL",
    ));
    rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_data_file WHERE end_snapshot IS NULL",
    ));
    rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_files_scheduled_for_deletion",
    ));
    rows.extend(fixture.duckdb_query_sqllogic_rows(
        "SELECT partition_id, partition_value \
         FROM __ducklake_metadata_lake.ducklake_data_file \
         JOIN __ducklake_metadata_lake.ducklake_file_partition_value USING (data_file_id) \
         WHERE end_snapshot IS NULL \
         ORDER BY partition_value",
    ));
    rows
}

async fn datafusion_delete_number(catalog_path: &std::path::Path) -> Vec<(i32, String)> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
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
    let count = deleted[0]
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    assert_eq!(count.value(0), 1);

    datafusion_query_rows(catalog_path).await
}

async fn datafusion_update_number(catalog_path: &std::path::Path) -> Vec<(i32, String)> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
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
    let count = updated[0]
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    assert_eq!(count.value(0), 1);

    datafusion_query_rows(catalog_path).await
}

async fn datafusion_update_number_expressions(
    catalog_path: &std::path::Path,
) -> Vec<(i32, String)> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "numbers", None)
        .await
        .unwrap();
    ctx.register_table("numbers", Arc::new(table)).unwrap();

    let updated = ctx
        .sql("UPDATE numbers SET id = id + 10, name = name || '-x' WHERE id IN (1, 3)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let count = updated[0]
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    assert_eq!(count.value(0), 2);

    datafusion_query_rows(catalog_path).await
}

async fn datafusion_delete_after_existing_delete(
    catalog_path: &std::path::Path,
) -> Vec<(i32, String)> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "numbers", None)
        .await
        .unwrap();
    ctx.register_table("numbers", Arc::new(table)).unwrap();

    let deleted = ctx
        .sql("DELETE FROM numbers WHERE id = 3")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let count = deleted[0]
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    assert_eq!(count.value(0), 1);

    datafusion_query_rows(catalog_path).await
}

async fn datafusion_update_after_existing_delete(
    catalog_path: &std::path::Path,
) -> Vec<(i32, String)> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "numbers", None)
        .await
        .unwrap();
    ctx.register_table("numbers", Arc::new(table)).unwrap();

    let updated = ctx
        .sql("UPDATE numbers SET name = 'GAMMA' WHERE id = 3")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let count = updated[0]
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    assert_eq!(count.value(0), 1);

    datafusion_query_rows(catalog_path).await
}

async fn datafusion_delete_partial_row(catalog_path: &std::path::Path) -> Vec<i32> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "partial", None)
        .await
        .unwrap();
    ctx.register_table("partial", Arc::new(table)).unwrap();

    let deleted = ctx
        .sql("DELETE FROM partial WHERE i = 2")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let count = deleted[0]
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    assert_eq!(count.value(0), 1);

    datafusion_query_partial_rows(catalog_path, None).await
}

async fn datafusion_truncate_partial_file(
    catalog_path: &std::path::Path,
) -> (Vec<i32>, Vec<i32>, i64) {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let before_snapshot = backend
        .snapshots()
        .await
        .unwrap()
        .last()
        .unwrap()
        .snapshot_id;
    let table = DuckLakeTable::try_new(backend, "main", "partial", None)
        .await
        .unwrap();
    ctx.register_table("partial", Arc::new(table)).unwrap();

    execute_delete_expect_count(&ctx, "DELETE FROM partial", 3).await;
    execute_delete_expect_count(&ctx, "DELETE FROM partial", 0).await;

    let latest_rows = datafusion_query_partial_rows(catalog_path, None).await;
    let before_rows = datafusion_query_partial_rows(
        catalog_path,
        Some(SnapshotSelector::Version(before_snapshot)),
    )
    .await;
    (latest_rows, before_rows, before_snapshot.0)
}

async fn datafusion_update_partial_row(catalog_path: &std::path::Path) -> Vec<i32> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "partial", None)
        .await
        .unwrap();
    ctx.register_table("partial", Arc::new(table)).unwrap();

    let updated = ctx
        .sql("UPDATE partial SET i = 20 WHERE i = 2")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let count = updated[0]
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    assert_eq!(count.value(0), 1);

    datafusion_query_partial_rows(catalog_path, None).await
}

async fn datafusion_delete_dv_row(catalog_path: &std::path::Path) -> Vec<(i32, String)> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "dv", None)
        .await
        .unwrap();
    ctx.register_table("dv", Arc::new(table)).unwrap();

    let deleted = ctx
        .sql("DELETE FROM dv WHERE id = 3")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let count = deleted[0]
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    assert_eq!(count.value(0), 1);

    datafusion_query_dv_rows(catalog_path).await
}

async fn datafusion_update_dv_row(catalog_path: &std::path::Path) -> Vec<(i32, String)> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "dv", None)
        .await
        .unwrap();
    ctx.register_table("dv", Arc::new(table)).unwrap();

    let updated = ctx
        .sql("UPDATE dv SET name = 'GAMMA' WHERE id = 3")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let count = updated[0]
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    assert_eq!(count.value(0), 1);

    datafusion_query_dv_rows(catalog_path).await
}

async fn datafusion_query_dv_rows(catalog_path: &std::path::Path) -> Vec<(i32, String)> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "dv", None)
        .await
        .unwrap();
    ctx.register_table("dv", Arc::new(table)).unwrap();

    let batches = ctx
        .sql("SELECT id, name FROM dv ORDER BY id")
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

async fn datafusion_query_del_evo_rows(catalog_path: &std::path::Path) -> Vec<(i32, String)> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "del_evo", None)
        .await
        .unwrap();
    ctx.register_table("del_evo", Arc::new(table)).unwrap();

    let batches = ctx
        .sql("SELECT ident, note FROM del_evo ORDER BY ident")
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
        let notes = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((ids.value(row), notes.value(row).to_string()));
        }
    }
    rows
}

async fn datafusion_query_evolved_rows(catalog_path: &std::path::Path) -> Vec<(i32, String)> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "evolved", None)
        .await
        .unwrap();
    ctx.register_table("evolved", Arc::new(table)).unwrap();

    let batches = ctx
        .sql("SELECT ident, note FROM evolved ORDER BY ident")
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
        let notes = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((ids.value(row), notes.value(row).to_string()));
        }
    }
    rows
}

async fn datafusion_query_partial_evo_rows(catalog_path: &std::path::Path) -> Vec<(i32, String)> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "partial_evo", None)
        .await
        .unwrap();
    ctx.register_table("partial_evo", Arc::new(table)).unwrap();

    let batches = ctx
        .sql("SELECT ident, note FROM partial_evo ORDER BY ident")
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
        let notes = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((ids.value(row), notes.value(row).to_string()));
        }
    }
    rows
}

async fn datafusion_query_promoted_rows(catalog_path: &std::path::Path) -> Vec<i64> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "promoted", None)
        .await
        .unwrap();
    ctx.register_table("promoted", Arc::new(table)).unwrap();

    let batches = ctx
        .sql("SELECT id FROM promoted ORDER BY id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    batches
        .into_iter()
        .flat_map(|batch| {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            ids.values().to_vec()
        })
        .collect()
}

async fn datafusion_query_promotion_matrix_rows(
    catalog_path: &std::path::Path,
) -> Vec<PromotionMatrixRow> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "promotion_matrix", None)
        .await
        .unwrap();
    ctx.register_table("promotion_matrix", Arc::new(table))
        .unwrap();

    let query = promotion_matrix_query("promotion_matrix");
    let batches = ctx.sql(&query).await.unwrap().collect().await.unwrap();
    let mut rows = Vec::new();
    for batch in batches {
        let int_columns = (0..12)
            .map(|idx| {
                batch
                    .column(idx)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
            })
            .collect::<Vec<_>>();
        let floats = batch
            .column(12)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            let mut ints = [0i64; 12];
            for (idx, values) in int_columns.iter().enumerate() {
                ints[idx] = values.value(row);
            }
            rows.push(PromotionMatrixRow {
                ints,
                float: floats.value(row),
            });
        }
    }
    rows
}

async fn datafusion_query_illegal_mismatch_error(catalog_path: &std::path::Path) -> String {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "illegal_mismatch", None)
        .await
        .unwrap();
    ctx.register_table("illegal_mismatch", Arc::new(table))
        .unwrap();

    match ctx.sql("SELECT id FROM illegal_mismatch").await {
        Ok(frame) => frame.collect().await.unwrap_err().to_string(),
        Err(err) => err.to_string(),
    }
}

async fn datafusion_query_external_mapped_rows(
    catalog_path: &std::path::Path,
) -> Vec<(i32, String)> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "external_mapped", None)
        .await
        .unwrap();
    ctx.register_table("external_mapped", Arc::new(table))
        .unwrap();

    let batches = ctx
        .sql("SELECT ident, label FROM external_mapped ORDER BY ident")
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
        let labels = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((ids.value(row), labels.value(row).to_string()));
        }
    }
    rows
}

async fn datafusion_query_external_nested_struct_rows(
    catalog_path: &std::path::Path,
) -> Vec<(i32, i32, i32)> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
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

async fn datafusion_query_external_nested_list_rows(
    catalog_path: &std::path::Path,
) -> Vec<(i32, i32, i32)> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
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

async fn datafusion_query_external_nested_map_rows(
    catalog_path: &std::path::Path,
) -> Vec<(i32, String, i32, i32)> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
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

async fn datafusion_query_nested_rows(catalog_path: &std::path::Path) -> Vec<(i32, i32)> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "nested", None)
        .await
        .unwrap();
    ctx.register_table("nested", Arc::new(table)).unwrap();

    let batches = ctx
        .sql("SELECT s FROM nested")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in batches {
        let structs = batch
            .column(0)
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
            .column_by_name("b")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((renamed.value(row), added.value(row)));
        }
    }
    rows.sort_by_key(|row| row.0);
    rows
}

async fn datafusion_query_list_rows(catalog_path: &std::path::Path) -> Vec<(i32, i32)> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "listed", None)
        .await
        .unwrap();
    ctx.register_table("listed", Arc::new(table)).unwrap();

    let batches = ctx
        .sql("SELECT items FROM listed")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in batches {
        let lists = batch
            .column(0)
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
                rows.push((renamed.value(item), added.value(item)));
            }
        }
    }
    rows.sort_by_key(|row| row.0);
    rows
}

async fn datafusion_query_map_rows(catalog_path: &std::path::Path) -> Vec<(String, i32, i32)> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "mapped", None)
        .await
        .unwrap();
    ctx.register_table("mapped", Arc::new(table)).unwrap();

    let batches = ctx
        .sql("SELECT attrs FROM mapped")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in batches {
        let maps = batch.column(0).as_any().downcast_ref::<MapArray>().unwrap();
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
        for row in 0..keys.len() {
            rows.push((
                keys.value(row).to_string(),
                renamed.value(row),
                added.value(row),
            ));
        }
    }
    rows.sort_by(|left, right| left.0.cmp(&right.0));
    rows
}

async fn datafusion_query_inlined_nested_struct_rows(
    catalog_path: &std::path::Path,
) -> Vec<(i32, i32, String)> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "inline_nested", None)
        .await
        .unwrap();
    ctx.register_table("inline_nested", Arc::new(table))
        .unwrap();

    let batches = ctx
        .sql("SELECT id, s FROM inline_nested")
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
        let b = structs
            .column_by_name("b")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((ids.value(row), a.value(row), b.value(row).to_string()));
        }
    }
    rows.sort_by_key(|row| row.0);
    rows
}

async fn datafusion_query_inlined_nested_list_rows(
    catalog_path: &std::path::Path,
) -> Vec<(i32, i32)> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "inline_nested", None)
        .await
        .unwrap();
    ctx.register_table("inline_nested", Arc::new(table))
        .unwrap();

    let batches = ctx
        .sql("SELECT id, xs FROM inline_nested")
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

async fn datafusion_query_inlined_nested_map_rows(
    catalog_path: &std::path::Path,
) -> Vec<(i32, String, i32)> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "inline_nested", None)
        .await
        .unwrap();
    ctx.register_table("inline_nested", Arc::new(table))
        .unwrap();

    let batches = ctx
        .sql("SELECT id, attrs FROM inline_nested")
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
        let values = maps.values().as_any().downcast_ref::<Int32Array>().unwrap();
        for row in 0..maps.len() {
            let start = maps.offsets()[row] as usize;
            let end = maps.offsets()[row + 1] as usize;
            for item in start..end {
                rows.push((
                    ids.value(row),
                    keys.value(item).to_string(),
                    values.value(item),
                ));
            }
        }
    }
    rows.sort();
    rows
}

async fn datafusion_query_partial_rows(
    catalog_path: &std::path::Path,
    selector: Option<SnapshotSelector>,
) -> Vec<i32> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "partial", selector)
        .await
        .unwrap();
    ctx.register_table("partial", Arc::new(table)).unwrap();

    let batches = ctx
        .sql("SELECT i FROM partial ORDER BY i")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    batches
        .into_iter()
        .flat_map(|batch| {
            let values = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            values.values().to_vec()
        })
        .collect()
}

async fn datafusion_query_partial_delete_rows(
    catalog_path: &std::path::Path,
    selector: Option<SnapshotSelector>,
) -> Vec<i32> {
    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", "partial_delete", selector)
        .await
        .unwrap();
    ctx.register_table("partial_delete", Arc::new(table))
        .unwrap();

    let batches = ctx
        .sql("SELECT i FROM partial_delete ORDER BY i")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    batches
        .into_iter()
        .flat_map(|batch| {
            let values = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            values.values().to_vec()
        })
        .collect()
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

fn parse_i64_rows(output: &str) -> Vec<i64> {
    output
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| line.parse().unwrap())
        .collect()
}

fn parse_i32_rows(output: &str) -> Vec<i32> {
    output
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| line.parse().unwrap())
        .collect()
}

#[derive(Debug, Clone, PartialEq)]
struct PromotionMatrixRow {
    ints: [i64; 12],
    float: f64,
}

fn promotion_matrix_query(table_name: &str) -> String {
    format!(
        "SELECT \
             CAST(i8_i16 AS BIGINT), \
             CAST(i8_i32 AS BIGINT), \
             CAST(i8_i64 AS BIGINT), \
             CAST(i16_i32 AS BIGINT), \
             CAST(i16_i64 AS BIGINT), \
             CAST(i32_i64 AS BIGINT), \
             CAST(u8_u16 AS BIGINT), \
             CAST(u8_u32 AS BIGINT), \
             CAST(u8_u64 AS BIGINT), \
             CAST(u16_u32 AS BIGINT), \
             CAST(u16_u64 AS BIGINT), \
             CAST(u32_u64 AS BIGINT), \
             CAST(f32_f64 AS DOUBLE) \
         FROM {table_name} \
         ORDER BY CAST(i8_i16 AS BIGINT)"
    )
}

fn parse_promotion_matrix_rows(output: &str) -> Vec<PromotionMatrixRow> {
    output
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| {
            let parts = line.split(',').collect::<Vec<_>>();
            if parts.len() != 13 {
                panic!("unexpected DuckDB CSV row: {line}");
            }
            let mut ints = [0i64; 12];
            for idx in 0..12 {
                ints[idx] = parts[idx].parse().unwrap();
            }
            PromotionMatrixRow {
                ints,
                float: parts[12].parse().unwrap(),
            }
        })
        .collect()
}

fn parse_i32_i32_rows(output: &str) -> Vec<(i32, i32)> {
    output
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| {
            let (left, right) = line
                .split_once(',')
                .unwrap_or_else(|| panic!("unexpected DuckDB CSV row: {line}"));
            (left.parse().unwrap(), right.parse().unwrap())
        })
        .collect()
}

fn parse_i32_i32_i32_rows(output: &str) -> Vec<(i32, i32, i32)> {
    output
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| {
            let mut parts = line.split(',');
            let first = parts
                .next()
                .unwrap_or_else(|| panic!("unexpected DuckDB CSV row: {line}"))
                .parse()
                .unwrap();
            let second = parts
                .next()
                .unwrap_or_else(|| panic!("unexpected DuckDB CSV row: {line}"))
                .parse()
                .unwrap();
            let third = parts
                .next()
                .unwrap_or_else(|| panic!("unexpected DuckDB CSV row: {line}"))
                .parse()
                .unwrap();
            if parts.next().is_some() {
                panic!("unexpected DuckDB CSV row: {line}");
            }
            (first, second, third)
        })
        .collect()
}

fn parse_i32_i32_string_rows(output: &str) -> Vec<(i32, i32, String)> {
    output
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| {
            let mut parts = line.split(',');
            let first = parts
                .next()
                .unwrap_or_else(|| panic!("unexpected DuckDB CSV row: {line}"))
                .parse()
                .unwrap();
            let second = parts
                .next()
                .unwrap_or_else(|| panic!("unexpected DuckDB CSV row: {line}"))
                .parse()
                .unwrap();
            let third = parts
                .next()
                .unwrap_or_else(|| panic!("unexpected DuckDB CSV row: {line}"))
                .trim_matches('"')
                .to_string();
            if parts.next().is_some() {
                panic!("unexpected DuckDB CSV row: {line}");
            }
            (first, second, third)
        })
        .collect()
}

fn parse_i32_string_i32_rows(output: &str) -> Vec<(i32, String, i32)> {
    output
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| {
            let mut parts = line.split(',');
            let id = parts
                .next()
                .unwrap_or_else(|| panic!("unexpected DuckDB CSV row: {line}"))
                .parse()
                .unwrap();
            let key = parts
                .next()
                .unwrap_or_else(|| panic!("unexpected DuckDB CSV row: {line}"))
                .trim_matches('"')
                .to_string();
            let value = parts
                .next()
                .unwrap_or_else(|| panic!("unexpected DuckDB CSV row: {line}"))
                .parse()
                .unwrap();
            if parts.next().is_some() {
                panic!("unexpected DuckDB CSV row: {line}");
            }
            (id, key, value)
        })
        .collect()
}

fn parse_i32_string_i32_i32_rows(output: &str) -> Vec<(i32, String, i32, i32)> {
    output
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| {
            let mut parts = line.split(',');
            let id = parts
                .next()
                .unwrap_or_else(|| panic!("unexpected DuckDB CSV row: {line}"))
                .parse()
                .unwrap();
            let key = parts
                .next()
                .unwrap_or_else(|| panic!("unexpected DuckDB CSV row: {line}"))
                .trim_matches('"')
                .to_string();
            let renamed = parts
                .next()
                .unwrap_or_else(|| panic!("unexpected DuckDB CSV row: {line}"))
                .parse()
                .unwrap();
            let added = parts
                .next()
                .unwrap_or_else(|| panic!("unexpected DuckDB CSV row: {line}"))
                .parse()
                .unwrap();
            if parts.next().is_some() {
                panic!("unexpected DuckDB CSV row: {line}");
            }
            (id, key, renamed, added)
        })
        .collect()
}

fn parse_string_i32_i32_rows(output: &str) -> Vec<(String, i32, i32)> {
    output
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| {
            let mut parts = line.split(',');
            let key = parts
                .next()
                .unwrap_or_else(|| panic!("unexpected DuckDB CSV row: {line}"))
                .trim_matches('"')
                .to_string();
            let renamed = parts
                .next()
                .unwrap_or_else(|| panic!("unexpected DuckDB CSV row: {line}"))
                .parse()
                .unwrap();
            let added = parts
                .next()
                .unwrap_or_else(|| panic!("unexpected DuckDB CSV row: {line}"))
                .parse()
                .unwrap();
            if parts.next().is_some() {
                panic!("unexpected DuckDB CSV row: {line}");
            }
            (key, renamed, added)
        })
        .collect()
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

fn escape_sql_path(path: &std::path::Path) -> String {
    path.display().to_string().replace('\'', "''")
}

fn escape_sql_literal(value: &str) -> String {
    value.replace('\'', "''")
}
