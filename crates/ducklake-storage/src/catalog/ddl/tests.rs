use super::*;

#[test]
fn reference_catalog_tables_match_ducklake_initializer_shape() {
    let names = REFERENCE_CATALOG_TABLES
        .iter()
        .map(|table| table.name)
        .collect::<Vec<_>>();
    assert_eq!(
        names,
        vec![
            "ducklake_metadata",
            "ducklake_snapshot",
            "ducklake_snapshot_changes",
            "ducklake_schema",
            "ducklake_table",
            "ducklake_view",
            "ducklake_tag",
            "ducklake_column_tag",
            "ducklake_data_file",
            "ducklake_file_column_stats",
            "ducklake_file_variant_stats",
            "ducklake_delete_file",
            "ducklake_column",
            "ducklake_table_stats",
            "ducklake_table_column_stats",
            "ducklake_partition_info",
            "ducklake_partition_column",
            "ducklake_file_partition_value",
            "ducklake_files_scheduled_for_deletion",
            "ducklake_inlined_data_tables",
            "ducklake_column_mapping",
            "ducklake_name_mapping",
            "ducklake_schema_versions",
            "ducklake_macro",
            "ducklake_macro_impl",
            "ducklake_macro_parameters",
            "ducklake_sort_info",
            "ducklake_sort_expression",
        ]
    );

    let data_file = REFERENCE_CATALOG_TABLES
        .iter()
        .find(|table| table.name == "ducklake_data_file")
        .unwrap();
    assert_eq!(
        data_file
            .columns
            .iter()
            .map(|column| column.name)
            .collect::<Vec<_>>(),
        vec![
            "data_file_id",
            "table_id",
            "begin_snapshot",
            "end_snapshot",
            "file_order",
            "path",
            "path_is_relative",
            "file_format",
            "record_count",
            "file_size_bytes",
            "footer_size",
            "row_id_start",
            "partition_id",
            "encryption_key",
            "mapping_id",
            "partial_max",
        ]
    );
    assert!(data_file.columns[0].primary_key);

    let metadata = REFERENCE_CATALOG_TABLES
        .iter()
        .find(|table| table.name == "ducklake_metadata")
        .unwrap();
    assert_eq!(metadata.columns[0].sql_type, "VARCHAR NOT NULL");
    assert_eq!(metadata.columns[1].sql_type, "VARCHAR NOT NULL");
}

#[test]
fn bootstrap_uses_reference_rows_and_generated_uuid() {
    let bootstrap = CatalogBootstrap::new("/tmp/lake", true, "NOW()", DuckLakeVersion::V1_0);
    Uuid::parse_str(&bootstrap.schema_uuid).unwrap();
    let sql = render_bootstrap_statements(Some("meta"), &bootstrap).join(";\n");

    assert!(sql.contains("INSERT INTO \"meta\".ducklake_snapshot VALUES (0, NOW(), 0, 1, 0)"));
    assert!(sql.contains("'created_schema:\"main\"'"));
    assert!(sql.contains("('version', '1.0')"));
    assert!(sql.contains("('data_path', '/tmp/lake/')"));
    assert!(sql.contains("('encrypted', 'true')"));
    assert!(sql.contains("'main', 'main/', true"));
}

#[test]
fn create_statements_follow_the_catalog_version() {
    let v1_0 = render_create_table_statements(None, DuckLakeVersion::V1_0);
    let v1_1 = render_create_table_statements(None, DuckLakeVersion::V1_1);

    assert_eq!(v1_0.len(), REFERENCE_CATALOG_TABLES.len());
    assert_eq!(v1_1.len(), REFERENCE_CATALOG_TABLES.len() + 1);
    assert!(!v1_0.join(";").contains("row_group_count"));
    assert!(!v1_0.join(";").contains("ducklake_view_column_tag"));

    let table = |name: &str| {
        v1_1.iter()
            .find(|sql| sql.starts_with(&format!("CREATE TABLE {name}(")))
            .unwrap()
    };
    assert!(
        table("ducklake_schema").ends_with("path_is_relative BOOLEAN, parent_schema_id BIGINT)")
    );
    assert!(table("ducklake_data_file").ends_with("partial_max BIGINT, row_group_count BIGINT)"));
    assert!(table("ducklake_delete_file").ends_with("partial_max BIGINT, row_group_count BIGINT)"));
    for stats in ["ducklake_file_column_stats", "ducklake_table_column_stats"] {
        assert!(
            table(stats)
                .ends_with("extra_stats VARCHAR, min_is_exact BOOLEAN, max_is_exact BOOLEAN)")
        );
    }
    assert_eq!(
        table("ducklake_view_column_tag"),
        "CREATE TABLE ducklake_view_column_tag(view_id BIGINT, column_name VARCHAR, \
         begin_snapshot BIGINT, end_snapshot BIGINT, key VARCHAR, value VARCHAR)"
    );
}

#[test]
fn upgrade_statements_turn_the_1_0_layout_into_the_1_1_layout() {
    let upgrade = render_v1_1_upgrade_statements(Some("meta"));
    assert_eq!(
        upgrade.len(),
        V1_1_ADDED_COLUMNS.len() + V1_1_ADDED_TABLES.len()
    );
    assert_eq!(
        upgrade[0],
        "ALTER TABLE \"meta\".ducklake_schema ADD COLUMN parent_schema_id BIGINT"
    );
    assert!(
        upgrade
            .last()
            .unwrap()
            .starts_with("CREATE TABLE \"meta\".ducklake_view_column_tag(")
    );
}

#[test]
fn insert_column_lists_are_the_1_0_columns_in_table_order() {
    for (table, columns) in [
        ("ducklake_schema", SCHEMA_INSERT_COLUMNS),
        ("ducklake_data_file", DATA_FILE_INSERT_COLUMNS),
        ("ducklake_delete_file", DELETE_FILE_INSERT_COLUMNS),
        (
            "ducklake_file_column_stats",
            FILE_COLUMN_STATS_INSERT_COLUMNS,
        ),
        (
            "ducklake_table_column_stats",
            TABLE_COLUMN_STATS_INSERT_COLUMNS,
        ),
    ] {
        let reference = REFERENCE_CATALOG_TABLES
            .iter()
            .find(|candidate| candidate.name == table)
            .unwrap();
        assert_eq!(
            columns.split(", ").collect::<Vec<_>>(),
            reference
                .columns
                .iter()
                .map(|column| column.name)
                .collect::<Vec<_>>(),
            "{table}"
        );
    }
}

#[test]
fn new_catalog_version_prefers_the_attach_option_then_the_session_default() {
    let version = |options: DuckLakeCatalogInitOptions| {
        bootstrap_from_options(&options, Some("data"), "NOW()")
            .unwrap()
            .version
    };
    assert_eq!(
        version(DuckLakeCatalogInitOptions::default()),
        DuckLakeVersion::V1_1
    );
    assert_eq!(
        version(DuckLakeCatalogInitOptions {
            default_new_catalog_version: Some(DuckLakeVersion::V1_0),
            ..Default::default()
        }),
        DuckLakeVersion::V1_0
    );
    assert_eq!(
        version(DuckLakeCatalogInitOptions {
            ducklake_version: Some(DuckLakeVersion::V1_1),
            default_new_catalog_version: Some(DuckLakeVersion::V1_0),
            ..Default::default()
        }),
        DuckLakeVersion::V1_1
    );
}

#[test]
fn bootstrap_from_options_requires_or_defaults_data_path() {
    let err = bootstrap_from_options(&DuckLakeCatalogInitOptions::default(), None, "NOW()")
        .unwrap_err()
        .to_string();
    assert!(err.contains("DATA_PATH is not set"));

    let bootstrap = bootstrap_from_options(
        &DuckLakeCatalogInitOptions::default(),
        Some("catalog.files"),
        "NOW()",
    )
    .unwrap();
    assert_eq!(bootstrap.data_path, "catalog.files/");

    let explicit = DuckLakeCatalogInitOptions {
        data_path: Some("explicit".into()),
        encrypted: Some(true),
        ..Default::default()
    };
    let bootstrap = bootstrap_from_options(&explicit, Some("catalog.files"), "NOW()").unwrap();
    assert_eq!(bootstrap.data_path, "explicit/");
    assert!(bootstrap.encrypted);
}
