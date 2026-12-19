use super::*;

#[test]
fn parses_snapshot_change_list_with_quoted_commas() {
    let changes = parse_snapshot_changes(
        r#"created_table:"main"."a,b",inserted_into_table:3,dropped_schema:2"#,
    )
    .unwrap();

    assert_eq!(
        changes,
        vec![
            ParsedSnapshotChange {
                change_type: "created_table".into(),
                change_value: r#""main"."a,b""#.into(),
            },
            ParsedSnapshotChange {
                change_type: "inserted_into_table".into(),
                change_value: "3".into(),
            },
            ParsedSnapshotChange {
                change_type: "dropped_schema".into(),
                change_value: "2".into(),
            },
        ]
    );
}

#[test]
fn parses_partition_transforms() {
    assert_eq!(
        PartitionTransform::parse("identity").unwrap(),
        PartitionTransform::Identity
    );
    assert_eq!(
        PartitionTransform::parse("bucket(16)").unwrap(),
        PartitionTransform::Bucket(16)
    );
    assert_eq!(
        PartitionTransform::parse("year").unwrap(),
        PartitionTransform::Year
    );
    assert!(PartitionTransform::parse("bucket(0)").is_err());
    assert!(PartitionTransform::parse("truncate(4)").is_err());
}

#[test]
fn resolves_relative_paths_through_metadata_schema_and_table_paths() {
    let meta = CatalogMetadata {
        version: "1.0".into(),
        data_path: "s3://bucket/root".into(),
        encrypted: false,
        raw: Vec::new(),
    };
    let schema = SchemaEntry {
        schema_id: SchemaId(1),
        schema_uuid: "schema".into(),
        validity: Validity {
            begin: SnapshotId(1),
            end: None,
        },
        schema_name: "main".into(),
        path: Some("schema-dir".into()),
        path_is_relative: true,
        parent_schema_id: None,
        schema_path: vec!["main".to_string()],
    };
    let table = TableEntry {
        table_id: TableId(1),
        table_uuid: "table".into(),
        validity: Validity {
            begin: SnapshotId(1),
            end: None,
        },
        schema_id: SchemaId(1),
        table_name: "numbers".into(),
        path: Some("table-dir".into()),
        path_is_relative: true,
    };

    assert_eq!(
        resolve_path("part-0.parquet", true, &meta, &table, &schema),
        "s3://bucket/root/schema-dir/table-dir/part-0.parquet"
    );
}

#[test]
fn absolute_schema_or_file_paths_override_relative_bases() {
    let meta = CatalogMetadata {
        version: "1.0".into(),
        data_path: "/lake".into(),
        encrypted: false,
        raw: Vec::new(),
    };
    let schema = SchemaEntry {
        schema_id: SchemaId(1),
        schema_uuid: "schema".into(),
        validity: Validity {
            begin: SnapshotId(1),
            end: None,
        },
        schema_name: "main".into(),
        path: Some("/absolute-schema".into()),
        path_is_relative: false,
        parent_schema_id: None,
        schema_path: vec!["main".to_string()],
    };
    let table = TableEntry {
        table_id: TableId(1),
        table_uuid: "table".into(),
        validity: Validity {
            begin: SnapshotId(1),
            end: None,
        },
        schema_id: SchemaId(1),
        table_name: "numbers".into(),
        path: Some("table-dir".into()),
        path_is_relative: true,
    };

    assert_eq!(
        resolve_path("part-0.parquet", true, &meta, &table, &schema),
        "/absolute-schema/table-dir/part-0.parquet"
    );
    assert_eq!(
        resolve_path("gs://other/path.parquet", true, &meta, &table, &schema),
        "gs://other/path.parquet"
    );
}

#[test]
fn merges_table_column_stats_for_append() {
    let existing = TableColumnStats {
        table_id: TableId(1),
        column_id: ColumnId(2),
        contains_null: Some(false),
        contains_nan: Some(false),
        min_value: Some("10".into()),
        max_value: Some("20".into()),
        extra_stats: Some("stale".into()),
        min_is_exact: None,
        max_is_exact: None,
    };
    let lower = file_column_stats(ColumnId(2), Some(3), Some(0), Some("5"), Some("12"));
    let upper = file_column_stats(ColumnId(2), Some(3), Some(1), Some("18"), Some("30"));

    let merged = merge_table_column_stats_for_append(
        Some(&existing),
        TableId(1),
        ColumnId(2),
        &crate::DuckLakeType::Int32,
        &[&lower, &upper],
        &[],
        2,
    );

    assert_eq!(merged.contains_null, Some(true));
    assert_eq!(merged.contains_nan, Some(false));
    assert_eq!(merged.min_value.as_deref(), Some("5"));
    assert_eq!(merged.max_value.as_deref(), Some("30"));
    assert_eq!(merged.extra_stats, None);
}

#[test]
fn table_column_stats_first_non_null_append_records_false_flags() {
    let appended = file_column_stats(ColumnId(2), Some(3), Some(0), Some("5"), Some("12"));

    let merged = merge_table_column_stats_for_append(
        None,
        TableId(1),
        ColumnId(2),
        &crate::DuckLakeType::Int32,
        &[&appended],
        &[],
        1,
    );

    assert_eq!(merged.contains_null, Some(false));
    assert_eq!(merged.contains_nan, Some(false));
    assert_eq!(merged.min_value.as_deref(), Some("5"));
    assert_eq!(merged.max_value.as_deref(), Some("12"));
}

#[test]
fn table_column_stats_existing_unknown_stays_unknown_after_false_append() {
    let existing = TableColumnStats {
        table_id: TableId(1),
        column_id: ColumnId(2),
        contains_null: None,
        contains_nan: None,
        min_value: Some("10".into()),
        max_value: Some("20".into()),
        extra_stats: None,
        min_is_exact: None,
        max_is_exact: None,
    };
    let appended = file_column_stats(ColumnId(2), Some(3), Some(0), Some("5"), Some("12"));

    let merged = merge_table_column_stats_for_append(
        Some(&existing),
        TableId(1),
        ColumnId(2),
        &crate::DuckLakeType::Int32,
        &[&appended],
        &[],
        1,
    );

    assert_eq!(merged.contains_null, None);
    assert_eq!(merged.contains_nan, None);
    assert_eq!(merged.min_value.as_deref(), Some("5"));
    assert_eq!(merged.max_value.as_deref(), Some("20"));
}

#[test]
fn table_column_stats_all_null_append_preserves_bounds() {
    let existing = TableColumnStats {
        table_id: TableId(1),
        column_id: ColumnId(2),
        contains_null: Some(false),
        contains_nan: Some(false),
        min_value: Some("10".into()),
        max_value: Some("20".into()),
        extra_stats: None,
        min_is_exact: None,
        max_is_exact: None,
    };
    let all_null = file_column_stats(ColumnId(2), Some(0), Some(2), None, None);

    let merged = merge_table_column_stats_for_append(
        Some(&existing),
        TableId(1),
        ColumnId(2),
        &crate::DuckLakeType::Int32,
        &[&all_null],
        &[],
        1,
    );

    assert_eq!(merged.contains_null, Some(true));
    assert_eq!(merged.min_value.as_deref(), Some("10"));
    assert_eq!(merged.max_value.as_deref(), Some("20"));
}

#[test]
fn table_column_stats_all_null_first_append_can_recover_bounds() {
    let all_null = file_column_stats(ColumnId(2), Some(0), Some(2), None, None);
    let non_null = file_column_stats(ColumnId(2), Some(2), Some(0), Some("5"), Some("12"));

    let first = merge_table_column_stats_for_append(
        None,
        TableId(1),
        ColumnId(2),
        &crate::DuckLakeType::Int32,
        &[&all_null],
        &[],
        1,
    );
    let merged = merge_table_column_stats_for_append(
        Some(&first),
        TableId(1),
        ColumnId(2),
        &crate::DuckLakeType::Int32,
        &[&non_null],
        &[],
        1,
    );

    assert_eq!(merged.contains_null, Some(true));
    assert_eq!(merged.min_value.as_deref(), Some("5"));
    assert_eq!(merged.max_value.as_deref(), Some("12"));
}

fn varchar_table_stats(
    contains_null: Option<bool>,
    min_value: Option<&str>,
    max_value: Option<&str>,
) -> TableColumnStats {
    TableColumnStats {
        table_id: TableId(1),
        column_id: ColumnId(2),
        contains_null,
        contains_nan: None,
        min_value: min_value.map(str::to_string),
        max_value: max_value.map(str::to_string),
        extra_stats: None,
        min_is_exact: None,
        max_is_exact: None,
    }
}

fn merge_varchar(
    existing: &TableColumnStats,
    appended: &FileColumnStats,
    holds_values: bool,
) -> TableColumnStats {
    merge_table_column_stats_with_live_values(
        Some(existing),
        TableId(1),
        ColumnId(2),
        &crate::DuckLakeType::Varchar,
        &[appended],
        &[],
        1,
        holds_values,
    )
}

#[test]
fn table_column_stats_missing_bound_beside_a_known_one_stays_unknown() {
    // DuckDB dropped the max for a NUL byte; the min is still recorded.
    let existing = varchar_table_stats(Some(true), Some("a"), None);
    let appended = file_column_stats(ColumnId(2), Some(2), Some(0), Some("0"), Some("zz"));

    let merged = merge_varchar(&existing, &appended, false);

    assert_eq!(merged.min_value.as_deref(), Some("0"));
    assert_eq!(merged.max_value, None);
}

#[test]
fn table_column_stats_ambiguous_bounds_follow_the_live_values() {
    let appended = file_column_stats(ColumnId(2), Some(1), Some(0), Some("c"), Some("c"));
    for contains_null in [Some(true), None] {
        let existing = varchar_table_stats(contains_null, None, None);
        assert!(table_column_bounds_ambiguous(&existing));

        // All values so far were NULL: the appended bounds are the table's.
        let merged = merge_varchar(&existing, &appended, false);
        assert_eq!(merged.min_value.as_deref(), Some("c"));
        assert_eq!(merged.max_value.as_deref(), Some("c"));

        // Values whose bounds were dropped: the bounds stay unknown.
        let merged = merge_varchar(&existing, &appended, true);
        assert_eq!(merged.min_value, None);
        assert_eq!(merged.max_value, None);
    }

    // Rows without NULLs and without bounds: unknown, whatever the data.
    let existing = varchar_table_stats(Some(false), None, None);
    assert!(!table_column_bounds_ambiguous(&existing));
    let merged = merge_varchar(&existing, &appended, false);
    assert_eq!(merged.min_value, None);
}

#[test]
fn table_column_stats_keep_a_bound_with_a_nul_byte_for_the_writer() {
    let appended = file_column_stats(ColumnId(2), Some(2), Some(0), Some("a\0b"), Some("c"));

    let merged = merge_table_column_stats_for_append(
        None,
        TableId(1),
        ColumnId(2),
        &crate::DuckLakeType::Varchar,
        &[&appended],
        &[],
        1,
    );

    // The catalog writer withholds it; the merge keeps the true bound.
    assert_eq!(merged.min_value.as_deref(), Some("a\0b"));
    assert_eq!(merged.max_value.as_deref(), Some("c"));
}

#[test]
fn table_column_stats_unknown_append_clears_bounds() {
    let existing = TableColumnStats {
        table_id: TableId(1),
        column_id: ColumnId(2),
        contains_null: Some(false),
        contains_nan: Some(false),
        min_value: Some("10".into()),
        max_value: Some("20".into()),
        extra_stats: None,
        min_is_exact: None,
        max_is_exact: None,
    };
    let unknown = file_column_stats(ColumnId(2), Some(2), Some(0), None, None);

    let merged = merge_table_column_stats_for_append(
        Some(&existing),
        TableId(1),
        ColumnId(2),
        &crate::DuckLakeType::Int32,
        &[&unknown],
        &[],
        1,
    );

    assert_eq!(merged.min_value, None);
    assert_eq!(merged.max_value, None);
}

#[test]
fn geometry_table_extra_stats_created_from_appended_files() {
    let file_a = file_geometry_stats(
        DataFileId(10),
        (Some(0.0), Some(2.0), Some(1.0), Some(4.0)),
        (None, None, None, None),
        &["point"],
        Some(2),
        Some(0),
    );
    let file_b = file_geometry_stats(
        DataFileId(11),
        (Some(-5.0), Some(1.0), Some(-3.0), Some(8.0)),
        (Some(10.0), Some(20.0), None, None),
        &["linestring_z"],
        Some(1),
        Some(1),
    );

    let merged = merge_table_column_stats_for_append(
        None,
        TableId(1),
        ColumnId(2),
        &crate::DuckLakeType::Geometry,
        &[&file_a, &file_b],
        &[],
        2,
    );

    assert_eq!(merged.min_value, None);
    assert_eq!(merged.max_value, None);
    assert_eq!(merged.contains_null, Some(true));
    let extra = geometry_extra_stats_value(merged.extra_stats.as_deref().unwrap());
    let bbox = extra["bbox"].as_object().unwrap();
    assert_eq!(bbox["xmin"], -5.0);
    assert_eq!(bbox["xmax"], 2.0);
    assert_eq!(bbox["ymin"], -3.0);
    assert_eq!(bbox["ymax"], 8.0);
    assert_eq!(bbox["zmin"], 10.0);
    assert_eq!(bbox["zmax"], 20.0);
    assert_eq!(bbox["mmin"], serde_json::Value::Null);
    assert_eq!(bbox["mmax"], serde_json::Value::Null);
    assert_eq!(extra["types"], serde_json::json!(["linestring_z", "point"]));
}

#[test]
fn geometry_table_extra_stats_preserve_existing_with_all_null_append() {
    let existing = TableColumnStats {
        table_id: TableId(1),
        column_id: ColumnId(2),
        contains_null: Some(false),
        contains_nan: Some(false),
        min_value: None,
        max_value: None,
        extra_stats: Some(geometry_extra_stats(
            (Some(0.0), Some(1.0), Some(2.0), Some(3.0)),
            (None, None, None, None),
            &["point"],
        )),
        min_is_exact: None,
        max_is_exact: None,
    };
    let all_null = file_column_stats(ColumnId(2), Some(0), Some(3), None, None);

    let merged = merge_table_column_stats_for_append(
        Some(&existing),
        TableId(1),
        ColumnId(2),
        &crate::DuckLakeType::Geometry,
        &[&all_null],
        &[],
        1,
    );

    assert_eq!(merged.contains_null, Some(true));
    let extra = geometry_extra_stats_value(merged.extra_stats.as_deref().unwrap());
    assert_eq!(extra["bbox"]["xmin"], 0.0);
    assert_eq!(extra["bbox"]["xmax"], 1.0);
    assert_eq!(extra["types"], serde_json::json!(["point"]));
}

#[test]
fn geometry_table_extra_stats_clear_on_non_null_missing_extra_stats() {
    let existing = TableColumnStats {
        table_id: TableId(1),
        column_id: ColumnId(2),
        contains_null: Some(false),
        contains_nan: Some(false),
        min_value: None,
        max_value: None,
        extra_stats: Some(geometry_extra_stats(
            (Some(0.0), Some(1.0), Some(2.0), Some(3.0)),
            (None, None, None, None),
            &["point"],
        )),
        min_is_exact: None,
        max_is_exact: None,
    };
    let missing = file_column_stats(ColumnId(2), Some(1), Some(0), None, None);

    let merged = merge_table_column_stats_for_append(
        Some(&existing),
        TableId(1),
        ColumnId(2),
        &crate::DuckLakeType::Geometry,
        &[&missing],
        &[],
        1,
    );

    assert_eq!(merged.extra_stats, None);
}

#[test]
fn variant_table_extra_stats_created_from_consistent_appended_files() {
    let file_a = file_variant_stats(DataFileId(10), "\"a\"", "int32", 2, 0, "10", "20");
    let file_b = file_variant_stats(DataFileId(11), "\"a\"", "int32", 1, 1, "30", "30");
    let only_one_file = file_variant_stats(DataFileId(10), "\"only_one\"", "int32", 1, 0, "1", "1");

    let merged = merge_table_column_stats_for_append(
        None,
        TableId(1),
        ColumnId(2),
        &crate::DuckLakeType::Variant,
        &[],
        &[&file_a, &file_b, &only_one_file],
        2,
    );

    let extra = variant_extra_stats_array(merged.extra_stats.as_deref().unwrap());
    assert_eq!(extra.len(), 1);
    let entry = extra[0].as_object().unwrap();
    assert_eq!(entry["field_name"], "\"a\"");
    assert_eq!(entry["shredded_type"], "int32");
    assert_eq!(entry["min"], "10");
    assert_eq!(entry["max"], "30");
    assert_eq!(entry["null_count"], 1);
    assert_eq!(entry["num_values"], 4);
    assert_eq!(entry["column_size_bytes"], 12);
    assert_eq!(entry["any_valid"], true);
}

#[test]
fn variant_table_extra_stats_intersect_existing_with_appended_files() {
    let existing_extra = r#"
    [
        {
            "field_name": "\"a\"",
            "shredded_type": "int32",
            "null_count": 1,
            "min": "10",
            "max": "20",
            "num_values": 2,
            "column_size_bytes": 8,
            "any_valid": true
        },
        {
            "field_name": "\"drop\"",
            "shredded_type": "int32",
            "null_count": 0,
            "min": "1",
            "max": "1",
            "num_values": 1,
            "column_size_bytes": 4,
            "any_valid": true
        }
    ]
    "#;
    let existing = TableColumnStats {
        table_id: TableId(1),
        column_id: ColumnId(2),
        contains_null: None,
        contains_nan: None,
        min_value: None,
        max_value: None,
        extra_stats: Some(existing_extra.into()),
        min_is_exact: None,
        max_is_exact: None,
    };
    let appended = file_variant_stats(DataFileId(12), "\"a\"", "int32", 1, 0, "5", "40");

    let merged = merge_table_column_stats_for_append(
        Some(&existing),
        TableId(1),
        ColumnId(2),
        &crate::DuckLakeType::Variant,
        &[],
        &[&appended],
        1,
    );

    let extra = variant_extra_stats_array(merged.extra_stats.as_deref().unwrap());
    assert_eq!(extra.len(), 1);
    let entry = extra[0].as_object().unwrap();
    assert_eq!(entry["field_name"], "\"a\"");
    assert_eq!(entry["min"], "5");
    assert_eq!(entry["max"], "40");
    assert_eq!(entry["null_count"], 1);
    assert_eq!(entry["num_values"], 3);
}

#[test]
fn variant_table_extra_stats_do_not_reappear_after_null_existing_stats() {
    let existing = TableColumnStats {
        table_id: TableId(1),
        column_id: ColumnId(2),
        contains_null: None,
        contains_nan: None,
        min_value: None,
        max_value: None,
        extra_stats: None,
        min_is_exact: None,
        max_is_exact: None,
    };
    let appended = file_variant_stats(DataFileId(12), "\"a\"", "int32", 1, 0, "5", "40");

    let merged = merge_table_column_stats_for_append(
        Some(&existing),
        TableId(1),
        ColumnId(2),
        &crate::DuckLakeType::Variant,
        &[],
        &[&appended],
        1,
    );

    assert_eq!(merged.extra_stats, None);
}

#[test]
fn variant_table_extra_stats_reject_duplicate_file_path_rows() {
    let duplicate_a = file_variant_stats(DataFileId(10), "\"a\"", "int32", 1, 0, "10", "10");
    let duplicate_b = file_variant_stats(DataFileId(10), "\"a\"", "int32", 1, 0, "20", "20");

    let merged = merge_table_column_stats_for_append(
        None,
        TableId(1),
        ColumnId(2),
        &crate::DuckLakeType::Variant,
        &[],
        &[&duplicate_a, &duplicate_b],
        2,
    );

    assert_eq!(merged.extra_stats, None);
}

#[test]
fn variant_table_extra_stats_preserve_matching_nested_extra_stats() {
    let mut file_a = file_variant_stats(DataFileId(10), "\"a\"", "int32", 1, 0, "10", "10");
    let mut file_b = file_variant_stats(DataFileId(11), "\"a\"", "int32", 1, 0, "20", "20");
    file_a.extra_stats = Some(r#"{"nested":true}"#.into());
    file_b.extra_stats = file_a.extra_stats.clone();

    let merged = merge_table_column_stats_for_append(
        None,
        TableId(1),
        ColumnId(2),
        &crate::DuckLakeType::Variant,
        &[],
        &[&file_a, &file_b],
        2,
    );

    let extra = variant_extra_stats_array(merged.extra_stats.as_deref().unwrap());
    let entry = extra[0].as_object().unwrap();
    assert_eq!(entry["extra_stats"], r#"{"nested":true}"#);
}

fn file_column_stats(
    column_id: ColumnId,
    value_count: Option<i64>,
    null_count: Option<i64>,
    min_value: Option<&str>,
    max_value: Option<&str>,
) -> FileColumnStats {
    FileColumnStats {
        data_file_id: DataFileId(10),
        table_id: TableId(1),
        column_id,
        column_size_bytes: None,
        value_count,
        null_count,
        min_value: min_value.map(str::to_string),
        max_value: max_value.map(str::to_string),
        contains_nan: Some(false),
        extra_stats: None,
        min_is_exact: None,
        max_is_exact: None,
    }
}

fn file_geometry_stats(
    data_file_id: DataFileId,
    xy: (Option<f64>, Option<f64>, Option<f64>, Option<f64>),
    zm: (Option<f64>, Option<f64>, Option<f64>, Option<f64>),
    types: &[&str],
    value_count: Option<i64>,
    null_count: Option<i64>,
) -> FileColumnStats {
    FileColumnStats {
        data_file_id,
        table_id: TableId(1),
        column_id: ColumnId(2),
        column_size_bytes: None,
        value_count,
        null_count,
        min_value: None,
        max_value: None,
        contains_nan: Some(false),
        extra_stats: Some(geometry_extra_stats(xy, zm, types)),
        min_is_exact: None,
        max_is_exact: None,
    }
}

fn geometry_extra_stats(
    xy: (Option<f64>, Option<f64>, Option<f64>, Option<f64>),
    zm: (Option<f64>, Option<f64>, Option<f64>, Option<f64>),
    types: &[&str],
) -> String {
    serde_json::to_string(&serde_json::json!({
        "bbox": {
            "xmin": xy.0,
            "xmax": xy.1,
            "ymin": xy.2,
            "ymax": xy.3,
            "zmin": zm.0,
            "zmax": zm.1,
            "mmin": zm.2,
            "mmax": zm.3,
        },
        "types": types,
    }))
    .unwrap()
}

fn geometry_extra_stats_value(raw: &str) -> serde_json::Value {
    serde_json::from_str(raw).unwrap()
}

fn file_variant_stats(
    data_file_id: DataFileId,
    variant_path: &str,
    shredded_type: &str,
    value_count: i64,
    null_count: i64,
    min_value: &str,
    max_value: &str,
) -> FileVariantStats {
    FileVariantStats {
        data_file_id,
        table_id: TableId(1),
        column_id: ColumnId(2),
        variant_path: variant_path.to_string(),
        shredded_type: shredded_type.to_string(),
        column_size_bytes: Some(value_count * 4),
        value_count: Some(value_count),
        null_count: Some(null_count),
        min_value: Some(min_value.to_string()),
        max_value: Some(max_value.to_string()),
        contains_nan: Some(false),
        extra_stats: None,
    }
}

fn variant_extra_stats_array(raw: &str) -> Vec<serde_json::Value> {
    serde_json::from_str::<Vec<serde_json::Value>>(raw).unwrap()
}

#[test]
fn rejects_multiple_visible_delete_files_for_one_data_file() {
    let meta = CatalogMetadata {
        version: "1.0".into(),
        data_path: "/lake".into(),
        encrypted: false,
        raw: Vec::new(),
    };
    let schema = SchemaEntry {
        schema_id: SchemaId(1),
        schema_uuid: "schema".into(),
        validity: Validity {
            begin: SnapshotId(1),
            end: None,
        },
        schema_name: "main".into(),
        path: None,
        path_is_relative: true,
        parent_schema_id: None,
        schema_path: vec!["main".to_string()],
    };
    let table = TableEntry {
        table_id: TableId(1),
        table_uuid: "table".into(),
        validity: Validity {
            begin: SnapshotId(1),
            end: None,
        },
        schema_id: SchemaId(1),
        table_name: "numbers".into(),
        path: None,
        path_is_relative: true,
    };
    let data_file = DataFile {
        data_file_id: DataFileId(7),
        table_id: TableId(1),
        validity: Validity {
            begin: SnapshotId(1),
            end: None,
        },
        file_order: None,
        path: "part-0.parquet".into(),
        path_is_relative: true,
        file_format: "parquet".into(),
        record_count: 10,
        file_size_bytes: 100,
        footer_size: None,
        row_id_start: Some(0),
        partition_id: None,
        encryption_key: None,
        mapping_id: None,
        partial_max: None,
    };
    let delete_file = |id: i64, begin: i64, end: Option<i64>| DeleteFile {
        delete_file_id: DeleteFileId(id),
        table_id: TableId(1),
        validity: Validity {
            begin: SnapshotId(begin),
            end: end.map(SnapshotId),
        },
        data_file_id: DataFileId(7),
        path: format!("delete-{id}.parquet"),
        path_is_relative: true,
        format: DeleteFormat::Parquet,
        delete_count: 1,
        file_size_bytes: 10,
        footer_size: None,
        encryption_key: None,
        partial_max: None,
    };

    // One superseded and one active delete file is the normal shape.
    let resolved = resolve_files(
        std::slice::from_ref(&data_file),
        &[delete_file(1, 2, Some(3)), delete_file(2, 3, None)],
        &meta,
        &table,
        &schema,
        SnapshotId(4),
    )
    .unwrap();
    assert_eq!(
        resolved[0].delete.as_ref().unwrap().delete_file_id,
        DeleteFileId(2)
    );

    // Two delete files visible at the same snapshot is catalog corruption.
    let err = resolve_files(
        std::slice::from_ref(&data_file),
        &[delete_file(1, 2, None), delete_file(2, 3, None)],
        &meta,
        &table,
        &schema,
        SnapshotId(4),
    )
    .unwrap_err();
    assert!(matches!(err, crate::CatalogError::InvalidCatalog(_)));
    assert!(err.to_string().contains("multiple delete files"));
}
