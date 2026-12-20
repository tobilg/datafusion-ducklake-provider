use super::*;
use datafusion::arrow::array::IntervalMonthDayNanoArray;
use datafusion::arrow::array::types::IntervalMonthDayNano;

#[test]
fn conflict_plan_retries_storage_conflicts_until_final_attempt() {
    let plan = ConflictPlan {
        operation: "append",
        max_attempts: 3,
    };
    let conflict = CommitAttemptError::Storage(StorageError::conflict("append", SnapshotId(1), 2));
    let backend = CommitAttemptError::Storage(StorageError::Backend("boom".into()));

    assert!(plan.should_retry(&conflict, 0));
    assert!(plan.should_retry(&conflict, 1));
    assert!(!plan.should_retry(&conflict, 2));
    assert!(!plan.should_retry(&backend, 0));
}

#[test]
fn datafusion_local_object_store_path_absolutizes_relative_paths() {
    let path = datafusion_local_object_store_path("data/main/file.parquet").unwrap();
    let path = std::path::Path::new(&path);
    assert!(path.is_absolute());
    assert!(path.ends_with("data/main/file.parquet"));
}

#[test]
fn datafusion_local_object_store_path_preserves_absolute_paths() {
    let path = datafusion_local_object_store_path("/tmp/data/main/file.parquet").unwrap();
    assert_eq!(path, "/tmp/data/main/file.parquet");
}

#[test]
fn data_inlining_row_limit_defaults_to_duckdb_reference_value() {
    assert_eq!(crate::config::DUCKLAKE_DEFAULT_DATA_INLINING_ROW_LIMIT, 10);
}

#[test]
fn append_inlining_supports_current_scalar_write_schema() {
    let schema = test_table_schema(vec![test_schema_field(1, "id", DuckLakeType::Int64)]);

    assert!(append_inlining_supported_by_provider(&schema, false));
}

#[test]
fn append_inlining_supports_nested_write_schema() {
    let mut nested = test_schema_field(1, "items", DuckLakeType::List);
    nested
        .children
        .push(test_schema_field(2, "item", DuckLakeType::Int32));
    let nested_schema = test_table_schema(vec![nested]);
    assert!(append_inlining_supported_by_provider(&nested_schema, false));
}

#[test]
fn append_inlining_falls_back_for_unsupported_write_schema() {
    let geometry_schema =
        test_table_schema(vec![test_schema_field(1, "geom", DuckLakeType::Geometry)]);
    assert!(!append_inlining_supported_by_provider(
        &geometry_schema,
        true
    ));
}

#[test]
fn append_inlining_of_variant_columns_follows_the_catalog() {
    let schema = test_table_schema(vec![test_schema_field(1, "v", DuckLakeType::Variant)]);
    assert!(append_inlining_supported_by_provider(&schema, true));
    assert!(!append_inlining_supported_by_provider(&schema, false));

    // So is a variant inside a nested column.
    let mut nested = test_schema_field(1, "items", DuckLakeType::List);
    nested
        .children
        .push(test_schema_field(2, "item", DuckLakeType::Variant));
    let nested_schema = test_table_schema(vec![nested]);
    assert!(append_inlining_supported_by_provider(&nested_schema, true));
    assert!(!append_inlining_supported_by_provider(
        &nested_schema,
        false
    ));
}

#[test]
fn variant_get_paths_name_the_shredded_stats() {
    let paths = [
        ("$", Some("root")),
        ("$.a", Some("\"a\"")),
        ("$.a.b", Some("\"a\".\"b\"")),
        ("$['a.b'][3]", Some("\"a.b\".element")),
        ("$[0].x", Some("element.\"x\"")),
        ("a", None),
        ("$.", None),
        ("$[*]", None),
    ];
    for (path, expected) in paths {
        let formatted =
            parse_variant_get_path(path).map(|components| format_variant_path(&components));
        assert_eq!(formatted.as_deref(), expected, "{path}");
    }
}

#[test]
fn conflict_plan_recognizes_datafusion_wrapped_storage_conflicts() {
    let plan = ConflictPlan {
        operation: "delete",
        max_attempts: 2,
    };
    let conflict = CommitAttemptError::DataFusion(to_df_err(StorageError::conflict(
        "delete",
        SnapshotId(3),
        4,
    )));
    let execution = CommitAttemptError::DataFusion(DataFusionError::Execution("boom".into()));

    assert!(plan.should_retry(&conflict, 0));
    assert!(!plan.should_retry(&conflict, 1));
    assert!(!plan.should_retry(&execution, 0));
}

#[test]
fn datafusion_error_is_storage_conflict_detects_deeply_wrapped_conflicts() {
    let conflict = || StorageError::conflict("delete", SnapshotId(3), 4);

    // Single-level External (the previously-handled case).
    assert!(datafusion_error_is_storage_conflict(&to_df_err(conflict())));

    // Wrapped in Context / Shared / Diagnostic-style nesting.
    assert!(datafusion_error_is_storage_conflict(
        &DataFusionError::Context("while committing".into(), Box::new(to_df_err(conflict())),)
    ));
    assert!(datafusion_error_is_storage_conflict(
        &DataFusionError::Shared(std::sync::Arc::new(to_df_err(conflict())),)
    ));

    // Double External (a DataFusionError re-wrapped as an external error).
    assert!(datafusion_error_is_storage_conflict(
        &DataFusionError::External(Box::new(to_df_err(conflict())))
    ));

    // Present anywhere in a Collection.
    assert!(datafusion_error_is_storage_conflict(
        &DataFusionError::Collection(vec![
            DataFusionError::Plan("unrelated".into()),
            to_df_err(conflict()),
        ])
    ));

    // Negatives: no conflict anywhere in the chain.
    assert!(!datafusion_error_is_storage_conflict(
        &DataFusionError::Plan("nope".into())
    ));
    assert!(!datafusion_error_is_storage_conflict(&to_df_err(
        StorageError::Backend("boom".into())
    )));
}

#[test]
fn conflict_plan_formats_exhausted_error_for_operation() {
    let plan = ConflictPlan {
        operation: "flush-inlined-data",
        max_attempts: 1,
    };

    match plan.exhausted_error() {
        DataFusionError::Execution(message) => {
            assert_eq!(
                message,
                "DuckLake flush-inlined-data retry loop ended unexpectedly"
            );
        }
        other => panic!("unexpected exhausted error: {other}"),
    }
}

#[test]
fn conflict_plan_requires_fresh_staged_paths_per_attempt() {
    assert!(ConflictPlan::new("append").regenerates_staged_paths());
}

fn test_schema_field(field_id: i64, name: &str, ducklake_type: DuckLakeType) -> SchemaField {
    SchemaField {
        field_id: ColumnId(field_id),
        name: name.into(),
        type_name: ducklake_type.canonical_name(),
        ducklake_type,
        nulls_allowed: true,
        initial_default: None,
        column_order: 0,
        children: Vec::new(),
    }
}

fn test_table_schema(columns: Vec<SchemaField>) -> TableSchema {
    fn index_field(
        field: &SchemaField,
        path: &mut Vec<usize>,
        by_field_id: &mut HashMap<ColumnId, Vec<usize>>,
    ) {
        by_field_id.insert(field.field_id, path.clone());
        for (idx, child) in field.children.iter().enumerate() {
            path.push(idx);
            index_field(child, path, by_field_id);
            path.pop();
        }
    }

    let mut by_field_id = HashMap::new();
    for (idx, field) in columns.iter().enumerate() {
        let mut path = vec![idx];
        index_field(field, &mut path, &mut by_field_id);
    }
    TableSchema {
        columns,
        by_field_id,
    }
}

#[test]
fn ducklake_file_statistics_uses_catalog_column_bounds() {
    let table_schema = TableSchema {
        columns: vec![
            SchemaField {
                field_id: ColumnId(1),
                name: "id".into(),
                type_name: "int32".into(),
                ducklake_type: DuckLakeType::Int32,
                nulls_allowed: true,
                initial_default: None,
                column_order: 0,
                children: Vec::new(),
            },
            SchemaField {
                field_id: ColumnId(2),
                name: "name".into(),
                type_name: "varchar".into(),
                ducklake_type: DuckLakeType::Varchar,
                nulls_allowed: true,
                initial_default: None,
                column_order: 1,
                children: Vec::new(),
            },
            SchemaField {
                field_id: ColumnId(3),
                name: "wide".into(),
                type_name: "uint128".into(),
                ducklake_type: DuckLakeType::UInt128,
                nulls_allowed: true,
                initial_default: None,
                column_order: 2,
                children: Vec::new(),
            },
        ],
        by_field_id: HashMap::from([
            (ColumnId(1), vec![0]),
            (ColumnId(2), vec![1]),
            (ColumnId(3), vec![2]),
        ]),
    };
    let arrow_schema = arrow_schema_of(&table_schema).unwrap();
    let mut file = resolved_test_file(DataFileId(10), SnapshotId(1), None);
    file.data.record_count = 3;
    file.data.file_size_bytes = 42;

    let stats = [
        FileColumnStats {
            data_file_id: DataFileId(10),
            table_id: TableId(1),
            column_id: ColumnId(1),
            column_size_bytes: Some(12),
            value_count: Some(2),
            null_count: Some(1),
            min_value: Some("1".into()),
            max_value: Some("9".into()),
            contains_nan: Some(false),
            extra_stats: None,
            min_is_exact: None,
            max_is_exact: None,
        },
        FileColumnStats {
            data_file_id: DataFileId(10),
            table_id: TableId(1),
            column_id: ColumnId(2),
            column_size_bytes: Some(7),
            value_count: Some(3),
            null_count: Some(0),
            min_value: Some("alpha".into()),
            max_value: Some("gamma".into()),
            contains_nan: None,
            extra_stats: None,
            min_is_exact: None,
            max_is_exact: None,
        },
        FileColumnStats {
            data_file_id: DataFileId(10),
            table_id: TableId(1),
            column_id: ColumnId(3),
            column_size_bytes: Some(16),
            value_count: Some(1),
            null_count: Some(2),
            min_value: Some("340282366920938463463374607431768211455".into()),
            max_value: Some("340282366920938463463374607431768211455".into()),
            contains_nan: None,
            extra_stats: None,
            min_is_exact: None,
            max_is_exact: None,
        },
    ];
    let stats_by_col = stats
        .iter()
        .map(|stats| ((stats.data_file_id, stats.column_id), stats))
        .collect::<HashMap<_, _>>();

    let statistics =
        ducklake_file_statistics(&arrow_schema, &table_schema, &file, &stats_by_col).unwrap();

    assert_eq!(statistics.num_rows, Precision::Exact(3));
    assert_eq!(statistics.total_byte_size, Precision::Inexact(42));
    assert_eq!(
        statistics.column_statistics[0].null_count,
        Precision::Exact(1)
    );
    assert_eq!(
        statistics.column_statistics[0].byte_size,
        Precision::Inexact(12)
    );
    assert_eq!(
        statistics.column_statistics[0].min_value,
        Precision::Inexact(ScalarValue::Int32(Some(1)))
    );
    assert_eq!(
        statistics.column_statistics[0].max_value,
        Precision::Inexact(ScalarValue::Int32(Some(9)))
    );
    assert_eq!(
        statistics.column_statistics[1].min_value,
        Precision::Inexact(ScalarValue::Utf8(Some("alpha".into())))
    );
    assert_eq!(
        statistics.column_statistics[1].max_value,
        Precision::Inexact(ScalarValue::Utf8(Some("gamma".into())))
    );
    assert_eq!(
        statistics.column_statistics[2].null_count,
        Precision::Exact(2)
    );
    assert_eq!(statistics.column_statistics[2].min_value, Precision::Absent);
    assert_eq!(statistics.column_statistics[2].max_value, Precision::Absent);
}

#[test]
fn conflict_plan_uses_duckdb_retry_count_semantics() {
    let plan = ConflictPlan::from_max_retry_count("append", 0).unwrap();
    assert_eq!(plan.max_attempts, 1);
    assert!(!plan.has_next_attempt(0));

    let plan = ConflictPlan::from_max_retry_count("append", 3).unwrap();
    assert_eq!(plan.max_attempts, 4);
    assert!(plan.has_next_attempt(0));
    assert!(plan.has_next_attempt(1));
    assert!(plan.has_next_attempt(2));
    assert!(!plan.has_next_attempt(3));
}

#[test]
fn maintenance_cleanup_plan_does_not_retry_conflicts() {
    let plan = MaintenanceCleanupPlan::non_retrying("rewrite-data-files");

    assert!(!plan.retries_conflicts());
}

#[test]
fn maintenance_cutoff_subtracts_calendar_months_with_end_of_month_clamp() {
    let now = utc_timestamp_micros(2024, 3, 31, 12, 30, 45, 123_456);

    let cutoff = maintenance_cutoff_micros_from_now(now, "1 month", "expire_older_than").unwrap();

    assert_eq!(
        cutoff,
        utc_timestamp_micros(2024, 2, 29, 12, 30, 45, 123_456)
    );
}

#[test]
fn maintenance_cutoff_subtracts_calendar_years_with_end_of_month_clamp() {
    let now = utc_timestamp_micros(2024, 2, 29, 8, 15, 0, 0);

    let cutoff = maintenance_cutoff_micros_from_now(now, "1 year", "delete_older_than").unwrap();

    assert_eq!(cutoff, utc_timestamp_micros(2023, 2, 28, 8, 15, 0, 0));
}

#[test]
fn maintenance_interval_accepts_duckdb_short_units_and_fractions() {
    let interval =
        parse_maintenance_interval("1y 2 mons 3d 4h 5m 6.5s", "delete_older_than").unwrap();

    assert_eq!(interval.months, 14);
    assert_eq!(
        interval.micros,
        (((3 * 24 + 4) * 60 + 5) * 60 + 6) * 1_000_000 + 500_000
    );
}

#[test]
fn maintenance_interval_rejects_negative_values() {
    let err = parse_maintenance_interval("-1d", "delete_older_than").unwrap_err();

    assert!(format!("{err}").contains("must be non-negative"));
}

#[test]
fn compaction_schema_key_uses_file_begin_schema_for_partial_ranges() {
    let schema_versions = vec![
        SchemaVersion {
            begin_snapshot: SnapshotId(1),
            schema_version: 1,
            table_id: Some(TableId(1)),
        },
        SchemaVersion {
            begin_snapshot: SnapshotId(6),
            schema_version: 2,
            table_id: Some(TableId(1)),
        },
    ];
    let file = resolved_test_file(DataFileId(10), SnapshotId(2), Some(SnapshotId(8)));

    let key = compaction_file_schema_key(&file, &schema_versions).unwrap();

    assert_eq!(key, vec![1]);
}

#[test]
fn merge_adjacent_schema_groups_keep_partial_range_with_begin_schema() {
    let schema_versions = vec![
        SchemaVersion {
            begin_snapshot: SnapshotId(1),
            schema_version: 1,
            table_id: Some(TableId(1)),
        },
        SchemaVersion {
            begin_snapshot: SnapshotId(6),
            schema_version: 2,
            table_id: Some(TableId(1)),
        },
    ];
    let files = vec![
        resolved_test_file(DataFileId(10), SnapshotId(2), Some(SnapshotId(8))),
        resolved_test_file(DataFileId(11), SnapshotId(3), None),
        resolved_test_file(DataFileId(12), SnapshotId(7), None),
    ];

    let groups = merge_adjacent_schema_groups(&files, &schema_versions).unwrap();

    assert_eq!(groups.len(), 2);
    assert_eq!(
        groups[0]
            .iter()
            .map(|file| file.data.data_file_id)
            .collect::<Vec<_>>(),
        vec![DataFileId(10), DataFileId(11)]
    );
    assert_eq!(
        groups[1]
            .iter()
            .map(|file| file.data.data_file_id)
            .collect::<Vec<_>>(),
        vec![DataFileId(12)]
    );
}

#[test]
fn append_stats_omits_interval_min_max_but_keeps_counts() {
    // DuckLake/DuckDB does not collect min/max statistics for interval columns
    // (see the spec's statistics type-encoding table), so we record counts only.
    let array = IntervalMonthDayNanoArray::from(vec![
        Some(IntervalMonthDayNano::new(0, 1, 0)),
        None,
        Some(IntervalMonthDayNano::new(0, 3, 0)),
    ]);
    let row_validity = append_stats_validity(&array, None);
    let mut stats = AppendColumnStats {
        table_id: TableId(1),
        data_file_id: DataFileId(10),
        field_id: ColumnId(2),
        ducklake_type: DuckLakeType::Interval,
        value_count: 0,
        null_count: 0,
        min_value: None,
        max_value: None,
        contains_nan: false,
        geometry_stats: None,
    };

    stats.record_counts(array.len(), &row_validity).unwrap();
    stats.record_min_max(&array, Some(&row_validity)).unwrap();

    let stats = stats.into_file_stats(false);
    assert_eq!(stats.value_count, Some(2));
    assert_eq!(stats.null_count, Some(1));
    assert_eq!(stats.min_value, None);
    assert_eq!(stats.max_value, None);
}

fn append_column_stats_for(ducklake_type: DuckLakeType) -> AppendColumnStats {
    AppendColumnStats {
        table_id: TableId(1),
        data_file_id: DataFileId(10),
        field_id: ColumnId(2),
        ducklake_type,
        value_count: 0,
        null_count: 0,
        min_value: None,
        max_value: None,
        contains_nan: false,
        geometry_stats: None,
    }
}

#[test]
fn append_stats_encodes_timestamptz_bounds_with_utc_offset() {
    // Verified against the DuckDB DuckLake extension: TIMESTAMPTZ statistics are
    // stored UTC-normalized with a trailing "+00" offset, and trailing
    // fractional-second zeros are trimmed.
    let array = TimestampMicrosecondArray::from(vec![Some(0_i64), Some(123_456_i64)]);
    let row_validity = append_stats_validity(&array, None);
    let mut stats = append_column_stats_for(DuckLakeType::TimestampTz);

    stats.record_counts(array.len(), &row_validity).unwrap();
    stats.record_min_max(&array, Some(&row_validity)).unwrap();

    let stats = stats.into_file_stats(false);
    assert_eq!(stats.min_value.as_deref(), Some("1970-01-01 00:00:00+00"));
    assert_eq!(
        stats.max_value.as_deref(),
        Some("1970-01-01 00:00:00.123456+00")
    );
    // Non-float columns record NULL contains_nan, matching DuckDB.
    assert_eq!(stats.contains_nan, None);
}

#[test]
fn append_stats_encodes_float32_bounds_with_32_bit_precision() {
    // Verified against DuckDB: a FLOAT (32-bit) 1.1 is stored as "1.1", not the
    // widened f64 shortest representation "1.100000023841858".
    let array = Float32Array::from(vec![Some(1.1_f32), Some(1.5_f32)]);
    let row_validity = append_stats_validity(&array, None);
    let mut stats = append_column_stats_for(DuckLakeType::Float32);

    stats.record_counts(array.len(), &row_validity).unwrap();
    stats.record_min_max(&array, Some(&row_validity)).unwrap();

    let stats = stats.into_file_stats(false);
    assert_eq!(stats.min_value.as_deref(), Some("1.1"));
    assert_eq!(stats.max_value.as_deref(), Some("1.5"));
    // Float columns record a (non-NaN) contains_nan flag.
    assert_eq!(stats.contains_nan, Some(false));
}

#[test]
fn append_stats_encodes_bc_date_bounds_with_bc_suffix() {
    // Verified against DuckDB: pre-Gregorian dates carry a " (BC)" suffix.
    // Date32 -735160 is 15 March 44 BC; 19737 is 2024-01-15.
    let array = Date32Array::from(vec![Some(-735_160_i32), Some(19_737_i32)]);
    let row_validity = append_stats_validity(&array, None);
    let mut stats = append_column_stats_for(DuckLakeType::Date);

    stats.record_counts(array.len(), &row_validity).unwrap();
    stats.record_min_max(&array, Some(&row_validity)).unwrap();

    let stats = stats.into_file_stats(false);
    assert_eq!(stats.min_value.as_deref(), Some("0044-03-15 (BC)"));
    assert_eq!(stats.max_value.as_deref(), Some("2024-01-15"));
}

#[test]
fn append_stats_records_geometry_extra_stats_from_wkb() {
    let point = test_wkb_point(1.0, 2.0);
    let line = test_wkb_linestring(&[(-1.0, 3.0), (4.0, -2.0)]);
    let array = BinaryArray::from(vec![Some(point.as_slice()), None, Some(line.as_slice())]);
    let row_validity = append_stats_validity(&array, None);
    let mut stats = geometry_append_column_stats();

    stats.record_counts(array.len(), &row_validity).unwrap();
    stats.record_min_max(&array, Some(&row_validity)).unwrap();

    let stats = stats.into_file_stats(false);
    assert_eq!(stats.value_count, Some(2));
    assert_eq!(stats.null_count, Some(1));
    assert_eq!(stats.min_value, None);
    assert_eq!(stats.max_value, None);
    let extra =
        serde_json::from_str::<serde_json::Value>(stats.extra_stats.as_deref().unwrap()).unwrap();
    let bbox = extra["bbox"].as_object().unwrap();
    assert_eq!(bbox["xmin"], -1.0);
    assert_eq!(bbox["xmax"], 4.0);
    assert_eq!(bbox["ymin"], -2.0);
    assert_eq!(bbox["ymax"], 3.0);
    assert_eq!(bbox["zmin"], serde_json::Value::Null);
    assert_eq!(extra["types"], serde_json::json!(["linestring", "point"]));
}

#[test]
fn append_stats_records_geometry_extra_stats_from_large_binary_zm_wkb() {
    let point = test_wkb_point_zm(1.0, 2.0, 3.0, 4.0);
    let array = LargeBinaryArray::from(vec![Some(point.as_slice())]);
    let row_validity = append_stats_validity(&array, None);
    let mut stats = geometry_append_column_stats();

    stats.record_counts(array.len(), &row_validity).unwrap();
    stats.record_min_max(&array, Some(&row_validity)).unwrap();

    let stats = stats.into_file_stats(false);
    assert_eq!(stats.min_value, None);
    assert_eq!(stats.max_value, None);
    let extra =
        serde_json::from_str::<serde_json::Value>(stats.extra_stats.as_deref().unwrap()).unwrap();
    let bbox = extra["bbox"].as_object().unwrap();
    assert_eq!(bbox["xmin"], 1.0);
    assert_eq!(bbox["xmax"], 1.0);
    assert_eq!(bbox["ymin"], 2.0);
    assert_eq!(bbox["ymax"], 2.0);
    assert_eq!(bbox["zmin"], 3.0);
    assert_eq!(bbox["zmax"], 3.0);
    assert_eq!(bbox["mmin"], 4.0);
    assert_eq!(bbox["mmax"], 4.0);
    assert_eq!(extra["types"], serde_json::json!(["point_zm"]));
}

#[test]
fn append_stats_omits_geometry_extra_stats_when_wkb_is_invalid() {
    let point = test_wkb_point(1.0, 2.0);
    let invalid = vec![1, 1, 2, 3];
    let array = BinaryArray::from(vec![Some(point.as_slice()), Some(invalid.as_slice())]);
    let row_validity = append_stats_validity(&array, None);
    let mut stats = geometry_append_column_stats();

    stats.record_counts(array.len(), &row_validity).unwrap();
    stats.record_min_max(&array, Some(&row_validity)).unwrap();

    let stats = stats.into_file_stats(false);
    assert_eq!(stats.value_count, Some(2));
    assert_eq!(stats.null_count, Some(0));
    assert_eq!(stats.min_value, None);
    assert_eq!(stats.max_value, None);
    assert_eq!(stats.extra_stats, None);
}

fn geometry_append_column_stats() -> AppendColumnStats {
    AppendColumnStats {
        table_id: TableId(1),
        data_file_id: DataFileId(10),
        field_id: ColumnId(2),
        ducklake_type: DuckLakeType::Geometry,
        value_count: 0,
        null_count: 0,
        min_value: None,
        max_value: None,
        contains_nan: false,
        geometry_stats: Some(AppendGeometryStats::default()),
    }
}

fn test_wkb_point(x: f64, y: f64) -> Vec<u8> {
    let mut bytes = vec![1];
    bytes.extend_from_slice(&1_u32.to_le_bytes());
    bytes.extend_from_slice(&x.to_le_bytes());
    bytes.extend_from_slice(&y.to_le_bytes());
    bytes
}

fn test_wkb_point_zm(x: f64, y: f64, z: f64, m: f64) -> Vec<u8> {
    let mut bytes = vec![1];
    bytes.extend_from_slice(&3001_u32.to_le_bytes());
    bytes.extend_from_slice(&x.to_le_bytes());
    bytes.extend_from_slice(&y.to_le_bytes());
    bytes.extend_from_slice(&z.to_le_bytes());
    bytes.extend_from_slice(&m.to_le_bytes());
    bytes
}

fn test_wkb_linestring(points: &[(f64, f64)]) -> Vec<u8> {
    let mut bytes = vec![1];
    bytes.extend_from_slice(&2_u32.to_le_bytes());
    bytes.extend_from_slice(&(points.len() as u32).to_le_bytes());
    for (x, y) in points {
        bytes.extend_from_slice(&x.to_le_bytes());
        bytes.extend_from_slice(&y.to_le_bytes());
    }
    bytes
}

fn resolved_test_file(
    data_file_id: DataFileId,
    begin: SnapshotId,
    partial_max: Option<SnapshotId>,
) -> ResolvedFile {
    ResolvedFile {
        data: ducklake_catalog::DataFile {
            data_file_id,
            table_id: TableId(1),
            validity: Validity { begin, end: None },
            file_order: None,
            path: format!("file-{}.parquet", data_file_id.0),
            path_is_relative: true,
            file_format: "parquet".into(),
            record_count: 1,
            file_size_bytes: 1,
            footer_size: None,
            row_id_start: Some(data_file_id.0),
            partition_id: None,
            encryption_key: None,
            mapping_id: None,
            partial_max,
        },
        delete: None,
        inlined_deletions: Vec::new(),
        mapping: None,
        snapshot_row_filter: None,
        resolved_path: format!("file-{}.parquet", data_file_id.0),
        resolved_delete_path: None,
    }
}

fn utc_timestamp_micros(
    year: i32,
    month: u32,
    day: u32,
    hour: u32,
    minute: u32,
    second: u32,
    micros: u32,
) -> i64 {
    let date = NaiveDate::from_ymd_opt(year, month, day).unwrap();
    let timestamp = DateTime::<Utc>::from_naive_utc_and_offset(
        date.and_hms_micro_opt(hour, minute, second, micros)
            .unwrap(),
        Utc,
    );
    micros_from_timestamp(timestamp, "test", "test").unwrap()
}

#[test]
fn narrowing_file_read_casts_round_half_away_from_zero_like_duckdb() {
    // Expected values match DuckDB 2.0.1 casts of the same inputs.
    let nanos: ArrayRef = Arc::new(TimestampNanosecondArray::from(vec![
        Some(1_580_732_614_123_456_789),
        Some(1_580_732_614_123_456_499),
        Some(-500),
        Some(-499),
        None,
    ]));
    let micros =
        cast_file_read_array(&nanos, &DataType::Timestamp(TimeUnit::Microsecond, None)).unwrap();
    let micros = micros
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .unwrap();
    assert_eq!(
        micros.iter().collect::<Vec<_>>(),
        vec![
            Some(1_580_732_614_123_457),
            Some(1_580_732_614_123_456),
            Some(-1),
            Some(0),
            None,
        ]
    );

    let utc = Some(Arc::<str>::from("UTC"));
    let micros_tz: ArrayRef = Arc::new(
        TimestampMicrosecondArray::from(vec![-500_000, 1_500_000, 1_499_999])
            .with_timezone_opt(utc.clone()),
    );
    let seconds = cast_file_read_array(
        &micros_tz,
        &DataType::Timestamp(TimeUnit::Second, utc.clone()),
    )
    .unwrap();
    assert_eq!(
        seconds.data_type(),
        &DataType::Timestamp(TimeUnit::Second, utc)
    );
    let seconds = seconds
        .as_any()
        .downcast_ref::<TimestampSecondArray>()
        .unwrap();
    assert_eq!(seconds.values().to_vec(), vec![-1, 2, 1]);

    let time_nanos: ArrayRef = Arc::new(Time64NanosecondArray::from(vec![43_200_123_456_500]));
    let time_micros =
        cast_file_read_array(&time_nanos, &DataType::Time64(TimeUnit::Microsecond)).unwrap();
    let time_micros = time_micros
        .as_any()
        .downcast_ref::<Time64MicrosecondArray>()
        .unwrap();
    assert_eq!(time_micros.value(0), 43_200_123_457);

    let widened =
        cast_file_read_array(&micros_tz, &DataType::Timestamp(TimeUnit::Nanosecond, None)).unwrap();
    let widened = widened
        .as_any()
        .downcast_ref::<TimestampNanosecondArray>()
        .unwrap();
    assert_eq!(widened.value(0), -500_000_000);
}

#[test]
fn finds_nul_strings_inside_nested_columns_only() {
    use datafusion::arrow::array::{Int32Array, StructArray};
    use datafusion::arrow::datatypes::Fields;
    let top_level = Arc::new(StringArray::from(vec!["a\0b"])) as ArrayRef;
    let fields = Fields::from(vec![Field::new("s", DataType::Utf8, true)]);
    let nested = |text: &str| {
        Arc::new(StructArray::new(
            fields.clone(),
            vec![Arc::new(StringArray::from(vec![text])) as ArrayRef],
            None,
        )) as ArrayRef
    };
    let batch = |columns: Vec<ArrayRef>| {
        let schema = Schema::new(
            columns
                .iter()
                .enumerate()
                .map(|(idx, column)| {
                    Field::new(format!("c{idx}"), column.data_type().clone(), true)
                })
                .collect::<Vec<_>>(),
        );
        RecordBatch::try_new(Arc::new(schema), columns).unwrap()
    };
    let ids = Arc::new(Int32Array::from(vec![1])) as ArrayRef;
    assert!(!batch_has_nested_nul_string(&batch(vec![
        ids.clone(),
        top_level
    ])));
    assert!(!batch_has_nested_nul_string(&batch(vec![
        ids.clone(),
        nested("ab")
    ])));
    assert!(batch_has_nested_nul_string(&batch(vec![
        ids,
        nested("a\0b")
    ])));
}
