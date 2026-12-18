use super::*;

fn row(values: &[Option<&str>]) -> Vec<Option<String>> {
    values
        .iter()
        .map(|value| value.map(str::to_string))
        .collect()
}

fn plan(results: [MigrationRows; 4]) -> Result<Vec<String>> {
    V1_1Migration::new(None).statements(&results)
}

#[test]
fn empty_catalog_migration_adds_the_v1_1_layout_and_sets_the_version_last() {
    let statements = plan([vec![], vec![], vec![], vec![]]).unwrap();

    for expected in [
        "ALTER TABLE ducklake_schema ADD COLUMN parent_schema_id BIGINT",
        "ALTER TABLE ducklake_data_file ADD COLUMN row_group_count BIGINT",
        "ALTER TABLE ducklake_delete_file ADD COLUMN row_group_count BIGINT",
        "ALTER TABLE ducklake_file_column_stats ADD COLUMN min_is_exact BOOLEAN",
        "ALTER TABLE ducklake_file_column_stats ADD COLUMN max_is_exact BOOLEAN",
        "ALTER TABLE ducklake_table_column_stats ADD COLUMN min_is_exact BOOLEAN",
        "ALTER TABLE ducklake_table_column_stats ADD COLUMN max_is_exact BOOLEAN",
    ] {
        assert!(statements.iter().any(|sql| sql == expected), "{expected}");
    }
    assert!(
        statements
            .iter()
            .any(|sql| sql.starts_with("CREATE TABLE ducklake_view_column_tag(view_id BIGINT,"))
    );
    assert_eq!(
        statements.last().unwrap(),
        "UPDATE ducklake_metadata SET value = '1.1' WHERE key = 'version'"
    );
    assert!(!statements.iter().any(|sql| sql.contains("RENAME COLUMN")));
}

#[test]
fn inlined_data_tables_get_prefixed_system_columns() {
    let statements = plan([
        vec![row(&[Some("ducklake_inlined_data_1_1"), Some("events")])],
        vec![],
        vec![],
        vec![],
    ])
    .unwrap();

    assert_eq!(
        &statements[..3],
        [
            "ALTER TABLE \"ducklake_inlined_data_1_1\" RENAME COLUMN row_id TO _ducklake_row_id",
            "ALTER TABLE \"ducklake_inlined_data_1_1\" RENAME COLUMN begin_snapshot TO _ducklake_begin_snapshot",
            "ALTER TABLE \"ducklake_inlined_data_1_1\" RENAME COLUMN end_snapshot TO _ducklake_end_snapshot",
        ]
    );
}

#[test]
fn colliding_user_column_fails_before_any_statement_is_planned() {
    let err = plan([
        vec![row(&[Some("ducklake_inlined_data_1_1"), Some("events")])],
        vec![row(&[
            Some("ducklake_inlined_data_1_1"),
            Some("_ducklake_row_id"),
        ])],
        vec![],
        vec![],
    ])
    .unwrap_err();

    assert_eq!(
        err.to_string(),
        "backend error: Failed to rename inlined-data metadata columns while migrating to v1.1: \
         table events has a column _ducklake_row_id colliding with the renamed metadata column. \
         Rename the column and call ducklake_flush_inlined_data() before migrating"
    );
}

#[test]
fn dropped_table_collision_reports_the_inlined_table_name() {
    let err = plan([
        vec![row(&[Some("ducklake_inlined_data_1_1"), None])],
        vec![row(&[
            Some("ducklake_inlined_data_1_1"),
            Some("_DUCKLAKE_END_SNAPSHOT"),
        ])],
        vec![],
        vec![],
    ])
    .unwrap_err();

    assert!(
        err.to_string()
            .contains("table ducklake_inlined_data_1_1 has a column _DUCKLAKE_END_SNAPSHOT")
    );
}

#[test]
fn float_bounds_written_as_real_are_cleared_per_bound() {
    let statements = plan([
        vec![],
        vec![],
        vec![
            // 0.1 as REAL is not 0.1 as DOUBLE; 0.5 and 2 are exact in both.
            row(&[Some("7"), Some("3"), Some("0.1"), Some("0.5")]),
            row(&[Some("8"), Some("3"), Some("2.0"), Some("3.3")]),
            row(&[Some("9"), Some("3"), Some("0.5"), None]),
            // A DOUBLE-precision bound is not what a FLOAT file writes.
            row(&[
                Some("10"),
                Some("3"),
                Some("0.1234567890123"),
                Some("1e300"),
            ]),
        ],
        vec![],
    ])
    .unwrap();

    let clears: Vec<_> = statements
        .iter()
        .filter(|sql| sql.contains("WHERE data_file_id = "))
        .collect();
    assert_eq!(
        clears,
        [
            "UPDATE ducklake_file_column_stats SET min_value = NULL WHERE data_file_id = 7 AND column_id = 3",
            "UPDATE ducklake_file_column_stats SET max_value = NULL WHERE data_file_id = 8 AND column_id = 3",
        ]
    );
}

#[test]
fn timestamp_bounds_finer_than_the_column_are_cleared() {
    let statements = plan([
        vec![],
        vec![],
        vec![],
        vec![
            row(&[
                Some("1"),
                Some("2"),
                Some("2024-01-01 00:00:00.123456789"),
                Some("2024-01-02 00:00:00.123456"),
                Some("6"),
            ]),
            row(&[
                Some("3"),
                Some("2"),
                Some("2024-01-01 00:00:00"),
                Some("2024-01-02 00:00:00.5"),
                Some("0"),
            ]),
            row(&[
                Some("4"),
                Some("2"),
                Some("2024-01-01 00:00:00.123"),
                Some("2024-01-02 00:00:00.999"),
                Some("3"),
            ]),
        ],
    ])
    .unwrap();

    let clears: Vec<_> = statements
        .iter()
        .filter(|sql| sql.contains("WHERE data_file_id = "))
        .collect();
    assert_eq!(
        clears,
        [
            "UPDATE ducklake_file_column_stats SET min_value = NULL WHERE data_file_id = 1 AND column_id = 2",
            "UPDATE ducklake_file_column_stats SET max_value = NULL WHERE data_file_id = 3 AND column_id = 2",
        ]
    );
}

#[test]
fn statements_and_queries_qualify_every_metadata_table() {
    let migration = V1_1Migration::new(Some("meta"));
    let statements = migration
        .statements(&[
            vec![row(&[Some("ducklake_inlined_data_1_1"), Some("t")])],
            vec![],
            vec![row(&[Some("7"), Some("3"), Some("0.1"), None])],
            vec![],
        ])
        .unwrap();

    for sql in statements.iter().chain(&migration.queries()) {
        let unqualified = sql
            .match_indices("ducklake_")
            .filter(|(index, _)| {
                !sql[..*index].ends_with("\"meta\".") && !sql[..*index].ends_with("\"meta\".\"")
            })
            // Column names of the renamed system columns are not tables.
            .filter(|(index, _)| !sql[..*index].ends_with('_') && !sql[..*index].ends_with('\''))
            .count();
        assert_eq!(unqualified, 0, "{sql}");
    }
    assert_eq!(
        migration.version_query(),
        "SELECT value FROM \"meta\".ducklake_metadata WHERE key = 'version' AND scope IS NULL"
    );
}

#[test]
fn only_a_1_0_catalog_needs_migration() {
    let migration = V1_1Migration::new(None);
    assert!(
        migration
            .needs_migration(&vec![row(&[Some("1.0")])])
            .unwrap()
    );
    assert!(
        !migration
            .needs_migration(&vec![row(&[Some("1.1")])])
            .unwrap()
    );
    assert!(migration.needs_migration(&vec![]).is_err());
    assert!(
        migration
            .needs_migration(&vec![row(&[Some("0.3")])])
            .is_err()
    );
}

#[test]
fn wrong_result_count_is_rejected() {
    assert!(V1_1Migration::new(None).statements(&[vec![]]).is_err());
}

#[test]
fn float_written_bound_detection() {
    for bound in ["0.1", "3.3", "-1.7", "1e-10", "3.4028235e38", "16777217.5"] {
        // The last value is not representable as f32 at all, so a FLOAT file
        // could not have written it.
        assert_eq!(
            is_float_written_bound(bound),
            bound != "16777217.5",
            "{bound}"
        );
    }
    for bound in [
        "0.5",
        "2",
        "-4.25",
        "nan",
        "inf",
        "",
        "abc",
        "0.1234567890123",
    ] {
        assert!(!is_float_written_bound(bound), "{bound}");
    }
}

#[test]
fn fractional_digit_count() {
    assert_eq!(fractional_digits("2024-01-01 00:00:00"), 0);
    assert_eq!(fractional_digits("2024-01-01 00:00:00.5"), 1);
    assert_eq!(fractional_digits("2024-01-01 00:00:00.123456+00"), 6);
    assert_eq!(fractional_digits("2024-01-01 00:00:00.123456789"), 9);
}
