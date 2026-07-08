use super::*;
use crate::catalog::{TableId, Validity};

fn col(id: i64, order: i64, name: &str, ty: &str) -> ColumnEntry {
    ColumnEntry {
        column_id: ColumnId(id),
        validity: Validity {
            begin: SnapshotId(0),
            end: None,
        },
        table_id: TableId(1),
        column_order: order,
        column_name: name.into(),
        column_type: ty.into(),
        initial_default: None,
        default_value: None,
        nulls_allowed: true,
        parent_column: None,
        default_value_type: None,
        default_value_dialect: None,
    }
}

fn child_col(id: i64, order: i64, name: &str, ty: &str, parent: i64) -> ColumnEntry {
    let mut col = col(id, order, name, ty);
    col.parent_column = Some(ColumnId(parent));
    col
}

fn ended_col(id: i64, order: i64, name: &str, ty: &str, end: i64) -> ColumnEntry {
    let mut col = col(id, order, name, ty);
    col.validity.end = Some(SnapshotId(end));
    col
}

fn defaulted_col(
    id: i64,
    order: i64,
    name: &str,
    ty: &str,
    begin: i64,
    default: &str,
) -> ColumnEntry {
    let mut col = col(id, order, name, ty);
    col.validity.begin = SnapshotId(begin);
    col.initial_default = Some(default.into());
    col
}

fn defaulted_child_col(
    id: i64,
    order: i64,
    name: &str,
    ty: &str,
    parent: i64,
    begin: i64,
    default: &str,
) -> ColumnEntry {
    let mut col = child_col(id, order, name, ty, parent);
    col.validity.begin = SnapshotId(begin);
    col.initial_default = Some(default.into());
    col
}

fn phys(pairs: &[(i64, &str)]) -> FilePhysicalSchema {
    FilePhysicalSchema {
        by_field_id: pairs
            .iter()
            .map(|(id, ty)| {
                (
                    ColumnId(*id),
                    FilePhysicalColumn {
                        field_id: ColumnId(*id),
                        physical_name: format!("field_{id}"),
                        physical_path: vec![format!("field_{id}")],
                        physical_type: (*ty).into(),
                    },
                )
            })
            .collect(),
    }
}

#[test]
fn assembles_nested_struct_and_indexes_field_ids() {
    let cols = vec![
        col(1, 0, "id", "int64"),
        col(2, 1, "s", "struct"),
        child_col(3, 0, "a", "int32", 2),
        child_col(4, 1, "b", "varchar", 2),
    ];
    let schema = build_schema(&cols, SnapshotId(5));

    assert_eq!(schema.columns.len(), 2);
    assert_eq!(schema.columns[0].name, "id");
    assert_eq!(schema.columns[1].name, "s");
    assert_eq!(schema.columns[1].children.len(), 2);
    assert_eq!(schema.field(ColumnId(4)).unwrap().name, "b");
    assert_eq!(schema.field(ColumnId(3)).unwrap().type_name, "int32");
}

#[test]
fn assembles_list_and_map_and_indexes_nested_field_ids() {
    let cols = vec![
        col(1, 0, "items", "list"),
        child_col(2, 0, "element", "struct", 1),
        child_col(3, 0, "label", "varchar", 2),
        col(4, 1, "attrs", "map"),
        child_col(5, 0, "key", "varchar", 4),
        child_col(6, 1, "value", "int64", 4),
    ];
    let schema = build_schema(&cols, SnapshotId(5));

    assert_eq!(schema.columns.len(), 2);
    assert_eq!(schema.columns[0].ducklake_type, DuckLakeType::List);
    assert_eq!(schema.columns[0].children[0].name, "element");
    assert_eq!(schema.field(ColumnId(3)).unwrap().name, "label");
    assert_eq!(schema.columns[1].ducklake_type, DuckLakeType::Map);
    assert_eq!(schema.columns[1].children.len(), 2);
    assert_eq!(schema.field(ColumnId(6)).unwrap().type_name, "int64");
}

#[test]
fn rejects_visible_column_with_missing_parent() {
    let cols = vec![child_col(2, 0, "lost", "int64", 99)];
    let err = try_build_schema(&cols, SnapshotId(5)).unwrap_err();

    assert!(err.to_string().contains("unreachable from top-level"));
    assert!(err.to_string().contains('2'));
}

#[test]
fn rejects_visible_column_cycle() {
    let cols = vec![
        child_col(2, 0, "a", "int64", 3),
        child_col(3, 0, "b", "int64", 2),
    ];
    let err = try_build_schema(&cols, SnapshotId(5)).unwrap_err();

    assert!(err.to_string().contains("unreachable from top-level"));
    assert!(err.to_string().contains('2'));
    assert!(err.to_string().contains('3'));
}

#[test]
fn rejects_list_with_wrong_child_count() {
    let cols = vec![col(1, 0, "items", "list")];
    let err = try_build_schema(&cols, SnapshotId(5)).unwrap_err();

    assert!(err.to_string().contains("list column"));
    assert!(err.to_string().contains("exactly one child"));
}

#[test]
fn rejects_map_with_wrong_child_count() {
    let cols = vec![
        col(1, 0, "attrs", "map"),
        child_col(2, 0, "key", "varchar", 1),
    ];
    let err = try_build_schema(&cols, SnapshotId(5)).unwrap_err();

    assert!(err.to_string().contains("map column"));
    assert!(err.to_string().contains("exactly two children"));
}

#[test]
fn rejects_primitive_column_with_children() {
    let cols = vec![
        col(1, 0, "id", "int64"),
        child_col(2, 0, "nested", "int64", 1),
    ];
    let err = try_build_schema(&cols, SnapshotId(5)).unwrap_err();

    assert!(err.to_string().contains("non-nested column"));
}

#[test]
fn dropped_column_not_visible_after_end_snapshot() {
    let cols = vec![col(1, 0, "id", "int64"), ended_col(2, 1, "tmp", "int32", 3)];

    assert_eq!(build_schema(&cols, SnapshotId(2)).columns.len(), 2);
    assert_eq!(build_schema(&cols, SnapshotId(3)).columns.len(), 1);
}

#[test]
fn added_column_backfills_default_in_old_file() {
    let cols = vec![
        col(1, 0, "id", "int64"),
        defaulted_col(2, 1, "note", "varchar", 5, "n/a"),
    ];
    let schema = build_schema(&cols, SnapshotId(10));
    let file = phys(&[(1, "int64")]);
    let remap = plan_file_remap(&schema, &file, crate::types::is_valid_promotion).unwrap();

    assert_eq!(remap.sources.len(), 2);
    assert_eq!(
        remap.sources[0].source,
        FieldSource::Read {
            field_id: ColumnId(1)
        }
    );
    assert_eq!(
        remap.sources[1].source,
        FieldSource::Default {
            value: Some("n/a".into())
        }
    );
}

#[test]
fn nested_added_child_backfills_default_in_old_file() {
    let cols = vec![
        col(1, 0, "s", "struct"),
        child_col(2, 0, "a", "int32", 1),
        defaulted_child_col(3, 1, "b", "int64", 1, 5, "42"),
    ];
    let schema = build_schema(&cols, SnapshotId(10));
    let file = phys(&[(1, "struct"), (2, "int32")]);
    let remap = plan_file_remap(&schema, &file, crate::types::is_valid_promotion).unwrap();

    assert_eq!(remap.sources.len(), 3);
    assert_eq!(
        remap
            .sources
            .iter()
            .find(|source| source.field_id == ColumnId(3))
            .unwrap()
            .source,
        FieldSource::Default {
            value: Some("42".into())
        }
    );
}

#[test]
fn promoted_type_yields_cast() {
    let cols = vec![col(1, 0, "n", "int64")];
    let schema = build_schema(&cols, SnapshotId(1));
    let file = phys(&[(1, "int32")]);
    let remap = plan_file_remap(&schema, &file, crate::types::is_valid_promotion).unwrap();

    assert_eq!(
        remap.sources[0].source,
        FieldSource::ReadAndCast {
            field_id: ColumnId(1),
            from: "int32".into(),
            to: "int64".into(),
        }
    );
}

#[test]
fn illegal_promotion_yields_error() {
    let cols = vec![col(1, 0, "n", "int32")];
    let schema = build_schema(&cols, SnapshotId(1));
    let file = phys(&[(1, "int64")]);
    let err = plan_file_remap(&schema, &file, crate::types::is_valid_promotion).unwrap_err();

    assert!(err.contains("not a legal promotion"));
}

#[test]
fn file_only_field_is_ignored() {
    let cols = vec![col(1, 0, "id", "int64")];
    let schema = build_schema(&cols, SnapshotId(1));
    let file = phys(&[(1, "int64"), (9, "varchar")]);
    let remap = plan_file_remap(&schema, &file, crate::types::is_valid_promotion).unwrap();

    assert_eq!(remap.sources.len(), 1);
    assert_eq!(remap.ignored_file_field_ids, vec![ColumnId(9)]);
}

#[test]
fn nested_file_only_field_is_ignored() {
    let cols = vec![col(1, 0, "s", "struct"), child_col(2, 0, "a", "int32", 1)];
    let schema = build_schema(&cols, SnapshotId(1));
    let file = phys(&[(1, "struct"), (2, "int32"), (9, "varchar")]);
    let remap = plan_file_remap(&schema, &file, crate::types::is_valid_promotion).unwrap();

    assert_eq!(remap.sources.len(), 2);
    assert_eq!(remap.ignored_file_field_ids, vec![ColumnId(9)]);
}
