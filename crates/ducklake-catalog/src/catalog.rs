use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SnapshotId(pub i64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SchemaId(pub i64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TableId(pub i64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ViewId(pub i64);

/// `column_id` in `ducklake_column`. This is also the Parquet field id.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ColumnId(pub i64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct DataFileId(pub i64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct DeleteFileId(pub i64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MappingId(pub i64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PartitionId(pub i64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SortId(pub i64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MacroId(pub i64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MacroImplId(pub i64);

/// The `[begin_snapshot, end_snapshot)` visibility window used by versioned
/// DuckLake catalog rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Validity {
    pub begin: SnapshotId,
    pub end: Option<SnapshotId>,
}

impl Validity {
    #[inline]
    pub fn visible_at(&self, s: SnapshotId) -> bool {
        s >= self.begin && self.end.is_none_or(|e| s < e)
    }
}

#[derive(Debug, Clone)]
pub struct Snapshot {
    pub snapshot_id: SnapshotId,
    /// Micros since epoch, UTC. Phase 1 only needs latest/version selectors.
    pub snapshot_time: i64,
    pub schema_version: i64,
    pub next_catalog_id: i64,
    pub next_file_id: i64,
}

#[derive(Debug, Clone)]
pub struct SnapshotChange {
    pub snapshot_id: SnapshotId,
    pub changes_made: Option<String>,
    pub author: Option<String>,
    pub commit_message: Option<String>,
    pub commit_extra_info: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedSnapshotChange {
    pub change_type: String,
    pub change_value: String,
}

#[derive(Debug, Clone, Copy)]
pub enum SnapshotSelector {
    Latest,
    Version(SnapshotId),
    AsOf(i64),
}

#[derive(Debug, Clone)]
pub struct SchemaEntry {
    pub schema_id: SchemaId,
    pub schema_uuid: String,
    pub validity: Validity,
    /// The name the schema is addressed by. For a nested schema this is the
    /// names in `schema_path` joined with dots, such as `sales.europe`.
    pub schema_name: String,
    pub path: Option<String>,
    pub path_is_relative: bool,
    /// The parent of a nested schema. Nested schemas need DuckLake 1.1.
    pub parent_schema_id: Option<SchemaId>,
    /// The schema's own name preceded by the names of its ancestors,
    /// outermost first. A schema that is not nested has one element.
    pub schema_path: Vec<String>,
}

impl SchemaEntry {
    /// The schema's own name, without the names of its ancestors.
    pub fn local_name(&self) -> &str {
        self.schema_path
            .last()
            .map(String::as_str)
            .unwrap_or(&self.schema_name)
    }
}

/// Gives nested schemas their dotted `schema_name` and their `schema_path`.
///
/// Takes the schemas visible at one snapshot, each named by its own name, and
/// returns them ordered by name. A schema whose parent is not among them is
/// left out, together with its descendants.
pub fn qualify_nested_schemas(schemas: Vec<SchemaEntry>) -> Vec<SchemaEntry> {
    if schemas
        .iter()
        .all(|schema| schema.parent_schema_id.is_none())
    {
        return schemas;
    }
    let parents: std::collections::HashMap<SchemaId, (String, Option<SchemaId>)> = schemas
        .iter()
        .map(|schema| {
            (
                schema.schema_id,
                (schema.local_name().to_string(), schema.parent_schema_id),
            )
        })
        .collect();
    let mut qualified: Vec<SchemaEntry> = schemas
        .into_iter()
        .filter_map(|mut schema| {
            let mut path = vec![schema.local_name().to_string()];
            let mut parent = schema.parent_schema_id;
            while let Some(parent_id) = parent {
                // A path longer than the schema count means a parent cycle.
                if path.len() > parents.len() {
                    return None;
                }
                let (name, grandparent) = parents.get(&parent_id)?;
                path.push(name.clone());
                parent = *grandparent;
            }
            path.reverse();
            schema.schema_name = path.join(".");
            schema.schema_path = path;
            Some(schema)
        })
        .collect();
    qualified.sort_by(|left, right| left.schema_name.cmp(&right.schema_name));
    qualified
}

#[derive(Debug, Clone)]
pub struct TableEntry {
    pub table_id: TableId,
    pub table_uuid: String,
    pub validity: Validity,
    pub schema_id: SchemaId,
    pub table_name: String,
    pub path: Option<String>,
    pub path_is_relative: bool,
}

#[derive(Debug, Clone)]
pub struct ViewEntry {
    pub view_id: ViewId,
    pub view_uuid: String,
    pub validity: Validity,
    pub schema_id: SchemaId,
    pub view_name: String,
    pub dialect: Option<String>,
    pub sql: String,
    pub column_aliases: Option<String>,
}

#[derive(Debug, Clone)]
pub struct TagEntry {
    pub object_id: i64,
    pub validity: Validity,
    pub key: String,
    pub value: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ColumnTagEntry {
    pub table_id: TableId,
    pub column_id: ColumnId,
    pub validity: Validity,
    pub key: String,
    pub value: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ColumnEntry {
    pub column_id: ColumnId,
    pub validity: Validity,
    pub table_id: TableId,
    pub column_order: i64,
    pub column_name: String,
    pub column_type: String,
    pub initial_default: Option<String>,
    pub default_value: Option<String>,
    pub nulls_allowed: bool,
    pub parent_column: Option<ColumnId>,
    pub default_value_type: Option<String>,
    pub default_value_dialect: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ColumnMapping {
    pub mapping_id: MappingId,
    pub table_id: TableId,
    pub mapping_type: String,
}

#[derive(Debug, Clone)]
pub struct NameMappingEntry {
    pub mapping_id: MappingId,
    pub column_id: ColumnId,
    pub source_name: String,
    pub target_field_id: ColumnId,
    pub parent_column: Option<ColumnId>,
    pub is_partition: bool,
}

#[derive(Debug, Clone)]
pub struct DataFile {
    pub data_file_id: DataFileId,
    pub table_id: TableId,
    pub validity: Validity,
    pub file_order: Option<i64>,
    pub path: String,
    pub path_is_relative: bool,
    pub file_format: String,
    pub record_count: i64,
    pub file_size_bytes: i64,
    pub footer_size: Option<i64>,
    pub row_id_start: Option<i64>,
    pub partition_id: Option<PartitionId>,
    pub encryption_key: Option<String>,
    pub mapping_id: Option<MappingId>,
    pub partial_max: Option<SnapshotId>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeleteFormat {
    Parquet,
    Puffin,
    Unknown(String),
}

#[derive(Debug, Clone)]
pub struct DeleteFile {
    pub delete_file_id: DeleteFileId,
    pub table_id: TableId,
    pub validity: Validity,
    pub data_file_id: DataFileId,
    pub path: String,
    pub path_is_relative: bool,
    pub format: DeleteFormat,
    pub delete_count: i64,
    pub file_size_bytes: i64,
    pub footer_size: Option<i64>,
    pub encryption_key: Option<String>,
    pub partial_max: Option<SnapshotId>,
}

#[derive(Debug, Clone)]
pub struct InlinedFileDeletion {
    pub data_file_id: DataFileId,
    pub row_id: i64,
    pub begin_snapshot: SnapshotId,
}

#[derive(Debug, Clone)]
pub struct FileColumnStats {
    pub data_file_id: DataFileId,
    pub table_id: TableId,
    pub column_id: ColumnId,
    pub column_size_bytes: Option<i64>,
    pub value_count: Option<i64>,
    pub null_count: Option<i64>,
    pub min_value: Option<String>,
    pub max_value: Option<String>,
    pub contains_nan: Option<bool>,
    pub extra_stats: Option<String>,
    /// Whether `min_value` is an actual value of the column and not a
    /// shortened lower bound. `None` is unknown; DuckLake 1.1 catalogs only.
    pub min_is_exact: Option<bool>,
    /// Like `min_is_exact`, for `max_value`.
    pub max_is_exact: Option<bool>,
}

#[derive(Debug, Clone)]
pub struct FileVariantStats {
    pub data_file_id: DataFileId,
    pub table_id: TableId,
    pub column_id: ColumnId,
    pub variant_path: String,
    pub shredded_type: String,
    pub column_size_bytes: Option<i64>,
    pub value_count: Option<i64>,
    pub null_count: Option<i64>,
    pub min_value: Option<String>,
    pub max_value: Option<String>,
    pub contains_nan: Option<bool>,
    pub extra_stats: Option<String>,
}

#[derive(Debug, Clone)]
pub struct TableStats {
    pub table_id: TableId,
    pub record_count: i64,
    pub next_row_id: i64,
    pub file_size_bytes: i64,
}

#[derive(Debug, Clone)]
pub struct TableColumnStats {
    pub table_id: TableId,
    pub column_id: ColumnId,
    pub contains_null: Option<bool>,
    pub contains_nan: Option<bool>,
    pub min_value: Option<String>,
    pub max_value: Option<String>,
    pub extra_stats: Option<String>,
    /// Exactness of a bound this commit sets. When written, a bound that
    /// keeps its value keeps its stored exactness. DuckLake 1.1 catalogs only.
    pub min_is_exact: Option<bool>,
    pub max_is_exact: Option<bool>,
}

/// Whether every appended bound is known to be exact; `None` when the
/// appended files do not record exactness.
fn appended_bounds_exact(appended: &[&FileColumnStats], is_min: bool) -> Option<bool> {
    let mut known = false;
    let mut exact = true;
    for stats in appended {
        let (bound, is_exact) = if is_min {
            (&stats.min_value, stats.min_is_exact)
        } else {
            (&stats.max_value, stats.max_is_exact)
        };
        if bound.is_none() {
            continue;
        }
        // One bound of unknown exactness makes the merged bound unknown.
        exact &= is_exact?;
        known = true;
    }
    known.then_some(exact)
}

pub fn merge_table_column_stats_for_append(
    existing: Option<&TableColumnStats>,
    table_id: TableId,
    column_id: ColumnId,
    column_type: &crate::DuckLakeType,
    appended: &[&FileColumnStats],
    appended_variant: &[&FileVariantStats],
    appended_file_count: usize,
) -> TableColumnStats {
    merge_table_column_stats_with_live_values(
        existing,
        table_id,
        column_id,
        column_type,
        appended,
        appended_variant,
        appended_file_count,
        false,
    )
}

/// Whether the committed stats of a column cannot tell a column whose
/// values are all NULL from one whose bounds were dropped, as DuckDB drops
/// a bound that contains a NUL byte: the row records no bound and no extra
/// stats, and does not rule out NULL values. The live data of the table
/// tells them apart.
pub fn table_column_bounds_ambiguous(existing: &TableColumnStats) -> bool {
    existing.min_value.is_none()
        && existing.max_value.is_none()
        && existing.extra_stats.is_none()
        && existing.contains_null != Some(false)
}

/// Like [`merge_table_column_stats_for_append`], given whether the live
/// data of the table holds a non-NULL value of the column, which decides
/// columns whose committed bounds are ambiguous
/// ([`table_column_bounds_ambiguous`]): their bounds are unknown when it
/// does, and all values so far were NULL when it does not.
#[allow(clippy::too_many_arguments)]
pub fn merge_table_column_stats_with_live_values(
    existing: Option<&TableColumnStats>,
    table_id: TableId,
    column_id: ColumnId,
    column_type: &crate::DuckLakeType,
    appended: &[&FileColumnStats],
    appended_variant: &[&FileVariantStats],
    appended_file_count: usize,
    existing_holds_values: bool,
) -> TableColumnStats {
    let contains_null = merge_maybe_true_values(
        existing.and_then(|stats| stats.contains_null),
        existing.is_some(),
        appended
            .iter()
            .map(|stats| stats.null_count.map(|count| count > 0)),
    );
    let contains_nan = merge_maybe_true_values(
        existing.and_then(|stats| stats.contains_nan),
        existing.is_some(),
        appended.iter().map(|stats| stats.contains_nan),
    );
    let min_value = merge_table_column_bound(
        existing.and_then(|stats| stats.min_value.as_deref()),
        existing_bound_unknown(existing, true, existing_holds_values),
        appended,
        column_type,
        true,
    );
    let max_value = merge_table_column_bound(
        existing.and_then(|stats| stats.max_value.as_deref()),
        existing_bound_unknown(existing, false, existing_holds_values),
        appended,
        column_type,
        false,
    );

    TableColumnStats {
        table_id,
        column_id,
        contains_null,
        contains_nan,
        min_value,
        max_value,
        extra_stats: merge_table_column_extra_stats(
            existing,
            column_type,
            appended,
            appended_variant,
            appended_file_count,
        ),
        min_is_exact: appended_bounds_exact(appended, true),
        max_is_exact: appended_bounds_exact(appended, false),
    }
}

/// Whether the committed bound of a column is unknown, as DuckDB decides:
/// a missing bound is unknown when the other bound or extra stats are
/// recorded, and a column with neither is unknown unless its values were
/// all NULL so far.
fn existing_bound_unknown(
    existing: Option<&TableColumnStats>,
    is_min: bool,
    existing_holds_values: bool,
) -> bool {
    let Some(stats) = existing else {
        return false;
    };
    let missing_bound = if is_min {
        stats.min_value.is_none()
    } else {
        stats.max_value.is_none()
    };
    if !missing_bound {
        return false;
    }
    if !table_column_bounds_ambiguous(stats) {
        return true;
    }
    existing_holds_values
}

fn merge_table_column_extra_stats(
    existing: Option<&TableColumnStats>,
    column_type: &crate::DuckLakeType,
    appended: &[&FileColumnStats],
    appended_variant: &[&FileVariantStats],
    appended_file_count: usize,
) -> Option<String> {
    match column_type {
        crate::DuckLakeType::Geometry => merge_geometry_table_extra_stats(existing, appended),
        crate::DuckLakeType::Variant => merge_variant_table_extra_stats(
            existing,
            column_type,
            appended_variant,
            appended_file_count,
        ),
        _ => None,
    }
}

#[derive(Debug, Clone, Default)]
struct GeometryTableExtraStats {
    bbox: GeometryTableBbox,
    types: BTreeSet<String>,
}

#[derive(Debug, Clone, Default)]
struct GeometryTableBbox {
    xmin: Option<f64>,
    xmax: Option<f64>,
    ymin: Option<f64>,
    ymax: Option<f64>,
    zmin: Option<f64>,
    zmax: Option<f64>,
    mmin: Option<f64>,
    mmax: Option<f64>,
}

fn merge_geometry_table_extra_stats(
    existing: Option<&TableColumnStats>,
    appended: &[&FileColumnStats],
) -> Option<String> {
    let mut merged = match existing {
        Some(stats) => parse_geometry_table_extra_stats(stats.extra_stats.as_deref()?)?,
        None => GeometryTableExtraStats::default(),
    };
    let mut has_any_stats = existing.is_some();

    for stats in appended {
        let Some(extra_stats) = stats.extra_stats.as_deref() else {
            if file_stats_may_have_non_null_values(stats) {
                return None;
            }
            continue;
        };
        let parsed = parse_geometry_table_extra_stats(extra_stats)?;
        merged.merge(parsed);
        has_any_stats = true;
    }

    if !has_any_stats || merged.types.is_empty() {
        return None;
    }
    geometry_table_extra_stats_to_json(&merged)
}

impl GeometryTableExtraStats {
    fn merge(&mut self, other: GeometryTableExtraStats) {
        self.bbox.merge(other.bbox);
        self.types.extend(other.types);
    }
}

impl GeometryTableBbox {
    fn merge(&mut self, other: GeometryTableBbox) {
        self.xmin = merge_f64_min(self.xmin, other.xmin);
        self.xmax = merge_f64_max(self.xmax, other.xmax);
        self.ymin = merge_f64_min(self.ymin, other.ymin);
        self.ymax = merge_f64_max(self.ymax, other.ymax);
        self.zmin = merge_f64_min(self.zmin, other.zmin);
        self.zmax = merge_f64_max(self.zmax, other.zmax);
        self.mmin = merge_f64_min(self.mmin, other.mmin);
        self.mmax = merge_f64_max(self.mmax, other.mmax);
    }
}

fn merge_f64_min(current: Option<f64>, next: Option<f64>) -> Option<f64> {
    match (current, next) {
        (Some(current), Some(next)) => Some(current.min(next)),
        (Some(current), None) => Some(current),
        (None, Some(next)) => Some(next),
        (None, None) => None,
    }
}

fn merge_f64_max(current: Option<f64>, next: Option<f64>) -> Option<f64> {
    match (current, next) {
        (Some(current), Some(next)) => Some(current.max(next)),
        (Some(current), None) => Some(current),
        (None, Some(next)) => Some(next),
        (None, None) => None,
    }
}

fn parse_geometry_table_extra_stats(raw: &str) -> Option<GeometryTableExtraStats> {
    let value = serde_json::from_str::<serde_json::Value>(raw).ok()?;
    let object = value.as_object()?;
    let bbox = object.get("bbox")?.as_object()?;
    let types = object.get("types")?.as_array()?;
    Some(GeometryTableExtraStats {
        bbox: GeometryTableBbox {
            xmin: geometry_bbox_value(bbox, "xmin")?,
            xmax: geometry_bbox_value(bbox, "xmax")?,
            ymin: geometry_bbox_value(bbox, "ymin")?,
            ymax: geometry_bbox_value(bbox, "ymax")?,
            zmin: geometry_bbox_value(bbox, "zmin")?,
            zmax: geometry_bbox_value(bbox, "zmax")?,
            mmin: geometry_bbox_value(bbox, "mmin")?,
            mmax: geometry_bbox_value(bbox, "mmax")?,
        },
        types: types
            .iter()
            .map(|value| value.as_str().map(str::to_string))
            .collect::<Option<BTreeSet<_>>>()?,
    })
}

fn geometry_bbox_value(
    bbox: &serde_json::Map<String, serde_json::Value>,
    key: &str,
) -> Option<Option<f64>> {
    match bbox.get(key)? {
        serde_json::Value::Null => Some(None),
        value => value.as_f64().filter(|value| value.is_finite()).map(Some),
    }
}

fn geometry_table_extra_stats_to_json(stats: &GeometryTableExtraStats) -> Option<String> {
    serde_json::to_string(&serde_json::json!({
        "bbox": {
            "xmin": geometry_json_number(stats.bbox.xmin),
            "xmax": geometry_json_number(stats.bbox.xmax),
            "ymin": geometry_json_number(stats.bbox.ymin),
            "ymax": geometry_json_number(stats.bbox.ymax),
            "zmin": geometry_json_number(stats.bbox.zmin),
            "zmax": geometry_json_number(stats.bbox.zmax),
            "mmin": geometry_json_number(stats.bbox.mmin),
            "mmax": geometry_json_number(stats.bbox.mmax),
        },
        "types": stats
            .types
            .iter()
            .cloned()
            .map(serde_json::Value::String)
            .collect::<Vec<_>>(),
    }))
    .ok()
}

fn geometry_json_number(value: Option<f64>) -> serde_json::Value {
    value
        .and_then(serde_json::Number::from_f64)
        .map(serde_json::Value::Number)
        .unwrap_or(serde_json::Value::Null)
}

#[derive(Debug, Clone)]
struct VariantTableExtraStats {
    field_name: String,
    shredded_type: String,
    null_count: Option<i64>,
    min: Option<String>,
    max: Option<String>,
    num_values: Option<i64>,
    contains_nan: Option<bool>,
    column_size_bytes: i64,
    any_valid: bool,
    extra_stats: Option<String>,
}

fn merge_variant_table_extra_stats(
    existing: Option<&TableColumnStats>,
    column_type: &crate::DuckLakeType,
    appended: &[&FileVariantStats],
    appended_file_count: usize,
) -> Option<String> {
    if !matches!(column_type, crate::DuckLakeType::Variant) || appended_file_count == 0 {
        return None;
    }

    let appended = appended_variant_stats_by_consistent_path(appended, appended_file_count);
    let merged = match existing {
        Some(stats) => {
            let existing = stats.extra_stats.as_deref()?;
            let existing = parse_variant_table_extra_stats(existing)?;
            existing
                .into_iter()
                .filter_map(|(field_name, mut entry)| {
                    let appended = appended.get(&field_name)?;
                    merge_variant_table_extra_stats_entry(&mut entry, appended)?;
                    Some((field_name, entry))
                })
                .collect::<BTreeMap<_, _>>()
        }
        None => appended
            .into_iter()
            .filter_map(|(field_name, appended)| {
                let mut entry = VariantTableExtraStats {
                    field_name: field_name.clone(),
                    shredded_type: appended.first()?.shredded_type.clone(),
                    null_count: Some(0),
                    min: None,
                    max: None,
                    num_values: Some(0),
                    contains_nan: Some(false),
                    column_size_bytes: 0,
                    any_valid: false,
                    extra_stats: appended.first()?.extra_stats.clone(),
                };
                merge_variant_table_extra_stats_entry(&mut entry, &appended)?;
                Some((field_name, entry))
            })
            .collect(),
    };

    if merged.is_empty() {
        return None;
    }

    let values = merged
        .values()
        .map(variant_table_extra_stats_to_json)
        .collect::<Option<Vec<_>>>()?;
    serde_json::to_string(&values).ok()
}

fn appended_variant_stats_by_consistent_path<'a>(
    appended: &[&'a FileVariantStats],
    appended_file_count: usize,
) -> BTreeMap<String, Vec<&'a FileVariantStats>> {
    #[derive(Default)]
    struct GroupedVariantStats<'a> {
        stats: Vec<&'a FileVariantStats>,
        file_ids: HashSet<DataFileId>,
        has_duplicate_file: bool,
    }

    let mut by_path_and_type: BTreeMap<(String, String), GroupedVariantStats<'a>> = BTreeMap::new();
    let mut types_by_path: BTreeMap<String, usize> = BTreeMap::new();
    for stats in appended {
        let group = by_path_and_type
            .entry((stats.variant_path.clone(), stats.shredded_type.clone()))
            .or_default();
        if !group.file_ids.insert(stats.data_file_id) {
            group.has_duplicate_file = true;
        }
        group.stats.push(*stats);
    }
    for path in by_path_and_type.keys().map(|(path, _)| path.clone()) {
        *types_by_path.entry(path).or_default() += 1;
    }

    by_path_and_type
        .into_iter()
        .filter_map(|((path, _), group)| {
            if !group.has_duplicate_file
                && group.file_ids.len() == appended_file_count
                && types_by_path.get(&path) == Some(&1)
            {
                Some((path, group.stats))
            } else {
                None
            }
        })
        .collect()
}

fn parse_variant_table_extra_stats(raw: &str) -> Option<BTreeMap<String, VariantTableExtraStats>> {
    let value = serde_json::from_str::<serde_json::Value>(raw).ok()?;
    let entries = value.as_array()?;
    let mut out = BTreeMap::new();
    for entry in entries {
        let object = entry.as_object()?;
        let field_name = object.get("field_name")?.as_str()?.to_string();
        let shredded_type = object.get("shredded_type")?.as_str()?.to_string();
        let ducklake_type = crate::DuckLakeType::parse(&shredded_type).ok()?;
        let parsed = VariantTableExtraStats {
            field_name: field_name.clone(),
            shredded_type,
            null_count: json_i64(object.get("null_count")),
            min: json_string(object.get("min")),
            max: json_string(object.get("max")),
            num_values: json_i64(object.get("num_values"))
                .or_else(|| json_i64(object.get("value_count"))),
            contains_nan: object
                .get("contains_nan")
                .and_then(serde_json::Value::as_bool),
            column_size_bytes: json_i64(object.get("column_size_bytes")).unwrap_or(0),
            any_valid: object
                .get("any_valid")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or_else(|| {
                    json_i64(object.get("num_values"))
                        .or_else(|| json_i64(object.get("value_count")))
                        .is_some_and(|count| count > 0)
                        || object.get("min").is_some()
                        || object.get("max").is_some()
                }),
            extra_stats: json_string(object.get("extra_stats")),
        };
        if !variant_entry_bounds_are_known_when_valid(&ducklake_type, &parsed) {
            return None;
        }
        if out.insert(field_name, parsed).is_some() {
            return None;
        }
    }
    Some(out)
}

fn json_i64(value: Option<&serde_json::Value>) -> Option<i64> {
    value.and_then(serde_json::Value::as_i64)
}

fn json_string(value: Option<&serde_json::Value>) -> Option<String> {
    value
        .and_then(serde_json::Value::as_str)
        .map(str::to_string)
}

fn merge_variant_table_extra_stats_entry(
    entry: &mut VariantTableExtraStats,
    appended: &[&FileVariantStats],
) -> Option<()> {
    let ducklake_type = crate::DuckLakeType::parse(&entry.shredded_type).ok()?;
    if !variant_entry_bounds_are_known_when_valid(&ducklake_type, entry) {
        return None;
    }

    for stats in appended {
        if stats.shredded_type != entry.shredded_type {
            return None;
        }
        let value_count = stats.value_count;
        let any_valid = value_count.is_some_and(|count| count > 0)
            || stats.min_value.is_some()
            || stats.max_value.is_some();
        if any_valid && (stats.min_value.is_none() || stats.max_value.is_none()) {
            return None;
        }

        entry.null_count = add_optional_i64(entry.null_count, stats.null_count);
        // `num_values` counts every entry at the path; a file's
        // `value_count` counts only the non-NULL ones.
        entry.num_values = add_optional_i64(
            entry.num_values,
            add_optional_i64(stats.value_count, stats.null_count),
        );
        entry.contains_nan = merge_maybe_true(entry.contains_nan, stats.contains_nan);
        entry.column_size_bytes = entry
            .column_size_bytes
            .saturating_add(stats.column_size_bytes.unwrap_or(0));
        entry.any_valid |= any_valid;

        if let Some(min) = stats.min_value.as_deref() {
            merge_variant_bound(&ducklake_type, &mut entry.min, min, true)?;
        }
        if let Some(max) = stats.max_value.as_deref() {
            merge_variant_bound(&ducklake_type, &mut entry.max, max, false)?;
        }
        if entry.extra_stats != stats.extra_stats {
            entry.extra_stats = None;
        }
    }
    Some(())
}

fn variant_entry_bounds_are_known_when_valid(
    ducklake_type: &crate::DuckLakeType,
    entry: &VariantTableExtraStats,
) -> bool {
    if !entry.any_valid {
        return true;
    }
    let Some(min) = entry.min.as_deref() else {
        return false;
    };
    let Some(max) = entry.max.as_deref() else {
        return false;
    };
    crate::StatsValue::parse_for_type(ducklake_type, min).is_ok()
        && crate::StatsValue::parse_for_type(ducklake_type, max).is_ok()
}

fn add_optional_i64(current: Option<i64>, next: Option<i64>) -> Option<i64> {
    Some(current?.saturating_add(next?))
}

fn merge_variant_bound(
    ducklake_type: &crate::DuckLakeType,
    current: &mut Option<String>,
    next_raw: &str,
    is_min: bool,
) -> Option<()> {
    let next = crate::StatsValue::parse_for_type(ducklake_type, next_raw).ok()?;
    let Some(current_raw) = current.as_deref() else {
        *current = Some(next_raw.to_string());
        return Some(());
    };
    let current_value = crate::StatsValue::parse_for_type(ducklake_type, current_raw).ok()?;
    let order = next.partial_cmp_same_kind(&current_value)?;
    let replace = if is_min {
        order == Ordering::Less
    } else {
        order == Ordering::Greater
    };
    if replace {
        *current = Some(next_raw.to_string());
    }
    Some(())
}

/// The `extra_stats` of a variant column in `ducklake_file_column_stats`:
/// the stats of its shredded paths as a JSON array, as DuckDB writes them.
pub fn variant_file_extra_stats(stats: &[FileVariantStats]) -> Option<String> {
    if stats.is_empty() {
        return None;
    }
    let values = stats
        .iter()
        .map(|stats| {
            variant_table_extra_stats_to_json(&VariantTableExtraStats {
                field_name: stats.variant_path.clone(),
                shredded_type: stats.shredded_type.clone(),
                null_count: stats.null_count,
                min: stats.min_value.clone(),
                max: stats.max_value.clone(),
                num_values: add_optional_i64(stats.value_count, stats.null_count),
                contains_nan: stats.contains_nan,
                column_size_bytes: stats.column_size_bytes.unwrap_or(0),
                any_valid: true,
                extra_stats: stats.extra_stats.clone(),
            })
        })
        .collect::<Option<Vec<_>>>()?;
    serde_json::to_string(&values).ok()
}

fn variant_table_extra_stats_to_json(entry: &VariantTableExtraStats) -> Option<serde_json::Value> {
    let mut object = serde_json::Map::new();
    object.insert(
        "field_name".to_string(),
        serde_json::Value::String(entry.field_name.clone()),
    );
    object.insert(
        "shredded_type".to_string(),
        serde_json::Value::String(entry.shredded_type.clone()),
    );
    if let Some(null_count) = entry.null_count {
        object.insert("null_count".to_string(), serde_json::json!(null_count));
    }
    if let Some(min) = &entry.min {
        object.insert("min".to_string(), serde_json::Value::String(min.clone()));
    }
    if let Some(max) = &entry.max {
        object.insert("max".to_string(), serde_json::Value::String(max.clone()));
    }
    if let Some(num_values) = entry.num_values {
        object.insert("num_values".to_string(), serde_json::json!(num_values));
    }
    if let Some(contains_nan) = entry.contains_nan {
        object.insert("contains_nan".to_string(), serde_json::json!(contains_nan));
    }
    object.insert(
        "column_size_bytes".to_string(),
        serde_json::json!(entry.column_size_bytes),
    );
    object.insert("any_valid".to_string(), serde_json::json!(entry.any_valid));
    if let Some(extra_stats) = &entry.extra_stats {
        object.insert(
            "extra_stats".to_string(),
            serde_json::Value::String(extra_stats.clone()),
        );
    }
    Some(serde_json::Value::Object(object))
}

fn merge_maybe_true(current: Option<bool>, next: Option<bool>) -> Option<bool> {
    if current == Some(true) || next == Some(true) {
        Some(true)
    } else if current == Some(false) && next == Some(false) {
        Some(false)
    } else {
        None
    }
}

fn merge_maybe_true_values<I>(initial: Option<bool>, has_initial: bool, values: I) -> Option<bool>
where
    I: IntoIterator<Item = Option<bool>>,
{
    let mut current = initial;
    let mut initialized = has_initial;
    for next in values {
        if initialized {
            current = merge_maybe_true(current, next);
        } else {
            current = next;
            initialized = true;
        }
    }
    current
}

fn merge_table_column_bound(
    existing_raw: Option<&str>,
    mut unknown: bool,
    appended: &[&FileColumnStats],
    column_type: &crate::DuckLakeType,
    is_min: bool,
) -> Option<String> {
    let mut current_raw = existing_raw.map(str::to_string);
    let mut current_value = match existing_raw {
        Some(raw) => match crate::StatsValue::parse_for_type(column_type, raw) {
            Ok(value) => Some(value),
            Err(_) => {
                unknown = true;
                None
            }
        },
        None => None,
    };

    for stats in appended {
        let raw = if is_min {
            stats.min_value.as_deref()
        } else {
            stats.max_value.as_deref()
        };
        let Some(raw) = raw else {
            if file_stats_may_have_non_null_values(stats) {
                unknown = true;
                current_raw = None;
                current_value = None;
            }
            continue;
        };
        let Ok(value) = crate::StatsValue::parse_for_type(column_type, raw) else {
            unknown = true;
            current_raw = None;
            current_value = None;
            continue;
        };
        if unknown {
            continue;
        }
        let replace = match &current_value {
            Some(current) => value
                .partial_cmp_same_kind(current)
                .is_some_and(|ordering| {
                    if is_min {
                        ordering == std::cmp::Ordering::Less
                    } else {
                        ordering == std::cmp::Ordering::Greater
                    }
                }),
            None => true,
        };
        if replace {
            current_raw = Some(raw.to_string());
            current_value = Some(value);
        }
    }

    if unknown { None } else { current_raw }
}

fn file_stats_may_have_non_null_values(stats: &FileColumnStats) -> bool {
    stats.value_count.is_none_or(|value_count| value_count > 0)
}

#[derive(Debug, Clone)]
pub struct PartitionInfo {
    pub partition_id: PartitionId,
    pub table_id: TableId,
    pub validity: Validity,
}

#[derive(Debug, Clone)]
pub struct PartitionColumn {
    pub partition_id: PartitionId,
    pub table_id: TableId,
    pub partition_key_index: i64,
    pub column_id: ColumnId,
    pub transform: PartitionTransform,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PartitionTransform {
    Identity,
    Bucket(u32),
    Year,
    Month,
    Day,
    Hour,
    /// Whole years since 1970. The `Epoch*` transforms need DuckLake 1.1.
    EpochYear,
    /// Whole months since January 1970.
    EpochMonth,
    /// Whole days since 1970-01-01.
    EpochDay,
    /// Whole hours since 1970-01-01 00:00 UTC.
    EpochHour,
}

impl PartitionTransform {
    /// The transform's name in the catalog and in data file paths. A bucket
    /// transform is named without its bucket count.
    pub fn name(&self) -> &'static str {
        match self {
            Self::Identity => "identity",
            Self::Bucket(_) => "bucket",
            Self::Year => "year",
            Self::Month => "month",
            Self::Day => "day",
            Self::Hour => "hour",
            Self::EpochYear => "epoch_year",
            Self::EpochMonth => "epoch_month",
            Self::EpochDay => "epoch_day",
            Self::EpochHour => "epoch_hour",
        }
    }

    /// Whether this is one of the transforms counting from 1970.
    pub fn is_epoch(&self) -> bool {
        matches!(
            self,
            Self::EpochYear | Self::EpochMonth | Self::EpochDay | Self::EpochHour
        )
    }

    pub fn parse(raw: &str) -> Result<Self, crate::CatalogError> {
        let value = raw.trim();
        let lower = value.to_ascii_lowercase();
        match lower.as_str() {
            "identity" => Ok(Self::Identity),
            "year" => Ok(Self::Year),
            "month" => Ok(Self::Month),
            "day" => Ok(Self::Day),
            "hour" => Ok(Self::Hour),
            "epoch_year" => Ok(Self::EpochYear),
            "epoch_month" => Ok(Self::EpochMonth),
            "epoch_day" => Ok(Self::EpochDay),
            "epoch_hour" => Ok(Self::EpochHour),
            _ if lower.starts_with("bucket(") && lower.ends_with(')') => {
                let inner = &lower[7..lower.len() - 1];
                let bucket_count = inner.trim().parse::<u32>().map_err(|_| {
                    crate::CatalogError::InvalidCatalog(format!(
                        "invalid DuckLake partition transform {raw}"
                    ))
                })?;
                if bucket_count == 0 {
                    return Err(crate::CatalogError::InvalidCatalog(format!(
                        "invalid DuckLake partition transform {raw}"
                    )));
                }
                Ok(Self::Bucket(bucket_count))
            }
            _ => Err(crate::CatalogError::InvalidCatalog(format!(
                "unsupported DuckLake partition transform {raw}"
            ))),
        }
    }
}

#[derive(Debug, Clone)]
pub struct FilePartitionValue {
    pub data_file_id: DataFileId,
    pub table_id: TableId,
    pub partition_key_index: i64,
    pub partition_value: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ResolvedFilePartitionValue {
    pub data_file_id: DataFileId,
    pub column_id: ColumnId,
    pub transform: PartitionTransform,
    pub partition_value: Option<String>,
}

#[derive(Debug, Clone)]
pub struct FileScheduledForDeletion {
    pub data_file_id: DataFileId,
    pub path: String,
    pub path_is_relative: bool,
    /// Micros since epoch, UTC.
    pub schedule_start: i64,
}

#[derive(Debug, Clone)]
pub struct SchemaVersion {
    pub begin_snapshot: SnapshotId,
    pub schema_version: i64,
    pub table_id: Option<TableId>,
}

#[derive(Debug, Clone)]
pub struct InlinedDataTableRef {
    pub table_id: TableId,
    pub table_name: String,
    pub schema_version: i64,
}

#[derive(Debug, Clone)]
pub struct ResolvedInlinedDataTable {
    pub table: InlinedDataTableRef,
    pub schema: crate::schema::TableSchema,
}

#[derive(Debug, Clone)]
pub struct MacroEntry {
    pub schema_id: SchemaId,
    pub macro_id: MacroId,
    pub macro_name: String,
    pub validity: Validity,
}

#[derive(Debug, Clone)]
pub struct MacroImpl {
    pub macro_id: MacroId,
    pub impl_id: MacroImplId,
    pub dialect: String,
    pub sql: String,
    pub macro_type: String,
}

#[derive(Debug, Clone)]
pub struct MacroParameter {
    pub macro_id: MacroId,
    pub impl_id: MacroImplId,
    pub column_id: i64,
    pub parameter_name: String,
    pub parameter_type: String,
    pub default_value: Option<String>,
    pub default_value_type: Option<String>,
}

#[derive(Debug, Clone)]
pub struct SortInfo {
    pub sort_id: SortId,
    pub table_id: TableId,
    pub validity: Validity,
}

#[derive(Debug, Clone)]
pub struct SortExpression {
    pub sort_id: SortId,
    pub table_id: TableId,
    pub sort_key_index: i64,
    pub expression: String,
    pub dialect: Option<String>,
    pub sort_direction: Option<String>,
    pub null_order: Option<String>,
}

#[derive(Debug, Clone)]
pub struct CatalogMetadata {
    pub version: String,
    pub data_path: String,
    pub encrypted: bool,
    pub raw: Vec<MetadataKv>,
}

impl CatalogMetadata {
    /// The catalog's format version, or an error if it is not supported.
    pub fn format_version(&self) -> Result<crate::DuckLakeVersion, crate::CatalogError> {
        crate::DuckLakeVersion::parse(&self.version)
    }
}

#[derive(Debug, Clone)]
pub struct MetadataKv {
    pub key: String,
    pub value: String,
    pub scope: Option<String>,
    pub scope_id: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct ResolvedFile {
    pub data: DataFile,
    pub delete: Option<DeleteFile>,
    pub inlined_deletions: Vec<InlinedFileDeletion>,
    pub mapping: Option<ResolvedMapping>,
    pub snapshot_row_filter: Option<SnapshotId>,
    pub resolved_path: String,
    pub resolved_delete_path: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ResolvedMapping {
    pub mapping_type: String,
    pub by_parent_and_name: HashMap<(Option<ColumnId>, String), ResolvedMappingTarget>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResolvedMappingTarget {
    pub mapping_column_id: ColumnId,
    pub target_field_id: ColumnId,
}

#[derive(Debug, Clone)]
pub struct TableScanPlan {
    pub schema_entry: SchemaEntry,
    pub table: TableEntry,
    pub schema: crate::schema::TableSchema,
    pub snapshot: SnapshotId,
    /// Catalog `data_path` under which this plan's files resolve. Carried so
    /// callers can enforce opt-in path containment without a second metadata
    /// load.
    pub data_path: String,
    pub files: Vec<ResolvedFile>,
    pub stats: Vec<FileColumnStats>,
    pub variant_stats: Vec<FileVariantStats>,
    pub table_column_stats: Vec<TableColumnStats>,
    pub partition_values: Vec<ResolvedFilePartitionValue>,
    pub inlined: Vec<ResolvedInlinedDataTable>,
}

pub fn resolve_snapshot(
    snapshots: &[Snapshot],
    selector: SnapshotSelector,
) -> Result<SnapshotId, crate::CatalogError> {
    match selector {
        SnapshotSelector::Latest => snapshots
            .iter()
            .map(|s| s.snapshot_id)
            .max()
            .ok_or_else(|| crate::CatalogError::NotFound("no snapshots in catalog".into())),
        SnapshotSelector::Version(v) => snapshots
            .iter()
            .find(|s| s.snapshot_id == v)
            .map(|s| s.snapshot_id)
            .ok_or_else(|| crate::CatalogError::NotFound(format!("snapshot {} not found", v.0))),
        SnapshotSelector::AsOf(t) => snapshots
            .iter()
            .filter(|s| s.snapshot_time <= t)
            .max_by_key(|s| s.snapshot_id)
            .map(|s| s.snapshot_id)
            .ok_or_else(|| crate::CatalogError::NotFound("no snapshot at or before time".into())),
    }
}

pub fn parse_snapshot_changes(raw: &str) -> Result<Vec<ParsedSnapshotChange>, crate::CatalogError> {
    let mut out = Vec::new();
    let mut pos = 0;
    let bytes = raw.as_bytes();
    while pos < raw.len() {
        let change_start = pos;
        while pos < raw.len() && bytes[pos] != b':' {
            pos += 1;
        }
        if pos >= raw.len() {
            return Err(crate::CatalogError::InvalidCatalog(format!(
                "invalid ducklake_snapshot_changes.changes_made entry {raw}"
            )));
        }
        let change_type = raw[change_start..pos].to_string();
        pos += 1;

        let value_start = pos;
        let mut in_quotes = false;
        while pos < raw.len() {
            match bytes[pos] {
                b'"' => in_quotes = !in_quotes,
                b',' if !in_quotes => break,
                _ => {}
            }
            pos += 1;
        }
        out.push(ParsedSnapshotChange {
            change_type,
            change_value: raw[value_start..pos].to_string(),
        });
        if pos < raw.len() {
            pos += 1;
        }
    }
    Ok(out)
}

pub fn resolve_files(
    data_files: &[DataFile],
    delete_files: &[DeleteFile],
    meta: &CatalogMetadata,
    table: &TableEntry,
    schema: &SchemaEntry,
    read_snapshot: SnapshotId,
) -> Result<Vec<ResolvedFile>, crate::CatalogError> {
    let mut deletes_by_file: HashMap<DataFileId, &DeleteFile> = HashMap::new();
    for delete in delete_files
        .iter()
        .filter(|d| d.validity.visible_at(read_snapshot))
    {
        if let Some(previous) = deletes_by_file.insert(delete.data_file_id, delete) {
            // The spec allows at most one active delete file per data file;
            // picking one silently would under-delete rows.
            return Err(crate::CatalogError::InvalidCatalog(format!(
                "data file {} has multiple delete files visible at snapshot {} (delete files {} and {})",
                delete.data_file_id.0,
                read_snapshot.0,
                previous.delete_file_id.0,
                delete.delete_file_id.0,
            )));
        }
    }

    let mut out: Vec<_> = data_files
        .iter()
        .filter(|f| f.validity.visible_at(read_snapshot))
        .map(|file| {
            let resolved_path =
                resolve_path(&file.path, file.path_is_relative, meta, table, schema);
            let delete = deletes_by_file
                .get(&file.data_file_id)
                .map(|d| (*d).clone());
            let resolved_delete_path = delete.as_ref().map(|delete| {
                resolve_path(&delete.path, delete.path_is_relative, meta, table, schema)
            });
            let snapshot_row_filter = match file.partial_max {
                Some(max) if max > read_snapshot => Some(read_snapshot),
                _ => None,
            };

            ResolvedFile {
                data: file.clone(),
                delete,
                inlined_deletions: Vec::new(),
                mapping: None,
                snapshot_row_filter,
                resolved_path,
                resolved_delete_path,
            }
        })
        .collect();

    out.sort_by_key(|r| r.data.file_order.unwrap_or(r.data.data_file_id.0));
    Ok(out)
}

pub fn resolve_path(
    path: &str,
    is_relative: bool,
    meta: &CatalogMetadata,
    table: &TableEntry,
    schema: &SchemaEntry,
) -> String {
    if !is_relative || is_absoluteish(path) {
        return path.to_string();
    }

    let mut base = meta.data_path.clone();
    if let Some(schema_path) = &schema.path {
        base = resolve_component(&base, schema_path, schema.path_is_relative);
    }
    if let Some(table_path) = &table.path {
        base = resolve_component(&base, table_path, table.path_is_relative);
    }
    join_path(&base, path)
}

fn resolve_component(base: &str, component: &str, is_relative: bool) -> String {
    if !is_relative || is_absoluteish(component) {
        component.to_string()
    } else {
        join_path(base, component)
    }
}

fn is_absoluteish(path: &str) -> bool {
    path.starts_with('/') || path.contains("://")
}

fn join_path(base: &str, path: &str) -> String {
    if base.is_empty() {
        return path.to_string();
    }
    if path.is_empty() {
        return base.to_string();
    }
    if base.ends_with('/') {
        format!("{base}{path}")
    } else {
        format!("{base}/{path}")
    }
}

#[cfg(test)]
#[path = "catalog/tests.rs"]
mod tests;
