use std::collections::{HashMap, HashSet};

use crate::catalog::{ColumnEntry, ColumnId, SnapshotId};
use crate::{CatalogError, DuckLakeType};

#[derive(Debug, Clone, PartialEq)]
pub struct SchemaField {
    pub field_id: ColumnId,
    pub name: String,
    pub type_name: String,
    pub ducklake_type: DuckLakeType,
    pub nulls_allowed: bool,
    pub initial_default: Option<String>,
    pub column_order: i64,
    pub children: Vec<SchemaField>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TableSchema {
    pub columns: Vec<SchemaField>,
    pub by_field_id: HashMap<ColumnId, Vec<usize>>,
}

impl TableSchema {
    pub fn field(&self, id: ColumnId) -> Option<&SchemaField> {
        let path = self.by_field_id.get(&id)?;
        let mut cur = self.columns.get(*path.first()?)?;
        for &idx in &path[1..] {
            cur = cur.children.get(idx)?;
        }
        Some(cur)
    }

    pub fn all_field_ids(&self) -> impl Iterator<Item = ColumnId> + '_ {
        self.by_field_id.keys().copied()
    }
}

pub fn build_schema(columns: &[ColumnEntry], s: SnapshotId) -> TableSchema {
    try_build_schema(columns, s).expect("invalid DuckLake schema")
}

pub fn try_build_schema(
    columns: &[ColumnEntry],
    s: SnapshotId,
) -> Result<TableSchema, CatalogError> {
    let visible: Vec<&ColumnEntry> = columns
        .iter()
        .filter(|c| c.validity.visible_at(s))
        .collect();

    let mut seen: HashMap<ColumnId, ()> = HashMap::with_capacity(visible.len());
    for col in &visible {
        if seen.insert(col.column_id, ()).is_some() {
            return Err(CatalogError::InvalidCatalog(format!(
                "two visible versions of column_id {} at snapshot {} (overlapping validity windows)",
                col.column_id.0, s.0
            )));
        }
    }

    let mut children_of: HashMap<Option<ColumnId>, Vec<&ColumnEntry>> = HashMap::new();
    for col in &visible {
        children_of.entry(col.parent_column).or_default().push(col);
    }
    for siblings in children_of.values_mut() {
        siblings.sort_by_key(|c| c.column_order);
    }

    let mut by_field_id = HashMap::new();
    let columns = assemble(None, &children_of, &mut by_field_id, &mut Vec::new())?;
    if by_field_id.len() != visible.len() {
        let mut unreachable: Vec<_> = visible
            .iter()
            .map(|col| col.column_id)
            .filter(|id| !by_field_id.contains_key(id))
            .collect();
        unreachable.sort();
        let unreachable = unreachable
            .into_iter()
            .map(|id| id.0.to_string())
            .collect::<Vec<_>>()
            .join(", ");
        return Err(CatalogError::InvalidCatalog(format!(
            "visible DuckLake columns unreachable from top-level schema at snapshot {}: {}",
            s.0, unreachable
        )));
    }

    Ok(TableSchema {
        columns,
        by_field_id,
    })
}

fn assemble(
    parent: Option<ColumnId>,
    children_of: &HashMap<Option<ColumnId>, Vec<&ColumnEntry>>,
    by_field_id: &mut HashMap<ColumnId, Vec<usize>>,
    path: &mut Vec<usize>,
) -> Result<Vec<SchemaField>, CatalogError> {
    let Some(siblings) = children_of.get(&parent) else {
        return Ok(Vec::new());
    };

    let mut out = Vec::with_capacity(siblings.len());
    for (idx, col) in siblings.iter().enumerate() {
        path.push(idx);
        by_field_id.insert(col.column_id, path.clone());

        let ducklake_type = DuckLakeType::parse(&col.column_type)?;
        let children = assemble(Some(col.column_id), children_of, by_field_id, path)?;
        validate_children(col, &ducklake_type, children.len())?;

        out.push(SchemaField {
            field_id: col.column_id,
            name: col.column_name.clone(),
            type_name: col.column_type.clone(),
            ducklake_type,
            nulls_allowed: col.nulls_allowed,
            initial_default: col.initial_default.clone(),
            column_order: col.column_order,
            children,
        });

        path.pop();
    }
    Ok(out)
}

fn validate_children(
    col: &ColumnEntry,
    ducklake_type: &DuckLakeType,
    child_count: usize,
) -> Result<(), CatalogError> {
    match ducklake_type {
        DuckLakeType::Struct => Ok(()),
        DuckLakeType::List if child_count == 1 => Ok(()),
        DuckLakeType::List => Err(CatalogError::InvalidCatalog(format!(
            "DuckLake list column {} ({}) must have exactly one child, found {}",
            col.column_name, col.column_id.0, child_count
        ))),
        DuckLakeType::Map if child_count == 2 => Ok(()),
        DuckLakeType::Map => Err(CatalogError::InvalidCatalog(format!(
            "DuckLake map column {} ({}) must have exactly two children, found {}",
            col.column_name, col.column_id.0, child_count
        ))),
        _ if child_count == 0 => Ok(()),
        _ => Err(CatalogError::InvalidCatalog(format!(
            "DuckLake non-nested column {} ({}) of type {} cannot have {} children",
            col.column_name, col.column_id.0, col.column_type, child_count
        ))),
    }
}

#[derive(Debug, Clone)]
pub struct FilePhysicalSchema {
    pub by_field_id: HashMap<ColumnId, FilePhysicalColumn>,
}

#[derive(Debug, Clone)]
pub struct FilePhysicalColumn {
    pub field_id: ColumnId,
    pub physical_name: String,
    pub physical_path: Vec<String>,
    pub physical_type: String,
}

#[derive(Debug, Clone, PartialEq)]
pub enum FieldSource {
    Read {
        field_id: ColumnId,
    },
    ReadAndCast {
        field_id: ColumnId,
        from: String,
        to: String,
    },
    Default {
        value: Option<String>,
    },
}

#[derive(Debug, Clone)]
pub struct FileRemap {
    pub sources: Vec<RemappedField>,
    pub ignored_file_field_ids: Vec<ColumnId>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RemappedField {
    pub field_id: ColumnId,
    pub name: String,
    pub source: FieldSource,
}

pub fn plan_file_remap(
    schema: &TableSchema,
    file: &FilePhysicalSchema,
    is_promotion: impl Fn(&str, &str) -> bool + Copy,
) -> Result<FileRemap, String> {
    let mut sources = Vec::new();
    for field in &schema.columns {
        walk_field(field, file, is_promotion, &mut sources)?;
    }

    let schema_ids: HashSet<ColumnId> = schema.all_field_ids().collect();
    let mut ignored_file_field_ids: Vec<_> = file
        .by_field_id
        .keys()
        .copied()
        .filter(|id| !schema_ids.contains(id))
        .collect();
    ignored_file_field_ids.sort();

    Ok(FileRemap {
        sources,
        ignored_file_field_ids,
    })
}

fn walk_field(
    field: &SchemaField,
    file: &FilePhysicalSchema,
    is_promotion: impl Fn(&str, &str) -> bool + Copy,
    out: &mut Vec<RemappedField>,
) -> Result<(), String> {
    let source = match file.by_field_id.get(&field.field_id) {
        Some(phys) => {
            if phys.physical_type == field.type_name {
                FieldSource::Read {
                    field_id: field.field_id,
                }
            } else if is_promotion(&phys.physical_type, &field.type_name) {
                FieldSource::ReadAndCast {
                    field_id: field.field_id,
                    from: phys.physical_type.clone(),
                    to: field.type_name.clone(),
                }
            } else {
                return Err(format!(
                    "field_id {} type mismatch: file has {}, schema wants {} (not a legal promotion)",
                    field.field_id.0, phys.physical_type, field.type_name
                ));
            }
        }
        None => FieldSource::Default {
            value: field.initial_default.clone(),
        },
    };

    out.push(RemappedField {
        field_id: field.field_id,
        name: field.name.clone(),
        source,
    });

    for child in &field.children {
        walk_field(child, file, is_promotion, out)?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "schema/tests.rs"]
mod tests;
