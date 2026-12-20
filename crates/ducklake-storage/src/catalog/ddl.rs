use ducklake_catalog::DuckLakeVersion;
use uuid::Uuid;

pub(crate) use crate::ducklake_sql_string_literal as sql_string;
use crate::{
    DuckLakeCatalogInitOptions, Result, StorageError, ducklake_quote_identifier as quote_ident,
    ducklake_store_data_path,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ReferenceCatalogColumn {
    pub(crate) name: &'static str,
    pub(crate) sql_type: &'static str,
    pub(crate) primary_key: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ReferenceCatalogTable {
    pub(crate) name: &'static str,
    pub(crate) columns: &'static [ReferenceCatalogColumn],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CatalogBootstrap {
    pub(crate) snapshot_time_sql: String,
    pub(crate) schema_uuid: String,
    pub(crate) data_path: String,
    pub(crate) encrypted: bool,
    pub(crate) created_by: String,
    pub(crate) version: DuckLakeVersion,
}

impl CatalogBootstrap {
    pub(crate) fn new(
        data_path: &str,
        encrypted: bool,
        snapshot_time_sql: impl Into<String>,
        version: DuckLakeVersion,
    ) -> Self {
        Self {
            snapshot_time_sql: snapshot_time_sql.into(),
            schema_uuid: Uuid::new_v4().to_string(),
            data_path: ducklake_store_data_path(data_path),
            encrypted,
            created_by: format!("datafusion-ducklake-provider {}", env!("CARGO_PKG_VERSION")),
            version,
        }
    }
}

pub(crate) fn bootstrap_from_options(
    options: &DuckLakeCatalogInitOptions,
    default_data_path: Option<&str>,
    snapshot_time_sql: impl Into<String>,
) -> Result<CatalogBootstrap> {
    let data_path = options
        .data_path
        .as_deref()
        .or(default_data_path)
        .ok_or_else(|| {
            StorageError::Backend(
                "Attempting to create a new DuckLake catalog but DATA_PATH is not set".into(),
            )
        })?;
    Ok(CatalogBootstrap::new(
        data_path,
        options.encrypted.unwrap_or(false),
        snapshot_time_sql,
        options
            .ducklake_version
            .or(options.default_new_catalog_version)
            .unwrap_or(DuckLakeVersion::LATEST),
    ))
}

macro_rules! col {
    ($name:literal, $ty:literal) => {
        ReferenceCatalogColumn {
            name: $name,
            sql_type: $ty,
            primary_key: false,
        }
    };
    ($name:literal, $ty:literal, pk) => {
        ReferenceCatalogColumn {
            name: $name,
            sql_type: $ty,
            primary_key: true,
        }
    };
}

// Source of truth: external-projects/ducklake/src/storage/ducklake_metadata_manager.cpp,
// DuckLakeMetadataManager::InitializeDuckLake.
pub(crate) const REFERENCE_CATALOG_TABLES: &[ReferenceCatalogTable] = &[
    ReferenceCatalogTable {
        name: "ducklake_metadata",
        columns: &[
            col!("key", "VARCHAR NOT NULL"),
            col!("value", "VARCHAR NOT NULL"),
            col!("scope", "VARCHAR"),
            col!("scope_id", "BIGINT"),
        ],
    },
    ReferenceCatalogTable {
        name: "ducklake_snapshot",
        columns: &[
            col!("snapshot_id", "BIGINT", pk),
            col!("snapshot_time", "TIMESTAMPTZ"),
            col!("schema_version", "BIGINT"),
            col!("next_catalog_id", "BIGINT"),
            col!("next_file_id", "BIGINT"),
        ],
    },
    ReferenceCatalogTable {
        name: "ducklake_snapshot_changes",
        columns: &[
            col!("snapshot_id", "BIGINT", pk),
            col!("changes_made", "VARCHAR"),
            col!("author", "VARCHAR"),
            col!("commit_message", "VARCHAR"),
            col!("commit_extra_info", "VARCHAR"),
        ],
    },
    ReferenceCatalogTable {
        name: "ducklake_schema",
        columns: &[
            col!("schema_id", "BIGINT", pk),
            col!("schema_uuid", "UUID"),
            col!("begin_snapshot", "BIGINT"),
            col!("end_snapshot", "BIGINT"),
            col!("schema_name", "VARCHAR"),
            col!("path", "VARCHAR"),
            col!("path_is_relative", "BOOLEAN"),
        ],
    },
    ReferenceCatalogTable {
        name: "ducklake_table",
        columns: &[
            col!("table_id", "BIGINT"),
            col!("table_uuid", "UUID"),
            col!("begin_snapshot", "BIGINT"),
            col!("end_snapshot", "BIGINT"),
            col!("schema_id", "BIGINT"),
            col!("table_name", "VARCHAR"),
            col!("path", "VARCHAR"),
            col!("path_is_relative", "BOOLEAN"),
        ],
    },
    ReferenceCatalogTable {
        name: "ducklake_view",
        columns: &[
            col!("view_id", "BIGINT"),
            col!("view_uuid", "UUID"),
            col!("begin_snapshot", "BIGINT"),
            col!("end_snapshot", "BIGINT"),
            col!("schema_id", "BIGINT"),
            col!("view_name", "VARCHAR"),
            col!("dialect", "VARCHAR"),
            col!("sql", "VARCHAR"),
            col!("column_aliases", "VARCHAR"),
        ],
    },
    ReferenceCatalogTable {
        name: "ducklake_tag",
        columns: &[
            col!("object_id", "BIGINT"),
            col!("begin_snapshot", "BIGINT"),
            col!("end_snapshot", "BIGINT"),
            col!("key", "VARCHAR"),
            col!("value", "VARCHAR"),
        ],
    },
    ReferenceCatalogTable {
        name: "ducklake_column_tag",
        columns: &[
            col!("table_id", "BIGINT"),
            col!("column_id", "BIGINT"),
            col!("begin_snapshot", "BIGINT"),
            col!("end_snapshot", "BIGINT"),
            col!("key", "VARCHAR"),
            col!("value", "VARCHAR"),
        ],
    },
    ReferenceCatalogTable {
        name: "ducklake_data_file",
        columns: &[
            col!("data_file_id", "BIGINT", pk),
            col!("table_id", "BIGINT"),
            col!("begin_snapshot", "BIGINT"),
            col!("end_snapshot", "BIGINT"),
            col!("file_order", "BIGINT"),
            col!("path", "VARCHAR"),
            col!("path_is_relative", "BOOLEAN"),
            col!("file_format", "VARCHAR"),
            col!("record_count", "BIGINT"),
            col!("file_size_bytes", "BIGINT"),
            col!("footer_size", "BIGINT"),
            col!("row_id_start", "BIGINT"),
            col!("partition_id", "BIGINT"),
            col!("encryption_key", "VARCHAR"),
            col!("mapping_id", "BIGINT"),
            col!("partial_max", "BIGINT"),
        ],
    },
    ReferenceCatalogTable {
        name: "ducklake_file_column_stats",
        columns: &[
            col!("data_file_id", "BIGINT"),
            col!("table_id", "BIGINT"),
            col!("column_id", "BIGINT"),
            col!("column_size_bytes", "BIGINT"),
            col!("value_count", "BIGINT"),
            col!("null_count", "BIGINT"),
            col!("min_value", "VARCHAR"),
            col!("max_value", "VARCHAR"),
            col!("contains_nan", "BOOLEAN"),
            col!("extra_stats", "VARCHAR"),
        ],
    },
    ReferenceCatalogTable {
        name: "ducklake_file_variant_stats",
        columns: &[
            col!("data_file_id", "BIGINT"),
            col!("table_id", "BIGINT"),
            col!("column_id", "BIGINT"),
            col!("variant_path", "VARCHAR"),
            col!("shredded_type", "VARCHAR"),
            col!("column_size_bytes", "BIGINT"),
            col!("value_count", "BIGINT"),
            col!("null_count", "BIGINT"),
            col!("min_value", "VARCHAR"),
            col!("max_value", "VARCHAR"),
            col!("contains_nan", "BOOLEAN"),
            col!("extra_stats", "VARCHAR"),
        ],
    },
    ReferenceCatalogTable {
        name: "ducklake_delete_file",
        columns: &[
            col!("delete_file_id", "BIGINT", pk),
            col!("table_id", "BIGINT"),
            col!("begin_snapshot", "BIGINT"),
            col!("end_snapshot", "BIGINT"),
            col!("data_file_id", "BIGINT"),
            col!("path", "VARCHAR"),
            col!("path_is_relative", "BOOLEAN"),
            col!("format", "VARCHAR"),
            col!("delete_count", "BIGINT"),
            col!("file_size_bytes", "BIGINT"),
            col!("footer_size", "BIGINT"),
            col!("encryption_key", "VARCHAR"),
            col!("partial_max", "BIGINT"),
        ],
    },
    ReferenceCatalogTable {
        name: "ducklake_column",
        columns: &[
            col!("column_id", "BIGINT"),
            col!("begin_snapshot", "BIGINT"),
            col!("end_snapshot", "BIGINT"),
            col!("table_id", "BIGINT"),
            col!("column_order", "BIGINT"),
            col!("column_name", "VARCHAR"),
            col!("column_type", "VARCHAR"),
            col!("initial_default", "VARCHAR"),
            col!("default_value", "VARCHAR"),
            col!("nulls_allowed", "BOOLEAN"),
            col!("parent_column", "BIGINT"),
            col!("default_value_type", "VARCHAR"),
            col!("default_value_dialect", "VARCHAR"),
        ],
    },
    ReferenceCatalogTable {
        name: "ducklake_table_stats",
        columns: &[
            col!("table_id", "BIGINT"),
            col!("record_count", "BIGINT"),
            col!("next_row_id", "BIGINT"),
            col!("file_size_bytes", "BIGINT"),
        ],
    },
    ReferenceCatalogTable {
        name: "ducklake_table_column_stats",
        columns: &[
            col!("table_id", "BIGINT"),
            col!("column_id", "BIGINT"),
            col!("contains_null", "BOOLEAN"),
            col!("contains_nan", "BOOLEAN"),
            col!("min_value", "VARCHAR"),
            col!("max_value", "VARCHAR"),
            col!("extra_stats", "VARCHAR"),
        ],
    },
    ReferenceCatalogTable {
        name: "ducklake_partition_info",
        columns: &[
            col!("partition_id", "BIGINT"),
            col!("table_id", "BIGINT"),
            col!("begin_snapshot", "BIGINT"),
            col!("end_snapshot", "BIGINT"),
        ],
    },
    ReferenceCatalogTable {
        name: "ducklake_partition_column",
        columns: &[
            col!("partition_id", "BIGINT"),
            col!("table_id", "BIGINT"),
            col!("partition_key_index", "BIGINT"),
            col!("column_id", "BIGINT"),
            col!("transform", "VARCHAR"),
        ],
    },
    ReferenceCatalogTable {
        name: "ducklake_file_partition_value",
        columns: &[
            col!("data_file_id", "BIGINT"),
            col!("table_id", "BIGINT"),
            col!("partition_key_index", "BIGINT"),
            col!("partition_value", "VARCHAR"),
        ],
    },
    ReferenceCatalogTable {
        name: "ducklake_files_scheduled_for_deletion",
        columns: &[
            col!("data_file_id", "BIGINT"),
            col!("path", "VARCHAR"),
            col!("path_is_relative", "BOOLEAN"),
            col!("schedule_start", "TIMESTAMPTZ"),
        ],
    },
    ReferenceCatalogTable {
        name: "ducklake_inlined_data_tables",
        columns: &[
            col!("table_id", "BIGINT"),
            col!("table_name", "VARCHAR"),
            col!("schema_version", "BIGINT"),
        ],
    },
    ReferenceCatalogTable {
        name: "ducklake_column_mapping",
        columns: &[
            col!("mapping_id", "BIGINT"),
            col!("table_id", "BIGINT"),
            col!("type", "VARCHAR"),
        ],
    },
    ReferenceCatalogTable {
        name: "ducklake_name_mapping",
        columns: &[
            col!("mapping_id", "BIGINT"),
            col!("column_id", "BIGINT"),
            col!("source_name", "VARCHAR"),
            col!("target_field_id", "BIGINT"),
            col!("parent_column", "BIGINT"),
            col!("is_partition", "BOOLEAN"),
        ],
    },
    ReferenceCatalogTable {
        name: "ducklake_schema_versions",
        columns: &[
            col!("begin_snapshot", "BIGINT"),
            col!("schema_version", "BIGINT"),
            col!("table_id", "BIGINT"),
        ],
    },
    ReferenceCatalogTable {
        name: "ducklake_macro",
        columns: &[
            col!("schema_id", "BIGINT"),
            col!("macro_id", "BIGINT"),
            col!("macro_name", "VARCHAR"),
            col!("begin_snapshot", "BIGINT"),
            col!("end_snapshot", "BIGINT"),
        ],
    },
    ReferenceCatalogTable {
        name: "ducklake_macro_impl",
        columns: &[
            col!("macro_id", "BIGINT"),
            col!("impl_id", "BIGINT"),
            col!("dialect", "VARCHAR"),
            col!("sql", "VARCHAR"),
            col!("type", "VARCHAR"),
        ],
    },
    ReferenceCatalogTable {
        name: "ducklake_macro_parameters",
        columns: &[
            col!("macro_id", "BIGINT"),
            col!("impl_id", "BIGINT"),
            col!("column_id", "BIGINT"),
            col!("parameter_name", "VARCHAR"),
            col!("parameter_type", "VARCHAR"),
            col!("default_value", "VARCHAR"),
            col!("default_value_type", "VARCHAR"),
        ],
    },
    ReferenceCatalogTable {
        name: "ducklake_sort_info",
        columns: &[
            col!("sort_id", "BIGINT"),
            col!("table_id", "BIGINT"),
            col!("begin_snapshot", "BIGINT"),
            col!("end_snapshot", "BIGINT"),
        ],
    },
    ReferenceCatalogTable {
        name: "ducklake_sort_expression",
        columns: &[
            col!("sort_id", "BIGINT"),
            col!("table_id", "BIGINT"),
            col!("sort_key_index", "BIGINT"),
            col!("expression", "VARCHAR"),
            col!("dialect", "VARCHAR"),
            col!("sort_direction", "VARCHAR"),
            col!("null_order", "VARCHAR"),
        ],
    },
];

#[cfg(feature = "postgres")]
pub(crate) fn render_create_schema(schema: &str) -> String {
    format!("CREATE SCHEMA IF NOT EXISTS {}", quote_ident(schema))
}

/// Columns DuckLake 1.1 appends to 1.0 metadata tables, in table order.
pub(crate) const V1_1_ADDED_COLUMNS: &[(&str, ReferenceCatalogColumn)] = &[
    ("ducklake_schema", col!("parent_schema_id", "BIGINT")),
    ("ducklake_data_file", col!("row_group_count", "BIGINT")),
    (
        "ducklake_file_column_stats",
        col!("min_is_exact", "BOOLEAN"),
    ),
    (
        "ducklake_file_column_stats",
        col!("max_is_exact", "BOOLEAN"),
    ),
    ("ducklake_delete_file", col!("row_group_count", "BIGINT")),
    (
        "ducklake_table_column_stats",
        col!("min_is_exact", "BOOLEAN"),
    ),
    (
        "ducklake_table_column_stats",
        col!("max_is_exact", "BOOLEAN"),
    ),
];

/// Metadata tables introduced by DuckLake 1.1.
pub(crate) const V1_1_ADDED_TABLES: &[ReferenceCatalogTable] = &[ReferenceCatalogTable {
    name: "ducklake_view_column_tag",
    columns: &[
        col!("view_id", "BIGINT"),
        col!("column_name", "VARCHAR"),
        col!("begin_snapshot", "BIGINT"),
        col!("end_snapshot", "BIGINT"),
        col!("key", "VARCHAR"),
        col!("value", "VARCHAR"),
    ],
}];

pub(crate) fn render_create_table_statements(
    qualifier: Option<&str>,
    version: DuckLakeVersion,
) -> Vec<String> {
    let v1_1 = version.supports_v1_1_metadata();
    let mut statements: Vec<String> = REFERENCE_CATALOG_TABLES
        .iter()
        .map(|table| {
            let added = V1_1_ADDED_COLUMNS
                .iter()
                .filter(|(name, _)| v1_1 && *name == table.name)
                .map(|(_, column)| column);
            render_create_table(table.name, table.columns.iter().chain(added), qualifier)
        })
        .collect();
    if v1_1 {
        statements.extend(
            V1_1_ADDED_TABLES
                .iter()
                .map(|table| render_create_table(table.name, table.columns.iter(), qualifier)),
        );
    }
    statements
}

/// DDL that upgrades the metadata tables of a 1.0 catalog to the 1.1 layout.
pub(crate) fn render_v1_1_upgrade_statements(qualifier: Option<&str>) -> Vec<String> {
    let mut statements: Vec<String> = V1_1_ADDED_COLUMNS
        .iter()
        .map(|(table, column)| {
            format!(
                "ALTER TABLE {} ADD COLUMN {} {}",
                qualified_table(table, qualifier),
                column.name,
                column.sql_type
            )
        })
        .collect();
    statements.extend(
        V1_1_ADDED_TABLES
            .iter()
            .map(|table| render_create_table(table.name, table.columns.iter(), qualifier)),
    );
    statements
}

/// Column lists for INSERTs into tables that gained columns in DuckLake 1.1.
/// Naming the 1.0 columns keeps one statement valid for both layouts; the
/// 1.1 columns default to NULL, which the format defines as "unknown".
pub(crate) const SCHEMA_INSERT_COLUMNS: &str =
    "schema_id, schema_uuid, begin_snapshot, end_snapshot, schema_name, path, path_is_relative";
pub(crate) const DATA_FILE_INSERT_COLUMNS: &str = "data_file_id, table_id, begin_snapshot, \
     end_snapshot, file_order, path, path_is_relative, file_format, record_count, \
     file_size_bytes, footer_size, row_id_start, partition_id, encryption_key, mapping_id, \
     partial_max";
pub(crate) const DELETE_FILE_INSERT_COLUMNS: &str = "delete_file_id, table_id, begin_snapshot, \
     end_snapshot, data_file_id, path, path_is_relative, format, delete_count, file_size_bytes, \
     footer_size, encryption_key, partial_max";
pub(crate) const FILE_COLUMN_STATS_INSERT_COLUMNS: &str = "data_file_id, table_id, column_id, \
     column_size_bytes, value_count, null_count, min_value, max_value, contains_nan, extra_stats";
pub(crate) const TABLE_COLUMN_STATS_INSERT_COLUMNS: &str =
    "table_id, column_id, contains_null, contains_nan, min_value, max_value, extra_stats";

pub(crate) fn render_bootstrap_statements(
    qualifier: Option<&str>,
    bootstrap: &CatalogBootstrap,
) -> Vec<String> {
    let snapshot = qualified_table("ducklake_snapshot", qualifier);
    let snapshot_changes = qualified_table("ducklake_snapshot_changes", qualifier);
    let metadata = qualified_table("ducklake_metadata", qualifier);
    let schema = qualified_table("ducklake_schema", qualifier);
    let created_schema = sql_string("created_schema:\"main\"");
    let version = sql_string(bootstrap.version.as_str());
    let created_by = sql_string(&bootstrap.created_by);
    let data_path = sql_string(&bootstrap.data_path);
    let encrypted = sql_string(if bootstrap.encrypted { "true" } else { "false" });
    let schema_uuid = sql_string(&bootstrap.schema_uuid);

    vec![
        format!(
            "INSERT INTO {snapshot} VALUES (0, {}, 0, 1, 0)",
            bootstrap.snapshot_time_sql
        ),
        format!("INSERT INTO {snapshot_changes} VALUES (0, {created_schema}, NULL, NULL, NULL)"),
        format!(
            "INSERT INTO {metadata} (key, value) VALUES \
             ('version', {version}), \
             ('created_by', {created_by}), \
             ('data_path', {data_path}), \
             ('encrypted', {encrypted})"
        ),
        format!(
            "INSERT INTO {schema} ({SCHEMA_INSERT_COLUMNS}) \
             VALUES (0, {schema_uuid}, 0, NULL, 'main', 'main/', true)"
        ),
    ]
}

pub(crate) fn render_initialization_statements(
    qualifier: Option<&str>,
    bootstrap: &CatalogBootstrap,
) -> Vec<String> {
    let mut statements = render_create_table_statements(qualifier, bootstrap.version);
    statements.extend(render_bootstrap_statements(qualifier, bootstrap));
    statements
}

#[cfg(any(feature = "sqlite", feature = "duckdb", feature = "postgres"))]
pub(crate) fn render_initialization_batch(
    qualifier: Option<&str>,
    bootstrap: &CatalogBootstrap,
) -> String {
    let statements = render_initialization_statements(qualifier, bootstrap);
    statements
        .into_iter()
        .map(|statement| format!("{statement};"))
        .collect::<Vec<_>>()
        .join("\n")
}

fn render_create_table<'a>(
    name: &str,
    columns: impl Iterator<Item = &'a ReferenceCatalogColumn>,
    qualifier: Option<&str>,
) -> String {
    let columns = columns
        .map(|column| {
            let primary_key = if column.primary_key {
                " PRIMARY KEY"
            } else {
                ""
            };
            format!("{} {}{primary_key}", column.name, column.sql_type)
        })
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "CREATE TABLE {}({columns})",
        qualified_table(name, qualifier)
    )
}

pub(crate) fn qualified_table(table: &str, qualifier: Option<&str>) -> String {
    qualifier
        .map(|qualifier| format!("{}.{}", quote_ident(qualifier), table))
        .unwrap_or_else(|| table.to_string())
}

#[cfg(test)]
#[path = "ddl/tests.rs"]
mod tests;
