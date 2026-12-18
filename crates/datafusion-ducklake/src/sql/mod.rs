#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
use std::collections::BTreeMap;
#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
use std::collections::HashMap;
use std::collections::{BTreeSet, HashSet};
#[cfg(feature = "sqlite")]
use std::fs;
#[cfg(feature = "sqlite")]
use std::path::{Path, PathBuf};
use std::sync::Arc;
#[cfg(feature = "sqlite")]
use std::sync::Mutex;
#[cfg(feature = "sqlite")]
use std::sync::OnceLock;
#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
use std::time::{SystemTime, UNIX_EPOCH};

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
use chrono::{DateTime, NaiveDate, NaiveDateTime};
#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
use datafusion::arrow::array::{ArrayRef, BooleanArray, Int64Array, StringArray};
#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::TableProvider;
#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
use datafusion::catalog::memory::{MemTable, MemoryCatalogProviderList};
use datafusion::common::config::Dialect as DFDialect;
use datafusion::common::{DFSchema, DataFusionError, Result, ScalarValue, TableReference};
use datafusion::dataframe::DataFrame;
use datafusion::logical_expr::{EmptyRelation, LogicalPlan};
#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
use datafusion::prelude::SessionConfig;
use datafusion::prelude::SessionContext;
use datafusion::sql::parser::{ResetStatement, Statement as DFStatement};
#[cfg(feature = "sqlite")]
use datafusion::sql::sqlparser::ast::CommentObject;
use datafusion::sql::sqlparser::ast::{
    AlterColumnOperation, AlterTableOperation, ArrayElemTypeDef, Assignment, BinaryOperator,
    ColumnDef, ColumnOption, DataType as SQLDataType, Delete, ExactNumberInfo, ExceptSelectItem,
    ExcludeSelectItem, Expr as SQLExpr, FromTable, FunctionArg, FunctionArgExpr, FunctionArguments,
    Ident, IdentWithAlias, ObjectName, ObjectType, RenameSelectItem, RenameTableNameKind,
    ReplaceSelectElement, SelectItem, SelectItemQualifiedWildcardKind, Set, SetExpr,
    Statement as SQLStatement, TableAlias, TableFactor, TableWithJoins, TimezoneInfo,
    UnaryOperator, Update, UpdateTableFromKind, Value, WildcardAdditionalOptions,
};
#[cfg(feature = "sqlite")]
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
use datafusion::sql::sqlparser::dialect::{Dialect as SqlParserDialect, DuckDbDialect};
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::parser::Parser;
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};
use ducklake_catalog::PartitionTransform;
#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
use ducklake_catalog::{
    DataFileId, DuckLakeType, SchemaField, SnapshotId, SnapshotSelector, TableSchema,
    resolve_snapshot,
};
#[cfg(feature = "sqlite")]
use ducklake_storage::StorageError;
#[cfg(feature = "sqlite")]
use ducklake_storage::local_filesystem_path;
#[cfg(feature = "sqlite")]
use ducklake_storage::sqlite::{SqliteCatalog, SqliteTransactionCleanupFile};
#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
use ducklake_storage::{
    AppendFile, CatalogBackend, DuckLakeCatalogConnectionOptions, DuckLakeCatalogInitOptions,
    MetadataOptionScope, catalog_settings, current_snapshot_id, ducklake_store_data_path,
    list_options, list_snapshots, list_table_files, list_table_info, plan_table_scan,
};
#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
use crate::catalog::is_catalog_not_found;
#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
use crate::catalog::{DuckLakeCatalog, DuckLakeCatalogOptions};
#[cfg(feature = "sqlite")]
use crate::catalog::{
    register_ducklake_catalog, register_ducklake_catalog_with_transaction_virtual_columns,
};
#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
use crate::catalog::{
    register_ducklake_catalog_at_snapshot_with_options, register_ducklake_catalog_with_options,
};
#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
use crate::provider::DuckLakeTable;
use crate::provider::{
    DUCKLAKE_VIRTUAL_SCHEMA_METADATA_KEY, DUCKLAKE_VIRTUAL_SCHEMA_METADATA_VALUE,
    DuckLakeAddColumnSpec, DuckLakeColumnDefaultSpec, DuckLakePartitionSpec, DuckLakeSortSpec,
    VIRTUAL_COLUMN_NAMES,
};
#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
use crate::provider::{
    MergeAdjacentOptions, RewriteDataFilesOptions, cleanup_old_files, cleanup_orphan_files,
    expire_snapshots, flush_inlined_data_for_catalog, merge_adjacent_files_for_catalog,
    rewrite_data_files_for_catalog,
};
use ducklake_storage::ColumnTypeTree;
#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
use ducklake_storage::{CleanupOldFilesOptions, ExpireSnapshotsOptions};

#[cfg(all(
    test,
    any(
        feature = "sqlite",
        feature = "duckdb",
        feature = "postgres",
        feature = "quack"
    )
))]
use crate::config::DUCKLAKE_DEFAULT_MAX_RETRY_COUNT;
#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
use crate::config::register_ducklake_config_options;
#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
use crate::config::{
    DuckLakeConfig, DuckLakePendingCommitInfo, ensure_ducklake_config_options, parse_size_bytes,
};
use crate::config::{
    reset_ducklake_default_data_inlining_row_limit, reset_ducklake_max_retry_count,
    reset_ducklake_target_file_size,
};

include!("state.rs");
include!("frontend.rs");
include!("nested_schema.rs");
include!("attach.rs");
include!("transaction.rs");
include!("maintenance.rs");
include!("functions.rs");
include!("registry.rs");
include!("wildcard.rs");
include!("alter.rs");
include!("settings.rs");

#[cfg(all(
    test,
    any(
        feature = "sqlite",
        feature = "duckdb",
        feature = "postgres",
        feature = "quack"
    )
))]
#[path = "tests.rs"]
mod tests;
