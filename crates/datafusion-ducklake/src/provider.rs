use std::collections::{BTreeMap, BTreeSet};
use std::collections::{HashMap, HashSet};
use std::fmt::{self, Debug};
use std::fs;
use std::future::Future;
use std::io::{BufReader, BufWriter, Cursor, Read, Write};
use std::ops::{ControlFlow, Range};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::config::{DUCKLAKE_DEFAULT_MAX_RETRY_COUNT, DuckLakeConfig, parse_size_bytes};
use crate::materialize_exec::{DuckLakeMaterializeExec, MaterializeReasons, MaterializedFileSpec};
use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Datelike, NaiveDate, Timelike, Utc};
use datafusion::arrow::array::AsArray;
use datafusion::arrow::array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Date64Array, Decimal128Array,
    Decimal256Array, FixedSizeBinaryArray, Float32Array, Float64Array, Int8Array, Int16Array,
    Int32Array, Int64Array, LargeBinaryArray, LargeListArray, LargeStringArray, ListArray,
    MapArray, StringArray, StructArray, Time64MicrosecondArray, Time64NanosecondArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array, new_null_array,
};
use datafusion::arrow::compute::{
    SortColumn, SortOptions, and, cast, concat_batches, filter, filter_record_batch,
    lexsort_to_indices, take_record_batch,
};
use datafusion::arrow::datatypes::{
    DataType, Field, FieldRef, IntervalUnit, Schema, SchemaRef, TimeUnit, i256,
};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::stats::Precision;
use datafusion::common::{ColumnStatistics, DFSchema, ScalarValue, Statistics, TableReference};
use datafusion::config::ConfigOptions;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{FileScanConfigBuilder, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::SessionState;
use datafusion::execution::context::ExecutionProps;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::execution::{TaskContext, object_store::ObjectStoreUrl};
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::planner::ExprPlanner;
use datafusion::logical_expr::simplify::SimplifyContext;
use datafusion::logical_expr::{
    AggregateUDF, Expr, HigherOrderUDF, Operator, ScalarUDF, TableProviderFilterPushDown,
    TableSource, TableType, WindowUDF,
};
use datafusion::object_store::{
    Error as ObjectStoreError, ObjectStore, ObjectStoreExt, PutPayload,
    path::Path as ObjectStorePath,
};
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use datafusion::physical_expr::planner::create_physical_expr as create_runtime_physical_expr;
use datafusion::physical_expr::{LexOrdering, PhysicalExpr, PhysicalSortExpr};
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::union::UnionExec as PhysicalUnionExec;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, SendableRecordBatchStream,
};
use datafusion::sql::planner::{ContextProvider, PlannerContext, SqlToRel};
use datafusion::sql::sqlparser::ast::{Expr as SQLExpr, VisitMut, VisitorMut};
use datafusion::sql::sqlparser::dialect::DuckDbDialect;
use datafusion::sql::sqlparser::parser::Parser;
use datafusion::sql::sqlparser::tokenizer::Token;
use datafusion_datasource::file_groups::FileGroup;
use datafusion_datasource::memory::MemorySourceConfig;
use datafusion_datasource::sink::{DataSink, DataSinkExec};
use ducklake_catalog::{
    CatalogMetadata, ColumnEntry, ColumnId, DataFileId, DeleteFileId, DeleteFormat, DuckLakeType,
    FieldSource, FileColumnStats, FilePartitionValue, FilePhysicalColumn, FilePhysicalSchema,
    FileScheduledForDeletion, FileVariantStats, PartitionColumn, PartitionId, PartitionTransform,
    ResolvedFile, ResolvedFilePartitionValue, SchemaEntry, SchemaField, SchemaVersion, Snapshot,
    SnapshotId, SnapshotSelector, SortExpression, StatsValue, TableColumnStats, TableEntry,
    TableId, TableScanPlan, TableSchema, Validity, is_valid_file_read_cast, plan_file_remap,
    resolve_path, try_build_schema,
};
use ducklake_storage::{
    AddColumn, AddColumnCommit, AppendFile, CatalogBackend, CleanupFile, CleanupOldFilesOptions,
    ColumnDefaultCommit, ColumnNullabilityCommit, ColumnTypeCommit, ColumnTypeTree,
    ColumnTypeTreeCommit, CreateTableColumn, DeleteFileCommit, DropColumnCommit,
    FlushedInlinedDataCommit, FlushedInlinedFileDeletion, FlushedInlinedFileDeletionCommit,
    InlinedDataAppend, InlinedDataAppendCommit, InlinedDataBatch, InlinedDataDeletionCommit,
    InlinedFileDeletionCommit, MergeAdjacentCompactionCommit, PartitionColumnCommit,
    PartitioningCommit, RenameColumnCommit, RenameTableCommit, RewriteDataFilesCommit,
    SortExpressionCommit, SortedByCommit, StorageError, TableChangeCommit, TruncateTableCommit,
    path_is_within, physical_schema_for_file, physical_schema_from_arrow_schema, plan_table_scan,
    resolve_object_store_path,
};
use futures_util::{FutureExt, StreamExt, TryFutureExt, future::BoxFuture};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::{ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
use parquet::arrow::async_reader::{AsyncFileReader, ParquetRecordBatchStreamBuilder};
use parquet::errors::{ParquetError, Result as ParquetResult};
use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader};
use roaring::RoaringBitmap;
use tempfile::{NamedTempFile, TempPath};
use uuid::Uuid;

const PARQUET_FIELD_ID_META_KEY: &str = "PARQUET:field_id";
const DUCKLAKE_LOGICAL_TYPE_META_KEY: &str = "datafusion_ducklake_provider.logical_type";
pub(crate) const DUCKLAKE_VIRTUAL_SCHEMA_METADATA_KEY: &str =
    "datafusion_ducklake_provider.virtual_columns";
pub(crate) const DUCKLAKE_VIRTUAL_SCHEMA_METADATA_VALUE: &str = "true";
const DUCKLAKE_INTERNAL_SNAPSHOT_COLUMN: &str = "_ducklake_internal_snapshot_id";
const DUCKLAKE_INTERNAL_ROW_ID_COLUMN: &str = "_ducklake_internal_row_id";
const DUCKLAKE_DELETE_FILE_PATH_FIELD_ID: i64 = 2_147_483_546;
const DUCKLAKE_DELETE_POS_FIELD_ID: i64 = 2_147_483_545;
const DUCKLAKE_INTERNAL_ROW_ID_FIELD_ID: i64 = 2_147_483_540;
const DUCKLAKE_INTERNAL_SNAPSHOT_FIELD_ID: i64 = 2_147_483_539;
const DEFAULT_APPEND_TARGET_FILE_SIZE_BYTES: usize = 512 * 1024 * 1024;
const STAGED_PARQUET_UPLOAD_CHUNK_BYTES: usize = 8 * 1024 * 1024;
const DEFAULT_DELETE_OLDER_THAN_INTERVAL: &str = "2 days";
pub(crate) const VIRTUAL_COLUMN_FILENAME: &str = "filename";
pub(crate) const VIRTUAL_COLUMN_FILE_ROW_NUMBER: &str = "file_row_number";
pub(crate) const VIRTUAL_COLUMN_FILE_INDEX: &str = "file_index";
pub(crate) const VIRTUAL_COLUMN_ROWID: &str = "rowid";
pub(crate) const VIRTUAL_COLUMN_SNAPSHOT_ID: &str = "snapshot_id";
pub(crate) const VIRTUAL_COLUMN_NAMES: [&str; 5] = [
    VIRTUAL_COLUMN_FILENAME,
    VIRTUAL_COLUMN_FILE_ROW_NUMBER,
    VIRTUAL_COLUMN_FILE_INDEX,
    VIRTUAL_COLUMN_ROWID,
    VIRTUAL_COLUMN_SNAPSHOT_ID,
];

#[derive(Debug, Clone)]
struct DuckLakeWriteSort {
    schema: SchemaRef,
    keys: Vec<DuckLakeWriteSortKey>,
}

#[derive(Debug, Clone)]
struct DuckLakeWriteSortKey {
    expression: Arc<dyn PhysicalExpr>,
    options: SortOptions,
}

pub struct DuckLakeTable<B: ?Sized> {
    backend: Arc<B>,
    schema_name: String,
    table_name: String,
    pinned: Option<SnapshotSelector>,
    schema: SchemaRef,
    include_virtual_columns: bool,
    virtual_snapshot_null_after: Option<SnapshotId>,
    read_only: bool,
    /// The values an insert gives the columns it leaves out.
    column_defaults: HashMap<String, Expr>,
}

impl<B: ?Sized> Debug for DuckLakeTable<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DuckLakeTable")
            .field("schema_name", &self.schema_name)
            .field("table_name", &self.table_name)
            .field("pinned", &self.pinned.map(snapshot_selector_debug))
            .field("include_virtual_columns", &self.include_virtual_columns)
            .field("read_only", &self.read_only)
            .field(
                "virtual_snapshot_null_after",
                &self.virtual_snapshot_null_after,
            )
            .finish_non_exhaustive()
    }
}

impl<B: CatalogBackend + ?Sized + 'static> DuckLakeTable<B> {
    pub async fn try_new(
        backend: Arc<B>,
        schema_name: impl Into<String>,
        table_name: impl Into<String>,
        pinned: Option<SnapshotSelector>,
    ) -> Result<Self> {
        Self::try_new_inner(backend, schema_name, table_name, pinned, false, None, false).await
    }

    pub(crate) async fn try_new_with_access(
        backend: Arc<B>,
        schema_name: impl Into<String>,
        table_name: impl Into<String>,
        pinned: Option<SnapshotSelector>,
        read_only: bool,
    ) -> Result<Self> {
        Self::try_new_inner(
            backend,
            schema_name,
            table_name,
            pinned,
            false,
            None,
            read_only,
        )
        .await
    }

    pub async fn try_new_with_virtual_columns(
        backend: Arc<B>,
        schema_name: impl Into<String>,
        table_name: impl Into<String>,
        pinned: Option<SnapshotSelector>,
    ) -> Result<Self> {
        Self::try_new_inner(backend, schema_name, table_name, pinned, true, None, false).await
    }

    pub(crate) async fn try_new_with_virtual_columns_and_access(
        backend: Arc<B>,
        schema_name: impl Into<String>,
        table_name: impl Into<String>,
        pinned: Option<SnapshotSelector>,
        read_only: bool,
    ) -> Result<Self> {
        Self::try_new_inner(
            backend,
            schema_name,
            table_name,
            pinned,
            true,
            None,
            read_only,
        )
        .await
    }

    pub(crate) async fn try_new_with_virtual_columns_and_snapshot_null_after(
        backend: Arc<B>,
        schema_name: impl Into<String>,
        table_name: impl Into<String>,
        pinned: Option<SnapshotSelector>,
        snapshot_null_after: SnapshotId,
        read_only: bool,
    ) -> Result<Self> {
        Self::try_new_inner(
            backend,
            schema_name,
            table_name,
            pinned,
            true,
            Some(snapshot_null_after),
            read_only,
        )
        .await
    }

    async fn try_new_inner(
        backend: Arc<B>,
        schema_name: impl Into<String>,
        table_name: impl Into<String>,
        pinned: Option<SnapshotSelector>,
        include_virtual_columns: bool,
        virtual_snapshot_null_after: Option<SnapshotId>,
        read_only: bool,
    ) -> Result<Self> {
        let schema_name = schema_name.into();
        let table_name = table_name.into();
        let selector = pinned.unwrap_or(SnapshotSelector::Latest);
        let plan = plan_table_scan(backend.as_ref(), &schema_name, &table_name, selector)
            .await
            .map_err(to_df_err)?;
        let schema = if include_virtual_columns {
            arrow_schema_of_with_virtual_columns(&plan.schema)?
        } else {
            arrow_schema_of(&plan.schema)?
        };
        // Only a table that takes inserts needs the defaults.
        let column_defaults = if read_only || pinned.is_some() {
            HashMap::new()
        } else {
            let columns = backend
                .columns_at(plan.table.table_id, plan.snapshot)
                .await
                .map_err(to_df_err)?;
            insert_column_defaults(&columns, &schema)
        };

        Ok(Self {
            backend,
            schema_name,
            table_name,
            pinned,
            schema,
            include_virtual_columns,
            virtual_snapshot_null_after,
            read_only,
            column_defaults,
        })
    }

    fn ensure_writable(&self, operation: &str) -> Result<()> {
        if self.read_only {
            return Err(DataFusionError::Plan(format!(
                "cannot {operation} a read-only DuckLake table"
            )));
        }
        if is_time_travel_selector(self.pinned) {
            return Err(DataFusionError::Plan(format!(
                "cannot {operation} a time-travel DuckLake table"
            )));
        }
        Ok(())
    }

    async fn sorted_insert_input_plan(
        &self,
        state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let metadata = self.backend.metadata().await.map_err(to_df_err)?;
        let plan = plan_table_scan(
            self.backend.as_ref(),
            &self.schema_name,
            &self.table_name,
            SnapshotSelector::Latest,
        )
        .await
        .map_err(to_df_err)?;
        if !scoped_sort_on_insert(&metadata, &plan)? {
            return Ok(input);
        }
        let logical_schema = arrow_schema_of(&plan.schema)?;
        let expr_planners = session_expr_planners(state);
        let Some(write_sort) = active_write_sort(
            DuckLakeWriteSortPlanner::Session {
                state,
                expr_planners: &expr_planners,
            },
            self.backend.as_ref(),
            &plan,
            &logical_schema,
        )
        .await?
        else {
            return Ok(input);
        };
        let Some(ordering) = write_sort.lex_ordering() else {
            return Ok(input);
        };
        Ok(Arc::new(SortExec::new(ordering, input)))
    }

    pub async fn alter_column_nullability(
        &self,
        column_name: &str,
        nulls_allowed: bool,
    ) -> Result<SnapshotId> {
        self.alter_column_nullability_path(&[column_name.to_string()], nulls_allowed)
            .await
    }

    pub async fn alter_column_nullability_existing_values_validated(
        &self,
        column_name: &str,
        nulls_allowed: bool,
    ) -> Result<SnapshotId> {
        self.alter_column_nullability_path_inner(&[column_name.to_string()], nulls_allowed, true)
            .await
    }

    pub async fn alter_column_nullability_path(
        &self,
        column_path: &[String],
        nulls_allowed: bool,
    ) -> Result<SnapshotId> {
        self.alter_column_nullability_path_inner(column_path, nulls_allowed, false)
            .await
    }

    pub async fn alter_column_nullability_path_existing_values_validated(
        &self,
        column_path: &[String],
        nulls_allowed: bool,
    ) -> Result<SnapshotId> {
        self.alter_column_nullability_path_inner(column_path, nulls_allowed, true)
            .await
    }

    async fn alter_column_nullability_path_inner(
        &self,
        column_path: &[String],
        nulls_allowed: bool,
        existing_values_validated: bool,
    ) -> Result<SnapshotId> {
        if self.include_virtual_columns {
            return Err(DataFusionError::Plan(
                "cannot alter a DuckLake virtual-column scan provider".into(),
            ));
        }
        self.ensure_writable("alter")?;
        alter_column_nullability_path(
            self.backend.as_ref(),
            &self.schema_name,
            &self.table_name,
            column_path,
            nulls_allowed,
            existing_values_validated,
        )
        .await
    }

    pub async fn alter_column_default(
        &self,
        column_name: &str,
        spec: DuckLakeColumnDefaultSpec,
    ) -> Result<SnapshotId> {
        self.alter_column_default_path(&[column_name.to_string()], spec)
            .await
    }

    pub async fn alter_column_default_path(
        &self,
        column_path: &[String],
        spec: DuckLakeColumnDefaultSpec,
    ) -> Result<SnapshotId> {
        if self.include_virtual_columns {
            return Err(DataFusionError::Plan(
                "cannot alter a DuckLake virtual-column scan provider".into(),
            ));
        }
        self.ensure_writable("alter")?;
        alter_column_default_path(
            self.backend.as_ref(),
            &self.schema_name,
            &self.table_name,
            column_path,
            spec,
        )
        .await
    }

    pub async fn alter_column_default_and_refresh(
        &self,
        column_name: &str,
        spec: DuckLakeColumnDefaultSpec,
    ) -> Result<Arc<dyn TableProvider>> {
        self.alter_column_default_path_and_refresh(&[column_name.to_string()], spec)
            .await
    }

    pub async fn alter_column_default_path_and_refresh(
        &self,
        column_path: &[String],
        spec: DuckLakeColumnDefaultSpec,
    ) -> Result<Arc<dyn TableProvider>> {
        self.alter_column_default_path(column_path, spec).await?;
        let table = Self::try_new(
            Arc::clone(&self.backend),
            self.schema_name.clone(),
            self.table_name.clone(),
            None,
        )
        .await?;
        Ok(Arc::new(table))
    }

    pub async fn alter_column_type(
        &self,
        column_name: &str,
        new_column_type: String,
    ) -> Result<SnapshotId> {
        self.alter_column_type_path(&[column_name.to_string()], new_column_type)
            .await
    }

    pub async fn alter_column_type_path(
        &self,
        column_path: &[String],
        new_column_type: String,
    ) -> Result<SnapshotId> {
        if self.include_virtual_columns {
            return Err(DataFusionError::Plan(
                "cannot alter a DuckLake virtual-column scan provider".into(),
            ));
        }
        self.ensure_writable("alter")?;
        alter_column_type_path(
            self.backend.as_ref(),
            &self.schema_name,
            &self.table_name,
            column_path,
            new_column_type,
        )
        .await
    }

    pub async fn alter_column_type_and_refresh(
        &self,
        column_name: &str,
        new_column_type: String,
    ) -> Result<Arc<dyn TableProvider>> {
        self.alter_column_type_path_and_refresh(&[column_name.to_string()], new_column_type)
            .await
    }

    pub async fn alter_column_type_path_and_refresh(
        &self,
        column_path: &[String],
        new_column_type: String,
    ) -> Result<Arc<dyn TableProvider>> {
        self.alter_column_type_path(column_path, new_column_type)
            .await?;
        let table = Self::try_new(
            Arc::clone(&self.backend),
            self.schema_name.clone(),
            self.table_name.clone(),
            None,
        )
        .await?;
        Ok(Arc::new(table))
    }

    pub async fn alter_column_type_tree_path(
        &self,
        column_path: &[String],
        replacement: ColumnTypeTree,
    ) -> Result<SnapshotId> {
        if self.include_virtual_columns {
            return Err(DataFusionError::Plan(
                "cannot alter a DuckLake virtual-column scan provider".into(),
            ));
        }
        self.ensure_writable("alter")?;
        alter_column_type_tree_path(
            self.backend.as_ref(),
            &self.schema_name,
            &self.table_name,
            column_path,
            replacement,
        )
        .await
    }

    pub async fn alter_column_type_tree_path_and_refresh(
        &self,
        column_path: &[String],
        replacement: ColumnTypeTree,
    ) -> Result<Arc<dyn TableProvider>> {
        self.alter_column_type_tree_path(column_path, replacement)
            .await?;
        let table = Self::try_new(
            Arc::clone(&self.backend),
            self.schema_name.clone(),
            self.table_name.clone(),
            None,
        )
        .await?;
        Ok(Arc::new(table))
    }

    pub async fn rename_column(
        &self,
        old_column_name: &str,
        new_column_name: &str,
    ) -> Result<SnapshotId> {
        self.rename_column_path(&[old_column_name.to_string()], new_column_name)
            .await
    }

    pub async fn rename_column_path(
        &self,
        old_column_path: &[String],
        new_column_name: &str,
    ) -> Result<SnapshotId> {
        if self.include_virtual_columns {
            return Err(DataFusionError::Plan(
                "cannot alter a DuckLake virtual-column scan provider".into(),
            ));
        }
        self.ensure_writable("alter")?;
        rename_column_path(
            self.backend.as_ref(),
            &self.schema_name,
            &self.table_name,
            old_column_path,
            new_column_name,
        )
        .await
    }

    pub async fn rename_column_and_refresh(
        &self,
        old_column_name: &str,
        new_column_name: &str,
    ) -> Result<Arc<dyn TableProvider>> {
        self.rename_column_path_and_refresh(&[old_column_name.to_string()], new_column_name)
            .await
    }

    pub async fn rename_column_path_and_refresh(
        &self,
        old_column_path: &[String],
        new_column_name: &str,
    ) -> Result<Arc<dyn TableProvider>> {
        self.rename_column_path(old_column_path, new_column_name)
            .await?;
        let table = Self::try_new(
            Arc::clone(&self.backend),
            self.schema_name.clone(),
            self.table_name.clone(),
            None,
        )
        .await?;
        Ok(Arc::new(table))
    }

    pub async fn alter_partitioning(
        &self,
        specs: Vec<DuckLakePartitionSpec>,
    ) -> Result<SnapshotId> {
        if self.include_virtual_columns {
            return Err(DataFusionError::Plan(
                "cannot alter a DuckLake virtual-column scan provider".into(),
            ));
        }
        self.ensure_writable("alter")?;
        alter_partitioning(
            self.backend.as_ref(),
            &self.schema_name,
            &self.table_name,
            specs,
        )
        .await
    }

    pub async fn alter_sorted_by(&self, specs: Vec<DuckLakeSortSpec>) -> Result<SnapshotId> {
        if self.include_virtual_columns {
            return Err(DataFusionError::Plan(
                "cannot alter a DuckLake virtual-column scan provider".into(),
            ));
        }
        self.ensure_writable("alter")?;
        alter_sorted_by(
            self.backend.as_ref(),
            &self.schema_name,
            &self.table_name,
            specs,
        )
        .await
    }

    pub async fn rename_table(
        &self,
        new_schema_name: Option<&str>,
        new_table_name: &str,
    ) -> Result<SnapshotId> {
        if self.include_virtual_columns {
            return Err(DataFusionError::Plan(
                "cannot rename a DuckLake virtual-column scan provider".into(),
            ));
        }
        self.ensure_writable("rename")?;
        rename_table(
            self.backend.as_ref(),
            &self.schema_name,
            &self.table_name,
            new_schema_name,
            new_table_name,
        )
        .await
    }

    pub async fn alter_add_column(&self, spec: DuckLakeAddColumnSpec) -> Result<SnapshotId> {
        if self.include_virtual_columns {
            return Err(DataFusionError::Plan(
                "cannot alter a DuckLake virtual-column scan provider".into(),
            ));
        }
        self.ensure_writable("alter")?;
        alter_add_column(
            self.backend.as_ref(),
            &self.schema_name,
            &self.table_name,
            spec,
        )
        .await
    }

    pub async fn alter_add_column_and_refresh(
        &self,
        spec: DuckLakeAddColumnSpec,
    ) -> Result<Arc<dyn TableProvider>> {
        self.alter_add_column(spec).await?;
        let table = Self::try_new(
            Arc::clone(&self.backend),
            self.schema_name.clone(),
            self.table_name.clone(),
            None,
        )
        .await?;
        Ok(Arc::new(table))
    }

    pub async fn drop_column(&self, column_name: &str) -> Result<SnapshotId> {
        self.drop_column_path(&[column_name.to_string()]).await
    }

    pub async fn drop_column_path(&self, column_path: &[String]) -> Result<SnapshotId> {
        if self.include_virtual_columns {
            return Err(DataFusionError::Plan(
                "cannot alter a DuckLake virtual-column scan provider".into(),
            ));
        }
        self.ensure_writable("alter")?;
        drop_column_path(
            self.backend.as_ref(),
            &self.schema_name,
            &self.table_name,
            column_path,
        )
        .await
    }

    pub async fn drop_column_and_refresh(
        &self,
        column_name: &str,
    ) -> Result<Arc<dyn TableProvider>> {
        self.drop_column_path_and_refresh(&[column_name.to_string()])
            .await
    }

    pub async fn drop_column_path_and_refresh(
        &self,
        column_path: &[String],
    ) -> Result<Arc<dyn TableProvider>> {
        self.drop_column_path(column_path).await?;
        let table = Self::try_new(
            Arc::clone(&self.backend),
            self.schema_name.clone(),
            self.table_name.clone(),
            None,
        )
        .await?;
        Ok(Arc::new(table))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DuckLakePartitionSpec {
    pub column_path: Vec<String>,
    pub transform: PartitionTransform,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DuckLakeSortSpec {
    pub expression: String,
    pub sort_direction: String,
    pub null_order: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DuckLakeAddColumnSpec {
    pub column_name: String,
    pub column_path: Vec<String>,
    pub column_type: String,
    pub initial_default: Option<String>,
    pub default_value: Option<String>,
    pub nulls_allowed: bool,
    pub default_value_type: Option<String>,
    pub default_value_dialect: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DuckLakeColumnDefaultSpec {
    pub default_value: Option<String>,
    pub default_value_type: Option<String>,
    pub default_value_dialect: Option<String>,
}

pub async fn alter_column_nullability<B>(
    backend: &B,
    schema_name: &str,
    table_name: &str,
    column_name: &str,
    nulls_allowed: bool,
    existing_values_validated: bool,
) -> Result<SnapshotId>
where
    B: CatalogBackend + ?Sized,
{
    alter_column_nullability_path(
        backend,
        schema_name,
        table_name,
        &[column_name.to_string()],
        nulls_allowed,
        existing_values_validated,
    )
    .await
}

pub async fn alter_column_nullability_path<B>(
    backend: &B,
    schema_name: &str,
    table_name: &str,
    column_path: &[String],
    nulls_allowed: bool,
    existing_values_validated: bool,
) -> Result<SnapshotId>
where
    B: CatalogBackend + ?Sized,
{
    if column_path.is_empty() {
        return Err(DataFusionError::Plan(
            "DuckLake ALTER COLUMN SET/DROP NOT NULL path is empty".into(),
        ));
    }
    let plan = plan_table_scan(backend, schema_name, table_name, SnapshotSelector::Latest)
        .await
        .map_err(to_df_err)?;
    let field = resolve_column_path_for_alter(&plan.schema, column_path)?;
    let snapshot = backend
        .commit_column_nullability(ColumnNullabilityCommit {
            table_id: plan.table.table_id,
            expected_snapshot: plan.snapshot,
            column_id: field.field_id,
            nulls_allowed,
            existing_values_validated,
            commit_message: if nulls_allowed {
                "datafusion alter column drop not null".into()
            } else {
                "datafusion alter column set not null".into()
            },
        })
        .await
        .map_err(to_df_err)?;
    Ok(snapshot)
}

pub async fn alter_column_default<B>(
    backend: &B,
    schema_name: &str,
    table_name: &str,
    column_name: &str,
    spec: DuckLakeColumnDefaultSpec,
) -> Result<SnapshotId>
where
    B: CatalogBackend + ?Sized,
{
    alter_column_default_path(
        backend,
        schema_name,
        table_name,
        &[column_name.to_string()],
        spec,
    )
    .await
}

pub async fn alter_column_default_path<B>(
    backend: &B,
    schema_name: &str,
    table_name: &str,
    column_path: &[String],
    spec: DuckLakeColumnDefaultSpec,
) -> Result<SnapshotId>
where
    B: CatalogBackend + ?Sized,
{
    if column_path.is_empty() {
        return Err(DataFusionError::Plan(
            "DuckLake ALTER COLUMN SET/DROP DEFAULT path is empty".into(),
        ));
    }
    let plan = plan_table_scan(backend, schema_name, table_name, SnapshotSelector::Latest)
        .await
        .map_err(to_df_err)?;
    let field = resolve_column_path_for_alter(&plan.schema, column_path)?;
    let snapshot = backend
        .commit_column_default(ColumnDefaultCommit {
            table_id: plan.table.table_id,
            expected_snapshot: plan.snapshot,
            column_id: field.field_id,
            default_value: spec.default_value,
            default_value_type: spec.default_value_type,
            default_value_dialect: spec.default_value_dialect,
            commit_message: "datafusion alter column default".into(),
        })
        .await
        .map_err(to_df_err)?;
    Ok(snapshot)
}

pub async fn alter_column_type<B>(
    backend: &B,
    schema_name: &str,
    table_name: &str,
    column_name: &str,
    new_column_type: String,
) -> Result<SnapshotId>
where
    B: CatalogBackend + ?Sized,
{
    alter_column_type_path(
        backend,
        schema_name,
        table_name,
        &[column_name.to_string()],
        new_column_type,
    )
    .await
}

pub async fn alter_column_type_path<B>(
    backend: &B,
    schema_name: &str,
    table_name: &str,
    column_path: &[String],
    new_column_type: String,
) -> Result<SnapshotId>
where
    B: CatalogBackend + ?Sized,
{
    if column_path.is_empty() {
        return Err(DataFusionError::Plan(
            "DuckLake ALTER COLUMN SET DATA TYPE path is empty".into(),
        ));
    }
    let plan = plan_table_scan(backend, schema_name, table_name, SnapshotSelector::Latest)
        .await
        .map_err(to_df_err)?;
    let field = resolve_column_path_for_alter(&plan.schema, column_path)?;
    let current_type = DuckLakeType::parse(&field.type_name).map_err(|err| {
        DataFusionError::Plan(format!(
            "DuckLake existing column type {:?} is not supported: {err}",
            field.type_name
        ))
    })?;
    let target_type = DuckLakeType::parse(&new_column_type).map_err(|err| {
        DataFusionError::Plan(format!(
            "DuckLake target column type {new_column_type:?} is not supported: {err}"
        ))
    })?;
    if current_type == target_type {
        return Ok(plan.snapshot);
    }
    let snapshot = backend
        .commit_column_type(ColumnTypeCommit {
            table_id: plan.table.table_id,
            expected_snapshot: plan.snapshot,
            column_id: field.field_id,
            new_column_type: target_type.canonical_name(),
            commit_message: "datafusion alter column type".into(),
        })
        .await
        .map_err(to_df_err)?;
    Ok(snapshot)
}

pub async fn alter_column_type_tree_path<B>(
    backend: &B,
    schema_name: &str,
    table_name: &str,
    column_path: &[String],
    mut replacement: ColumnTypeTree,
) -> Result<SnapshotId>
where
    B: CatalogBackend + ?Sized,
{
    if column_path.is_empty() {
        return Err(DataFusionError::Plan(
            "DuckLake ALTER COLUMN SET DATA TYPE path is empty".into(),
        ));
    }
    let plan = plan_table_scan(backend, schema_name, table_name, SnapshotSelector::Latest)
        .await
        .map_err(to_df_err)?;
    let field = resolve_column_path_for_alter(&plan.schema, column_path)?;
    replacement.column_name = field.name.clone();
    let snapshot = backend
        .commit_column_type_tree(ColumnTypeTreeCommit {
            table_id: plan.table.table_id,
            expected_snapshot: plan.snapshot,
            column_id: field.field_id,
            replacement,
            commit_message: "datafusion alter column complex type".into(),
        })
        .await
        .map_err(to_df_err)?;
    Ok(snapshot)
}

pub async fn rename_column<B>(
    backend: &B,
    schema_name: &str,
    table_name: &str,
    old_column_name: &str,
    new_column_name: &str,
) -> Result<SnapshotId>
where
    B: CatalogBackend + ?Sized,
{
    rename_column_path(
        backend,
        schema_name,
        table_name,
        &[old_column_name.to_string()],
        new_column_name,
    )
    .await
}

pub async fn rename_column_path<B>(
    backend: &B,
    schema_name: &str,
    table_name: &str,
    old_column_path: &[String],
    new_column_name: &str,
) -> Result<SnapshotId>
where
    B: CatalogBackend + ?Sized,
{
    if new_column_name.trim().is_empty() {
        return Err(DataFusionError::Plan(
            "DuckLake renamed column name is empty".into(),
        ));
    }
    if old_column_path.is_empty() {
        return Err(DataFusionError::Plan(
            "DuckLake renamed column path is empty".into(),
        ));
    }
    let plan = plan_table_scan(backend, schema_name, table_name, SnapshotSelector::Latest)
        .await
        .map_err(to_df_err)?;
    let field = resolve_column_path_for_alter(&plan.schema, old_column_path)?;
    let conflict = if old_column_path.len() == 1 {
        plan.schema.columns.iter().any(|candidate| {
            candidate.field_id != field.field_id
                && candidate.name.eq_ignore_ascii_case(new_column_name)
        })
    } else {
        let parent_path = &old_column_path[..old_column_path.len() - 1];
        let parent = resolve_column_path_for_alter(&plan.schema, parent_path)?;
        parent.children.iter().any(|candidate| {
            candidate.field_id != field.field_id
                && candidate.name.eq_ignore_ascii_case(new_column_name)
        })
    };
    if conflict {
        return Err(DataFusionError::Plan(format!(
            "DuckLake column {new_column_name:?} already exists"
        )));
    }
    if old_column_path.len() == 1 {
        let metadata = backend.metadata().await.map_err(to_df_err)?;
        ducklake_storage::validate_top_level_column_names(&metadata, [new_column_name])
            .map_err(to_df_err)?;
    }
    let snapshot = backend
        .commit_rename_column(RenameColumnCommit {
            table_id: plan.table.table_id,
            expected_snapshot: plan.snapshot,
            column_id: field.field_id,
            new_column_name: new_column_name.to_string(),
            commit_message: "datafusion rename column".into(),
        })
        .await
        .map_err(to_df_err)?;
    Ok(snapshot)
}

pub async fn alter_partitioning<B>(
    backend: &B,
    schema_name: &str,
    table_name: &str,
    specs: Vec<DuckLakePartitionSpec>,
) -> Result<SnapshotId>
where
    B: CatalogBackend + ?Sized,
{
    let plan = plan_table_scan(backend, schema_name, table_name, SnapshotSelector::Latest)
        .await
        .map_err(to_df_err)?;
    if let Some(spec) = specs.iter().find(|spec| spec.transform.is_epoch()) {
        let version = backend
            .metadata()
            .await
            .and_then(|metadata| Ok(metadata.format_version()?))
            .map_err(to_df_err)?;
        if !version.supports_v1_1_metadata() {
            return Err(to_df_err(ducklake_storage::unsupported_by_catalog_version(
                version,
                &format!("the {} partition transform", spec.transform.name()),
            )));
        }
    }
    let mut columns = Vec::with_capacity(specs.len());
    for spec in specs {
        let field = resolve_column_path_for_alter(&plan.schema, &spec.column_path)?;
        if spec.transform.is_epoch()
            && !(field.ducklake_type.is_temporal()
                && !matches!(
                    field.ducklake_type,
                    DuckLakeType::Time | DuckLakeType::TimeNs | DuckLakeType::TimeTz
                ))
        {
            return Err(DataFusionError::Plan(format!(
                "Cannot partition by {}({}) - the transform does not support columns of type {}",
                spec.transform.name(),
                field.name,
                field.ducklake_type
            )));
        }
        let path = plan
            .schema
            .by_field_id
            .get(&field.field_id)
            .ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "DuckLake partition column_id {} is not present in the table schema",
                    field.field_id.0
                ))
            })?;
        validate_append_partition_path(&plan.schema, field.field_id, path)?;
        columns.push(PartitionColumnCommit {
            column_id: field.field_id,
            transform: spec.transform,
        });
    }
    let snapshot = backend
        .commit_partitioning(PartitioningCommit {
            table_id: plan.table.table_id,
            expected_snapshot: plan.snapshot,
            columns,
            commit_message: "datafusion alter table partitioning".into(),
        })
        .await
        .map_err(to_df_err)?;
    Ok(snapshot)
}

pub async fn alter_sorted_by<B>(
    backend: &B,
    schema_name: &str,
    table_name: &str,
    specs: Vec<DuckLakeSortSpec>,
) -> Result<SnapshotId>
where
    B: CatalogBackend + ?Sized,
{
    let plan = plan_table_scan(backend, schema_name, table_name, SnapshotSelector::Latest)
        .await
        .map_err(to_df_err)?;
    let logical_schema = arrow_schema_of(&plan.schema)?;
    let mut normalized_specs = Vec::with_capacity(specs.len());
    let mut unmatched = Vec::new();
    for mut spec in specs {
        spec.expression = normalize_sort_expression_sql(&spec.expression, &logical_schema)?;
        let expression = SortExpression {
            sort_id: ducklake_catalog::SortId(0),
            table_id: plan.table.table_id,
            sort_key_index: 0,
            expression: spec.expression.clone(),
            dialect: Some("duckdb".to_string()),
            sort_direction: Some(spec.sort_direction.clone()),
            null_order: Some(spec.null_order.clone()),
        };
        for column_name in sort_expression_unqualified_column_refs(&expression)? {
            if !schema_has_field_case_insensitive(&logical_schema, &column_name)
                && !unmatched
                    .iter()
                    .any(|candidate: &String| candidate.eq_ignore_ascii_case(&column_name))
            {
                unmatched.push(column_name);
            }
        }
        normalized_specs.push(spec);
    }
    if !unmatched.is_empty() {
        return Err(DataFusionError::Plan(format!(
            "Columns in the SET SORTED BY statement were not found in the DuckLake table. Unmatched columns were: {}",
            unmatched.join(", ")
        )));
    }

    let expressions = normalized_specs
        .into_iter()
        .map(|spec| SortExpressionCommit {
            expression: spec.expression,
            dialect: "duckdb".to_string(),
            sort_direction: spec.sort_direction,
            null_order: spec.null_order,
        })
        .collect();
    let snapshot = backend
        .commit_sorted_by(SortedByCommit {
            table_id: plan.table.table_id,
            expected_snapshot: plan.snapshot,
            expressions,
            commit_message: "datafusion alter table sorted by".into(),
        })
        .await
        .map_err(to_df_err)?;
    Ok(snapshot)
}

pub async fn rename_table<B>(
    backend: &B,
    schema_name: &str,
    old_table_name: &str,
    new_schema_name: Option<&str>,
    new_table_name: &str,
) -> Result<SnapshotId>
where
    B: CatalogBackend + ?Sized,
{
    let snapshot = backend
        .commit_rename_table(RenameTableCommit {
            schema_name: schema_name.to_string(),
            old_table_name: old_table_name.to_string(),
            new_schema_name: new_schema_name.map(ToString::to_string),
            new_table_name: new_table_name.to_string(),
            commit_message: "datafusion rename table".into(),
        })
        .await
        .map_err(to_df_err)?;
    Ok(snapshot)
}

pub async fn alter_add_column<B>(
    backend: &B,
    schema_name: &str,
    table_name: &str,
    spec: DuckLakeAddColumnSpec,
) -> Result<SnapshotId>
where
    B: CatalogBackend + ?Sized,
{
    let plan = plan_table_scan(backend, schema_name, table_name, SnapshotSelector::Latest)
        .await
        .map_err(to_df_err)?;
    if spec.column_path.is_empty() {
        return Err(DataFusionError::Plan(
            "DuckLake ADD COLUMN path is empty".into(),
        ));
    }
    let column_name = spec
        .column_path
        .last()
        .cloned()
        .ok_or_else(|| DataFusionError::Plan("DuckLake ADD COLUMN path is empty".into()))?;
    ducklake_storage::validate_column_types(
        &backend.metadata().await.map_err(to_df_err)?,
        [spec.column_type.as_str()],
    )
    .map_err(to_df_err)?;
    let (parent_column, column_order) = if spec.column_path.len() == 1 {
        if plan
            .schema
            .columns
            .iter()
            .any(|field| field.name.eq_ignore_ascii_case(&column_name))
        {
            return Err(DataFusionError::Plan(format!(
                "DuckLake column {column_name:?} already exists"
            )));
        }
        let column_order = plan
            .schema
            .columns
            .iter()
            .map(|field| field.column_order)
            .max()
            .unwrap_or(0)
            + 1;
        let metadata = backend.metadata().await.map_err(to_df_err)?;
        ducklake_storage::validate_top_level_column_names(&metadata, [column_name.as_str()])
            .map_err(to_df_err)?;
        (None, column_order)
    } else {
        let parent_path = &spec.column_path[..spec.column_path.len() - 1];
        let parent = resolve_column_path_for_alter(&plan.schema, parent_path)?;
        if !matches!(parent.ducklake_type, DuckLakeType::Struct) {
            return Err(DataFusionError::Plan(format!(
                "Fields can only be added to structs - {} is a {}",
                parent.name, parent.type_name
            )));
        }
        if parent
            .children
            .iter()
            .any(|field| field.name.eq_ignore_ascii_case(&column_name))
        {
            return Err(DataFusionError::Plan(format!(
                "DuckLake column {column_name:?} already exists"
            )));
        }
        let column_order = parent
            .children
            .iter()
            .map(|field| field.column_order)
            .max()
            .unwrap_or(0)
            + 1;
        (Some(parent.field_id), column_order)
    };
    let snapshots = backend.snapshots().await.map_err(to_df_err)?;
    let latest = snapshots
        .iter()
        .max_by_key(|snapshot| snapshot.snapshot_id)
        .ok_or_else(|| DataFusionError::Plan("DuckLake catalog has no snapshots".into()))?;
    let column_id = backend
        .next_column_id(plan.table.table_id)
        .await
        .map_err(to_df_err)?;
    let table_column_stats =
        added_column_table_stats(plan.table.table_id, column_id, &spec.column_type, &spec)?;
    let snapshot = backend
        .commit_add_columns(AddColumnCommit {
            table_id: plan.table.table_id,
            expected_snapshot: latest.snapshot_id,
            columns: vec![AddColumn {
                column_id,
                column_order,
                column_name,
                column_type: spec.column_type,
                initial_default: spec.initial_default,
                default_value: spec.default_value,
                nulls_allowed: spec.nulls_allowed,
                parent_column,
                default_value_type: spec.default_value_type,
                default_value_dialect: spec.default_value_dialect,
            }],
            table_column_stats,
            commit_message: "datafusion alter table add column".into(),
        })
        .await
        .map_err(to_df_err)?;
    Ok(snapshot)
}

pub async fn drop_column<B>(
    backend: &B,
    schema_name: &str,
    table_name: &str,
    column_name: &str,
) -> Result<SnapshotId>
where
    B: CatalogBackend + ?Sized,
{
    drop_column_path(backend, schema_name, table_name, &[column_name.to_string()]).await
}

pub async fn drop_column_path<B>(
    backend: &B,
    schema_name: &str,
    table_name: &str,
    column_path: &[String],
) -> Result<SnapshotId>
where
    B: CatalogBackend + ?Sized,
{
    if column_path.is_empty() {
        return Err(DataFusionError::Plan(
            "DuckLake DROP COLUMN path is empty".into(),
        ));
    }
    let plan = plan_table_scan(backend, schema_name, table_name, SnapshotSelector::Latest)
        .await
        .map_err(to_df_err)?;
    let field = resolve_column_path_for_alter(&plan.schema, column_path)?;
    if column_path.len() == 1 && plan.schema.columns.len() <= 1 {
        return Err(DataFusionError::Plan(
            "Cannot drop column: table only has one column remaining".into(),
        ));
    }
    let snapshot = backend
        .commit_drop_column(DropColumnCommit {
            table_id: plan.table.table_id,
            expected_snapshot: plan.snapshot,
            column_id: field.field_id,
            commit_message: "datafusion drop column".into(),
        })
        .await
        .map_err(to_df_err)?;
    Ok(snapshot)
}

fn added_column_table_stats(
    table_id: TableId,
    column_id: ColumnId,
    column_type: &str,
    spec: &DuckLakeAddColumnSpec,
) -> Result<Vec<TableColumnStats>> {
    let Some(default_value) = spec.default_value.as_deref() else {
        return Ok(Vec::new());
    };
    if default_value.eq_ignore_ascii_case("NULL") {
        return Ok(vec![TableColumnStats {
            table_id,
            column_id,
            contains_null: Some(true),
            contains_nan: None,
            min_value: None,
            max_value: None,
            extra_stats: None,
            min_is_exact: None,
            max_is_exact: None,
        }]);
    }
    let ducklake_type = DuckLakeType::parse(column_type).map_err(|err| {
        DataFusionError::Plan(format!(
            "DuckLake ADD COLUMN type {column_type:?} is not supported: {err}"
        ))
    })?;
    // DuckDB records no table stats for a variant column added with a
    // default.
    if matches!(ducklake_type, DuckLakeType::Variant) {
        return Ok(Vec::new());
    }
    let bound = default_stats_bound(&ducklake_type, default_value)?;
    Ok(vec![TableColumnStats {
        table_id,
        column_id,
        contains_null: Some(false),
        contains_nan: ducklake_type.is_float().then_some(false),
        min_value: Some(bound.clone()),
        max_value: Some(bound),
        extra_stats: None,
        min_is_exact: None,
        max_is_exact: None,
    }])
}

fn default_stats_bound(ducklake_type: &DuckLakeType, raw: &str) -> Result<String> {
    match ducklake_type {
        DuckLakeType::Boolean => match raw.trim().to_ascii_lowercase().as_str() {
            "1" | "true" => Ok("true".to_string()),
            "0" | "false" => Ok("false".to_string()),
            _ => Err(DataFusionError::Plan(format!(
                "DuckLake boolean default {raw:?} is not a literal"
            ))),
        },
        DuckLakeType::Decimal { scale, .. } => canonical_decimal_literal(raw, *scale),
        DuckLakeType::Blob => Ok(raw.to_string()),
        DuckLakeType::Uuid => {
            StatsValue::parse_for_type(ducklake_type, raw).map_err(|err| {
                DataFusionError::Plan(format!("DuckLake UUID default {raw:?} is invalid: {err}"))
            })?;
            Ok(raw.to_string())
        }
        // timetz stats parsing is intentionally unsupported (offset-aware
        // ordering); the default is stored as text and the Arrow type is Utf8,
        // so pass the literal through without stats validation.
        DuckLakeType::TimeTz => Ok(raw.to_string()),
        DuckLakeType::Varchar
        | DuckLakeType::Json
        | DuckLakeType::Geometry
        | DuckLakeType::Date
        | DuckLakeType::Time
        | DuckLakeType::TimeNs
        | DuckLakeType::Timestamp
        | DuckLakeType::TimestampUs
        | DuckLakeType::TimestampMs
        | DuckLakeType::TimestampNs
        | DuckLakeType::TimestampTzNs
        | DuckLakeType::TimestampS
        | DuckLakeType::TimestampTz
        | DuckLakeType::Interval => {
            StatsValue::parse_for_type(ducklake_type, raw).map_err(|err| {
                DataFusionError::Plan(format!(
                    "DuckLake default {raw:?} cannot be used for {} stats: {err}",
                    ducklake_type.canonical_name()
                ))
            })?;
            Ok(raw.to_string())
        }
        ty if ty.is_signed_integer() || ty.is_unsigned_integer() || ty.is_float() => {
            let value = StatsValue::parse_for_type(ducklake_type, raw).map_err(|err| {
                DataFusionError::Plan(format!(
                    "DuckLake default {raw:?} cannot be used for {} stats: {err}",
                    ducklake_type.canonical_name()
                ))
            })?;
            Ok(format_stats_value(&value))
        }
        _ => Err(DataFusionError::NotImplemented(format!(
            "DuckLake ADD COLUMN DEFAULT stats for {} are not supported",
            ducklake_type.canonical_name()
        ))),
    }
}

fn canonical_decimal_literal(raw: &str, scale: u8) -> Result<String> {
    let value = raw.trim();
    let negative = value.starts_with('-');
    let value = value
        .strip_prefix('-')
        .or_else(|| value.strip_prefix('+'))
        .unwrap_or(value);
    let mut parts = value.split('.');
    let whole = parts.next().unwrap_or("");
    let fraction = parts.next().unwrap_or("");
    if parts.next().is_some()
        || !whole.bytes().all(|b| b.is_ascii_digit())
        || !fraction.bytes().all(|b| b.is_ascii_digit())
        || whole.is_empty() && fraction.is_empty()
    {
        return Err(DataFusionError::Plan(format!(
            "DuckLake decimal default {raw:?} is not a literal"
        )));
    }
    let scale_len = usize::from(scale);
    let mut fraction_digits = fraction.to_string();
    let round_up = if fraction_digits.len() > scale_len {
        let next = fraction_digits.as_bytes()[scale_len];
        fraction_digits.truncate(scale_len);
        next >= b'5'
    } else {
        false
    };
    while fraction_digits.len() < scale_len {
        fraction_digits.push('0');
    }
    let whole = if whole.is_empty() { "0" } else { whole };
    let mut digits = format!("{whole}{fraction_digits}");
    if round_up {
        increment_decimal_digits(&mut digits);
    }
    Ok(format_decimal_digits(negative, &digits, scale))
}

fn increment_decimal_digits(digits: &mut String) {
    let mut bytes = digits.as_bytes().to_vec();
    for idx in (0..bytes.len()).rev() {
        if bytes[idx] == b'9' {
            bytes[idx] = b'0';
        } else {
            bytes[idx] += 1;
            *digits = String::from_utf8(bytes).expect("decimal digits are ASCII");
            return;
        }
    }
    bytes.insert(0, b'1');
    *digits = String::from_utf8(bytes).expect("decimal digits are ASCII");
}

fn resolve_top_level_column_for_alter<'a>(
    schema: &'a TableSchema,
    column_name: &str,
) -> Result<&'a SchemaField> {
    if let Some(field) = schema
        .columns
        .iter()
        .find(|field| field.name == column_name)
    {
        return Ok(field);
    }
    let mut matches = schema
        .columns
        .iter()
        .filter(|field| field.name.eq_ignore_ascii_case(column_name));
    let Some(field) = matches.next() else {
        return Err(DataFusionError::Plan(format!(
            "DuckLake column {column_name:?} not found"
        )));
    };
    if matches.next().is_some() {
        return Err(DataFusionError::Plan(format!(
            "DuckLake column name {column_name:?} is ambiguous"
        )));
    }
    Ok(field)
}

fn resolve_column_path_for_alter<'a>(
    schema: &'a TableSchema,
    column_path: &[String],
) -> Result<&'a SchemaField> {
    let Some((first, rest)) = column_path.split_first() else {
        return Err(DataFusionError::Plan(
            "DuckLake column path is empty".into(),
        ));
    };
    let mut field = resolve_top_level_column_for_alter(schema, first)?;
    for segment in rest {
        if !matches!(
            field.ducklake_type,
            DuckLakeType::Struct | DuckLakeType::List | DuckLakeType::Map
        ) {
            return Err(DataFusionError::Plan(format!(
                "DuckLake column path {} cannot be resolved through non-nested field {}",
                column_path.join("."),
                field.name
            )));
        }
        field = resolve_child_column_for_alter(field, segment)?;
    }
    Ok(field)
}

fn resolve_child_column_for_alter<'a>(
    parent: &'a SchemaField,
    column_name: &str,
) -> Result<&'a SchemaField> {
    if let Some(field) = parent
        .children
        .iter()
        .find(|field| field.name == column_name)
    {
        return Ok(field);
    }
    let mut matches = parent
        .children
        .iter()
        .filter(|field| field.name.eq_ignore_ascii_case(column_name));
    let Some(field) = matches.next() else {
        return Err(DataFusionError::Plan(format!(
            "DuckLake column {column_name:?} does not exist"
        )));
    };
    if matches.next().is_some() {
        return Err(DataFusionError::Plan(format!(
            "DuckLake column name {column_name:?} is ambiguous"
        )));
    }
    Ok(field)
}

fn is_time_travel_selector(pinned: Option<SnapshotSelector>) -> bool {
    matches!(
        pinned,
        Some(SnapshotSelector::Version(_) | SnapshotSelector::AsOf(_))
    )
}

#[async_trait]
impl<B> TableProvider for DuckLakeTable<B>
where
    B: CatalogBackend + ?Sized + 'static,
{
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn get_column_default(&self, column: &str) -> Option<&Expr> {
        self.column_defaults.get(column)
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }

    async fn insert_into(
        &self,
        state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        insert_op: InsertOp,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !matches!(insert_op, InsertOp::Append) {
            return Err(DataFusionError::NotImplemented(format!(
                "DuckLake {} writes are not supported",
                insert_op.name()
            )));
        }
        if self.include_virtual_columns {
            return Err(DataFusionError::Plan(
                "cannot insert through a DuckLake virtual-column scan provider".into(),
            ));
        }
        self.ensure_writable("insert into")?;
        let input = self.sorted_insert_input_plan(state, input).await?;

        let sink = DuckLakeAppendSink {
            backend: Arc::clone(&self.backend),
            schema_name: self.schema_name.clone(),
            table_name: self.table_name.clone(),
            input_schema: nullable_schema(&self.schema),
            schema: Arc::clone(&self.schema),
            target_file_size_override: ducklake_session_target_file_size_bytes(
                state.config_options(),
            )?,
            expr_planners: session_expr_planners(state),
        };
        Ok(Arc::new(DataSinkExec::new(input, Arc::new(sink), None)))
    }

    async fn delete_from(
        &self,
        state: &dyn Session,
        filters: Vec<Expr>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.ensure_writable("delete from")?;
        if self.include_virtual_columns {
            return Err(DataFusionError::Plan(
                "cannot delete through a DuckLake virtual-column scan provider".into(),
            ));
        }

        let rows_deleted = delete_matching_rows_with_retry(
            self.backend.as_ref(),
            state,
            &self.schema_name,
            &self.table_name,
            &filters,
        )
        .await?;
        dml_count_exec(rows_deleted)
    }

    async fn update(
        &self,
        state: &dyn Session,
        assignments: Vec<(String, Expr)>,
        filters: Vec<Expr>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.ensure_writable("update")?;
        if self.include_virtual_columns {
            return Err(DataFusionError::Plan(
                "cannot update through a DuckLake virtual-column scan provider".into(),
            ));
        }

        let rows_updated = update_matching_rows_with_retry(
            self.backend.as_ref(),
            state,
            &self.schema_name,
            &self.table_name,
            assignments,
            &filters,
            &self.schema,
        )
        .await?;
        dml_count_exec(rows_updated)
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let selector = self.pinned.unwrap_or(SnapshotSelector::Latest);
        let plan = plan_table_scan(
            self.backend.as_ref(),
            &self.schema_name,
            &self.table_name,
            selector,
        )
        .await
        .map_err(to_df_err)?;
        ensure_scan_plan_contained(state.config_options(), &plan)?;

        let base_schema = arrow_schema_of(&plan.schema)?;
        let full_schema = if self.include_virtual_columns {
            arrow_schema_of_with_virtual_columns(&plan.schema)?
        } else {
            Arc::clone(&base_schema)
        };
        let output_schema = projected_schema(&full_schema, projection)?;
        if !table_may_match_filters(&plan, filters) {
            return Ok(Arc::new(EmptyExec::new(output_schema)));
        }
        let mut branches: Vec<Arc<dyn ExecutionPlan>> = Vec::new();
        let partition_values_by_file = partition_values_by_file(&plan.partition_values);
        let no_partition_values = Vec::new();

        let pruned_files = prune_files_for_filters(&plan, filters);
        let target_partitions = state.config().target_partitions().max(1);
        let stats_by_file_col: HashMap<(DataFileId, ColumnId), &FileColumnStats> = plan
            .stats
            .iter()
            .map(|stats| ((stats.data_file_id, stats.column_id), stats))
            .collect();
        let table_schema = &plan.schema;
        let include_virtual_columns = self.include_virtual_columns;
        let classified_files = futures_util::stream::iter(pruned_files.into_iter().enumerate())
            .map(|(file_index, file)| async move {
                classify_scan_file(
                    state,
                    table_schema,
                    include_virtual_columns,
                    file_index,
                    file,
                )
                .await
            })
            .buffered(target_partitions)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>>>()?;

        let mut materialized_specs = Vec::new();
        let mut clean_groups: BTreeMap<ObjectStoreUrl, Vec<CleanScanFile>> = BTreeMap::new();
        for classified in classified_files {
            let ClassifiedScanFile {
                file_index,
                file,
                physical,
                remap,
                reasons,
            } = classified;
            let file_partition_values = partition_values_by_file
                .get(&file.data.data_file_id)
                .map(Vec::as_slice)
                .unwrap_or(no_partition_values.as_slice());
            let materialize_file = reasons.deletes
                || reasons.inlined_deletions
                || reasons.snapshot_filter
                || reasons.remap
                || reasons.virtual_columns
                || reasons.variant;

            if materialize_file {
                ensure_materialized_remap_supported(&plan.schema, &remap, &physical)?;
                let virtual_context = if self.include_virtual_columns {
                    Some(VirtualFileContext {
                        output_schema: Arc::clone(&full_schema),
                        file_index: u64::try_from(file_index).map_err(|_| {
                            DataFusionError::Execution("DuckLake file index overflow".into())
                        })?,
                        snapshot_null_after: self.virtual_snapshot_null_after,
                    })
                } else {
                    None
                };
                materialized_specs.push(MaterializedFileSpec {
                    file,
                    remap,
                    physical,
                    partition_values: file_partition_values
                        .iter()
                        .map(|value| (*value).clone())
                        .collect(),
                    virtual_context,
                    reasons,
                });
                continue;
            }

            let resolved_path =
                resolve_object_store_path(&file.resolved_path).map_err(to_df_err)?;
            let object_store_url = if resolved_path.is_local {
                ObjectStoreUrl::local_filesystem()
            } else {
                ObjectStoreUrl::parse(&resolved_path.object_store_url)?
            };
            let statistics =
                ducklake_file_statistics(&full_schema, &plan.schema, &file, &stats_by_file_col)?;
            let file_statistics = Arc::new(statistics.clone());
            let file_size_bytes = catalog_size_to_u64(file.data.file_size_bytes, "data file")?;
            let partitioned_file_path = if resolved_path.is_local {
                datafusion_local_object_store_path(&resolved_path.object_path)?
            } else {
                resolved_path.object_path
            };
            let partitioned_file = PartitionedFile::new(partitioned_file_path, file_size_bytes)
                .with_statistics(file_statistics);
            clean_groups
                .entry(object_store_url)
                .or_default()
                .push(CleanScanFile {
                    partitioned_file,
                    statistics,
                });
        }

        for (object_store_url, clean_files) in clean_groups {
            branches.push(build_clean_parquet_exec(
                object_store_url,
                clean_files,
                &full_schema,
                projection,
                limit,
                target_partitions,
            )?);
        }

        if !materialized_specs.is_empty() {
            branches.push(Arc::new(DuckLakeMaterializeExec::try_new(
                materialized_specs,
                Arc::new(plan.schema.clone()),
                Arc::clone(&base_schema),
                Arc::clone(&full_schema),
                plan.snapshot,
                projection.map(<[usize]>::to_vec),
                limit,
            )?));
        }

        for (inlined_index, inlined) in plan.inlined.iter().enumerate() {
            if self.include_virtual_columns {
                let batches = self
                    .backend
                    .inlined_data_with_metadata(&inlined.table, &inlined.schema, plan.snapshot)
                    .await
                    .map_err(to_df_err)?;
                if batches.is_empty() {
                    continue;
                }
                let virtual_context = VirtualFileContext {
                    output_schema: Arc::clone(&full_schema),
                    file_index: u64::try_from(plan.files.len() + inlined_index).map_err(|_| {
                        DataFusionError::Execution("DuckLake inlined file index overflow".into())
                    })?,
                    snapshot_null_after: self.virtual_snapshot_null_after,
                };
                let remapped = remap_inlined_batches_to_schema_with_virtual_columns(
                    &batches,
                    &inlined.table.table_name,
                    &inlined.schema,
                    &plan.schema,
                    &base_schema,
                    &virtual_context,
                )?;
                if remapped.is_empty() {
                    continue;
                }
                let partitions = vec![remapped];
                let projection = projection.map(<[usize]>::to_vec);
                branches.push(MemorySourceConfig::try_new_exec(
                    &partitions,
                    Arc::clone(&full_schema),
                    projection,
                )?);
                continue;
            }

            let batches = self
                .backend
                .inlined_data(&inlined.table, &inlined.schema, plan.snapshot)
                .await
                .map_err(to_df_err)?;
            if batches.is_empty() {
                continue;
            }
            let remapped = remap_inlined_batches_to_schema(
                &batches,
                &inlined.schema,
                &plan.schema,
                &full_schema,
            )?;
            if remapped.is_empty() {
                continue;
            }
            let partitions = vec![remapped];
            let projection = projection.map(<[usize]>::to_vec);
            branches.push(MemorySourceConfig::try_new_exec(
                &partitions,
                Arc::clone(&full_schema),
                projection,
            )?);
        }

        match branches.len() {
            0 => Ok(Arc::new(EmptyExec::new(output_schema))),
            1 => Ok(branches.pop().expect("len checked")),
            _ => PhysicalUnionExec::try_new(branches),
        }
    }
}

struct ClassifiedScanFile {
    file_index: usize,
    file: ResolvedFile,
    physical: FilePhysicalSchema,
    remap: ducklake_catalog::FileRemap,
    reasons: MaterializeReasons,
}

async fn classify_scan_file(
    state: &dyn Session,
    table_schema: &TableSchema,
    include_virtual_columns: bool,
    file_index: usize,
    file: ResolvedFile,
) -> Result<ClassifiedScanFile> {
    let physical = physical_schema_for_file_for_scan(state, &file).await?;
    let remap = plan_file_remap(table_schema, &physical, is_valid_file_read_cast)
        .map_err(DataFusionError::Plan)?;
    let reasons = MaterializeReasons {
        deletes: file.delete.is_some(),
        inlined_deletions: !file.inlined_deletions.is_empty(),
        snapshot_filter: file.snapshot_row_filter.is_some(),
        remap: remap_requires_materialization(&remap, &physical),
        virtual_columns: include_virtual_columns,
        variant: first_variant_field_path(&table_schema.columns, None).is_some(),
    };
    Ok(ClassifiedScanFile {
        file_index,
        file,
        physical,
        remap,
        reasons,
    })
}

struct CleanScanFile {
    partitioned_file: PartitionedFile,
    statistics: Statistics,
}

fn build_clean_parquet_exec(
    object_store_url: ObjectStoreUrl,
    clean_files: Vec<CleanScanFile>,
    schema: &SchemaRef,
    projection: Option<&[usize]>,
    limit: Option<usize>,
    target_partitions: usize,
) -> Result<Arc<dyn ExecutionPlan>> {
    let statistics =
        ducklake_merge_statistics(schema, clean_files.iter().map(|file| &file.statistics))?;
    let partitioned_files = clean_files
        .into_iter()
        .map(|file| file.partitioned_file)
        .collect::<Vec<_>>();
    let file_groups = FileGroup::new(partitioned_files)
        .split_files(target_partitions.max(1))
        .into_iter()
        .map(|file_group| {
            let group_statistics = ducklake_merge_file_group_statistics(schema, &file_group)?;
            Ok(file_group.with_statistics(Arc::new(group_statistics)))
        })
        .collect::<Result<Vec<_>>>()?;

    let source = Arc::new(ParquetSource::new(Arc::clone(schema)));
    let mut builder = FileScanConfigBuilder::new(object_store_url, source)
        .with_file_groups(file_groups)
        .with_statistics(statistics);

    if let Some(projection) = projection {
        builder = builder.with_projection_indices(Some(projection.to_vec()))?;
    }

    builder = builder.with_limit(limit);
    Ok(DataSourceExec::from_data_source(builder.build()))
}

fn datafusion_local_object_store_path(path: &str) -> Result<String> {
    let path = Path::new(path);
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map_err(DataFusionError::IoError)?
            .join(path)
    };
    Ok(absolute.to_string_lossy().into_owned())
}

fn ducklake_merge_file_group_statistics(
    schema: &SchemaRef,
    file_group: &FileGroup,
) -> Result<Statistics> {
    let statistics = file_group
        .files()
        .iter()
        .map(|file| {
            file.statistics.as_deref().ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "DuckLake scan file {} is missing catalog statistics",
                    file.path()
                ))
            })
        })
        .collect::<Result<Vec<_>>>()?;
    ducklake_merge_statistics(schema, statistics)
}

fn ducklake_merge_statistics<'a>(
    schema: &SchemaRef,
    statistics: impl IntoIterator<Item = &'a Statistics>,
) -> Result<Statistics> {
    Statistics::try_merge_iter(statistics, schema.as_ref())
}

fn ducklake_file_statistics(
    schema: &SchemaRef,
    table_schema: &TableSchema,
    file: &ResolvedFile,
    stats_by_file_col: &HashMap<(DataFileId, ColumnId), &FileColumnStats>,
) -> Result<Statistics> {
    let record_count = file.data.record_count;
    let rows = usize::try_from(record_count).map_err(|_| {
        DataFusionError::Plan(format!(
            "DuckLake data file has invalid record_count {record_count}"
        ))
    })?;
    let total_byte_size = usize::try_from(file.data.file_size_bytes).map_err(|_| {
        DataFusionError::Plan(format!(
            "DuckLake data file has invalid file_size_bytes {}",
            file.data.file_size_bytes
        ))
    })?;
    let mut statistics = Statistics::new_unknown(schema.as_ref())
        .with_num_rows(Precision::Exact(rows))
        .with_total_byte_size(Precision::Inexact(total_byte_size));

    for (idx, field) in table_schema.columns.iter().enumerate() {
        let Some(column_statistics) = statistics.column_statistics.get_mut(idx) else {
            continue;
        };
        let Some(file_stats) = stats_by_file_col.get(&(file.data.data_file_id, field.field_id))
        else {
            continue;
        };
        let arrow_field = schema.field(idx);
        *column_statistics = ducklake_column_statistics(arrow_field, field, file_stats)?;
    }

    Ok(statistics)
}

fn ducklake_column_statistics(
    arrow_field: &Field,
    schema_field: &SchemaField,
    file_stats: &FileColumnStats,
) -> Result<ColumnStatistics> {
    let mut statistics = ColumnStatistics::new_unknown();
    if let Some(null_count) = file_stats.null_count {
        statistics.null_count = Precision::Exact(catalog_count_to_usize(null_count, "null_count")?);
    }
    if let Some(column_size_bytes) = file_stats.column_size_bytes {
        statistics.byte_size = Precision::Inexact(catalog_count_to_usize(
            column_size_bytes,
            "column_size_bytes",
        )?);
    }
    if let Some(min_value) = file_stats
        .min_value
        .as_deref()
        .and_then(|value| ducklake_stats_scalar(schema_field, arrow_field.data_type(), value))
    {
        statistics.min_value = Precision::Inexact(min_value);
    }
    if let Some(max_value) = file_stats
        .max_value
        .as_deref()
        .and_then(|value| ducklake_stats_scalar(schema_field, arrow_field.data_type(), value))
    {
        statistics.max_value = Precision::Inexact(max_value);
    }
    Ok(statistics)
}

fn ducklake_stats_scalar(
    schema_field: &SchemaField,
    data_type: &DataType,
    raw: &str,
) -> Option<ScalarValue> {
    let value = StatsValue::parse_for_type(&schema_field.ducklake_type, raw).ok()?;
    stats_value_to_scalar(&schema_field.ducklake_type, data_type, value)
}

fn stats_value_to_scalar(
    ducklake_type: &DuckLakeType,
    data_type: &DataType,
    value: StatsValue,
) -> Option<ScalarValue> {
    match (data_type, value) {
        (DataType::Boolean, StatsValue::Bool(value)) => Some(ScalarValue::Boolean(Some(value))),
        (DataType::Int8, StatsValue::Int(value)) => {
            Some(ScalarValue::Int8(Some(i8::try_from(value).ok()?)))
        }
        (DataType::Int16, StatsValue::Int(value)) => {
            Some(ScalarValue::Int16(Some(i16::try_from(value).ok()?)))
        }
        (DataType::Int32, StatsValue::Int(value)) => {
            Some(ScalarValue::Int32(Some(i32::try_from(value).ok()?)))
        }
        (DataType::Int64, StatsValue::Int(value)) => {
            Some(ScalarValue::Int64(Some(i64::try_from(value).ok()?)))
        }
        (DataType::UInt8, StatsValue::UInt(value)) => {
            Some(ScalarValue::UInt8(Some(u8::try_from(value).ok()?)))
        }
        (DataType::UInt16, StatsValue::UInt(value)) => {
            Some(ScalarValue::UInt16(Some(u16::try_from(value).ok()?)))
        }
        (DataType::UInt32, StatsValue::UInt(value)) => {
            Some(ScalarValue::UInt32(Some(u32::try_from(value).ok()?)))
        }
        (DataType::UInt64, StatsValue::UInt(value)) => {
            Some(ScalarValue::UInt64(Some(u64::try_from(value).ok()?)))
        }
        (DataType::Float32, StatsValue::Float(value)) if value.is_finite() => {
            Some(ScalarValue::Float32(Some(value as f32)))
        }
        (DataType::Float64, StatsValue::Float(value)) if value.is_finite() => {
            Some(ScalarValue::Float64(Some(value)))
        }
        (DataType::Decimal256(precision, scale), StatsValue::Int(value))
            if matches!(ducklake_type, DuckLakeType::Int128) =>
        {
            Some(ScalarValue::Decimal256(
                Some(i256::from_i128(value)),
                *precision,
                *scale,
            ))
        }
        (
            DataType::Decimal128(precision, scale),
            StatsValue::Decimal {
                unscaled,
                scale: value_scale,
            },
        ) if i8::try_from(value_scale).ok()? == *scale => {
            Some(ScalarValue::Decimal128(Some(unscaled), *precision, *scale))
        }
        (DataType::Date32, StatsValue::DateDays(value)) => {
            Some(ScalarValue::Date32(Some(i32::try_from(value).ok()?)))
        }
        (DataType::Time64(TimeUnit::Microsecond), StatsValue::TimeNanos(value)) => {
            if value % 1_000 == 0 {
                Some(ScalarValue::Time64Microsecond(Some(
                    i64::try_from(value / 1_000).ok()?,
                )))
            } else {
                None
            }
        }
        (DataType::Time64(TimeUnit::Nanosecond), StatsValue::TimeNanos(value)) => Some(
            ScalarValue::Time64Nanosecond(Some(i64::try_from(value).ok()?)),
        ),
        (DataType::Timestamp(TimeUnit::Second, timezone), StatsValue::TimestampNanos(value)) => {
            if value % 1_000_000_000 == 0 {
                Some(ScalarValue::TimestampSecond(
                    Some(i64::try_from(value / 1_000_000_000).ok()?),
                    timezone.clone(),
                ))
            } else {
                None
            }
        }
        (
            DataType::Timestamp(TimeUnit::Millisecond, timezone),
            StatsValue::TimestampNanos(value),
        ) => {
            if value % 1_000_000 == 0 {
                Some(ScalarValue::TimestampMillisecond(
                    Some(i64::try_from(value / 1_000_000).ok()?),
                    timezone.clone(),
                ))
            } else {
                None
            }
        }
        (
            DataType::Timestamp(TimeUnit::Microsecond, timezone),
            StatsValue::TimestampNanos(value),
        ) => {
            if value % 1_000 == 0 {
                Some(ScalarValue::TimestampMicrosecond(
                    Some(i64::try_from(value / 1_000).ok()?),
                    timezone.clone(),
                ))
            } else {
                None
            }
        }
        (
            DataType::Timestamp(TimeUnit::Nanosecond, timezone),
            StatsValue::TimestampNanos(value),
        ) => Some(ScalarValue::TimestampNanosecond(
            Some(i64::try_from(value).ok()?),
            timezone.clone(),
        )),
        (
            DataType::Interval(IntervalUnit::MonthDayNano),
            StatsValue::Interval {
                months,
                days,
                nanoseconds,
            },
        ) => Some(ScalarValue::new_interval_mdn(months, days, nanoseconds)),
        (DataType::Utf8, StatsValue::String(value)) => Some(ScalarValue::Utf8(Some(value))),
        (DataType::LargeUtf8, StatsValue::String(value)) => {
            Some(ScalarValue::LargeUtf8(Some(value)))
        }
        (DataType::Utf8View, StatsValue::String(value)) => Some(ScalarValue::Utf8View(Some(value))),
        (DataType::Binary, StatsValue::Bytes(value)) => Some(ScalarValue::Binary(Some(value))),
        (DataType::LargeBinary, StatsValue::Bytes(value)) => {
            Some(ScalarValue::LargeBinary(Some(value)))
        }
        (DataType::FixedSizeBinary(16), StatsValue::Uuid(value)) => {
            Some(ScalarValue::FixedSizeBinary(16, Some(value.to_vec())))
        }
        (DataType::FixedSizeBinary(size), StatsValue::Bytes(value))
            if usize::try_from(*size).ok()? == value.len() =>
        {
            Some(ScalarValue::FixedSizeBinary(*size, Some(value)))
        }
        _ => None,
    }
}

fn catalog_count_to_usize(value: i64, label: &str) -> Result<usize> {
    usize::try_from(value)
        .map_err(|_| DataFusionError::Plan(format!("DuckLake catalog has invalid {label} {value}")))
}

fn catalog_size_to_u64(value: i64, label: &str) -> Result<u64> {
    u64::try_from(value).map_err(|_| {
        DataFusionError::Plan(format!(
            "DuckLake catalog has invalid {label} file_size_bytes {value}"
        ))
    })
}

#[derive(Clone)]
struct DuckLakeAppendSink<B: ?Sized> {
    backend: Arc<B>,
    schema_name: String,
    table_name: String,
    input_schema: SchemaRef,
    schema: SchemaRef,
    target_file_size_override: Option<usize>,
    expr_planners: Vec<Arc<dyn ExprPlanner>>,
}

impl<B: ?Sized> Debug for DuckLakeAppendSink<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DuckLakeAppendSink")
            .field("schema_name", &self.schema_name)
            .field("table_name", &self.table_name)
            .finish_non_exhaustive()
    }
}

impl<B> DisplayAs for DuckLakeAppendSink<B>
where
    B: CatalogBackend + ?Sized + 'static,
{
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(
                    f,
                    "DuckLakeAppendSink: table={}.{}",
                    self.schema_name, self.table_name
                )
            }
            DisplayFormatType::TreeRender => write!(f, ""),
        }
    }
}

enum CommitAttemptError {
    DataFusion(DataFusionError),
    Storage(StorageError),
}

enum StagedAppend {
    Empty,
    Inlined(StagedInlinedAppend),
    Files {
        files: Vec<StagedAppendFile>,
        row_count: u64,
    },
}

struct StagedInlinedAppend {
    table_id: TableId,
    schema_version: i64,
    schema: TableSchema,
    batches: Vec<RecordBatch>,
    column_stats: Vec<FileColumnStats>,
    rows_appended: i64,
}

impl CommitAttemptError {
    fn into_datafusion(self) -> DataFusionError {
        match self {
            Self::DataFusion(err) => err,
            Self::Storage(err) => to_df_err(err),
        }
    }
}

impl From<DataFusionError> for CommitAttemptError {
    fn from(err: DataFusionError) -> Self {
        Self::DataFusion(err)
    }
}

#[async_trait]
impl<B> DataSink for DuckLakeAppendSink<B>
where
    B: CatalogBackend + ?Sized + 'static,
{
    #[allow(clippy::misnamed_getters)]
    fn schema(&self) -> &SchemaRef {
        &self.input_schema
    }

    async fn write_all(
        &self,
        mut data: SendableRecordBatchStream,
        context: &Arc<TaskContext>,
    ) -> Result<u64> {
        let conflict_plan =
            ConflictPlan::from_config("append", context.session_config().options())?;
        let staged = self
            .stage_append_stream(&mut data, context, conflict_plan)
            .await?;
        match staged {
            StagedAppend::Empty => Ok(0),
            StagedAppend::Inlined(inlined) => {
                let row_count = u64::try_from(inlined.rows_appended)
                    .map_err(|_| DataFusionError::Execution("append row count overflow".into()))?;
                retry_conflicting_commit(conflict_plan, || async {
                    self.commit_staged_inlined_append_once(&inlined).await
                })
                .await?;
                Ok(row_count)
            }
            StagedAppend::Files { files, row_count } => {
                let mut written_paths = Vec::with_capacity(files.len());
                for file in &files {
                    if let Err(err) = write_append_parquet(
                        context,
                        &file.resolved_write_path,
                        file.temp_path.as_ref(),
                    )
                    .await
                    {
                        conflict_plan
                            .cleanup_task_paths(context, &written_paths)
                            .await;
                        return Err(err);
                    }
                    written_paths.push(file.resolved_write_path.clone());
                }

                if let Err(err) = retry_conflicting_commit(conflict_plan, || async {
                    self.commit_staged_append_files_once(&files).await
                })
                .await
                {
                    conflict_plan
                        .cleanup_task_paths(context, &written_paths)
                        .await;
                    return Err(err);
                }
                Ok(row_count)
            }
        }
    }
}

impl<B> DuckLakeAppendSink<B>
where
    B: CatalogBackend + ?Sized + 'static,
{
    async fn stage_append_stream(
        &self,
        data: &mut SendableRecordBatchStream,
        context: &Arc<TaskContext>,
        conflict_plan: ConflictPlan,
    ) -> Result<StagedAppend> {
        let metadata = self.backend.metadata().await.map_err(to_df_err)?;
        if metadata.data_path.is_empty() {
            return Err(DataFusionError::NotImplemented(
                "append writes require DuckLake data_path".into(),
            ));
        }
        let plan = plan_table_scan(
            self.backend.as_ref(),
            &self.schema_name,
            &self.table_name,
            SnapshotSelector::Latest,
        )
        .await
        .map_err(to_df_err)?;
        let options = context.session_config().options();
        ensure_scan_plan_contained(options, &plan)?;
        // Append file names are library-generated (`ducklake-<uuid>.parquet`)
        // with no `..`, so validating the catalog-controlled write base
        // (`data_path`/`schema.path`/`table.path`) is sufficient to contain every
        // generated append path.
        let append_write_base = resolve_path("", true, &metadata, &plan.table, &plan.schema_entry);
        ensure_path_contained(options, &metadata.data_path, &append_write_base)?;
        let partition_values =
            AppendPartitionCollector::try_new(self.backend.as_ref(), &plan).await?;
        let snapshots = self.backend.snapshots().await.map_err(to_df_err)?;
        let snapshot = snapshots
            .iter()
            .find(|snapshot| snapshot.snapshot_id == plan.snapshot)
            .ok_or_else(|| {
                DataFusionError::Plan(format!("snapshot {} not found", plan.snapshot.0))
            })?;
        let data_inlining_row_limit = scoped_data_inlining_row_limit(&metadata, &plan, options)?;
        let logical_schema = arrow_schema_of(&plan.schema)?;
        let inlined_write_sort = append_write_sort(
            context,
            &self.expr_planners,
            self.backend.as_ref(),
            &metadata,
            &plan,
            &logical_schema,
        )
        .await?;
        let mut pending_files = Vec::new();
        let mut file_by_partition_key: HashMap<Vec<Option<String>>, usize> = HashMap::new();
        let target_file_size_bytes = Some(
            self.target_file_size_override
                .unwrap_or(append_target_file_size_bytes(&metadata, &plan)?),
        );
        let mut row_count = 0_u64;
        let mut rows_appended = 0_i64;
        let mut inline_batches = Vec::new();
        let mut inline_rows = 0_usize;
        let mut inline_candidate = self.backend.supports_inlined_appends()
            && append_inlining_supported_by_provider(
                &plan.schema,
                variant_inlining(self.backend.inlines_variant_natively(), &metadata),
            )
            && data_inlining_row_limit > 0;
        // A variant inside a struct, list or map can be inlined but not
        // written to a data file.
        if !inline_candidate {
            ensure_parquet_data_write_supported_schema(&plan.schema, "append writes")?;
        }

        while let Some(batch) = data.next().await.transpose()? {
            if batch.num_rows() == 0 {
                continue;
            }
            ensure_arrow_not_null_constraints_for_batch(
                &self.table_name,
                &self.schema,
                &batch,
                "append writes",
            )?;
            let batch = RecordBatch::try_new(Arc::clone(&self.schema), batch.columns().to_vec())?;
            ensure_not_null_constraints_for_batch(&plan, &batch, "append writes")?;
            row_count = row_count
                .checked_add(batch.num_rows() as u64)
                .ok_or_else(|| DataFusionError::Execution("append row count overflow".into()))?;
            let batch_rows = i64::try_from(batch.num_rows())
                .map_err(|_| DataFusionError::Execution("append row count overflow".into()))?;
            rows_appended = rows_appended
                .checked_add(batch_rows)
                .ok_or_else(|| DataFusionError::Execution("append row count overflow".into()))?;

            if inline_candidate {
                let next_inline_rows =
                    inline_rows.checked_add(batch.num_rows()).ok_or_else(|| {
                        DataFusionError::Execution("append row count overflow".into())
                    })?;
                if next_inline_rows <= data_inlining_row_limit
                    && (self.backend.inlined_nested_values_hold_nul()
                        || !batch_has_nested_nul_string(&batch))
                {
                    inline_rows = next_inline_rows;
                    inline_batches.push(batch);
                    continue;
                }

                ensure_parquet_data_write_supported_schema(&plan.schema, "append writes")?;
                for inline_batch in inline_batches.drain(..) {
                    write_append_batch_to_pending_files(
                        &mut pending_files,
                        &mut file_by_partition_key,
                        &plan,
                        &metadata,
                        &self.schema,
                        snapshot.next_file_id,
                        partition_values.as_ref(),
                        target_file_size_bytes,
                        None,
                        Some(conflict_plan),
                        inline_batch,
                    )?;
                }
                inline_candidate = false;
            }

            write_append_batch_to_pending_files(
                &mut pending_files,
                &mut file_by_partition_key,
                &plan,
                &metadata,
                &self.schema,
                snapshot.next_file_id,
                partition_values.as_ref(),
                target_file_size_bytes,
                None,
                Some(conflict_plan),
                batch,
            )?;
        }

        if row_count == 0 {
            return Ok(StagedAppend::Empty);
        }

        if inline_candidate {
            let batches = sorted_inlined_append_batches(
                &logical_schema,
                &inline_batches,
                inlined_write_sort.as_ref(),
            )?;
            let column_stats = append_column_stats(
                plan.table.table_id,
                &plan.schema,
                &batches,
                records_v1_1_metadata(&metadata),
            )?;
            return Ok(StagedAppend::Inlined(StagedInlinedAppend {
                table_id: plan.table.table_id,
                schema_version: snapshot.schema_version,
                schema: plan.schema,
                batches,
                column_stats,
                rows_appended,
            }));
        }

        if pending_files.is_empty() {
            return Ok(StagedAppend::Empty);
        }

        let files = pending_files
            .into_iter()
            .map(|pending| pending.finish(plan.table.table_id, plan.snapshot))
            .collect::<Result<Vec<_>>>()?;
        Ok(StagedAppend::Files { files, row_count })
    }

    async fn commit_staged_append_files_once(
        &self,
        staged: &[StagedAppendFile],
    ) -> std::result::Result<(), CommitAttemptError> {
        let snapshots = self.backend.snapshots().await.map_err(to_df_err)?;
        let snapshot = latest_catalog_snapshot(&snapshots)?;
        let append_files = staged
            .iter()
            .enumerate()
            .map(|(idx, staged)| {
                let data_file_id = snapshot
                    .next_file_id
                    .checked_add(i64::try_from(idx).map_err(|_| {
                        DataFusionError::Execution("append file count overflow".into())
                    })?)
                    .ok_or_else(|| DataFusionError::Execution("append file id overflow".into()))?;
                Ok(staged.to_append_file(DataFileId(data_file_id), snapshot.snapshot_id))
            })
            .collect::<Result<Vec<_>>>()?;
        self.backend
            .commit_append_files(append_files)
            .await
            .map(|_| ())
            .map_err(CommitAttemptError::Storage)
    }

    async fn commit_staged_inlined_append_once(
        &self,
        staged: &StagedInlinedAppend,
    ) -> std::result::Result<(), CommitAttemptError> {
        let snapshots = self.backend.snapshots().await.map_err(to_df_err)?;
        let snapshot = latest_catalog_snapshot(&snapshots)?;
        self.backend
            .commit_append_inlined_data(InlinedDataAppendCommit {
                table_id: staged.table_id,
                expected_snapshot: snapshot.snapshot_id,
                schema_version: staged.schema_version,
                schema: staged.schema.clone(),
                batches: staged.batches.clone(),
                column_stats: staged.column_stats.clone(),
                rows_appended: staged.rows_appended,
                changes_made: format!("inserted_into_table:{}", staged.table_id.0),
                commit_message: "datafusion append".into(),
            })
            .await
            .map(|_| ())
            .map_err(CommitAttemptError::Storage)
    }
}

fn sorted_inlined_append_batches(
    schema: &SchemaRef,
    batches: &[RecordBatch],
    write_sort: Option<&DuckLakeWriteSort>,
) -> Result<Vec<RecordBatch>> {
    let Some(write_sort) = write_sort else {
        return Ok(batches.to_vec());
    };
    if batches.is_empty() {
        return Ok(Vec::new());
    }
    let batch = if batches.len() == 1 {
        batches[0].clone()
    } else {
        concat_batches(schema, batches.iter()).map_err(DataFusionError::from)?
    };
    write_sort.sort_batch(&batch).map(|batch| vec![batch])
}

#[allow(clippy::too_many_arguments)]
fn write_append_batch_to_pending_files(
    pending_files: &mut Vec<PendingAppendFile>,
    file_by_partition_key: &mut HashMap<Vec<Option<String>>, usize>,
    plan: &TableScanPlan,
    metadata: &ducklake_catalog::CatalogMetadata,
    schema: &SchemaRef,
    next_file_id: i64,
    partition_values: Option<&AppendPartitionCollector>,
    target_file_size_bytes: Option<usize>,
    write_sort: Option<&DuckLakeWriteSort>,
    conflict_plan: Option<ConflictPlan>,
    batch: RecordBatch,
) -> Result<()> {
    if let Some(partition_values) = partition_values {
        let mut masks_by_key: HashMap<Vec<Option<String>>, Vec<bool>> = HashMap::new();
        for row in 0..batch.num_rows() {
            let key = partition_values.values_for_row(&batch, row)?;
            masks_by_key
                .entry(key)
                .or_insert_with(|| vec![false; batch.num_rows()])[row] = true;
        }
        for (key, mask) in masks_by_key {
            let mask = BooleanArray::from(mask);
            let filtered = filter_record_batch(&batch, &mask).map_err(DataFusionError::from)?;
            write_partitioned_batch_to_pending_file(
                pending_files,
                file_by_partition_key,
                plan,
                metadata,
                schema,
                next_file_id,
                Some(partition_values),
                target_file_size_bytes,
                write_sort,
                conflict_plan,
                key,
                filtered,
            )?;
        }
        return Ok(());
    }

    write_batch_to_pending_file(
        pending_files,
        file_by_partition_key,
        plan,
        metadata,
        schema,
        next_file_id,
        None,
        target_file_size_bytes,
        write_sort,
        conflict_plan,
        Vec::new(),
        batch,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
fn write_partitioned_batch_to_pending_file(
    pending_files: &mut Vec<PendingAppendFile>,
    file_by_partition_key: &mut HashMap<Vec<Option<String>>, usize>,
    plan: &TableScanPlan,
    metadata: &ducklake_catalog::CatalogMetadata,
    schema: &SchemaRef,
    next_file_id: i64,
    partition_template: Option<&AppendPartitionCollector>,
    target_file_size_bytes: Option<usize>,
    write_sort: Option<&DuckLakeWriteSort>,
    conflict_plan: Option<ConflictPlan>,
    partition_key: Vec<Option<String>>,
    batch: RecordBatch,
) -> Result<()> {
    let Some(target_file_size_bytes) = target_file_size_bytes else {
        return write_batch_to_pending_file(
            pending_files,
            file_by_partition_key,
            plan,
            metadata,
            schema,
            next_file_id,
            partition_template,
            None,
            write_sort,
            conflict_plan,
            partition_key,
            batch,
            None,
        );
    };
    let Some(rows_per_chunk) = append_chunk_rows_for_target(&batch, target_file_size_bytes) else {
        return write_batch_to_pending_file(
            pending_files,
            file_by_partition_key,
            plan,
            metadata,
            schema,
            next_file_id,
            partition_template,
            Some(target_file_size_bytes),
            write_sort,
            conflict_plan,
            partition_key,
            batch,
            None,
        );
    };

    let row_size_bytes = estimated_record_batch_row_size(&batch);
    let mut offset = 0;
    while offset < batch.num_rows() {
        let len = rows_per_chunk.min(batch.num_rows() - offset);
        let estimated_batch_size_bytes = row_size_bytes.checked_mul(len).ok_or_else(|| {
            DataFusionError::Execution("append file size estimate overflow".into())
        })?;
        write_batch_to_pending_file(
            pending_files,
            file_by_partition_key,
            plan,
            metadata,
            schema,
            next_file_id,
            partition_template,
            Some(target_file_size_bytes),
            write_sort,
            conflict_plan,
            partition_key.clone(),
            batch.slice(offset, len),
            Some(estimated_batch_size_bytes),
        )?;
        offset += len;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn write_batch_to_pending_file(
    pending_files: &mut Vec<PendingAppendFile>,
    file_by_partition_key: &mut HashMap<Vec<Option<String>>, usize>,
    plan: &TableScanPlan,
    metadata: &ducklake_catalog::CatalogMetadata,
    schema: &SchemaRef,
    next_file_id: i64,
    partition_template: Option<&AppendPartitionCollector>,
    target_file_size_bytes: Option<usize>,
    write_sort: Option<&DuckLakeWriteSort>,
    conflict_plan: Option<ConflictPlan>,
    partition_key: Vec<Option<String>>,
    batch: RecordBatch,
    estimated_batch_size_bytes: Option<usize>,
) -> Result<()> {
    write_batch_to_pending_file_with_row_ids(
        pending_files,
        file_by_partition_key,
        plan,
        metadata,
        schema,
        next_file_id,
        partition_template,
        target_file_size_bytes,
        write_sort,
        conflict_plan,
        partition_key,
        batch,
        None,
        estimated_batch_size_bytes,
    )
}

#[allow(clippy::too_many_arguments)]
fn write_batch_to_pending_file_with_row_ids(
    pending_files: &mut Vec<PendingAppendFile>,
    file_by_partition_key: &mut HashMap<Vec<Option<String>>, usize>,
    plan: &TableScanPlan,
    metadata: &ducklake_catalog::CatalogMetadata,
    schema: &SchemaRef,
    next_file_id: i64,
    partition_template: Option<&AppendPartitionCollector>,
    target_file_size_bytes: Option<usize>,
    write_sort: Option<&DuckLakeWriteSort>,
    conflict_plan: Option<ConflictPlan>,
    partition_key: Vec<Option<String>>,
    batch: RecordBatch,
    row_id_values: Option<ArrayRef>,
    estimated_batch_size_bytes: Option<usize>,
) -> Result<()> {
    let file_idx = if let Some(file_idx) = file_by_partition_key.get(&partition_key) {
        *file_idx
    } else {
        let file_idx = pending_files.len();
        let data_file_id = DataFileId(
            next_file_id
                + i64::try_from(file_idx)
                    .map_err(|_| DataFusionError::Execution("append file count overflow".into()))?,
        );
        let hive_path_prefix =
            append_hive_path_prefix_for_key(metadata, plan, partition_template, &partition_key)?;
        let relative_path = match conflict_plan {
            Some(conflict_plan) => conflict_plan.regenerated_append_file_path(
                plan,
                data_file_id,
                hive_path_prefix.as_deref(),
            ),
            None => append_file_relative_path(plan, data_file_id, hive_path_prefix.as_deref()),
        };
        let resolved_path = resolve_path(
            &relative_path,
            true,
            metadata,
            &plan.table,
            &plan.schema_entry,
        );
        let resolved_write_path = resolve_object_store_path(&resolved_path).map_err(to_df_err)?;
        pending_files.push(PendingAppendFile::new(
            plan.table.table_id,
            data_file_id,
            relative_path,
            resolved_write_path,
            schema,
            &plan.schema,
            partition_template.map(AppendPartitionCollector::empty_for_file),
            PendingAppendMetadata {
                write_row_id_column: row_id_values.is_some(),
                sort: write_sort.cloned(),
                ..PendingAppendMetadata::default()
            },
            metadata,
        )?);
        file_by_partition_key.insert(partition_key.clone(), file_idx);
        file_idx
    };

    if pending_files[file_idx].write_row_id_column != row_id_values.is_some() {
        return Err(DataFusionError::Internal(
            "DuckLake append attempted to mix explicit-row-id and allocated-row-id batches in one file"
                .into(),
        ));
    }
    if let Some(row_id_values) = row_id_values {
        pending_files[file_idx].write_batch_with_internal_columns(
            &batch,
            None,
            Some(row_id_values),
            estimated_batch_size_bytes,
        )?;
    } else {
        pending_files[file_idx].write_batch(&batch, estimated_batch_size_bytes)?;
    }
    if let Some(target_file_size_bytes) = target_file_size_bytes
        && pending_files[file_idx].should_rotate(target_file_size_bytes)
    {
        file_by_partition_key.remove(&partition_key);
    }
    Ok(())
}

fn append_chunk_rows_for_target(
    batch: &RecordBatch,
    target_file_size_bytes: usize,
) -> Option<usize> {
    if batch.num_rows() <= 1 || estimated_record_batch_size(batch) < target_file_size_bytes {
        return None;
    }
    let rows_per_chunk = (target_file_size_bytes / estimated_record_batch_row_size(batch)).max(1);
    (rows_per_chunk < batch.num_rows()).then_some(rows_per_chunk)
}

fn estimated_record_batch_size(batch: &RecordBatch) -> usize {
    if batch.num_rows() == 0 {
        0
    } else {
        batch.get_array_memory_size().max(batch.num_rows())
    }
}

fn estimated_record_batch_row_size(batch: &RecordBatch) -> usize {
    let rows = batch.num_rows();
    if rows == 0 {
        return 0;
    }
    estimated_record_batch_size(batch)
        .saturating_add(rows - 1)
        .checked_div(rows)
        .unwrap_or(1)
        .max(1)
}

/// Whether a struct, list or map column of the batch holds a string with a
/// NUL byte.
fn batch_has_nested_nul_string(batch: &RecordBatch) -> bool {
    fn strings_hold_nul(array: &dyn Array) -> bool {
        match array.data_type() {
            DataType::Utf8 => array
                .as_string::<i32>()
                .iter()
                .flatten()
                .any(|s| s.contains('\0')),
            DataType::LargeUtf8 => array
                .as_string::<i64>()
                .iter()
                .flatten()
                .any(|s| s.contains('\0')),
            DataType::Utf8View => array
                .as_string_view()
                .iter()
                .flatten()
                .any(|s| s.contains('\0')),
            DataType::Struct(_) => array
                .as_struct()
                .columns()
                .iter()
                .any(|c| strings_hold_nul(c)),
            DataType::List(_) => strings_hold_nul(array.as_list::<i32>().values()),
            DataType::LargeList(_) => strings_hold_nul(array.as_list::<i64>().values()),
            DataType::Map(_, _) => strings_hold_nul(array.as_map().entries()),
            _ => false,
        }
    }
    batch.columns().iter().any(|column| {
        matches!(
            column.data_type(),
            DataType::Struct(_) | DataType::List(_) | DataType::LargeList(_) | DataType::Map(_, _)
        ) && strings_hold_nul(column.as_ref())
    })
}

/// The literal defaults of the top-level columns, as values of their Arrow
/// types. A variant default is a string variant, as DuckDB reads it. An
/// expression default, or one whose text has no faithful Arrow cast (a
/// blob, a UUID or a nested value), is left out: such a column gets NULL.
fn insert_column_defaults(
    columns: &[ducklake_catalog::ColumnEntry],
    schema: &SchemaRef,
) -> HashMap<String, Expr> {
    let mut defaults = HashMap::new();
    for column in columns
        .iter()
        .filter(|column| column.parent_column.is_none())
    {
        let Some(text) = column.default_value.as_deref() else {
            continue;
        };
        let literal = column
            .default_value_type
            .as_deref()
            .is_none_or(|kind| kind.eq_ignore_ascii_case("literal"));
        if !literal || text.eq_ignore_ascii_case("NULL") {
            continue;
        }
        let Ok(field) = schema.field_with_name(&column.column_name) else {
            continue;
        };
        if let Some(default) = column_default_literal(field, text) {
            defaults.insert(column.column_name.clone(), default);
        }
    }
    defaults
}

fn column_default_literal(field: &Field, text: &str) -> Option<Expr> {
    #[cfg(feature = "variant")]
    if field.extension_type_name() == Some("arrow.parquet.variant") {
        let array = crate::variant::string_variant_array(text, 1).ok()?;
        let value = ScalarValue::try_from_array(&array, 0).ok()?;
        let metadata = datafusion::common::metadata::FieldMetadata::from(field.metadata());
        return Some(Expr::Literal(value, Some(metadata)));
    }
    match field.data_type() {
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_)
        | DataType::Struct(_)
        | DataType::List(_)
        | DataType::LargeList(_)
        | DataType::Map(_, _) => None,
        data_type => ScalarValue::Utf8(Some(text.to_string()))
            .cast_to(data_type)
            .ok()
            .map(|value| Expr::Literal(value, None)),
    }
}

/// Parquet files hold top-level variant columns only, as in DuckDB: a
/// variant inside a struct, list or map cannot be written to a data file.
fn ensure_parquet_data_write_supported_schema(schema: &TableSchema, operation: &str) -> Result<()> {
    for column in &schema.columns {
        if matches!(column.ducklake_type, DuckLakeType::Variant) {
            continue;
        }
        if let Some(path) = first_variant_field_path(&column.children, Some(&column.name)) {
            return Err(DataFusionError::NotImplemented(format!(
                "DuckLake {operation} cannot write variant field {path} to a Parquet file: \
                 only top-level variant columns can be written to data files"
            )));
        }
    }
    Ok(())
}

fn ensure_arrow_not_null_constraints_for_batch(
    table_name: &str,
    schema: &SchemaRef,
    batch: &RecordBatch,
    operation: &str,
) -> Result<()> {
    ensure_arrow_not_null_constraints_for_columns(table_name, schema, batch.columns(), operation)
}

fn ensure_arrow_not_null_constraints_for_columns(
    table_name: &str,
    schema: &SchemaRef,
    columns: &[ArrayRef],
    operation: &str,
) -> Result<()> {
    if schema.fields().len() != columns.len() {
        return Err(DataFusionError::Plan(format!(
            "DuckLake {operation} input column count {} does not match table schema column count {}",
            columns.len(),
            schema.fields().len()
        )));
    }
    for (field, column) in schema.fields().iter().zip(columns) {
        if !field.is_nullable() && column.null_count() > 0 {
            return Err(DataFusionError::Execution(format!(
                "NOT NULL constraint failed: {}.{}",
                table_name,
                field.name()
            )));
        }
    }
    Ok(())
}

fn ensure_not_null_constraints_for_batch(
    plan: &TableScanPlan,
    batch: &RecordBatch,
    operation: &str,
) -> Result<()> {
    for field in &plan.schema.columns {
        let Ok(column_index) = batch.schema().index_of(&field.name) else {
            if field_has_not_null_constraint(field) {
                return Err(DataFusionError::Plan(format!(
                    "DuckLake {operation} input is missing NOT NULL column {}.{}",
                    plan.table.table_name, field.name
                )));
            }
            continue;
        };
        let path = format!("{}.{}", plan.table.table_name, field.name);
        ensure_not_null_constraints_for_field(
            field,
            batch.column(column_index).as_ref(),
            None,
            &path,
            operation,
        )?;
    }
    Ok(())
}

fn ensure_not_null_constraints_for_field(
    field: &SchemaField,
    array: &dyn Array,
    active_rows: Option<&[bool]>,
    path: &str,
    operation: &str,
) -> Result<()> {
    if let Some(active_rows) = active_rows
        && active_rows.len() != array.len()
    {
        return Err(DataFusionError::Plan(format!(
            "DuckLake {operation} input active-row mask for {path} has length {}, expected {}",
            active_rows.len(),
            array.len()
        )));
    }

    if !field.nulls_allowed
        && (0..array.len()).any(|row| row_is_active(active_rows, row) && array.is_null(row))
    {
        return Err(DataFusionError::Execution(format!(
            "NOT NULL constraint failed: {path}"
        )));
    }

    if field.children.is_empty() {
        return Ok(());
    }

    match &field.ducklake_type {
        DuckLakeType::Struct => {
            let struct_array = array
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| {
                    DataFusionError::Plan(format!(
                        "DuckLake {operation} input column {path} is not an Arrow StructArray"
                    ))
                })?;
            let child_active_rows = present_child_rows(array, active_rows);
            for child in &field.children {
                let Some(child_array) = struct_array.column_by_name(&child.name) else {
                    if field_has_not_null_constraint(child) {
                        return Err(DataFusionError::Plan(format!(
                            "DuckLake {operation} input is missing NOT NULL column {path}.{}",
                            child.name
                        )));
                    }
                    continue;
                };
                ensure_not_null_constraints_for_field(
                    child,
                    child_array.as_ref(),
                    Some(&child_active_rows),
                    &format!("{path}.{}", child.name),
                    operation,
                )?;
            }
            Ok(())
        }
        DuckLakeType::List => {
            let Some(child) = field.children.first() else {
                return Ok(());
            };
            if let Some(list_array) = array.as_any().downcast_ref::<ListArray>() {
                let child_active_rows =
                    list_child_active_rows(list_array, array, active_rows, path, operation)?;
                ensure_not_null_constraints_for_field(
                    child,
                    list_array.values().as_ref(),
                    Some(&child_active_rows),
                    &format!("{path}.{}", child.name),
                    operation,
                )
            } else if let Some(list_array) = array.as_any().downcast_ref::<LargeListArray>() {
                let child_active_rows =
                    large_list_child_active_rows(list_array, array, active_rows, path, operation)?;
                ensure_not_null_constraints_for_field(
                    child,
                    list_array.values().as_ref(),
                    Some(&child_active_rows),
                    &format!("{path}.{}", child.name),
                    operation,
                )
            } else {
                Err(DataFusionError::Plan(format!(
                    "DuckLake {operation} input column {path} is not an Arrow ListArray or LargeListArray"
                )))
            }
        }
        DuckLakeType::Map => {
            let map_array = array.as_any().downcast_ref::<MapArray>().ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "DuckLake {operation} input column {path} is not an Arrow MapArray"
                ))
            })?;
            let entry_active_rows =
                map_entry_active_rows(map_array, array, active_rows, path, operation)?;
            let entries = map_array.entries();
            for child in &field.children {
                let Some(child_array) = entries.column_by_name(&child.name) else {
                    if field_has_not_null_constraint(child) {
                        return Err(DataFusionError::Plan(format!(
                            "DuckLake {operation} input is missing NOT NULL column {path}.{}",
                            child.name
                        )));
                    }
                    continue;
                };
                ensure_not_null_constraints_for_field(
                    child,
                    child_array.as_ref(),
                    Some(&entry_active_rows),
                    &format!("{path}.{}", child.name),
                    operation,
                )?;
            }
            Ok(())
        }
        _ => Err(DataFusionError::Plan(format!(
            "DuckLake {operation} input column {path} has nested metadata but type {} is not nested",
            field.type_name
        ))),
    }
}

fn field_has_not_null_constraint(field: &SchemaField) -> bool {
    !field.nulls_allowed || field.children.iter().any(field_has_not_null_constraint)
}

fn row_is_active(active_rows: Option<&[bool]>, row: usize) -> bool {
    active_rows.is_none_or(|active_rows| active_rows[row])
}

fn present_child_rows(array: &dyn Array, active_rows: Option<&[bool]>) -> Vec<bool> {
    (0..array.len())
        .map(|row| row_is_active(active_rows, row) && !array.is_null(row))
        .collect()
}

fn list_child_active_rows(
    list_array: &ListArray,
    array: &dyn Array,
    active_rows: Option<&[bool]>,
    path: &str,
    operation: &str,
) -> Result<Vec<bool>> {
    let values_len = list_array.values().len();
    let mut child_active_rows = vec![false; values_len];
    let offsets = list_array.value_offsets();
    for row in 0..array.len() {
        if !row_is_active(active_rows, row) || array.is_null(row) {
            continue;
        }
        mark_child_offsets(
            &mut child_active_rows,
            offsets[row] as i64,
            offsets[row + 1] as i64,
            path,
            operation,
        )?;
    }
    Ok(child_active_rows)
}

fn large_list_child_active_rows(
    list_array: &LargeListArray,
    array: &dyn Array,
    active_rows: Option<&[bool]>,
    path: &str,
    operation: &str,
) -> Result<Vec<bool>> {
    let values_len = list_array.values().len();
    let mut child_active_rows = vec![false; values_len];
    let offsets = list_array.value_offsets();
    for row in 0..array.len() {
        if !row_is_active(active_rows, row) || array.is_null(row) {
            continue;
        }
        mark_child_offsets(
            &mut child_active_rows,
            offsets[row],
            offsets[row + 1],
            path,
            operation,
        )?;
    }
    Ok(child_active_rows)
}

fn map_entry_active_rows(
    map_array: &MapArray,
    array: &dyn Array,
    active_rows: Option<&[bool]>,
    path: &str,
    operation: &str,
) -> Result<Vec<bool>> {
    let mut entry_active_rows = vec![false; map_array.entries().len()];
    let offsets = map_array.value_offsets();
    for row in 0..array.len() {
        if !row_is_active(active_rows, row) || array.is_null(row) {
            continue;
        }
        mark_child_offsets(
            &mut entry_active_rows,
            offsets[row] as i64,
            offsets[row + 1] as i64,
            path,
            operation,
        )?;
    }
    Ok(entry_active_rows)
}

fn mark_child_offsets(
    active_rows: &mut [bool],
    start: i64,
    end: i64,
    path: &str,
    operation: &str,
) -> Result<()> {
    if start < 0 || end < start || end as usize > active_rows.len() {
        return Err(DataFusionError::Plan(format!(
            "DuckLake {operation} input column {path} has invalid nested offsets {start}..{end} for {} child values",
            active_rows.len()
        )));
    }
    active_rows[start as usize..end as usize].fill(true);
    Ok(())
}

fn first_variant_field_path(fields: &[SchemaField], parent: Option<&str>) -> Option<String> {
    for field in fields {
        let path = match parent {
            Some(parent) => format!("{parent}.{}", field.name),
            None => field.name.clone(),
        };
        if matches!(field.ducklake_type, DuckLakeType::Variant) {
            return Some(path);
        }
        if let Some(path) = first_variant_field_path(&field.children, Some(&path)) {
            return Some(path);
        }
    }
    None
}

/// Whether the catalog format has the columns DuckLake 1.1 added for data
/// files and column statistics.
fn records_v1_1_metadata(metadata: &CatalogMetadata) -> bool {
    metadata
        .format_version()
        .is_ok_and(|version| version.supports_v1_1_metadata())
}

/// How many rows pick the shredded layout of a file's variant columns:
/// DuckDB picks it from one row group of this many rows.
const VARIANT_SHREDDING_SAMPLE_ROWS: usize = 122_880;

struct PendingAppendFile {
    data_file_id: DataFileId,
    relative_path: String,
    resolved_write_path: ducklake_storage::ResolvedObjectStorePath,
    temp_path: TempPath,
    writer_schema: SchemaRef,
    /// Created with the first batch written when the file has variant
    /// columns, whose shredded layout depends on their values.
    writer: Option<ArrowWriter<BufWriter<fs::File>>>,
    output: Option<fs::File>,
    /// The schema the Parquet writer was created with.
    parquet_schema: Option<SchemaRef>,
    variant_columns: Vec<VariantWriteColumn>,
    write_snapshot_column: bool,
    write_row_id_column: bool,
    begin_snapshot: Option<SnapshotId>,
    partial_max: Option<SnapshotId>,
    row_id_start: Option<i64>,
    row_count: u64,
    estimated_size_floor_bytes: usize,
    column_stats: AppendStatsCollector,
    /// The catalog records row group counts and exact-bound flags.
    records_v1_1_metadata: bool,
    partition_values: Option<AppendPartitionCollector>,
    sort: Option<DuckLakeWriteSort>,
    buffered_batches: Vec<RecordBatch>,
    /// Batches held until enough rows are seen to pick how the variant
    /// columns are shredded.
    variant_sample: Vec<RecordBatch>,
    variant_sample_rows: usize,
}

#[derive(Debug, Clone, Default)]
struct PendingAppendMetadata {
    begin_snapshot: Option<SnapshotId>,
    partial_max: Option<SnapshotId>,
    row_id_start: Option<i64>,
    write_snapshot_column: bool,
    write_row_id_column: bool,
    sort: Option<DuckLakeWriteSort>,
}

pub(crate) struct StagedCreateTableAppendFile {
    pub(crate) file: AppendFile,
    pub(crate) resolved_write_path: ducklake_storage::ResolvedObjectStorePath,
    pub(crate) temp_path: TempPath,
}

pub(crate) enum StagedCreateTableData {
    Empty,
    Inlined {
        batches: Vec<RecordBatch>,
        column_stats: Vec<FileColumnStats>,
        rows_inserted: i64,
    },
    Files(Vec<StagedCreateTableAppendFile>),
}

struct StagedAppendFile {
    table_id: TableId,
    data_file_id: DataFileId,
    relative_path: String,
    resolved_write_path: ducklake_storage::ResolvedObjectStorePath,
    temp_path: TempPath,
    begin_snapshot: Option<SnapshotId>,
    record_count: i64,
    file_size_bytes: i64,
    footer_size: Option<i64>,
    row_id_start: Option<i64>,
    explicit_row_ids: bool,
    column_stats: Vec<FileColumnStats>,
    variant_stats: Vec<FileVariantStats>,
    partition_id: Option<PartitionId>,
    partition_values: Vec<FilePartitionValue>,
    encryption_key: Option<String>,
    mapping_id: Option<ducklake_catalog::MappingId>,
    partial_max: Option<SnapshotId>,
    row_group_count: Option<i64>,
}

impl StagedAppendFile {
    fn to_append_file(
        &self,
        data_file_id: DataFileId,
        expected_snapshot: SnapshotId,
    ) -> AppendFile {
        let mut column_stats = self.column_stats.clone();
        for stats in &mut column_stats {
            stats.data_file_id = data_file_id;
        }
        let mut variant_stats = self.variant_stats.clone();
        for stats in &mut variant_stats {
            stats.data_file_id = data_file_id;
        }
        let mut partition_values = self.partition_values.clone();
        for value in &mut partition_values {
            value.data_file_id = data_file_id;
        }
        AppendFile {
            table_id: self.table_id,
            expected_snapshot,
            data_file_id,
            begin_snapshot: self.begin_snapshot,
            path: self.relative_path.clone(),
            path_is_relative: true,
            record_count: self.record_count,
            file_size_bytes: self.file_size_bytes,
            footer_size: self.footer_size,
            row_id_start: self.row_id_start,
            explicit_row_ids: self.explicit_row_ids,
            column_stats,
            variant_stats,
            partition_id: self.partition_id,
            partition_values,
            encryption_key: self.encryption_key.clone(),
            mapping_id: self.mapping_id,
            partial_max: self.partial_max,
            row_group_count: self.row_group_count,
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn stage_create_table_data(
    metadata: &CatalogMetadata,
    schema_entry: SchemaEntry,
    latest_snapshot: &Snapshot,
    table_id: TableId,
    table_name: &str,
    columns: &[CreateTableColumn],
    input_schema: &SchemaRef,
    batches: &[RecordBatch],
    supports_inlined_appends: bool,
    inlines_variant_natively: bool,
    inlined_nested_values_hold_nul: bool,
    session_default_data_inlining_row_limit: usize,
) -> Result<StagedCreateTableData> {
    if batches.is_empty() {
        return Ok(StagedCreateTableData::Empty);
    }

    let table_schema = create_table_schema_from_columns(table_id, latest_snapshot, columns)?;
    let schema_id = schema_entry.schema_id;
    let can_inline_schema = append_inlining_supported_by_provider(
        &table_schema,
        variant_inlining(inlines_variant_natively, metadata),
    );
    let write_schema = arrow_schema_of(&table_schema)?;
    if input_schema.fields().len() != write_schema.fields().len() {
        return Err(DataFusionError::Plan(format!(
            "DuckLake CREATE TABLE AS input has {} columns but target table has {} columns",
            input_schema.fields().len(),
            write_schema.fields().len()
        )));
    }
    for (input, target) in input_schema.fields().iter().zip(write_schema.fields()) {
        if input.data_type() != target.data_type()
            && cast(
                new_null_array(input.data_type(), 0).as_ref(),
                target.data_type(),
            )
            .is_err()
        {
            return Err(DataFusionError::Plan(format!(
                "DuckLake CREATE TABLE AS column {} has input type {} but target type {}",
                target.name(),
                input.data_type(),
                target.data_type()
            )));
        }
    }

    let mut write_batches = Vec::new();
    let mut rows_inserted = 0_i64;
    for batch in batches {
        if batch.num_rows() == 0 {
            continue;
        }
        let columns = batch
            .columns()
            .iter()
            .zip(write_schema.fields())
            .map(|(array, target)| {
                if array.data_type() == target.data_type() {
                    Ok(Arc::clone(array))
                } else {
                    cast(array.as_ref(), target.data_type()).map_err(DataFusionError::from)
                }
            })
            .collect::<Result<Vec<_>>>()?;
        let write_batch = RecordBatch::try_new(Arc::clone(&write_schema), columns)?;
        rows_inserted = rows_inserted
            .checked_add(i64::try_from(write_batch.num_rows()).map_err(|_| {
                DataFusionError::Execution("CREATE TABLE AS row count overflow".into())
            })?)
            .ok_or_else(|| {
                DataFusionError::Execution("CREATE TABLE AS row count overflow".into())
            })?;
        write_batches.push(write_batch);
    }

    if rows_inserted == 0 {
        return Ok(StagedCreateTableData::Empty);
    }

    if metadata.data_path.is_empty() {
        return Err(DataFusionError::NotImplemented(
            "DuckLake CREATE TABLE AS requires DuckLake data_path".into(),
        ));
    }

    let table = TableEntry {
        table_id,
        table_uuid: String::new(),
        validity: Validity {
            begin: SnapshotId(latest_snapshot.snapshot_id.0 + 1),
            end: None,
        },
        schema_id: schema_entry.schema_id,
        table_name: table_name.to_string(),
        path: Some(format!("{table_name}/")),
        path_is_relative: true,
    };
    let plan = TableScanPlan {
        schema_entry,
        table,
        schema: table_schema.clone(),
        snapshot: latest_snapshot.snapshot_id,
        data_path: metadata.data_path.clone(),
        files: Vec::new(),
        stats: Vec::new(),
        variant_stats: Vec::new(),
        table_column_stats: Vec::new(),
        partition_values: Vec::new(),
        inlined: Vec::new(),
    };
    for batch in &write_batches {
        ensure_not_null_constraints_for_batch(&plan, batch, "CREATE TABLE AS")?;
    }

    let data_inlining_row_limit = ctas_data_inlining_row_limit(
        metadata,
        schema_id.0,
        session_default_data_inlining_row_limit,
    )?;
    if supports_inlined_appends
        && data_inlining_row_limit > 0
        && can_inline_schema
        && usize::try_from(rows_inserted)
            .ok()
            .is_some_and(|rows| rows <= data_inlining_row_limit)
        && (inlined_nested_values_hold_nul
            || !write_batches.iter().any(batch_has_nested_nul_string))
    {
        let column_stats = append_column_stats(
            table_id,
            &table_schema,
            &write_batches,
            records_v1_1_metadata(metadata),
        )?;
        return Ok(StagedCreateTableData::Inlined {
            batches: write_batches,
            column_stats,
            rows_inserted,
        });
    }

    ensure_parquet_data_write_supported_schema(&table_schema, "CREATE TABLE AS")?;
    let target_file_size_bytes = Some(append_target_file_size_bytes(metadata, &plan)?);
    let mut pending_files = Vec::new();
    let mut file_by_partition_key = HashMap::new();

    for write_batch in write_batches {
        write_batch_to_pending_file(
            &mut pending_files,
            &mut file_by_partition_key,
            &plan,
            metadata,
            &write_schema,
            latest_snapshot.next_file_id,
            None,
            target_file_size_bytes,
            None,
            None,
            Vec::new(),
            write_batch,
            None,
        )?;
    }

    pending_files
        .into_iter()
        .map(|pending| {
            let staged = pending.finish(table_id, latest_snapshot.snapshot_id)?;
            let file = staged.to_append_file(staged.data_file_id, latest_snapshot.snapshot_id);
            Ok(StagedCreateTableAppendFile {
                file,
                resolved_write_path: staged.resolved_write_path,
                temp_path: staged.temp_path,
            })
        })
        .collect::<Result<Vec<_>>>()
        .map(StagedCreateTableData::Files)
}

fn create_table_schema_from_columns(
    table_id: TableId,
    latest_snapshot: &Snapshot,
    columns: &[CreateTableColumn],
) -> Result<TableSchema> {
    let new_snapshot = SnapshotId(latest_snapshot.snapshot_id.0 + 1);
    let column_entries = columns
        .iter()
        .map(|column| ColumnEntry {
            column_id: column.column_id,
            validity: Validity {
                begin: new_snapshot,
                end: None,
            },
            table_id,
            column_order: column.column_order,
            column_name: column.column_name.clone(),
            column_type: column.column_type.clone(),
            initial_default: None,
            default_value: Some("NULL".to_string()),
            nulls_allowed: column.nulls_allowed,
            parent_column: column.parent_column,
            default_value_type: Some("literal".to_string()),
            default_value_dialect: Some("duckdb".to_string()),
        })
        .collect::<Vec<_>>();
    try_build_schema(&column_entries, new_snapshot)
        .map_err(|err| to_df_err(StorageError::Catalog(err)))
}

impl PendingAppendFile {
    #[allow(clippy::too_many_arguments)]
    fn new(
        table_id: TableId,
        data_file_id: DataFileId,
        relative_path: String,
        resolved_write_path: ducklake_storage::ResolvedObjectStorePath,
        arrow_schema: &SchemaRef,
        table_schema: &TableSchema,
        partition_values: Option<AppendPartitionCollector>,
        metadata: PendingAppendMetadata,
        catalog: &CatalogMetadata,
    ) -> Result<Self> {
        let writer_schema = schema_with_internal_columns(
            arrow_schema,
            metadata.write_snapshot_column,
            metadata.write_row_id_column,
        );
        let staged_file = NamedTempFile::new().map_err(DataFusionError::IoError)?;
        let file = staged_file.reopen().map_err(DataFusionError::IoError)?;
        let temp_path = staged_file.into_temp_path();
        let variant_columns = VariantWriteColumn::for_schema(table_id, data_file_id, table_schema);
        let (writer, output) = if variant_columns.is_empty() {
            (Some(new_parquet_writer(file, &writer_schema)?), None)
        } else {
            (None, Some(file))
        };
        let parquet_schema = writer.is_some().then(|| Arc::clone(&writer_schema));
        Ok(Self {
            data_file_id,
            relative_path,
            resolved_write_path,
            temp_path,
            writer_schema,
            parquet_schema,
            writer,
            output,
            variant_columns,
            write_snapshot_column: metadata.write_snapshot_column,
            write_row_id_column: metadata.write_row_id_column,
            begin_snapshot: metadata.begin_snapshot,
            partial_max: metadata.partial_max,
            row_id_start: metadata.row_id_start,
            row_count: 0,
            estimated_size_floor_bytes: 0,
            column_stats: AppendStatsCollector::new(table_id, data_file_id, table_schema),
            records_v1_1_metadata: records_v1_1_metadata(catalog),
            partition_values,
            sort: metadata.sort,
            buffered_batches: Vec::new(),
            variant_sample: Vec::new(),
            variant_sample_rows: 0,
        })
    }

    fn write_batch(
        &mut self,
        batch: &RecordBatch,
        estimated_batch_size_bytes: Option<usize>,
    ) -> Result<()> {
        self.write_batch_with_snapshot(batch, None, estimated_batch_size_bytes)
    }

    fn write_batch_with_snapshot(
        &mut self,
        batch: &RecordBatch,
        snapshot_values: Option<ArrayRef>,
        estimated_batch_size_bytes: Option<usize>,
    ) -> Result<()> {
        self.write_batch_with_internal_columns(
            batch,
            snapshot_values,
            None,
            estimated_batch_size_bytes,
        )
    }

    fn write_batch_with_internal_columns(
        &mut self,
        batch: &RecordBatch,
        snapshot_values: Option<ArrayRef>,
        row_id_values: Option<ArrayRef>,
        estimated_batch_size_bytes: Option<usize>,
    ) -> Result<()> {
        self.row_count = self
            .row_count
            .checked_add(batch.num_rows() as u64)
            .ok_or_else(|| DataFusionError::Execution("append row count overflow".into()))?;
        self.estimated_size_floor_bytes = self
            .estimated_size_floor_bytes
            .checked_add(
                estimated_batch_size_bytes.unwrap_or_else(|| estimated_record_batch_size(batch)),
            )
            .ok_or_else(|| {
                DataFusionError::Execution("append file size estimate overflow".into())
            })?;
        self.column_stats.record_batch(batch)?;
        if let Some(partition_values) = &mut self.partition_values {
            partition_values.record_batch(batch)?;
        }

        let write_batch = match (
            self.write_snapshot_column,
            snapshot_values,
            self.write_row_id_column,
            row_id_values,
        ) {
            (true, Some(snapshot_values), write_row_id, row_id_values) => {
                if snapshot_values.len() != batch.num_rows() {
                    return Err(DataFusionError::Execution(
                        "DuckLake internal snapshot column length does not match batch".into(),
                    ));
                }
                let mut columns = batch.columns().to_vec();
                columns.push(snapshot_values);
                if write_row_id {
                    let row_id_values = row_id_values.ok_or_else(|| {
                        DataFusionError::Internal(
                            "DuckLake compaction requested rowid columns but no values were supplied"
                                .into(),
                        )
                    })?;
                    if row_id_values.len() != batch.num_rows() {
                        return Err(DataFusionError::Execution(
                            "DuckLake internal rowid column length does not match batch".into(),
                        ));
                    }
                    columns.push(row_id_values);
                }
                RecordBatch::try_new(Arc::clone(&self.writer_schema), columns)?
            }
            (true, None, _, _) => {
                return Err(DataFusionError::Internal(
                    "DuckLake compaction requested snapshot columns but no values were supplied"
                        .into(),
                ));
            }
            (false, Some(_), _, _) => {
                return Err(DataFusionError::Internal(
                    "DuckLake snapshot values supplied for a non-partial append".into(),
                ));
            }
            (false, None, true, Some(row_id_values)) => {
                if row_id_values.len() != batch.num_rows() {
                    return Err(DataFusionError::Execution(
                        "DuckLake internal rowid column length does not match batch".into(),
                    ));
                }
                let mut columns = batch.columns().to_vec();
                columns.push(row_id_values);
                RecordBatch::try_new(Arc::clone(&self.writer_schema), columns)?
            }
            (false, None, true, None) => {
                return Err(DataFusionError::Internal(
                    "DuckLake compaction requested rowid columns but no values were supplied"
                        .into(),
                ));
            }
            (false, None, false, Some(_)) => {
                return Err(DataFusionError::Internal(
                    "DuckLake rowid values supplied for a non-rowid append".into(),
                ));
            }
            (false, None, false, None) => batch.clone(),
        };
        if self.sort.is_some() {
            self.buffered_batches.push(write_batch);
            Ok(())
        } else {
            self.write_parquet(&write_batch)
        }
    }

    /// Writes a batch to the Parquet file, shredding its variant columns.
    /// Until the shredded layout is picked, batches are held in a sample.
    fn write_parquet(&mut self, batch: &RecordBatch) -> Result<()> {
        if self.variant_columns.is_empty() {
            return self
                .writer()?
                .write(batch)
                .map_err(|err| DataFusionError::External(Box::new(err)));
        }
        if self.writer.is_none() {
            self.variant_sample.push(batch.clone());
            self.variant_sample_rows += batch.num_rows();
            if self.variant_sample_rows < VARIANT_SHREDDING_SAMPLE_ROWS {
                return Ok(());
            }
            return self.write_variant_sample();
        }
        let batch = self.shred_variant_columns(batch)?;
        self.writer()?
            .write(&batch)
            .map_err(|err| DataFusionError::External(Box::new(err)))
    }

    /// Picks the shredded layout of the variant columns from the sampled
    /// batches, and writes them.
    fn write_variant_sample(&mut self) -> Result<()> {
        let batches = std::mem::take(&mut self.variant_sample);
        self.variant_sample_rows = 0;
        let Some(first) = batches.first() else {
            return Ok(());
        };
        let sample = concat_batches(&first.schema(), &batches).map_err(DataFusionError::from)?;
        let sample = self.shred_variant_columns(&sample)?;
        self.writer()?
            .write(&sample)
            .map_err(|err| DataFusionError::External(Box::new(err)))
    }

    /// Replaces the variant columns of a batch with their shredded form. The
    /// first batch, the variant sample, decides how each column is shredded
    /// and creates the writer.
    fn shred_variant_columns(&mut self, batch: &RecordBatch) -> Result<RecordBatch> {
        let mut columns = batch.columns().to_vec();
        for column in &mut self.variant_columns {
            let array = &columns[column.index];
            let shredding_type = match &column.shredding_type {
                Some(shredding_type) => shredding_type.clone(),
                None => {
                    let shredding_type = crate::variant::infer_shredding_type(array)?;
                    column.shredding_type = Some(shredding_type.clone());
                    shredding_type
                }
            };
            let shredded = crate::variant::shred_variant_array(array, shredding_type.as_ref())?;
            column.record(&shredded)?;
            columns[column.index] = shredded;
        }
        let fields = batch
            .schema()
            .fields()
            .iter()
            .zip(&columns)
            .map(|(field, column)| {
                if field.data_type() == column.data_type() {
                    Arc::clone(field)
                } else {
                    Arc::new(
                        field
                            .as_ref()
                            .clone()
                            .with_data_type(column.data_type().clone()),
                    )
                }
            })
            .collect::<Vec<_>>();
        let schema = match (&self.writer, &self.parquet_schema) {
            (Some(_), Some(schema)) => Arc::clone(schema),
            _ => {
                let schema = Arc::new(Schema::new_with_metadata(
                    fields,
                    batch.schema().metadata().clone(),
                ));
                let output = self.output.take().ok_or_else(|| {
                    DataFusionError::Internal("DuckLake Parquet output already taken".into())
                })?;
                self.writer = Some(new_parquet_writer(output, &schema)?);
                self.parquet_schema = Some(Arc::clone(&schema));
                schema
            }
        };
        RecordBatch::try_new(schema, columns).map_err(|err| {
            DataFusionError::Execution(format!(
                "DuckLake could not write shredded variant values: {err}"
            ))
        })
    }

    fn writer(&mut self) -> Result<&mut ArrowWriter<BufWriter<fs::File>>> {
        if self.writer.is_none() {
            // No rows were written: the file holds the unshredded layout.
            let output = self.output.take().ok_or_else(|| {
                DataFusionError::Internal("DuckLake Parquet output already taken".into())
            })?;
            self.writer = Some(new_parquet_writer(output, &self.writer_schema)?);
            self.parquet_schema = Some(Arc::clone(&self.writer_schema));
        }
        self.writer
            .as_mut()
            .ok_or_else(|| DataFusionError::Internal("DuckLake Parquet writer missing".into()))
    }

    fn should_rotate(&self, target_file_size_bytes: usize) -> bool {
        self.row_count > 0
            && self
                .estimated_size_bytes()
                .is_some_and(|size| size >= target_file_size_bytes)
    }

    fn estimated_size_bytes(&self) -> Option<usize> {
        let parquet_estimate = self.writer.as_ref().map_or(Some(0), |writer| {
            writer
                .bytes_written()
                .checked_add(writer.in_progress_size())
        })?;
        Some(parquet_estimate.max(self.estimated_size_floor_bytes))
    }

    fn finish(
        mut self,
        table_id: TableId,
        _expected_snapshot: ducklake_catalog::SnapshotId,
    ) -> Result<StagedAppendFile> {
        if let Some(sort) = &self.sort
            && !self.buffered_batches.is_empty()
        {
            let batch = if self.buffered_batches.len() == 1 {
                self.buffered_batches[0].clone()
            } else {
                concat_batches(&self.writer_schema, self.buffered_batches.iter())
                    .map_err(DataFusionError::from)?
            };
            let sorted = sort.sort_batch(&batch)?;
            self.write_parquet(&sorted)?;
            self.buffered_batches.clear();
        }
        self.write_variant_sample()?;
        // Flushing closes the last row group, so the count is final.
        let records_v1_1_metadata = self.records_v1_1_metadata;
        let writer = self.writer()?;
        writer
            .flush()
            .map_err(|err| DataFusionError::External(Box::new(err)))?;
        let flushed_row_groups = writer.flushed_row_groups();
        let row_group_count = records_v1_1_metadata
            .then(|| i64::try_from(flushed_row_groups.len()))
            .transpose()
            .map_err(|_| DataFusionError::Execution("append row group count overflow".into()))?;
        let column_sizes = parquet_column_sizes(flushed_row_groups);
        let writer = self
            .writer
            .take()
            .ok_or_else(|| DataFusionError::Internal("DuckLake Parquet writer missing".into()))?;
        let mut output = writer
            .into_inner()
            .map_err(|err| DataFusionError::External(Box::new(err)))?;
        output.flush().map_err(DataFusionError::IoError)?;
        let record_count = i64::try_from(self.row_count)
            .map_err(|_| DataFusionError::Execution("append row count overflow".into()))?;
        let staged_path: &Path = self.temp_path.as_ref();
        let file_size_bytes = i64::try_from(
            fs::metadata(staged_path)
                .map_err(DataFusionError::IoError)?
                .len(),
        )
        .map_err(|_| DataFusionError::Execution("append file size overflow".into()))?;
        let partition_id = self
            .partition_values
            .as_ref()
            .map(|partition_values| partition_values.partition_id());
        let partition_values = self
            .partition_values
            .map(|partition_values| {
                partition_values.into_file_partition_values(table_id, self.data_file_id)
            })
            .transpose()?
            .unwrap_or_default();
        let mut column_stats = self
            .column_stats
            .into_file_stats(self.records_v1_1_metadata);
        let mut variant_stats = Vec::new();
        for column in self.variant_columns {
            let column_id = column.column_id;
            let stats = column.into_file_variant_stats(&column_sizes);
            // DuckDB keeps a variant column's stats in its shredded paths.
            if let Some(entry) = column_stats
                .iter_mut()
                .find(|entry| entry.column_id == column_id)
            {
                entry.value_count = None;
                entry.null_count = None;
                entry.min_value = None;
                entry.max_value = None;
                entry.contains_nan = None;
                entry.min_is_exact = None;
                entry.max_is_exact = None;
                entry.extra_stats = ducklake_catalog::variant_file_extra_stats(&stats);
            }
            variant_stats.extend(stats);
        }

        Ok(StagedAppendFile {
            table_id,
            data_file_id: self.data_file_id,
            begin_snapshot: self.begin_snapshot,
            relative_path: self.relative_path,
            resolved_write_path: self.resolved_write_path,
            temp_path: self.temp_path,
            record_count,
            file_size_bytes,
            footer_size: None,
            row_id_start: self.row_id_start,
            explicit_row_ids: self.write_row_id_column,
            column_stats,
            variant_stats,
            row_group_count,
            partition_id,
            partition_values,
            encryption_key: None,
            mapping_id: None,
            partial_max: self.partial_max,
        })
    }
}

fn new_parquet_writer(
    file: fs::File,
    schema: &SchemaRef,
) -> Result<ArrowWriter<BufWriter<fs::File>>> {
    ArrowWriter::try_new(BufWriter::new(file), Arc::clone(schema), None)
        .map_err(|err| DataFusionError::External(Box::new(err)))
}

/// The compressed size of each Parquet column, summed over row groups.
fn parquet_column_sizes(
    row_groups: &[parquet::file::metadata::RowGroupMetaData],
) -> Vec<(Vec<String>, i64)> {
    let mut sizes: Vec<(Vec<String>, i64)> = Vec::new();
    for row_group in row_groups {
        for column in row_group.columns() {
            let path = column.column_path().parts();
            match sizes.iter_mut().find(|(seen, _)| seen.as_slice() == path) {
                Some((_, size)) => *size = size.saturating_add(column.compressed_size()),
                None => sizes.push((path.to_vec(), column.compressed_size())),
            }
        }
    }
    sizes
}

/// A top-level variant column of a Parquet file being written, with the
/// stats of its shredded paths.
#[derive(Debug)]
struct VariantWriteColumn {
    table_id: TableId,
    data_file_id: DataFileId,
    column_id: ColumnId,
    /// The column's position in the written batches.
    index: usize,
    name: String,
    /// Picked from the first batch: the type the column is shredded to, or
    /// `None` when it is written unshredded.
    shredding_type: Option<Option<DataType>>,
    paths: Vec<VariantPathWriteStats>,
}

#[derive(Debug)]
struct VariantPathWriteStats {
    path: String,
    parquet_path: Vec<Option<String>>,
    stats: AppendColumnStats,
    complete: bool,
}

impl VariantWriteColumn {
    fn for_schema(table_id: TableId, data_file_id: DataFileId, schema: &TableSchema) -> Vec<Self> {
        schema
            .columns
            .iter()
            .enumerate()
            .filter(|(_, field)| matches!(field.ducklake_type, DuckLakeType::Variant))
            .map(|(index, field)| Self {
                table_id,
                data_file_id,
                column_id: field.field_id,
                index,
                name: field.name.clone(),
                shredding_type: None,
                paths: Vec::new(),
            })
            .collect()
    }

    fn record(&mut self, shredded: &ArrayRef) -> Result<()> {
        for path in crate::variant::shredded_paths(&self.name, shredded)? {
            let Some(ducklake_type) = shredded_variant_ducklake_type(path.values.data_type())
            else {
                continue;
            };
            let index = match self.paths.iter().position(|seen| seen.path == path.path) {
                Some(index) => index,
                None => {
                    self.paths.push(VariantPathWriteStats {
                        path: path.path.clone(),
                        parquet_path: path.parquet_path.clone(),
                        stats: AppendColumnStats::new(
                            self.table_id,
                            self.data_file_id,
                            self.column_id,
                            ducklake_type,
                        ),
                        complete: true,
                    });
                    self.paths.len() - 1
                }
            };
            let entry = &mut self.paths[index];
            entry.complete &= path.complete;
            if !entry.complete {
                continue;
            }
            let values = shredded_variant_stats_array(&path.values)?;
            entry.stats.record_counts(values.len(), &path.present)?;
            entry
                .stats
                .record_min_max(values.as_ref(), Some(&path.present))?;
        }
        Ok(())
    }

    /// The stats of the paths whose every value is shredded.
    fn into_file_variant_stats(self, column_sizes: &[(Vec<String>, i64)]) -> Vec<FileVariantStats> {
        self.paths
            .into_iter()
            .filter(|path| path.complete)
            .map(|path| {
                let column_size_bytes = column_sizes
                    .iter()
                    .filter(|(parts, _)| {
                        parts.len() == path.parquet_path.len()
                            && parts
                                .iter()
                                .zip(&path.parquet_path)
                                .all(|(part, expected)| {
                                    expected.as_ref().is_none_or(|expected| expected == part)
                                })
                    })
                    .map(|(_, size)| *size)
                    .sum::<i64>();
                let shredded_type = path.stats.ducklake_type.to_string();
                let stats = path.stats.into_file_stats(false);
                FileVariantStats {
                    data_file_id: self.data_file_id,
                    table_id: self.table_id,
                    column_id: self.column_id,
                    variant_path: path.path,
                    shredded_type,
                    column_size_bytes: Some(column_size_bytes),
                    value_count: stats.value_count,
                    null_count: stats.null_count,
                    min_value: stats.min_value,
                    max_value: stats.max_value,
                    contains_nan: stats.contains_nan,
                    extra_stats: None,
                }
            })
            .collect()
    }
}

/// The DuckLake type of a shredded variant path, named as DuckDB names it.
fn shredded_variant_ducklake_type(data_type: &DataType) -> Option<DuckLakeType> {
    let decimal = |precision: u8, scale: i8| {
        Some(DuckLakeType::Decimal {
            width: precision,
            scale: u8::try_from(scale).ok()?,
        })
    };
    Some(match data_type {
        DataType::Boolean => DuckLakeType::Boolean,
        DataType::Int8 => DuckLakeType::Int8,
        DataType::Int16 => DuckLakeType::Int16,
        DataType::Int32 => DuckLakeType::Int32,
        DataType::Int64 => DuckLakeType::Int64,
        DataType::Float32 => DuckLakeType::Float32,
        DataType::Float64 => DuckLakeType::Float64,
        DataType::Decimal32(precision, scale)
        | DataType::Decimal64(precision, scale)
        | DataType::Decimal128(precision, scale) => decimal(*precision, *scale)?,
        DataType::Date32 => DuckLakeType::Date,
        DataType::Time64(TimeUnit::Microsecond) => DuckLakeType::Time,
        DataType::Timestamp(TimeUnit::Microsecond, None) => DuckLakeType::Timestamp,
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => DuckLakeType::TimestampTz,
        DataType::Timestamp(TimeUnit::Nanosecond, None) => DuckLakeType::TimestampNs,
        DataType::Timestamp(TimeUnit::Nanosecond, Some(_)) => DuckLakeType::TimestampTzNs,
        DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 => DuckLakeType::Varchar,
        DataType::Binary | DataType::BinaryView | DataType::LargeBinary => DuckLakeType::Blob,
        DataType::FixedSizeBinary(16) => DuckLakeType::Uuid,
        _ => return None,
    })
}

/// Casts shredded values to the array types the stats collector reads.
fn shredded_variant_stats_array(values: &ArrayRef) -> Result<ArrayRef> {
    let target = match values.data_type() {
        DataType::Utf8View => DataType::Utf8,
        DataType::BinaryView | DataType::LargeBinary => DataType::Binary,
        DataType::Decimal32(precision, scale) | DataType::Decimal64(precision, scale) => {
            DataType::Decimal128(*precision, *scale)
        }
        _ => return Ok(Arc::clone(values)),
    };
    Ok(datafusion::arrow::compute::cast(values, &target)?)
}

fn schema_with_internal_columns(
    schema: &SchemaRef,
    include_snapshot: bool,
    include_row_id: bool,
) -> SchemaRef {
    if !include_snapshot && !include_row_id {
        return Arc::clone(schema);
    }
    let mut fields = schema.fields().iter().cloned().collect::<Vec<_>>();
    if include_snapshot {
        fields.push(internal_snapshot_field());
    }
    if include_row_id {
        fields.push(internal_row_id_field());
    }
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

fn nullable_schema(schema: &SchemaRef) -> SchemaRef {
    let fields = schema
        .fields()
        .iter()
        .map(|field| {
            if field.is_nullable() {
                Arc::clone(field)
            } else {
                Arc::new(
                    Field::new(field.name().clone(), field.data_type().clone(), true)
                        .with_metadata(field.metadata().clone()),
                )
            }
        })
        .collect::<Vec<_>>();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

fn internal_snapshot_field() -> FieldRef {
    let mut metadata = HashMap::new();
    metadata.insert(
        PARQUET_FIELD_ID_META_KEY.to_string(),
        DUCKLAKE_INTERNAL_SNAPSHOT_FIELD_ID.to_string(),
    );
    Arc::new(
        Field::new(DUCKLAKE_INTERNAL_SNAPSHOT_COLUMN, DataType::Int64, false)
            .with_metadata(metadata),
    )
}

fn internal_row_id_field() -> FieldRef {
    let mut metadata = HashMap::new();
    metadata.insert(
        PARQUET_FIELD_ID_META_KEY.to_string(),
        DUCKLAKE_INTERNAL_ROW_ID_FIELD_ID.to_string(),
    );
    Arc::new(
        Field::new(DUCKLAKE_INTERNAL_ROW_ID_COLUMN, DataType::Int64, true).with_metadata(metadata),
    )
}

async fn write_append_parquet(
    context: &Arc<TaskContext>,
    resolved_path: &ducklake_storage::ResolvedObjectStorePath,
    staged_path: &Path,
) -> Result<()> {
    let runtime_env = context.runtime_env();
    write_staged_parquet_from_runtime_env(Some(&runtime_env), resolved_path, staged_path).await
}

async fn write_staged_parquet_from_session(
    state: &dyn Session,
    resolved_path: &ducklake_storage::ResolvedObjectStorePath,
    staged_path: &Path,
) -> Result<()> {
    let runtime_env = state.runtime_env();
    write_staged_parquet_from_runtime_env(Some(runtime_env), resolved_path, staged_path).await
}

pub(crate) async fn write_staged_parquet_from_runtime_env(
    runtime_env: Option<&Arc<RuntimeEnv>>,
    resolved_path: &ducklake_storage::ResolvedObjectStorePath,
    staged_path: &Path,
) -> Result<()> {
    if resolved_path.is_local {
        return copy_staged_parquet_to_local_path(
            staged_path,
            &PathBuf::from(&resolved_path.object_path),
        );
    }

    let Some(runtime_env) = runtime_env else {
        return Err(DataFusionError::NotImplemented(
            "DuckLake writes to non-local object stores require a registered runtime object store"
                .into(),
        ));
    };
    let object_store_url = ObjectStoreUrl::parse(&resolved_path.object_store_url)?;
    let store = runtime_env.object_store(&object_store_url)?;
    multipart_upload_staged_parquet(
        store.as_ref(),
        &ObjectStorePath::from(resolved_path.object_path.clone()),
        staged_path,
    )
    .await
}

fn copy_staged_parquet_to_local_path(staged_path: &Path, local_path: &Path) -> Result<()> {
    if let Some(parent) = local_path.parent() {
        fs::create_dir_all(parent).map_err(DataFusionError::IoError)?;
    }
    let mut source = BufReader::new(fs::File::open(staged_path).map_err(DataFusionError::IoError)?);
    let mut target = BufWriter::new(
        fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(local_path)
            .map_err(DataFusionError::IoError)?,
    );
    if let Err(err) = std::io::copy(&mut source, &mut target) {
        let _ = fs::remove_file(local_path);
        return Err(DataFusionError::IoError(err));
    }
    if let Err(err) = target.flush() {
        let _ = fs::remove_file(local_path);
        return Err(DataFusionError::IoError(err));
    }
    Ok(())
}

async fn multipart_upload_staged_parquet(
    store: &dyn ObjectStore,
    object_path: &ObjectStorePath,
    staged_path: &Path,
) -> Result<()> {
    let mut upload = store
        .put_multipart(object_path)
        .await
        .map_err(|err| DataFusionError::External(Box::new(err)))?;
    let mut source = BufReader::new(fs::File::open(staged_path).map_err(DataFusionError::IoError)?);
    let mut chunk = vec![0_u8; STAGED_PARQUET_UPLOAD_CHUNK_BYTES];
    loop {
        let bytes_read = source.read(&mut chunk).map_err(DataFusionError::IoError)?;
        if bytes_read == 0 {
            break;
        }
        if let Err(err) = upload
            .put_part(PutPayload::from(Bytes::copy_from_slice(
                &chunk[..bytes_read],
            )))
            .await
        {
            let _ = upload.abort().await;
            return Err(DataFusionError::External(Box::new(err)));
        }
    }
    upload
        .complete()
        .await
        .map(|_| ())
        .map_err(|err| DataFusionError::External(Box::new(err)))
}

fn append_target_file_size_bytes(
    metadata: &ducklake_catalog::CatalogMetadata,
    plan: &TableScanPlan,
) -> Result<usize> {
    let Some(value) = scoped_metadata_value(
        metadata,
        "target_file_size",
        plan.schema_entry.schema_id.0,
        plan.table.table_id.0,
    ) else {
        return Ok(DEFAULT_APPEND_TARGET_FILE_SIZE_BYTES);
    };
    parse_size_bytes(value, "target_file_size")
}

fn scoped_target_file_size_bytes(
    metadata: &ducklake_catalog::CatalogMetadata,
    plan: &TableScanPlan,
) -> Result<Option<usize>> {
    scoped_metadata_value(
        metadata,
        "target_file_size",
        plan.schema_entry.schema_id.0,
        plan.table.table_id.0,
    )
    .map(|value| parse_size_bytes(value, "target_file_size"))
    .transpose()
}

fn ducklake_session_target_file_size_bytes(options: &ConfigOptions) -> Result<Option<usize>> {
    options
        .extensions
        .get::<DuckLakeConfig>()
        .map(DuckLakeConfig::target_file_size_bytes)
        .transpose()
        .map(Option::flatten)
}

/// The inlining limit for appends, updates and deletes on a table: its
/// table, schema or global `data_inlining_row_limit` option, else the
/// session default, as in DuckDB.
fn scoped_data_inlining_row_limit(
    metadata: &ducklake_catalog::CatalogMetadata,
    plan: &TableScanPlan,
    options: &ConfigOptions,
) -> Result<usize> {
    scoped_metadata_value(
        metadata,
        "data_inlining_row_limit",
        plan.schema_entry.schema_id.0,
        plan.table.table_id.0,
    )
    .map(parse_data_inlining_row_limit)
    .transpose()
    .map(|value| value.unwrap_or_else(|| session_default_data_inlining_row_limit(options)))
}

/// The session's `ducklake.default_data_inlining_row_limit`, DuckDB's
/// `ducklake_default_data_inlining_row_limit`, which defaults to 10.
fn session_default_data_inlining_row_limit(options: &ConfigOptions) -> usize {
    options
        .extensions
        .get::<DuckLakeConfig>()
        .map(DuckLakeConfig::default_data_inlining_row_limit)
        .unwrap_or(crate::config::DUCKLAKE_DEFAULT_DATA_INLINING_ROW_LIMIT)
}

fn ctas_data_inlining_row_limit(
    metadata: &ducklake_catalog::CatalogMetadata,
    schema_id: i64,
    session_default: usize,
) -> Result<usize> {
    scoped_schema_metadata_value(metadata, "data_inlining_row_limit", schema_id)
        .map(parse_data_inlining_row_limit)
        .transpose()
        .map(|value| value.unwrap_or(session_default))
}

/// Whether rows of the table can be inlined. A top-level variant column can
/// be inlined when `variant_inlining` is set; see [`variant_inlining`].
fn append_inlining_supported_by_provider(schema: &TableSchema, variant_inlining: bool) -> bool {
    schema
        .columns
        .iter()
        .all(|field| append_inlining_supported_field_by_provider(field, variant_inlining))
}

/// Whether a catalog can inline variant values: natively in a DuckDB
/// database, and as Parquet Variant bytes in a DuckLake 1.1 catalog of any
/// other database.
fn variant_inlining(inlines_variant_natively: bool, metadata: &CatalogMetadata) -> bool {
    inlines_variant_natively || records_v1_1_metadata(metadata)
}

/// A variant, also one inside a struct, list or map, is inlined when the
/// catalog can store it, as in DuckDB.
fn append_inlining_supported_field_by_provider(
    field: &SchemaField,
    variant_inlining: bool,
) -> bool {
    let children_supported = |count: Option<usize>| {
        count.is_none_or(|count| field.children.len() == count)
            && field
                .children
                .iter()
                .all(|child| append_inlining_supported_field_by_provider(child, variant_inlining))
    };
    match &field.ducklake_type {
        DuckLakeType::Struct => children_supported(None),
        DuckLakeType::List => children_supported(Some(1)),
        DuckLakeType::Map => children_supported(Some(2)),
        DuckLakeType::Variant => variant_inlining,
        // Rows of these types are always written to data files.
        DuckLakeType::Geometry
        | DuckLakeType::TimestampTzNs
        | DuckLakeType::Null
        | DuckLakeType::Unknown => false,
        DuckLakeType::Boolean
        | DuckLakeType::Int8
        | DuckLakeType::Int16
        | DuckLakeType::Int32
        | DuckLakeType::Int64
        | DuckLakeType::UInt8
        | DuckLakeType::UInt16
        | DuckLakeType::UInt32
        | DuckLakeType::UInt64
        | DuckLakeType::Int128
        | DuckLakeType::UInt128
        | DuckLakeType::Float32
        | DuckLakeType::Float64
        | DuckLakeType::Decimal { .. }
        | DuckLakeType::Date
        | DuckLakeType::Time
        | DuckLakeType::TimeNs
        | DuckLakeType::Timestamp
        | DuckLakeType::TimestampS
        | DuckLakeType::TimestampMs
        | DuckLakeType::TimestampUs
        | DuckLakeType::TimestampNs
        | DuckLakeType::TimestampTz
        | DuckLakeType::TimeTz
        | DuckLakeType::Interval
        | DuckLakeType::Blob
        | DuckLakeType::Varchar
        | DuckLakeType::Json
        | DuckLakeType::Uuid => true,
    }
}

fn scoped_sort_on_insert(
    metadata: &ducklake_catalog::CatalogMetadata,
    plan: &TableScanPlan,
) -> Result<bool> {
    scoped_metadata_value(
        metadata,
        "sort_on_insert",
        plan.schema_entry.schema_id.0,
        plan.table.table_id.0,
    )
    .map(parse_ducklake_bool_option)
    .transpose()
    .map(|value| value.unwrap_or(true))
}

fn parse_ducklake_bool_option(value: &str) -> Result<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Ok(true),
        "false" | "0" | "no" | "off" => Ok(false),
        _ => Err(DataFusionError::Plan(format!(
            "DuckLake boolean option must be true or false, got {value:?}"
        ))),
    }
}

async fn active_write_sort<B>(
    sort_planner: DuckLakeWriteSortPlanner<'_>,
    backend: &B,
    plan: &TableScanPlan,
    logical_schema: &SchemaRef,
) -> Result<Option<DuckLakeWriteSort>>
where
    B: CatalogBackend + ?Sized,
{
    let sort_info = match backend
        .sort_info_at(plan.table.table_id, plan.snapshot)
        .await
    {
        Ok(sort_info) => sort_info,
        Err(err) if missing_optional_sort_table_error(&err) => return Ok(None),
        Err(err) => return Err(to_df_err(err)),
    };
    match sort_info.as_slice() {
        [] => Ok(None),
        [sort_info] => {
            let expressions = backend
                .sort_expressions(sort_info.sort_id)
                .await
                .map_err(to_df_err)?;
            DuckLakeWriteSort::try_new(sort_planner, logical_schema, &expressions).map(Some)
        }
        _ => Err(DataFusionError::Plan(format!(
            "DuckLake table {} has {} active sort definitions at snapshot {}",
            plan.table.table_id.0,
            sort_info.len(),
            plan.snapshot.0
        ))),
    }
}

async fn append_write_sort<B>(
    context: &TaskContext,
    expr_planners: &[Arc<dyn ExprPlanner>],
    backend: &B,
    metadata: &ducklake_catalog::CatalogMetadata,
    plan: &TableScanPlan,
    logical_schema: &SchemaRef,
) -> Result<Option<DuckLakeWriteSort>>
where
    B: CatalogBackend + ?Sized,
{
    if scoped_sort_on_insert(metadata, plan)? {
        active_write_sort(
            DuckLakeWriteSortPlanner::Task {
                context,
                expr_planners,
            },
            backend,
            plan,
            logical_schema,
        )
        .await
    } else {
        Ok(None)
    }
}

impl DuckLakeWriteSort {
    fn try_new(
        sort_planner: DuckLakeWriteSortPlanner<'_>,
        logical_schema: &SchemaRef,
        expressions: &[SortExpression],
    ) -> Result<Self> {
        if expressions.is_empty() {
            return Ok(Self {
                schema: Arc::clone(logical_schema),
                keys: Vec::new(),
            });
        }
        let df_schema = DFSchema::try_from(Arc::clone(logical_schema))?;
        let mut ordered = expressions.to_vec();
        ordered.sort_by_key(|expr| expr.sort_key_index);
        let mut keys = Vec::with_capacity(ordered.len());
        for expression in ordered {
            let physical_expr = plan_sort_expression(&sort_planner, &df_schema, &expression)?;
            keys.push(DuckLakeWriteSortKey {
                expression: physical_expr,
                options: SortOptions {
                    descending: expression
                        .sort_direction
                        .as_deref()
                        .is_some_and(|direction| direction.eq_ignore_ascii_case("DESC")),
                    nulls_first: expression
                        .null_order
                        .as_deref()
                        .is_some_and(|null_order| null_order.eq_ignore_ascii_case("NULLS_FIRST")),
                },
            });
        }
        Ok(Self {
            schema: Arc::clone(logical_schema),
            keys,
        })
    }

    fn lex_ordering(&self) -> Option<LexOrdering> {
        LexOrdering::new(
            self.keys
                .iter()
                .map(|key| PhysicalSortExpr::new(Arc::clone(&key.expression), key.options)),
        )
    }

    fn sort_batch(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        if self.keys.is_empty() || batch.num_rows() <= 1 {
            return Ok(batch.clone());
        }
        let eval_batch = self.sort_eval_batch(batch)?;
        let sort_columns = self
            .keys
            .iter()
            .map(|key| {
                let result = key.expression.evaluate(&eval_batch)?;
                let values = result.into_array(eval_batch.num_rows())?;
                Ok(SortColumn {
                    values,
                    options: Some(key.options),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let indices = lexsort_to_indices(&sort_columns, None).map_err(DataFusionError::from)?;
        take_record_batch(batch, &indices).map_err(DataFusionError::from)
    }

    fn sort_eval_batch(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        let columns = self
            .schema
            .fields()
            .iter()
            .map(|sort_field| {
                find_batch_column_for_sort_field(batch, sort_field)
                    .unwrap_or_else(|| new_null_array(sort_field.data_type(), batch.num_rows()))
            })
            .collect::<Vec<_>>();
        RecordBatch::try_new(Arc::clone(&self.schema), columns).map_err(DataFusionError::from)
    }
}

fn find_batch_column_for_sort_field(
    batch: &RecordBatch,
    sort_field: &FieldRef,
) -> Option<ArrayRef> {
    if let Some(sort_field_id) = arrow_field_id(sort_field) {
        for (batch_field, column) in batch.schema().fields().iter().zip(batch.columns()) {
            if arrow_field_id(batch_field) == Some(sort_field_id) {
                return Some(Arc::clone(column));
            }
        }
    }
    batch
        .schema()
        .fields()
        .iter()
        .position(|field| field.name().eq_ignore_ascii_case(sort_field.name()))
        .map(|idx| Arc::clone(batch.column(idx)))
}

fn arrow_field_id(field: &FieldRef) -> Option<i64> {
    field
        .metadata()
        .get(PARQUET_FIELD_ID_META_KEY)
        .and_then(|value| value.parse().ok())
}

#[derive(Clone, Copy)]
enum DuckLakeWriteSortPlanner<'a> {
    Session {
        state: &'a dyn Session,
        expr_planners: &'a [Arc<dyn ExprPlanner>],
    },
    Task {
        context: &'a TaskContext,
        expr_planners: &'a [Arc<dyn ExprPlanner>],
    },
}

impl DuckLakeWriteSortPlanner<'_> {
    fn create_physical_expr(
        &self,
        expr: Expr,
        df_schema: &DFSchema,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        match self {
            Self::Session { state, .. } => state.create_physical_expr(expr, df_schema),
            Self::Task { context, .. } => {
                let config_options = Arc::clone(context.session_config().options());
                let simplify_context = SimplifyContext::builder()
                    .with_schema(Arc::new(df_schema.clone()))
                    .with_config_options(config_options)
                    .build();
                let simplifier = ExprSimplifier::new(simplify_context);
                let expr = simplifier.coerce(expr, df_schema)?;
                let execution_props = ExecutionProps::new();
                create_runtime_physical_expr(
                    &expr,
                    df_schema,
                    &execution_props,
                    &PhysicalPlanningContext::default(),
                )
            }
        }
    }
}

impl ContextProvider for DuckLakeWriteSortPlanner<'_> {
    fn get_table_source(&self, name: TableReference) -> Result<Arc<dyn TableSource>> {
        Err(DataFusionError::Plan(format!(
            "DuckLake sort expressions cannot reference table {name}"
        )))
    }

    fn get_function_meta(&self, name: &str) -> Option<Arc<ScalarUDF>> {
        match self {
            Self::Session { state, .. } => state.scalar_functions().get(name).cloned(),
            Self::Task { context, .. } => context.scalar_functions().get(name).cloned(),
        }
    }

    fn get_higher_order_meta(&self, name: &str) -> Option<Arc<HigherOrderUDF>> {
        match self {
            Self::Session { state, .. } => state.higher_order_functions().get(name).cloned(),
            Self::Task { context, .. } => context.higher_order_functions().get(name).cloned(),
        }
    }

    fn get_aggregate_meta(&self, name: &str) -> Option<Arc<AggregateUDF>> {
        match self {
            Self::Session { state, .. } => state.aggregate_functions().get(name).cloned(),
            Self::Task { context, .. } => context.aggregate_functions().get(name).cloned(),
        }
    }

    fn get_window_meta(&self, name: &str) -> Option<Arc<WindowUDF>> {
        match self {
            Self::Session { state, .. } => state.window_functions().get(name).cloned(),
            Self::Task { context, .. } => context.window_functions().get(name).cloned(),
        }
    }

    fn get_variable_type(&self, _variable_names: &[String]) -> Option<DataType> {
        None
    }

    fn options(&self) -> &ConfigOptions {
        match self {
            Self::Session { state, .. } => state.config_options(),
            Self::Task { context, .. } => context.session_config().options(),
        }
    }

    fn udf_names(&self) -> Vec<String> {
        match self {
            Self::Session { state, .. } => state.scalar_functions().keys().cloned().collect(),
            Self::Task { context, .. } => context.scalar_functions().keys().cloned().collect(),
        }
    }

    fn higher_order_function_names(&self) -> Vec<String> {
        match self {
            Self::Session { state, .. } => state.higher_order_functions().keys().cloned().collect(),
            Self::Task { context, .. } => {
                context.higher_order_functions().keys().cloned().collect()
            }
        }
    }

    fn udaf_names(&self) -> Vec<String> {
        match self {
            Self::Session { state, .. } => state.aggregate_functions().keys().cloned().collect(),
            Self::Task { context, .. } => context.aggregate_functions().keys().cloned().collect(),
        }
    }

    fn udwf_names(&self) -> Vec<String> {
        match self {
            Self::Session { state, .. } => state.window_functions().keys().cloned().collect(),
            Self::Task { context, .. } => context.window_functions().keys().cloned().collect(),
        }
    }

    fn get_expr_planners(&self) -> &[Arc<dyn ExprPlanner>] {
        match self {
            Self::Session { expr_planners, .. } => expr_planners,
            Self::Task { expr_planners, .. } => expr_planners,
        }
    }
}

fn session_expr_planners(state: &dyn Session) -> Vec<Arc<dyn ExprPlanner>> {
    state
        .as_any()
        .downcast_ref::<SessionState>()
        .map(|state| state.expr_planners().to_vec())
        .unwrap_or_default()
}

fn plan_sort_expression(
    sort_planner: &DuckLakeWriteSortPlanner<'_>,
    df_schema: &DFSchema,
    expression: &SortExpression,
) -> Result<Arc<dyn PhysicalExpr>> {
    if !expression
        .dialect
        .as_deref()
        .unwrap_or("duckdb")
        .eq_ignore_ascii_case("duckdb")
    {
        return Err(DataFusionError::NotImplemented(format!(
            "DuckLake sorted writes for dialect {:?} are not supported",
            expression.dialect
        )));
    }

    let mut parsed = parse_sort_expression_sql(&expression.expression)?;
    normalize_sort_expression_refs(&mut parsed, df_schema);
    let sql_to_rel = SqlToRel::new(sort_planner);
    let mut planner_context = PlannerContext::new();
    let logical_expr = sql_to_rel.sql_to_expr(parsed, df_schema, &mut planner_context)?;
    sort_planner.create_physical_expr(logical_expr, df_schema)
}

fn normalize_sort_expression_sql(expression: &str, schema: &SchemaRef) -> Result<String> {
    let mut expression = parse_sort_expression_sql(expression)?;
    let df_schema = DFSchema::try_from(Arc::clone(schema))?;
    normalize_sort_expression_refs(&mut expression, &df_schema);
    Ok(expression.to_string())
}

fn normalize_sort_expression_refs(expression: &mut SQLExpr, df_schema: &DFSchema) {
    struct NormalizeColumnRefs<'a> {
        df_schema: &'a DFSchema,
    }

    impl VisitorMut for NormalizeColumnRefs<'_> {
        type Break = ();

        fn post_visit_expr(&mut self, expression: &mut SQLExpr) -> ControlFlow<Self::Break> {
            if let SQLExpr::Identifier(ident) = expression
                && let Some(field_name) =
                    df_schema_field_name_case_insensitive(self.df_schema, &ident.value)
            {
                ident.quote_style = sort_expression_quote_style(&field_name);
                ident.value = field_name;
            }
            ControlFlow::Continue(())
        }
    }

    let mut visitor = NormalizeColumnRefs { df_schema };
    let _ = expression.visit(&mut visitor);
}

fn df_schema_field_name_case_insensitive(df_schema: &DFSchema, name: &str) -> Option<String> {
    df_schema
        .fields()
        .iter()
        .find(|field| field.name().eq_ignore_ascii_case(name))
        .map(|field| field.name().to_string())
}

fn sort_expression_quote_style(name: &str) -> Option<char> {
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return Some('"');
    };
    if !(first.is_ascii_lowercase() || first == '_') {
        return Some('"');
    }
    if chars.any(|ch| !(ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '_')) {
        return Some('"');
    }
    None
}

fn schema_has_field_case_insensitive(schema: &SchemaRef, name: &str) -> bool {
    schema
        .fields()
        .iter()
        .any(|field| field.name().eq_ignore_ascii_case(name))
}

fn parse_sort_expression_sql(expression: &str) -> Result<SQLExpr> {
    let dialect = DuckDbDialect {};
    let mut parser = Parser::new(&dialect)
        .try_with_sql(expression)
        .map_err(|err| {
            DataFusionError::Plan(format!("DuckLake sort expression parse error: {err}"))
        })?;
    let expression = parser.parse_expr().map_err(|err| {
        DataFusionError::Plan(format!("DuckLake sort expression parse error: {err}"))
    })?;
    parser.expect_token(&Token::EOF).map_err(|err| {
        DataFusionError::Plan(format!("DuckLake sort expression parse error: {err}"))
    })?;
    Ok(expression)
}

fn sort_expression_unqualified_column_refs(expression: &SortExpression) -> Result<Vec<String>> {
    let mut expression = parse_sort_expression_sql(&expression.expression)?;

    struct FindColumnRefs {
        refs: Vec<String>,
    }

    impl VisitorMut for FindColumnRefs {
        type Break = ();

        fn post_visit_expr(&mut self, expression: &mut SQLExpr) -> ControlFlow<Self::Break> {
            if let SQLExpr::Identifier(ident) = expression {
                let already_seen = self
                    .refs
                    .iter()
                    .any(|reference| reference.eq_ignore_ascii_case(&ident.value));
                if !already_seen {
                    self.refs.push(ident.value.clone());
                }
            }
            ControlFlow::Continue(())
        }
    }

    let mut visitor = FindColumnRefs { refs: Vec::new() };
    let _ = expression.visit(&mut visitor);
    Ok(visitor.refs)
}

fn parse_data_inlining_row_limit(value: &str) -> Result<usize> {
    value.parse::<usize>().map_err(|_| {
        DataFusionError::Plan(format!(
            "DuckLake data_inlining_row_limit must be an unsigned integer, got {value:?}"
        ))
    })
}

fn scoped_metadata_value<'a>(
    metadata: &'a ducklake_catalog::CatalogMetadata,
    key: &str,
    schema_id: i64,
    table_id: i64,
) -> Option<&'a str> {
    metadata
        .raw
        .iter()
        .find(|entry| {
            entry.key == key
                && entry.scope.as_deref() == Some("table")
                && entry.scope_id == Some(table_id)
        })
        .or_else(|| {
            metadata.raw.iter().find(|entry| {
                entry.key == key
                    && entry.scope.as_deref() == Some("schema")
                    && entry.scope_id == Some(schema_id)
            })
        })
        .or_else(|| {
            metadata
                .raw
                .iter()
                .find(|entry| entry.key == key && entry.scope.is_none())
        })
        .map(|entry| entry.value.as_str())
}

fn scoped_schema_metadata_value<'a>(
    metadata: &'a ducklake_catalog::CatalogMetadata,
    key: &str,
    schema_id: i64,
) -> Option<&'a str> {
    metadata
        .raw
        .iter()
        .find(|entry| {
            entry.key == key
                && entry.scope.as_deref() == Some("schema")
                && entry.scope_id == Some(schema_id)
        })
        .or_else(|| {
            metadata
                .raw
                .iter()
                .find(|entry| entry.key == key && entry.scope.is_none())
        })
        .map(|entry| entry.value.as_str())
}

async fn cleanup_written_paths_from_task(
    context: &Arc<TaskContext>,
    paths: &[ducklake_storage::ResolvedObjectStorePath],
) {
    for path in paths.iter().rev() {
        if path.is_local {
            let _ = fs::remove_file(&path.object_path);
            continue;
        }
        let Ok(object_store_url) = ObjectStoreUrl::parse(&path.object_store_url) else {
            continue;
        };
        let Ok(store) = context.runtime_env().object_store(&object_store_url) else {
            continue;
        };
        let _ = store
            .delete(&ObjectStorePath::from(path.object_path.clone()))
            .await;
    }
}

async fn delete_matching_rows_with_retry<B>(
    backend: &B,
    state: &dyn Session,
    schema_name: &str,
    table_name: &str,
    filters: &[Expr],
) -> Result<u64>
where
    B: CatalogBackend + ?Sized,
{
    let conflict_plan = ConflictPlan::from_config("delete", state.config_options())?;
    retry_conflicting_commit(conflict_plan, || async {
        delete_matching_rows(
            backend,
            state,
            schema_name,
            table_name,
            filters,
            conflict_plan,
        )
        .await
        .map_err(CommitAttemptError::DataFusion)
    })
    .await
}

async fn delete_matching_rows<B>(
    backend: &B,
    state: &dyn Session,
    schema_name: &str,
    table_name: &str,
    filters: &[Expr],
    conflict_plan: ConflictPlan,
) -> Result<u64>
where
    B: CatalogBackend + ?Sized,
{
    let plan = plan_table_scan(backend, schema_name, table_name, SnapshotSelector::Latest)
        .await
        .map_err(to_df_err)?;
    ensure_scan_plan_contained(state.config_options(), &plan)?;
    let snapshots = backend.snapshots().await.map_err(to_df_err)?;
    let snapshot = snapshots
        .iter()
        .find(|snapshot| snapshot.snapshot_id == plan.snapshot)
        .ok_or_else(|| DataFusionError::Plan(format!("snapshot {} not found", plan.snapshot.0)))?;
    let logical_schema = arrow_schema_of(&plan.schema)?;
    let df_schema = DFSchema::try_from(Arc::clone(&logical_schema))?;
    if !table_may_match_filters(&plan, filters) {
        return Ok(0);
    }
    if filters.is_empty() {
        return truncate_matching_rows(backend, state, &plan).await;
    }

    let metadata = backend.metadata().await.map_err(to_df_err)?;
    if metadata.data_path.is_empty() {
        return Err(DataFusionError::NotImplemented(
            "DuckLake deletes require DuckLake data_path".into(),
        ));
    }

    let mut rows_deleted = 0_u64;
    let mut delete_files = Vec::new();
    let mut inlined_file_deletions = Vec::new();
    let mut inlined_data_deletions = Vec::new();
    let mut written_paths = Vec::new();
    let data_inlining_row_limit =
        scoped_data_inlining_row_limit(&metadata, &plan, state.config_options())?;
    let partition_values_by_file = partition_values_by_file(&plan.partition_values);
    let no_partition_values = Vec::new();
    for file in prune_files_for_filters(&plan, filters) {
        let file_partition_values = partition_values_by_file
            .get(&file.data.data_file_id)
            .map(Vec::as_slice)
            .unwrap_or(no_partition_values.as_slice());
        ensure_file_can_be_deleted(&file)?;
        let physical = physical_schema_for_file_for_scan(state, &file).await?;
        let remap = plan_file_remap(&plan.schema, &physical, is_valid_file_read_cast)
            .map_err(DataFusionError::Plan)?;
        ensure_materialized_remap_supported(&plan.schema, &remap, &physical)?;
        let existing_deleted =
            read_delete_positions(state.runtime_env(), &file, plan.snapshot).await?;
        let positions = matching_delete_positions(
            state,
            filters,
            &df_schema,
            &file,
            &existing_deleted,
            plan.snapshot,
            &plan.schema,
            &logical_schema,
            &remap,
            &physical,
            file_partition_values,
        )
        .await?;
        if positions.is_empty() {
            continue;
        }

        let newly_deleted = i64::try_from(positions.len())
            .map_err(|_| DataFusionError::Execution("delete row count overflow".into()))?;
        rows_deleted = rows_deleted
            .checked_add(newly_deleted as u64)
            .ok_or_else(|| DataFusionError::Execution("delete row count overflow".into()))?;
        if should_write_inlined_file_deletions(&file, data_inlining_row_limit, positions.len()) {
            inlined_file_deletions.push(InlinedFileDeletionCommit {
                table_id: plan.table.table_id,
                expected_snapshot: plan.snapshot,
                data_file_id: file.data.data_file_id,
                row_ids: positions,
                rows_deleted: newly_deleted,
            });
            continue;
        }

        let delete_file_id = DeleteFileId(
            snapshot.next_file_id
                + i64::try_from(delete_files.len())
                    .map_err(|_| DataFusionError::Execution("delete file count overflow".into()))?,
        );
        let delete_format = delete_write_format(&file, &metadata, &plan);
        let relative_path =
            conflict_plan.regenerated_delete_file_path(&plan, delete_file_id, &delete_format);
        let resolved_path = resolve_path(
            &relative_path,
            true,
            &metadata,
            &plan.table,
            &plan.schema_entry,
        );
        ensure_path_contained(state.config_options(), &metadata.data_path, &resolved_path)?;
        let resolved_write_path = resolve_object_store_path(&resolved_path).map_err(to_df_err)?;
        let delete_snapshot = SnapshotId(plan.snapshot.0 + 1);
        let delete_payload =
            merged_delete_positions(&existing_deleted, &positions, delete_snapshot);
        let delete_count = i64::try_from(delete_payload.len())
            .map_err(|_| DataFusionError::Execution("delete row count overflow".into()))?;
        let write_snapshots =
            file.delete.is_some() && matches!(delete_format, DeleteFormat::Parquet);
        let delete_bytes = positional_delete_bytes(
            &file.data.path,
            &delete_payload,
            &delete_format,
            write_snapshots,
        )?;
        let file_size_bytes = i64::try_from(delete_bytes.len())
            .map_err(|_| DataFusionError::Execution("delete file size overflow".into()))?;
        let footer_size = delete_footer_size_bytes(&delete_bytes, &delete_format)?;
        let row_group_count = delete_row_group_count(
            &delete_bytes,
            &delete_format,
            records_v1_1_metadata(&metadata),
        )?;

        if let Err(err) =
            write_parquet_bytes_from_session(state, &resolved_write_path, delete_bytes).await
        {
            conflict_plan
                .cleanup_session_paths(state, &written_paths)
                .await;
            return Err(err);
        }
        written_paths.push(resolved_write_path);
        let overwritten_delete_file_id = file.delete.as_ref().map(|delete| delete.delete_file_id);
        delete_files.push(DeleteFileCommit {
            table_id: plan.table.table_id,
            expected_snapshot: plan.snapshot,
            delete_file_id,
            begin_snapshot: write_snapshots.then(|| {
                delete_payload
                    .iter()
                    .map(|position| position.begin_snapshot)
                    .min_by_key(|snapshot| snapshot.0)
                    .unwrap_or(delete_snapshot)
            }),
            data_file_id: file.data.data_file_id,
            path: relative_path,
            path_is_relative: true,
            format: delete_format,
            delete_count,
            rows_deleted: newly_deleted,
            file_size_bytes,
            footer_size,
            partial_max: write_snapshots.then(|| {
                delete_payload
                    .iter()
                    .map(|position| position.begin_snapshot)
                    .max_by_key(|snapshot| snapshot.0)
                    .unwrap_or(delete_snapshot)
            }),
            overwritten_delete_file_id,
            row_group_count,
        });
    }

    let (matching_inlined_deletions, matching_inlined_rows_deleted) =
        matching_inlined_data_deletions(
            backend,
            state,
            &plan,
            filters,
            &df_schema,
            &logical_schema,
        )
        .await?;
    rows_deleted = rows_deleted
        .checked_add(matching_inlined_rows_deleted)
        .ok_or_else(|| DataFusionError::Execution("delete row count overflow".into()))?;
    inlined_data_deletions.extend(matching_inlined_deletions);

    if delete_files.is_empty()
        && inlined_file_deletions.is_empty()
        && inlined_data_deletions.is_empty()
    {
        return Ok(0);
    }
    if inlined_file_deletions.is_empty() && inlined_data_deletions.is_empty() {
        if let Err(err) = backend.commit_delete_files(delete_files).await {
            conflict_plan
                .cleanup_session_paths(state, &written_paths)
                .await;
            return Err(to_df_err(err));
        }
    } else {
        if let Err(err) = backend
            .commit_table_changes(TableChangeCommit {
                table_id: plan.table.table_id,
                expected_snapshot: plan.snapshot,
                append_files: Vec::new(),
                delete_files,
                inlined_file_deletions,
                inlined_data_appends: Vec::new(),
                inlined_data_deletions,
                flushed_inlined_data: Vec::new(),
                flushed_inlined_file_deletions: Vec::new(),
                changes_made: format!("deleted_from_table:{}", plan.table.table_id.0),
                commit_message: "datafusion delete".into(),
            })
            .await
        {
            conflict_plan
                .cleanup_session_paths(state, &written_paths)
                .await;
            return Err(to_df_err(err));
        }
    }
    Ok(rows_deleted)
}

async fn truncate_matching_rows<B>(
    backend: &B,
    state: &dyn Session,
    plan: &TableScanPlan,
) -> Result<u64>
where
    B: CatalogBackend + ?Sized,
{
    let mut rows_deleted = 0_u64;
    for file in &plan.files {
        ensure_file_can_be_deleted(file)?;
        let existing_deleted =
            read_delete_positions(state.runtime_env(), file, plan.snapshot).await?;
        let visible_positions =
            all_visible_file_positions(state, file, &existing_deleted, plan.snapshot).await?;
        rows_deleted = rows_deleted
            .checked_add(u64::try_from(visible_positions.len()).map_err(|_| {
                DataFusionError::Execution("DuckLake delete position count overflow".into())
            })?)
            .ok_or_else(|| DataFusionError::Execution("delete row count overflow".into()))?;
    }
    let mut inlined_data_deletions = Vec::new();
    for inlined in &plan.inlined {
        let batches = backend
            .inlined_data_with_metadata(&inlined.table, &inlined.schema, plan.snapshot)
            .await
            .map_err(to_df_err)?;
        let mut row_ids = Vec::new();
        for batch in &batches {
            let batch_row_ids = batch.row_ids.as_ref().ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "DuckLake backend did not return row ids for inlined data table {}",
                    inlined.table.table_name
                ))
            })?;
            row_ids.extend(batch_row_ids.iter().copied());
        }
        if row_ids.is_empty() {
            continue;
        }
        let rows_deleted_for_table = i64::try_from(row_ids.len())
            .map_err(|_| DataFusionError::Execution("delete row count overflow".into()))?;
        rows_deleted = rows_deleted
            .checked_add(
                u64::try_from(rows_deleted_for_table)
                    .map_err(|_| DataFusionError::Execution("delete row count overflow".into()))?,
            )
            .ok_or_else(|| DataFusionError::Execution("delete row count overflow".into()))?;
        inlined_data_deletions.push(InlinedDataDeletionCommit {
            table_name: inlined.table.table_name.clone(),
            row_ids,
            rows_deleted: rows_deleted_for_table,
        });
    }

    if rows_deleted == 0 {
        return Ok(0);
    }

    let rows_deleted_i64 = i64::try_from(rows_deleted)
        .map_err(|_| DataFusionError::Execution("delete row count overflow".into()))?;
    backend
        .commit_truncate_table(TruncateTableCommit {
            table_id: plan.table.table_id,
            expected_snapshot: plan.snapshot,
            rows_deleted: rows_deleted_i64,
            inlined_data_deletions,
            changes_made: format!("deleted_from_table:{}", plan.table.table_id.0),
            commit_message: "datafusion truncate".into(),
        })
        .await
        .map_err(to_df_err)?;
    Ok(rows_deleted)
}

async fn update_matching_rows_with_retry<B>(
    backend: &B,
    state: &dyn Session,
    schema_name: &str,
    table_name: &str,
    assignments: Vec<(String, Expr)>,
    filters: &[Expr],
    provider_schema: &SchemaRef,
) -> Result<u64>
where
    B: CatalogBackend + ?Sized,
{
    let conflict_plan = ConflictPlan::from_config("update", state.config_options())?;
    retry_conflicting_commit(conflict_plan, || {
        let assignments = assignments.clone();
        async move {
            update_matching_rows(
                backend,
                state,
                (schema_name, table_name),
                assignments,
                filters,
                provider_schema,
                conflict_plan,
            )
            .await
            .map_err(CommitAttemptError::DataFusion)
        }
    })
    .await
}

async fn update_matching_rows<B>(
    backend: &B,
    state: &dyn Session,
    table_ref: (&str, &str),
    assignments: Vec<(String, Expr)>,
    filters: &[Expr],
    provider_schema: &SchemaRef,
    conflict_plan: ConflictPlan,
) -> Result<u64>
where
    B: CatalogBackend + ?Sized,
{
    if assignments.is_empty() {
        return Ok(0);
    }
    let metadata = backend.metadata().await.map_err(to_df_err)?;
    if metadata.data_path.is_empty() {
        return Err(DataFusionError::NotImplemented(
            "DuckLake updates require DuckLake data_path".into(),
        ));
    }
    let (schema_name, table_name) = table_ref;
    let plan = plan_table_scan(backend, schema_name, table_name, SnapshotSelector::Latest)
        .await
        .map_err(to_df_err)?;
    ensure_scan_plan_contained(state.config_options(), &plan)?;
    let partition_values = AppendPartitionCollector::try_new(backend, &plan).await?;
    let snapshots = backend.snapshots().await.map_err(to_df_err)?;
    let snapshot = snapshots
        .iter()
        .find(|snapshot| snapshot.snapshot_id == plan.snapshot)
        .ok_or_else(|| DataFusionError::Plan(format!("snapshot {} not found", plan.snapshot.0)))?;
    let logical_schema = arrow_schema_of(&plan.schema)?;
    let df_schema = DFSchema::try_from(Arc::clone(&logical_schema))?;
    if !table_may_match_filters(&plan, filters) {
        return Ok(0);
    }
    let mut physical_assignments = Vec::with_capacity(assignments.len());
    let mut assigned_indices = HashSet::new();
    for (column_name, expr) in assignments {
        let column_index = logical_schema.index_of(&column_name).map_err(|_| {
            DataFusionError::Plan(format!(
                "UPDATE failed: DuckLake column '{column_name}' does not exist"
            ))
        })?;
        if !assigned_indices.insert(column_index) {
            return Err(DataFusionError::Plan(format!(
                "UPDATE assigns DuckLake column '{column_name}' more than once"
            )));
        }
        let physical_expr = state.create_physical_expr(expr, &df_schema)?;
        physical_assignments.push((column_index, physical_expr));
    }

    let mut row_count = 0_u64;
    let mut pending_files = Vec::new();
    let mut file_by_partition_key: HashMap<Vec<Option<String>>, usize> = HashMap::new();
    let mut delete_positions_by_file: Vec<(ResolvedFile, DeletePositionMap, Vec<i64>)> = Vec::new();
    let mut inlined_data_appends = Vec::new();
    let mut inlined_data_deletions = Vec::new();
    let partition_values_by_file = partition_values_by_file(&plan.partition_values);
    let no_partition_values = Vec::new();
    for file in prune_files_for_filters(&plan, filters) {
        let file_partition_values = partition_values_by_file
            .get(&file.data.data_file_id)
            .map(Vec::as_slice)
            .unwrap_or(no_partition_values.as_slice());
        ensure_file_can_be_deleted(&file)?;
        let physical = physical_schema_for_file_for_scan(state, &file).await?;
        let remap = plan_file_remap(&plan.schema, &physical, is_valid_file_read_cast)
            .map_err(DataFusionError::Plan)?;
        ensure_materialized_remap_supported(&plan.schema, &remap, &physical)?;
        let existing_deleted =
            read_delete_positions(state.runtime_env(), &file, plan.snapshot).await?;
        let (positions, updated_batches) = updated_batches_for_file(
            state,
            filters,
            &df_schema,
            &physical_assignments,
            &file,
            &existing_deleted,
            plan.snapshot,
            &plan.schema,
            &logical_schema,
            &remap,
            &physical,
            file_partition_values,
            &plan.table.table_name,
        )
        .await?;
        if positions.is_empty() {
            continue;
        }
        // Updated rows of a data file go to a new data file; updated inlined
        // rows stay inlined.
        ensure_parquet_data_write_supported_schema(&plan.schema, "updates")?;
        for updated in updated_batches {
            let batch = updated.batch;
            row_count = row_count
                .checked_add(batch.num_rows() as u64)
                .ok_or_else(|| DataFusionError::Execution("update row count overflow".into()))?;
            ensure_not_null_constraints_for_batch(&plan, &batch, "updates")?;
            write_updated_rows_to_pending_files(
                &mut pending_files,
                &mut file_by_partition_key,
                &plan,
                &metadata,
                provider_schema,
                snapshot.next_file_id,
                partition_values.as_ref(),
                conflict_plan,
                batch,
                updated.row_id_values,
            )?;
        }
        delete_positions_by_file.push((file, existing_deleted, positions));
    }

    for inlined in &plan.inlined {
        let batches = backend
            .inlined_data_with_metadata(&inlined.table, &inlined.schema, plan.snapshot)
            .await
            .map_err(to_df_err)?;
        let Some(updated) = updated_inlined_data_batches(
            state,
            filters,
            &df_schema,
            &physical_assignments,
            &batches,
            &inlined.schema,
            &plan.schema,
            &logical_schema,
            &plan.table.table_name,
        )?
        else {
            continue;
        };
        row_count = row_count
            .checked_add(
                u64::try_from(updated.rows_updated)
                    .map_err(|_| DataFusionError::Execution("update row count overflow".into()))?,
            )
            .ok_or_else(|| DataFusionError::Execution("update row count overflow".into()))?;
        for batch in &updated.batches {
            ensure_not_null_constraints_for_batch(&plan, batch, "updates")?;
        }
        inlined_data_deletions.push(InlinedDataDeletionCommit {
            table_name: inlined.table.table_name.clone(),
            row_ids: updated.row_ids.clone(),
            rows_deleted: updated.rows_updated,
        });
        if !backend.inlined_nested_values_hold_nul()
            && updated.batches.iter().any(batch_has_nested_nul_string)
        {
            // The catalog stores nested inlined values as text, which cannot
            // hold a NUL byte: like DuckDB, write these rows to a data file.
            ensure_parquet_data_write_supported_schema(&plan.schema, "updates")?;
            let mut row_ids = updated.row_ids.iter().copied();
            for batch in updated.batches {
                let batch_row_ids = Arc::new(Int64Array::from_iter_values(
                    row_ids.by_ref().take(batch.num_rows()),
                )) as ArrayRef;
                write_updated_rows_to_pending_files(
                    &mut pending_files,
                    &mut file_by_partition_key,
                    &plan,
                    &metadata,
                    provider_schema,
                    snapshot.next_file_id,
                    partition_values.as_ref(),
                    conflict_plan,
                    batch,
                    batch_row_ids,
                )?;
            }
            continue;
        }
        let column_stats = append_column_stats(
            plan.table.table_id,
            &plan.schema,
            &updated.batches,
            records_v1_1_metadata(&metadata),
        )?;
        inlined_data_appends.push(InlinedDataAppend {
            schema_version: snapshot.schema_version,
            schema: plan.schema.clone(),
            batches: updated.batches,
            column_stats,
            row_ids: Some(updated.row_ids),
            rows_appended: updated.rows_updated,
        });
    }

    if pending_files.is_empty()
        && inlined_data_appends.is_empty()
        && inlined_data_deletions.is_empty()
    {
        return Ok(0);
    }

    let mut append_files = Vec::with_capacity(pending_files.len());
    let mut written_paths = Vec::new();
    for pending in pending_files {
        let staged = pending.finish(plan.table.table_id, plan.snapshot)?;
        let append_file = staged.to_append_file(staged.data_file_id, plan.snapshot);
        let resolved_write_path = staged.resolved_write_path.clone();
        if let Err(err) = write_staged_parquet_from_session(
            state,
            &resolved_write_path,
            staged.temp_path.as_ref(),
        )
        .await
        {
            conflict_plan
                .cleanup_session_paths(state, &written_paths)
                .await;
            return Err(err);
        }
        written_paths.push(resolved_write_path);
        append_files.push(append_file);
    }

    let next_delete_file_id = snapshot
        .next_file_id
        .checked_add(
            i64::try_from(append_files.len())
                .map_err(|_| DataFusionError::Execution("update file count overflow".into()))?,
        )
        .ok_or_else(|| DataFusionError::Execution("update file id overflow".into()))?;
    let mut delete_files = Vec::with_capacity(delete_positions_by_file.len());
    let mut inlined_file_deletions = Vec::new();
    let data_inlining_row_limit =
        scoped_data_inlining_row_limit(&metadata, &plan, state.config_options())?;
    for (file, existing_deleted, positions) in delete_positions_by_file {
        let rows_deleted = i64::try_from(positions.len())
            .map_err(|_| DataFusionError::Execution("update delete row count overflow".into()))?;
        if should_write_inlined_file_deletions(&file, data_inlining_row_limit, positions.len()) {
            inlined_file_deletions.push(InlinedFileDeletionCommit {
                table_id: plan.table.table_id,
                expected_snapshot: plan.snapshot,
                data_file_id: file.data.data_file_id,
                row_ids: positions,
                rows_deleted,
            });
            continue;
        }

        let delete_file_id = DeleteFileId(
            next_delete_file_id
                + i64::try_from(delete_files.len()).map_err(|_| {
                    DataFusionError::Execution("update delete file count overflow".into())
                })?,
        );
        let delete_format = delete_write_format(&file, &metadata, &plan);
        let relative_path =
            conflict_plan.regenerated_delete_file_path(&plan, delete_file_id, &delete_format);
        let resolved_path = resolve_path(
            &relative_path,
            true,
            &metadata,
            &plan.table,
            &plan.schema_entry,
        );
        ensure_path_contained(state.config_options(), &metadata.data_path, &resolved_path)?;
        let resolved_write_path = resolve_object_store_path(&resolved_path).map_err(to_df_err)?;
        let delete_snapshot = SnapshotId(plan.snapshot.0 + 1);
        let delete_payload =
            merged_delete_positions(&existing_deleted, &positions, delete_snapshot);
        let delete_count = i64::try_from(delete_payload.len())
            .map_err(|_| DataFusionError::Execution("update delete row count overflow".into()))?;
        let write_snapshots =
            file.delete.is_some() && matches!(delete_format, DeleteFormat::Parquet);
        let delete_bytes = positional_delete_bytes(
            &file.data.path,
            &delete_payload,
            &delete_format,
            write_snapshots,
        )?;
        let file_size_bytes = i64::try_from(delete_bytes.len())
            .map_err(|_| DataFusionError::Execution("update delete file size overflow".into()))?;
        let footer_size = delete_footer_size_bytes(&delete_bytes, &delete_format)?;
        let row_group_count = delete_row_group_count(
            &delete_bytes,
            &delete_format,
            records_v1_1_metadata(&metadata),
        )?;
        if let Err(err) =
            write_parquet_bytes_from_session(state, &resolved_write_path, delete_bytes).await
        {
            conflict_plan
                .cleanup_session_paths(state, &written_paths)
                .await;
            return Err(err);
        }
        written_paths.push(resolved_write_path);
        let overwritten_delete_file_id = file.delete.as_ref().map(|delete| delete.delete_file_id);
        delete_files.push(DeleteFileCommit {
            table_id: plan.table.table_id,
            expected_snapshot: plan.snapshot,
            delete_file_id,
            begin_snapshot: write_snapshots.then(|| {
                delete_payload
                    .iter()
                    .map(|position| position.begin_snapshot)
                    .min_by_key(|snapshot| snapshot.0)
                    .unwrap_or(delete_snapshot)
            }),
            data_file_id: file.data.data_file_id,
            path: relative_path,
            path_is_relative: true,
            format: delete_format,
            delete_count,
            rows_deleted,
            file_size_bytes,
            footer_size,
            partial_max: write_snapshots.then(|| {
                delete_payload
                    .iter()
                    .map(|position| position.begin_snapshot)
                    .max_by_key(|snapshot| snapshot.0)
                    .unwrap_or(delete_snapshot)
            }),
            overwritten_delete_file_id,
            row_group_count,
        });
    }

    if let Err(err) = backend
        .commit_table_changes(TableChangeCommit {
            table_id: plan.table.table_id,
            expected_snapshot: plan.snapshot,
            append_files,
            delete_files,
            inlined_file_deletions,
            inlined_data_appends,
            inlined_data_deletions,
            flushed_inlined_data: Vec::new(),
            flushed_inlined_file_deletions: Vec::new(),
            changes_made: format!("updated_table:{}", plan.table.table_id.0),
            commit_message: "datafusion update".into(),
        })
        .await
    {
        conflict_plan
            .cleanup_session_paths(state, &written_paths)
            .await;
        return Err(to_df_err(err));
    }
    Ok(row_count)
}

type PhysicalUpdateAssignment = (usize, Arc<dyn datafusion::physical_expr::PhysicalExpr>);

struct UpdatedRowsBatch {
    batch: RecordBatch,
    row_id_values: ArrayRef,
}

/// Stages updated rows, which keep their row ids, in new data files: one per
/// partition key of a partitioned table.
#[allow(clippy::too_many_arguments)]
fn write_updated_rows_to_pending_files(
    pending_files: &mut Vec<PendingAppendFile>,
    file_by_partition_key: &mut HashMap<Vec<Option<String>>, usize>,
    plan: &TableScanPlan,
    metadata: &ducklake_catalog::CatalogMetadata,
    schema: &SchemaRef,
    next_file_id: i64,
    partition_values: Option<&AppendPartitionCollector>,
    conflict_plan: ConflictPlan,
    batch: RecordBatch,
    row_id_values: ArrayRef,
) -> Result<()> {
    let Some(partition_values) = partition_values else {
        return write_batch_to_pending_file_with_row_ids(
            pending_files,
            file_by_partition_key,
            plan,
            metadata,
            schema,
            next_file_id,
            None,
            None,
            None,
            Some(conflict_plan),
            Vec::new(),
            batch,
            Some(row_id_values),
            None,
        );
    };
    let mut masks_by_key: HashMap<Vec<Option<String>>, Vec<bool>> = HashMap::new();
    for row in 0..batch.num_rows() {
        let key = partition_values.values_for_row(&batch, row)?;
        masks_by_key
            .entry(key)
            .or_insert_with(|| vec![false; batch.num_rows()])[row] = true;
    }
    for (key, mask) in masks_by_key {
        let mask = BooleanArray::from(mask);
        let filtered = filter_record_batch(&batch, &mask)?;
        let filtered_row_ids = filter(row_id_values.as_ref(), &mask)?;
        write_batch_to_pending_file_with_row_ids(
            pending_files,
            file_by_partition_key,
            plan,
            metadata,
            schema,
            next_file_id,
            Some(partition_values),
            None,
            None,
            Some(conflict_plan),
            key,
            filtered,
            Some(filtered_row_ids),
            None,
        )?;
    }
    Ok(())
}

struct UpdatedInlinedData {
    batches: Vec<RecordBatch>,
    row_ids: Vec<i64>,
    rows_updated: i64,
}

#[allow(clippy::too_many_arguments)]
fn updated_inlined_data_batches(
    state: &dyn Session,
    filters: &[Expr],
    df_schema: &DFSchema,
    assignments: &[PhysicalUpdateAssignment],
    batches: &[InlinedDataBatch],
    source_schema: &TableSchema,
    target_schema: &TableSchema,
    logical_schema: &SchemaRef,
    table_name: &str,
) -> Result<Option<UpdatedInlinedData>> {
    if batches.is_empty() {
        return Ok(None);
    }

    let physical = inlined_physical_schema(source_schema);
    let remap = plan_file_remap(target_schema, &physical, is_valid_file_read_cast)
        .map_err(|err| DataFusionError::Plan(format!("DuckLake inlined schema remap: {err}")))?;
    let mut updated_batches = Vec::new();
    let mut updated_row_ids = Vec::new();
    for batch in batches {
        let batch_row_ids = batch.row_ids.as_ref().ok_or_else(|| {
            DataFusionError::Plan("DuckLake backend did not return inlined-data row ids".into())
        })?;
        if batch_row_ids.len() != batch.batch.num_rows() {
            return Err(DataFusionError::Plan(
                "DuckLake inlined metadata row count mismatch".into(),
            ));
        }
        let logical_batch = remap_batch_to_schema(
            &batch.batch,
            target_schema,
            logical_schema,
            &remap,
            &physical,
            &[],
        )?;
        let filter_mask = evaluate_filters_to_mask(state, filters, &logical_batch, df_schema)?;
        let update_mask = match filter_mask {
            Some(mask) => mask
                .iter()
                .map(|value| Some(value == Some(true)))
                .collect::<BooleanArray>(),
            None => BooleanArray::from(vec![true; logical_batch.num_rows()]),
        };
        let update_count = update_mask
            .iter()
            .filter(|value| *value == Some(true))
            .count();
        if update_count == 0 {
            continue;
        }
        for (row, row_id) in batch_row_ids.iter().enumerate() {
            if update_mask.is_valid(row) && update_mask.value(row) {
                updated_row_ids.push(*row_id);
            }
        }
        updated_batches.push(build_updated_rows_batch(
            &logical_batch,
            &update_mask,
            assignments,
            table_name,
        )?);
    }

    if updated_row_ids.is_empty() {
        return Ok(None);
    }
    let rows_updated = i64::try_from(updated_row_ids.len())
        .map_err(|_| DataFusionError::Execution("update row count overflow".into()))?;
    Ok(Some(UpdatedInlinedData {
        batches: updated_batches,
        row_ids: updated_row_ids,
        rows_updated,
    }))
}

#[allow(clippy::too_many_arguments)]
async fn updated_batches_for_file(
    state: &dyn Session,
    filters: &[Expr],
    df_schema: &DFSchema,
    assignments: &[PhysicalUpdateAssignment],
    file: &ResolvedFile,
    existing_deleted: &DeletePositionMap,
    read_snapshot: SnapshotId,
    table_schema: &TableSchema,
    logical_schema: &SchemaRef,
    remap: &ducklake_catalog::FileRemap,
    physical: &FilePhysicalSchema,
    file_partition_values: &[&ResolvedFilePartitionValue],
    table_name: &str,
) -> Result<(Vec<i64>, Vec<UpdatedRowsBatch>)> {
    let parquet_bytes = read_path_bytes_for_scan(state.runtime_env(), &file.resolved_path).await?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(parquet_bytes)
        .map_err(|err| DataFusionError::External(Box::new(err)))?;
    let reader = builder
        .build()
        .map_err(|err| DataFusionError::External(Box::new(err)))?;

    let mut positions = Vec::new();
    let mut updated_batches = Vec::new();
    let mut row_offset = 0_i64;
    for batch in reader {
        let batch = batch.map_err(|err| DataFusionError::External(Box::new(err)))?;
        let row_id_idx = batch
            .schema()
            .index_of(DUCKLAKE_INTERNAL_ROW_ID_COLUMN)
            .ok();
        let visibility_mask = snapshot_visibility_mask(file, &batch, read_snapshot)?;
        let logical_batch = remap_batch_to_schema(
            &batch,
            table_schema,
            logical_schema,
            remap,
            physical,
            file_partition_values,
        )?;
        let filter_mask = evaluate_filters_to_mask(state, filters, &logical_batch, df_schema)?;
        let mut update_mask = match filter_mask {
            Some(mask) => mask
                .iter()
                .map(|value| Some(value == Some(true)))
                .collect::<BooleanArray>(),
            None => BooleanArray::from(vec![true; logical_batch.num_rows()]),
        };
        update_mask = restrict_writable_positions(
            &update_mask,
            existing_deleted,
            visibility_mask.as_ref(),
            row_offset,
            batch.num_rows(),
        );
        let update_count = update_mask
            .iter()
            .filter(|value| *value == Some(true))
            .count();
        if update_count > 0 {
            let mut updated_row_ids = Vec::with_capacity(update_count);
            for row in 0..batch.num_rows() {
                if update_mask.is_valid(row) && update_mask.value(row) {
                    let file_position = row_offset + row as i64;
                    positions.push(file_position);
                    updated_row_ids.push(row_id_value_for_row(
                        &batch,
                        row_id_idx,
                        row,
                        file.data.row_id_start,
                        file_position,
                    )?);
                }
            }
            updated_batches.push(UpdatedRowsBatch {
                batch: build_updated_rows_batch(
                    &logical_batch,
                    &update_mask,
                    assignments,
                    table_name,
                )?,
                row_id_values: Arc::new(Int64Array::from(updated_row_ids)),
            });
        }
        row_offset += batch.num_rows() as i64;
    }
    let expected_rows = file.data.record_count;
    if row_offset != expected_rows {
        return Err(DataFusionError::Plan(format!(
            "DuckLake data file {} catalog record_count {} does not match Parquet row count {}",
            file.data.data_file_id.0, expected_rows, row_offset
        )));
    }
    Ok((positions, updated_batches))
}

fn build_updated_rows_batch(
    batch: &RecordBatch,
    update_mask: &BooleanArray,
    assignments: &[PhysicalUpdateAssignment],
    table_name: &str,
) -> Result<RecordBatch> {
    let assignments_by_index = assignments
        .iter()
        .map(|(idx, expr)| (*idx, expr))
        .collect::<HashMap<_, _>>();
    let mut columns = Vec::with_capacity(batch.num_columns());
    for (idx, original) in batch.columns().iter().enumerate() {
        let source_array = if let Some(physical_expr) = assignments_by_index.get(&idx) {
            let values = physical_expr.evaluate_selection(batch, update_mask)?;
            values.into_array(batch.num_rows())?
        } else {
            Arc::clone(original)
        };
        columns.push(filter(source_array.as_ref(), update_mask)?);
    }
    ensure_arrow_not_null_constraints_for_columns(
        table_name,
        batch.schema_ref(),
        &columns,
        "updates",
    )?;
    RecordBatch::try_new(batch.schema(), columns).map_err(DataFusionError::from)
}

fn restrict_writable_positions(
    update_mask: &BooleanArray,
    existing_deleted: &DeletePositionMap,
    visibility_mask: Option<&BooleanArray>,
    row_offset: i64,
    row_count: usize,
) -> BooleanArray {
    (0..row_count)
        .map(|row| {
            let position = row_offset + row as i64;
            Some(
                update_mask.is_valid(row)
                    && update_mask.value(row)
                    && visibility_mask.is_none_or(|mask| mask.is_valid(row) && mask.value(row))
                    && !existing_deleted.contains_key(&position),
            )
        })
        .collect()
}

#[derive(Debug, Clone, Copy)]
struct DeletePosition {
    position: i64,
    begin_snapshot: SnapshotId,
}

type DeletePositionMap = HashMap<i64, SnapshotId>;

fn merged_delete_positions(
    existing_deleted: &DeletePositionMap,
    new_positions: &[i64],
    new_snapshot: SnapshotId,
) -> Vec<DeletePosition> {
    let mut merged = existing_deleted
        .iter()
        .map(|(position, begin_snapshot)| (*position, *begin_snapshot))
        .collect::<BTreeMap<_, _>>();
    for position in new_positions {
        merged.entry(*position).or_insert(new_snapshot);
    }
    merged
        .into_iter()
        .map(|(position, begin_snapshot)| DeletePosition {
            position,
            begin_snapshot,
        })
        .collect()
}

fn should_write_inlined_file_deletions(
    file: &ResolvedFile,
    data_inlining_row_limit: usize,
    newly_deleted_rows: usize,
) -> bool {
    !file.inlined_deletions.is_empty()
        || (data_inlining_row_limit > 0 && newly_deleted_rows <= data_inlining_row_limit)
}

fn ensure_file_can_be_deleted(file: &ResolvedFile) -> Result<()> {
    if !file.data.file_format.eq_ignore_ascii_case("parquet") {
        return Err(DataFusionError::NotImplemented(format!(
            "DELETE from DuckLake {} data files is not supported",
            file.data.file_format
        )));
    }
    if file.data.encryption_key.is_some() {
        return Err(DataFusionError::NotImplemented(
            "DELETE from encrypted DuckLake data files is not supported".into(),
        ));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn matching_delete_positions(
    state: &dyn Session,
    filters: &[Expr],
    df_schema: &DFSchema,
    file: &ResolvedFile,
    existing_deleted: &DeletePositionMap,
    read_snapshot: SnapshotId,
    table_schema: &TableSchema,
    logical_schema: &SchemaRef,
    remap: &ducklake_catalog::FileRemap,
    physical: &FilePhysicalSchema,
    file_partition_values: &[&ResolvedFilePartitionValue],
) -> Result<Vec<i64>> {
    if filters.is_empty() && !needs_snapshot_visibility(file) {
        return Ok((0..file.data.record_count)
            .filter(|position| !existing_deleted.contains_key(position))
            .collect());
    }

    let parquet_bytes = read_path_bytes_for_scan(state.runtime_env(), &file.resolved_path).await?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(parquet_bytes)
        .map_err(|err| DataFusionError::External(Box::new(err)))?;
    let reader = builder
        .build()
        .map_err(|err| DataFusionError::External(Box::new(err)))?;

    let mut positions = Vec::new();
    let mut row_offset = 0_i64;
    for batch in reader {
        let batch = batch.map_err(|err| DataFusionError::External(Box::new(err)))?;
        let visibility_mask = snapshot_visibility_mask(file, &batch, read_snapshot)?;
        let filter_mask = if filters.is_empty() {
            None
        } else {
            let logical_batch = remap_batch_to_schema(
                &batch,
                table_schema,
                logical_schema,
                remap,
                physical,
                file_partition_values,
            )?;
            evaluate_filters_to_mask(state, filters, &logical_batch, df_schema)?
        };
        for row in 0..batch.num_rows() {
            let position = row_offset + row as i64;
            let filter_matches = filter_mask
                .as_ref()
                .is_none_or(|mask| mask.is_valid(row) && mask.value(row));
            let snapshot_visible = visibility_mask
                .as_ref()
                .is_none_or(|mask| mask.is_valid(row) && mask.value(row));
            if filter_matches && snapshot_visible && !existing_deleted.contains_key(&position) {
                positions.push(position);
            }
        }
        row_offset += batch.num_rows() as i64;
    }
    let expected_rows = file.data.record_count;
    if row_offset != expected_rows {
        return Err(DataFusionError::Plan(format!(
            "DuckLake data file {} catalog record_count {} does not match Parquet row count {}",
            file.data.data_file_id.0, expected_rows, row_offset
        )));
    }
    Ok(positions)
}

async fn all_visible_file_positions(
    state: &dyn Session,
    file: &ResolvedFile,
    existing_deleted: &DeletePositionMap,
    read_snapshot: SnapshotId,
) -> Result<Vec<i64>> {
    if file.data.record_count < 0 {
        return Err(DataFusionError::Plan(format!(
            "DuckLake data file {} has negative record_count {}",
            file.data.data_file_id.0, file.data.record_count
        )));
    }
    if !needs_snapshot_visibility(file) {
        return Ok((0..file.data.record_count)
            .filter(|position| !existing_deleted.contains_key(position))
            .collect());
    }

    let parquet_bytes = read_path_bytes_for_scan(state.runtime_env(), &file.resolved_path).await?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(parquet_bytes)
        .map_err(|err| DataFusionError::External(Box::new(err)))?;
    let reader = builder
        .build()
        .map_err(|err| DataFusionError::External(Box::new(err)))?;

    let mut positions = Vec::new();
    let mut row_offset = 0_i64;
    for batch in reader {
        let batch = batch.map_err(|err| DataFusionError::External(Box::new(err)))?;
        let visibility_mask = snapshot_visibility_mask(file, &batch, read_snapshot)?;
        for row in 0..batch.num_rows() {
            let position = row_offset + row as i64;
            let snapshot_visible = visibility_mask
                .as_ref()
                .is_none_or(|mask| mask.is_valid(row) && mask.value(row));
            if snapshot_visible && !existing_deleted.contains_key(&position) {
                positions.push(position);
            }
        }
        row_offset += batch.num_rows() as i64;
    }
    let expected_rows = file.data.record_count;
    if row_offset != expected_rows {
        return Err(DataFusionError::Plan(format!(
            "DuckLake data file {} catalog record_count {} does not match Parquet row count {}",
            file.data.data_file_id.0, expected_rows, row_offset
        )));
    }
    Ok(positions)
}

async fn matching_inlined_data_deletions<B>(
    backend: &B,
    state: &dyn Session,
    plan: &TableScanPlan,
    filters: &[Expr],
    df_schema: &DFSchema,
    logical_schema: &SchemaRef,
) -> Result<(Vec<InlinedDataDeletionCommit>, u64)>
where
    B: CatalogBackend + ?Sized,
{
    let mut deletions = Vec::new();
    let mut rows_deleted = 0_u64;
    for inlined in &plan.inlined {
        let batches = backend
            .inlined_data_with_metadata(&inlined.table, &inlined.schema, plan.snapshot)
            .await
            .map_err(to_df_err)?;
        let row_ids = matching_inlined_data_row_ids(
            state,
            filters,
            df_schema,
            &batches,
            &inlined.schema,
            &plan.schema,
            logical_schema,
        )?;
        if row_ids.is_empty() {
            continue;
        }
        let rows_deleted_for_table = i64::try_from(row_ids.len())
            .map_err(|_| DataFusionError::Execution("delete row count overflow".into()))?;
        rows_deleted = rows_deleted
            .checked_add(
                u64::try_from(rows_deleted_for_table)
                    .map_err(|_| DataFusionError::Execution("delete row count overflow".into()))?,
            )
            .ok_or_else(|| DataFusionError::Execution("delete row count overflow".into()))?;
        deletions.push(InlinedDataDeletionCommit {
            table_name: inlined.table.table_name.clone(),
            row_ids,
            rows_deleted: rows_deleted_for_table,
        });
    }
    Ok((deletions, rows_deleted))
}

fn matching_inlined_data_row_ids(
    state: &dyn Session,
    filters: &[Expr],
    df_schema: &DFSchema,
    batches: &[InlinedDataBatch],
    source_schema: &TableSchema,
    target_schema: &TableSchema,
    logical_schema: &SchemaRef,
) -> Result<Vec<i64>> {
    if batches.is_empty() {
        return Ok(Vec::new());
    }
    let physical = inlined_physical_schema(source_schema);
    let remap = plan_file_remap(target_schema, &physical, is_valid_file_read_cast)
        .map_err(|err| DataFusionError::Plan(format!("DuckLake inlined schema remap: {err}")))?;
    let mut row_ids = Vec::new();
    for batch in batches {
        let batch_row_ids = batch.row_ids.as_ref().ok_or_else(|| {
            DataFusionError::Plan("DuckLake backend did not return inlined-data row ids".into())
        })?;
        if batch_row_ids.len() != batch.batch.num_rows() {
            return Err(DataFusionError::Plan(
                "DuckLake inlined metadata row count mismatch".into(),
            ));
        }
        let logical_batch = remap_batch_to_schema(
            &batch.batch,
            target_schema,
            logical_schema,
            &remap,
            &physical,
            &[],
        )?;
        let filter_mask = evaluate_filters_to_mask(state, filters, &logical_batch, df_schema)?;
        for (row, row_id) in batch_row_ids
            .iter()
            .enumerate()
            .take(logical_batch.num_rows())
        {
            let filter_matches = filter_mask
                .as_ref()
                .is_none_or(|mask| mask.is_valid(row) && mask.value(row));
            if filter_matches {
                row_ids.push(*row_id);
            }
        }
    }
    Ok(row_ids)
}

fn needs_snapshot_visibility(file: &ResolvedFile) -> bool {
    file.data.partial_max.is_some() || file.snapshot_row_filter.is_some()
}

fn snapshot_visibility_mask(
    file: &ResolvedFile,
    batch: &RecordBatch,
    read_snapshot: SnapshotId,
) -> Result<Option<BooleanArray>> {
    if !needs_snapshot_visibility(file) {
        return Ok(None);
    }
    let snapshot_idx = batch
        .schema()
        .index_of("_ducklake_internal_snapshot_id")
        .map_err(|_| {
            DataFusionError::Plan(format!(
                "DuckLake partial file {} has no _ducklake_internal_snapshot_id column",
                file.resolved_path
            ))
        })?;
    let mut keep = Vec::with_capacity(batch.num_rows());
    for row in 0..batch.num_rows() {
        keep.push(snapshot_value_at(batch.column(snapshot_idx), row)? <= read_snapshot.0);
    }
    Ok(Some(BooleanArray::from(keep)))
}

fn evaluate_filters_to_mask(
    state: &dyn Session,
    filters: &[Expr],
    batch: &RecordBatch,
    df_schema: &DFSchema,
) -> Result<Option<BooleanArray>> {
    if filters.is_empty() {
        return Ok(None);
    }

    let mut combined_mask: Option<BooleanArray> = None;
    for filter in filters {
        let physical_expr = state.create_physical_expr(filter.clone(), df_schema)?;
        let result = physical_expr.evaluate(batch)?;
        let array = result.into_array(batch.num_rows())?;
        let bool_array = array
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| {
                DataFusionError::Internal("DELETE filter did not evaluate to boolean".into())
            })?
            .clone();
        combined_mask = Some(match combined_mask {
            Some(existing) => and(&existing, &bool_array)?,
            None => bool_array,
        });
    }
    Ok(combined_mask)
}

fn positional_delete_bytes(
    data_file_path: &str,
    positions: &[DeletePosition],
    format: &DeleteFormat,
    write_snapshots: bool,
) -> Result<Vec<u8>> {
    match format {
        DeleteFormat::Parquet => {
            positional_delete_parquet_bytes(data_file_path, positions, write_snapshots)
        }
        DeleteFormat::Puffin if write_snapshots => {
            positional_delete_puffin_file_bytes(data_file_path, positions)
        }
        DeleteFormat::Puffin => {
            deletion_vector_bytes(positions.iter().map(|position| position.position))
        }
        DeleteFormat::Unknown(format) => Err(DataFusionError::NotImplemented(format!(
            "DuckLake delete file format {format} is not supported"
        ))),
    }
}

/// Writes deletes with their snapshots as deletion vectors (DuckLake 1.1).
///
/// Deletes of several snapshots become a Puffin file with one vector per
/// snapshot, each holding the deletes up to that snapshot. Deletes of one
/// snapshot become a single bare vector, whose snapshot is the delete file's
/// `begin_snapshot`.
fn positional_delete_puffin_file_bytes(
    data_file_path: &str,
    positions: &[DeletePosition],
) -> Result<Vec<u8>> {
    let mut by_snapshot: BTreeMap<i64, Vec<i64>> = BTreeMap::new();
    for position in positions {
        by_snapshot
            .entry(position.begin_snapshot.0)
            .or_default()
            .push(position.position);
    }
    if by_snapshot.len() < 2 {
        return deletion_vector_bytes(positions.iter().map(|position| position.position));
    }

    let mut bytes = PUFFIN_MAGIC.to_vec();
    let mut blobs = Vec::new();
    let mut cumulative: Vec<i64> = Vec::new();
    for (snapshot, deleted) in by_snapshot {
        cumulative.extend(deleted);
        let blob = deletion_vector_bytes(cumulative.iter().copied())?;
        blobs.push(serde_json::json!({
            "type": PUFFIN_DELETION_VECTOR_BLOB_TYPE,
            "fields": [],
            "snapshot-id": -1,
            "sequence-number": -1,
            "offset": bytes.len(),
            "length": blob.len(),
            "properties": {
                "referenced-data-file": data_file_path,
                "cardinality": cumulative.len().to_string(),
                PUFFIN_SNAPSHOT_PROPERTY: snapshot.to_string(),
            },
        }));
        bytes.extend_from_slice(&blob);
    }
    let payload = serde_json::json!({
        "blobs": blobs,
        "properties": { "created-by": "ducklake" },
    })
    .to_string();
    let payload_size = u32::try_from(payload.len())
        .map_err(|_| DataFusionError::Execution("Puffin footer payload is too large".into()))?;
    bytes.extend_from_slice(PUFFIN_MAGIC);
    bytes.extend_from_slice(payload.as_bytes());
    bytes.extend_from_slice(&payload_size.to_le_bytes());
    bytes.extend_from_slice(&[0; 4]);
    bytes.extend_from_slice(PUFFIN_MAGIC);
    Ok(bytes)
}

/// The footer size of a Puffin delete file: zero for a bare deletion vector.
fn puffin_footer_size(bytes: &[u8]) -> i64 {
    let size = bytes.len();
    if size < PUFFIN_MAGIC.len() + PUFFIN_FOOTER_STRUCT_SIZE || &bytes[..4] != PUFFIN_MAGIC {
        return 0;
    }
    let payload_size =
        u32::from_le_bytes(bytes[size - 12..size - 8].try_into().expect("four bytes"));
    i64::from(payload_size) + PUFFIN_FOOTER_STRUCT_SIZE as i64
}

/// The row group count a DuckLake 1.1 catalog records for a Parquet delete
/// file. Puffin files have no row groups.
fn delete_row_group_count(
    bytes: &[u8],
    format: &DeleteFormat,
    records_v1_1_metadata: bool,
) -> Result<Option<i64>> {
    if !records_v1_1_metadata || !matches!(format, DeleteFormat::Parquet) {
        return Ok(None);
    }
    let metadata = parquet::file::metadata::ParquetMetaDataReader::new()
        .parse_and_finish(&Bytes::copy_from_slice(bytes))
        .map_err(|err| DataFusionError::External(Box::new(err)))?;
    i64::try_from(metadata.num_row_groups())
        .map(Some)
        .map_err(|_| DataFusionError::Execution("delete file row group count overflow".into()))
}

fn delete_footer_size_bytes(bytes: &[u8], format: &DeleteFormat) -> Result<Option<i64>> {
    match format {
        DeleteFormat::Parquet => parquet_footer_size_bytes(bytes).map(Some),
        DeleteFormat::Puffin => Ok(Some(puffin_footer_size(bytes))),
        DeleteFormat::Unknown(_) => Ok(None),
    }
}

fn parquet_footer_size_bytes(bytes: &[u8]) -> Result<i64> {
    if bytes.len() < 8 || &bytes[bytes.len() - 4..] != b"PAR1" {
        return Err(DataFusionError::Plan(
            "DuckLake positional delete Parquet file has invalid footer".into(),
        ));
    }
    let metadata_len_start = bytes.len() - 8;
    let metadata_len = u32::from_le_bytes(
        bytes[metadata_len_start..metadata_len_start + 4]
            .try_into()
            .map_err(|err| DataFusionError::External(Box::new(err)))?,
    ) as usize;
    let footer_size = metadata_len
        .checked_add(8)
        .ok_or_else(|| DataFusionError::Execution("Parquet footer size overflow".into()))?;
    if footer_size > bytes.len() {
        return Err(DataFusionError::Plan(
            "DuckLake positional delete Parquet footer exceeds file size".into(),
        ));
    }
    i64::try_from(footer_size)
        .map_err(|_| DataFusionError::Execution("Parquet footer size overflow".into()))
}

fn positional_delete_parquet_bytes(
    data_file_path: &str,
    positions: &[DeletePosition],
    write_snapshots: bool,
) -> Result<Vec<u8>> {
    let mut fields = vec![
        delete_file_field(
            "file_path",
            DataType::Utf8,
            DUCKLAKE_DELETE_FILE_PATH_FIELD_ID,
        ),
        delete_file_field("pos", DataType::Int64, DUCKLAKE_DELETE_POS_FIELD_ID),
    ];
    if write_snapshots {
        fields.push(delete_file_field(
            "_ducklake_internal_snapshot_id",
            DataType::Int64,
            DUCKLAKE_INTERNAL_SNAPSHOT_FIELD_ID,
        ));
    }
    let schema = Arc::new(Schema::new(fields));
    let file_paths = vec![data_file_path.to_string(); positions.len()];
    let mut columns = vec![
        Arc::new(StringArray::from(file_paths)) as ArrayRef,
        Arc::new(Int64Array::from(
            positions
                .iter()
                .map(|position| position.position)
                .collect::<Vec<_>>(),
        )) as ArrayRef,
    ];
    if write_snapshots {
        columns.push(Arc::new(Int64Array::from(
            positions
                .iter()
                .map(|position| position.begin_snapshot.0)
                .collect::<Vec<_>>(),
        )) as ArrayRef);
    }
    let batch = RecordBatch::try_new(Arc::clone(&schema), columns)?;

    let mut bytes = Cursor::new(Vec::new());
    {
        let mut writer = ArrowWriter::try_new(&mut bytes, schema, None)
            .map_err(|err| DataFusionError::External(Box::new(err)))?;
        writer
            .write(&batch)
            .map_err(|err| DataFusionError::External(Box::new(err)))?;
        writer
            .close()
            .map_err(|err| DataFusionError::External(Box::new(err)))?;
    }
    Ok(bytes.into_inner())
}

/// Encodes row positions as one `deletion-vector-v1` blob.
fn deletion_vector_bytes(positions: impl Iterator<Item = i64>) -> Result<Vec<u8>> {
    let mut by_high_bits: BTreeMap<i32, RoaringBitmap> = BTreeMap::new();
    for position in positions {
        if position < 0 {
            return Err(DataFusionError::Plan(format!(
                "DuckLake Puffin delete position cannot be negative: {position}"
            )));
        }
        let high_bits = (position >> 32) as i32;
        let low_bits = (position & 0xFFFF_FFFF) as u32;
        by_high_bits.entry(high_bits).or_default().insert(low_bits);
    }

    let mut payload = Vec::new();
    payload.extend_from_slice(b"\xD1\xD3\x39\x64");
    payload.extend_from_slice(&(by_high_bits.len() as u64).to_le_bytes());
    for (high_bits, bitmap) in by_high_bits {
        payload.extend_from_slice(&high_bits.to_le_bytes());
        bitmap
            .serialize_into(&mut payload)
            .map_err(|err| DataFusionError::External(Box::new(err)))?;
    }

    let crc = crc32fast::hash(&payload);
    let payload_len = u32::try_from(payload.len())
        .map_err(|_| DataFusionError::Execution("Puffin delete payload is too large".into()))?;
    let mut bytes = Vec::with_capacity(payload.len() + 8);
    bytes.extend_from_slice(&payload_len.to_be_bytes());
    bytes.extend_from_slice(&payload);
    bytes.extend_from_slice(&crc.to_be_bytes());
    Ok(bytes)
}

fn delete_file_field(name: &str, data_type: DataType, field_id: i64) -> Field {
    let mut metadata = HashMap::new();
    metadata.insert(PARQUET_FIELD_ID_META_KEY.to_string(), field_id.to_string());
    Field::new(name, data_type, true).with_metadata(metadata)
}

async fn write_parquet_bytes_from_session(
    state: &dyn Session,
    resolved_path: &ducklake_storage::ResolvedObjectStorePath,
    parquet_bytes: Vec<u8>,
) -> Result<()> {
    if resolved_path.is_local {
        let local_path = PathBuf::from(&resolved_path.object_path);
        if let Some(parent) = local_path.parent() {
            fs::create_dir_all(parent).map_err(DataFusionError::IoError)?;
        }
        return fs::write(local_path, parquet_bytes).map_err(DataFusionError::IoError);
    }

    let object_store_url = ObjectStoreUrl::parse(&resolved_path.object_store_url)?;
    let store = state.runtime_env().object_store(&object_store_url)?;
    store
        .put(
            &ObjectStorePath::from(resolved_path.object_path.clone()),
            PutPayload::from(parquet_bytes),
        )
        .await
        .map_err(|err| DataFusionError::External(Box::new(err)))?;
    Ok(())
}

async fn cleanup_written_paths_from_session(
    state: &dyn Session,
    paths: &[ducklake_storage::ResolvedObjectStorePath],
) {
    for path in paths.iter().rev() {
        if path.is_local {
            let _ = fs::remove_file(&path.object_path);
            continue;
        }
        let Ok(object_store_url) = ObjectStoreUrl::parse(&path.object_store_url) else {
            continue;
        };
        let Ok(store) = state.runtime_env().object_store(&object_store_url) else {
            continue;
        };
        let _ = store
            .delete(&ObjectStorePath::from(path.object_path.clone()))
            .await;
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrphanFile {
    pub path: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeAdjacentResult {
    pub schema_name: String,
    pub table_name: String,
    pub files_processed: usize,
    pub files_created: usize,
    pub snapshot: SnapshotId,
    pub operations: Vec<MaintenanceOperationResult>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FlushInlinedDataResult {
    pub schema_name: String,
    pub table_name: String,
    pub rows_flushed: i64,
    pub files_created: usize,
    pub snapshot: SnapshotId,
}

struct FlushInlinedPartitionGroup {
    batches: Vec<RecordBatch>,
    row_ids: Vec<i64>,
    snapshots: Vec<SnapshotId>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RewriteDataFilesResult {
    pub schema_name: String,
    pub table_name: String,
    pub files_processed: usize,
    pub files_created: usize,
    pub snapshot: SnapshotId,
    pub operations: Vec<MaintenanceOperationResult>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MaintenanceOperationResult {
    pub files_processed: usize,
    pub files_created: usize,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RewriteDataFilesOptions {
    pub delete_threshold: f64,
}

impl Default for RewriteDataFilesOptions {
    fn default() -> Self {
        Self {
            delete_threshold: 0.95,
        }
    }
}

impl RewriteDataFilesOptions {
    pub(crate) fn validate(self) -> Result<()> {
        if !self.delete_threshold.is_finite()
            || self.delete_threshold < 0.0
            || self.delete_threshold > 1.0
        {
            return Err(DataFusionError::Plan(
                "DuckLake rewrite-data-files delete_threshold must be between 0 and 1".into(),
            ));
        }
        Ok(())
    }
}

fn rewrite_data_files_effective_options(
    metadata: &ducklake_catalog::CatalogMetadata,
    plan: &TableScanPlan,
    options: RewriteDataFilesOptions,
) -> Result<RewriteDataFilesOptions> {
    if options.delete_threshold != RewriteDataFilesOptions::default().delete_threshold {
        options.validate()?;
        return Ok(options);
    }
    let Some(value) = scoped_metadata_value(
        metadata,
        "rewrite_delete_threshold",
        plan.schema_entry.schema_id.0,
        plan.table.table_id.0,
    ) else {
        options.validate()?;
        return Ok(options);
    };
    let delete_threshold = value.parse::<f64>().map_err(|_| {
        DataFusionError::Plan(format!(
            "DuckLake rewrite_delete_threshold metadata option must be between 0 and 1, got {value:?}"
        ))
    })?;
    let resolved = RewriteDataFilesOptions { delete_threshold };
    resolved.validate().map_err(|_| {
        DataFusionError::Plan(format!(
            "DuckLake rewrite_delete_threshold metadata option must be between 0 and 1, got {value:?}"
        ))
    })?;
    Ok(resolved)
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MergeAdjacentOptions {
    pub target_file_size_bytes: Option<i64>,
    pub min_file_size_bytes: Option<i64>,
    pub max_file_size_bytes: Option<i64>,
    pub max_compacted_files: Option<usize>,
}

impl MergeAdjacentOptions {
    pub(crate) fn validate(self) -> Result<()> {
        if let Some(target) = self.target_file_size_bytes
            && target <= 0
        {
            return Err(DataFusionError::Plan(
                "DuckLake merge-adjacent target_file_size_bytes must be greater than zero".into(),
            ));
        }
        if let Some(min) = self.min_file_size_bytes
            && min < 0
        {
            return Err(DataFusionError::Plan(
                "DuckLake merge-adjacent min_file_size_bytes must be non-negative".into(),
            ));
        }
        if let Some(max) = self.max_file_size_bytes
            && max <= 0
        {
            return Err(DataFusionError::Plan(
                "DuckLake merge-adjacent max_file_size_bytes must be greater than zero".into(),
            ));
        }
        if let (Some(min), Some(max)) = (self.min_file_size_bytes, self.max_file_size_bytes)
            && min >= max
        {
            return Err(DataFusionError::Plan(
                "DuckLake merge-adjacent min_file_size_bytes must be less than max_file_size_bytes"
                    .into(),
            ));
        }
        if matches!(self.max_compacted_files, Some(0)) {
            return Err(DataFusionError::Plan(
                "DuckLake merge-adjacent max_compacted_files must be greater than zero".into(),
            ));
        }
        Ok(())
    }

    fn max_candidate_file_size(self) -> Option<i64> {
        self.max_file_size_bytes.or(self.target_file_size_bytes)
    }

    fn compaction_group_limit(self) -> usize {
        self.max_compacted_files.unwrap_or(usize::MAX)
    }
}

fn merge_adjacent_effective_options(
    state: &dyn Session,
    metadata: &ducklake_catalog::CatalogMetadata,
    plan: &TableScanPlan,
    options: MergeAdjacentOptions,
) -> Result<MergeAdjacentOptions> {
    if options.target_file_size_bytes.is_some() {
        return Ok(options);
    }
    let target_file_size_bytes = ducklake_session_target_file_size_bytes(state.config_options())?
        .or(scoped_target_file_size_bytes(metadata, plan)?)
        .unwrap_or(DEFAULT_APPEND_TARGET_FILE_SIZE_BYTES);
    let target_file_size_bytes = i64::try_from(target_file_size_bytes).map_err(|_| {
        DataFusionError::Execution("DuckLake target_file_size is out of range".into())
    })?;
    Ok(MergeAdjacentOptions {
        target_file_size_bytes: Some(target_file_size_bytes),
        ..options
    })
}

fn metadata_auto_compact_enabled(
    metadata: &ducklake_catalog::CatalogMetadata,
    schema_id: i64,
    table_id: i64,
) -> bool {
    scoped_metadata_value(metadata, "auto_compact", schema_id, table_id)
        .map(metadata_bool_value)
        .unwrap_or(true)
}

pub async fn flush_inlined_data<B>(
    state: &dyn Session,
    backend: &B,
    schema_name: &str,
    table_name: &str,
) -> Result<Option<FlushInlinedDataResult>>
where
    B: CatalogBackend + ?Sized,
{
    let conflict_plan = ConflictPlan::from_config("flush-inlined-data", state.config_options())?;
    retry_conflicting_commit(conflict_plan, || async {
        flush_inlined_data_once(state, backend, schema_name, table_name, conflict_plan).await
    })
    .await
}

pub async fn flush_inlined_data_for_catalog<B>(
    state: &dyn Session,
    backend: &B,
    schema_name: Option<&str>,
    table_name: Option<&str>,
) -> Result<Vec<FlushInlinedDataResult>>
where
    B: CatalogBackend + ?Sized,
{
    let metadata = backend.metadata().await.map_err(to_df_err)?;
    let snapshots = backend.snapshots().await.map_err(to_df_err)?;
    let latest = snapshots
        .iter()
        .map(|snapshot| snapshot.snapshot_id)
        .max_by_key(|snapshot| snapshot.0)
        .ok_or_else(|| DataFusionError::Plan("DuckLake catalog has no snapshots".into()))?;

    let schema_filter = schema_name.or_else(|| table_name.map(|_| "main"));
    let explicit_table = table_name.is_some();
    let schemas = backend.schemas_at(latest).await.map_err(to_df_err)?;
    let mut matched_schema = false;
    let mut matched_table = false;
    let mut results = Vec::new();

    for schema in schemas {
        if let Some(filter) = schema_filter
            && !schema.schema_name.eq_ignore_ascii_case(filter)
        {
            continue;
        }
        matched_schema = true;
        let tables = backend
            .tables_at(schema.schema_id, latest)
            .await
            .map_err(to_df_err)?;
        for table in tables {
            if let Some(filter) = table_name
                && !table.table_name.eq_ignore_ascii_case(filter)
            {
                continue;
            }
            matched_table = true;
            if !metadata_auto_compact_enabled(&metadata, schema.schema_id.0, table.table_id.0) {
                continue;
            }
            if let Some(result) =
                flush_inlined_data(state, backend, &schema.schema_name, &table.table_name).await?
            {
                results.push(result);
            }
        }
    }

    if let Some(filter) = schema_filter
        && !matched_schema
    {
        return Err(DataFusionError::Plan(format!(
            "DuckLake schema {} not found",
            filter
        )));
    }
    if explicit_table && !matched_table {
        let schema_name = schema_filter.unwrap_or("main");
        let table_name = table_name.expect("explicit_table checked");
        return Err(DataFusionError::Plan(format!(
            "DuckLake table {schema_name}.{table_name} not found"
        )));
    }

    Ok(results)
}

async fn flush_inlined_data_once<B>(
    state: &dyn Session,
    backend: &B,
    schema_name: &str,
    table_name: &str,
    conflict_plan: ConflictPlan,
) -> std::result::Result<Option<FlushInlinedDataResult>, CommitAttemptError>
where
    B: CatalogBackend + ?Sized,
{
    let metadata = backend.metadata().await.map_err(to_df_err)?;
    let plan = plan_table_scan(backend, schema_name, table_name, SnapshotSelector::Latest)
        .await
        .map_err(to_df_err)?;
    ensure_scan_plan_contained(state.config_options(), &plan)?;
    let has_inlined_file_deletions = plan
        .files
        .iter()
        .any(|file| !file.inlined_deletions.is_empty());
    if plan.inlined.is_empty() && !has_inlined_file_deletions {
        return Ok(None);
    }
    if metadata.data_path.is_empty() {
        return Err(DataFusionError::NotImplemented(
            "DuckLake flush-inlined-data requires DuckLake data_path".into(),
        )
        .into());
    }
    if !plan.inlined.is_empty() {
        ensure_parquet_data_write_supported_schema(&plan.schema, "flush-inlined-data")?;
    }
    let partition_values = if plan.inlined.is_empty() {
        None
    } else {
        AppendPartitionCollector::try_new(backend, &plan).await?
    };

    let snapshots = backend.snapshots().await.map_err(to_df_err)?;
    let snapshot = snapshots
        .iter()
        .find(|snapshot| snapshot.snapshot_id == plan.snapshot)
        .ok_or_else(|| DataFusionError::Plan(format!("snapshot {} not found", plan.snapshot.0)))?;
    let logical_schema = if plan.inlined.is_empty() {
        None
    } else {
        Some(arrow_schema_of(&plan.schema)?)
    };
    let write_sort = if let Some(logical_schema) = &logical_schema {
        let expr_planners = session_expr_planners(state);
        active_write_sort(
            DuckLakeWriteSortPlanner::Session {
                state,
                expr_planners: &expr_planners,
            },
            backend,
            &plan,
            logical_schema,
        )
        .await?
    } else {
        None
    };
    let mut append_files = Vec::new();
    let mut delete_files = Vec::new();
    let mut written_paths = Vec::new();
    let mut flushed_inlined_data = Vec::new();
    let mut flushed_inlined_file_deletions = Vec::new();
    let mut rows_flushed = 0_i64;

    for inlined in &plan.inlined {
        let logical_schema = logical_schema.as_ref().ok_or_else(|| {
            DataFusionError::Internal("DuckLake flush missing logical schema".into())
        })?;
        let batches = backend
            .inlined_data_with_metadata(&inlined.table, &inlined.schema, plan.snapshot)
            .await
            .map_err(CommitAttemptError::Storage)?;
        if batches.is_empty() {
            continue;
        }
        let physical = inlined_physical_schema(&inlined.schema);
        let remap =
            plan_file_remap(&plan.schema, &physical, is_valid_file_read_cast).map_err(|err| {
                DataFusionError::Plan(format!("DuckLake inlined schema remap: {err}"))
            })?;
        let mut groups: BTreeMap<Vec<Option<String>>, FlushInlinedPartitionGroup> = BTreeMap::new();

        for batch in batches {
            let row_ids = batch.row_ids.ok_or_else(|| {
                DataFusionError::NotImplemented(
                    "flush-inlined-data requires backend row-id metadata".into(),
                )
            })?;
            let begin_snapshots = batch.begin_snapshots.ok_or_else(|| {
                DataFusionError::NotImplemented(
                    "flush-inlined-data requires backend begin-snapshot metadata".into(),
                )
            })?;
            if row_ids.len() != batch.batch.num_rows()
                || begin_snapshots.len() != batch.batch.num_rows()
            {
                return Err(DataFusionError::Plan(
                    "DuckLake inlined metadata row count mismatch".into(),
                )
                .into());
            }
            let remapped = remap_batch_to_schema(
                &batch.batch,
                &plan.schema,
                logical_schema,
                &remap,
                &physical,
                &[],
            )?;
            if remapped.num_rows() == 0 {
                continue;
            }

            let mut rows_by_key: BTreeMap<Vec<Option<String>>, Vec<usize>> = BTreeMap::new();
            if let Some(partition_values) = &partition_values {
                for row in 0..remapped.num_rows() {
                    let key = partition_values.values_for_row(&remapped, row)?;
                    rows_by_key.entry(key).or_default().push(row);
                }
            } else {
                rows_by_key.insert(Vec::new(), (0..remapped.num_rows()).collect());
            }

            for (key, rows) in rows_by_key {
                let filtered = if rows.len() == remapped.num_rows() {
                    remapped.clone()
                } else {
                    let mut mask = vec![false; remapped.num_rows()];
                    for row in &rows {
                        mask[*row] = true;
                    }
                    filter_record_batch(&remapped, &BooleanArray::from(mask))
                        .map_err(DataFusionError::from)?
                };
                let group = groups
                    .entry(key)
                    .or_insert_with(|| FlushInlinedPartitionGroup {
                        batches: Vec::new(),
                        row_ids: Vec::new(),
                        snapshots: Vec::new(),
                    });
                group.row_ids.extend(rows.iter().map(|row| row_ids[*row]));
                group
                    .snapshots
                    .extend(rows.iter().map(|row| begin_snapshots[*row]));
                group.batches.push(filtered);
            }
        }

        if groups.is_empty() {
            continue;
        }

        let mut table_row_ids = Vec::new();
        let mut table_rows_flushed = 0_i64;
        for (partition_key, group) in groups {
            let min_snapshot = group
                .snapshots
                .iter()
                .min_by_key(|snapshot| snapshot.0)
                .copied()
                .ok_or_else(|| {
                    DataFusionError::Internal("DuckLake flush produced no snapshot metadata".into())
                })?;
            let max_snapshot = group
                .snapshots
                .iter()
                .max_by_key(|snapshot| snapshot.0)
                .copied()
                .ok_or_else(|| {
                    DataFusionError::Internal("DuckLake flush produced no snapshot metadata".into())
                })?;
            let file_offset = i64::try_from(append_files.len()).map_err(|_| {
                DataFusionError::Execution("flush-inlined-data output file count overflow".into())
            })?;
            let data_file_id = DataFileId(snapshot.next_file_id + file_offset);
            let hive_path_prefix = append_hive_path_prefix_for_key(
                &metadata,
                &plan,
                partition_values.as_ref(),
                &partition_key,
            )?;
            let relative_path = conflict_plan.regenerated_append_file_path(
                &plan,
                data_file_id,
                hive_path_prefix.as_deref(),
            );
            let resolved_path = resolve_path(
                &relative_path,
                true,
                &metadata,
                &plan.table,
                &plan.schema_entry,
            );
            ensure_path_contained(state.config_options(), &metadata.data_path, &resolved_path)?;
            let resolved_write_path =
                resolve_object_store_path(&resolved_path).map_err(to_df_err)?;
            let mut pending = PendingAppendFile::new(
                plan.table.table_id,
                data_file_id,
                relative_path,
                resolved_write_path,
                logical_schema,
                &plan.schema,
                partition_values
                    .as_ref()
                    .map(AppendPartitionCollector::empty_for_file),
                PendingAppendMetadata {
                    begin_snapshot: Some(min_snapshot),
                    partial_max: (max_snapshot > min_snapshot).then_some(max_snapshot),
                    row_id_start: None,
                    write_snapshot_column: true,
                    write_row_id_column: true,
                    sort: write_sort.clone(),
                },
                &metadata,
            )?;

            let mut offset = 0_usize;
            for batch in &group.batches {
                let end = offset.checked_add(batch.num_rows()).ok_or_else(|| {
                    DataFusionError::Execution("flush-inlined-data row offset overflow".into())
                })?;
                let row_id_values =
                    Arc::new(Int64Array::from(group.row_ids[offset..end].to_vec())) as ArrayRef;
                let snapshot_values = Arc::new(Int64Array::from(
                    group.snapshots[offset..end]
                        .iter()
                        .map(|snapshot| snapshot.0)
                        .collect::<Vec<_>>(),
                )) as ArrayRef;
                pending.write_batch_with_internal_columns(
                    batch,
                    Some(snapshot_values),
                    Some(row_id_values),
                    None,
                )?;
                offset = end;
            }

            let staged = pending.finish(plan.table.table_id, plan.snapshot)?;
            let append_file = staged.to_append_file(staged.data_file_id, plan.snapshot);
            let resolved_write_path = staged.resolved_write_path.clone();
            if let Err(err) = write_staged_parquet_from_session(
                state,
                &resolved_write_path,
                staged.temp_path.as_ref(),
            )
            .await
            {
                conflict_plan
                    .cleanup_session_paths(state, &written_paths)
                    .await;
                return Err(err.into());
            }
            written_paths.push(resolved_write_path);
            table_rows_flushed = table_rows_flushed
                .checked_add(append_file.record_count)
                .ok_or_else(|| {
                    DataFusionError::Execution("flush-inlined-data row count overflow".into())
                })?;
            table_row_ids.extend(group.row_ids);
            append_files.push(append_file);
        }

        if table_rows_flushed == 0 {
            continue;
        }
        rows_flushed = rows_flushed
            .checked_add(table_rows_flushed)
            .ok_or_else(|| {
                DataFusionError::Execution("flush-inlined-data row count overflow".into())
            })?;
        flushed_inlined_data.push(FlushedInlinedDataCommit {
            table_name: inlined.table.table_name.clone(),
            row_ids: table_row_ids,
            rows_flushed: table_rows_flushed,
        });
    }

    for file in plan
        .files
        .iter()
        .filter(|file| !file.inlined_deletions.is_empty())
    {
        ensure_file_can_be_deleted(file)?;
        let inlined_rows = file
            .inlined_deletions
            .iter()
            .filter(|deletion| deletion.begin_snapshot.0 <= plan.snapshot.0)
            .map(|deletion| {
                if deletion.row_id < 0 {
                    return Err(DataFusionError::Plan(format!(
                        "DuckLake inlined delete for data file {} contains negative row position {}",
                        file.data.data_file_id.0, deletion.row_id
                    )));
                }
                Ok(FlushedInlinedFileDeletion {
                    data_file_id: file.data.data_file_id,
                    row_id: deletion.row_id,
                    begin_snapshot: deletion.begin_snapshot,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        if inlined_rows.is_empty() {
            continue;
        }

        let mut file_without_inlined = file.clone();
        file_without_inlined.inlined_deletions.clear();
        let existing_deleted =
            read_delete_positions(state.runtime_env(), &file_without_inlined, plan.snapshot)
                .await?;
        let mut merged = existing_deleted.into_iter().collect::<BTreeMap<_, _>>();
        for row in &inlined_rows {
            merged.entry(row.row_id).or_insert(row.begin_snapshot);
        }
        let delete_payload = merged
            .into_iter()
            .map(|(position, begin_snapshot)| DeletePosition {
                position,
                begin_snapshot,
            })
            .collect::<Vec<_>>();
        let min_snapshot = delete_payload
            .iter()
            .map(|position| position.begin_snapshot)
            .min_by_key(|snapshot| snapshot.0)
            .ok_or_else(|| {
                DataFusionError::Internal("DuckLake flush produced no delete positions".into())
            })?;
        let max_snapshot = delete_payload
            .iter()
            .map(|position| position.begin_snapshot)
            .max_by_key(|snapshot| snapshot.0)
            .ok_or_else(|| {
                DataFusionError::Internal("DuckLake flush produced no delete positions".into())
            })?;
        let file_offset = append_files
            .len()
            .checked_add(delete_files.len())
            .ok_or_else(|| {
                DataFusionError::Execution("flush-inlined-data output file count overflow".into())
            })
            .and_then(|count| {
                i64::try_from(count).map_err(|_| {
                    DataFusionError::Execution(
                        "flush-inlined-data output file count overflow".into(),
                    )
                })
            })?;
        let delete_file_id = DeleteFileId(snapshot.next_file_id + file_offset);
        // DuckLake 1.0 reads one deletion vector per file, so there the
        // deletes of several snapshots go into a Parquet delete file.
        let delete_format = match delete_write_format(file, &metadata, &plan) {
            DeleteFormat::Puffin if records_v1_1_metadata(&metadata) => DeleteFormat::Puffin,
            _ => DeleteFormat::Parquet,
        };
        let relative_path =
            conflict_plan.regenerated_delete_file_path(&plan, delete_file_id, &delete_format);
        let resolved_path = resolve_path(
            &relative_path,
            true,
            &metadata,
            &plan.table,
            &plan.schema_entry,
        );
        ensure_path_contained(state.config_options(), &metadata.data_path, &resolved_path)?;
        let resolved_write_path = resolve_object_store_path(&resolved_path).map_err(to_df_err)?;
        let delete_bytes =
            positional_delete_bytes(&file.data.path, &delete_payload, &delete_format, true)?;
        let file_size_bytes = i64::try_from(delete_bytes.len())
            .map_err(|_| DataFusionError::Execution("delete file size overflow".into()))?;
        let footer_size = delete_footer_size_bytes(&delete_bytes, &delete_format)?;
        let row_group_count = delete_row_group_count(
            &delete_bytes,
            &delete_format,
            records_v1_1_metadata(&metadata),
        )?;
        if let Err(err) =
            write_parquet_bytes_from_session(state, &resolved_write_path, delete_bytes).await
        {
            conflict_plan
                .cleanup_session_paths(state, &written_paths)
                .await;
            return Err(err.into());
        }
        written_paths.push(resolved_write_path);
        delete_files.push(DeleteFileCommit {
            table_id: plan.table.table_id,
            expected_snapshot: plan.snapshot,
            delete_file_id,
            begin_snapshot: Some(min_snapshot),
            data_file_id: file.data.data_file_id,
            path: relative_path,
            path_is_relative: true,
            format: delete_format,
            delete_count: i64::try_from(delete_payload.len()).map_err(|_| {
                DataFusionError::Execution("flush-inlined-data delete row count overflow".into())
            })?,
            rows_deleted: 0,
            file_size_bytes,
            footer_size,
            partial_max: Some(max_snapshot),
            overwritten_delete_file_id: file.delete.as_ref().map(|delete| delete.delete_file_id),
            row_group_count,
        });
        flushed_inlined_file_deletions
            .push(FlushedInlinedFileDeletionCommit { rows: inlined_rows });
    }

    if append_files.is_empty() && delete_files.is_empty() {
        return Ok(None);
    }

    let files_created = append_files.len();
    let commit = backend
        .commit_table_changes(TableChangeCommit {
            table_id: plan.table.table_id,
            expected_snapshot: plan.snapshot,
            append_files,
            delete_files,
            inlined_file_deletions: Vec::new(),
            inlined_data_appends: Vec::new(),
            inlined_data_deletions: Vec::new(),
            flushed_inlined_data,
            flushed_inlined_file_deletions,
            changes_made: format!("inline_flush:{}", plan.table.table_id.0),
            commit_message: "datafusion flush inlined data".into(),
        })
        .await;
    let snapshot = match commit {
        Ok(snapshot) => snapshot,
        Err(err) => {
            conflict_plan
                .cleanup_session_paths(state, &written_paths)
                .await;
            return Err(CommitAttemptError::Storage(err));
        }
    };

    if rows_flushed == 0 {
        Ok(None)
    } else {
        Ok(Some(FlushInlinedDataResult {
            schema_name: schema_name.to_string(),
            table_name: table_name.to_string(),
            rows_flushed,
            files_created,
            snapshot,
        }))
    }
}

pub async fn merge_adjacent_files<B>(
    state: &dyn Session,
    backend: &B,
    schema_name: &str,
    table_name: &str,
) -> Result<Option<MergeAdjacentResult>>
where
    B: CatalogBackend + ?Sized,
{
    merge_adjacent_files_with_options(
        state,
        backend,
        schema_name,
        table_name,
        MergeAdjacentOptions::default(),
    )
    .await
}

pub async fn merge_adjacent_files_for_catalog<B>(
    state: &dyn Session,
    backend: &B,
    schema_name: Option<&str>,
    table_name: Option<&str>,
    options: MergeAdjacentOptions,
) -> Result<Vec<MergeAdjacentResult>>
where
    B: CatalogBackend + ?Sized,
{
    options.validate()?;
    let metadata = backend.metadata().await.map_err(to_df_err)?;
    let snapshots = backend.snapshots().await.map_err(to_df_err)?;
    let latest = snapshots
        .iter()
        .map(|snapshot| snapshot.snapshot_id)
        .max_by_key(|snapshot| snapshot.0)
        .ok_or_else(|| DataFusionError::Plan("DuckLake catalog has no snapshots".into()))?;

    let schema_filter = schema_name.or_else(|| table_name.map(|_| "main"));
    let explicit_table = table_name.is_some();
    let schemas = backend.schemas_at(latest).await.map_err(to_df_err)?;
    let mut matched_schema = false;
    let mut matched_table = false;
    let mut results = Vec::new();

    for schema in schemas {
        if let Some(filter) = schema_filter
            && !schema.schema_name.eq_ignore_ascii_case(filter)
        {
            continue;
        }
        matched_schema = true;
        let tables = backend
            .tables_at(schema.schema_id, latest)
            .await
            .map_err(to_df_err)?;
        for table in tables {
            if let Some(filter) = table_name
                && !table.table_name.eq_ignore_ascii_case(filter)
            {
                continue;
            }
            matched_table = true;
            if !explicit_table
                && !metadata_auto_compact_enabled(&metadata, schema.schema_id.0, table.table_id.0)
            {
                continue;
            }
            if let Some(result) = merge_adjacent_files_with_options(
                state,
                backend,
                &schema.schema_name,
                &table.table_name,
                options,
            )
            .await?
            {
                results.push(result);
            }
        }
    }

    if let Some(filter) = schema_filter
        && !matched_schema
    {
        return Err(DataFusionError::Plan(format!(
            "DuckLake schema {} not found",
            filter
        )));
    }
    if explicit_table && !matched_table {
        let schema_name = schema_filter.unwrap_or("main");
        let table_name = table_name.expect("explicit_table checked");
        return Err(DataFusionError::Plan(format!(
            "DuckLake table {schema_name}.{table_name} not found"
        )));
    }

    Ok(results)
}

pub async fn merge_adjacent_files_with_options<B>(
    state: &dyn Session,
    backend: &B,
    schema_name: &str,
    table_name: &str,
    options: MergeAdjacentOptions,
) -> Result<Option<MergeAdjacentResult>>
where
    B: CatalogBackend + ?Sized,
{
    options.validate()?;
    let cleanup_plan = MaintenanceCleanupPlan::non_retrying("merge-adjacent");
    let metadata = backend.metadata().await.map_err(to_df_err)?;
    if metadata.data_path.is_empty() {
        return Err(DataFusionError::NotImplemented(
            "DuckLake merge-adjacent compaction requires DuckLake data_path".into(),
        ));
    }
    let plan = plan_table_scan(backend, schema_name, table_name, SnapshotSelector::Latest)
        .await
        .map_err(to_df_err)?;
    if !metadata_auto_compact_enabled(
        &metadata,
        plan.schema_entry.schema_id.0,
        plan.table.table_id.0,
    ) {
        return Ok(None);
    }
    ensure_scan_plan_contained(state.config_options(), &plan)?;
    ensure_parquet_data_write_supported_schema(&plan.schema, "merge-adjacent compaction")?;
    let snapshots = backend.snapshots().await.map_err(to_df_err)?;
    let snapshot = snapshots
        .iter()
        .find(|snapshot| snapshot.snapshot_id == plan.snapshot)
        .ok_or_else(|| DataFusionError::Plan(format!("snapshot {} not found", plan.snapshot.0)))?;

    let partition_values = AppendPartitionCollector::try_new(backend, &plan).await?;

    let options = merge_adjacent_effective_options(state, &metadata, &plan, options)?;
    let files = merge_adjacent_source_files(&plan, &snapshots)?;
    let schema_versions = merge_adjacent_schema_versions(backend, plan.table.table_id).await?;
    let schema_versions = if records_v1_1_metadata(&metadata) {
        merge_schema_versions_into_latest(backend, &plan, schema_versions).await?
    } else {
        // A DuckLake 1.0 catalog never merges files across schema versions.
        schema_versions
    };
    let file_groups = merge_adjacent_source_file_groups(
        &plan,
        &files,
        partition_values.is_some(),
        options,
        &schema_versions,
    )?;
    if file_groups.is_empty() {
        return Ok(None);
    }
    let file_groups =
        merge_adjacent_supported_file_groups(&file_groups, &snapshots, plan.snapshot)?;

    let mut source_data_file_ids = Vec::new();
    let mut append_files = Vec::with_capacity(file_groups.len());
    let mut written_paths = Vec::with_capacity(file_groups.len());
    let mut operations = Vec::with_capacity(file_groups.len());
    let mut files_processed = 0_usize;
    let scan_partition_values_by_file = partition_values_by_file(&plan.partition_values);
    let no_partition_values = Vec::new();
    for files in &file_groups {
        if files.iter().all(|file| file.data.record_count == 0) {
            source_data_file_ids.extend(files.iter().map(|file| file.data.data_file_id));
            files_processed += files.len();
            operations.push(MaintenanceOperationResult {
                files_processed: files.len(),
                files_created: 0,
            });
            continue;
        }
        let append_metadata = merge_adjacent_append_metadata(files, &snapshots, plan.snapshot)?;
        let write_schema =
            merge_adjacent_group_write_schema(backend, &plan, files, &schema_versions).await?;
        ensure_parquet_data_write_supported_schema(&write_schema, "merge-adjacent compaction")?;
        let logical_schema = arrow_schema_of(&write_schema)?;
        let sort_schema = arrow_schema_of(&plan.schema)?;
        let expr_planners = session_expr_planners(state);
        let write_sort = active_write_sort(
            DuckLakeWriteSortPlanner::Session {
                state,
                expr_planners: &expr_planners,
            },
            backend,
            &plan,
            &sort_schema,
        )
        .await?;

        let file_offset = i64::try_from(append_files.len())
            .map_err(|_| DataFusionError::Execution("compaction file count overflow".into()))?;
        let compacted_file_id = DataFileId(snapshot.next_file_id + file_offset);
        let hive_path_prefix = append_hive_path_prefix_for_file_group(
            &metadata,
            &plan,
            partition_values.as_ref(),
            &scan_partition_values_by_file,
            files,
        )?;
        let relative_path =
            append_file_relative_path(&plan, compacted_file_id, hive_path_prefix.as_deref());
        let resolved_path = resolve_path(
            &relative_path,
            true,
            &metadata,
            &plan.table,
            &plan.schema_entry,
        );
        ensure_path_contained(state.config_options(), &metadata.data_path, &resolved_path)?;
        let resolved_write_path = resolve_object_store_path(&resolved_path).map_err(to_df_err)?;
        let mut pending = PendingAppendFile::new(
            plan.table.table_id,
            compacted_file_id,
            relative_path,
            resolved_write_path,
            &logical_schema,
            &write_schema,
            partition_values
                .as_ref()
                .map(AppendPartitionCollector::empty_for_file),
            PendingAppendMetadata {
                sort: write_sort,
                ..append_metadata
            },
            &metadata,
        )?;

        for file in files {
            let file_partition_values = scan_partition_values_by_file
                .get(&file.data.data_file_id)
                .map(Vec::as_slice)
                .unwrap_or(no_partition_values.as_slice());
            let physical = physical_schema_for_file_for_scan(state, file).await?;
            let remap = plan_file_remap(&write_schema, &physical, is_valid_file_read_cast)
                .map_err(DataFusionError::Plan)?;
            ensure_materialized_remap_supported(&write_schema, &remap, &physical)?;
            let batches = read_materialized_file_batches_with_snapshots(
                state.runtime_env(),
                file,
                &write_schema,
                &logical_schema,
                plan.snapshot,
                &remap,
                &physical,
                file_partition_values,
                append_metadata.write_row_id_column,
            )
            .await?;
            for entry in batches {
                let snapshot_values = append_metadata
                    .write_snapshot_column
                    .then_some(entry.snapshot_values)
                    .flatten();
                let row_id_values = append_metadata
                    .write_row_id_column
                    .then_some(entry.row_id_values)
                    .flatten();
                pending.write_batch_with_internal_columns(
                    &entry.batch,
                    snapshot_values,
                    row_id_values,
                    None,
                )?;
            }
        }

        if pending.row_count == 0 {
            source_data_file_ids.extend(files.iter().map(|file| file.data.data_file_id));
            files_processed += files.len();
            operations.push(MaintenanceOperationResult {
                files_processed: files.len(),
                files_created: 0,
            });
            continue;
        }

        let staged = pending.finish(plan.table.table_id, plan.snapshot)?;
        let append_file = staged.to_append_file(staged.data_file_id, plan.snapshot);
        let resolved_write_path = staged.resolved_write_path.clone();
        if let Err(err) = write_staged_parquet_from_session(
            state,
            &resolved_write_path,
            staged.temp_path.as_ref(),
        )
        .await
        {
            cleanup_plan
                .cleanup_session_paths(state, &written_paths)
                .await;
            return Err(err);
        }
        source_data_file_ids.extend(files.iter().map(|file| file.data.data_file_id));
        files_processed += files.len();
        operations.push(MaintenanceOperationResult {
            files_processed: files.len(),
            files_created: 1,
        });
        written_paths.push(resolved_write_path);
        append_files.push(append_file);
    }

    if source_data_file_ids.is_empty() {
        return Ok(None);
    }

    let files_created = append_files.len();
    let commit_result = backend
        .commit_merge_adjacent_compaction(MergeAdjacentCompactionCommit {
            table_id: plan.table.table_id,
            expected_snapshot: plan.snapshot,
            source_data_file_ids,
            compacted_files: append_files,
        })
        .await;
    let snapshot = match commit_result {
        Ok(snapshot) => snapshot,
        Err(err) => {
            cleanup_plan
                .cleanup_session_paths(state, &written_paths)
                .await;
            return Err(to_df_err(err));
        }
    };

    Ok(Some(MergeAdjacentResult {
        schema_name: schema_name.to_string(),
        table_name: table_name.to_string(),
        files_processed,
        files_created,
        snapshot,
        operations,
    }))
}

pub async fn rewrite_data_files<B>(
    state: &dyn Session,
    backend: &B,
    schema_name: &str,
    table_name: &str,
) -> Result<Option<RewriteDataFilesResult>>
where
    B: CatalogBackend + ?Sized,
{
    rewrite_data_files_with_options(
        state,
        backend,
        schema_name,
        table_name,
        RewriteDataFilesOptions::default(),
    )
    .await
}

pub async fn rewrite_data_files_for_catalog<B>(
    state: &dyn Session,
    backend: &B,
    schema_name: Option<&str>,
    table_name: Option<&str>,
    options: RewriteDataFilesOptions,
) -> Result<Vec<RewriteDataFilesResult>>
where
    B: CatalogBackend + ?Sized,
{
    options.validate()?;
    let metadata = backend.metadata().await.map_err(to_df_err)?;
    let snapshots = backend.snapshots().await.map_err(to_df_err)?;
    let latest = snapshots
        .iter()
        .map(|snapshot| snapshot.snapshot_id)
        .max_by_key(|snapshot| snapshot.0)
        .ok_or_else(|| DataFusionError::Plan("DuckLake catalog has no snapshots".into()))?;

    let schema_filter = schema_name.or_else(|| table_name.map(|_| "main"));
    let explicit_table = table_name.is_some();
    let schemas = backend.schemas_at(latest).await.map_err(to_df_err)?;
    let mut matched_schema = false;
    let mut matched_table = false;
    let mut results = Vec::new();

    for schema in schemas {
        if let Some(filter) = schema_filter
            && !schema.schema_name.eq_ignore_ascii_case(filter)
        {
            continue;
        }
        matched_schema = true;
        let tables = backend
            .tables_at(schema.schema_id, latest)
            .await
            .map_err(to_df_err)?;
        for table in tables {
            if let Some(filter) = table_name
                && !table.table_name.eq_ignore_ascii_case(filter)
            {
                continue;
            }
            matched_table = true;
            if !metadata_auto_compact_enabled(&metadata, schema.schema_id.0, table.table_id.0) {
                continue;
            }
            if let Some(result) = rewrite_data_files_with_options(
                state,
                backend,
                &schema.schema_name,
                &table.table_name,
                options,
            )
            .await?
            {
                results.push(result);
            }
        }
    }

    if let Some(filter) = schema_filter
        && !matched_schema
    {
        return Err(DataFusionError::Plan(format!(
            "DuckLake schema {} not found",
            filter
        )));
    }
    if explicit_table && !matched_table {
        let schema_name = schema_filter.unwrap_or("main");
        let table_name = table_name.expect("explicit_table checked");
        return Err(DataFusionError::Plan(format!(
            "DuckLake table {schema_name}.{table_name} not found"
        )));
    }

    Ok(results)
}

pub async fn rewrite_data_files_with_options<B>(
    state: &dyn Session,
    backend: &B,
    schema_name: &str,
    table_name: &str,
    options: RewriteDataFilesOptions,
) -> Result<Option<RewriteDataFilesResult>>
where
    B: CatalogBackend + ?Sized,
{
    options.validate()?;
    let cleanup_plan = MaintenanceCleanupPlan::non_retrying("rewrite-data-files");
    let metadata = backend.metadata().await.map_err(to_df_err)?;
    if metadata.data_path.is_empty() {
        return Err(DataFusionError::NotImplemented(
            "DuckLake rewrite-data-files requires DuckLake data_path".into(),
        ));
    }
    let plan = plan_table_scan(backend, schema_name, table_name, SnapshotSelector::Latest)
        .await
        .map_err(to_df_err)?;
    if !metadata_auto_compact_enabled(
        &metadata,
        plan.schema_entry.schema_id.0,
        plan.table.table_id.0,
    ) {
        return Ok(None);
    }
    ensure_scan_plan_contained(state.config_options(), &plan)?;
    ensure_parquet_data_write_supported_schema(&plan.schema, "rewrite-data-files")?;
    let options = rewrite_data_files_effective_options(&metadata, &plan, options)?;
    let snapshots = backend.snapshots().await.map_err(to_df_err)?;
    let snapshot = snapshots
        .iter()
        .find(|snapshot| snapshot.snapshot_id == plan.snapshot)
        .ok_or_else(|| DataFusionError::Plan(format!("snapshot {} not found", plan.snapshot.0)))?;
    let partition_values = AppendPartitionCollector::try_new(backend, &plan).await?;
    let logical_schema = arrow_schema_of(&plan.schema)?;
    let scan_partition_values_by_file = partition_values_by_file(&plan.partition_values);
    let no_partition_values = Vec::new();

    let mut candidate_files = Vec::new();
    for file in &plan.files {
        ensure_file_can_be_deleted(file)?;
        let deleted_positions =
            read_delete_positions(state.runtime_env(), file, plan.snapshot).await?;
        if deleted_positions.is_empty() || file.data.record_count <= 0 {
            continue;
        }
        let delete_ratio = deleted_positions.len() as f64 / file.data.record_count as f64;
        if delete_ratio < options.delete_threshold {
            continue;
        }
        candidate_files.push(file.clone());
    }

    if candidate_files.is_empty() {
        return Ok(None);
    }

    let schema_versions = merge_adjacent_schema_versions(backend, plan.table.table_id).await?;
    let file_groups = rewrite_data_file_groups(
        &plan,
        &candidate_files,
        partition_values.is_some(),
        &schema_versions,
    )?;
    let mut source_data_file_ids = Vec::new();
    let mut append_files = Vec::new();
    let mut written_paths = Vec::new();
    let mut operations = Vec::with_capacity(file_groups.len());
    for files in &file_groups {
        let file_offset = i64::try_from(append_files.len()).map_err(|_| {
            DataFusionError::Execution("rewrite-data-files output file count overflow".into())
        })?;
        let rewritten_file_id = DataFileId(snapshot.next_file_id + file_offset);
        let hive_path_prefix = append_hive_path_prefix_for_file_group(
            &metadata,
            &plan,
            partition_values.as_ref(),
            &scan_partition_values_by_file,
            files,
        )?;
        let relative_path =
            append_file_relative_path(&plan, rewritten_file_id, hive_path_prefix.as_deref());
        let resolved_path = resolve_path(
            &relative_path,
            true,
            &metadata,
            &plan.table,
            &plan.schema_entry,
        );
        ensure_path_contained(state.config_options(), &metadata.data_path, &resolved_path)?;
        let resolved_write_path = resolve_object_store_path(&resolved_path).map_err(to_df_err)?;
        let mut pending = PendingAppendFile::new(
            plan.table.table_id,
            rewritten_file_id,
            relative_path,
            resolved_write_path,
            &logical_schema,
            &plan.schema,
            partition_values
                .as_ref()
                .map(AppendPartitionCollector::empty_for_file),
            PendingAppendMetadata {
                begin_snapshot: None,
                partial_max: None,
                row_id_start: None,
                write_snapshot_column: false,
                write_row_id_column: true,
                sort: None,
            },
            &metadata,
        )?;
        for file in files {
            let file_partition_values = scan_partition_values_by_file
                .get(&file.data.data_file_id)
                .map(Vec::as_slice)
                .unwrap_or(no_partition_values.as_slice());
            let physical = physical_schema_for_file_for_scan(state, file).await?;
            let remap = plan_file_remap(&plan.schema, &physical, is_valid_file_read_cast)
                .map_err(DataFusionError::Plan)?;
            ensure_materialized_remap_supported(&plan.schema, &remap, &physical)?;
            let batches = read_materialized_file_batches_with_snapshots(
                state.runtime_env(),
                file,
                &plan.schema,
                &logical_schema,
                plan.snapshot,
                &remap,
                &physical,
                file_partition_values,
                true,
            )
            .await?;
            source_data_file_ids.push(file.data.data_file_id);
            for entry in batches {
                pending.write_batch_with_internal_columns(
                    &entry.batch,
                    None,
                    entry.row_id_values,
                    None,
                )?;
            }
        }
        if pending.row_count == 0 {
            operations.push(MaintenanceOperationResult {
                files_processed: files.len(),
                files_created: 0,
            });
            continue;
        }
        let staged = pending.finish(plan.table.table_id, plan.snapshot)?;
        let append_file = staged.to_append_file(staged.data_file_id, plan.snapshot);
        let resolved_write_path = staged.resolved_write_path.clone();
        if let Err(err) = write_staged_parquet_from_session(
            state,
            &resolved_write_path,
            staged.temp_path.as_ref(),
        )
        .await
        {
            cleanup_plan
                .cleanup_session_paths(state, &written_paths)
                .await;
            return Err(err);
        }
        operations.push(MaintenanceOperationResult {
            files_processed: files.len(),
            files_created: 1,
        });
        written_paths.push(resolved_write_path);
        append_files.push(append_file);
    }

    if source_data_file_ids.is_empty() {
        return Ok(None);
    }

    let files_created = append_files.len();
    let files_processed = source_data_file_ids.len();
    let snapshot = match backend
        .commit_rewrite_data_files(RewriteDataFilesCommit {
            table_id: plan.table.table_id,
            expected_snapshot: plan.snapshot,
            source_data_file_ids,
            rewritten_files: append_files,
        })
        .await
    {
        Ok(snapshot) => snapshot,
        Err(err) => {
            cleanup_plan
                .cleanup_session_paths(state, &written_paths)
                .await;
            return Err(to_df_err(err));
        }
    };

    Ok(Some(RewriteDataFilesResult {
        schema_name: schema_name.to_string(),
        table_name: table_name.to_string(),
        files_processed,
        files_created,
        snapshot,
        operations,
    }))
}

fn merge_adjacent_supported_file_groups(
    file_groups: &[Vec<ResolvedFile>],
    snapshots: &[ducklake_catalog::Snapshot],
    current_snapshot: SnapshotId,
) -> Result<Vec<Vec<ResolvedFile>>> {
    let mut supported = Vec::with_capacity(file_groups.len());
    for files in file_groups {
        if files.iter().all(|file| file.data.record_count == 0) {
            supported.push(files.clone());
            continue;
        }
        match merge_adjacent_append_metadata(files, snapshots, current_snapshot) {
            Ok(_) => supported.push(files.clone()),
            Err(DataFusionError::NotImplemented(message))
                if message.contains("retained delete history") =>
            {
                continue;
            }
            Err(err) => return Err(err),
        }
    }
    Ok(supported)
}

fn rewrite_data_file_groups(
    plan: &TableScanPlan,
    files: &[ResolvedFile],
    is_partitioned: bool,
    schema_versions: &[SchemaVersion],
) -> Result<Vec<Vec<ResolvedFile>>> {
    if !is_partitioned {
        return merge_adjacent_schema_groups(files, schema_versions);
    }

    let source_ids = files
        .iter()
        .map(|file| file.data.data_file_id)
        .collect::<HashSet<_>>();
    let mut values_by_file: HashMap<DataFileId, Vec<CompactionPartitionValue>> = HashMap::new();
    for value in &plan.partition_values {
        if source_ids.contains(&value.data_file_id) {
            values_by_file
                .entry(value.data_file_id)
                .or_default()
                .push(compaction_partition_value(value));
        }
    }

    let mut groups_by_partition: HashMap<
        (Vec<CompactionPartitionValue>, CompactionSchemaKey),
        Vec<ResolvedFile>,
    > = HashMap::new();
    for file in files {
        if file.data.partition_id.is_none() {
            return Err(DataFusionError::Plan(format!(
                "DuckLake rewrite-data-files source file {} is missing partition_id",
                file.data.data_file_id.0
            )));
        }
        let mut values = values_by_file
            .remove(&file.data.data_file_id)
            .unwrap_or_default();
        values.sort();
        if values.is_empty() {
            return Err(DataFusionError::NotImplemented(format!(
                "rewrite-data-files cannot rewrite partitioned source file {} because it has no recorded file partition values",
                file.data.data_file_id.0
            )));
        }
        let schema_key = compaction_file_schema_key(file, schema_versions)?;
        groups_by_partition
            .entry((values, schema_key))
            .or_default()
            .push(file.clone());
    }
    let mut groups = groups_by_partition.into_values().collect::<Vec<_>>();
    groups.sort_by_key(|group| {
        group[0]
            .data
            .file_order
            .unwrap_or(group[0].data.data_file_id.0)
    });
    Ok(groups)
}

fn merge_adjacent_append_metadata(
    files: &[ResolvedFile],
    snapshots: &[ducklake_catalog::Snapshot],
    current_snapshot: SnapshotId,
) -> Result<PendingAppendMetadata> {
    let begin_snapshot = earliest_replaced_snapshot(files, snapshots, current_snapshot);
    let (row_id_start, write_row_id_column) = compacted_row_id_metadata(files);
    let source_max_snapshot = files
        .iter()
        .map(|file| file.data.partial_max.unwrap_or(file.data.validity.begin))
        .max_by_key(|snapshot| snapshot.0)
        .unwrap_or(begin_snapshot);

    if source_max_snapshot <= begin_snapshot {
        return Ok(PendingAppendMetadata {
            begin_snapshot: Some(begin_snapshot),
            partial_max: None,
            row_id_start,
            write_snapshot_column: false,
            write_row_id_column,
            sort: None,
        });
    }

    if files
        .iter()
        .any(|file| file.delete.is_some() || !file.inlined_deletions.is_empty())
    {
        return Err(DataFusionError::NotImplemented(
            "merge-adjacent compaction with retained delete history requires rewrite-data-files support"
                .into(),
        ));
    }
    let source_min_snapshot = files
        .iter()
        .map(|file| file.data.validity.begin)
        .min_by_key(|snapshot| snapshot.0)
        .unwrap_or(begin_snapshot);

    Ok(PendingAppendMetadata {
        begin_snapshot: Some(source_min_snapshot),
        partial_max: Some(source_max_snapshot),
        row_id_start,
        write_snapshot_column: true,
        write_row_id_column,
        sort: None,
    })
}

async fn merge_adjacent_group_write_schema<B>(
    backend: &B,
    plan: &TableScanPlan,
    files: &[ResolvedFile],
    schema_versions: &[SchemaVersion],
) -> Result<TableSchema>
where
    B: CatalogBackend + ?Sized,
{
    // Files that merge into the latest schema are rewritten under it.
    if let Some(file) = files.first()
        && compaction_file_schema_key(file, schema_versions)? == [LATEST_SCHEMA_VERSION_KEY]
    {
        return Ok(plan.schema.clone());
    }
    let schema_snapshot = files
        .iter()
        .map(|file| file.data.validity.begin)
        .min_by_key(|snapshot| snapshot.0)
        .unwrap_or(plan.snapshot);
    if schema_snapshot == plan.snapshot {
        return Ok(plan.schema.clone());
    }
    let columns = backend
        .columns_at(plan.table.table_id, schema_snapshot)
        .await
        .map_err(to_df_err)?;
    ducklake_catalog::try_build_schema(&columns, schema_snapshot)
        .map_err(|err| DataFusionError::External(Box::new(err)))
}

fn compacted_row_id_metadata(files: &[ResolvedFile]) -> (Option<i64>, bool) {
    let row_id_start = compacted_row_id_start(files);
    let write_row_id_column = row_id_start.is_none();
    (row_id_start, write_row_id_column)
}

fn compacted_row_id_start(files: &[ResolvedFile]) -> Option<i64> {
    let mut expected_next = None;
    let mut first_start = None;
    for file in files {
        let row_id_start = file.data.row_id_start?;
        if let Some(expected_next) = expected_next
            && row_id_start != expected_next
        {
            return None;
        }
        first_start.get_or_insert(row_id_start);
        expected_next = row_id_start.checked_add(file.data.record_count);
    }
    first_start
}

fn earliest_replaced_snapshot(
    files: &[ResolvedFile],
    snapshots: &[ducklake_catalog::Snapshot],
    current_snapshot: SnapshotId,
) -> SnapshotId {
    snapshots
        .iter()
        .filter(|snapshot| snapshot.snapshot_id.0 <= current_snapshot.0)
        .filter(|snapshot| {
            files
                .iter()
                .any(|file| file.data.validity.visible_at(snapshot.snapshot_id))
        })
        .map(|snapshot| snapshot.snapshot_id)
        .min_by_key(|snapshot| snapshot.0)
        .unwrap_or(current_snapshot)
}

fn merge_adjacent_source_files(
    plan: &TableScanPlan,
    _snapshots: &[ducklake_catalog::Snapshot],
) -> Result<Vec<ResolvedFile>> {
    let mut files = Vec::new();
    for file in &plan.files {
        ensure_file_can_be_merged_adjacent(file)?;
        files.push(file.clone());
    }
    files.sort_by_key(|file| file.data.file_order.unwrap_or(file.data.data_file_id.0));
    Ok(files)
}

type CompactionPartitionValue = (i64, u8, u32, Option<String>);
type CompactionSchemaKey = Vec<i64>;

async fn merge_adjacent_schema_versions<B>(
    backend: &B,
    table: TableId,
) -> Result<Vec<SchemaVersion>>
where
    B: CatalogBackend + ?Sized,
{
    match backend.schema_versions(table).await {
        Ok(mut versions) => {
            versions.sort_by_key(|version| version.begin_snapshot.0);
            Ok(versions)
        }
        Err(err) if missing_optional_schema_versions_table_error(&err) => Ok(Vec::new()),
        Err(err) => Err(to_df_err(err)),
    }
}

/// Schema version given to every version whose files can be rewritten under
/// the latest schema, so that they fall into one compaction group.
const LATEST_SCHEMA_VERSION_KEY: i64 = i64::MAX;

/// Marks the schema versions whose files can be merged into the latest
/// schema: the latest version itself, and each older one whose fields all
/// still exist with the same name and type. Added columns do not prevent a
/// merge; a dropped, renamed or retyped one does.
async fn merge_schema_versions_into_latest<B>(
    backend: &B,
    plan: &TableScanPlan,
    mut schema_versions: Vec<SchemaVersion>,
) -> Result<Vec<SchemaVersion>>
where
    B: CatalogBackend + ?Sized,
{
    let latest = schema_version_at_snapshot(&schema_versions, plan.snapshot);
    for version in &mut schema_versions {
        if version.begin_snapshot.0 > plan.snapshot.0 {
            continue;
        }
        let preserved = if Some(version.schema_version) == latest {
            true
        } else {
            let columns = backend
                .columns_at(plan.table.table_id, version.begin_snapshot)
                .await
                .map_err(to_df_err)?;
            ducklake_catalog::try_build_schema(&columns, version.begin_snapshot)
                .is_ok_and(|schema| fields_preserved_in_schema(&schema.columns, &plan.schema))
        };
        if preserved {
            version.schema_version = LATEST_SCHEMA_VERSION_KEY;
        }
    }
    Ok(schema_versions)
}

fn fields_preserved_in_schema(older: &[SchemaField], latest: &TableSchema) -> bool {
    older.iter().all(|field| {
        latest.field(field.field_id).is_some_and(|current| {
            current.name == field.name && current.ducklake_type == field.ducklake_type
        }) && fields_preserved_in_schema(&field.children, latest)
    })
}

fn merge_adjacent_source_file_groups(
    plan: &TableScanPlan,
    files: &[ResolvedFile],
    is_partitioned: bool,
    options: MergeAdjacentOptions,
    schema_versions: &[SchemaVersion],
) -> Result<Vec<Vec<ResolvedFile>>> {
    let mut grouped = Vec::new();
    if !is_partitioned {
        let schema_groups = merge_adjacent_schema_groups(files, schema_versions)?;
        for group in schema_groups {
            add_merge_adjacent_compaction_groups(&mut grouped, &group, options)?;
            if grouped.len() >= options.compaction_group_limit() {
                break;
            }
        }
        return Ok(grouped);
    }

    let source_ids = files
        .iter()
        .map(|file| file.data.data_file_id)
        .collect::<HashSet<_>>();
    let mut values_by_file: HashMap<DataFileId, Vec<CompactionPartitionValue>> = HashMap::new();
    for value in &plan.partition_values {
        if source_ids.contains(&value.data_file_id) {
            values_by_file
                .entry(value.data_file_id)
                .or_default()
                .push(compaction_partition_value(value));
        }
    }

    let mut groups_by_partition: HashMap<
        (Vec<CompactionPartitionValue>, CompactionSchemaKey),
        Vec<ResolvedFile>,
    > = HashMap::new();
    for file in files {
        if file.data.partition_id.is_none() {
            return Err(DataFusionError::Plan(format!(
                "DuckLake merge-adjacent compaction source file {} is missing partition_id",
                file.data.data_file_id.0
            )));
        }
        let mut values = values_by_file
            .remove(&file.data.data_file_id)
            .unwrap_or_default();
        values.sort();
        if values.is_empty() {
            return Err(DataFusionError::NotImplemented(format!(
                "merge-adjacent compaction cannot compact partitioned source file {} because it has no recorded file partition values",
                file.data.data_file_id.0
            )));
        }
        let schema_key = compaction_file_schema_key(file, schema_versions)?;
        groups_by_partition
            .entry((values, schema_key))
            .or_default()
            .push(file.clone());
    }
    let mut partition_groups = groups_by_partition.into_values().collect::<Vec<_>>();
    partition_groups.sort_by_key(|group| {
        group[0]
            .data
            .file_order
            .unwrap_or(group[0].data.data_file_id.0)
    });
    for group in partition_groups {
        if grouped.len() >= options.compaction_group_limit() {
            break;
        }
        add_merge_adjacent_compaction_groups(&mut grouped, &group, options)?;
    }
    Ok(grouped)
}

fn merge_adjacent_schema_groups(
    files: &[ResolvedFile],
    schema_versions: &[SchemaVersion],
) -> Result<Vec<Vec<ResolvedFile>>> {
    let mut groups = Vec::new();
    let mut current_key: Option<CompactionSchemaKey> = None;
    let mut current_group = Vec::new();
    for file in files {
        let key = compaction_file_schema_key(file, schema_versions)?;
        if current_key
            .as_ref()
            .is_some_and(|existing| existing != &key)
        {
            groups.push(std::mem::take(&mut current_group));
        }
        current_key = Some(key);
        current_group.push(file.clone());
    }
    if !current_group.is_empty() {
        groups.push(current_group);
    }
    Ok(groups)
}

fn compaction_file_schema_key(
    file: &ResolvedFile,
    schema_versions: &[SchemaVersion],
) -> Result<CompactionSchemaKey> {
    if schema_versions.is_empty() {
        return Ok(vec![0]);
    }
    let begin = file.data.validity.begin;
    let begin_version = schema_version_at_snapshot(schema_versions, begin).ok_or_else(|| {
        DataFusionError::Plan(format!(
            "DuckLake compaction source file {} begins at snapshot {}, before any schema version row",
            file.data.data_file_id.0, begin.0
        ))
    })?;
    Ok(vec![begin_version])
}

fn schema_version_at_snapshot(
    schema_versions: &[SchemaVersion],
    snapshot: SnapshotId,
) -> Option<i64> {
    schema_versions
        .iter()
        .filter(|version| version.begin_snapshot.0 <= snapshot.0)
        .max_by_key(|version| version.begin_snapshot.0)
        .map(|version| version.schema_version)
}

fn add_merge_adjacent_compaction_groups(
    out: &mut Vec<Vec<ResolvedFile>>,
    files: &[ResolvedFile],
    options: MergeAdjacentOptions,
) -> Result<()> {
    if out.len() >= options.compaction_group_limit() {
        return Ok(());
    }
    let candidates = files
        .iter()
        .filter(|file| merge_adjacent_file_matches_size_options(file, options))
        .cloned()
        .collect::<Vec<_>>();
    if candidates.len() < 2 {
        return Ok(());
    }

    let Some(target_file_size) = options.target_file_size_bytes else {
        out.push(candidates);
        return Ok(());
    };

    let mut start_idx = 0;
    while start_idx < candidates.len() && out.len() < options.compaction_group_limit() {
        let mut current_file_size = 0_i64;
        let mut end_idx = start_idx;
        while end_idx < candidates.len() {
            if current_file_size >= target_file_size {
                break;
            }
            let file_size = candidates[end_idx].data.file_size_bytes;
            if file_size >= target_file_size {
                break;
            }
            current_file_size = current_file_size.checked_add(file_size).ok_or_else(|| {
                DataFusionError::Execution("DuckLake compaction file size overflow".into())
            })?;
            end_idx += 1;
        }

        if end_idx == start_idx {
            start_idx += 1;
            continue;
        }
        if end_idx - start_idx >= 2 {
            out.push(candidates[start_idx..end_idx].to_vec());
        }
        start_idx = end_idx;
    }
    Ok(())
}

fn merge_adjacent_file_matches_size_options(
    file: &ResolvedFile,
    options: MergeAdjacentOptions,
) -> bool {
    let file_size = file.data.file_size_bytes;
    if file_size < 0 {
        return false;
    }
    if let Some(min) = options.min_file_size_bytes
        && file_size < min
    {
        return false;
    }
    if let Some(max) = options.max_candidate_file_size()
        && file_size >= max
    {
        return false;
    }
    true
}

fn compaction_partition_value(value: &ResolvedFilePartitionValue) -> CompactionPartitionValue {
    let (transform_kind, bucket_count) = partition_transform_sort_key(&value.transform);
    (
        value.column_id.0,
        transform_kind,
        bucket_count,
        value.partition_value.clone(),
    )
}

fn partition_transform_sort_key(transform: &PartitionTransform) -> (u8, u32) {
    match transform {
        PartitionTransform::Identity => (0, 0),
        PartitionTransform::Bucket(bucket_count) => (1, *bucket_count),
        PartitionTransform::Year => (2, 0),
        PartitionTransform::Month => (3, 0),
        PartitionTransform::Day => (4, 0),
        PartitionTransform::Hour => (5, 0),
        PartitionTransform::EpochYear => (6, 0),
        PartitionTransform::EpochMonth => (7, 0),
        PartitionTransform::EpochDay => (8, 0),
        PartitionTransform::EpochHour => (9, 0),
    }
}

fn ensure_file_can_be_merged_adjacent(file: &ResolvedFile) -> Result<()> {
    if !file.data.file_format.eq_ignore_ascii_case("parquet") {
        return Err(DataFusionError::NotImplemented(format!(
            "merge-adjacent compaction does not support DuckLake data file format {}",
            file.data.file_format
        )));
    }
    Ok(())
}

enum ScheduledCleanupTarget {
    Local(PathBuf),
    ObjectStore {
        store: Arc<dyn ObjectStore>,
        path: ObjectStorePath,
    },
}

pub async fn cleanup_old_files<B>(
    state: &dyn Session,
    backend: &B,
    options: CleanupOldFilesOptions,
) -> Result<Vec<CleanupFile>>
where
    B: CatalogBackend + ?Sized,
{
    let options = cleanup_old_files_effective_options(backend, options).await?;
    options.validate().map_err(to_df_err)?;
    let selected = backend
        .cleanup_old_files(CleanupOldFilesOptions {
            dry_run: true,
            ..options
        })
        .await
        .map_err(to_df_err)?;
    if options.dry_run || selected.is_empty() {
        return Ok(selected);
    }

    let targets = selected
        .iter()
        .map(|file| scheduled_cleanup_target(state, &file.path))
        .collect::<Result<Vec<_>>>()?;
    for (file, target) in selected.iter().zip(targets) {
        delete_scheduled_cleanup_target(file, target).await?;
    }
    backend
        .remove_files_scheduled_for_deletion(
            selected.iter().map(|file| file.data_file_id).collect(),
        )
        .await
        .map_err(to_df_err)?;
    Ok(selected)
}

async fn cleanup_old_files_effective_options<B>(
    backend: &B,
    options: CleanupOldFilesOptions,
) -> Result<CleanupOldFilesOptions>
where
    B: CatalogBackend + ?Sized,
{
    if options.cleanup_all || options.older_than_micros.is_some() {
        options.validate().map_err(to_df_err)?;
        return Ok(options);
    }
    let metadata = backend.metadata().await.map_err(to_df_err)?;
    let value = global_metadata_value(&metadata, "delete_older_than")
        .unwrap_or(DEFAULT_DELETE_OLDER_THAN_INTERVAL);
    if value.trim().is_empty() {
        options.validate().map_err(to_df_err)?;
        return Ok(options);
    }
    let resolved = CleanupOldFilesOptions {
        older_than_micros: Some(maintenance_cutoff_micros(value, "delete_older_than")?),
        ..options
    };
    resolved.validate().map_err(to_df_err)?;
    Ok(resolved)
}

pub async fn expire_snapshots<B>(
    backend: &B,
    options: ducklake_storage::ExpireSnapshotsOptions,
) -> Result<Vec<ducklake_catalog::Snapshot>>
where
    B: CatalogBackend + ?Sized,
{
    let options = expire_snapshots_effective_options(backend, options).await?;
    options.validate().map_err(to_df_err)?;
    backend.expire_snapshots(options).await.map_err(to_df_err)
}

async fn expire_snapshots_effective_options<B>(
    backend: &B,
    options: ducklake_storage::ExpireSnapshotsOptions,
) -> Result<ducklake_storage::ExpireSnapshotsOptions>
where
    B: CatalogBackend + ?Sized,
{
    if !options.versions.is_empty() || options.older_than_micros.is_some() {
        options.validate().map_err(to_df_err)?;
        return Ok(options);
    }
    let metadata = backend.metadata().await.map_err(to_df_err)?;
    let Some(value) = global_metadata_value(&metadata, "expire_older_than") else {
        options.validate().map_err(to_df_err)?;
        return Ok(options);
    };
    let resolved = ducklake_storage::ExpireSnapshotsOptions {
        older_than_micros: Some(maintenance_cutoff_micros(value, "expire_older_than")?),
        ..options
    };
    resolved.validate().map_err(to_df_err)?;
    Ok(resolved)
}

fn global_metadata_value<'a>(
    metadata: &'a ducklake_catalog::CatalogMetadata,
    key: &str,
) -> Option<&'a str> {
    metadata
        .raw
        .iter()
        .find(|entry| entry.key == key && entry.scope.is_none())
        .map(|entry| entry.value.as_str())
}

fn maintenance_cutoff_micros(raw: &str, option: &str) -> Result<i64> {
    let now = system_time_micros(SystemTime::now())?;
    maintenance_cutoff_micros_from_now(now, raw, option)
}

fn maintenance_cutoff_micros_from_now(now_micros: i64, raw: &str, option: &str) -> Result<i64> {
    let interval = parse_maintenance_interval(raw, option)?;
    let month_adjusted = subtract_calendar_months(now_micros, interval.months, raw, option)?;
    let fixed_micros =
        i64::try_from(interval.micros).map_err(|_| interval_range_error(raw, option))?;
    month_adjusted
        .checked_sub(fixed_micros)
        .ok_or_else(|| interval_range_error(raw, option))
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct MaintenanceInterval {
    months: i128,
    micros: i128,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct IntervalAmount {
    whole: i128,
    fraction_micros: i128,
    negative: bool,
}

impl IntervalAmount {
    fn is_negative_value(self) -> bool {
        self.negative && (self.whole != 0 || self.fraction_micros != 0)
    }
}

fn parse_maintenance_interval(raw: &str, option: &str) -> Result<MaintenanceInterval> {
    let raw = raw.trim().trim_matches('\'');
    let tokens = raw.split_whitespace().collect::<Vec<_>>();
    if tokens.is_empty() {
        return Err(DataFusionError::Plan(format!(
            "DuckLake {option} interval must not be empty"
        )));
    }

    let mut interval = MaintenanceInterval::default();
    let mut idx = 0;
    while idx < tokens.len() {
        let token = tokens[idx].trim_matches(',');
        if token.contains(':') {
            interval.micros = checked_interval_add_micros(
                interval.micros,
                parse_interval_clock_micros(token, raw, option)?,
                raw,
                option,
            )?;
            idx += 1;
            continue;
        }

        if let Some((amount_token, unit)) = split_compact_interval_token(token) {
            let amount = parse_interval_amount(amount_token, raw, option)?;
            add_maintenance_interval_unit(&mut interval, amount, unit, raw, option)?;
            idx += 1;
            continue;
        }

        let amount = parse_interval_amount(token, raw, option)?;
        let Some(unit) = tokens.get(idx + 1) else {
            return Err(interval_decode_error(raw, option));
        };
        add_maintenance_interval_unit(&mut interval, amount, unit, raw, option)?;
        idx += 2;
    }

    Ok(interval)
}

fn split_compact_interval_token(token: &str) -> Option<(&str, &str)> {
    let bytes = token.as_bytes();
    if bytes.is_empty() {
        return None;
    }
    let mut idx = usize::from(bytes[0] == b'-');
    let digit_start = idx;
    while idx < bytes.len() && bytes[idx].is_ascii_digit() {
        idx += 1;
    }
    if idx == digit_start {
        return None;
    }
    if idx < bytes.len() && bytes[idx] == b'.' {
        idx += 1;
        while idx < bytes.len() && bytes[idx].is_ascii_digit() {
            idx += 1;
        }
    }
    if idx == bytes.len() || !bytes[idx..].iter().all(u8::is_ascii_alphabetic) {
        return None;
    }
    Some((&token[..idx], &token[idx..]))
}

fn parse_interval_amount(raw_token: &str, raw: &str, option: &str) -> Result<IntervalAmount> {
    let token = raw_token.trim_matches(',');
    let bytes = token.as_bytes();
    if bytes.is_empty() {
        return Err(interval_decode_error(raw, option));
    }
    let negative = bytes[0] == b'-';
    let mut idx = usize::from(negative);
    let digit_start = idx;
    while idx < bytes.len() && bytes[idx].is_ascii_digit() {
        idx += 1;
    }
    if idx == digit_start {
        return Err(interval_decode_error(raw, option));
    }
    let whole = token[digit_start..idx]
        .parse::<i128>()
        .map_err(|_| interval_decode_error(raw, option))?;
    let mut fraction_micros = 0_i128;
    if idx < bytes.len() && bytes[idx] == b'.' {
        idx += 1;
        let fraction_start = idx;
        let mut multiplier = 100_000_i128;
        while idx < bytes.len() && bytes[idx].is_ascii_digit() {
            if multiplier > 0 {
                fraction_micros += i128::from(bytes[idx] - b'0') * multiplier;
                multiplier /= 10;
            }
            idx += 1;
        }
        if idx == fraction_start {
            return Err(interval_decode_error(raw, option));
        }
    }
    if idx != bytes.len() {
        return Err(interval_decode_error(raw, option));
    }
    Ok(IntervalAmount {
        whole,
        fraction_micros,
        negative,
    })
}

fn add_maintenance_interval_unit(
    interval: &mut MaintenanceInterval,
    amount: IntervalAmount,
    unit: &str,
    raw: &str,
    option: &str,
) -> Result<()> {
    if amount.is_negative_value() {
        return Err(DataFusionError::Plan(format!(
            "DuckLake {option} interval must be non-negative"
        )));
    }

    match unit.trim_matches(',').to_ascii_lowercase().as_str() {
        "millennium" | "millenium" | "millenniums" | "millennia" | "mil" | "mils" => {
            add_interval_months(interval, amount, 12_000, raw, option)
        }
        "century" | "centuries" | "cent" | "c" => {
            add_interval_months(interval, amount, 1_200, raw, option)
        }
        "decade" | "decades" | "dec" | "decs" => {
            add_interval_months(interval, amount, 120, raw, option)
        }
        "year" | "years" | "yr" | "yrs" | "y" => {
            add_interval_months(interval, amount, 12, raw, option)
        }
        "quarter" | "quarters" => add_interval_months(interval, amount, 3, raw, option),
        "month" | "months" | "mon" | "mons" => {
            add_interval_months(interval, amount, 1, raw, option)
        }
        "week" | "weeks" | "w" | "weekofyear" => {
            add_interval_micros(interval, amount, 7 * 24 * 60 * 60 * 1_000_000, raw, option)
        }
        "day" | "days" | "d" | "dayofmonth" => {
            add_interval_micros(interval, amount, 24 * 60 * 60 * 1_000_000, raw, option)
        }
        "hour" | "hours" | "hr" | "hrs" | "h" => {
            add_interval_micros(interval, amount, 60 * 60 * 1_000_000, raw, option)
        }
        "minute" | "minutes" | "min" | "mins" | "m" => {
            add_interval_micros(interval, amount, 60 * 1_000_000, raw, option)
        }
        "second" | "seconds" | "sec" | "secs" | "s" => {
            add_interval_micros(interval, amount, 1_000_000, raw, option)
        }
        "millisecond" | "milliseconds" | "msec" | "msecs" | "msecond" | "mseconds" | "ms" => {
            add_interval_micros(interval, amount, 1_000, raw, option)
        }
        "microsecond" | "microseconds" | "usec" | "usecs" | "usecond" | "useconds" | "us" => {
            let rounded_fraction = amount
                .fraction_micros
                .checked_mul(2)
                .ok_or_else(|| interval_range_error(raw, option))?
                / 1_000_000;
            interval.micros = checked_interval_add_micros(
                interval.micros,
                amount
                    .whole
                    .checked_add(rounded_fraction)
                    .ok_or_else(|| interval_range_error(raw, option))?,
                raw,
                option,
            )?;
            Ok(())
        }
        "nanosecond" | "nanoseconds" | "nsec" | "nsecs" | "ns" => {
            let rounded = amount
                .whole
                .checked_add(999)
                .ok_or_else(|| interval_range_error(raw, option))?
                / 1_000;
            interval.micros = checked_interval_add_micros(interval.micros, rounded, raw, option)?;
            Ok(())
        }
        _ => Err(interval_decode_error(raw, option)),
    }
}

fn add_interval_months(
    interval: &mut MaintenanceInterval,
    amount: IntervalAmount,
    months_per_unit: i128,
    raw: &str,
    option: &str,
) -> Result<()> {
    let whole_months = amount
        .whole
        .checked_mul(months_per_unit)
        .ok_or_else(|| interval_range_error(raw, option))?;
    let fraction_month_micros = amount
        .fraction_micros
        .checked_mul(months_per_unit)
        .ok_or_else(|| interval_range_error(raw, option))?;
    let fraction_whole_months = fraction_month_micros / 1_000_000;
    let fraction_remainder = fraction_month_micros % 1_000_000;
    interval.months = checked_interval_add_months(
        interval.months,
        whole_months
            .checked_add(fraction_whole_months)
            .ok_or_else(|| interval_range_error(raw, option))?,
        raw,
        option,
    )?;
    if fraction_remainder > 0 {
        let fractional_month_micros = interval_fraction_micros(
            fraction_remainder,
            30 * 24 * 60 * 60 * 1_000_000,
            raw,
            option,
        )?;
        interval.micros =
            checked_interval_add_micros(interval.micros, fractional_month_micros, raw, option)?;
    }
    Ok(())
}

fn add_interval_micros(
    interval: &mut MaintenanceInterval,
    amount: IntervalAmount,
    micros_per_unit: i128,
    raw: &str,
    option: &str,
) -> Result<()> {
    let whole_micros = interval_unit_micros(amount.whole, micros_per_unit)?;
    let fractional_micros =
        interval_fraction_micros(amount.fraction_micros, micros_per_unit, raw, option)?;
    interval.micros = checked_interval_add_micros(
        interval.micros,
        checked_interval_add_micros(whole_micros, fractional_micros, raw, option)?,
        raw,
        option,
    )?;
    Ok(())
}

fn interval_fraction_micros(
    fraction_micros: i128,
    micros_per_unit: i128,
    raw: &str,
    option: &str,
) -> Result<i128> {
    fraction_micros
        .checked_mul(micros_per_unit)
        .ok_or_else(|| interval_range_error(raw, option))
        .map(|value| value / 1_000_000)
}

fn interval_unit_micros(amount: i128, micros_per_unit: i128) -> Result<i128> {
    amount
        .checked_mul(micros_per_unit)
        .ok_or_else(|| DataFusionError::Execution("DuckLake interval is out of range".into()))
}

fn checked_interval_add_months(left: i128, right: i128, raw: &str, option: &str) -> Result<i128> {
    left.checked_add(right)
        .ok_or_else(|| interval_range_error(raw, option))
}

fn checked_interval_add_micros(left: i128, right: i128, raw: &str, option: &str) -> Result<i128> {
    left.checked_add(right).ok_or_else(|| {
        DataFusionError::Execution(format!(
            "DuckLake {option} interval {raw:?} is out of range"
        ))
    })
}

fn subtract_calendar_months(now_micros: i64, months: i128, raw: &str, option: &str) -> Result<i64> {
    if months == 0 {
        return Ok(now_micros);
    }
    if months < 0 {
        return Err(DataFusionError::Plan(format!(
            "DuckLake {option} interval must be non-negative"
        )));
    }
    let timestamp = timestamp_from_micros(now_micros, raw, option)?;
    let total_month = i128::from(timestamp.year())
        .checked_mul(12)
        .and_then(|value| value.checked_add(i128::from(timestamp.month0())))
        .and_then(|value| value.checked_sub(months))
        .ok_or_else(|| interval_range_error(raw, option))?;
    let year =
        i32::try_from(total_month.div_euclid(12)).map_err(|_| interval_range_error(raw, option))?;
    let month = u32::try_from(total_month.rem_euclid(12) + 1)
        .map_err(|_| interval_range_error(raw, option))?;
    let day = timestamp.day().min(last_day_of_month(year, month));
    let date = NaiveDate::from_ymd_opt(year, month, day)
        .ok_or_else(|| interval_range_error(raw, option))?;
    let naive = date
        .and_hms_micro_opt(
            timestamp.hour(),
            timestamp.minute(),
            timestamp.second(),
            timestamp.timestamp_subsec_micros(),
        )
        .ok_or_else(|| interval_range_error(raw, option))?;
    micros_from_timestamp(
        DateTime::<Utc>::from_naive_utc_and_offset(naive, Utc),
        raw,
        option,
    )
}

fn timestamp_from_micros(micros: i64, raw: &str, option: &str) -> Result<DateTime<Utc>> {
    let seconds = micros.div_euclid(1_000_000);
    let sub_micros = micros.rem_euclid(1_000_000);
    DateTime::<Utc>::from_timestamp(seconds, u32::try_from(sub_micros).unwrap() * 1_000)
        .ok_or_else(|| interval_range_error(raw, option))
}

fn micros_from_timestamp(timestamp: DateTime<Utc>, raw: &str, option: &str) -> Result<i64> {
    timestamp
        .timestamp()
        .checked_mul(1_000_000)
        .and_then(|value| value.checked_add(i64::from(timestamp.timestamp_subsec_micros())))
        .ok_or_else(|| interval_range_error(raw, option))
}

fn last_day_of_month(year: i32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if is_leap_year(year) => 29,
        2 => 28,
        _ => 28,
    }
}

fn is_leap_year(year: i32) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

fn interval_decode_error(raw: &str, option: &str) -> DataFusionError {
    DataFusionError::Plan(format!("cannot decode DuckLake {option} interval {raw:?}"))
}

fn interval_range_error(raw: &str, option: &str) -> DataFusionError {
    DataFusionError::Execution(format!(
        "DuckLake {option} interval {raw:?} is out of range"
    ))
}

fn parse_interval_clock_micros(raw_token: &str, raw: &str, option: &str) -> Result<i128> {
    let parts = raw_token.split(':').collect::<Vec<_>>();
    if parts.len() != 3 {
        return Err(DataFusionError::Plan(format!(
            "cannot decode DuckLake {option} interval {raw:?}"
        )));
    }
    let hours = parts[0].parse::<i128>().map_err(|_| {
        DataFusionError::Plan(format!("cannot decode DuckLake {option} interval {raw:?}"))
    })?;
    let minutes = parts[1].parse::<i128>().map_err(|_| {
        DataFusionError::Plan(format!("cannot decode DuckLake {option} interval {raw:?}"))
    })?;
    let (seconds, micros) = parse_interval_seconds_micros(parts[2], raw, option)?;
    if hours < 0 || minutes < 0 || seconds < 0 || micros < 0 {
        return Err(DataFusionError::Plan(format!(
            "DuckLake {option} interval must be non-negative"
        )));
    }
    let hours = interval_unit_micros(hours, 60 * 60 * 1_000_000)?;
    let minutes = interval_unit_micros(minutes, 60 * 1_000_000)?;
    let seconds = interval_unit_micros(seconds, 1_000_000)?;
    checked_interval_add_micros(
        checked_interval_add_micros(hours, minutes, raw, option)?,
        checked_interval_add_micros(seconds, micros, raw, option)?,
        raw,
        option,
    )
}

fn parse_interval_seconds_micros(raw: &str, interval: &str, option: &str) -> Result<(i128, i128)> {
    let mut parts = raw.split('.');
    let seconds = parts.next().unwrap_or("").parse::<i128>().map_err(|_| {
        DataFusionError::Plan(format!(
            "cannot decode DuckLake {option} interval {interval:?}"
        ))
    })?;
    let fraction = parts.next().unwrap_or("");
    if parts.next().is_some() || fraction.len() > 6 || !fraction.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(DataFusionError::Plan(format!(
            "cannot decode DuckLake {option} interval {interval:?}"
        )));
    }
    let micros = if fraction.is_empty() {
        0
    } else {
        format!("{fraction:0<6}").parse::<i128>().map_err(|_| {
            DataFusionError::Plan(format!(
                "cannot decode DuckLake {option} interval {interval:?}"
            ))
        })?
    };
    Ok((seconds, micros))
}

fn scheduled_cleanup_target(state: &dyn Session, path: &str) -> Result<ScheduledCleanupTarget> {
    let resolved = resolve_object_store_path(path).map_err(to_df_err)?;
    if resolved.is_local {
        return Ok(ScheduledCleanupTarget::Local(PathBuf::from(
            resolved.object_path,
        )));
    }
    let object_store_url = ObjectStoreUrl::parse(&resolved.object_store_url)?;
    let store = state.runtime_env().object_store(&object_store_url)?;
    Ok(ScheduledCleanupTarget::ObjectStore {
        store,
        path: ObjectStorePath::from(resolved.object_path),
    })
}

async fn delete_scheduled_cleanup_target(
    file: &CleanupFile,
    target: ScheduledCleanupTarget,
) -> Result<()> {
    match target {
        ScheduledCleanupTarget::Local(path) => match fs::remove_file(&path) {
            Ok(()) => Ok(()),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(err) => Err(DataFusionError::IoError(err)),
        },
        ScheduledCleanupTarget::ObjectStore { store, path } => match store.delete(&path).await {
            Ok(()) => Ok(()),
            Err(ObjectStoreError::NotFound { .. }) => Ok(()),
            Err(err) => Err(DataFusionError::External(Box::new(StorageError::Backend(
                format!(
                    "failed to remove DuckLake scheduled file {}: {err}",
                    file.path
                ),
            )))),
        },
    }
}

enum OrphanCleanupTarget {
    Local(PathBuf),
    ObjectStore {
        store: Arc<dyn ObjectStore>,
        path: ObjectStorePath,
    },
}

struct OrphanCandidate {
    path: String,
    modified_micros: i64,
    target: OrphanCleanupTarget,
}

pub async fn cleanup_orphan_files<B>(
    state: &dyn Session,
    backend: &B,
    options: CleanupOldFilesOptions,
) -> Result<Vec<OrphanFile>>
where
    B: CatalogBackend + ?Sized,
{
    let options = cleanup_old_files_effective_options(backend, options).await?;
    options.validate().map_err(to_df_err)?;
    let metadata = backend.metadata().await.map_err(to_df_err)?;
    if metadata.data_path.is_empty() {
        return Err(DataFusionError::Plan(
            "DuckLake orphan cleanup requires DuckLake data_path".into(),
        ));
    }
    let tracked = catalog_tracked_file_paths(backend, &metadata).await?;
    let root = resolve_object_store_path(&metadata.data_path).map_err(to_df_err)?;
    let candidates = list_cleanup_root(state, &root).await?;
    let mut orphans = Vec::new();
    for candidate in candidates {
        if !is_orphan_cleanup_candidate_path(&candidate.path) {
            continue;
        }
        if tracked.contains(&candidate.path) {
            continue;
        }
        if !options.cleanup_all {
            let older_than = options.older_than_micros.ok_or_else(|| {
                DataFusionError::Plan("DuckLake cleanup_orphan_files requires older_than".into())
            })?;
            if candidate.modified_micros >= older_than {
                continue;
            }
        }
        orphans.push(candidate);
    }
    orphans.sort_by(|left, right| left.path.cmp(&right.path));

    let files = orphans
        .iter()
        .map(|candidate| OrphanFile {
            path: candidate.path.clone(),
        })
        .collect::<Vec<_>>();
    if options.dry_run {
        return Ok(files);
    }
    for candidate in orphans {
        delete_orphan_cleanup_target(candidate.target).await?;
    }
    Ok(files)
}

fn is_orphan_cleanup_candidate_path(path: &str) -> bool {
    path.ends_with(".parquet")
}

async fn catalog_tracked_file_paths<B>(
    backend: &B,
    metadata: &CatalogMetadata,
) -> Result<HashSet<String>>
where
    B: CatalogBackend + ?Sized,
{
    let snapshots = backend.snapshots().await.map_err(to_df_err)?;
    let mut paths = HashSet::new();
    for snapshot in snapshots {
        let schemas = backend
            .schemas_at(snapshot.snapshot_id)
            .await
            .map_err(to_df_err)?;
        for schema in schemas {
            let tables = backend
                .tables_at(schema.schema_id, snapshot.snapshot_id)
                .await
                .map_err(to_df_err)?;
            for table in tables {
                collect_table_file_paths(
                    backend,
                    metadata,
                    &schema,
                    &table,
                    snapshot.snapshot_id,
                    &mut paths,
                )
                .await?;
            }
        }
    }
    for scheduled in backend
        .files_scheduled_for_deletion()
        .await
        .map_err(to_df_err)?
    {
        paths.insert(resolve_scheduled_cleanup_path(
            &metadata.data_path,
            &scheduled,
        ));
    }
    Ok(paths)
}

async fn collect_table_file_paths<B>(
    backend: &B,
    metadata: &CatalogMetadata,
    schema: &SchemaEntry,
    table: &TableEntry,
    snapshot: SnapshotId,
    paths: &mut HashSet<String>,
) -> Result<()>
where
    B: CatalogBackend + ?Sized,
{
    for file in backend
        .data_files_at(table.table_id, snapshot)
        .await
        .map_err(to_df_err)?
    {
        paths.insert(resolve_path(
            &file.path,
            file.path_is_relative,
            metadata,
            table,
            schema,
        ));
    }
    for file in backend
        .delete_files_at(table.table_id, snapshot)
        .await
        .map_err(to_df_err)?
    {
        paths.insert(resolve_path(
            &file.path,
            file.path_is_relative,
            metadata,
            table,
            schema,
        ));
    }
    Ok(())
}

async fn list_cleanup_root(
    state: &dyn Session,
    root: &ducklake_storage::ResolvedObjectStorePath,
) -> Result<Vec<OrphanCandidate>> {
    if root.is_local {
        return list_local_cleanup_root(&root.object_path);
    }
    let object_store_url = ObjectStoreUrl::parse(&root.object_store_url)?;
    let store = state.runtime_env().object_store(&object_store_url)?;
    let prefix = if root.object_path.is_empty() {
        None
    } else {
        Some(ObjectStorePath::from(root.object_path.clone()))
    };
    let mut stream = store.list(prefix.as_ref());
    let mut candidates = Vec::new();
    while let Some(meta) = stream.next().await {
        let meta = meta.map_err(|err| DataFusionError::External(Box::new(err)))?;
        candidates.push(OrphanCandidate {
            path: join_object_store_path(&root.object_store_url, meta.location.as_ref()),
            modified_micros: meta.last_modified.timestamp_micros(),
            target: OrphanCleanupTarget::ObjectStore {
                store: Arc::clone(&store),
                path: meta.location,
            },
        });
    }
    Ok(candidates)
}

fn list_local_cleanup_root(root: &str) -> Result<Vec<OrphanCandidate>> {
    let root = PathBuf::from(root);
    let mut candidates = Vec::new();
    if root.is_file() {
        push_local_cleanup_candidate(&root, &mut candidates)?;
        return Ok(candidates);
    }
    if !root.exists() {
        return Ok(candidates);
    }
    collect_local_cleanup_candidates(&root, &mut candidates)?;
    Ok(candidates)
}

fn collect_local_cleanup_candidates(
    dir: &std::path::Path,
    candidates: &mut Vec<OrphanCandidate>,
) -> Result<()> {
    for entry in fs::read_dir(dir).map_err(DataFusionError::IoError)? {
        let entry = entry.map_err(DataFusionError::IoError)?;
        let path = entry.path();
        if path.is_dir() {
            collect_local_cleanup_candidates(&path, candidates)?;
        } else if path.is_file() {
            push_local_cleanup_candidate(&path, candidates)?;
        }
    }
    Ok(())
}

fn push_local_cleanup_candidate(
    path: &std::path::Path,
    candidates: &mut Vec<OrphanCandidate>,
) -> Result<()> {
    let metadata = fs::metadata(path).map_err(DataFusionError::IoError)?;
    let modified = metadata.modified().map_err(DataFusionError::IoError)?;
    candidates.push(OrphanCandidate {
        path: path.to_string_lossy().to_string(),
        modified_micros: system_time_micros(modified)?,
        target: OrphanCleanupTarget::Local(path.to_path_buf()),
    });
    Ok(())
}

async fn delete_orphan_cleanup_target(target: OrphanCleanupTarget) -> Result<()> {
    match target {
        OrphanCleanupTarget::Local(path) => match fs::remove_file(&path) {
            Ok(()) => Ok(()),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(err) => Err(DataFusionError::IoError(err)),
        },
        OrphanCleanupTarget::ObjectStore { store, path } => match store.delete(&path).await {
            Ok(()) => Ok(()),
            Err(ObjectStoreError::NotFound { .. }) => Ok(()),
            Err(err) => Err(DataFusionError::External(Box::new(err))),
        },
    }
}

fn resolve_scheduled_cleanup_path(data_path: &str, file: &FileScheduledForDeletion) -> String {
    if !file.path_is_relative {
        return file.path.clone();
    }
    join_path_components(data_path, &file.path)
}

fn join_object_store_path(base: &str, child: &str) -> String {
    join_path_components(base, child)
}

fn join_path_components(base: &str, child: &str) -> String {
    if base.is_empty() {
        return child.to_string();
    }
    if child.is_empty() {
        return base.to_string();
    }
    match (base.ends_with('/'), child.starts_with('/')) {
        (true, true) => format!("{}{}", base, child.trim_start_matches('/')),
        (true, false) | (false, true) => format!("{base}{child}"),
        (false, false) => format!("{base}/{child}"),
    }
}

fn system_time_micros(time: SystemTime) -> Result<i64> {
    let duration = time
        .duration_since(UNIX_EPOCH)
        .map_err(|err| DataFusionError::External(Box::new(err)))?;
    i64::try_from(duration.as_micros())
        .map_err(|_| DataFusionError::Execution("timestamp is out of range".into()))
}

fn dml_count_exec(count: u64) -> Result<Arc<dyn ExecutionPlan>> {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "count",
        DataType::UInt64,
        false,
    )]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(UInt64Array::from(vec![count])) as ArrayRef],
    )?;
    let partitions = vec![vec![batch]];
    let exec = MemorySourceConfig::try_new_exec(&partitions, schema, None)?;
    Ok(exec)
}

fn delete_write_format(
    file: &ResolvedFile,
    metadata: &ducklake_catalog::CatalogMetadata,
    plan: &TableScanPlan,
) -> DeleteFormat {
    if metadata_config_bool(
        metadata,
        "write_deletion_vectors",
        plan.schema_entry.schema_id.0,
        plan.table.table_id.0,
    ) {
        return DeleteFormat::Puffin;
    }
    file.delete
        .as_ref()
        .map(|delete| delete.format.clone())
        .unwrap_or(DeleteFormat::Parquet)
}

fn metadata_config_bool(
    metadata: &ducklake_catalog::CatalogMetadata,
    key: &str,
    schema_id: i64,
    table_id: i64,
) -> bool {
    let scoped = [
        (Some("table"), Some(table_id)),
        (Some("schema"), Some(schema_id)),
        (None, None),
    ];
    for (scope, scope_id) in scoped {
        if let Some(value) = metadata
            .raw
            .iter()
            .find(|kv| kv.key == key && kv.scope.as_deref() == scope && kv.scope_id == scope_id)
        {
            return metadata_bool_value(&value.value);
        }
    }
    false
}

fn metadata_bool_value(value: &str) -> bool {
    matches!(
        value.trim().to_ascii_lowercase().as_str(),
        "true" | "1" | "yes" | "on"
    )
}

fn delete_file_relative_path(
    plan: &TableScanPlan,
    delete_file_id: DeleteFileId,
    format: &DeleteFormat,
) -> String {
    let nonce = Uuid::now_v7();
    let extension = match format {
        DeleteFormat::Parquet => "parquet",
        DeleteFormat::Puffin => "puffin",
        DeleteFormat::Unknown(_) => "delete",
    };
    format!(
        "datafusion-ducklake-provider/table-{}-snapshot-{}-write-{}-file-{}-delete.{}",
        plan.table.table_id.0,
        plan.snapshot.0 + 1,
        nonce,
        delete_file_id.0,
        extension
    )
}

#[derive(Debug, Clone)]
struct AppendPartitionCollector {
    partition_id: PartitionId,
    columns: Vec<AppendPartitionColumn>,
    values: Vec<Option<Option<String>>>,
}

#[derive(Debug, Clone)]
struct AppendPartitionColumn {
    partition_key_index: i64,
    directory_name: String,
    field_path: Vec<usize>,
    column_id: ColumnId,
    ducklake_type: DuckLakeType,
    transform: PartitionTransform,
}

struct AppendPartitionColumnAccess<'a> {
    array: &'a dyn Array,
    parent_validity: Option<Vec<bool>>,
}

impl AppendPartitionCollector {
    async fn try_new<B>(backend: &B, plan: &TableScanPlan) -> Result<Option<Self>>
    where
        B: CatalogBackend + ?Sized,
    {
        let partition_infos = match backend
            .partition_info_at(plan.table.table_id, plan.snapshot)
            .await
        {
            Ok(partition_infos) => partition_infos,
            Err(err) if missing_optional_partition_table_error(&err) => return Ok(None),
            Err(err) => return Err(to_df_err(err)),
        };
        if partition_infos.is_empty() {
            return Ok(None);
        }
        if partition_infos.len() != 1 {
            return Err(DataFusionError::Plan(format!(
                "DuckLake table {} has {} active partition specs at snapshot {}",
                plan.table.table_id.0,
                partition_infos.len(),
                plan.snapshot.0
            )));
        }

        let partition_id = partition_infos[0].partition_id;
        let partition_columns = backend
            .partition_columns(partition_id)
            .await
            .map_err(to_df_err)?;
        let mut used_names = HashSet::new();
        let columns = partition_columns
            .into_iter()
            .map(|column| append_partition_column(&plan.schema, column, &mut used_names))
            .collect::<Result<Vec<_>>>()?;
        let values = vec![None; columns.len()];
        Ok(Some(Self {
            partition_id,
            columns,
            values,
        }))
    }

    fn partition_id(&self) -> PartitionId {
        self.partition_id
    }

    fn empty_for_file(&self) -> Self {
        Self {
            partition_id: self.partition_id,
            columns: self.columns.clone(),
            values: vec![None; self.columns.len()],
        }
    }

    fn values_for_row(&self, batch: &RecordBatch, row: usize) -> Result<Vec<Option<String>>> {
        self.columns
            .iter()
            .map(|column| {
                let access = append_partition_column_access(batch, column)?;
                let stats_value = partition_stats_value_at(column, &access, row)?;
                partition_value_for_transform(
                    &column.transform,
                    &column.ducklake_type,
                    stats_value.as_ref(),
                )
            })
            .collect()
    }

    fn record_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        for (idx, column) in self.columns.iter().enumerate() {
            let access = append_partition_column_access(batch, column)?;
            if access.array.len() != batch.num_rows() {
                return Err(DataFusionError::NotImplemented(format!(
                    "append writes cannot derive partition values for repeated nested DuckLake column_id {}",
                    column.column_id.0
                )));
            }
            for row in 0..batch.num_rows() {
                let stats_value = partition_stats_value_at(column, &access, row)?;
                let partition_value = partition_value_for_transform(
                    &column.transform,
                    &column.ducklake_type,
                    stats_value.as_ref(),
                )?;
                match &self.values[idx] {
                    Some(existing) if existing != &partition_value => {
                        return Err(DataFusionError::NotImplemented(format!(
                            "append writes do not yet split DuckLake files by partition value for column_id {}",
                            column.column_id.0
                        )));
                    }
                    Some(_) => {}
                    None => self.values[idx] = Some(partition_value),
                }
            }
        }
        Ok(())
    }

    fn into_file_partition_values(
        self,
        table_id: TableId,
        data_file_id: DataFileId,
    ) -> Result<Vec<FilePartitionValue>> {
        self.columns
            .into_iter()
            .zip(self.values)
            .map(|(column, value)| {
                let partition_value = value.ok_or_else(|| {
                    DataFusionError::Execution(
                        "partitioned DuckLake append had no rows to derive partition values".into(),
                    )
                })?;
                Ok(FilePartitionValue {
                    data_file_id,
                    table_id,
                    partition_key_index: column.partition_key_index,
                    partition_value,
                })
            })
            .collect()
    }

    fn partition_key_from_file_values(
        &self,
        values: &[&ResolvedFilePartitionValue],
    ) -> Option<Vec<Option<String>>> {
        let mut key = Vec::with_capacity(self.columns.len());
        for column in &self.columns {
            let value = values.iter().find(|value| {
                value.column_id == column.column_id && value.transform == column.transform
            })?;
            key.push(value.partition_value.clone());
        }
        Some(key)
    }

    fn hive_path_prefix_for_key(&self, partition_key: &[Option<String>]) -> Result<String> {
        if partition_key.len() != self.columns.len() {
            return Err(DataFusionError::Plan(format!(
                "DuckLake partition key has {} values for {} partition columns",
                partition_key.len(),
                self.columns.len()
            )));
        }
        let mut prefix = String::new();
        for (column, value) in self.columns.iter().zip(partition_key) {
            if !prefix.is_empty() {
                prefix.push('/');
            }
            prefix.push_str(&column.directory_name);
            prefix.push('=');
            prefix.push_str(&hive_partition_path_value(value));
        }
        if !prefix.is_empty() {
            prefix.push('/');
        }
        Ok(prefix)
    }
}

fn append_partition_column(
    schema: &TableSchema,
    column: PartitionColumn,
    used_names: &mut HashSet<String>,
) -> Result<AppendPartitionColumn> {
    let path = schema.by_field_id.get(&column.column_id).ok_or_else(|| {
        DataFusionError::Plan(format!(
            "DuckLake partition column_id {} is not present in the table schema",
            column.column_id.0
        ))
    })?;
    validate_append_partition_path(schema, column.column_id, path)?;
    let field = schema.field(column.column_id).ok_or_else(|| {
        DataFusionError::Plan(format!(
            "DuckLake partition column_id {} is not present in the table schema",
            column.column_id.0
        ))
    })?;
    let directory_name = partition_directory_name(&column.transform, &field.name, used_names);
    Ok(AppendPartitionColumn {
        partition_key_index: column.partition_key_index,
        directory_name,
        field_path: path.clone(),
        column_id: column.column_id,
        ducklake_type: field.ducklake_type.clone(),
        transform: column.transform,
    })
}

fn partition_directory_name(
    transform: &PartitionTransform,
    field_name: &str,
    used_names: &mut HashSet<String>,
) -> String {
    let prefix = match transform {
        PartitionTransform::Identity => field_name.to_string(),
        other => other.name().to_string(),
    };
    let lower = prefix.to_ascii_lowercase();
    if used_names.insert(lower) {
        return prefix;
    }
    let name = format!("{prefix}_{field_name}");
    used_names.insert(name.to_ascii_lowercase());
    name
}

fn hive_partition_path_value(value: &Option<String>) -> String {
    match value {
        Some(value) => percent_encode_hive_path_component(value),
        None => "__HIVE_DEFAULT_PARTITION__".to_string(),
    }
}

fn percent_encode_hive_path_component(value: &str) -> String {
    let mut encoded = String::new();
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            encoded.push(byte as char);
        } else {
            encoded.push('%');
            encoded.push(char::from(b"0123456789ABCDEF"[(byte >> 4) as usize]));
            encoded.push(char::from(b"0123456789ABCDEF"[(byte & 0x0f) as usize]));
        }
    }
    encoded
}

fn validate_append_partition_path(
    schema: &TableSchema,
    column_id: ColumnId,
    path: &[usize],
) -> Result<()> {
    if path.is_empty() {
        return Err(DataFusionError::Plan(format!(
            "DuckLake partition column_id {} has an empty schema path",
            column_id.0
        )));
    }

    let mut fields = schema.columns.as_slice();
    for &idx in &path[..path.len() - 1] {
        let field = fields.get(idx).ok_or_else(|| {
            DataFusionError::Plan(format!(
                "DuckLake partition column_id {} has an invalid schema path",
                column_id.0
            ))
        })?;
        if !matches!(field.ducklake_type, DuckLakeType::Struct) {
            return Err(DataFusionError::NotImplemented(format!(
                "append writes do not support non-struct nested DuckLake partition column_id {}",
                column_id.0
            )));
        }
        fields = field.children.as_slice();
    }
    Ok(())
}

fn append_partition_column_access<'a>(
    batch: &'a RecordBatch,
    column: &AppendPartitionColumn,
) -> Result<AppendPartitionColumnAccess<'a>> {
    let Some((&top_index, child_path)) = column.field_path.split_first() else {
        return Err(DataFusionError::Plan(format!(
            "DuckLake partition column_id {} has an empty schema path",
            column.column_id.0
        )));
    };
    let mut array = batch.column(top_index).as_ref();
    let mut parent_validity = None;

    for &child_index in child_path {
        let struct_array = array
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| {
                DataFusionError::NotImplemented(format!(
                    "append writes cannot derive partition values through non-struct nested DuckLake column_id {}",
                    column.column_id.0
                ))
            })?;
        if child_index >= struct_array.columns().len() {
            return Err(DataFusionError::Plan(format!(
                "DuckLake partition column_id {} has child index {} outside struct width {}",
                column.column_id.0,
                child_index,
                struct_array.columns().len()
            )));
        }
        let current_validity = (0..struct_array.len())
            .map(|row| {
                parent_validity
                    .as_ref()
                    .is_none_or(|validity: &Vec<bool>| validity[row])
                    && struct_array.is_valid(row)
            })
            .collect::<Vec<_>>();
        array = struct_array.column(child_index).as_ref();
        parent_validity = Some(current_validity);
    }

    Ok(AppendPartitionColumnAccess {
        array,
        parent_validity,
    })
}

fn partition_stats_value_at(
    column: &AppendPartitionColumn,
    access: &AppendPartitionColumnAccess<'_>,
    row: usize,
) -> Result<Option<StatsValue>> {
    if access
        .parent_validity
        .as_ref()
        .is_some_and(|validity| !validity[row])
    {
        return Ok(None);
    }
    stats_value_at(&column.ducklake_type, access.array, row)
}

fn partition_value_for_transform(
    transform: &PartitionTransform,
    ducklake_type: &DuckLakeType,
    value: Option<&StatsValue>,
) -> Result<Option<String>> {
    let Some(value) = value else {
        return Ok(None);
    };
    match transform {
        PartitionTransform::Identity => Ok(Some(format_stats_value(value))),
        PartitionTransform::Year
        | PartitionTransform::Month
        | PartitionTransform::Day
        | PartitionTransform::Hour
        | PartitionTransform::EpochYear
        | PartitionTransform::EpochMonth
        | PartitionTransform::EpochDay
        | PartitionTransform::EpochHour => transformed_calendar_partition_value(transform, value)
            .map(|value| Some(value.to_string()))
            .ok_or_else(|| {
                DataFusionError::NotImplemented(
                    "append writes do not support calendar partition transforms for non-date DuckLake values".into(),
                )
            }),
        PartitionTransform::Bucket(bucket_count) => {
            bucket_partition_value(ducklake_type, value, *bucket_count)
                .map(|value| Some(value.to_string()))
                .ok_or_else(|| {
                    DataFusionError::NotImplemented(
                        "append writes do not support bucket partition transforms for this DuckLake value type"
                            .into(),
                    )
                })
        }
    }
}

fn stats_value_at(ty: &DuckLakeType, array: &dyn Array, row: usize) -> Result<Option<StatsValue>> {
    if array.is_null(row) {
        return Ok(None);
    }
    match ty {
        DuckLakeType::Boolean => {
            let array = array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| {
                    append_value_type_error("partition value", array.data_type(), "Boolean")
                })?;
            Ok(Some(StatsValue::Bool(array.value(row))))
        }
        DuckLakeType::Int8 => {
            let array = array.as_any().downcast_ref::<Int8Array>().ok_or_else(|| {
                append_value_type_error("partition value", array.data_type(), "Int8")
            })?;
            Ok(Some(StatsValue::Int(array.value(row).into())))
        }
        DuckLakeType::Int16 => {
            let array = array.as_any().downcast_ref::<Int16Array>().ok_or_else(|| {
                append_value_type_error("partition value", array.data_type(), "Int16")
            })?;
            Ok(Some(StatsValue::Int(array.value(row).into())))
        }
        DuckLakeType::Int32 => {
            let array = array.as_any().downcast_ref::<Int32Array>().ok_or_else(|| {
                append_value_type_error("partition value", array.data_type(), "Int32")
            })?;
            Ok(Some(StatsValue::Int(array.value(row).into())))
        }
        DuckLakeType::Int64 => {
            let array = array.as_any().downcast_ref::<Int64Array>().ok_or_else(|| {
                append_value_type_error("partition value", array.data_type(), "Int64")
            })?;
            Ok(Some(StatsValue::Int(array.value(row).into())))
        }
        DuckLakeType::Int128 => {
            let array = array
                .as_any()
                .downcast_ref::<Decimal256Array>()
                .ok_or_else(|| {
                    append_value_type_error("partition value", array.data_type(), "Decimal256")
                })?;
            if !matches!(array.data_type(), DataType::Decimal256(_, 0)) {
                return Err(append_value_type_error(
                    "partition value",
                    array.data_type(),
                    "Decimal256(_, 0)",
                ));
            }
            let value = array.value(row).to_i128().ok_or_else(|| {
                append_value_type_error(
                    "partition value",
                    array.data_type(),
                    "Decimal256 value that fits int128",
                )
            })?;
            Ok(Some(StatsValue::Int(value)))
        }
        DuckLakeType::UInt8 => {
            let array = array.as_any().downcast_ref::<UInt8Array>().ok_or_else(|| {
                append_value_type_error("partition value", array.data_type(), "UInt8")
            })?;
            Ok(Some(StatsValue::UInt(array.value(row).into())))
        }
        DuckLakeType::UInt16 => {
            let array = array
                .as_any()
                .downcast_ref::<UInt16Array>()
                .ok_or_else(|| {
                    append_value_type_error("partition value", array.data_type(), "UInt16")
                })?;
            Ok(Some(StatsValue::UInt(array.value(row).into())))
        }
        DuckLakeType::UInt32 => {
            let array = array
                .as_any()
                .downcast_ref::<UInt32Array>()
                .ok_or_else(|| {
                    append_value_type_error("partition value", array.data_type(), "UInt32")
                })?;
            Ok(Some(StatsValue::UInt(array.value(row).into())))
        }
        DuckLakeType::UInt64 => {
            let array = array
                .as_any()
                .downcast_ref::<UInt64Array>()
                .ok_or_else(|| {
                    append_value_type_error("partition value", array.data_type(), "UInt64")
                })?;
            Ok(Some(StatsValue::UInt(array.value(row).into())))
        }
        DuckLakeType::UInt128 => {
            let array = array
                .as_any()
                .downcast_ref::<Decimal256Array>()
                .ok_or_else(|| {
                    append_value_type_error("partition value", array.data_type(), "Decimal256")
                })?;
            if !matches!(array.data_type(), DataType::Decimal256(_, 0)) {
                return Err(append_value_type_error(
                    "partition value",
                    array.data_type(),
                    "Decimal256(_, 0)",
                ));
            }
            let value = uint128_from_i256(array.value(row)).ok_or_else(|| {
                append_value_type_error(
                    "partition value",
                    array.data_type(),
                    "non-negative Decimal256 value that fits uint128",
                )
            })?;
            Ok(Some(StatsValue::UInt(value)))
        }
        DuckLakeType::Float32 => {
            let array = array
                .as_any()
                .downcast_ref::<Float32Array>()
                .ok_or_else(|| {
                    append_value_type_error("partition value", array.data_type(), "Float32")
                })?;
            Ok(Some(StatsValue::Float(array.value(row).into())))
        }
        DuckLakeType::Float64 => {
            let array = array
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or_else(|| {
                    append_value_type_error("partition value", array.data_type(), "Float64")
                })?;
            Ok(Some(StatsValue::Float(array.value(row))))
        }
        DuckLakeType::Decimal { width, scale } if *width <= 38 => {
            let array = array
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .ok_or_else(|| {
                    append_value_type_error("partition value", array.data_type(), "Decimal128")
                })?;
            let expected_scale = i8::try_from(*scale).map_err(|_| {
                append_value_type_error("partition value", array.data_type(), "Decimal128 scale")
            })?;
            if !matches!(array.data_type(), DataType::Decimal128(_, array_scale) if *array_scale == expected_scale)
            {
                return Err(append_value_type_error(
                    "partition value",
                    array.data_type(),
                    "Decimal128 with matching scale",
                ));
            }
            Ok(Some(StatsValue::Decimal {
                unscaled: array.value(row),
                scale: *scale,
            }))
        }
        DuckLakeType::Decimal { scale, .. } => {
            let array = array
                .as_any()
                .downcast_ref::<Decimal256Array>()
                .ok_or_else(|| {
                    append_value_type_error("partition value", array.data_type(), "Decimal256")
                })?;
            let expected_scale = i8::try_from(*scale).map_err(|_| {
                append_value_type_error("partition value", array.data_type(), "Decimal256 scale")
            })?;
            if !matches!(array.data_type(), DataType::Decimal256(_, array_scale) if *array_scale == expected_scale)
            {
                return Err(append_value_type_error(
                    "partition value",
                    array.data_type(),
                    "Decimal256 with matching scale",
                ));
            }
            decimal256_stats_value(array.value(row), *scale)
                .map(Some)
                .ok_or_else(|| {
                    append_value_type_error(
                        "partition value",
                        array.data_type(),
                        "Decimal256 value",
                    )
                })
        }
        DuckLakeType::Date => {
            if let Some(array) = array.as_any().downcast_ref::<Date32Array>() {
                Ok(Some(StatsValue::DateDays(array.value(row).into())))
            } else if let Some(array) = array.as_any().downcast_ref::<Date64Array>() {
                Ok(Some(StatsValue::DateDays(
                    array.value(row).div_euclid(86_400_000),
                )))
            } else {
                Err(append_value_type_error(
                    "partition value",
                    array.data_type(),
                    "Date32 or Date64",
                ))
            }
        }
        DuckLakeType::Time => {
            let array = array
                .as_any()
                .downcast_ref::<Time64MicrosecondArray>()
                .ok_or_else(|| {
                    append_value_type_error(
                        "partition value",
                        array.data_type(),
                        "Time64Microsecond",
                    )
                })?;
            Ok(Some(StatsValue::TimeNanos(
                array.value(row) as i128 * 1_000,
            )))
        }
        DuckLakeType::TimeNs => {
            let array = array
                .as_any()
                .downcast_ref::<Time64NanosecondArray>()
                .ok_or_else(|| {
                    append_value_type_error(
                        "partition value",
                        array.data_type(),
                        "Time64Nanosecond",
                    )
                })?;
            Ok(Some(StatsValue::TimeNanos(array.value(row).into())))
        }
        DuckLakeType::Timestamp | DuckLakeType::TimestampUs | DuckLakeType::TimestampTz => {
            let array = array
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .ok_or_else(|| {
                    append_value_type_error(
                        "partition value",
                        array.data_type(),
                        "TimestampMicrosecond",
                    )
                })?;
            Ok(Some(StatsValue::TimestampNanos(
                array.value(row) as i128 * 1_000,
            )))
        }
        DuckLakeType::TimestampMs => {
            let array = array
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .ok_or_else(|| {
                    append_value_type_error(
                        "partition value",
                        array.data_type(),
                        "TimestampMillisecond",
                    )
                })?;
            Ok(Some(StatsValue::TimestampNanos(
                array.value(row) as i128 * 1_000_000,
            )))
        }
        DuckLakeType::TimestampNs | DuckLakeType::TimestampTzNs => {
            let array = array
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .ok_or_else(|| {
                    append_value_type_error(
                        "partition value",
                        array.data_type(),
                        "TimestampNanosecond",
                    )
                })?;
            Ok(Some(StatsValue::TimestampNanos(array.value(row).into())))
        }
        DuckLakeType::TimestampS => {
            let array = array
                .as_any()
                .downcast_ref::<TimestampSecondArray>()
                .ok_or_else(|| {
                    append_value_type_error("partition value", array.data_type(), "TimestampSecond")
                })?;
            Ok(Some(StatsValue::TimestampNanos(
                array.value(row) as i128 * 1_000_000_000,
            )))
        }
        DuckLakeType::Varchar | DuckLakeType::Json => {
            if let Some(array) = array.as_any().downcast_ref::<StringArray>() {
                Ok(Some(StatsValue::String(array.value(row).to_string())))
            } else if let Some(array) = array.as_any().downcast_ref::<LargeStringArray>() {
                Ok(Some(StatsValue::String(array.value(row).to_string())))
            } else {
                Err(append_value_type_error(
                    "partition value",
                    array.data_type(),
                    "Utf8 or LargeUtf8",
                ))
            }
        }
        DuckLakeType::Blob => {
            let array = array
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or_else(|| {
                    append_value_type_error("partition value", array.data_type(), "Binary")
                })?;
            Ok(Some(StatsValue::Bytes(array.value(row).to_vec())))
        }
        DuckLakeType::Uuid => {
            let array = array
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .ok_or_else(|| {
                    append_value_type_error("partition value", array.data_type(), "FixedSizeBinary")
                })?;
            if array.value_length() != 16 {
                return Err(append_value_type_error(
                    "partition value",
                    array.data_type(),
                    "FixedSizeBinary(16)",
                ));
            }
            let bytes: [u8; 16] = array.value(row).try_into().map_err(|_| {
                append_value_type_error("partition value", array.data_type(), "FixedSizeBinary(16)")
            })?;
            Ok(Some(StatsValue::Uuid(bytes)))
        }
        other => Err(DataFusionError::NotImplemented(format!(
            "append writes cannot derive partition values for DuckLake type {}",
            other.canonical_name()
        ))),
    }
}

fn append_value_type_error(context: &str, actual: &DataType, expected: &str) -> DataFusionError {
    DataFusionError::Plan(format!(
        "DuckLake append {context} expected {expected} array, found {actual}"
    ))
}

fn missing_optional_partition_table_error(err: &StorageError) -> bool {
    let StorageError::Backend(message) = err else {
        return false;
    };
    let lower = message.to_ascii_lowercase();
    let mentions_partition_table = [
        "ducklake_partition_info",
        "ducklake_partition_column",
        "ducklake_file_partition_value",
    ]
    .iter()
    .any(|table| lower.contains(table));
    mentions_partition_table
        && (lower.contains("no such table")
            || lower.contains("does not exist")
            || lower.contains("not found"))
}

fn missing_optional_schema_versions_table_error(err: &StorageError) -> bool {
    let StorageError::Backend(message) = err else {
        return false;
    };
    let lower = message.to_ascii_lowercase();
    lower.contains("ducklake_schema_versions")
        && (lower.contains("no such table")
            || lower.contains("does not exist")
            || lower.contains("not found"))
}

fn missing_optional_sort_table_error(err: &StorageError) -> bool {
    let StorageError::Backend(message) = err else {
        return false;
    };
    let lower = message.to_ascii_lowercase();
    (lower.contains("ducklake_sort_info") || lower.contains("ducklake_sort_expression"))
        && (lower.contains("no such table")
            || lower.contains("does not exist")
            || lower.contains("not found"))
}

#[derive(Debug)]
struct AppendStatsCollector {
    top_level_fields: Vec<AppendStatsNode>,
    columns: Vec<AppendColumnStats>,
}

impl AppendStatsCollector {
    fn new(table_id: TableId, data_file_id: DataFileId, schema: &TableSchema) -> Self {
        let mut columns = Vec::new();
        let top_level_fields = schema
            .columns
            .iter()
            .map(|field| append_stats_node(table_id, data_file_id, field, &mut columns))
            .collect();
        Self {
            top_level_fields,
            columns,
        }
    }

    fn record_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        if batch.num_columns() != self.top_level_fields.len() {
            return Err(DataFusionError::Plan(format!(
                "append batch has {} columns but DuckLake table has {}",
                batch.num_columns(),
                self.top_level_fields.len()
            )));
        }

        let top_level_fields = &self.top_level_fields;
        let columns = &mut self.columns;
        for (idx, node) in top_level_fields.iter().enumerate() {
            record_append_stats_node(columns, node, batch.column(idx).as_ref(), None)?;
        }
        Ok(())
    }

    /// `record_exactness` marks the bounds as exact, which they are: they
    /// are values of the column, never shortened. Only DuckLake 1.1 catalogs
    /// can store the flag.
    /// Like DuckDB, only leaf columns get stats: a struct, list or map
    /// column has none of its own.
    fn into_file_stats(self, record_exactness: bool) -> Vec<FileColumnStats> {
        self.columns
            .into_iter()
            .filter(|column| {
                !matches!(
                    column.ducklake_type,
                    DuckLakeType::Struct | DuckLakeType::List | DuckLakeType::Map
                )
            })
            .map(|column| column.into_file_stats(record_exactness))
            .collect()
    }
}

fn append_column_stats(
    table_id: TableId,
    schema: &TableSchema,
    batches: &[RecordBatch],
    record_exactness: bool,
) -> Result<Vec<FileColumnStats>> {
    let mut collector = AppendStatsCollector::new(table_id, DataFileId(0), schema);
    for batch in batches {
        collector.record_batch(batch)?;
    }
    Ok(collector.into_file_stats(record_exactness))
}

#[derive(Debug)]
struct AppendStatsNode {
    stats_index: usize,
    children: Vec<AppendStatsNode>,
}

fn append_stats_node(
    table_id: TableId,
    data_file_id: DataFileId,
    field: &SchemaField,
    columns: &mut Vec<AppendColumnStats>,
) -> AppendStatsNode {
    let stats_index = columns.len();
    let ducklake_type = field.ducklake_type.clone();
    let geometry_stats =
        matches!(ducklake_type, DuckLakeType::Geometry).then(AppendGeometryStats::default);
    columns.push(AppendColumnStats {
        table_id,
        data_file_id,
        field_id: field.field_id,
        ducklake_type,
        value_count: 0,
        null_count: 0,
        min_value: None,
        max_value: None,
        contains_nan: false,
        geometry_stats,
    });
    let children = field
        .children
        .iter()
        .map(|child| append_stats_node(table_id, data_file_id, child, columns))
        .collect();
    AppendStatsNode {
        stats_index,
        children,
    }
}

fn record_append_stats_node(
    columns: &mut [AppendColumnStats],
    node: &AppendStatsNode,
    array: &dyn Array,
    parent_validity: Option<&[bool]>,
) -> Result<()> {
    let row_validity = append_stats_validity(array, parent_validity);
    let ducklake_type = {
        let stats = &mut columns[node.stats_index];
        stats.record_counts(array.len(), &row_validity)?;
        stats.record_min_max(array, Some(&row_validity))?;
        stats.ducklake_type.clone()
    };

    match ducklake_type {
        DuckLakeType::Struct => {
            let struct_array = array
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| {
                    append_stats_type_error(
                        columns[node.stats_index].field_id,
                        array.data_type(),
                        "Struct",
                    )
                })?;
            if struct_array.columns().len() != node.children.len() {
                return Err(DataFusionError::Plan(format!(
                    "DuckLake append stats expected {} struct children for field_id {}, found {}",
                    node.children.len(),
                    columns[node.stats_index].field_id.0,
                    struct_array.columns().len()
                )));
            }
            for (child_idx, child) in node.children.iter().enumerate() {
                record_append_stats_node(
                    columns,
                    child,
                    struct_array.column(child_idx).as_ref(),
                    Some(&row_validity),
                )?;
            }
        }
        DuckLakeType::List => {
            if node.children.len() != 1 {
                return Err(DataFusionError::Plan(format!(
                    "DuckLake append stats expected 1 list child for field_id {}, found {}",
                    columns[node.stats_index].field_id.0,
                    node.children.len()
                )));
            }
            let (child_array, child_validity) =
                if let Some(list_array) = array.as_any().downcast_ref::<ListArray>() {
                    append_list_child_stats_input_i32(
                        list_array.value_offsets(),
                        list_array.values(),
                        &row_validity,
                    )?
                } else if let Some(list_array) = array.as_any().downcast_ref::<LargeListArray>() {
                    append_list_child_stats_input_i64(
                        list_array.value_offsets(),
                        list_array.values(),
                        &row_validity,
                    )?
                } else {
                    return Err(append_stats_type_error(
                        columns[node.stats_index].field_id,
                        array.data_type(),
                        "List or LargeList",
                    ));
                };
            record_append_stats_node(
                columns,
                &node.children[0],
                child_array.as_ref(),
                Some(&child_validity),
            )?;
        }
        DuckLakeType::Map => {
            if node.children.len() != 2 {
                return Err(DataFusionError::Plan(format!(
                    "DuckLake append stats expected 2 map children for field_id {}, found {}",
                    columns[node.stats_index].field_id.0,
                    node.children.len()
                )));
            }
            let map_array = array.as_any().downcast_ref::<MapArray>().ok_or_else(|| {
                append_stats_type_error(
                    columns[node.stats_index].field_id,
                    array.data_type(),
                    "Map",
                )
            })?;
            let (start, len, child_validity) =
                append_offset_child_validity_i32(map_array.value_offsets(), &row_validity)?;
            append_validate_child_slice(start, len, map_array.entries().len())?;
            let keys = map_array.keys().slice(start, len);
            record_append_stats_node(
                columns,
                &node.children[0],
                keys.as_ref(),
                Some(&child_validity),
            )?;
            let values = map_array.values().slice(start, len);
            record_append_stats_node(
                columns,
                &node.children[1],
                values.as_ref(),
                Some(&child_validity),
            )?;
        }
        _ => {}
    }
    Ok(())
}

fn append_stats_validity(array: &dyn Array, parent_validity: Option<&[bool]>) -> Vec<bool> {
    (0..array.len())
        .map(|row| {
            parent_validity
                .and_then(|validity| validity.get(row))
                .copied()
                .unwrap_or(true)
                && array.is_valid(row)
        })
        .collect()
}

fn append_stats_row_valid<A: Array + ?Sized>(
    array: &A,
    row: usize,
    row_validity: Option<&[bool]>,
) -> bool {
    row_validity
        .and_then(|validity| validity.get(row))
        .copied()
        .unwrap_or_else(|| array.is_valid(row))
        && array.is_valid(row)
}

fn append_list_child_stats_input_i32(
    offsets: &[i32],
    values: &ArrayRef,
    parent_validity: &[bool],
) -> Result<(ArrayRef, Vec<bool>)> {
    let (start, len, validity) = append_offset_child_validity_i32(offsets, parent_validity)?;
    append_validate_child_slice(start, len, values.len())?;
    Ok((values.slice(start, len), validity))
}

fn append_list_child_stats_input_i64(
    offsets: &[i64],
    values: &ArrayRef,
    parent_validity: &[bool],
) -> Result<(ArrayRef, Vec<bool>)> {
    let (start, len, validity) = append_offset_child_validity_i64(offsets, parent_validity)?;
    append_validate_child_slice(start, len, values.len())?;
    Ok((values.slice(start, len), validity))
}

fn append_validate_child_slice(start: usize, len: usize, values_len: usize) -> Result<()> {
    if start.checked_add(len).is_none_or(|end| end > values_len) {
        return Err(DataFusionError::Execution(format!(
            "append nested stats child slice {start}..{} exceeds child array length {values_len}",
            start.saturating_add(len)
        )));
    }
    Ok(())
}

fn append_offset_child_validity_i32(
    offsets: &[i32],
    parent_validity: &[bool],
) -> Result<(usize, usize, Vec<bool>)> {
    let offsets = offsets
        .iter()
        .map(|offset| {
            usize::try_from(*offset).map_err(|_| {
                DataFusionError::Execution("append nested stats found negative offset".into())
            })
        })
        .collect::<Result<Vec<_>>>()?;
    append_offset_child_validity(&offsets, parent_validity)
}

fn append_offset_child_validity_i64(
    offsets: &[i64],
    parent_validity: &[bool],
) -> Result<(usize, usize, Vec<bool>)> {
    let offsets = offsets
        .iter()
        .map(|offset| {
            usize::try_from(*offset).map_err(|_| {
                DataFusionError::Execution("append nested stats found negative offset".into())
            })
        })
        .collect::<Result<Vec<_>>>()?;
    append_offset_child_validity(&offsets, parent_validity)
}

fn append_offset_child_validity(
    offsets: &[usize],
    parent_validity: &[bool],
) -> Result<(usize, usize, Vec<bool>)> {
    if offsets.len() != parent_validity.len() + 1 {
        return Err(DataFusionError::Execution(format!(
            "append nested stats found {} offsets for {} parent rows",
            offsets.len(),
            parent_validity.len()
        )));
    }
    let Some((&start, &end)) = offsets.first().zip(offsets.last()) else {
        return Err(DataFusionError::Execution(
            "append nested stats found empty offsets".into(),
        ));
    };
    if end < start {
        return Err(DataFusionError::Execution(
            "append nested stats found decreasing offsets".into(),
        ));
    }
    let len = end - start;
    let mut child_validity = vec![false; len];
    for row in 0..parent_validity.len() {
        let child_start = offsets[row];
        let child_end = offsets[row + 1];
        if child_start < start || child_end < child_start || child_end > end {
            return Err(DataFusionError::Execution(
                "append nested stats found invalid offsets".into(),
            ));
        }
        if parent_validity[row] {
            for child_idx in child_start..child_end {
                child_validity[child_idx - start] = true;
            }
        }
    }
    Ok((start, len, child_validity))
}

#[derive(Debug)]
struct AppendColumnStats {
    table_id: TableId,
    data_file_id: DataFileId,
    field_id: ColumnId,
    ducklake_type: DuckLakeType,
    value_count: i64,
    null_count: i64,
    min_value: Option<StatsValue>,
    max_value: Option<StatsValue>,
    contains_nan: bool,
    geometry_stats: Option<AppendGeometryStats>,
}

impl AppendColumnStats {
    fn new(
        table_id: TableId,
        data_file_id: DataFileId,
        field_id: ColumnId,
        ducklake_type: DuckLakeType,
    ) -> Self {
        Self {
            table_id,
            data_file_id,
            field_id,
            ducklake_type,
            value_count: 0,
            null_count: 0,
            min_value: None,
            max_value: None,
            contains_nan: false,
            geometry_stats: None,
        }
    }

    fn record_counts(&mut self, row_count: usize, row_validity: &[bool]) -> Result<()> {
        let non_nulls = i64::try_from(row_validity.iter().filter(|valid| **valid).count())
            .map_err(|_| DataFusionError::Execution("append value count overflow".into()))?;
        let rows = i64::try_from(row_count)
            .map_err(|_| DataFusionError::Execution("append row count overflow".into()))?;
        let nulls = rows
            .checked_sub(non_nulls)
            .ok_or_else(|| DataFusionError::Execution("append null count underflow".into()))?;
        self.value_count = self
            .value_count
            .checked_add(non_nulls)
            .ok_or_else(|| DataFusionError::Execution("append value count overflow".into()))?;
        self.null_count = self
            .null_count
            .checked_add(nulls)
            .ok_or_else(|| DataFusionError::Execution("append null count overflow".into()))?;
        Ok(())
    }

    fn record_min_max(&mut self, array: &dyn Array, row_validity: Option<&[bool]>) -> Result<()> {
        match &self.ducklake_type {
            DuckLakeType::Boolean => {
                let array = array
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .ok_or_else(|| {
                        append_stats_type_error(self.field_id, array.data_type(), "Boolean")
                    })?;
                for row in 0..array.len() {
                    if append_stats_row_valid(array, row, row_validity) {
                        self.record_value(StatsValue::Bool(array.value(row)));
                    }
                }
            }
            DuckLakeType::Int8 => {
                let array = array.as_any().downcast_ref::<Int8Array>().ok_or_else(|| {
                    append_stats_type_error(self.field_id, array.data_type(), "Int8")
                })?;
                record_signed_values(self, array, row_validity);
            }
            DuckLakeType::Int16 => {
                let array = array.as_any().downcast_ref::<Int16Array>().ok_or_else(|| {
                    append_stats_type_error(self.field_id, array.data_type(), "Int16")
                })?;
                record_signed_values(self, array, row_validity);
            }
            DuckLakeType::Int32 => {
                let array = array.as_any().downcast_ref::<Int32Array>().ok_or_else(|| {
                    append_stats_type_error(self.field_id, array.data_type(), "Int32")
                })?;
                record_signed_values(self, array, row_validity);
            }
            DuckLakeType::Int64 => {
                let array = array.as_any().downcast_ref::<Int64Array>().ok_or_else(|| {
                    append_stats_type_error(self.field_id, array.data_type(), "Int64")
                })?;
                record_signed_values(self, array, row_validity);
            }
            // int128/uint128 are intentionally excluded from min/max stats to
            // match DuckLake/DuckDB, which does not collect them (not supported
            // by the underlying Parquet format). See the spec's statistics
            // type-encoding table; null/value counts are still recorded.
            DuckLakeType::UInt8 => {
                let array = array.as_any().downcast_ref::<UInt8Array>().ok_or_else(|| {
                    append_stats_type_error(self.field_id, array.data_type(), "UInt8")
                })?;
                record_unsigned_values(self, array, row_validity);
            }
            DuckLakeType::UInt16 => {
                let array = array
                    .as_any()
                    .downcast_ref::<UInt16Array>()
                    .ok_or_else(|| {
                        append_stats_type_error(self.field_id, array.data_type(), "UInt16")
                    })?;
                record_unsigned_values(self, array, row_validity);
            }
            DuckLakeType::UInt32 => {
                let array = array
                    .as_any()
                    .downcast_ref::<UInt32Array>()
                    .ok_or_else(|| {
                        append_stats_type_error(self.field_id, array.data_type(), "UInt32")
                    })?;
                record_unsigned_values(self, array, row_validity);
            }
            DuckLakeType::UInt64 => {
                let array = array
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .ok_or_else(|| {
                        append_stats_type_error(self.field_id, array.data_type(), "UInt64")
                    })?;
                record_unsigned_values(self, array, row_validity);
            }
            DuckLakeType::Float32 => {
                let array = array
                    .as_any()
                    .downcast_ref::<Float32Array>()
                    .ok_or_else(|| {
                        append_stats_type_error(self.field_id, array.data_type(), "Float32")
                    })?;
                for row in 0..array.len() {
                    if !append_stats_row_valid(array, row, row_validity) {
                        continue;
                    }
                    let value = array.value(row);
                    if value.is_nan() {
                        self.contains_nan = true;
                    } else {
                        self.record_value(StatsValue::Float(float32_stat(value)));
                    }
                }
            }
            DuckLakeType::Float64 => {
                let array = array
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .ok_or_else(|| {
                        append_stats_type_error(self.field_id, array.data_type(), "Float64")
                    })?;
                for row in 0..array.len() {
                    if !append_stats_row_valid(array, row, row_validity) {
                        continue;
                    }
                    let value = array.value(row);
                    if value.is_nan() {
                        self.contains_nan = true;
                    } else {
                        self.record_value(StatsValue::Float(value));
                    }
                }
            }
            DuckLakeType::Decimal { width, scale } if *width <= 38 => {
                let scale = *scale;
                let array = array
                    .as_any()
                    .downcast_ref::<Decimal128Array>()
                    .ok_or_else(|| {
                        append_stats_type_error(self.field_id, array.data_type(), "Decimal128")
                    })?;
                for row in 0..array.len() {
                    if append_stats_row_valid(array, row, row_validity) {
                        self.record_value(StatsValue::Decimal {
                            unscaled: array.value(row),
                            scale,
                        });
                    }
                }
            }
            DuckLakeType::Decimal { scale, .. } => {
                let scale = *scale;
                let array = array
                    .as_any()
                    .downcast_ref::<Decimal256Array>()
                    .ok_or_else(|| {
                        append_stats_type_error(self.field_id, array.data_type(), "Decimal256")
                    })?;
                let expected_scale = i8::try_from(scale).map_err(|_| {
                    append_stats_type_error(self.field_id, array.data_type(), "Decimal256 scale")
                })?;
                if !matches!(array.data_type(), DataType::Decimal256(_, array_scale) if *array_scale == expected_scale)
                {
                    return Err(append_stats_type_error(
                        self.field_id,
                        array.data_type(),
                        "Decimal256 with matching scale",
                    ));
                }
                for row in 0..array.len() {
                    if append_stats_row_valid(array, row, row_validity)
                        && let Some(value) = decimal256_stats_value(array.value(row), scale)
                    {
                        self.record_value(value);
                    }
                }
            }
            DuckLakeType::Varchar | DuckLakeType::Json => {
                if let Some(array) = array.as_any().downcast_ref::<StringArray>() {
                    for row in 0..array.len() {
                        if append_stats_row_valid(array, row, row_validity) {
                            self.record_value(StatsValue::String(array.value(row).to_string()));
                        }
                    }
                } else if let Some(array) = array.as_any().downcast_ref::<LargeStringArray>() {
                    for row in 0..array.len() {
                        if append_stats_row_valid(array, row, row_validity) {
                            self.record_value(StatsValue::String(array.value(row).to_string()));
                        }
                    }
                } else {
                    return Err(append_stats_type_error(
                        self.field_id,
                        array.data_type(),
                        "Utf8 or LargeUtf8",
                    ));
                }
            }
            DuckLakeType::Blob => {
                let array = array
                    .as_any()
                    .downcast_ref::<BinaryArray>()
                    .ok_or_else(|| {
                        append_stats_type_error(self.field_id, array.data_type(), "Binary")
                    })?;
                for row in 0..array.len() {
                    if append_stats_row_valid(array, row, row_validity) {
                        self.record_value(StatsValue::Bytes(array.value(row).to_vec()));
                    }
                }
            }
            DuckLakeType::Geometry => {
                if let Some(array) = array.as_any().downcast_ref::<BinaryArray>() {
                    for row in 0..array.len() {
                        if append_stats_row_valid(array, row, row_validity) {
                            self.record_geometry_value(array.value(row));
                        }
                    }
                } else if let Some(array) = array.as_any().downcast_ref::<LargeBinaryArray>() {
                    for row in 0..array.len() {
                        if append_stats_row_valid(array, row, row_validity) {
                            self.record_geometry_value(array.value(row));
                        }
                    }
                } else {
                    return Err(append_stats_type_error(
                        self.field_id,
                        array.data_type(),
                        "Binary or LargeBinary",
                    ));
                }
            }
            DuckLakeType::Uuid => {
                let array = array
                    .as_any()
                    .downcast_ref::<FixedSizeBinaryArray>()
                    .ok_or_else(|| {
                        append_stats_type_error(self.field_id, array.data_type(), "FixedSizeBinary")
                    })?;
                if array.value_length() != 16 {
                    return Err(append_stats_type_error(
                        self.field_id,
                        array.data_type(),
                        "FixedSizeBinary(16)",
                    ));
                }
                for row in 0..array.len() {
                    if append_stats_row_valid(array, row, row_validity) {
                        let bytes: [u8; 16] = array.value(row).try_into().map_err(|_| {
                            append_stats_type_error(
                                self.field_id,
                                array.data_type(),
                                "FixedSizeBinary(16)",
                            )
                        })?;
                        self.record_value(StatsValue::Uuid(bytes));
                    }
                }
            }
            DuckLakeType::Date => {
                if let Some(array) = array.as_any().downcast_ref::<Date32Array>() {
                    for row in 0..array.len() {
                        if append_stats_row_valid(array, row, row_validity) {
                            self.record_value(StatsValue::DateDays(array.value(row).into()));
                        }
                    }
                } else if let Some(array) = array.as_any().downcast_ref::<Date64Array>() {
                    for row in 0..array.len() {
                        if append_stats_row_valid(array, row, row_validity) {
                            self.record_value(StatsValue::DateDays(
                                array.value(row).div_euclid(86_400_000),
                            ));
                        }
                    }
                } else {
                    return Err(append_stats_type_error(
                        self.field_id,
                        array.data_type(),
                        "Date32 or Date64",
                    ));
                }
            }
            DuckLakeType::Time => {
                let array = array
                    .as_any()
                    .downcast_ref::<Time64MicrosecondArray>()
                    .ok_or_else(|| {
                        append_stats_type_error(
                            self.field_id,
                            array.data_type(),
                            "Time64Microsecond",
                        )
                    })?;
                for row in 0..array.len() {
                    if append_stats_row_valid(array, row, row_validity) {
                        self.record_value(StatsValue::TimeNanos(array.value(row) as i128 * 1_000));
                    }
                }
            }
            DuckLakeType::TimeNs => {
                let array = array
                    .as_any()
                    .downcast_ref::<Time64NanosecondArray>()
                    .ok_or_else(|| {
                        append_stats_type_error(
                            self.field_id,
                            array.data_type(),
                            "Time64Nanosecond",
                        )
                    })?;
                for row in 0..array.len() {
                    if append_stats_row_valid(array, row, row_validity) {
                        self.record_value(StatsValue::TimeNanos(array.value(row).into()));
                    }
                }
            }
            // interval is intentionally excluded from min/max stats to match
            // DuckLake/DuckDB, which does not collect them (see the spec's
            // statistics type-encoding table). timetz is likewise excluded and
            // falls through to the no-op arm below.
            DuckLakeType::Timestamp | DuckLakeType::TimestampUs | DuckLakeType::TimestampTz => {
                let array = array
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .ok_or_else(|| {
                        append_stats_type_error(
                            self.field_id,
                            array.data_type(),
                            "TimestampMicrosecond",
                        )
                    })?;
                for row in 0..array.len() {
                    if append_stats_row_valid(array, row, row_validity) {
                        self.record_value(StatsValue::TimestampNanos(
                            array.value(row) as i128 * 1_000,
                        ));
                    }
                }
            }
            DuckLakeType::TimestampMs => {
                let array = array
                    .as_any()
                    .downcast_ref::<TimestampMillisecondArray>()
                    .ok_or_else(|| {
                        append_stats_type_error(
                            self.field_id,
                            array.data_type(),
                            "TimestampMillisecond",
                        )
                    })?;
                for row in 0..array.len() {
                    if append_stats_row_valid(array, row, row_validity) {
                        self.record_value(StatsValue::TimestampNanos(
                            array.value(row) as i128 * 1_000_000,
                        ));
                    }
                }
            }
            DuckLakeType::TimestampNs | DuckLakeType::TimestampTzNs => {
                let array = array
                    .as_any()
                    .downcast_ref::<TimestampNanosecondArray>()
                    .ok_or_else(|| {
                        append_stats_type_error(
                            self.field_id,
                            array.data_type(),
                            "TimestampNanosecond",
                        )
                    })?;
                for row in 0..array.len() {
                    if append_stats_row_valid(array, row, row_validity) {
                        self.record_value(StatsValue::TimestampNanos(array.value(row).into()));
                    }
                }
            }
            DuckLakeType::TimestampS => {
                let array = array
                    .as_any()
                    .downcast_ref::<TimestampSecondArray>()
                    .ok_or_else(|| {
                        append_stats_type_error(self.field_id, array.data_type(), "TimestampSecond")
                    })?;
                for row in 0..array.len() {
                    if append_stats_row_valid(array, row, row_validity) {
                        self.record_value(StatsValue::TimestampNanos(
                            array.value(row) as i128 * 1_000_000_000,
                        ));
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn record_value(&mut self, value: StatsValue) {
        if self
            .min_value
            .as_ref()
            .and_then(|min| value.partial_cmp_same_kind(min))
            .is_none_or(|ord| ord == std::cmp::Ordering::Less)
        {
            self.min_value = Some(value.clone());
        }
        if self
            .max_value
            .as_ref()
            .and_then(|max| value.partial_cmp_same_kind(max))
            .is_none_or(|ord| ord == std::cmp::Ordering::Greater)
        {
            self.max_value = Some(value);
        }
    }

    fn record_geometry_value(&mut self, value: &[u8]) {
        if let Some(stats) = &mut self.geometry_stats {
            stats.record_wkb(value);
        }
    }

    fn into_file_stats(self, record_exactness: bool) -> FileColumnStats {
        let (min_value, max_value, extra_stats) =
            if matches!(self.ducklake_type, DuckLakeType::Geometry) {
                (
                    None,
                    None,
                    self.geometry_stats
                        .as_ref()
                        .and_then(AppendGeometryStats::to_json),
                )
            } else {
                let ducklake_type = &self.ducklake_type;
                (
                    self.min_value
                        .as_ref()
                        .map(|value| format_file_stats_value(value, ducklake_type)),
                    self.max_value
                        .as_ref()
                        .map(|value| format_file_stats_value(value, ducklake_type)),
                    None,
                )
            };
        FileColumnStats {
            data_file_id: self.data_file_id,
            table_id: self.table_id,
            column_id: self.field_id,
            column_size_bytes: None,
            value_count: Some(self.value_count),
            null_count: Some(self.null_count),
            // DuckDB records contains_nan only for floating-point columns;
            // non-float columns store NULL here.
            contains_nan: self.ducklake_type.is_float().then_some(self.contains_nan),
            extra_stats,
            min_is_exact: (record_exactness && min_value.is_some()).then_some(true),
            max_is_exact: (record_exactness && max_value.is_some()).then_some(true),
            min_value,
            max_value,
        }
    }
}

#[derive(Debug, Default)]
struct AppendGeometryStats {
    bbox: GeometryBbox,
    types: BTreeSet<String>,
    invalid: bool,
}

impl AppendGeometryStats {
    fn record_wkb(&mut self, value: &[u8]) {
        let mut parsed = AppendGeometryStats::default();
        let mut reader = WkbReader::new(value);
        if reader
            .read_geometry(&mut parsed)
            .is_some_and(|_| reader.is_finished())
        {
            self.merge(parsed);
        } else {
            self.invalid = true;
        }
    }

    fn merge(&mut self, other: AppendGeometryStats) {
        self.bbox.merge(&other.bbox);
        self.types.extend(other.types);
        self.invalid |= other.invalid;
    }

    fn to_json(&self) -> Option<String> {
        if self.invalid || self.types.is_empty() {
            return None;
        }
        let bbox = serde_json::json!({
            "xmin": geometry_json_number(self.bbox.xmin),
            "xmax": geometry_json_number(self.bbox.xmax),
            "ymin": geometry_json_number(self.bbox.ymin),
            "ymax": geometry_json_number(self.bbox.ymax),
            "zmin": geometry_json_number(self.bbox.zmin),
            "zmax": geometry_json_number(self.bbox.zmax),
            "mmin": geometry_json_number(self.bbox.mmin),
            "mmax": geometry_json_number(self.bbox.mmax),
        });
        let types = self
            .types
            .iter()
            .cloned()
            .map(serde_json::Value::String)
            .collect::<Vec<_>>();
        serde_json::to_string(&serde_json::json!({
            "bbox": bbox,
            "types": types,
        }))
        .ok()
    }
}

#[derive(Debug, Default)]
struct GeometryBbox {
    xmin: Option<f64>,
    xmax: Option<f64>,
    ymin: Option<f64>,
    ymax: Option<f64>,
    zmin: Option<f64>,
    zmax: Option<f64>,
    mmin: Option<f64>,
    mmax: Option<f64>,
}

impl GeometryBbox {
    fn record_xy(&mut self, x: f64, y: f64) -> Option<()> {
        if !x.is_finite() || !y.is_finite() {
            return None;
        }
        self.xmin = Some(self.xmin.map_or(x, |current| current.min(x)));
        self.xmax = Some(self.xmax.map_or(x, |current| current.max(x)));
        self.ymin = Some(self.ymin.map_or(y, |current| current.min(y)));
        self.ymax = Some(self.ymax.map_or(y, |current| current.max(y)));
        Some(())
    }

    fn record_z(&mut self, z: f64) -> Option<()> {
        if !z.is_finite() {
            return None;
        }
        self.zmin = Some(self.zmin.map_or(z, |current| current.min(z)));
        self.zmax = Some(self.zmax.map_or(z, |current| current.max(z)));
        Some(())
    }

    fn record_m(&mut self, m: f64) -> Option<()> {
        if !m.is_finite() {
            return None;
        }
        self.mmin = Some(self.mmin.map_or(m, |current| current.min(m)));
        self.mmax = Some(self.mmax.map_or(m, |current| current.max(m)));
        Some(())
    }

    fn merge(&mut self, other: &GeometryBbox) {
        if let (Some(x), Some(y)) = (other.xmin, other.ymin) {
            let _ = self.record_xy(x, y);
        }
        if let (Some(x), Some(y)) = (other.xmax, other.ymax) {
            let _ = self.record_xy(x, y);
        }
        if let Some(z) = other.zmin {
            let _ = self.record_z(z);
        }
        if let Some(z) = other.zmax {
            let _ = self.record_z(z);
        }
        if let Some(m) = other.mmin {
            let _ = self.record_m(m);
        }
        if let Some(m) = other.mmax {
            let _ = self.record_m(m);
        }
    }
}

fn geometry_json_number(value: Option<f64>) -> serde_json::Value {
    value
        .and_then(serde_json::Number::from_f64)
        .map(serde_json::Value::Number)
        .unwrap_or(serde_json::Value::Null)
}

#[derive(Debug, Clone, Copy)]
enum WkbEndian {
    Big,
    Little,
}

#[derive(Debug, Clone, Copy)]
struct WkbDimensions {
    has_z: bool,
    has_m: bool,
}

struct WkbReader<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> WkbReader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    fn is_finished(&self) -> bool {
        self.offset == self.bytes.len()
    }

    fn read_geometry(&mut self, stats: &mut AppendGeometryStats) -> Option<()> {
        let endian = self.read_endian()?;
        let raw_type = self.read_u32(endian)?;
        let (base_type, dimensions) = wkb_geometry_type(raw_type)?;
        stats
            .types
            .insert(wkb_geometry_type_name(base_type, dimensions)?.to_string());

        match base_type {
            1 => self.read_point(endian, dimensions, stats),
            2 => self.read_line_string(endian, dimensions, stats),
            3 => self.read_polygon(endian, dimensions, stats),
            4..=7 => self.read_geometry_collection(endian, stats),
            _ => None,
        }
    }

    fn read_point(
        &mut self,
        endian: WkbEndian,
        dimensions: WkbDimensions,
        stats: &mut AppendGeometryStats,
    ) -> Option<()> {
        let x = self.read_f64(endian)?;
        let y = self.read_f64(endian)?;
        stats.bbox.record_xy(x, y)?;
        if dimensions.has_z {
            stats.bbox.record_z(self.read_f64(endian)?)?;
        }
        if dimensions.has_m {
            stats.bbox.record_m(self.read_f64(endian)?)?;
        }
        Some(())
    }

    fn read_line_string(
        &mut self,
        endian: WkbEndian,
        dimensions: WkbDimensions,
        stats: &mut AppendGeometryStats,
    ) -> Option<()> {
        let count = self.read_count(endian, 16)?;
        for _ in 0..count {
            self.read_point(endian, dimensions, stats)?;
        }
        Some(())
    }

    fn read_polygon(
        &mut self,
        endian: WkbEndian,
        dimensions: WkbDimensions,
        stats: &mut AppendGeometryStats,
    ) -> Option<()> {
        let ring_count = self.read_count(endian, 4)?;
        for _ in 0..ring_count {
            self.read_line_string(endian, dimensions, stats)?;
        }
        Some(())
    }

    fn read_geometry_collection(
        &mut self,
        endian: WkbEndian,
        stats: &mut AppendGeometryStats,
    ) -> Option<()> {
        let count = self.read_count(endian, 5)?;
        for _ in 0..count {
            self.read_geometry(stats)?;
        }
        Some(())
    }

    fn read_count(&mut self, endian: WkbEndian, min_item_bytes: usize) -> Option<usize> {
        let count = usize::try_from(self.read_u32(endian)?).ok()?;
        if count > self.bytes.len().saturating_sub(self.offset) / min_item_bytes {
            return None;
        }
        Some(count)
    }

    fn read_endian(&mut self) -> Option<WkbEndian> {
        match self.read_u8()? {
            0 => Some(WkbEndian::Big),
            1 => Some(WkbEndian::Little),
            _ => None,
        }
    }

    fn read_u8(&mut self) -> Option<u8> {
        let value = *self.bytes.get(self.offset)?;
        self.offset += 1;
        Some(value)
    }

    fn read_u32(&mut self, endian: WkbEndian) -> Option<u32> {
        let bytes: [u8; 4] = self.read_bytes::<4>()?.try_into().ok()?;
        Some(match endian {
            WkbEndian::Big => u32::from_be_bytes(bytes),
            WkbEndian::Little => u32::from_le_bytes(bytes),
        })
    }

    fn read_f64(&mut self, endian: WkbEndian) -> Option<f64> {
        let bytes: [u8; 8] = self.read_bytes::<8>()?.try_into().ok()?;
        Some(match endian {
            WkbEndian::Big => f64::from_be_bytes(bytes),
            WkbEndian::Little => f64::from_le_bytes(bytes),
        })
    }

    fn read_bytes<const N: usize>(&mut self) -> Option<&'a [u8]> {
        let end = self.offset.checked_add(N)?;
        let bytes = self.bytes.get(self.offset..end)?;
        self.offset = end;
        Some(bytes)
    }
}

fn wkb_geometry_type(raw: u32) -> Option<(u32, WkbDimensions)> {
    let has_ewkb_z = raw & 0x8000_0000 != 0;
    let has_ewkb_m = raw & 0x4000_0000 != 0;
    if has_ewkb_z || has_ewkb_m {
        let base = raw & 0x0000_ffff;
        return (1..=7).contains(&base).then_some((
            base,
            WkbDimensions {
                has_z: has_ewkb_z,
                has_m: has_ewkb_m,
            },
        ));
    }

    let dimension_code = raw / 1000;
    let base = raw % 1000;
    let dimensions = match dimension_code {
        0 => WkbDimensions {
            has_z: false,
            has_m: false,
        },
        1 => WkbDimensions {
            has_z: true,
            has_m: false,
        },
        2 => WkbDimensions {
            has_z: false,
            has_m: true,
        },
        3 => WkbDimensions {
            has_z: true,
            has_m: true,
        },
        _ => return None,
    };
    (1..=7).contains(&base).then_some((base, dimensions))
}

fn wkb_geometry_type_name(base: u32, dimensions: WkbDimensions) -> Option<&'static str> {
    let suffix = match (dimensions.has_z, dimensions.has_m) {
        (false, false) => "",
        (true, false) => "_z",
        (false, true) => "_m",
        (true, true) => "_zm",
    };
    let base = match base {
        1 => "point",
        2 => "linestring",
        3 => "polygon",
        4 => "multipoint",
        5 => "multilinestring",
        6 => "multipolygon",
        7 => "geometrycollection",
        _ => return None,
    };
    match (base, suffix) {
        ("point", "") => Some("point"),
        ("point", "_z") => Some("point_z"),
        ("point", "_m") => Some("point_m"),
        ("point", "_zm") => Some("point_zm"),
        ("linestring", "") => Some("linestring"),
        ("linestring", "_z") => Some("linestring_z"),
        ("linestring", "_m") => Some("linestring_m"),
        ("linestring", "_zm") => Some("linestring_zm"),
        ("polygon", "") => Some("polygon"),
        ("polygon", "_z") => Some("polygon_z"),
        ("polygon", "_m") => Some("polygon_m"),
        ("polygon", "_zm") => Some("polygon_zm"),
        ("multipoint", "") => Some("multipoint"),
        ("multipoint", "_z") => Some("multipoint_z"),
        ("multipoint", "_m") => Some("multipoint_m"),
        ("multipoint", "_zm") => Some("multipoint_zm"),
        ("multilinestring", "") => Some("multilinestring"),
        ("multilinestring", "_z") => Some("multilinestring_z"),
        ("multilinestring", "_m") => Some("multilinestring_m"),
        ("multilinestring", "_zm") => Some("multilinestring_zm"),
        ("multipolygon", "") => Some("multipolygon"),
        ("multipolygon", "_z") => Some("multipolygon_z"),
        ("multipolygon", "_m") => Some("multipolygon_m"),
        ("multipolygon", "_zm") => Some("multipolygon_zm"),
        ("geometrycollection", "") => Some("geometrycollection"),
        ("geometrycollection", "_z") => Some("geometrycollection_z"),
        ("geometrycollection", "_m") => Some("geometrycollection_m"),
        ("geometrycollection", "_zm") => Some("geometrycollection_zm"),
        _ => None,
    }
}

fn record_signed_values<T>(
    stats: &mut AppendColumnStats,
    array: &datafusion::arrow::array::PrimitiveArray<T>,
    row_validity: Option<&[bool]>,
) where
    T: datafusion::arrow::datatypes::ArrowPrimitiveType,
    T::Native: Into<i128>,
{
    for row in 0..array.len() {
        if append_stats_row_valid(array, row, row_validity) {
            stats.record_value(StatsValue::Int(array.value(row).into()));
        }
    }
}

fn record_unsigned_values<T>(
    stats: &mut AppendColumnStats,
    array: &datafusion::arrow::array::PrimitiveArray<T>,
    row_validity: Option<&[bool]>,
) where
    T: datafusion::arrow::datatypes::ArrowPrimitiveType,
    T::Native: Into<u128>,
{
    for row in 0..array.len() {
        if append_stats_row_valid(array, row, row_validity) {
            stats.record_value(StatsValue::UInt(array.value(row).into()));
        }
    }
}

fn uint128_from_i256(value: i256) -> Option<u128> {
    let (low, high) = value.to_parts();
    (high == 0).then_some(low)
}

fn append_stats_type_error(
    field_id: ColumnId,
    actual: &DataType,
    expected: &str,
) -> DataFusionError {
    DataFusionError::Plan(format!(
        "DuckLake append stats expected {expected} array for field_id {}, found {actual}",
        field_id.0
    ))
}

/// Formats a float stat as DuckDB does: the shortest digits that read back
/// as the value, in scientific notation when the exponent is below -4 or
/// above 15, and with `.0` on a whole number.
fn format_duckdb_float(value: f64) -> String {
    if value.is_nan() {
        return "nan".to_string();
    }
    if value.is_infinite() {
        return if value > 0.0 { "inf" } else { "-inf" }.to_string();
    }
    let scientific = format!("{value:e}");
    let (mantissa, exponent) = scientific
        .split_once('e')
        .unwrap_or((scientific.as_str(), "0"));
    let exponent = exponent.parse::<i32>().unwrap_or(0);
    if value != 0.0 && !(-4..16).contains(&exponent) {
        let sign = if exponent < 0 { '-' } else { '+' };
        return format!("{mantissa}e{sign}{:02}", exponent.unsigned_abs());
    }
    let fixed = value.to_string();
    if fixed.contains('.') {
        fixed
    } else {
        format!("{fixed}.0")
    }
}

/// A float32 stat as the double nearest its shortest digits, so that it is
/// written with those digits, as DuckDB writes it.
fn float32_stat(value: f32) -> f64 {
    format!("{value:e}")
        .parse::<f64>()
        .unwrap_or(f64::from(value))
}

fn format_stats_value(value: &StatsValue) -> String {
    match value {
        StatsValue::Bool(value) => {
            if *value {
                "1".to_string()
            } else {
                "0".to_string()
            }
        }
        StatsValue::Int(value) => value.to_string(),
        StatsValue::UInt(value) => value.to_string(),
        StatsValue::Float(value) => format_duckdb_float(*value),
        StatsValue::Decimal { unscaled, scale } => format_decimal(*unscaled, *scale),
        StatsValue::Decimal256 {
            negative,
            digits,
            scale,
        } => format_decimal_digits(*negative, digits, *scale),
        StatsValue::DateDays(value) => format_date_days(*value),
        StatsValue::TimeNanos(value) => format_time_nanos(*value),
        StatsValue::TimestampNanos(value) => format_timestamp_nanos(*value),
        StatsValue::Interval {
            months,
            days,
            nanoseconds,
        } => format_interval(*months, *days, *nanoseconds),
        StatsValue::String(value) => value.clone(),
        StatsValue::Bytes(value) => hex_encode(value),
        StatsValue::Uuid(value) => hex_encode(value),
    }
}

/// Encodes a min/max value for `ducklake_file_column_stats` /
/// `ducklake_table_column_stats`, matching DuckDB's on-disk statistics
/// encoding. This differs from [`format_stats_value`] (used for partition
/// values, which DuckDB encodes differently for some types) in four ways
/// verified against the DuckDB DuckLake extension:
/// - UUID is rendered as the canonical hyphenated string, not bare hex.
/// - BLOB is uppercase hex.
/// - `TIMESTAMPTZ` carries the UTC offset (`+00`); `StatsValue::TimestampNanos`
///   does not retain tz-ness, so the type is required here.
/// - `FLOAT` (32-bit) is rendered with 32-bit precision rather than the widened
///   f64 shortest representation.
fn format_file_stats_value(value: &StatsValue, ducklake_type: &DuckLakeType) -> String {
    match value {
        StatsValue::Uuid(bytes) => format_uuid_canonical(bytes),
        StatsValue::Bytes(bytes) => hex_encode_upper(bytes),
        StatsValue::TimestampNanos(nanos)
            if matches!(
                ducklake_type,
                DuckLakeType::TimestampTz | DuckLakeType::TimestampTzNs
            ) =>
        {
            format_timestamptz_nanos(*nanos)
        }
        StatsValue::Float(value) if matches!(ducklake_type, DuckLakeType::Float32) => {
            format_duckdb_float(float32_stat(*value as f32))
        }
        _ => format_stats_value(value),
    }
}

/// Renders a UTC-normalized timestamp as DuckDB encodes `TIMESTAMPTZ`
/// statistics: the plain timestamp string with a trailing `+00` offset.
/// Infinity sentinels are passed through without an offset.
fn format_timestamptz_nanos(nanos_since_epoch: i128) -> String {
    let base = format_timestamp_nanos(nanos_since_epoch);
    if base == "infinity" || base == "-infinity" {
        base
    } else {
        format!("{base}+00")
    }
}

fn format_decimal(unscaled: i128, scale: u8) -> String {
    let unscaled = unscaled.to_string();
    let negative = unscaled.starts_with('-');
    let digits = unscaled.trim_start_matches('-');
    format_decimal_digits(negative, digits, scale)
}

fn format_decimal_digits(negative: bool, digits: &str, scale: u8) -> String {
    if scale == 0 {
        return if negative {
            format!("-{digits}")
        } else {
            digits.to_string()
        };
    }

    let mut digits = digits.to_string();
    let scale = scale as usize;
    if digits.len() <= scale {
        digits = format!("{digits:0>width$}", width = scale + 1);
    }
    let split = digits.len() - scale;
    let sign = if negative { "-" } else { "" };
    format!("{sign}{}.{}", &digits[..split], &digits[split..])
}

fn decimal256_stats_value(unscaled: i256, scale: u8) -> Option<StatsValue> {
    StatsValue::decimal256_from_unscaled_str(&unscaled.to_string(), scale).ok()
}

fn format_date_days(days_since_epoch: i64) -> String {
    if days_since_epoch == i64::MIN {
        return "-infinity".to_string();
    }
    if days_since_epoch == i64::MAX {
        return "infinity".to_string();
    }
    let (year, month, day) = civil_from_days(days_since_epoch);
    // DuckDB renders pre-Gregorian dates with a proleptic-year " (BC)" suffix,
    // mapping astronomical year <= 0 to the historical BC year (1 - year), which
    // mirrors parse_civil_date_prefix on the read side.
    if year <= 0 {
        let bc_year = 1 - year;
        format!("{bc_year:04}-{month:02}-{day:02} (BC)")
    } else {
        format!("{year:04}-{month:02}-{day:02}")
    }
}

fn format_time_nanos(nanos_since_midnight: i128) -> String {
    let day_nanos = 86_400_i128 * 1_000_000_000;
    let nanos_since_midnight = nanos_since_midnight.rem_euclid(day_nanos);
    let seconds = nanos_since_midnight.div_euclid(1_000_000_000);
    let nanos = nanos_since_midnight.rem_euclid(1_000_000_000);
    let hour = seconds / 3_600;
    let minute = (seconds % 3_600) / 60;
    let second = seconds % 60;
    if nanos == 0 {
        format!("{hour:02}:{minute:02}:{second:02}")
    } else {
        let fraction = format!("{nanos:09}");
        let fraction = fraction.trim_end_matches('0');
        format!("{hour:02}:{minute:02}:{second:02}.{fraction}")
    }
}

fn format_timestamp_nanos(nanos_since_epoch: i128) -> String {
    if nanos_since_epoch == i128::MIN {
        return "-infinity".to_string();
    }
    if nanos_since_epoch == i128::MAX {
        return "infinity".to_string();
    }
    let seconds = nanos_since_epoch.div_euclid(1_000_000_000);
    let nanos = nanos_since_epoch.rem_euclid(1_000_000_000);
    let days = i64::try_from(seconds.div_euclid(86_400)).unwrap_or_else(|_| {
        if seconds.is_negative() {
            i64::MIN
        } else {
            i64::MAX
        }
    });
    let seconds_of_day = i64::try_from(seconds.rem_euclid(86_400)).unwrap_or(0);
    let (year, month, day) = civil_from_days(days);
    let hour = seconds_of_day / 3_600;
    let minute = (seconds_of_day % 3_600) / 60;
    let second = seconds_of_day % 60;
    if nanos == 0 {
        format!("{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}")
    } else {
        let fraction = format!("{nanos:09}");
        let fraction = fraction.trim_end_matches('0');
        format!("{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}.{fraction}")
    }
}

fn format_interval(months: i32, days: i32, nanoseconds: i64) -> String {
    let mut parts = Vec::new();
    if months != 0 {
        parts.push(format!("{months} months"));
    }
    if days != 0 {
        parts.push(format!("{days} days"));
    }
    if nanoseconds != 0 {
        parts.push(format!("{nanoseconds} nanoseconds"));
    }
    if parts.is_empty() {
        "0 days".to_string()
    } else {
        parts.join(" ")
    }
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

/// Uppercase hex, matching DuckDB's BLOB statistics encoding
/// (e.g. `68656C6C6F`).
fn hex_encode_upper(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

fn append_hive_path_prefix_for_key(
    metadata: &ducklake_catalog::CatalogMetadata,
    plan: &TableScanPlan,
    partition_template: Option<&AppendPartitionCollector>,
    partition_key: &[Option<String>],
) -> Result<Option<String>> {
    let Some(partition_template) = partition_template else {
        return Ok(None);
    };
    if !hive_file_pattern_enabled(metadata, plan) {
        return Ok(None);
    }
    partition_template
        .hive_path_prefix_for_key(partition_key)
        .map(Some)
}

fn append_hive_path_prefix_for_file_group(
    metadata: &ducklake_catalog::CatalogMetadata,
    plan: &TableScanPlan,
    partition_template: Option<&AppendPartitionCollector>,
    partition_values_by_file: &HashMap<DataFileId, Vec<&ResolvedFilePartitionValue>>,
    files: &[ResolvedFile],
) -> Result<Option<String>> {
    let Some(partition_template) = partition_template else {
        return Ok(None);
    };
    if !hive_file_pattern_enabled(metadata, plan) {
        return Ok(None);
    }
    for file in files {
        let Some(values) = partition_values_by_file.get(&file.data.data_file_id) else {
            continue;
        };
        if let Some(key) = partition_template.partition_key_from_file_values(values) {
            return partition_template.hive_path_prefix_for_key(&key).map(Some);
        }
    }
    Ok(None)
}

fn hive_file_pattern_enabled(
    metadata: &ducklake_catalog::CatalogMetadata,
    plan: &TableScanPlan,
) -> bool {
    scoped_metadata_value(
        metadata,
        "hive_file_pattern",
        plan.schema_entry.schema_id.0,
        plan.table.table_id.0,
    )
    .map(metadata_bool_value)
    .unwrap_or(true)
}

fn append_file_relative_path(
    _plan: &TableScanPlan,
    _data_file_id: DataFileId,
    hive_path_prefix: Option<&str>,
) -> String {
    let file_name = format!("ducklake-{}.parquet", Uuid::now_v7());
    match hive_path_prefix {
        Some(prefix) => format!("{prefix}{file_name}"),
        None => file_name,
    }
}

#[derive(Clone, Debug)]
struct DuckLakeObjectStoreReader {
    store: Arc<dyn ObjectStore>,
    path: ObjectStorePath,
    file_size: u64,
    footer_size_hint: Option<usize>,
}

impl DuckLakeObjectStoreReader {
    fn new(store: Arc<dyn ObjectStore>, path: ObjectStorePath, file_size: u64) -> Self {
        Self {
            store,
            path,
            file_size,
            footer_size_hint: None,
        }
    }

    fn with_footer_size_hint(mut self, footer_size_hint: usize) -> Self {
        self.footer_size_hint = Some(footer_size_hint);
        self
    }
}

impl AsyncFileReader for DuckLakeObjectStoreReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, ParquetResult<Bytes>> {
        self.store
            .get_range(&self.path, range)
            .map_err(parquet_object_store_error)
            .boxed()
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, ParquetResult<Vec<Bytes>>> {
        async move {
            self.store
                .get_ranges(&self.path, &ranges)
                .await
                .map_err(parquet_object_store_error)
        }
        .boxed()
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, ParquetResult<Arc<ParquetMetaData>>> {
        async move {
            let file_size = self.file_size;
            let metadata = ParquetMetaDataReader::new()
                .with_arrow_reader_options(options)
                .with_prefetch_hint(self.footer_size_hint)
                .load_and_finish(self, file_size)
                .await?;
            Ok(Arc::new(metadata))
        }
        .boxed()
    }
}

fn parquet_object_store_error(error: ObjectStoreError) -> ParquetError {
    ParquetError::External(Box::new(error))
}

async fn physical_schema_for_file_for_scan(
    state: &dyn Session,
    file: &ResolvedFile,
) -> Result<FilePhysicalSchema> {
    let resolved_path = resolve_object_store_path(&file.resolved_path).map_err(to_df_err)?;
    if resolved_path.is_local {
        return physical_schema_for_file(file).map_err(to_df_err);
    }
    if !file.data.file_format.eq_ignore_ascii_case("parquet") {
        return Err(to_df_err(StorageError::Unsupported(format!(
            "file format {}",
            file.data.file_format
        ))));
    }

    let object_store_url = ObjectStoreUrl::parse(&resolved_path.object_store_url)?;
    let store = state.runtime_env().object_store(&object_store_url)?;
    let mut reader = DuckLakeObjectStoreReader::new(
        store,
        ObjectStorePath::from(resolved_path.object_path),
        file.data.file_size_bytes as u64,
    );
    if let Some(footer_size) = file
        .data
        .footer_size
        .and_then(|footer_size| usize::try_from(footer_size).ok())
    {
        reader = reader.with_footer_size_hint(footer_size);
    }

    let builder = ParquetRecordBatchStreamBuilder::new(reader)
        .await
        .map_err(|err| DataFusionError::External(Box::new(err)))?;
    physical_schema_from_arrow_schema(builder.schema().as_ref(), file).map_err(to_df_err)
}

async fn read_path_bytes_for_scan(runtime: &RuntimeEnv, path: &str) -> Result<Bytes> {
    let resolved_path = resolve_object_store_path(path).map_err(to_df_err)?;
    if resolved_path.is_local {
        return std::fs::read(resolved_path.object_path)
            .map(Bytes::from)
            .map_err(|err| {
                DataFusionError::External(Box::new(StorageError::Backend(err.to_string())))
            });
    }

    let object_store_url = ObjectStoreUrl::parse(&resolved_path.object_store_url)?;
    let store = runtime.object_store(&object_store_url)?;
    let location = ObjectStorePath::from(resolved_path.object_path);
    let result = store
        .get(&location)
        .await
        .map_err(|err| DataFusionError::External(Box::new(err)))?;
    result
        .bytes()
        .await
        .map_err(|err| DataFusionError::External(Box::new(err)))
}

fn arrow_schema_of(schema: &TableSchema) -> Result<SchemaRef> {
    let fields = schema
        .columns
        .iter()
        .map(arrow_field_of)
        .collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(Schema::new(fields)))
}

fn arrow_schema_of_with_virtual_columns(schema: &TableSchema) -> Result<SchemaRef> {
    let mut fields = schema
        .columns
        .iter()
        .map(arrow_field_of)
        .collect::<Result<Vec<_>>>()?;
    fields.extend([
        Arc::new(Field::new(VIRTUAL_COLUMN_NAMES[0], DataType::Utf8, false)),
        Arc::new(Field::new(VIRTUAL_COLUMN_NAMES[1], DataType::Int64, false)),
        Arc::new(Field::new(VIRTUAL_COLUMN_NAMES[2], DataType::UInt64, false)),
        Arc::new(Field::new(VIRTUAL_COLUMN_NAMES[3], DataType::Int64, true)),
        Arc::new(Field::new(VIRTUAL_COLUMN_NAMES[4], DataType::Int64, true)),
    ]);
    Ok(Arc::new(Schema::new_with_metadata(
        fields,
        HashMap::from([(
            DUCKLAKE_VIRTUAL_SCHEMA_METADATA_KEY.to_string(),
            DUCKLAKE_VIRTUAL_SCHEMA_METADATA_VALUE.to_string(),
        )]),
    )))
}

#[derive(Clone)]
pub(crate) struct VirtualFileContext {
    output_schema: SchemaRef,
    file_index: u64,
    snapshot_null_after: Option<SnapshotId>,
}

struct VirtualColumnValues {
    filename: String,
    file_row_numbers: Vec<i64>,
    file_indices: Vec<u64>,
    rowids: Vec<Option<i64>>,
    snapshot_ids: Vec<Option<i64>>,
}

impl VirtualColumnValues {
    fn new(filename: String, capacity: usize) -> Self {
        Self {
            filename,
            file_row_numbers: Vec::with_capacity(capacity),
            file_indices: Vec::with_capacity(capacity),
            rowids: Vec::with_capacity(capacity),
            snapshot_ids: Vec::with_capacity(capacity),
        }
    }

    fn push_explicit(
        &mut self,
        file_position: i64,
        file_index: u64,
        rowid: Option<i64>,
        snapshot_id: Option<i64>,
    ) {
        self.file_row_numbers.push(file_position);
        self.file_indices.push(file_index);
        self.rowids.push(rowid);
        self.snapshot_ids.push(snapshot_id);
    }
}

pub(crate) struct MaterializedFileBatch {
    pub(crate) batch: RecordBatch,
    snapshot_values: Option<ArrayRef>,
    row_id_values: Option<ArrayRef>,
}

#[allow(clippy::too_many_arguments)]
async fn read_materialized_file_batches_with_snapshots(
    runtime: &RuntimeEnv,
    file: &ResolvedFile,
    table_schema: &TableSchema,
    logical_schema: &SchemaRef,
    read_snapshot: ducklake_catalog::SnapshotId,
    remap: &ducklake_catalog::FileRemap,
    physical: &FilePhysicalSchema,
    file_partition_values: &[&ResolvedFilePartitionValue],
    include_row_id_values: bool,
) -> Result<Vec<MaterializedFileBatch>> {
    read_materialized_file_batch_entries(
        runtime,
        file,
        table_schema,
        logical_schema,
        read_snapshot,
        remap,
        physical,
        file_partition_values,
        None,
        true,
        include_row_id_values,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn read_materialized_file_batch_entries(
    runtime: &RuntimeEnv,
    file: &ResolvedFile,
    table_schema: &TableSchema,
    logical_schema: &SchemaRef,
    read_snapshot: ducklake_catalog::SnapshotId,
    remap: &ducklake_catalog::FileRemap,
    physical: &FilePhysicalSchema,
    file_partition_values: &[&ResolvedFilePartitionValue],
    virtual_context: Option<&VirtualFileContext>,
    include_snapshot_values: bool,
    include_row_id_values: bool,
    limit: Option<usize>,
) -> Result<Vec<MaterializedFileBatch>> {
    let deleted_positions = read_delete_positions(runtime, file, read_snapshot).await?;
    let parquet_bytes = read_path_bytes_for_scan(runtime, &file.resolved_path).await?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(parquet_bytes)
        .map_err(|err| DataFusionError::External(Box::new(err)))?;
    let reader = builder
        .build()
        .map_err(|err| DataFusionError::External(Box::new(err)))?;

    let mut batches = Vec::new();
    let mut row_offset = 0_i64;
    let mut kept_rows = 0_usize;
    for batch in reader {
        let batch = batch.map_err(|err| DataFusionError::External(Box::new(err)))?;
        let use_internal_snapshot_column = file.snapshot_row_filter.is_some()
            || (file.data.partial_max.is_some()
                && (include_snapshot_values || virtual_context.is_some()));
        let snapshot_idx = if use_internal_snapshot_column {
            Some(
                batch
                    .schema()
                    .index_of(DUCKLAKE_INTERNAL_SNAPSHOT_COLUMN)
                    .map_err(|_| {
                        DataFusionError::Plan(format!(
                            "DuckLake partial file {} has no _ducklake_internal_snapshot_id column",
                            file.resolved_path
                        ))
                    })?,
            )
        } else {
            None
        };
        let row_id_idx = if include_row_id_values || virtual_context.is_some() {
            batch
                .schema()
                .index_of(DUCKLAKE_INTERNAL_ROW_ID_COLUMN)
                .ok()
        } else {
            None
        };
        let mut keep = Vec::with_capacity(batch.num_rows());
        let mut snapshot_values =
            include_snapshot_values.then(|| Vec::with_capacity(batch.num_rows()));
        let mut row_id_values = include_row_id_values.then(|| Vec::with_capacity(batch.num_rows()));
        let mut virtual_values = virtual_context
            .map(|_| VirtualColumnValues::new(file.resolved_path.clone(), batch.num_rows()));
        for row in 0..batch.num_rows() {
            let file_position = row_offset + row as i64;
            let row_snapshot = match snapshot_idx {
                Some(idx) => snapshot_value_at(batch.column(idx), row)?,
                None => file.data.validity.begin.0,
            };
            let row_visible =
                row_snapshot <= read_snapshot.0 && !deleted_positions.contains_key(&file_position);
            keep.push(row_visible);
            if row_visible {
                if let Some(snapshot_values) = &mut snapshot_values {
                    snapshot_values.push(row_snapshot);
                }
                let row_id = row_id_value_for_row(
                    &batch,
                    row_id_idx,
                    row,
                    file.data.row_id_start,
                    file_position,
                )?;
                if let Some(row_id_values) = &mut row_id_values {
                    row_id_values.push(row_id);
                }
                if let (Some(context), Some(values)) = (virtual_context, virtual_values.as_mut()) {
                    values.push_explicit(
                        file_position,
                        context.file_index,
                        row_id,
                        virtual_snapshot_id(row_snapshot, context),
                    );
                }
            }
        }
        row_offset += batch.num_rows() as i64;

        let mask = BooleanArray::from(keep);
        let filtered = filter_record_batch(&batch, &mask)?;
        if filtered.num_rows() == 0 {
            continue;
        }
        let mut logical_batch = remap_batch_to_schema(
            &filtered,
            table_schema,
            logical_schema,
            remap,
            physical,
            file_partition_values,
        )?;
        if let (Some(context), Some(values)) = (virtual_context, virtual_values) {
            logical_batch = append_virtual_columns(logical_batch, context, values)?;
        }
        kept_rows = kept_rows.saturating_add(logical_batch.num_rows());
        batches.push(MaterializedFileBatch {
            batch: logical_batch,
            snapshot_values: snapshot_values
                .map(|values| Arc::new(Int64Array::from(values)) as ArrayRef),
            row_id_values: row_id_values
                .map(|values| Arc::new(Int64Array::from(values)) as ArrayRef),
        });
        if limit.is_some_and(|limit| kept_rows >= limit) {
            break;
        }
    }

    Ok(batches)
}

fn append_virtual_columns(
    batch: RecordBatch,
    context: &VirtualFileContext,
    values: VirtualColumnValues,
) -> Result<RecordBatch> {
    if batch.num_rows() != values.file_row_numbers.len() {
        return Err(DataFusionError::Plan(
            "DuckLake virtual column row count mismatch".into(),
        ));
    }

    let mut columns = batch.columns().to_vec();
    columns.push(Arc::new(StringArray::from(vec![values.filename; batch.num_rows()])) as ArrayRef);
    columns.push(Arc::new(Int64Array::from(values.file_row_numbers)) as ArrayRef);
    columns.push(Arc::new(UInt64Array::from(values.file_indices)) as ArrayRef);
    columns.push(Arc::new(Int64Array::from(values.rowids)) as ArrayRef);
    columns.push(Arc::new(Int64Array::from(values.snapshot_ids)) as ArrayRef);
    RecordBatch::try_new(Arc::clone(&context.output_schema), columns).map_err(DataFusionError::from)
}

fn virtual_snapshot_id(row_snapshot: i64, context: &VirtualFileContext) -> Option<i64> {
    if context
        .snapshot_null_after
        .is_some_and(|snapshot| row_snapshot > snapshot.0)
    {
        None
    } else {
        Some(row_snapshot)
    }
}

pub(crate) async fn read_delete_positions(
    runtime: &RuntimeEnv,
    file: &ResolvedFile,
    read_snapshot: ducklake_catalog::SnapshotId,
) -> Result<DeletePositionMap> {
    let mut deleted = DeletePositionMap::new();
    for deletion in &file.inlined_deletions {
        if deletion.begin_snapshot.0 <= read_snapshot.0 {
            if deletion.row_id < 0 {
                return Err(DataFusionError::Plan(format!(
                    "DuckLake inlined delete for data file {} contains negative row position {}",
                    file.data.data_file_id.0, deletion.row_id
                )));
            }
            deleted.insert(deletion.row_id, deletion.begin_snapshot);
        }
    }

    let Some(delete) = &file.delete else {
        return Ok(deleted);
    };
    match &delete.format {
        DeleteFormat::Parquet => {}
        DeleteFormat::Puffin => {
            let delete_path = file.resolved_delete_path.as_ref().ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "DuckLake delete file {} has no resolved path",
                    delete.delete_file_id.0
                ))
            })?;
            let bytes = read_path_bytes_for_scan(runtime, delete_path).await?;
            for vector in puffin_deletion_vectors(&bytes, delete_path)? {
                // A vector written at a later snapshot holds the earlier
                // deletes too, so the first snapshot seen for a row stays.
                if vector
                    .snapshot
                    .is_some_and(|snapshot| snapshot.0 > read_snapshot.0)
                {
                    continue;
                }
                let begin_snapshot = vector.snapshot.unwrap_or(delete.validity.begin);
                for position in vector.positions {
                    deleted
                        .entry(position)
                        .and_modify(|existing: &mut SnapshotId| {
                            if begin_snapshot.0 < existing.0 {
                                *existing = begin_snapshot;
                            }
                        })
                        .or_insert(begin_snapshot);
                }
            }
            return Ok(deleted);
        }
        DeleteFormat::Unknown(format) => {
            return Err(DataFusionError::NotImplemented(format!(
                "DuckLake delete file format {format} is not supported"
            )));
        }
    }

    let delete_path = file.resolved_delete_path.as_ref().ok_or_else(|| {
        DataFusionError::Plan(format!(
            "DuckLake delete file {} has no resolved path",
            delete.delete_file_id.0
        ))
    })?;
    let parquet_bytes = read_path_bytes_for_scan(runtime, delete_path).await?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(parquet_bytes)
        .map_err(|err| DataFusionError::External(Box::new(err)))?;
    let reader = builder
        .build()
        .map_err(|err| DataFusionError::External(Box::new(err)))?;

    let mut last_position = None;
    for batch in reader {
        let batch = batch.map_err(|err| DataFusionError::External(Box::new(err)))?;
        let pos_idx = batch.schema().index_of("pos").or_else(|_| {
            if batch.num_columns() > 1 {
                Ok(1)
            } else {
                Err(datafusion::arrow::error::ArrowError::SchemaError(
                    "DuckLake delete file has no pos column".into(),
                ))
            }
        })?;
        let snapshot_idx = batch
            .schema()
            .index_of("_ducklake_internal_snapshot_id")
            .ok();

        for row in 0..batch.num_rows() {
            let position = position_value_at(batch.column(pos_idx), row)?;
            if position < 0 {
                return Err(DataFusionError::Plan(format!(
                    "DuckLake delete file {delete_path} contains negative row position {position}"
                )));
            }
            if last_position.is_some_and(|last| position <= last) {
                return Err(DataFusionError::Plan(format!(
                    "DuckLake delete file {delete_path} row positions must be sorted and unique"
                )));
            }
            last_position = Some(position);

            let visible = match snapshot_idx {
                Some(idx) => snapshot_value_at(batch.column(idx), row)? <= read_snapshot.0,
                None => true,
            };
            if visible {
                let begin_snapshot = match snapshot_idx {
                    Some(idx) => SnapshotId(snapshot_value_at(batch.column(idx), row)?),
                    None => delete.validity.begin,
                };
                deleted.insert(position, begin_snapshot);
            }
        }
    }

    Ok(deleted)
}

/// Magic bytes that open and close a Puffin file and its footer.
const PUFFIN_MAGIC: &[u8; 4] = b"PFA1";
/// Footer bytes around the payload: magic, payload size, flags, magic.
const PUFFIN_FOOTER_STRUCT_SIZE: usize = 16;
const PUFFIN_DELETION_VECTOR_BLOB_TYPE: &str = "deletion-vector-v1";
const PUFFIN_SNAPSHOT_PROPERTY: &str = "ducklake-snapshot-id";

/// One deletion vector of a delete file.
struct PuffinDeletionVector {
    /// The snapshot that deleted the rows this vector adds to the one
    /// before it. `None` for a file that holds a single vector, whose
    /// snapshot is the delete file's `begin_snapshot`.
    snapshot: Option<SnapshotId>,
    /// All rows deleted up to `snapshot`.
    positions: HashSet<i64>,
}

/// Reads the deletion vectors of a delete file: a Puffin file with one
/// cumulative vector per snapshot (DuckLake 1.1), or a single bare vector.
fn puffin_deletion_vectors(bytes: &[u8], delete_path: &str) -> Result<Vec<PuffinDeletionVector>> {
    let corrupt = |reason: &str| {
        DataFusionError::Plan(format!(
            "DuckLake Puffin file {delete_path} is corrupt: {reason}"
        ))
    };
    let size = bytes.len();
    let min_size = PUFFIN_MAGIC.len() + PUFFIN_FOOTER_STRUCT_SIZE;
    if size < min_size || &bytes[..4] != PUFFIN_MAGIC {
        return Ok(vec![PuffinDeletionVector {
            snapshot: None,
            positions: decode_deletion_vector(bytes, delete_path)?,
        }]);
    }

    if &bytes[size - 4..] != PUFFIN_MAGIC {
        return Err(corrupt("trailing magic mismatch"));
    }
    let u32_at = |offset: usize| {
        u32::from_le_bytes(bytes[offset..offset + 4].try_into().expect("four bytes"))
    };
    if u32_at(size - 8) != 0 {
        return Err(DataFusionError::NotImplemented(format!(
            "DuckLake Puffin file {delete_path} has footer flags that are not supported"
        )));
    }
    let payload_size = u32_at(size - 12) as usize;
    if payload_size > size - min_size {
        return Err(corrupt("footer payload size out of range"));
    }
    let payload_start = size - 12 - payload_size;
    if &bytes[payload_start - 4..payload_start] != PUFFIN_MAGIC {
        return Err(corrupt("footer magic mismatch"));
    }
    let blob_section_end = payload_start - 4;
    let footer: serde_json::Value =
        serde_json::from_slice(&bytes[payload_start..payload_start + payload_size])
            .map_err(|_| corrupt("failed to parse footer payload"))?;
    let blobs = footer
        .get("blobs")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| corrupt("footer has no \"blobs\" list"))?;

    let mut vectors = Vec::new();
    for blob in blobs {
        let blob_type = blob
            .get("type")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| corrupt("blob without a type"))?;
        if blob_type != PUFFIN_DELETION_VECTOR_BLOB_TYPE {
            continue;
        }
        let range = |key: &str| {
            blob.get(key)
                .and_then(serde_json::Value::as_u64)
                .and_then(|value| usize::try_from(value).ok())
                .ok_or_else(|| corrupt("blob offset/length out of range"))
        };
        let (offset, length) = (range("offset")?, range("length")?);
        if offset < PUFFIN_MAGIC.len()
            || length > blob_section_end
            || offset > blob_section_end - length
        {
            return Err(corrupt("blob offset/length out of range"));
        }
        let snapshot = match blob
            .get("properties")
            .and_then(|properties| properties.get(PUFFIN_SNAPSHOT_PROPERTY))
            .and_then(serde_json::Value::as_str)
        {
            Some(value) => Some(SnapshotId(value.parse::<i64>().map_err(|_| {
                corrupt(&format!(
                    "invalid {PUFFIN_SNAPSHOT_PROPERTY} property {value:?}"
                ))
            })?)),
            None => None,
        };
        vectors.push(PuffinDeletionVector {
            snapshot,
            positions: decode_deletion_vector(&bytes[offset..offset + length], delete_path)?,
        });
    }
    Ok(vectors)
}

/// Decodes one `deletion-vector-v1` blob into row positions.
fn decode_deletion_vector(bytes: &[u8], delete_path: &str) -> Result<HashSet<i64>> {
    if bytes.len() < 20 {
        return Err(DataFusionError::Plan(format!(
            "DuckLake Puffin deletion vector {delete_path} is too small"
        )));
    }

    let vector_size =
        u32::from_be_bytes(bytes[0..4].try_into().expect("slice length checked")) as usize;
    if vector_size + 8 != bytes.len() {
        return Err(DataFusionError::Plan(format!(
            "DuckLake Puffin deletion vector {delete_path} has invalid vector size"
        )));
    }

    let checksummed_start = 4;
    let checksummed_end = checksummed_start + vector_size;
    if &bytes[checksummed_start..checksummed_start + 4] != b"\xD1\xD3\x39\x64" {
        return Err(DataFusionError::Plan(format!(
            "DuckLake Puffin deletion vector {delete_path} has invalid magic bytes"
        )));
    }

    let stored_crc = u32::from_be_bytes(
        bytes[checksummed_end..checksummed_end + 4]
            .try_into()
            .expect("slice length checked"),
    );
    let computed_crc = crc32fast::hash(&bytes[checksummed_start..checksummed_end]);
    if stored_crc != computed_crc {
        return Err(DataFusionError::Plan(format!(
            "DuckLake Puffin deletion vector {delete_path} CRC mismatch"
        )));
    }

    let mut offset = checksummed_start + 4;
    let bitmap_count = u64::from_le_bytes(
        bytes[offset..offset + 8]
            .try_into()
            .expect("slice length checked"),
    );
    offset += 8;

    let mut deleted = HashSet::new();
    let mut cursor = Cursor::new(bytes);
    for _ in 0..bitmap_count {
        if offset + 4 > checksummed_end {
            return Err(DataFusionError::Plan(format!(
                "DuckLake Puffin deletion vector {delete_path} is truncated"
            )));
        }
        let high_bits = i32::from_le_bytes(
            bytes[offset..offset + 4]
                .try_into()
                .expect("slice length checked"),
        ) as i64;
        offset += 4;

        cursor.set_position(offset as u64);
        let bitmap = RoaringBitmap::deserialize_from(&mut cursor).map_err(|err| {
            DataFusionError::Plan(format!(
                "DuckLake Puffin deletion vector {delete_path} has invalid roaring bitmap: {err}"
            ))
        })?;
        offset = cursor.position() as usize;
        if offset > checksummed_end {
            return Err(DataFusionError::Plan(format!(
                "DuckLake Puffin deletion vector {delete_path} bitmap overruns payload"
            )));
        }
        for low_bits in bitmap {
            let position = (high_bits << 32) | i64::from(low_bits);
            deleted.insert(position);
        }
    }
    if offset != checksummed_end {
        return Err(DataFusionError::Plan(format!(
            "DuckLake Puffin deletion vector {delete_path} has trailing payload bytes"
        )));
    }

    Ok(deleted)
}

fn snapshot_value_at(array: &ArrayRef, row: usize) -> Result<i64> {
    position_value_at(array, row).map_err(|err| {
        DataFusionError::Plan(format!(
            "DuckLake _ducklake_internal_snapshot_id column must be int32 or int64: {err}"
        ))
    })
}

fn row_id_value_for_row(
    batch: &RecordBatch,
    row_id_idx: Option<usize>,
    row: usize,
    row_id_start: Option<i64>,
    file_position: i64,
) -> Result<Option<i64>> {
    if let Some(idx) = row_id_idx {
        let array = batch.column(idx);
        if array.is_null(row) {
            return Ok(None);
        }
        return position_value_at(array, row).map(Some).map_err(|err| {
            DataFusionError::Plan(format!(
                "DuckLake _ducklake_internal_row_id column must be int32 or int64: {err}"
            ))
        });
    }
    row_id_start
        .map(|start| {
            start
                .checked_add(file_position)
                .ok_or_else(|| DataFusionError::Execution("DuckLake virtual rowid overflow".into()))
        })
        .transpose()
}

fn position_value_at(array: &ArrayRef, row: usize) -> Result<i64> {
    if let Some(values) = array.as_any().downcast_ref::<Int64Array>() {
        if values.is_null(row) {
            return Err(DataFusionError::Plan(
                "DuckLake delete/snapshot position column cannot contain NULL".into(),
            ));
        }
        Ok(values.value(row))
    } else if let Some(values) = array.as_any().downcast_ref::<Int32Array>() {
        if values.is_null(row) {
            return Err(DataFusionError::Plan(
                "DuckLake delete/snapshot position column cannot contain NULL".into(),
            ));
        }
        Ok(i64::from(values.value(row)))
    } else {
        Err(DataFusionError::Plan(
            "DuckLake delete position column must be int32 or int64".into(),
        ))
    }
}

fn remap_inlined_batches_to_schema(
    batches: &[RecordBatch],
    source_schema: &TableSchema,
    target_schema: &TableSchema,
    logical_schema: &SchemaRef,
) -> Result<Vec<RecordBatch>> {
    let physical = inlined_physical_schema(source_schema);
    let remap = plan_file_remap(target_schema, &physical, is_valid_file_read_cast)
        .map_err(|err| DataFusionError::Plan(format!("DuckLake inlined schema remap: {err}")))?;
    batches
        .iter()
        .map(|batch| {
            remap_batch_to_schema(batch, target_schema, logical_schema, &remap, &physical, &[])
        })
        .collect()
}

fn remap_inlined_batches_to_schema_with_virtual_columns(
    batches: &[InlinedDataBatch],
    filename: &str,
    source_schema: &TableSchema,
    target_schema: &TableSchema,
    base_logical_schema: &SchemaRef,
    virtual_context: &VirtualFileContext,
) -> Result<Vec<RecordBatch>> {
    let physical = inlined_physical_schema(source_schema);
    let remap = plan_file_remap(target_schema, &physical, is_valid_file_read_cast)
        .map_err(|err| DataFusionError::Plan(format!("DuckLake inlined schema remap: {err}")))?;
    let mut remapped = Vec::with_capacity(batches.len());

    for batch in batches {
        let row_ids = batch.row_ids.as_ref().ok_or_else(|| {
            DataFusionError::NotImplemented(
                "DuckLake virtual columns are not supported for this inlined-data backend".into(),
            )
        })?;
        let begin_snapshots = batch.begin_snapshots.as_ref().ok_or_else(|| {
            DataFusionError::NotImplemented(
                "DuckLake virtual columns are not supported for this inlined-data backend".into(),
            )
        })?;
        if row_ids.len() != batch.batch.num_rows()
            || begin_snapshots.len() != batch.batch.num_rows()
        {
            return Err(DataFusionError::Plan(
                "DuckLake inlined metadata row count mismatch".into(),
            ));
        }

        let logical_batch = remap_batch_to_schema(
            &batch.batch,
            target_schema,
            base_logical_schema,
            &remap,
            &physical,
            &[],
        )?;
        let mut virtual_values =
            VirtualColumnValues::new(filename.to_string(), logical_batch.num_rows());
        for row in 0..logical_batch.num_rows() {
            let row_id = row_ids[row];
            virtual_values.push_explicit(
                row_id,
                virtual_context.file_index,
                Some(row_id),
                virtual_snapshot_id(begin_snapshots[row].0, virtual_context),
            );
        }
        remapped.push(append_virtual_columns(
            logical_batch,
            virtual_context,
            virtual_values,
        )?);
    }

    Ok(remapped)
}

fn inlined_physical_schema(schema: &TableSchema) -> FilePhysicalSchema {
    let mut by_field_id = HashMap::new();
    for field in &schema.columns {
        collect_inlined_physical_field(field, &mut by_field_id, &mut Vec::new());
    }
    FilePhysicalSchema { by_field_id }
}

fn collect_inlined_physical_field(
    field: &SchemaField,
    out: &mut HashMap<ColumnId, FilePhysicalColumn>,
    path: &mut Vec<String>,
) {
    path.push(field.name.clone());
    out.insert(
        field.field_id,
        FilePhysicalColumn {
            field_id: field.field_id,
            physical_name: field.name.clone(),
            physical_path: path.clone(),
            physical_type: field.type_name.clone(),
        },
    );
    for child in &field.children {
        collect_inlined_physical_field(child, out, path);
    }
    path.pop();
}

fn remap_batch_to_schema(
    batch: &RecordBatch,
    table_schema: &TableSchema,
    logical_schema: &SchemaRef,
    remap: &ducklake_catalog::FileRemap,
    physical: &FilePhysicalSchema,
    file_partition_values: &[&ResolvedFilePartitionValue],
) -> Result<RecordBatch> {
    if table_schema.columns.len() != logical_schema.fields().len() {
        return Err(DataFusionError::Plan(format!(
            "DuckLake logical schema has {} top-level fields but catalog schema has {}",
            logical_schema.fields().len(),
            table_schema.columns.len()
        )));
    }

    let partition_values = identity_partition_values_by_column(file_partition_values);
    let arrays = table_schema
        .columns
        .iter()
        .zip(logical_schema.fields())
        .map(|(schema_field, arrow_field)| {
            remap_field_to_array(
                schema_field,
                arrow_field,
                batch,
                remap,
                physical,
                &partition_values,
            )
        })
        .collect::<Result<Vec<_>>>()?;
    RecordBatch::try_new(Arc::clone(logical_schema), arrays).map_err(DataFusionError::from)
}

fn identity_partition_values_by_column(
    file_partition_values: &[&ResolvedFilePartitionValue],
) -> HashMap<ColumnId, Option<String>> {
    file_partition_values
        .iter()
        .filter(|value| value.transform == PartitionTransform::Identity)
        .map(|value| (value.column_id, value.partition_value.clone()))
        .collect()
}

fn partition_values_by_file(
    partition_values: &[ResolvedFilePartitionValue],
) -> HashMap<DataFileId, Vec<&ResolvedFilePartitionValue>> {
    let mut by_file: HashMap<DataFileId, Vec<&ResolvedFilePartitionValue>> = HashMap::new();
    for value in partition_values {
        by_file.entry(value.data_file_id).or_default().push(value);
    }
    by_file
}

fn remap_field_to_array(
    schema_field: &SchemaField,
    arrow_field: &FieldRef,
    batch: &RecordBatch,
    remap: &ducklake_catalog::FileRemap,
    physical: &FilePhysicalSchema,
    partition_values: &HashMap<ColumnId, Option<String>>,
) -> Result<ArrayRef> {
    remap_field_to_array_with_source(
        schema_field,
        arrow_field,
        None,
        batch.num_rows(),
        batch,
        remap,
        physical,
        partition_values,
    )
}

#[allow(clippy::too_many_arguments)]
fn remap_field_to_array_with_source(
    schema_field: &SchemaField,
    arrow_field: &FieldRef,
    source_array: Option<ArrayRef>,
    len: usize,
    batch: &RecordBatch,
    remap: &ducklake_catalog::FileRemap,
    physical: &FilePhysicalSchema,
    partition_values: &HashMap<ColumnId, Option<String>>,
) -> Result<ArrayRef> {
    if matches!(schema_field.ducklake_type, DuckLakeType::Variant) {
        return remap_variant_field(schema_field, source_array, len, batch, remap, physical);
    }
    match arrow_field.data_type() {
        DataType::Struct(fields) => remap_struct_field(
            schema_field,
            fields,
            arrow_field,
            source_array,
            len,
            batch,
            remap,
            physical,
            partition_values,
        ),
        DataType::List(value_field) => remap_list_field(
            schema_field,
            arrow_field,
            value_field,
            source_array,
            len,
            batch,
            remap,
            physical,
            partition_values,
        ),
        DataType::LargeList(value_field) => remap_large_list_field(
            schema_field,
            arrow_field,
            value_field,
            source_array,
            len,
            batch,
            remap,
            physical,
            partition_values,
        ),
        DataType::Map(entries_field, ordered) => remap_map_field(
            schema_field,
            arrow_field,
            entries_field,
            *ordered,
            source_array,
            len,
            batch,
            remap,
            physical,
            partition_values,
        ),
        _ => remap_source_to_array(
            remap_source(remap, schema_field.field_id)?,
            arrow_field.data_type(),
            source_array,
            len,
            batch,
            physical,
            partition_values,
        ),
    }
}

/// Reads a variant column in whatever form the file or inlined data holds it
/// and returns it unshredded.
fn remap_variant_field(
    schema_field: &SchemaField,
    source_array: Option<ArrayRef>,
    len: usize,
    batch: &RecordBatch,
    remap: &ducklake_catalog::FileRemap,
    physical: &FilePhysicalSchema,
) -> Result<ArrayRef> {
    let source = remap_source(remap, schema_field.field_id)?;
    match &source.source {
        FieldSource::Read { field_id } | FieldSource::ReadAndCast { field_id, .. } => {
            let array = match source_array {
                Some(array) => array,
                None => read_physical_array(
                    batch,
                    physical,
                    *field_id,
                    &crate::variant::variant_data_type(),
                )?,
            };
            crate::variant::canonical_variant_array(&array)
        }
        FieldSource::Default { value: None } => Ok(crate::variant::null_variant_array(len)),
        FieldSource::Default { value: Some(text) } => {
            crate::variant::string_variant_array(text, len)
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn remap_struct_field(
    schema_field: &SchemaField,
    fields: &datafusion::arrow::datatypes::Fields,
    arrow_field: &FieldRef,
    source_array: Option<ArrayRef>,
    len: usize,
    batch: &RecordBatch,
    remap: &ducklake_catalog::FileRemap,
    physical: &FilePhysicalSchema,
    partition_values: &HashMap<ColumnId, Option<String>>,
) -> Result<ArrayRef> {
    let parent = match materialized_source_array(
        remap_source(remap, schema_field.field_id)?,
        arrow_field.data_type(),
        source_array,
        len,
        batch,
        physical,
        partition_values,
    )? {
        Some(parent) => parent,
        None => return Ok(new_null_array(arrow_field.data_type(), len)),
    };
    let parent = parent
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| {
            DataFusionError::Plan(format!(
                "DuckLake physical field_id {} is not a struct array",
                schema_field.field_id.0
            ))
        })?;
    if schema_field.children.len() != fields.len() {
        return Err(DataFusionError::Plan(format!(
            "DuckLake struct field {} has {} catalog children but {} Arrow children",
            schema_field.name,
            schema_field.children.len(),
            fields.len()
        )));
    }

    let nulls = parent.nulls().cloned();
    let arrays = schema_field
        .children
        .iter()
        .zip(fields.iter())
        .map(|(child, field)| {
            let source = nested_struct_source_array(child, parent, remap, physical)?;
            remap_field_to_array_with_source(
                child,
                field,
                source,
                parent.len(),
                batch,
                remap,
                physical,
                partition_values,
            )
        })
        .collect::<Result<Vec<_>>>()?;
    StructArray::try_new(fields.clone(), arrays, nulls)
        .map(|array| Arc::new(array) as ArrayRef)
        .map_err(DataFusionError::from)
}

#[allow(clippy::too_many_arguments)]
fn remap_list_field(
    schema_field: &SchemaField,
    arrow_field: &FieldRef,
    value_field: &FieldRef,
    source_array: Option<ArrayRef>,
    len: usize,
    batch: &RecordBatch,
    remap: &ducklake_catalog::FileRemap,
    physical: &FilePhysicalSchema,
    partition_values: &HashMap<ColumnId, Option<String>>,
) -> Result<ArrayRef> {
    let parent = match materialized_source_array(
        remap_source(remap, schema_field.field_id)?,
        arrow_field.data_type(),
        source_array,
        len,
        batch,
        physical,
        partition_values,
    )? {
        Some(parent) => parent,
        None => return Ok(new_null_array(arrow_field.data_type(), len)),
    };
    let parent = parent.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
        DataFusionError::Plan(format!(
            "DuckLake physical field_id {} is not a list array",
            schema_field.field_id.0
        ))
    })?;
    let values = remap_single_collection_child(
        schema_field,
        value_field,
        Arc::clone(parent.values()),
        batch,
        remap,
        physical,
        partition_values,
    )?;
    ListArray::try_new(
        Arc::clone(value_field),
        parent.offsets().clone(),
        values,
        parent.nulls().cloned(),
    )
    .map(|array| Arc::new(array) as ArrayRef)
    .map_err(DataFusionError::from)
}

#[allow(clippy::too_many_arguments)]
fn remap_large_list_field(
    schema_field: &SchemaField,
    arrow_field: &FieldRef,
    value_field: &FieldRef,
    source_array: Option<ArrayRef>,
    len: usize,
    batch: &RecordBatch,
    remap: &ducklake_catalog::FileRemap,
    physical: &FilePhysicalSchema,
    partition_values: &HashMap<ColumnId, Option<String>>,
) -> Result<ArrayRef> {
    let parent = match materialized_source_array(
        remap_source(remap, schema_field.field_id)?,
        arrow_field.data_type(),
        source_array,
        len,
        batch,
        physical,
        partition_values,
    )? {
        Some(parent) => parent,
        None => return Ok(new_null_array(arrow_field.data_type(), len)),
    };
    let parent = parent
        .as_any()
        .downcast_ref::<LargeListArray>()
        .ok_or_else(|| {
            DataFusionError::Plan(format!(
                "DuckLake physical field_id {} is not a large list array",
                schema_field.field_id.0
            ))
        })?;
    let values = remap_single_collection_child(
        schema_field,
        value_field,
        Arc::clone(parent.values()),
        batch,
        remap,
        physical,
        partition_values,
    )?;
    LargeListArray::try_new(
        Arc::clone(value_field),
        parent.offsets().clone(),
        values,
        parent.nulls().cloned(),
    )
    .map(|array| Arc::new(array) as ArrayRef)
    .map_err(DataFusionError::from)
}

#[allow(clippy::too_many_arguments)]
fn remap_map_field(
    schema_field: &SchemaField,
    arrow_field: &FieldRef,
    entries_field: &FieldRef,
    ordered: bool,
    source_array: Option<ArrayRef>,
    len: usize,
    batch: &RecordBatch,
    remap: &ducklake_catalog::FileRemap,
    physical: &FilePhysicalSchema,
    partition_values: &HashMap<ColumnId, Option<String>>,
) -> Result<ArrayRef> {
    let parent = match materialized_source_array(
        remap_source(remap, schema_field.field_id)?,
        arrow_field.data_type(),
        source_array,
        len,
        batch,
        physical,
        partition_values,
    )? {
        Some(parent) => parent,
        None => return Ok(new_null_array(arrow_field.data_type(), len)),
    };
    let parent = parent.as_any().downcast_ref::<MapArray>().ok_or_else(|| {
        DataFusionError::Plan(format!(
            "DuckLake physical field_id {} is not a map array",
            schema_field.field_id.0
        ))
    })?;

    if schema_field.children.len() != 2 {
        return Err(DataFusionError::Plan(format!(
            "DuckLake map field {} must have key and value child columns",
            schema_field.name
        )));
    }
    let DataType::Struct(entry_fields) = entries_field.data_type() else {
        return Err(DataFusionError::Plan(format!(
            "DuckLake map field {} has non-struct Arrow entries",
            schema_field.name
        )));
    };
    if entry_fields.len() != 2 {
        return Err(DataFusionError::Plan(format!(
            "DuckLake map field {} must have two Arrow entry fields",
            schema_field.name
        )));
    }

    let entries = parent.entries();
    let arrays = schema_field
        .children
        .iter()
        .zip(entry_fields.iter())
        .map(|(child, field)| {
            let source = nested_struct_source_array(child, entries, remap, physical)?;
            remap_field_to_array_with_source(
                child,
                field,
                source,
                entries.len(),
                batch,
                remap,
                physical,
                partition_values,
            )
        })
        .collect::<Result<Vec<_>>>()?;
    let entries =
        StructArray::try_new(entry_fields.clone(), arrays, None).map_err(DataFusionError::from)?;
    MapArray::try_new(
        Arc::clone(entries_field),
        parent.offsets().clone(),
        entries,
        parent.nulls().cloned(),
        ordered,
    )
    .map(|array| Arc::new(array) as ArrayRef)
    .map_err(DataFusionError::from)
}

fn remap_single_collection_child(
    schema_field: &SchemaField,
    value_field: &FieldRef,
    physical_values: ArrayRef,
    batch: &RecordBatch,
    remap: &ducklake_catalog::FileRemap,
    physical: &FilePhysicalSchema,
    partition_values: &HashMap<ColumnId, Option<String>>,
) -> Result<ArrayRef> {
    let child = schema_field.children.first().ok_or_else(|| {
        DataFusionError::Plan(format!(
            "DuckLake list field {} has no child column",
            schema_field.name
        ))
    })?;
    if schema_field.children.len() != 1 {
        return Err(DataFusionError::Plan(format!(
            "DuckLake list field {} must have exactly one child column",
            schema_field.name
        )));
    }
    let len = physical_values.len();
    let child_source = match &remap_source(remap, child.field_id)?.source {
        FieldSource::Read { .. } | FieldSource::ReadAndCast { .. } => Some(physical_values),
        FieldSource::Default { .. } => None,
    };
    remap_field_to_array_with_source(
        child,
        value_field,
        child_source,
        len,
        batch,
        remap,
        physical,
        partition_values,
    )
}

fn nested_struct_source_array(
    child: &SchemaField,
    parent: &StructArray,
    remap: &ducklake_catalog::FileRemap,
    physical: &FilePhysicalSchema,
) -> Result<Option<ArrayRef>> {
    match &remap_source(remap, child.field_id)?.source {
        FieldSource::Read { field_id } | FieldSource::ReadAndCast { field_id, .. } => {
            let physical_column = physical.by_field_id.get(field_id).ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "DuckLake physical schema has no field_id {}",
                    field_id.0
                ))
            })?;
            parent
                .column_by_name(&physical_column.physical_name)
                .cloned()
                .map(Some)
                .ok_or_else(|| {
                    DataFusionError::Plan(format!(
                        "DuckLake physical struct has no child {} for field_id {}",
                        physical_column.physical_name, field_id.0
                    ))
                })
        }
        FieldSource::Default { .. } => Ok(None),
    }
}

fn remap_source_to_array(
    source: &ducklake_catalog::RemappedField,
    data_type: &DataType,
    source_array: Option<ArrayRef>,
    len: usize,
    batch: &RecordBatch,
    physical: &FilePhysicalSchema,
    partition_values: &HashMap<ColumnId, Option<String>>,
) -> Result<ArrayRef> {
    match materialized_source_array(
        source,
        data_type,
        source_array,
        len,
        batch,
        physical,
        partition_values,
    )? {
        Some(array) => Ok(array),
        None => {
            // `materialized_source_array` only returns `None` for `Default` sources.
            // Fail closed rather than panic if a read/cast source ever reaches here,
            // e.g. through unexpected or forward-incompatible catalog metadata.
            let FieldSource::Default { value } = &source.source else {
                return Err(DataFusionError::Internal(format!(
                    "DuckLake schema evolution produced no source array for non-default \
                     column {} (field id {:?})",
                    source.name, source.field_id
                )));
            };
            default_array(data_type, value, len)
        }
    }
}

fn materialized_source_array(
    source: &ducklake_catalog::RemappedField,
    data_type: &DataType,
    source_array: Option<ArrayRef>,
    len: usize,
    batch: &RecordBatch,
    physical: &FilePhysicalSchema,
    partition_values: &HashMap<ColumnId, Option<String>>,
) -> Result<Option<ArrayRef>> {
    match &source.source {
        FieldSource::Read { field_id } => {
            let array = match source_array {
                Some(array) => array,
                None => read_physical_array(batch, physical, *field_id, data_type)?,
            };
            reconcile_read_array_type(array, data_type).map(Some)
        }
        FieldSource::ReadAndCast { field_id, .. } => {
            let array = match source_array {
                Some(array) => array,
                None => read_physical_array(batch, physical, *field_id, data_type)?,
            };
            cast_file_read_array(&array, data_type).map(Some)
        }
        FieldSource::Default { value } => {
            if let Some(partition_value) = partition_values.get(&source.field_id) {
                return default_array(data_type, partition_value, len).map(Some);
            }
            match value {
                Some(value) => default_array(data_type, &Some(value.clone()), len).map(Some),
                None => Ok(None),
            }
        }
    }
}

fn reconcile_read_array_type(array: ArrayRef, data_type: &DataType) -> Result<ArrayRef> {
    if array.data_type() == data_type || is_nested_data_type(data_type) {
        Ok(array)
    } else {
        cast_file_read_array(&array, data_type)
    }
}

/// Casts a file column to its table type. Narrowing temporal casts round half
/// away from zero, as DuckDB does, instead of truncating like Arrow's `cast`.
fn cast_file_read_array(array: &ArrayRef, data_type: &DataType) -> Result<ArrayRef> {
    let Some(divisor) = narrowing_temporal_divisor(array.data_type(), data_type) else {
        return cast(array, data_type).map_err(DataFusionError::from);
    };
    let raw = cast(array, &DataType::Int64)?;
    let raw = raw.as_any().downcast_ref::<Int64Array>().ok_or_else(|| {
        DataFusionError::Internal(format!(
            "temporal file column {} did not reinterpret as Int64",
            array.data_type()
        ))
    })?;
    let rounded: Int64Array = raw.unary(|value| round_div_half_away_from_zero(value, divisor));
    cast(&rounded, data_type).map_err(DataFusionError::from)
}

fn narrowing_temporal_divisor(from: &DataType, to: &DataType) -> Option<i64> {
    let (from_unit, to_unit) = match (from, to) {
        (DataType::Timestamp(from, _), DataType::Timestamp(to, _))
        | (DataType::Time64(from), DataType::Time64(to)) => (from, to),
        _ => return None,
    };
    let from_per_second = time_unit_units_per_second(from_unit);
    let to_per_second = time_unit_units_per_second(to_unit);
    (from_per_second > to_per_second).then(|| from_per_second / to_per_second)
}

fn time_unit_units_per_second(unit: &TimeUnit) -> i64 {
    match unit {
        TimeUnit::Second => 1,
        TimeUnit::Millisecond => 1_000,
        TimeUnit::Microsecond => 1_000_000,
        TimeUnit::Nanosecond => 1_000_000_000,
    }
}

fn round_div_half_away_from_zero(value: i64, divisor: i64) -> i64 {
    let quotient = value / divisor;
    if (value % divisor).unsigned_abs() * 2 >= divisor.unsigned_abs() {
        quotient + value.signum()
    } else {
        quotient
    }
}

fn is_nested_data_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Struct(_)
            | DataType::List(_)
            | DataType::LargeList(_)
            | DataType::ListView(_)
            | DataType::LargeListView(_)
            | DataType::Map(_, _)
    )
}

fn remap_source(
    remap: &ducklake_catalog::FileRemap,
    field_id: ColumnId,
) -> Result<&ducklake_catalog::RemappedField> {
    remap
        .sources
        .iter()
        .find(|source| source.field_id == field_id)
        .ok_or_else(|| {
            DataFusionError::Plan(format!(
                "DuckLake remap has no source for field_id {}",
                field_id.0
            ))
        })
}

fn read_physical_array(
    batch: &RecordBatch,
    physical: &FilePhysicalSchema,
    field_id: ColumnId,
    _target_type: &DataType,
) -> Result<ArrayRef> {
    let physical_column = physical.by_field_id.get(&field_id).ok_or_else(|| {
        DataFusionError::Plan(format!(
            "DuckLake physical schema has no field_id {}",
            field_id.0
        ))
    })?;
    read_array_by_path(batch, &physical_column.physical_path)
}

fn read_array_by_path(batch: &RecordBatch, path: &[String]) -> Result<ArrayRef> {
    let first = path.first().ok_or_else(|| {
        DataFusionError::Plan("DuckLake physical column path cannot be empty".into())
    })?;
    let idx = batch.schema().index_of(first)?;
    let mut array = Arc::clone(batch.column(idx));
    for component in &path[1..] {
        let struct_array = array
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "DuckLake physical path {} traverses non-struct component before {}",
                    path.join("."),
                    component
                ))
            })?;
        array = Arc::clone(struct_array.column_by_name(component).ok_or_else(|| {
            DataFusionError::Plan(format!(
                "DuckLake physical struct path {} has no child {}",
                path.join("."),
                component
            ))
        })?);
    }
    Ok(array)
}

fn default_array(data_type: &DataType, value: &Option<String>, len: usize) -> Result<ArrayRef> {
    let scalar = match value {
        Some(value) => ScalarValue::try_from_string(value.clone(), data_type)?,
        None => ScalarValue::try_from(data_type)?,
    };
    scalar.to_array_of_size(len)
}

fn arrow_field_of(field: &SchemaField) -> Result<FieldRef> {
    arrow_field_of_with_context(field, false)
}

fn arrow_field_of_with_context(field: &SchemaField, nested: bool) -> Result<FieldRef> {
    let data_type = ducklake_type_to_arrow(field)?;
    let mut metadata = std::collections::HashMap::new();
    metadata.insert(
        PARQUET_FIELD_ID_META_KEY.to_string(),
        field.field_id.0.to_string(),
    );
    metadata.insert(
        DUCKLAKE_LOGICAL_TYPE_META_KEY.to_string(),
        field.ducklake_type.canonical_name(),
    );
    let nullable = field.nulls_allowed || (nested && field.initial_default.is_none());
    let arrow_field = Field::new(field.name.clone(), data_type, nullable).with_metadata(metadata);
    if matches!(field.ducklake_type, DuckLakeType::Variant) {
        return Ok(Arc::new(crate::variant::with_variant_extension(
            arrow_field,
        )));
    }
    Ok(Arc::new(arrow_field))
}

fn ducklake_type_to_arrow(field: &SchemaField) -> Result<DataType> {
    let ty = match &field.ducklake_type {
        DuckLakeType::Boolean => DataType::Boolean,
        DuckLakeType::Int8 => DataType::Int8,
        DuckLakeType::Int16 => DataType::Int16,
        DuckLakeType::Int32 => DataType::Int32,
        DuckLakeType::Int64 => DataType::Int64,
        // i128 spans 39 decimal digits; Decimal128(38, 0) cannot represent
        // values at or beyond 10^38, so int128 needs Decimal256 like uint128.
        DuckLakeType::Int128 => DataType::Decimal256(39, 0),
        DuckLakeType::UInt8 => DataType::UInt8,
        DuckLakeType::UInt16 => DataType::UInt16,
        DuckLakeType::UInt32 => DataType::UInt32,
        DuckLakeType::UInt64 => DataType::UInt64,
        DuckLakeType::UInt128 => DataType::Decimal256(39, 0),
        DuckLakeType::Float32 => DataType::Float32,
        DuckLakeType::Float64 => DataType::Float64,
        DuckLakeType::Decimal { width, scale } if *width <= 38 => {
            DataType::Decimal128(*width, *scale as i8)
        }
        DuckLakeType::Decimal { width, scale } => DataType::Decimal256(*width, *scale as i8),
        DuckLakeType::Time => DataType::Time64(TimeUnit::Microsecond),
        DuckLakeType::TimeNs => DataType::Time64(TimeUnit::Nanosecond),
        DuckLakeType::Date => DataType::Date32,
        DuckLakeType::Timestamp | DuckLakeType::TimestampUs => {
            DataType::Timestamp(TimeUnit::Microsecond, None)
        }
        DuckLakeType::TimestampMs => DataType::Timestamp(TimeUnit::Millisecond, None),
        DuckLakeType::TimestampNs => DataType::Timestamp(TimeUnit::Nanosecond, None),
        DuckLakeType::TimestampTzNs => {
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()))
        }
        DuckLakeType::Null => DataType::Null,
        DuckLakeType::TimestampS => DataType::Timestamp(TimeUnit::Second, None),
        DuckLakeType::TimestampTz => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        DuckLakeType::TimeTz => DataType::Utf8,
        DuckLakeType::Interval => DataType::Interval(IntervalUnit::MonthDayNano),
        DuckLakeType::Varchar | DuckLakeType::Json => DataType::Utf8,
        DuckLakeType::Blob | DuckLakeType::Geometry => DataType::Binary,
        DuckLakeType::Variant => crate::variant::variant_data_type(),
        DuckLakeType::Uuid => DataType::FixedSizeBinary(16),
        DuckLakeType::Struct => {
            let children = field
                .children
                .iter()
                .map(|child| arrow_field_of_with_context(child, true))
                .collect::<Result<Vec<_>>>()?;
            DataType::Struct(children.into())
        }
        DuckLakeType::List => {
            let child = field.children.first().ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "DuckLake list field {} has no child column",
                    field.name
                ))
            })?;
            DataType::List(arrow_field_of_with_context(child, true)?)
        }
        DuckLakeType::Map => {
            if field.children.len() != 2 {
                return Err(DataFusionError::Plan(format!(
                    "DuckLake map field {} must have key and value child columns",
                    field.name
                )));
            }
            let entries = Field::new(
                "entries",
                DataType::Struct(
                    vec![
                        Arc::new(
                            arrow_field_of(&field.children[0])?
                                .as_ref()
                                .clone()
                                .with_nullable(false),
                        ),
                        arrow_field_of_with_context(&field.children[1], true)?,
                    ]
                    .into(),
                ),
                false,
            );
            DataType::Map(Arc::new(entries), false)
        }
        DuckLakeType::Unknown => {
            return Err(DataFusionError::NotImplemented(format!(
                "Mapping DuckLake type {} to Arrow is not supported",
                field.type_name
            )));
        }
    };
    Ok(ty)
}

pub(crate) fn projected_schema(
    schema: &SchemaRef,
    projection: Option<&[usize]>,
) -> Result<SchemaRef> {
    match projection {
        Some(indices) => Ok(Arc::new(schema.project(indices)?)),
        None => Ok(Arc::clone(schema)),
    }
}

fn prune_files_for_filters(plan: &TableScanPlan, filters: &[Expr]) -> Vec<ResolvedFile> {
    if filters.is_empty() {
        return plan.files.clone();
    }
    if !table_may_match_filters(plan, filters) {
        return Vec::new();
    }

    let stats_by_file_col: HashMap<(DataFileId, ColumnId), &FileColumnStats> = plan
        .stats
        .iter()
        .map(|stats| ((stats.data_file_id, stats.column_id), stats))
        .collect();
    let mut variant_stats_by_file_col_path: HashMap<
        (DataFileId, ColumnId, String),
        Vec<&FileVariantStats>,
    > = HashMap::new();
    for stats in &plan.variant_stats {
        variant_stats_by_file_col_path
            .entry((
                stats.data_file_id,
                stats.column_id,
                stats.variant_path.clone(),
            ))
            .or_default()
            .push(stats);
    }
    let mut partitions_by_file_col: HashMap<
        (DataFileId, ColumnId),
        Vec<&ResolvedFilePartitionValue>,
    > = HashMap::new();
    for value in &plan.partition_values {
        partitions_by_file_col
            .entry((value.data_file_id, value.column_id))
            .or_default()
            .push(value);
    }

    plan.files
        .iter()
        .filter(|file| {
            filters.iter().all(|filter| {
                file_may_match_filter(
                    file,
                    &plan.schema,
                    &stats_by_file_col,
                    &variant_stats_by_file_col_path,
                    &partitions_by_file_col,
                    filter,
                )
            })
        })
        .cloned()
        .collect()
}

fn table_may_match_filters(plan: &TableScanPlan, filters: &[Expr]) -> bool {
    if filters.is_empty() || plan.table_column_stats.is_empty() {
        return true;
    }

    let stats_by_col: HashMap<ColumnId, &TableColumnStats> = plan
        .table_column_stats
        .iter()
        .map(|stats| (stats.column_id, stats))
        .collect();
    filters
        .iter()
        .all(|filter| table_may_match_filter(&plan.schema, &stats_by_col, filter))
}

fn table_may_match_filter(
    schema: &TableSchema,
    stats: &HashMap<ColumnId, &TableColumnStats>,
    expr: &Expr,
) -> bool {
    match expr {
        Expr::BinaryExpr(binary) if binary.op == Operator::And => {
            table_may_match_filter(schema, stats, &binary.left)
                && table_may_match_filter(schema, stats, &binary.right)
        }
        Expr::BinaryExpr(binary) if binary.op == Operator::Or => {
            table_may_match_filter(schema, stats, &binary.left)
                || table_may_match_filter(schema, stats, &binary.right)
        }
        Expr::BinaryExpr(binary) => {
            let Some((field_expr, op, literal)) = normalize_binary_comparison(binary) else {
                return true;
            };
            if let Some(variant) = variant_filter_path(schema, field_expr) {
                let Some(column_stats) = stats.get(&variant.column.field_id) else {
                    return true;
                };
                return variant_extra_stats_may_match_comparison(
                    column_stats.extra_stats.as_deref(),
                    &variant.path,
                    op,
                    literal,
                );
            }
            let Some(field) = comparison_filter_field(schema, field_expr) else {
                return true;
            };
            let Some(column_stats) = stats.get(&field.field_id) else {
                return true;
            };
            table_stats_may_match_comparison(field, column_stats, op, literal)
        }
        Expr::Between(between) if !between.negated => {
            let Some(low) = scalar_value(&between.low) else {
                return true;
            };
            let Some(high) = scalar_value(&between.high) else {
                return true;
            };
            if let Some(variant) = variant_filter_path(schema, &between.expr) {
                let Some(column_stats) = stats.get(&variant.column.field_id) else {
                    return true;
                };
                return variant_extra_stats_may_match_comparison(
                    column_stats.extra_stats.as_deref(),
                    &variant.path,
                    Operator::GtEq,
                    low,
                ) && variant_extra_stats_may_match_comparison(
                    column_stats.extra_stats.as_deref(),
                    &variant.path,
                    Operator::LtEq,
                    high,
                );
            }
            let Some(field) = comparison_filter_field(schema, &between.expr) else {
                return true;
            };
            let Some(column_stats) = stats.get(&field.field_id) else {
                return true;
            };
            table_stats_may_match_comparison(field, column_stats, Operator::GtEq, low)
                && table_stats_may_match_comparison(field, column_stats, Operator::LtEq, high)
        }
        Expr::InList(in_list) if !in_list.negated => {
            let Some(literals) = scalar_values(&in_list.list) else {
                return true;
            };
            if let Some(variant) = variant_filter_path(schema, &in_list.expr) {
                let Some(column_stats) = stats.get(&variant.column.field_id) else {
                    return true;
                };
                return variant_extra_stats_may_match_in_list(
                    column_stats.extra_stats.as_deref(),
                    &variant.path,
                    &literals,
                );
            }
            let Some(field) = comparison_filter_field(schema, &in_list.expr) else {
                return true;
            };
            let Some(column_stats) = stats.get(&field.field_id) else {
                return true;
            };
            table_stats_may_match_in_list(field, column_stats, &literals)
        }
        Expr::Column(_) => {
            let Some(field) = boolean_column_filter_field(schema, expr) else {
                return true;
            };
            let Some(column_stats) = stats.get(&field.field_id) else {
                return true;
            };
            if field.nulls_allowed && column_stats.contains_null != Some(false) {
                return true;
            }
            let literal = ScalarValue::Boolean(Some(true));
            table_stats_may_match_comparison(field, column_stats, Operator::Eq, &literal)
        }
        Expr::IsNull(inner) => {
            let Some(field) = nullness_filter_field(schema, inner) else {
                return true;
            };
            let Some(column_stats) = stats.get(&field.field_id) else {
                return true;
            };
            column_stats.contains_null != Some(false)
        }
        Expr::IsNotNull(_) => true,
        _ => true,
    }
}

fn file_may_match_filter(
    file: &ResolvedFile,
    schema: &TableSchema,
    stats: &HashMap<(DataFileId, ColumnId), &FileColumnStats>,
    variant_stats: &HashMap<(DataFileId, ColumnId, String), Vec<&FileVariantStats>>,
    partitions: &HashMap<(DataFileId, ColumnId), Vec<&ResolvedFilePartitionValue>>,
    expr: &Expr,
) -> bool {
    match expr {
        Expr::BinaryExpr(binary) if binary.op == Operator::And => {
            file_may_match_filter(file, schema, stats, variant_stats, partitions, &binary.left)
                && file_may_match_filter(
                    file,
                    schema,
                    stats,
                    variant_stats,
                    partitions,
                    &binary.right,
                )
        }
        Expr::BinaryExpr(binary) if binary.op == Operator::Or => {
            file_may_match_filter(file, schema, stats, variant_stats, partitions, &binary.left)
                || file_may_match_filter(
                    file,
                    schema,
                    stats,
                    variant_stats,
                    partitions,
                    &binary.right,
                )
        }
        Expr::BinaryExpr(binary) => {
            let Some((field_expr, op, literal)) = normalize_binary_comparison(binary) else {
                return true;
            };
            if let Some(variant) = variant_filter_path(schema, field_expr) {
                return variant_stats_may_match_comparison(
                    variant_stats.get(&(
                        file.data.data_file_id,
                        variant.column.field_id,
                        variant.path,
                    )),
                    op,
                    literal,
                );
            }
            let Some(field) = comparison_filter_field(schema, field_expr) else {
                return true;
            };
            if let Some(result) = partition_may_match_comparison(
                field,
                partitions.get(&(file.data.data_file_id, field.field_id)),
                op,
                literal,
            ) {
                return result;
            }
            let Some(column_stats) = stats.get(&(file.data.data_file_id, field.field_id)) else {
                return true;
            };
            stats_may_match_comparison(field, column_stats, op, literal)
        }
        Expr::Between(between) if !between.negated => {
            let Some(low) = scalar_value(&between.low) else {
                return true;
            };
            let Some(high) = scalar_value(&between.high) else {
                return true;
            };
            if let Some(variant) = variant_filter_path(schema, &between.expr) {
                let stats = variant_stats.get(&(
                    file.data.data_file_id,
                    variant.column.field_id,
                    variant.path,
                ));
                return variant_stats_may_match_comparison(stats, Operator::GtEq, low)
                    && variant_stats_may_match_comparison(stats, Operator::LtEq, high);
            }
            let Some(field) = comparison_filter_field(schema, &between.expr) else {
                return true;
            };
            if let Some(result) = partition_may_match_between(
                field,
                partitions.get(&(file.data.data_file_id, field.field_id)),
                low,
                high,
            ) {
                return result;
            }
            let Some(column_stats) = stats.get(&(file.data.data_file_id, field.field_id)) else {
                return true;
            };
            stats_may_match_comparison(field, column_stats, Operator::GtEq, low)
                && stats_may_match_comparison(field, column_stats, Operator::LtEq, high)
        }
        Expr::InList(in_list) if !in_list.negated => {
            let Some(literals) = scalar_values(&in_list.list) else {
                return true;
            };
            if let Some(variant) = variant_filter_path(schema, &in_list.expr) {
                return variant_stats_may_match_in_list(
                    variant_stats.get(&(
                        file.data.data_file_id,
                        variant.column.field_id,
                        variant.path,
                    )),
                    &literals,
                );
            }
            let Some(field) = comparison_filter_field(schema, &in_list.expr) else {
                return true;
            };
            if let Some(result) = partition_may_match_in_list(
                field,
                partitions.get(&(file.data.data_file_id, field.field_id)),
                &literals,
            ) {
                return result;
            }
            let Some(column_stats) = stats.get(&(file.data.data_file_id, field.field_id)) else {
                return true;
            };
            stats_may_match_in_list(field, column_stats, &literals)
        }
        Expr::Column(_) => {
            let Some(field) = boolean_column_filter_field(schema, expr) else {
                return true;
            };
            let literal = ScalarValue::Boolean(Some(true));
            if let Some(result) = partition_may_match_comparison(
                field,
                partitions.get(&(file.data.data_file_id, field.field_id)),
                Operator::Eq,
                &literal,
            ) {
                return result;
            }
            let Some(column_stats) = stats.get(&(file.data.data_file_id, field.field_id)) else {
                return true;
            };
            if field.nulls_allowed && column_stats.null_count != Some(0) {
                return true;
            }
            stats_may_match_comparison(field, column_stats, Operator::Eq, &literal)
        }
        Expr::IsNull(inner) => {
            let Some(field) = nullness_filter_field(schema, inner) else {
                return true;
            };
            if let Some(result) = partition_may_match_nullness(
                partitions.get(&(file.data.data_file_id, field.field_id)),
                true,
            ) {
                return result;
            }
            let Some(column_stats) = stats.get(&(file.data.data_file_id, field.field_id)) else {
                return true;
            };
            column_stats.null_count.unwrap_or(1) > 0
        }
        Expr::IsNotNull(inner) => {
            let Some(field) = nullness_filter_field(schema, inner) else {
                return true;
            };
            if let Some(result) = partition_may_match_nullness(
                partitions.get(&(file.data.data_file_id, field.field_id)),
                false,
            ) {
                return result;
            }
            let Some(column_stats) = stats.get(&(file.data.data_file_id, field.field_id)) else {
                return true;
            };
            column_stats.value_count.is_none_or(|values| values > 0)
        }
        _ => true,
    }
}

fn partition_may_match_comparison(
    field: &SchemaField,
    partitions: Option<&Vec<&ResolvedFilePartitionValue>>,
    op: Operator,
    literal: &ScalarValue,
) -> Option<bool> {
    let partitions = partitions?;
    if partitions.is_empty() {
        return None;
    }

    let literal = stats_value_from_scalar(&field.ducklake_type, literal)?;
    let mut all_partition_values_match = false;
    for partition in partitions {
        match partition_value_may_match_comparison(field, partition, op, &literal) {
            Some(false) => return Some(false),
            Some(true) => all_partition_values_match = true,
            None => return None,
        }
    }
    Some(all_partition_values_match)
}

fn partition_may_match_between(
    field: &SchemaField,
    partitions: Option<&Vec<&ResolvedFilePartitionValue>>,
    low: &ScalarValue,
    high: &ScalarValue,
) -> Option<bool> {
    let partitions = partitions?;
    if partitions
        .iter()
        .any(|value| value.transform != PartitionTransform::Identity)
    {
        return None;
    }
    let ge_low = partition_may_match_comparison(field, Some(partitions), Operator::GtEq, low)?;
    let le_high = partition_may_match_comparison(field, Some(partitions), Operator::LtEq, high)?;
    Some(ge_low && le_high)
}

fn partition_may_match_in_list(
    field: &SchemaField,
    partitions: Option<&Vec<&ResolvedFilePartitionValue>>,
    literals: &[&ScalarValue],
) -> Option<bool> {
    for literal in literals {
        match partition_may_match_comparison(field, partitions, Operator::Eq, literal) {
            Some(true) => return Some(true),
            Some(false) => {}
            None => return None,
        }
    }
    Some(false)
}

fn partition_may_match_nullness(
    partitions: Option<&Vec<&ResolvedFilePartitionValue>>,
    is_null: bool,
) -> Option<bool> {
    let partitions = partitions?;
    if partitions.is_empty() {
        return None;
    }
    let any_null = partitions
        .iter()
        .any(|value| value.partition_value.is_none());
    let any_non_null = partitions
        .iter()
        .any(|value| value.partition_value.is_some());
    Some(if is_null { !any_non_null } else { !any_null })
}

fn partition_value_may_match_comparison(
    field: &SchemaField,
    partition: &ResolvedFilePartitionValue,
    op: Operator,
    literal: &StatsValue,
) -> Option<bool> {
    let Some(raw) = partition.partition_value.as_deref() else {
        return Some(false);
    };
    match partition.transform {
        PartitionTransform::Identity => {
            let Ok(value) = StatsValue::parse_for_type(&field.ducklake_type, raw) else {
                return None;
            };
            if !literal.same_kind(&value) {
                return None;
            }
            Some(exact_value_matches_comparison(&value, op, literal))
        }
        PartitionTransform::Year
        | PartitionTransform::Month
        | PartitionTransform::Day
        | PartitionTransform::Hour
        | PartitionTransform::EpochYear
        | PartitionTransform::EpochMonth
        | PartitionTransform::EpochDay
        | PartitionTransform::EpochHour => {
            if op != Operator::Eq {
                return None;
            }
            let partition_value = raw.trim().parse::<i64>().ok()?;
            let literal_value =
                transformed_calendar_partition_value(&partition.transform, literal)?;
            Some(partition_value == literal_value)
        }
        PartitionTransform::Bucket(bucket_count) => {
            if op != Operator::Eq {
                return None;
            }
            let partition_value = raw.trim().parse::<i64>().ok()?;
            let literal_value =
                bucket_partition_value(&field.ducklake_type, literal, bucket_count)?;
            Some(partition_value == literal_value)
        }
    }
}

fn transformed_calendar_partition_value(
    transform: &PartitionTransform,
    literal: &StatsValue,
) -> Option<i64> {
    let (days, seconds_of_day) = match literal {
        StatsValue::DateDays(days) => (*days, 0),
        StatsValue::TimestampNanos(nanos) => {
            let seconds = nanos.div_euclid(1_000_000_000);
            (
                i64::try_from(seconds.div_euclid(86_400)).ok()?,
                i64::try_from(seconds.rem_euclid(86_400)).ok()?,
            )
        }
        _ => return None,
    };
    let (year, month, day) = civil_from_days(days);
    match transform {
        PartitionTransform::Year => Some(year),
        PartitionTransform::Month => Some(month),
        PartitionTransform::Day => Some(day),
        PartitionTransform::Hour => Some(seconds_of_day / 3_600),
        PartitionTransform::EpochYear => Some(year - 1970),
        PartitionTransform::EpochMonth => Some((year - 1970) * 12 + month - 1),
        PartitionTransform::EpochDay => Some(days),
        PartitionTransform::EpochHour => days
            .checked_mul(24)
            .map(|hours| hours + seconds_of_day / 3_600),
        PartitionTransform::Identity | PartitionTransform::Bucket(_) => None,
    }
}

fn civil_from_days(days_since_epoch: i64) -> (i64, i64, i64) {
    let z = days_since_epoch + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let day_of_era = z - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let mut year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_prime = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_prime + 2) / 5 + 1;
    let month = month_prime + if month_prime < 10 { 3 } else { -9 };
    year += i64::from(month <= 2);
    (year, month, day)
}

fn bucket_partition_value(
    ducklake_type: &DuckLakeType,
    literal: &StatsValue,
    bucket_count: u32,
) -> Option<i64> {
    let hash = match literal {
        StatsValue::Bool(value) => murmur3_32_i64(i64::from(*value)),
        StatsValue::Int(value) if matches!(ducklake_type, DuckLakeType::Int128) => {
            murmur3_32(value.to_string().as_bytes())
        }
        StatsValue::Int(value) => murmur3_32_i64(i64::try_from(*value).ok()?),
        StatsValue::UInt(value) => murmur3_32(value.to_string().as_bytes()),
        StatsValue::Float(value) => murmur3_32_f64(*value),
        StatsValue::Decimal { unscaled, scale } => match ducklake_type {
            DuckLakeType::Decimal { width, .. } if *width <= 18 => {
                murmur3_32_i64(i64::try_from(*unscaled).ok()?)
            }
            DuckLakeType::Decimal { .. } => {
                murmur3_32(format_decimal(*unscaled, *scale).as_bytes())
            }
            _ => return None,
        },
        StatsValue::Decimal256 {
            negative,
            digits,
            scale,
        } => murmur3_32(format_decimal_digits(*negative, digits, *scale).as_bytes()),
        StatsValue::DateDays(value) => murmur3_32_i64(*value),
        StatsValue::TimeNanos(value) => {
            murmur3_32_i64(time_partition_units(ducklake_type, *value)?)
        }
        StatsValue::TimestampNanos(value) => {
            murmur3_32_i64(timestamp_partition_units(ducklake_type, *value)?)
        }
        StatsValue::Interval { .. } => return None,
        StatsValue::String(value) => murmur3_32(value.as_bytes()),
        StatsValue::Bytes(value) => murmur3_32(value),
        StatsValue::Uuid(value) => murmur3_32(format_uuid_canonical(value).as_bytes()),
    };
    Some(i64::from(((hash as u32) & 0x7fff_ffff) % bucket_count))
}

fn time_partition_units(ducklake_type: &DuckLakeType, nanos: i128) -> Option<i64> {
    let divisor = match ducklake_type {
        DuckLakeType::Time => 1_000,
        DuckLakeType::TimeNs => 1,
        _ => return None,
    };
    i64::try_from(nanos.div_euclid(divisor)).ok()
}

fn timestamp_partition_units(ducklake_type: &DuckLakeType, nanos: i128) -> Option<i64> {
    let divisor = match ducklake_type {
        DuckLakeType::TimestampS => 1_000_000_000,
        DuckLakeType::TimestampMs => 1_000_000,
        DuckLakeType::Timestamp | DuckLakeType::TimestampUs | DuckLakeType::TimestampTz => 1_000,
        DuckLakeType::TimestampNs | DuckLakeType::TimestampTzNs => 1,
        _ => return None,
    };
    i64::try_from(nanos.div_euclid(divisor)).ok()
}

fn murmur3_32_i64(value: i64) -> i32 {
    murmur3_32(&value.to_le_bytes())
}

fn murmur3_32_f64(value: f64) -> i32 {
    let normalized = if value == 0.0 { 0.0 } else { value };
    murmur3_32_i64(i64::from_le_bytes(normalized.to_le_bytes()))
}

fn format_uuid_canonical(bytes: &[u8; 16]) -> String {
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
        bytes[15]
    )
}

fn murmur3_32(data: &[u8]) -> i32 {
    const C1: u32 = 0xcc9e_2d51;
    const C2: u32 = 0x1b87_3593;

    let mut h1 = 0_u32;
    let (chunks, tail) = data.as_chunks::<4>();
    for chunk in chunks {
        let mut k1 = u32::from_le_bytes(*chunk);
        k1 = k1.wrapping_mul(C1);
        k1 = k1.rotate_left(15);
        k1 = k1.wrapping_mul(C2);

        h1 ^= k1;
        h1 = h1.rotate_left(13);
        h1 = h1.wrapping_mul(5).wrapping_add(0xe654_6b64);
    }

    let mut k1 = 0_u32;
    match tail.len() {
        3 => {
            k1 ^= u32::from(tail[2]) << 16;
            k1 ^= u32::from(tail[1]) << 8;
            k1 ^= u32::from(tail[0]);
        }
        2 => {
            k1 ^= u32::from(tail[1]) << 8;
            k1 ^= u32::from(tail[0]);
        }
        1 => {
            k1 ^= u32::from(tail[0]);
        }
        _ => {}
    }
    if !tail.is_empty() {
        k1 = k1.wrapping_mul(C1);
        k1 = k1.rotate_left(15);
        k1 = k1.wrapping_mul(C2);
        h1 ^= k1;
    }

    h1 ^= data.len() as u32;
    h1 ^= h1 >> 16;
    h1 = h1.wrapping_mul(0x85eb_ca6b);
    h1 ^= h1 >> 13;
    h1 = h1.wrapping_mul(0xc2b2_ae35);
    h1 ^= h1 >> 16;

    h1 as i32
}

fn exact_value_matches_comparison(value: &StatsValue, op: Operator, literal: &StatsValue) -> bool {
    match op {
        Operator::Eq => cmp_stats(value, literal).is_some_and(|ord| ord.is_eq()),
        Operator::Lt => {
            cmp_stats(value, literal).is_some_and(|ord| ord == std::cmp::Ordering::Less)
        }
        Operator::LtEq => {
            cmp_stats(value, literal).is_some_and(|ord| ord != std::cmp::Ordering::Greater)
        }
        Operator::Gt => {
            cmp_stats(value, literal).is_some_and(|ord| ord == std::cmp::Ordering::Greater)
        }
        Operator::GtEq => {
            cmp_stats(value, literal).is_some_and(|ord| ord != std::cmp::Ordering::Less)
        }
        _ => true,
    }
}

fn normalize_binary_comparison(
    binary: &datafusion::logical_expr::BinaryExpr,
) -> Option<(&Expr, Operator, &ScalarValue)> {
    match (scalar_value(&binary.right), scalar_value(&binary.left)) {
        (Some(literal), _) => Some((&binary.left, binary.op, literal)),
        (_, Some(literal)) => Some((&binary.right, reverse_operator(binary.op)?, literal)),
        _ => None,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FilterFieldAccessKind {
    Field,
    ListElement,
    MapValue,
}

#[derive(Debug, Clone, Copy)]
struct FilterFieldAccess<'a> {
    field: &'a SchemaField,
    kind: FilterFieldAccessKind,
}

fn comparison_filter_field<'a>(schema: &'a TableSchema, expr: &Expr) -> Option<&'a SchemaField> {
    Some(resolve_filter_field(schema, expr)?.field)
}

fn nullness_filter_field<'a>(schema: &'a TableSchema, expr: &Expr) -> Option<&'a SchemaField> {
    let access = resolve_filter_field(schema, expr)?;
    (access.kind == FilterFieldAccessKind::Field).then_some(access.field)
}

fn resolve_filter_field<'a>(schema: &'a TableSchema, expr: &Expr) -> Option<FilterFieldAccess<'a>> {
    match expr {
        Expr::Cast(cast) => resolve_filter_field(schema, &cast.expr),
        Expr::TryCast(try_cast) => resolve_filter_field(schema, &try_cast.expr),
        Expr::Column(column) => {
            let field = schema
                .columns
                .iter()
                .find(|field| field.name == column.name)?;
            Some(FilterFieldAccess {
                field,
                kind: FilterFieldAccessKind::Field,
            })
        }
        Expr::ScalarFunction(function)
            if function.name() == "get_field" && function.args.len() >= 2 =>
        {
            let mut access = resolve_filter_field(schema, &function.args[0])?;
            let mut args = function.args[1..].iter();
            if matches!(access.field.ducklake_type, DuckLakeType::Map) {
                args.next()?;
                access = FilterFieldAccess {
                    field: access.field.children.get(1)?,
                    kind: FilterFieldAccessKind::MapValue,
                };
            }
            for arg in args {
                let child_name = literal_string(arg)?;
                access.field = access
                    .field
                    .children
                    .iter()
                    .find(|child| child.name == child_name)?;
            }
            Some(access)
        }
        Expr::ScalarFunction(function)
            if function.name() == "array_element" && function.args.len() == 2 =>
        {
            let access = resolve_filter_field(schema, &function.args[0])?;
            if matches!(access.field.ducklake_type, DuckLakeType::List) {
                Some(FilterFieldAccess {
                    field: access.field.children.first()?,
                    kind: FilterFieldAccessKind::ListElement,
                })
            } else {
                None
            }
        }
        _ => None,
    }
}

fn literal_string(expr: &Expr) -> Option<&str> {
    match scalar_value(expr)? {
        ScalarValue::Utf8(Some(value))
        | ScalarValue::Utf8View(Some(value))
        | ScalarValue::LargeUtf8(Some(value)) => Some(value.as_str()),
        _ => None,
    }
}

#[derive(Debug, Clone)]
struct VariantFilterPath<'a> {
    column: &'a SchemaField,
    path: String,
}

#[derive(Debug, Clone)]
enum VariantPathComponent {
    Field(String),
    Element,
}

fn variant_filter_path<'a>(schema: &'a TableSchema, expr: &Expr) -> Option<VariantFilterPath<'a>> {
    let (column, components) = resolve_variant_path(schema, expr)?;
    Some(VariantFilterPath {
        column,
        path: format_variant_path(&components),
    })
}

fn resolve_variant_path<'a>(
    schema: &'a TableSchema,
    expr: &Expr,
) -> Option<(&'a SchemaField, Vec<VariantPathComponent>)> {
    match expr {
        Expr::Cast(cast) => resolve_variant_path(schema, &cast.expr),
        Expr::TryCast(try_cast) => resolve_variant_path(schema, &try_cast.expr),
        Expr::Column(column) => {
            let field = schema
                .columns
                .iter()
                .find(|field| field.name == column.name)?;
            matches!(field.ducklake_type, DuckLakeType::Variant).then_some((field, Vec::new()))
        }
        Expr::ScalarFunction(function)
            if function.name() == "get_field" && function.args.len() >= 2 =>
        {
            let (column, mut components) = resolve_variant_path(schema, &function.args[0])?;
            for arg in &function.args[1..] {
                components.push(VariantPathComponent::Field(
                    literal_string(arg)?.to_string(),
                ));
            }
            Some((column, components))
        }
        Expr::ScalarFunction(function)
            if function.name() == "array_element" && function.args.len() == 2 =>
        {
            let (column, mut components) = resolve_variant_path(schema, &function.args[0])?;
            components.push(VariantPathComponent::Element);
            Some((column, components))
        }
        // `variant_get(v, '$.a[0]'[, type])`, which `v:a[0]` plans to.
        Expr::ScalarFunction(function)
            if matches!(function.name(), "variant_get" | "try_variant_get")
                && (2..=3).contains(&function.args.len()) =>
        {
            let (column, mut components) = resolve_variant_path(schema, &function.args[0])?;
            components.extend(parse_variant_get_path(literal_string(&function.args[1])?)?);
            Some((column, components))
        }
        _ => None,
    }
}

/// The components of a `variant_get` path: `$`, then `.field`, `['field']`
/// or `[index]` steps. Any index selects the `element` path.
fn parse_variant_get_path(path: &str) -> Option<Vec<VariantPathComponent>> {
    let mut remaining = path.strip_prefix('$')?;
    let mut components = Vec::new();
    while !remaining.is_empty() {
        if let Some(rest) = remaining.strip_prefix('.') {
            let end = rest.find(['.', '[']).unwrap_or(rest.len());
            if end == 0 {
                return None;
            }
            components.push(VariantPathComponent::Field(rest[..end].to_string()));
            remaining = &rest[end..];
            continue;
        }
        let rest = remaining.strip_prefix('[')?;
        let quote = rest
            .chars()
            .next()
            .filter(|quote| matches!(quote, '\'' | '"'));
        if let Some(quote) = quote {
            let (name, rest) = rest[1..].split_once(quote)?;
            remaining = rest.strip_prefix(']')?;
            components.push(VariantPathComponent::Field(name.to_string()));
        } else {
            let (index, rest) = rest.split_once(']')?;
            index.parse::<u64>().ok()?;
            remaining = rest;
            components.push(VariantPathComponent::Element);
        }
    }
    Some(components)
}

fn format_variant_path(components: &[VariantPathComponent]) -> String {
    if components.is_empty() {
        return "root".to_string();
    }
    components
        .iter()
        .map(|component| match component {
            VariantPathComponent::Field(name) => quote_variant_path_field(name),
            VariantPathComponent::Element => "element".to_string(),
        })
        .collect::<Vec<_>>()
        .join(".")
}

fn quote_variant_path_field(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn boolean_column_filter_field<'a>(
    schema: &'a TableSchema,
    expr: &Expr,
) -> Option<&'a SchemaField> {
    let access = resolve_filter_field(schema, expr)?;
    (access.kind == FilterFieldAccessKind::Field
        && matches!(access.field.ducklake_type, DuckLakeType::Boolean))
    .then_some(access.field)
}

fn scalar_value(expr: &Expr) -> Option<&ScalarValue> {
    match expr {
        Expr::Literal(value, _) => Some(value),
        _ => None,
    }
}

fn scalar_values(exprs: &[Expr]) -> Option<Vec<&ScalarValue>> {
    exprs.iter().map(scalar_value).collect()
}

fn reverse_operator(op: Operator) -> Option<Operator> {
    match op {
        Operator::Eq => Some(Operator::Eq),
        Operator::Lt => Some(Operator::Gt),
        Operator::LtEq => Some(Operator::GtEq),
        Operator::Gt => Some(Operator::Lt),
        Operator::GtEq => Some(Operator::LtEq),
        _ => None,
    }
}

fn stats_may_match_comparison(
    field: &SchemaField,
    stats: &FileColumnStats,
    op: Operator,
    literal: &ScalarValue,
) -> bool {
    stats_bounds_may_match_comparison(
        field,
        stats.min_value.as_deref(),
        stats.max_value.as_deref(),
        op,
        literal,
    )
}

fn table_stats_may_match_comparison(
    field: &SchemaField,
    stats: &TableColumnStats,
    op: Operator,
    literal: &ScalarValue,
) -> bool {
    stats_bounds_may_match_comparison(
        field,
        stats.min_value.as_deref(),
        stats.max_value.as_deref(),
        op,
        literal,
    )
}

fn stats_bounds_may_match_comparison(
    field: &SchemaField,
    min: Option<&str>,
    max: Option<&str>,
    op: Operator,
    literal: &ScalarValue,
) -> bool {
    stats_bounds_may_match_comparison_for_type(&field.ducklake_type, min, max, op, literal)
}

fn stats_bounds_may_match_comparison_for_type(
    ducklake_type: &DuckLakeType,
    min: Option<&str>,
    max: Option<&str>,
    op: Operator,
    literal: &ScalarValue,
) -> bool {
    let Some(min) = min else { return true };
    let Some(max) = max else { return true };
    let Some(literal) = stats_value_from_scalar(ducklake_type, literal) else {
        return true;
    };
    let Ok(min) = StatsValue::parse_for_type(ducklake_type, min) else {
        return true;
    };
    let Ok(max) = StatsValue::parse_for_type(ducklake_type, max) else {
        return true;
    };
    if !literal.same_kind(&min) || !literal.same_kind(&max) {
        return true;
    }

    match op {
        Operator::Eq => {
            cmp_stats(&literal, &min).is_some_and(|ord| ord != std::cmp::Ordering::Less)
                && cmp_stats(&literal, &max).is_some_and(|ord| ord != std::cmp::Ordering::Greater)
        }
        Operator::Lt => {
            cmp_stats(&min, &literal).is_some_and(|ord| ord == std::cmp::Ordering::Less)
        }
        Operator::LtEq => {
            cmp_stats(&min, &literal).is_some_and(|ord| ord != std::cmp::Ordering::Greater)
        }
        Operator::Gt => {
            cmp_stats(&max, &literal).is_some_and(|ord| ord == std::cmp::Ordering::Greater)
        }
        Operator::GtEq => {
            cmp_stats(&max, &literal).is_some_and(|ord| ord != std::cmp::Ordering::Less)
        }
        _ => true,
    }
}

fn variant_stats_may_match_comparison(
    stats: Option<&Vec<&FileVariantStats>>,
    op: Operator,
    literal: &ScalarValue,
) -> bool {
    let Some(stats) = stats else { return true };
    if stats.is_empty() {
        return true;
    }

    stats.iter().any(|stats| {
        let Ok(ducklake_type) = DuckLakeType::parse(&stats.shredded_type) else {
            return true;
        };
        stats_bounds_may_match_comparison_for_type(
            &ducklake_type,
            stats.min_value.as_deref(),
            stats.max_value.as_deref(),
            op,
            literal,
        )
    })
}

fn variant_stats_may_match_in_list(
    stats: Option<&Vec<&FileVariantStats>>,
    literals: &[&ScalarValue],
) -> bool {
    literals
        .iter()
        .any(|literal| variant_stats_may_match_comparison(stats, Operator::Eq, literal))
}

fn variant_extra_stats_may_match_comparison(
    extra_stats: Option<&str>,
    path: &str,
    op: Operator,
    literal: &ScalarValue,
) -> bool {
    let Some(extra_stats) = extra_stats else {
        return true;
    };
    let Ok(value) = serde_json::from_str::<serde_json::Value>(extra_stats) else {
        return true;
    };
    let Some(entries) = value.as_array() else {
        return true;
    };

    let mut saw_matching_entry = false;
    for entry in entries {
        let Some(object) = entry.as_object() else {
            return true;
        };
        if object.get("field_name").and_then(serde_json::Value::as_str) != Some(path) {
            continue;
        }
        saw_matching_entry = true;

        let Some(shredded_type) = object
            .get("shredded_type")
            .and_then(serde_json::Value::as_str)
        else {
            return true;
        };
        let Ok(ducklake_type) = DuckLakeType::parse(shredded_type) else {
            return true;
        };
        if stats_bounds_may_match_comparison_for_type(
            &ducklake_type,
            object.get("min").and_then(serde_json::Value::as_str),
            object.get("max").and_then(serde_json::Value::as_str),
            op,
            literal,
        ) {
            return true;
        }
    }

    !saw_matching_entry
}

fn variant_extra_stats_may_match_in_list(
    extra_stats: Option<&str>,
    path: &str,
    literals: &[&ScalarValue],
) -> bool {
    literals.iter().any(|literal| {
        variant_extra_stats_may_match_comparison(extra_stats, path, Operator::Eq, literal)
    })
}

fn stats_may_match_in_list(
    field: &SchemaField,
    stats: &FileColumnStats,
    literals: &[&ScalarValue],
) -> bool {
    literals
        .iter()
        .any(|literal| stats_may_match_comparison(field, stats, Operator::Eq, literal))
}

fn table_stats_may_match_in_list(
    field: &SchemaField,
    stats: &TableColumnStats,
    literals: &[&ScalarValue],
) -> bool {
    literals
        .iter()
        .any(|literal| table_stats_may_match_comparison(field, stats, Operator::Eq, literal))
}

fn cmp_stats(left: &StatsValue, right: &StatsValue) -> Option<std::cmp::Ordering> {
    left.partial_cmp_same_kind(right)
}

fn stats_value_from_scalar(
    ty: &ducklake_catalog::DuckLakeType,
    value: &ScalarValue,
) -> Option<StatsValue> {
    match value {
        ScalarValue::Boolean(Some(v)) => Some(StatsValue::Bool(*v)),
        ScalarValue::Decimal128(Some(v), _, 0) if ty.is_signed_integer() => {
            Some(StatsValue::Int(*v))
        }
        ScalarValue::Decimal256(Some(v), _, 0) if ty.is_signed_integer() => {
            v.to_i128().map(StatsValue::Int)
        }
        ScalarValue::Decimal256(Some(v), _, 0) if ty.is_unsigned_integer() => {
            uint128_from_i256(*v).map(StatsValue::UInt)
        }
        ScalarValue::Decimal256(Some(v), _, scale)
            if matches!(ty, DuckLakeType::Decimal { .. }) =>
        {
            decimal256_stats_value(*v, u8::try_from(*scale).ok()?)
        }
        ScalarValue::Decimal32(Some(v), _, scale) => decimal_stats_value(*v as i128, *scale),
        ScalarValue::Decimal64(Some(v), _, scale) => decimal_stats_value(*v as i128, *scale),
        ScalarValue::Decimal128(Some(v), _, scale) => decimal_stats_value(*v, *scale),
        ScalarValue::Int8(Some(v)) if ty.is_signed_integer() => Some(StatsValue::Int(*v as i128)),
        ScalarValue::Int16(Some(v)) if ty.is_signed_integer() => Some(StatsValue::Int(*v as i128)),
        ScalarValue::Int32(Some(v)) if ty.is_signed_integer() => Some(StatsValue::Int(*v as i128)),
        ScalarValue::Int64(Some(v)) if ty.is_signed_integer() => Some(StatsValue::Int(*v as i128)),
        ScalarValue::UInt8(Some(v)) if ty.is_unsigned_integer() => {
            Some(StatsValue::UInt(*v as u128))
        }
        ScalarValue::UInt16(Some(v)) if ty.is_unsigned_integer() => {
            Some(StatsValue::UInt(*v as u128))
        }
        ScalarValue::UInt32(Some(v)) if ty.is_unsigned_integer() => {
            Some(StatsValue::UInt(*v as u128))
        }
        ScalarValue::UInt64(Some(v)) if ty.is_unsigned_integer() => {
            Some(StatsValue::UInt(*v as u128))
        }
        ScalarValue::Float32(Some(v)) if ty.is_float() => Some(StatsValue::Float(*v as f64)),
        ScalarValue::Float64(Some(v)) if ty.is_float() => Some(StatsValue::Float(*v)),
        ScalarValue::Date32(Some(v)) => Some(StatsValue::DateDays(*v as i64)),
        ScalarValue::Date64(Some(v)) => Some(StatsValue::DateDays(v.div_euclid(86_400_000))),
        ScalarValue::Time32Second(Some(v)) => {
            Some(StatsValue::TimeNanos(*v as i128 * 1_000_000_000))
        }
        ScalarValue::Time32Millisecond(Some(v)) => {
            Some(StatsValue::TimeNanos(*v as i128 * 1_000_000))
        }
        ScalarValue::Time64Microsecond(Some(v)) => Some(StatsValue::TimeNanos(*v as i128 * 1_000)),
        ScalarValue::Time64Nanosecond(Some(v)) => Some(StatsValue::TimeNanos(*v as i128)),
        ScalarValue::TimestampSecond(Some(v), _) => {
            Some(StatsValue::TimestampNanos(*v as i128 * 1_000_000_000))
        }
        ScalarValue::TimestampMillisecond(Some(v), _) => {
            Some(StatsValue::TimestampNanos(*v as i128 * 1_000_000))
        }
        ScalarValue::TimestampMicrosecond(Some(v), _) => {
            Some(StatsValue::TimestampNanos(*v as i128 * 1_000))
        }
        ScalarValue::TimestampNanosecond(Some(v), _) => {
            Some(StatsValue::TimestampNanos(*v as i128))
        }
        ScalarValue::IntervalYearMonth(Some(v)) if matches!(ty, DuckLakeType::Interval) => {
            Some(StatsValue::Interval {
                months: *v,
                days: 0,
                nanoseconds: 0,
            })
        }
        ScalarValue::IntervalDayTime(Some(v)) if matches!(ty, DuckLakeType::Interval) => {
            Some(StatsValue::Interval {
                months: 0,
                days: v.days,
                nanoseconds: i64::from(v.milliseconds) * 1_000_000,
            })
        }
        ScalarValue::IntervalMonthDayNano(Some(v)) if matches!(ty, DuckLakeType::Interval) => {
            Some(StatsValue::Interval {
                months: v.months,
                days: v.days,
                nanoseconds: v.nanoseconds,
            })
        }
        ScalarValue::Utf8(Some(v))
        | ScalarValue::Utf8View(Some(v))
        | ScalarValue::LargeUtf8(Some(v)) => StatsValue::parse_for_type(ty, v).ok(),
        ScalarValue::Binary(Some(v))
        | ScalarValue::BinaryView(Some(v))
        | ScalarValue::LargeBinary(Some(v)) => Some(StatsValue::Bytes(v.clone())),
        ScalarValue::FixedSizeBinary(16, Some(v)) if matches!(ty, DuckLakeType::Uuid) => {
            let bytes: [u8; 16] = v.as_slice().try_into().ok()?;
            Some(StatsValue::Uuid(bytes))
        }
        ScalarValue::FixedSizeBinary(_, Some(v)) => Some(StatsValue::Bytes(v.clone())),
        _ => None,
    }
}

fn decimal_stats_value(unscaled: i128, scale: i8) -> Option<StatsValue> {
    Some(StatsValue::Decimal {
        unscaled,
        scale: u8::try_from(scale).ok()?,
    })
}

fn remap_requires_materialization(
    remap: &ducklake_catalog::FileRemap,
    physical: &FilePhysicalSchema,
) -> bool {
    if !remap.ignored_file_field_ids.is_empty() {
        return true;
    }
    remap.sources.iter().any(|source| match &source.source {
        FieldSource::Read { field_id } => physical
            .by_field_id
            .get(field_id)
            .is_some_and(|physical| physical.physical_name != source.name),
        FieldSource::ReadAndCast { .. } | FieldSource::Default { .. } => true,
    })
}

fn ensure_materialized_remap_supported(
    schema: &TableSchema,
    _remap: &ducklake_catalog::FileRemap,
    _physical: &FilePhysicalSchema,
) -> Result<()> {
    for field in &schema.columns {
        ensure_field_remap_supported(field)?;
    }
    Ok(())
}

fn ensure_field_remap_supported(field: &SchemaField) -> Result<()> {
    match field.ducklake_type {
        DuckLakeType::Struct | DuckLakeType::List | DuckLakeType::Map => {
            for child in &field.children {
                ensure_field_remap_supported(child)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn to_df_err(err: StorageError) -> DataFusionError {
    DataFusionError::External(Box::new(err))
}

fn latest_catalog_snapshot(snapshots: &[Snapshot]) -> Result<&Snapshot> {
    snapshots
        .iter()
        .max_by_key(|snapshot| snapshot.snapshot_id)
        .ok_or_else(|| DataFusionError::Plan("DuckLake catalog has no snapshots".into()))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct MaintenanceCleanupPlan {
    operation: &'static str,
    retries_conflicts: bool,
}

impl MaintenanceCleanupPlan {
    const fn non_retrying(operation: &'static str) -> Self {
        Self {
            operation,
            retries_conflicts: false,
        }
    }

    fn retries_conflicts(&self) -> bool {
        self.retries_conflicts
    }

    async fn cleanup_session_paths(
        &self,
        state: &dyn Session,
        paths: &[ducklake_storage::ResolvedObjectStorePath],
    ) {
        debug_assert!(!self.operation.is_empty());
        debug_assert!(!self.retries_conflicts());
        cleanup_written_paths_from_session(state, paths).await;
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ConflictPlan {
    operation: &'static str,
    max_attempts: usize,
}

impl ConflictPlan {
    #[cfg(test)]
    const fn new(operation: &'static str) -> Self {
        Self {
            operation,
            max_attempts: DUCKLAKE_DEFAULT_MAX_RETRY_COUNT + 1,
        }
    }

    fn from_config(operation: &'static str, options: &ConfigOptions) -> Result<Self> {
        let max_retry_count = options
            .extensions
            .get::<DuckLakeConfig>()
            .map(DuckLakeConfig::max_retry_count)
            .unwrap_or(DUCKLAKE_DEFAULT_MAX_RETRY_COUNT);
        Self::from_max_retry_count(operation, max_retry_count)
    }

    fn from_max_retry_count(operation: &'static str, max_retry_count: usize) -> Result<Self> {
        let max_attempts = max_retry_count.checked_add(1).ok_or_else(|| {
            DataFusionError::Configuration(
                "DuckLake max_retry_count is too large to convert into commit attempts".into(),
            )
        })?;
        Ok(Self {
            operation,
            max_attempts,
        })
    }

    fn should_retry(&self, err: &CommitAttemptError, attempt: usize) -> bool {
        self.has_next_attempt(attempt)
            && match err {
                CommitAttemptError::Storage(err) => err.is_conflict(),
                CommitAttemptError::DataFusion(err) => datafusion_error_is_storage_conflict(err),
            }
    }

    fn has_next_attempt(&self, attempt: usize) -> bool {
        attempt + 1 < self.max_attempts
    }

    async fn sleep_before_retry(&self, attempt: usize) {
        let backoff_ms = 1_u64 << attempt.min(5);
        // Concurrent writers that conflict on the same commit retry in
        // lockstep with a deterministic backoff; subsecond clock noise is
        // enough to desynchronize them.
        let jitter_ms = u64::from(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|elapsed| elapsed.subsec_nanos())
                .unwrap_or(0),
        ) % (backoff_ms + 1);
        tokio::time::sleep(std::time::Duration::from_millis(backoff_ms + jitter_ms)).await;
    }

    fn regenerates_staged_paths(&self) -> bool {
        true
    }

    fn regenerated_append_file_path(
        &self,
        plan: &TableScanPlan,
        data_file_id: DataFileId,
        hive_path_prefix: Option<&str>,
    ) -> String {
        debug_assert!(self.regenerates_staged_paths());
        append_file_relative_path(plan, data_file_id, hive_path_prefix)
    }

    fn regenerated_delete_file_path(
        &self,
        plan: &TableScanPlan,
        delete_file_id: DeleteFileId,
        format: &DeleteFormat,
    ) -> String {
        debug_assert!(self.regenerates_staged_paths());
        delete_file_relative_path(plan, delete_file_id, format)
    }

    async fn cleanup_task_paths(
        &self,
        context: &Arc<TaskContext>,
        paths: &[ducklake_storage::ResolvedObjectStorePath],
    ) {
        cleanup_written_paths_from_task(context, paths).await;
    }

    async fn cleanup_session_paths(
        &self,
        state: &dyn Session,
        paths: &[ducklake_storage::ResolvedObjectStorePath],
    ) {
        cleanup_written_paths_from_session(state, paths).await;
    }

    fn exhausted_error(&self) -> DataFusionError {
        DataFusionError::Execution(format!(
            "DuckLake {} retry loop ended unexpectedly",
            self.operation
        ))
    }
}

/// Whether the session opted into path containment (`ducklake.contain_paths`).
fn ducklake_contain_paths(options: &ConfigOptions) -> bool {
    options
        .extensions
        .get::<DuckLakeConfig>()
        .is_some_and(DuckLakeConfig::contain_paths)
}

fn path_containment_error(data_path: &str, resolved: &str) -> DataFusionError {
    DataFusionError::Plan(format!(
        "DuckLake path containment (ducklake.contain_paths): resolved path {resolved:?} escapes data_path {data_path:?}"
    ))
}

/// Reject a single catalog-resolved path that escapes `data_path` when the
/// session opts into containment.
///
/// Used for freshly resolved write/maintenance paths, whose prefix
/// (`schema.path`/`table.path`) is catalog-controlled and therefore can point
/// outside `data_path` for an untrusted catalog. No-op when containment is off.
fn ensure_path_contained(options: &ConfigOptions, data_path: &str, resolved: &str) -> Result<()> {
    if ducklake_contain_paths(options) && !path_is_within(resolved, data_path) {
        return Err(path_containment_error(data_path, resolved));
    }
    Ok(())
}

/// Reject any catalog-supplied data/delete file path in a scan plan that escapes
/// `data_path` when the session opts into containment.
///
/// This is the read-side trust boundary: for an untrusted or shared catalog it
/// prevents the engine from reading files outside the configured `data_path`.
/// No-op when containment is off.
fn ensure_scan_plan_contained(options: &ConfigOptions, plan: &TableScanPlan) -> Result<()> {
    if !ducklake_contain_paths(options) {
        return Ok(());
    }
    for file in &plan.files {
        if !path_is_within(&file.resolved_path, &plan.data_path) {
            return Err(path_containment_error(&plan.data_path, &file.resolved_path));
        }
        if let Some(delete_path) = &file.resolved_delete_path
            && !path_is_within(delete_path, &plan.data_path)
        {
            return Err(path_containment_error(&plan.data_path, delete_path));
        }
    }
    Ok(())
}

fn datafusion_error_is_storage_conflict(err: &DataFusionError) -> bool {
    // A `StorageError` conflict can be wrapped at any depth as it travels up
    // through DataFusion's execution layers (External, Context, Shared,
    // Diagnostic, Collection, ...). Walk the whole chain instead of matching only
    // a single-level `External`, recursing explicitly through the DataFusion
    // wrappers whose `source()` does not descend.
    fn chain_has_conflict(err: &(dyn std::error::Error + 'static)) -> bool {
        if err
            .downcast_ref::<StorageError>()
            .is_some_and(StorageError::is_conflict)
        {
            return true;
        }
        if let Some(df) = err.downcast_ref::<DataFusionError>() {
            match df {
                DataFusionError::External(inner) => return chain_has_conflict(inner.as_ref()),
                DataFusionError::Context(_, inner) | DataFusionError::Diagnostic(_, inner) => {
                    return chain_has_conflict(inner.as_ref());
                }
                DataFusionError::Shared(inner) => return chain_has_conflict(inner.as_ref()),
                DataFusionError::Collection(errors) => {
                    return errors.iter().any(|error| chain_has_conflict(error));
                }
                _ => {}
            }
        }
        err.source().is_some_and(chain_has_conflict)
    }

    chain_has_conflict(err)
}

async fn retry_conflicting_commit<T, F, Fut>(plan: ConflictPlan, mut attempt_fn: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = std::result::Result<T, CommitAttemptError>>,
{
    for attempt in 0..plan.max_attempts {
        match attempt_fn().await {
            Ok(value) => return Ok(value),
            Err(err) if plan.should_retry(&err, attempt) => {
                plan.sleep_before_retry(attempt).await;
            }
            Err(err) => return Err(err.into_datafusion()),
        }
    }

    Err(plan.exhausted_error())
}

fn snapshot_selector_debug(selector: SnapshotSelector) -> String {
    match selector {
        SnapshotSelector::Latest => "latest".to_string(),
        SnapshotSelector::Version(v) => format!("version({})", v.0),
        SnapshotSelector::AsOf(t) => format!("as_of({t})"),
    }
}

#[cfg(test)]
#[path = "provider/tests.rs"]
mod tests;
