//! Lazy execution-time materialization of DuckLake files that cannot be read
//! through a native Parquet scan (delete files, inlined deletions, partial
//! snapshot filters, remap casts, or virtual columns).
//!
//! Reading, delete-mask evaluation, and remapping happen inside
//! [`ExecutionPlan::execute`] streams instead of `TableProvider::scan`, so
//! planning (including `EXPLAIN`) performs no data I/O and plans do not hold
//! materialized batches. Each file is one partition. The whole-file byte fetch
//! is kept per file (row-position semantics for delete masks require decoding
//! every row group in order), so memory stays transient per executing
//! partition; range reads and Parquet-level column masking are follow-ups.

use std::fmt;
use std::sync::Arc;

use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
    SendableRecordBatchStream,
};
use ducklake_catalog::{
    FilePhysicalSchema, FileRemap, ResolvedFile, ResolvedFilePartitionValue, SnapshotId,
    TableSchema,
};
use futures_util::TryStreamExt;

use crate::provider::{VirtualFileContext, projected_schema, read_materialized_file_batch_entries};

/// Why a file takes the materialized path instead of a native Parquet scan.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct MaterializeReasons {
    pub(crate) deletes: bool,
    pub(crate) inlined_deletions: bool,
    pub(crate) snapshot_filter: bool,
    pub(crate) remap: bool,
    pub(crate) virtual_columns: bool,
    /// The table has a variant column, which is unshredded on read.
    pub(crate) variant: bool,
}

impl MaterializeReasons {
    fn labels(&self) -> Vec<&'static str> {
        let mut labels = Vec::new();
        if self.deletes {
            labels.push("deletes");
        }
        if self.inlined_deletions {
            labels.push("inlined_deletions");
        }
        if self.snapshot_filter {
            labels.push("snapshot_filter");
        }
        if self.remap {
            labels.push("remap");
        }
        if self.virtual_columns {
            labels.push("virtual_columns");
        }
        if self.variant {
            labels.push("variant");
        }
        labels
    }
}

/// Everything needed to materialize one file at execution time.
#[derive(Clone)]
pub(crate) struct MaterializedFileSpec {
    pub(crate) file: ResolvedFile,
    pub(crate) remap: FileRemap,
    pub(crate) physical: FilePhysicalSchema,
    pub(crate) partition_values: Vec<ResolvedFilePartitionValue>,
    pub(crate) virtual_context: Option<VirtualFileContext>,
    pub(crate) reasons: MaterializeReasons,
}

pub(crate) struct DuckLakeMaterializeExec {
    specs: Arc<Vec<MaterializedFileSpec>>,
    table_schema: Arc<TableSchema>,
    base_schema: SchemaRef,
    read_snapshot: SnapshotId,
    projection: Option<Vec<usize>>,
    limit: Option<usize>,
    output_schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl DuckLakeMaterializeExec {
    pub(crate) fn try_new(
        specs: Vec<MaterializedFileSpec>,
        table_schema: Arc<TableSchema>,
        base_schema: SchemaRef,
        full_schema: SchemaRef,
        read_snapshot: SnapshotId,
        projection: Option<Vec<usize>>,
        limit: Option<usize>,
    ) -> Result<Self> {
        let output_schema = projected_schema(&full_schema, projection.as_deref())?;
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&output_schema)),
            Partitioning::UnknownPartitioning(specs.len().max(1)),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Ok(Self {
            specs: Arc::new(specs),
            table_schema,
            base_schema,
            read_snapshot,
            projection,
            limit,
            output_schema,
            properties,
        })
    }
}

impl fmt::Debug for DuckLakeMaterializeExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DuckLakeMaterializeExec")
            .field("files", &self.specs.len())
            .field("projection", &self.projection)
            .field("limit", &self.limit)
            .finish()
    }
}

impl DisplayAs for DuckLakeMaterializeExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match t {
            DisplayFormatType::Verbose => {
                write!(f, "DuckLakeMaterializeExec: files={}", self.specs.len())?;
                if let Some(limit) = self.limit {
                    write!(f, ", limit={limit}")?;
                }
                for spec in self.specs.iter() {
                    write!(
                        f,
                        ", file={} [{}]",
                        spec.file.resolved_path,
                        spec.reasons.labels().join("|")
                    )?;
                }
                Ok(())
            }
            _ => {
                write!(f, "DuckLakeMaterializeExec: files={}", self.specs.len())?;
                if let Some(limit) = self.limit {
                    write!(f, ", limit={limit}")?;
                }
                if let Some(projection) = &self.projection {
                    write!(f, ", projection={projection:?}")?;
                }
                Ok(())
            }
        }
    }
}

impl ExecutionPlan for DuckLakeMaterializeExec {
    fn name(&self) -> &str {
        "DuckLakeMaterializeExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.is_empty() {
            Ok(self)
        } else {
            Err(DataFusionError::Internal(
                "DuckLakeMaterializeExec does not accept children".into(),
            ))
        }
    }

    fn fetch(&self) -> Option<usize> {
        self.limit
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let Some(spec) = self.specs.get(partition).cloned() else {
            return Err(DataFusionError::Internal(format!(
                "DuckLakeMaterializeExec has no partition {partition}"
            )));
        };
        let table_schema = Arc::clone(&self.table_schema);
        let base_schema = Arc::clone(&self.base_schema);
        let output_schema = Arc::clone(&self.output_schema);
        let projection = self.projection.clone();
        let limit = self.limit;
        let read_snapshot = self.read_snapshot;
        let runtime = context.runtime_env();

        let batches = async move {
            let partition_value_refs: Vec<&ResolvedFilePartitionValue> =
                spec.partition_values.iter().collect();
            let entries = read_materialized_file_batch_entries(
                runtime.as_ref(),
                &spec.file,
                &table_schema,
                &base_schema,
                read_snapshot,
                &spec.remap,
                &spec.physical,
                &partition_value_refs,
                spec.virtual_context.as_ref(),
                false,
                false,
                limit,
            )
            .await?;

            let mut remaining = limit;
            let mut out = Vec::with_capacity(entries.len());
            for entry in entries {
                let mut batch = entry.batch;
                if let Some(indices) = &projection {
                    let columns = indices
                        .iter()
                        .map(|index| Arc::clone(batch.column(*index)) as ArrayRef)
                        .collect::<Vec<_>>();
                    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
                    batch = RecordBatch::try_new_with_options(
                        Arc::clone(&output_schema),
                        columns,
                        &options,
                    )?;
                }
                if let Some(remaining) = remaining.as_mut() {
                    if *remaining == 0 {
                        break;
                    }
                    if batch.num_rows() > *remaining {
                        batch = batch.slice(0, *remaining);
                    }
                    *remaining -= batch.num_rows();
                }
                if batch.num_rows() > 0 {
                    out.push(batch);
                }
            }
            Ok::<_, DataFusionError>(futures_util::stream::iter(out.into_iter().map(Ok)))
        };
        let stream = futures_util::stream::once(batches).try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.output_schema),
            stream,
        )))
    }
}
