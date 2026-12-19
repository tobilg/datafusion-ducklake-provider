use std::collections::HashMap;
use std::fmt::{self, Debug};
use std::fs;
use std::path::PathBuf;
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};

use async_trait::async_trait;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::{
    CatalogProvider, MemoryCatalogProvider, SchemaProvider, Session, TableProvider,
    memory::{MemTable, MemorySchemaProvider},
};
use datafusion::common::Column;
use datafusion::datasource::ViewTable;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{object_store::ObjectStoreUrl, runtime_env::RuntimeEnv};
use datafusion::logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder, TableType};
use datafusion::object_store::{ObjectStoreExt, path::Path as ObjectStorePath};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::{SessionConfig, SessionContext};
use ducklake_catalog::{
    CatalogError, SchemaEntry, Snapshot, SnapshotId, SnapshotSelector, TableEntry, TableId,
    ViewEntry, resolve_snapshot,
};
#[cfg(feature = "sqlite")]
use ducklake_storage::sqlite::SqliteCatalog;
use ducklake_storage::{CatalogBackend, StorageError};
use ducklake_storage::{
    CreateSchemaCommit, CreateTableCommit, CreateTableWithFilesCommit,
    CreateTableWithInlinedDataCommit, CreateViewCommit, DropSchemaCommit, DropTableCommit,
    DropViewCommit, create_table_columns_from_arrow_schema,
};
use futures_util::future::BoxFuture;

use crate::DuckLakeTable;
use crate::config::{DUCKLAKE_DEFAULT_DATA_INLINING_ROW_LIMIT, DuckLakeConfig};
use crate::planner::register_ducklake_virtual_column_analyzer;
use crate::provider::{
    StagedCreateTableAppendFile, StagedCreateTableData, stage_create_table_data,
    write_staged_parquet_from_runtime_env,
};

pub struct DuckLakeCatalog<B> {
    backend: Arc<B>,
    catalog_name: String,
    schemas: RwLock<HashMap<String, Arc<DuckLakeSchema<B>>>>,
    include_virtual_columns: bool,
    virtual_snapshot_null_after: Option<SnapshotId>,
    snapshot: Option<SnapshotSelector>,
    read_only: bool,
    runtime_env: Option<Arc<RuntimeEnv>>,
    session_default_data_inlining_row_limit: Arc<RwLock<usize>>,
}

impl<B> Debug for DuckLakeCatalog<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let schemas = read_lock(&self.schemas);
        let mut schemas: Vec<_> = schemas.keys().cloned().collect();
        schemas.sort();
        f.debug_struct("DuckLakeCatalog")
            .field("schemas", &schemas)
            .field("read_only", &self.read_only)
            .finish()
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct DuckLakeCatalogOptions {
    pub read_only: bool,
}

impl<B> DuckLakeCatalog<B>
where
    B: CatalogBackend + 'static,
{
    pub async fn try_new(backend: Arc<B>) -> Result<Self> {
        let catalog = Self {
            backend,
            catalog_name: "ducklake".to_string(),
            schemas: RwLock::new(HashMap::new()),
            include_virtual_columns: false,
            virtual_snapshot_null_after: None,
            snapshot: None,
            read_only: false,
            runtime_env: None,
            session_default_data_inlining_row_limit: Arc::new(RwLock::new(
                DUCKLAKE_DEFAULT_DATA_INLINING_ROW_LIMIT,
            )),
        };
        catalog.refresh().await?;
        Ok(catalog)
    }

    pub async fn try_new_at_snapshot(backend: Arc<B>, snapshot: SnapshotSelector) -> Result<Self> {
        let catalog = Self {
            backend,
            catalog_name: "ducklake".to_string(),
            schemas: RwLock::new(HashMap::new()),
            include_virtual_columns: false,
            virtual_snapshot_null_after: None,
            snapshot: Some(snapshot),
            read_only: false,
            runtime_env: None,
            session_default_data_inlining_row_limit: Arc::new(RwLock::new(
                DUCKLAKE_DEFAULT_DATA_INLINING_ROW_LIMIT,
            )),
        };
        catalog.refresh().await?;
        Ok(catalog)
    }

    pub async fn try_new_with_virtual_columns(backend: Arc<B>) -> Result<Self> {
        let catalog = Self {
            backend,
            catalog_name: "ducklake".to_string(),
            schemas: RwLock::new(HashMap::new()),
            include_virtual_columns: true,
            virtual_snapshot_null_after: None,
            snapshot: None,
            read_only: false,
            runtime_env: None,
            session_default_data_inlining_row_limit: Arc::new(RwLock::new(
                DUCKLAKE_DEFAULT_DATA_INLINING_ROW_LIMIT,
            )),
        };
        catalog.refresh().await?;
        Ok(catalog)
    }

    pub async fn try_new_at_snapshot_with_virtual_columns(
        backend: Arc<B>,
        snapshot: SnapshotSelector,
    ) -> Result<Self> {
        let catalog = Self {
            backend,
            catalog_name: "ducklake".to_string(),
            schemas: RwLock::new(HashMap::new()),
            include_virtual_columns: true,
            virtual_snapshot_null_after: None,
            snapshot: Some(snapshot),
            read_only: false,
            runtime_env: None,
            session_default_data_inlining_row_limit: Arc::new(RwLock::new(
                DUCKLAKE_DEFAULT_DATA_INLINING_ROW_LIMIT,
            )),
        };
        catalog.refresh().await?;
        Ok(catalog)
    }

    #[cfg(any(
        feature = "sqlite",
        feature = "duckdb",
        feature = "postgres",
        feature = "quack"
    ))]
    pub(crate) fn backend_dyn(&self) -> Arc<dyn CatalogBackend> {
        Arc::clone(&self.backend) as Arc<dyn CatalogBackend>
    }

    #[cfg(any(
        feature = "sqlite",
        feature = "duckdb",
        feature = "postgres",
        feature = "quack"
    ))]
    pub(crate) fn snapshot_selector(&self) -> Option<SnapshotSelector> {
        self.snapshot
    }

    #[cfg(any(
        feature = "sqlite",
        feature = "duckdb",
        feature = "postgres",
        feature = "quack"
    ))]
    pub(crate) fn read_only(&self) -> bool {
        self.read_only
    }

    pub async fn drop_view(
        &self,
        schema_name: &str,
        view_name: &str,
        commit_message: impl Into<String>,
    ) -> Result<SnapshotId> {
        self.ensure_writable("drop a DuckLake view")?;
        if self.snapshot.is_some() {
            return Err(DataFusionError::Plan(
                "cannot drop a DuckLake view through a snapshot-pinned catalog".into(),
            ));
        }
        let snapshot = self
            .backend
            .commit_drop_view(DropViewCommit {
                schema_name: schema_name.to_string(),
                view_name: view_name.to_string(),
                commit_message: commit_message.into(),
            })
            .await
            .map_err(to_df_err)?;
        self.refresh().await?;
        Ok(snapshot)
    }

    fn ensure_writable(&self, operation: &str) -> Result<()> {
        if self.read_only {
            return Err(DataFusionError::Plan(format!(
                "cannot {operation} through a read-only DuckLake catalog"
            )));
        }
        Ok(())
    }

    #[cfg(any(
        feature = "sqlite",
        feature = "duckdb",
        feature = "postgres",
        feature = "quack"
    ))]
    pub(crate) fn set_session_default_data_inlining_row_limit(&self, limit: usize) {
        *write_lock(&self.session_default_data_inlining_row_limit) = limit;
    }

    pub async fn refresh(&self) -> Result<()> {
        validate_metadata(&self.backend).await?;
        let snapshot = resolve_catalog_snapshot(&self.backend, self.snapshot).await?;
        let schemas = self.backend.schemas_at(snapshot).await.map_err(to_df_err)?;
        let mut loaded = Vec::with_capacity(schemas.len());
        for schema in schemas {
            let table_names = self
                .backend
                .tables_at(schema.schema_id, snapshot)
                .await
                .map_err(to_df_err)?
                .into_iter()
                .map(|table| table.table_name)
                .collect::<Vec<_>>();
            let view_names = views_at_or_empty(self.backend.as_ref(), schema.schema_id, snapshot)
                .await?
                .into_iter()
                .map(|view| view.view_name)
                .collect::<Vec<_>>();
            loaded.push((
                schema.schema_name,
                CatalogObjectNames {
                    table_names,
                    view_names,
                },
            ));
        }

        let existing = read_lock(&self.schemas);
        let mut providers = HashMap::new();
        for (schema_name, object_names) in loaded {
            let provider = existing.get(&schema_name).cloned().unwrap_or_else(|| {
                Arc::new(DuckLakeSchema::new(
                    Arc::clone(&self.backend),
                    self.catalog_name.clone(),
                    schema_name.clone(),
                    self.include_virtual_columns,
                    self.virtual_snapshot_null_after,
                    self.snapshot,
                    self.read_only,
                    self.runtime_env.clone(),
                    Arc::clone(&self.session_default_data_inlining_row_limit),
                ))
            });
            provider.set_object_names(object_names);
            providers.insert(schema_name, provider);
        }
        drop(existing);

        *write_lock(&self.schemas) = providers;
        Ok(())
    }
}

fn ducklake_session_default_data_inlining_row_limit(ctx: &SessionContext) -> usize {
    ctx.state()
        .config_options()
        .extensions
        .get::<DuckLakeConfig>()
        .map(DuckLakeConfig::default_data_inlining_row_limit)
        .unwrap_or(DUCKLAKE_DEFAULT_DATA_INLINING_ROW_LIMIT)
}

#[cfg(feature = "sqlite")]
impl DuckLakeCatalog<SqliteCatalog> {
    pub(crate) fn sqlite_catalog_path(&self) -> &std::path::Path {
        self.backend.path()
    }

    pub(crate) async fn refresh_sqlite(&self) -> Result<()> {
        self.refresh().await
    }
}

impl<B> CatalogProvider for DuckLakeCatalog<B>
where
    B: CatalogBackend + 'static,
{
    fn schema_names(&self) -> Vec<String> {
        let schemas = read_lock(&self.schemas);
        let mut names: Vec<_> = schemas.keys().cloned().collect();
        names.sort();
        names
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        let schemas = read_lock(&self.schemas);
        schemas
            .get(name)
            .or_else(|| unique_case_insensitive_map_value(&schemas, name))
            .map(|schema| Arc::clone(schema) as Arc<dyn SchemaProvider>)
    }

    fn register_schema(
        &self,
        name: &str,
        schema: Arc<dyn SchemaProvider>,
    ) -> Result<Option<Arc<dyn SchemaProvider>>> {
        if self.snapshot.is_some() {
            return Err(DataFusionError::Plan(
                "cannot create a DuckLake schema through a snapshot-pinned catalog".into(),
            ));
        }
        self.ensure_writable("create a DuckLake schema")?;
        if !schema.table_names().is_empty() {
            return Err(DataFusionError::Plan(
                "DuckLake CREATE SCHEMA only supports empty DataFusion schema providers".into(),
            ));
        }
        {
            let schemas = read_lock(&self.schemas);
            if schemas.contains_key(name)
                || unique_case_insensitive_name(schemas.keys().map(String::as_str), name).is_some()
            {
                return Err(DataFusionError::Plan(format!(
                    "DuckLake schema {name:?} already exists"
                )));
            }
        }

        let commit = CreateSchemaCommit {
            schema_name: name.to_string(),
            parent_schema: None,
            commit_message: "datafusion create schema".into(),
        };
        commit_create_schema_blocking(Arc::clone(&self.backend), commit)?;
        let provider = Arc::new(DuckLakeSchema::new(
            Arc::clone(&self.backend),
            self.catalog_name.clone(),
            name.to_string(),
            self.include_virtual_columns,
            self.virtual_snapshot_null_after,
            self.snapshot,
            self.read_only,
            self.runtime_env.clone(),
            Arc::clone(&self.session_default_data_inlining_row_limit),
        ));
        write_lock(&self.schemas).insert(name.to_string(), provider);
        Ok(None)
    }

    fn deregister_schema(
        &self,
        name: &str,
        cascade: bool,
    ) -> Result<Option<Arc<dyn SchemaProvider>>> {
        if self.snapshot.is_some() {
            return Err(DataFusionError::Plan(
                "cannot drop a DuckLake schema through a snapshot-pinned catalog".into(),
            ));
        }
        self.ensure_writable("drop a DuckLake schema")?;
        let (schema_name, existing) = {
            let schemas = read_lock(&self.schemas);
            let schema_name = if schemas.contains_key(name) {
                Some(name.to_string())
            } else {
                unique_case_insensitive_name(schemas.keys().map(String::as_str), name)
                    .map(str::to_string)
            };
            let Some(schema_name) = schema_name else {
                return Ok(None);
            };
            let existing = schemas.get(&schema_name).cloned();
            (schema_name, existing)
        };
        let commit = DropSchemaCommit {
            schema_name: schema_name.clone(),
            cascade,
            commit_message: "datafusion drop schema".into(),
        };
        commit_drop_schema_blocking(Arc::clone(&self.backend), commit)?;
        let removed = write_lock(&self.schemas)
            .remove(&schema_name)
            .or(existing)
            .map(|schema| schema as Arc<dyn SchemaProvider>);
        Ok(removed)
    }
}

pub struct DuckLakeSchema<B> {
    backend: Arc<B>,
    catalog_name: String,
    schema_name: String,
    object_names: RwLock<CatalogObjectNames>,
    include_virtual_columns: bool,
    virtual_snapshot_null_after: Option<SnapshotId>,
    snapshot: Option<SnapshotSelector>,
    read_only: bool,
    runtime_env: Option<Arc<RuntimeEnv>>,
    session_default_data_inlining_row_limit: Arc<RwLock<usize>>,
}

impl<B> Debug for DuckLakeSchema<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let object_names = read_lock(&self.object_names);
        f.debug_struct("DuckLakeSchema")
            .field("schema_name", &self.schema_name)
            .field("table_names", &object_names.table_names)
            .field("view_names", &object_names.view_names)
            .finish()
    }
}

impl<B> DuckLakeSchema<B>
where
    B: CatalogBackend + 'static,
{
    #[allow(clippy::too_many_arguments)]
    fn new(
        backend: Arc<B>,
        catalog_name: String,
        schema_name: String,
        include_virtual_columns: bool,
        virtual_snapshot_null_after: Option<SnapshotId>,
        snapshot: Option<SnapshotSelector>,
        read_only: bool,
        runtime_env: Option<Arc<RuntimeEnv>>,
        session_default_data_inlining_row_limit: Arc<RwLock<usize>>,
    ) -> Self {
        Self {
            backend,
            catalog_name,
            schema_name,
            object_names: RwLock::new(CatalogObjectNames::default()),
            include_virtual_columns,
            virtual_snapshot_null_after,
            snapshot,
            read_only,
            runtime_env,
            session_default_data_inlining_row_limit,
        }
    }

    pub async fn refresh(&self) -> Result<()> {
        validate_metadata(&self.backend).await?;
        let snapshot = resolve_catalog_snapshot(&self.backend, self.snapshot).await?;
        let schemas = self.backend.schemas_at(snapshot).await.map_err(to_df_err)?;
        let Some(schema) = resolve_catalog_entry(schemas, &self.schema_name, "schema", |schema| {
            &schema.schema_name
        })?
        else {
            self.set_object_names(CatalogObjectNames::default());
            return Ok(());
        };
        let table_names = self
            .backend
            .tables_at(schema.schema_id, snapshot)
            .await
            .map_err(to_df_err)?
            .into_iter()
            .map(|table| table.table_name)
            .collect::<Vec<_>>();
        let view_names = views_at_or_empty(self.backend.as_ref(), schema.schema_id, snapshot)
            .await?
            .into_iter()
            .map(|view| view.view_name)
            .collect::<Vec<_>>();
        self.set_object_names(CatalogObjectNames {
            table_names,
            view_names,
        });
        Ok(())
    }

    fn set_object_names(&self, object_names: CatalogObjectNames) {
        *write_lock(&self.object_names) = object_names;
    }
}

#[async_trait]
impl<B> SchemaProvider for DuckLakeSchema<B>
where
    B: CatalogBackend + 'static,
{
    fn table_names(&self) -> Vec<String> {
        let object_names = read_lock(&self.object_names);
        let mut names = object_names.table_names.clone();
        names.extend(object_names.view_names.iter().cloned());
        names.sort();
        names.dedup();
        names
    }

    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>, DataFusionError> {
        if matches!(
            read_lock(&self.object_names).object_type(name)?,
            Some(TableType::View)
        ) {
            match create_view(
                &self.backend,
                &self.schema_name,
                name,
                self.include_virtual_columns,
                self.snapshot,
            )
            .await
            {
                Ok(view) => return Ok(Some(Arc::new(view))),
                Err(err) if is_view_table_dependency_not_found(&err) => {
                    return create_dangling_view_handle(
                        &self.backend,
                        &self.schema_name,
                        name,
                        self.snapshot,
                        err,
                    )
                    .await
                    .map(|view| Some(Arc::new(view) as Arc<dyn TableProvider>));
                }
                Err(err) => return Err(err),
            }
        }

        match create_table(
            &self.backend,
            &self.schema_name,
            name,
            self.include_virtual_columns,
            self.virtual_snapshot_null_after,
            self.snapshot,
            self.read_only,
        )
        .await
        {
            Ok(table) => Ok(Some(Arc::new(table))),
            Err(err) if is_catalog_not_found(&err) => {
                match create_view(
                    &self.backend,
                    &self.schema_name,
                    name,
                    self.include_virtual_columns,
                    self.snapshot,
                )
                .await
                {
                    Ok(view) => Ok(Some(Arc::new(view))),
                    Err(err) if is_view_table_dependency_not_found(&err) => {
                        match create_dangling_view_handle(
                            &self.backend,
                            &self.schema_name,
                            name,
                            self.snapshot,
                            err,
                        )
                        .await
                        {
                            Ok(view) => Ok(Some(Arc::new(view) as Arc<dyn TableProvider>)),
                            Err(err) if is_catalog_not_found(&err) => Ok(None),
                            Err(err) => Err(err),
                        }
                    }
                    Err(err) => Err(err),
                }
            }
            Err(err) => Err(err),
        }
    }

    async fn table_type(&self, name: &str) -> Result<Option<TableType>> {
        if let Some(table_type) = {
            let object_names = read_lock(&self.object_names);
            object_names.object_type(name)?
        } {
            return Ok(Some(table_type));
        }

        match create_table(
            &self.backend,
            &self.schema_name,
            name,
            self.include_virtual_columns,
            self.virtual_snapshot_null_after,
            self.snapshot,
            self.read_only,
        )
        .await
        {
            Ok(_) => Ok(Some(TableType::Base)),
            Err(err) if is_catalog_not_found(&err) => {
                match create_view(
                    &self.backend,
                    &self.schema_name,
                    name,
                    self.include_virtual_columns,
                    self.snapshot,
                )
                .await
                {
                    Ok(_) => Ok(Some(TableType::View)),
                    Err(err) if is_catalog_not_found(&err) => Ok(None),
                    Err(err) => Err(err),
                }
            }
            Err(err) => Err(err),
        }
    }

    fn register_table(
        &self,
        name: String,
        table: Arc<dyn TableProvider>,
    ) -> Result<Option<Arc<dyn TableProvider>>> {
        if self.snapshot.is_some() {
            return Err(DataFusionError::Plan(
                "cannot create a DuckLake table through a snapshot-pinned catalog".into(),
            ));
        }
        if self.read_only {
            return Err(DataFusionError::Plan(
                "cannot create a DuckLake table through a read-only DuckLake catalog".into(),
            ));
        }
        {
            let object_names = read_lock(&self.object_names);
            if object_names.contains(&name) {
                return Err(DataFusionError::Plan(format!(
                    "DuckLake table or view {name:?} already exists"
                )));
            }
        }
        if table.table_type() == TableType::View {
            let definition = table.get_table_definition().ok_or_else(|| {
                DataFusionError::Plan("DuckLake CREATE VIEW requires a SQL view definition".into())
            })?;
            let view = create_view_commit_from_definition(
                &self.catalog_name,
                &self.schema_name,
                &name,
                definition,
            )?;
            commit_create_view_blocking(Arc::clone(&self.backend), view)?;
            write_lock(&self.object_names).insert_view(name);
            return Ok(None);
        }
        if table.table_type() != TableType::Base {
            return Err(DataFusionError::Plan(
                "DuckLake CREATE TABLE only supports base tables and views".into(),
            ));
        }
        ensure_no_column_defaults(table.as_ref())?;
        let batches = memory_table_batches(table.as_ref())?;
        let columns =
            create_table_columns_from_arrow_schema(table.schema().as_ref()).map_err(to_df_err)?;
        let commit = CreateTableCommit {
            schema_name: self.schema_name.clone(),
            table_name: name.clone(),
            columns,
            commit_message: "datafusion create table".into(),
        };
        if batches.is_empty() {
            commit_create_table_blocking(Arc::clone(&self.backend), commit)?;
        } else {
            commit_create_table_with_data_blocking(
                Arc::clone(&self.backend),
                commit,
                table.schema(),
                batches,
                self.runtime_env.clone(),
                *read_lock(&self.session_default_data_inlining_row_limit),
            )?;
        }
        write_lock(&self.object_names).insert_table(name);
        Ok(None)
    }

    fn deregister_table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        if self.snapshot.is_some() {
            return Err(DataFusionError::Plan(
                "cannot drop a DuckLake table through a snapshot-pinned catalog".into(),
            ));
        }
        if self.read_only {
            return Err(DataFusionError::Plan(
                "cannot drop a DuckLake table through a read-only DuckLake catalog".into(),
            ));
        }
        let table_name = {
            let object_names = read_lock(&self.object_names);
            match object_names.object_type(name)? {
                Some(TableType::Base) => {
                    object_names.resolve_table_name(name).ok_or_else(|| {
                        DataFusionError::Plan(format!("DuckLake table {name:?} not found"))
                    })?
                }
                Some(TableType::View) => {
                    return Err(DataFusionError::Plan(format!(
                        "DuckLake view {name:?} cannot be deregistered as a table; use DROP VIEW through ducklake_sql"
                    )));
                }
                Some(other) => {
                    return Err(DataFusionError::Plan(format!(
                        "DuckLake cannot drop object {name:?} of type {other:?} as a table"
                    )));
                }
                None => return Ok(None),
            }
        };
        let commit = DropTableCommit {
            schema_name: self.schema_name.clone(),
            table_name: table_name.clone(),
            commit_message: "datafusion drop table".into(),
        };
        commit_drop_table_blocking(Arc::clone(&self.backend), commit)?;
        write_lock(&self.object_names).remove_table(&table_name);
        Ok(None)
    }

    fn table_exist(&self, name: &str) -> bool {
        let object_names = read_lock(&self.object_names);
        object_names.contains(name)
    }
}

#[derive(Debug)]
struct DanglingDuckLakeView {
    schema: SchemaRef,
    qualified_name: String,
    sql: String,
    planning_error: String,
}

#[async_trait]
impl TableProvider for DanglingDuckLakeView {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::View
    }

    fn get_table_definition(&self) -> Option<&str> {
        Some(&self.sql)
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        _projection: Option<&[usize]>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Err(DataFusionError::Plan(format!(
            "DuckLake view {} could not be planned: {}",
            self.qualified_name, self.planning_error
        )))
    }
}

#[derive(Debug, Clone, Default)]
struct CatalogObjectNames {
    table_names: Vec<String>,
    view_names: Vec<String>,
}

impl CatalogObjectNames {
    fn contains(&self, requested: &str) -> bool {
        self.table_names.iter().any(|table| table == requested)
            || self.view_names.iter().any(|view| view == requested)
            || unique_case_insensitive_name(
                self.table_names
                    .iter()
                    .chain(self.view_names.iter())
                    .map(String::as_str),
                requested,
            )
            .is_some()
    }

    fn object_type(&self, requested: &str) -> Result<Option<TableType>> {
        if self.table_names.iter().any(|table| table == requested) {
            return Ok(Some(TableType::Base));
        }
        if self.view_names.iter().any(|view| view == requested) {
            return Ok(Some(TableType::View));
        }

        let table_matches = self
            .table_names
            .iter()
            .filter(|table| table.eq_ignore_ascii_case(requested))
            .count();
        let view_matches = self
            .view_names
            .iter()
            .filter(|view| view.eq_ignore_ascii_case(requested))
            .count();

        match (table_matches, view_matches) {
            (1, 0) => Ok(Some(TableType::Base)),
            (0, 1) => Ok(Some(TableType::View)),
            (0, 0) => Ok(None),
            _ => Err(DataFusionError::Plan(format!(
                "ambiguous DuckLake catalog object identifier {requested:?}: multiple entries differ only by ASCII case"
            ))),
        }
    }

    fn resolve_table_name(&self, requested: &str) -> Option<String> {
        self.table_names
            .iter()
            .find(|table| table.as_str() == requested)
            .map(String::as_str)
            .or_else(|| {
                unique_case_insensitive_name(self.table_names.iter().map(String::as_str), requested)
            })
            .map(str::to_string)
    }

    fn insert_table(&mut self, name: String) {
        self.table_names.push(name);
        self.table_names.sort();
        self.table_names.dedup();
    }

    fn insert_view(&mut self, name: String) {
        self.view_names.push(name);
        self.view_names.sort();
        self.view_names.dedup();
    }

    fn remove_table(&mut self, name: &str) {
        self.table_names.retain(|table| table != name);
    }
}

fn memory_table_batches(table: &dyn TableProvider) -> Result<Vec<RecordBatch>> {
    let Some(mem_table) = table.downcast_ref::<MemTable>() else {
        return Err(DataFusionError::Plan(
            "DuckLake CREATE TABLE through catalog provider only supports DataFusion memory-table DDL input".into(),
        ));
    };

    let mut out = Vec::new();
    let mut rows = 0_usize;
    for partition in &mem_table.batches {
        let batches = partition.try_read().map_err(|_| {
            DataFusionError::Plan(
                "DuckLake CREATE TABLE could not inspect DataFusion memory-table batches".into(),
            )
        })?;
        for batch in batches.iter().filter(|batch| batch.num_rows() > 0) {
            rows = rows.checked_add(batch.num_rows()).ok_or_else(|| {
                DataFusionError::Plan("DuckLake CREATE TABLE row count overflow".into())
            })?;
            out.push(batch.clone());
        }
    }
    Ok(out)
}

fn ensure_no_column_defaults(table: &dyn TableProvider) -> Result<()> {
    let schema = table.schema();
    for field in schema.fields() {
        if table.get_column_default(field.name()).is_some() {
            return Err(DataFusionError::NotImplemented(
                "DuckLake catalog-provider CREATE TABLE does not support column DEFAULT or generated expressions".into(),
            ));
        }
    }
    Ok(())
}

#[derive(Debug)]
enum WrittenCreateTableFile {
    Local(PathBuf),
    Remote {
        object_store_url: String,
        object_path: String,
    },
}

async fn write_staged_create_files(
    files: &[StagedCreateTableAppendFile],
    runtime_env: Option<&Arc<RuntimeEnv>>,
) -> Result<Vec<WrittenCreateTableFile>> {
    let mut written_paths = Vec::new();
    for file in files {
        if let Err(err) = write_staged_parquet_from_runtime_env(
            runtime_env,
            &file.resolved_write_path,
            file.temp_path.as_ref(),
        )
        .await
        {
            cleanup_create_table_files(runtime_env, &written_paths).await;
            return Err(err);
        }

        if !file.resolved_write_path.is_local {
            written_paths.push(WrittenCreateTableFile::Remote {
                object_store_url: file.resolved_write_path.object_store_url.clone(),
                object_path: file.resolved_write_path.object_path.clone(),
            });
            continue;
        }

        let local_path = PathBuf::from(&file.resolved_write_path.object_path);
        written_paths.push(WrittenCreateTableFile::Local(local_path));
    }
    Ok(written_paths)
}

async fn cleanup_create_table_files(
    runtime_env: Option<&Arc<RuntimeEnv>>,
    paths: &[WrittenCreateTableFile],
) {
    for path in paths.iter().rev() {
        match path {
            WrittenCreateTableFile::Local(path) => {
                let _ = fs::remove_file(path);
            }
            WrittenCreateTableFile::Remote {
                object_store_url,
                object_path,
            } => {
                let Some(runtime_env) = runtime_env else {
                    continue;
                };
                let Ok(object_store_url) = ObjectStoreUrl::parse(object_store_url) else {
                    continue;
                };
                let Ok(store) = runtime_env.object_store(&object_store_url) else {
                    continue;
                };
                let _ = store
                    .delete(&ObjectStorePath::from(object_path.clone()))
                    .await;
            }
        }
    }
}

fn create_view_commit_from_definition(
    catalog_name: &str,
    schema_name: &str,
    view_name: &str,
    definition: &str,
) -> Result<CreateViewCommit> {
    let (sql, column_aliases) = split_create_view_definition(definition)?;
    let sql = normalize_created_view_sql(&sql, catalog_name, schema_name);
    Ok(CreateViewCommit {
        schema_name: schema_name.to_string(),
        view_name: view_name.to_string(),
        dialect: "duckdb".to_string(),
        sql,
        column_aliases,
        commit_message: "datafusion create view".into(),
    })
}

fn split_create_view_definition(definition: &str) -> Result<(String, Option<String>)> {
    let definition = definition.trim().trim_end_matches(';').trim();
    let Some(as_start) = find_top_level_as_keyword(definition) else {
        return Err(DataFusionError::Plan(
            "DuckLake CREATE VIEW could not find AS in view definition".into(),
        ));
    };
    let before_as = definition[..as_start].trim_end();
    let after_as = definition[as_start + 2..].trim_start();
    if after_as.is_empty() {
        return Err(DataFusionError::Plan(
            "DuckLake CREATE VIEW definition has empty query SQL".into(),
        ));
    }
    let column_aliases = trailing_parenthesized_aliases(before_as)?;
    Ok((after_as.to_string(), column_aliases))
}

fn normalize_created_view_sql(sql: &str, catalog_name: &str, schema_name: &str) -> String {
    let mut rewritten = String::with_capacity(sql.len());
    let mut cursor = 0;
    let mut last = 0;
    while cursor < sql.len() {
        if let Some(next) = skip_sql_literal(sql, cursor) {
            cursor = next;
            continue;
        }
        let Some(path) = read_sql_table_path(sql, cursor) else {
            cursor += next_char_len(sql, cursor);
            continue;
        };
        if let Some(replacement) =
            ducklake_local_created_view_path(&path.parts, catalog_name, schema_name)
        {
            rewritten.push_str(&sql[last..path.start]);
            rewritten.push_str(&replacement);
            last = path.end;
        }
        cursor = path.end;
    }
    rewritten.push_str(&sql[last..]);
    rewritten
}

fn ducklake_local_created_view_path(
    parts: &[String],
    catalog_name: &str,
    schema_name: &str,
) -> Option<String> {
    match parts {
        [catalog, schema, table]
            if is_ducklake_view_catalog_alias(catalog, catalog_name)
                && schema.eq_ignore_ascii_case(schema_name) =>
        {
            if schema.eq_ignore_ascii_case("main") {
                Some(format!(
                    "{{DUCKLAKE_CATALOG}}.{}",
                    format_sql_identifier(table)
                ))
            } else {
                Some(format!(
                    "{{DUCKLAKE_CATALOG}}.{}.{}",
                    format_sql_identifier(schema),
                    format_sql_identifier(table)
                ))
            }
        }
        [catalog, schema, table] if is_ducklake_view_catalog_alias(catalog, catalog_name) => {
            Some(format!(
                "{{DUCKLAKE_CATALOG}}.{}.{}",
                format_sql_identifier(schema),
                format_sql_identifier(table)
            ))
        }
        _ => None,
    }
}

fn is_ducklake_view_catalog_alias(catalog: &str, registered_catalog_name: &str) -> bool {
    catalog.eq_ignore_ascii_case(registered_catalog_name)
        || catalog.eq_ignore_ascii_case("ducklake")
        || catalog.eq_ignore_ascii_case("datafusion")
}

fn format_sql_identifier(identifier: &str) -> String {
    let mut chars = identifier.chars();
    let needs_quotes = !matches!(chars.next(), Some(ch) if ch == '_' || ch.is_ascii_lowercase())
        || chars.any(|ch| !(ch == '_' || ch.is_ascii_lowercase() || ch.is_ascii_digit()));
    if needs_quotes {
        format!("\"{}\"", identifier.replace('"', "\"\""))
    } else {
        identifier.to_string()
    }
}

fn find_top_level_as_keyword(sql: &str) -> Option<usize> {
    let mut cursor = 0;
    let mut depth = 0_i32;
    while cursor < sql.len() {
        if let Some(next) = skip_sql_literal(sql, cursor) {
            cursor = next;
            continue;
        }
        if let Some(identifier) = read_sql_identifier(sql, cursor) {
            if depth == 0 && identifier.value.eq_ignore_ascii_case("as") {
                return Some(cursor);
            }
            cursor = identifier.end;
            continue;
        }
        match sql.as_bytes()[cursor] {
            b'(' => {
                depth += 1;
                cursor += 1;
            }
            b')' => {
                depth = depth.saturating_sub(1);
                cursor += 1;
            }
            _ => cursor += next_char_len(sql, cursor),
        }
    }
    None
}

fn trailing_parenthesized_aliases(before_as: &str) -> Result<Option<String>> {
    let before_as = before_as.trim_end();
    if !before_as.ends_with(')') {
        return Ok(None);
    }
    let Some(open) = matching_open_paren(before_as) else {
        return Err(DataFusionError::Plan(
            "DuckLake CREATE VIEW definition has malformed column aliases".into(),
        ));
    };
    let aliases = before_as[open + 1..before_as.len() - 1].trim();
    if aliases.is_empty() {
        return Err(DataFusionError::Plan(
            "DuckLake CREATE VIEW column alias list is empty".into(),
        ));
    }
    Ok(Some(encode_ducklake_column_aliases(
        &parse_view_column_aliases(aliases)?,
    )))
}

fn encode_ducklake_column_aliases(aliases: &[String]) -> String {
    aliases
        .iter()
        .map(|alias| format!("\"{}\"", alias.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(",")
}

fn matching_open_paren(sql: &str) -> Option<usize> {
    let mut stack = Vec::new();
    let mut cursor = 0;
    while cursor < sql.len() {
        if let Some(next) = skip_sql_literal(sql, cursor) {
            cursor = next;
            continue;
        }
        if let Some(identifier) = read_sql_identifier(sql, cursor) {
            cursor = identifier.end;
            continue;
        }
        match sql.as_bytes()[cursor] {
            b'(' => {
                stack.push(cursor);
                cursor += 1;
            }
            b')' => {
                let open = stack.pop()?;
                if skip_ascii_whitespace(sql, cursor + 1) == sql.len() {
                    return Some(open);
                }
                cursor += 1;
            }
            _ => cursor += next_char_len(sql, cursor),
        }
    }
    None
}

fn latest_snapshot(snapshots: &[Snapshot]) -> Result<&Snapshot> {
    snapshots
        .iter()
        .max_by_key(|snapshot| snapshot.snapshot_id)
        .ok_or_else(|| DataFusionError::Plan("DuckLake catalog has no snapshots".into()))
}

fn schema_at_snapshot(schemas: Vec<SchemaEntry>, schema_name: &str) -> Result<SchemaEntry> {
    resolve_catalog_entry(schemas, schema_name, "schema", |schema| &schema.schema_name)?.ok_or_else(
        || {
            to_df_err(StorageError::Catalog(CatalogError::NotFound(format!(
                "schema {schema_name}"
            ))))
        },
    )
}

fn commit_create_table_with_data_blocking<B>(
    backend: Arc<B>,
    commit: CreateTableCommit,
    input_schema: SchemaRef,
    batches: Vec<RecordBatch>,
    runtime_env: Option<Arc<RuntimeEnv>>,
    session_default_data_inlining_row_limit: usize,
) -> Result<SnapshotId>
where
    B: CatalogBackend + 'static,
{
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|err| DataFusionError::External(Box::new(err)))?;
        runtime.block_on(async move {
            for attempt in 0..64 {
                let metadata = backend.metadata().await.map_err(to_df_err)?;
                validate_create_table_column_names(&metadata, &commit)?;
                let snapshots = backend.snapshots().await.map_err(to_df_err)?;
                let latest = latest_snapshot(&snapshots)?.clone();
                let schemas = backend
                    .schemas_at(latest.snapshot_id)
                    .await
                    .map_err(to_df_err)?;
                let schema = schema_at_snapshot(schemas, &commit.schema_name)?;
                let table_id = TableId(latest.next_catalog_id);
                let staged = stage_create_table_data(
                    &metadata,
                    schema,
                    &latest,
                    table_id,
                    &commit.table_name,
                    &commit.columns,
                    &input_schema,
                    &batches,
                    backend.supports_inlined_appends(),
                    backend.inlines_variant_natively(),
                    backend.inlined_nested_values_hold_nul(),
                    session_default_data_inlining_row_limit,
                )?;
                match staged {
                    StagedCreateTableData::Empty => {
                        let create = CreateTableCommit {
                            schema_name: commit.schema_name.clone(),
                            table_name: commit.table_name.clone(),
                            columns: commit.columns.clone(),
                            commit_message: commit.commit_message.clone(),
                        };
                        match backend.commit_create_table(create).await {
                            Ok(snapshot) => return Ok(snapshot),
                            Err(err) if err.is_conflict() && attempt < 63 => {}
                            Err(err) => return Err(to_df_err(err)),
                        }
                    }
                    StagedCreateTableData::Inlined {
                        batches,
                        column_stats,
                        rows_inserted,
                    } => {
                        let create = CreateTableWithInlinedDataCommit {
                            create: commit.clone(),
                            table_id,
                            expected_snapshot: latest.snapshot_id,
                            batches,
                            column_stats,
                            rows_inserted,
                        };
                        match backend.commit_create_table_with_inlined_data(create).await {
                            Ok(snapshot) => return Ok(snapshot),
                            Err(err) if err.is_conflict() && attempt < 63 => {}
                            Err(err) => return Err(to_df_err(err)),
                        }
                    }
                    StagedCreateTableData::Files(staged) => {
                        let written_paths =
                            write_staged_create_files(&staged, runtime_env.as_ref()).await?;
                        let files = staged.into_iter().map(|staged| staged.file).collect();
                        let create = CreateTableWithFilesCommit {
                            create: commit.clone(),
                            table_id,
                            expected_snapshot: latest.snapshot_id,
                            files,
                        };
                        match backend.commit_create_table_with_files(create).await {
                            Ok(snapshot) => return Ok(snapshot),
                            Err(err) if err.is_conflict() && attempt < 63 => {
                                cleanup_create_table_files(runtime_env.as_ref(), &written_paths)
                                    .await;
                            }
                            Err(err) => {
                                cleanup_create_table_files(runtime_env.as_ref(), &written_paths)
                                    .await;
                                return Err(to_df_err(err));
                            }
                        }
                    }
                }
            }
            Err(DataFusionError::Execution(
                "DuckLake CREATE TABLE AS retry loop ended unexpectedly".into(),
            ))
        })
    })
    .join()
    .map_err(|_| DataFusionError::Plan("DuckLake create-table-with-data commit panicked".into()))?
}

fn validate_create_table_column_names(
    metadata: &ducklake_catalog::CatalogMetadata,
    commit: &CreateTableCommit,
) -> Result<()> {
    ducklake_storage::validate_top_level_column_names(
        metadata,
        commit
            .columns
            .iter()
            .filter(|column| column.parent_column.is_none())
            .map(|column| column.column_name.as_str()),
    )
    .map_err(to_df_err)?;
    ducklake_storage::validate_column_types(
        metadata,
        commit
            .columns
            .iter()
            .map(|column| column.column_type.as_str()),
    )
    .map_err(to_df_err)
}

fn commit_create_table_blocking<B>(backend: Arc<B>, commit: CreateTableCommit) -> Result<SnapshotId>
where
    B: CatalogBackend + 'static,
{
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|err| DataFusionError::External(Box::new(err)))?;
        runtime.block_on(async move {
            let metadata = backend.metadata().await.map_err(to_df_err)?;
            validate_create_table_column_names(&metadata, &commit)?;
            backend.commit_create_table(commit).await.map_err(to_df_err)
        })
    })
    .join()
    .map_err(|_| DataFusionError::Plan("DuckLake create-table commit panicked".into()))?
}

fn commit_create_schema_blocking<B>(
    backend: Arc<B>,
    commit: CreateSchemaCommit,
) -> Result<SnapshotId>
where
    B: CatalogBackend + 'static,
{
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|err| DataFusionError::External(Box::new(err)))?;
        runtime
            .block_on(backend.commit_create_schema(commit))
            .map_err(to_df_err)
    })
    .join()
    .map_err(|_| DataFusionError::Plan("DuckLake create-schema commit panicked".into()))?
}

fn commit_create_view_blocking<B>(backend: Arc<B>, commit: CreateViewCommit) -> Result<SnapshotId>
where
    B: CatalogBackend + 'static,
{
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|err| DataFusionError::External(Box::new(err)))?;
        runtime
            .block_on(backend.commit_create_view(commit))
            .map_err(to_df_err)
    })
    .join()
    .map_err(|_| DataFusionError::Plan("DuckLake create-view commit panicked".into()))?
}

fn commit_drop_table_blocking<B>(backend: Arc<B>, commit: DropTableCommit) -> Result<SnapshotId>
where
    B: CatalogBackend + 'static,
{
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|err| DataFusionError::External(Box::new(err)))?;
        runtime
            .block_on(backend.commit_drop_table(commit))
            .map_err(to_df_err)
    })
    .join()
    .map_err(|_| DataFusionError::Plan("DuckLake drop-table commit panicked".into()))?
}

fn commit_drop_schema_blocking<B>(backend: Arc<B>, commit: DropSchemaCommit) -> Result<SnapshotId>
where
    B: CatalogBackend + 'static,
{
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|err| DataFusionError::External(Box::new(err)))?;
        runtime
            .block_on(backend.commit_drop_schema(commit))
            .map_err(to_df_err)
    })
    .join()
    .map_err(|_| DataFusionError::Plan("DuckLake drop-schema commit panicked".into()))?
}

pub async fn register_ducklake_catalog<B>(
    ctx: &SessionContext,
    name: impl Into<String>,
    backend: Arc<B>,
) -> Result<Option<Arc<dyn CatalogProvider>>>
where
    B: CatalogBackend + 'static,
{
    register_ducklake_catalog_with_options(ctx, name, backend, DuckLakeCatalogOptions::default())
        .await
}

pub(crate) async fn register_ducklake_catalog_with_options<B>(
    ctx: &SessionContext,
    name: impl Into<String>,
    backend: Arc<B>,
    options: DuckLakeCatalogOptions,
) -> Result<Option<Arc<dyn CatalogProvider>>>
where
    B: CatalogBackend + 'static,
{
    let name = name.into();
    let catalog = DuckLakeCatalog {
        backend,
        catalog_name: name.clone(),
        schemas: RwLock::new(HashMap::new()),
        include_virtual_columns: false,
        virtual_snapshot_null_after: None,
        snapshot: None,
        read_only: options.read_only,
        runtime_env: Some(ctx.state().runtime_env().clone()),
        session_default_data_inlining_row_limit: Arc::new(RwLock::new(
            ducklake_session_default_data_inlining_row_limit(ctx),
        )),
    };
    catalog.refresh().await?;
    Ok(ctx.register_catalog(name, Arc::new(catalog)))
}

pub async fn register_ducklake_catalog_at_snapshot<B>(
    ctx: &SessionContext,
    name: impl Into<String>,
    backend: Arc<B>,
    snapshot: SnapshotSelector,
) -> Result<Option<Arc<dyn CatalogProvider>>>
where
    B: CatalogBackend + 'static,
{
    register_ducklake_catalog_at_snapshot_with_options(
        ctx,
        name,
        backend,
        snapshot,
        DuckLakeCatalogOptions::default(),
    )
    .await
}

pub(crate) async fn register_ducklake_catalog_at_snapshot_with_options<B>(
    ctx: &SessionContext,
    name: impl Into<String>,
    backend: Arc<B>,
    snapshot: SnapshotSelector,
    options: DuckLakeCatalogOptions,
) -> Result<Option<Arc<dyn CatalogProvider>>>
where
    B: CatalogBackend + 'static,
{
    let name = name.into();
    let catalog = DuckLakeCatalog {
        backend,
        catalog_name: name.clone(),
        schemas: RwLock::new(HashMap::new()),
        include_virtual_columns: false,
        virtual_snapshot_null_after: None,
        snapshot: Some(snapshot),
        read_only: options.read_only,
        runtime_env: Some(ctx.state().runtime_env().clone()),
        session_default_data_inlining_row_limit: Arc::new(RwLock::new(
            ducklake_session_default_data_inlining_row_limit(ctx),
        )),
    };
    catalog.refresh().await?;
    Ok(ctx.register_catalog(name, Arc::new(catalog)))
}

pub async fn register_ducklake_catalog_with_virtual_columns<B>(
    ctx: &SessionContext,
    name: impl Into<String>,
    backend: Arc<B>,
) -> Result<Option<Arc<dyn CatalogProvider>>>
where
    B: CatalogBackend + 'static,
{
    let name = name.into();
    register_ducklake_virtual_column_analyzer(ctx);
    let catalog = DuckLakeCatalog {
        backend,
        catalog_name: name.clone(),
        schemas: RwLock::new(HashMap::new()),
        include_virtual_columns: true,
        virtual_snapshot_null_after: None,
        snapshot: None,
        read_only: false,
        runtime_env: Some(ctx.state().runtime_env().clone()),
        session_default_data_inlining_row_limit: Arc::new(RwLock::new(
            ducklake_session_default_data_inlining_row_limit(ctx),
        )),
    };
    catalog.refresh().await?;
    Ok(ctx.register_catalog(name, Arc::new(catalog)))
}

pub async fn register_ducklake_catalog_at_snapshot_with_virtual_columns<B>(
    ctx: &SessionContext,
    name: impl Into<String>,
    backend: Arc<B>,
    snapshot: SnapshotSelector,
) -> Result<Option<Arc<dyn CatalogProvider>>>
where
    B: CatalogBackend + 'static,
{
    let name = name.into();
    register_ducklake_virtual_column_analyzer(ctx);
    let catalog = DuckLakeCatalog {
        backend,
        catalog_name: name.clone(),
        schemas: RwLock::new(HashMap::new()),
        include_virtual_columns: true,
        virtual_snapshot_null_after: None,
        snapshot: Some(snapshot),
        read_only: false,
        runtime_env: Some(ctx.state().runtime_env().clone()),
        session_default_data_inlining_row_limit: Arc::new(RwLock::new(
            ducklake_session_default_data_inlining_row_limit(ctx),
        )),
    };
    catalog.refresh().await?;
    Ok(ctx.register_catalog(name, Arc::new(catalog)))
}

#[cfg(feature = "sqlite")]
pub(crate) async fn register_ducklake_catalog_with_transaction_virtual_columns<B>(
    ctx: &SessionContext,
    name: impl Into<String>,
    backend: Arc<B>,
    snapshot_null_after: SnapshotId,
) -> Result<Option<Arc<dyn CatalogProvider>>>
where
    B: CatalogBackend + 'static,
{
    let name = name.into();
    register_ducklake_virtual_column_analyzer(ctx);
    let catalog = DuckLakeCatalog {
        backend,
        catalog_name: name.clone(),
        schemas: RwLock::new(HashMap::new()),
        include_virtual_columns: true,
        virtual_snapshot_null_after: Some(snapshot_null_after),
        snapshot: None,
        read_only: false,
        runtime_env: Some(ctx.state().runtime_env().clone()),
        session_default_data_inlining_row_limit: Arc::new(RwLock::new(
            ducklake_session_default_data_inlining_row_limit(ctx),
        )),
    };
    catalog.refresh().await?;
    Ok(ctx.register_catalog(name, Arc::new(catalog)))
}

async fn create_table<B>(
    backend: &Arc<B>,
    schema_name: &str,
    table_name: &str,
    include_virtual_columns: bool,
    virtual_snapshot_null_after: Option<SnapshotId>,
    snapshot: Option<SnapshotSelector>,
    read_only: bool,
) -> Result<DuckLakeTable<B>>
where
    B: CatalogBackend + 'static,
{
    if let Some(snapshot_null_after) = virtual_snapshot_null_after {
        DuckLakeTable::try_new_with_virtual_columns_and_snapshot_null_after(
            Arc::clone(backend),
            schema_name.to_string(),
            table_name,
            snapshot,
            snapshot_null_after,
            read_only,
        )
        .await
    } else if include_virtual_columns {
        DuckLakeTable::try_new_with_virtual_columns_and_access(
            Arc::clone(backend),
            schema_name.to_string(),
            table_name,
            snapshot,
            read_only,
        )
        .await
    } else {
        DuckLakeTable::try_new_with_access(
            Arc::clone(backend),
            schema_name.to_string(),
            table_name,
            snapshot,
            read_only,
        )
        .await
    }
}

async fn create_view<B>(
    backend: &Arc<B>,
    schema_name: &str,
    view_name: &str,
    include_virtual_columns: bool,
    snapshot: Option<SnapshotSelector>,
) -> Result<ViewTable>
where
    B: CatalogBackend + 'static,
{
    let snapshot = resolve_catalog_snapshot(backend, snapshot).await?;
    create_view_at_snapshot(
        Arc::clone(backend),
        snapshot,
        schema_name.to_string(),
        view_name.to_string(),
        include_virtual_columns,
        Vec::new(),
    )
    .await
}

async fn create_dangling_view_handle<B>(
    backend: &Arc<B>,
    schema_name: &str,
    view_name: &str,
    snapshot: Option<SnapshotSelector>,
    planning_error: DataFusionError,
) -> Result<DanglingDuckLakeView>
where
    B: CatalogBackend + 'static,
{
    let snapshot = resolve_catalog_snapshot(backend, snapshot).await?;
    let schemas = backend.schemas_at(snapshot).await.map_err(to_df_err)?;
    let Some(schema) =
        resolve_catalog_entry(schemas, schema_name, "schema", |schema| &schema.schema_name)?
    else {
        return Err(to_df_err(
            CatalogError::NotFound(format!("schema {schema_name:?}")).into(),
        ));
    };
    let views = views_at_or_empty(backend.as_ref(), schema.schema_id, snapshot).await?;
    let Some(view) = resolve_catalog_entry(views, view_name, "view", |view| &view.view_name)?
    else {
        return Err(to_df_err(
            CatalogError::NotFound(format!("view {schema_name}.{view_name}")).into(),
        ));
    };

    Ok(DanglingDuckLakeView {
        schema: Arc::new(Schema::empty()),
        qualified_name: format!("{}.{}", schema.schema_name, view.view_name),
        sql: view.sql,
        planning_error: planning_error.to_string(),
    })
}

fn create_view_at_snapshot<B>(
    backend: Arc<B>,
    snapshot: SnapshotId,
    schema_name: String,
    view_name: String,
    include_virtual_columns: bool,
    view_stack: Vec<(String, String)>,
) -> BoxFuture<'static, Result<ViewTable>>
where
    B: CatalogBackend + 'static,
{
    Box::pin(async move {
        let schemas = backend.schemas_at(snapshot).await.map_err(to_df_err)?;
        let Some(schema) =
            resolve_catalog_entry(schemas.clone(), &schema_name, "schema", |schema| {
                &schema.schema_name
            })?
        else {
            return Err(to_df_err(
                CatalogError::NotFound(format!("schema {schema_name:?}")).into(),
            ));
        };
        let views = views_at_or_empty(backend.as_ref(), schema.schema_id, snapshot).await?;
        let Some(view) = resolve_catalog_entry(views, &view_name, "view", |view| &view.view_name)?
        else {
            return Err(to_df_err(
                CatalogError::NotFound(format!("view {schema_name}.{view_name}")).into(),
            ));
        };
        if view_stack_contains(&view_stack, &schema.schema_name, &view.view_name) {
            return Err(DataFusionError::Plan(format!(
                "cyclic DuckLake view reference involving {}.{}",
                schema.schema_name, view.view_name
            )));
        }
        validate_view_dialect(&view)?;
        let view_sql = normalize_duckdb_view_sql(&view.sql, &schema.schema_name)?;
        let mut next_view_stack = view_stack;
        next_view_stack.push((schema.schema_name.clone(), view.view_name.clone()));
        let ctx = view_planning_context(
            &backend,
            &schemas,
            snapshot,
            &schema,
            include_virtual_columns,
            &next_view_stack,
            &view_sql.time_travel_refs,
        )
        .await?;
        let plan = ctx.sql(&view_sql.sql).await?.into_optimized_plan()?;
        let plan = apply_view_column_aliases(plan, view.column_aliases.as_deref())?;
        Ok(ViewTable::new(plan, Some(view.sql)))
    })
}

async fn view_planning_context<B>(
    backend: &Arc<B>,
    schemas: &[SchemaEntry],
    snapshot: SnapshotId,
    current_schema: &SchemaEntry,
    include_virtual_columns: bool,
    view_stack: &[(String, String)],
    time_travel_refs: &[ViewTimeTravelRef],
) -> Result<SessionContext>
where
    B: CatalogBackend + 'static,
{
    let config = SessionConfig::new()
        .with_default_catalog_and_schema("datafusion", &current_schema.schema_name);
    let ctx = SessionContext::new_with_config(config);
    let catalog = Arc::new(MemoryCatalogProvider::new());
    let mut current_schema_provider = None;

    for schema in schemas {
        let schema_provider = Arc::new(MemorySchemaProvider::new());
        let tables = backend
            .tables_at(schema.schema_id, snapshot)
            .await
            .map_err(to_df_err)?;
        for table in tables {
            let provider = create_pinned_table_provider(
                backend,
                schema,
                table,
                snapshot,
                include_virtual_columns,
            )
            .await?;
            schema_provider.register_table(provider.0, provider.1)?;
        }
        let views = views_at_or_empty(backend.as_ref(), schema.schema_id, snapshot).await?;
        for view in views {
            if view_stack_contains(view_stack, &schema.schema_name, &view.view_name)
                || schema_provider.table_exist(&view.view_name)
            {
                continue;
            }
            let view_name = view.view_name;
            let provider = match create_view_at_snapshot(
                Arc::clone(backend),
                snapshot,
                schema.schema_name.clone(),
                view_name.clone(),
                include_virtual_columns,
                view_stack.to_vec(),
            )
            .await
            {
                Ok(provider) => provider,
                Err(_) => continue,
            };
            schema_provider.register_table(view_name, Arc::new(provider))?;
        }
        if schema.schema_id == current_schema.schema_id {
            for time_travel_ref in time_travel_refs {
                let provider = create_table_provider_for_selector(
                    backend,
                    &time_travel_ref.schema_name,
                    &time_travel_ref.table_name,
                    time_travel_ref.selector,
                    include_virtual_columns,
                )
                .await?;
                schema_provider.register_table(time_travel_ref.synthetic_name.clone(), provider)?;
            }
            current_schema_provider = Some(Arc::clone(&schema_provider) as Arc<dyn SchemaProvider>);
        }
        catalog.register_schema(
            &schema.schema_name,
            schema_provider as Arc<dyn SchemaProvider>,
        )?;
    }

    if catalog.schema("ducklake").is_none()
        && let Some(schema_provider) = current_schema_provider
    {
        catalog.register_schema("ducklake", schema_provider)?;
    }

    let catalog_provider = catalog as Arc<dyn CatalogProvider>;
    ctx.register_catalog("datafusion", Arc::clone(&catalog_provider));
    ctx.register_catalog("ducklake", catalog_provider);
    Ok(ctx)
}

async fn create_table_provider_for_selector<B>(
    backend: &Arc<B>,
    schema_name: &str,
    table_name: &str,
    selector: SnapshotSelector,
    include_virtual_columns: bool,
) -> Result<Arc<dyn TableProvider>>
where
    B: CatalogBackend + 'static,
{
    let provider: Arc<dyn TableProvider> = if include_virtual_columns {
        Arc::new(
            DuckLakeTable::try_new_with_virtual_columns(
                Arc::clone(backend),
                schema_name.to_string(),
                table_name.to_string(),
                Some(selector),
            )
            .await?,
        )
    } else {
        Arc::new(
            DuckLakeTable::try_new(
                Arc::clone(backend),
                schema_name.to_string(),
                table_name.to_string(),
                Some(selector),
            )
            .await?,
        )
    };
    Ok(provider)
}

async fn create_pinned_table_provider<B>(
    backend: &Arc<B>,
    schema: &SchemaEntry,
    table: TableEntry,
    snapshot: SnapshotId,
    include_virtual_columns: bool,
) -> Result<(String, Arc<dyn TableProvider>)>
where
    B: CatalogBackend + 'static,
{
    let provider = create_table_provider_for_selector(
        backend,
        &schema.schema_name,
        &table.table_name,
        SnapshotSelector::Version(snapshot),
        include_virtual_columns,
    )
    .await?;
    Ok((table.table_name, provider))
}

async fn views_at_or_empty<B>(
    backend: &B,
    schema_id: ducklake_catalog::SchemaId,
    snapshot: SnapshotId,
) -> Result<Vec<ViewEntry>>
where
    B: CatalogBackend + 'static,
{
    match backend.views_at(schema_id, snapshot).await {
        Ok(views) => Ok(views),
        Err(err) if is_missing_metadata_table(&err, "ducklake_view") => Ok(Vec::new()),
        Err(err) => Err(to_df_err(err)),
    }
}

fn validate_view_dialect(view: &ViewEntry) -> Result<()> {
    match view.dialect.as_deref() {
        None | Some("") => Ok(()),
        Some(dialect) if dialect.eq_ignore_ascii_case("duckdb") => Ok(()),
        Some(dialect) => Err(DataFusionError::NotImplemented(format!(
            "DuckLake view dialect {dialect:?} is not supported"
        ))),
    }
}

fn apply_view_column_aliases(
    plan: LogicalPlan,
    column_aliases: Option<&str>,
) -> Result<LogicalPlan> {
    let Some(raw_aliases) = column_aliases else {
        return Ok(plan);
    };
    let aliases = parse_view_column_aliases(raw_aliases)?;
    if aliases.is_empty() {
        return Ok(plan);
    }

    let field_count = plan.schema().fields().len();
    if aliases.len() > field_count {
        return Err(DataFusionError::Plan(format!(
            "DuckLake view has {} column aliases but planned SQL produced {field_count} columns",
            aliases.len()
        )));
    }

    let exprs = (0..field_count)
        .map(|index| {
            let expr = Expr::Column(Column::from(plan.schema().qualified_field(index)));
            aliases
                .get(index)
                .map(|alias| expr.clone().alias(alias.clone()))
                .unwrap_or(expr)
        })
        .collect::<Vec<_>>();
    LogicalPlanBuilder::from(plan).project(exprs)?.build()
}

fn parse_view_column_aliases(raw: &str) -> Result<Vec<String>> {
    let mut aliases = Vec::new();
    let mut cursor = skip_ascii_whitespace(raw, 0);
    while cursor < raw.len() {
        let Some(alias) = read_sql_identifier(raw, cursor) else {
            return Err(DataFusionError::Plan(format!(
                "invalid DuckLake view column_aliases value {raw:?}"
            )));
        };
        aliases.push(alias.value);
        cursor = skip_ascii_whitespace(raw, alias.end);
        if cursor >= raw.len() {
            break;
        }
        if raw.as_bytes().get(cursor) != Some(&b',') {
            return Err(DataFusionError::Plan(format!(
                "invalid DuckLake view column_aliases value {raw:?}: expected comma"
            )));
        }
        cursor = skip_ascii_whitespace(raw, cursor + 1);
    }
    Ok(aliases)
}

#[derive(Debug, Clone)]
struct NormalizedViewSql {
    sql: String,
    time_travel_refs: Vec<ViewTimeTravelRef>,
}

#[derive(Debug, Clone)]
struct ViewTimeTravelRef {
    synthetic_name: String,
    schema_name: String,
    table_name: String,
    selector: SnapshotSelector,
}

fn normalize_duckdb_view_sql(sql: &str, current_schema_name: &str) -> Result<NormalizedViewSql> {
    let sql = sql.trim().trim_end_matches(';').trim();

    let sql = replace_catalog_placeholder_outside_literals(sql);
    let lower = sql.to_ascii_lowercase();
    let mut sql = sql.as_str();
    for suffix in [" order by all", " order by columns(*)"] {
        if lower.ends_with(suffix) {
            let end = sql.len() - suffix.len();
            sql = sql[..end].trim_end();
            break;
        }
    }

    rewrite_view_time_travel_refs(sql, current_schema_name)
}

fn rewrite_view_time_travel_refs(
    sql: &str,
    current_schema_name: &str,
) -> Result<NormalizedViewSql> {
    let mut rewritten = String::with_capacity(sql.len());
    let mut last = 0;
    let mut cursor = 0;
    let mut refs = Vec::new();

    while cursor < sql.len() {
        if let Some(next) = skip_sql_literal(sql, cursor) {
            cursor = next;
            continue;
        }
        let Some(path) = read_sql_table_path(sql, cursor) else {
            cursor += next_char_len(sql, cursor);
            continue;
        };
        let after_path = skip_ascii_whitespace(sql, path.end);
        let Some(at_clause) = read_duckdb_at_clause(sql, after_path)? else {
            cursor = path.end;
            continue;
        };

        let (schema_name, table_name) =
            resolve_view_time_travel_table_path(&path.parts, current_schema_name)?;
        let synthetic_name = format!("__datafusion_ducklake_view_time_travel_{}", refs.len());
        rewritten.push_str(&sql[last..path.start]);
        rewritten.push_str(&synthetic_name);
        refs.push(ViewTimeTravelRef {
            synthetic_name,
            schema_name,
            table_name,
            selector: at_clause.selector,
        });
        cursor = at_clause.end;
        last = at_clause.end;
    }

    rewritten.push_str(&sql[last..]);
    if contains_at_clause_outside_literals(&rewritten) {
        return Err(DataFusionError::NotImplemented(
            "unsupported DuckDB AT (...) clause in DuckLake view SQL".into(),
        ));
    }
    Ok(NormalizedViewSql {
        sql: rewritten,
        time_travel_refs: refs,
    })
}

fn contains_at_clause_outside_literals(sql: &str) -> bool {
    let mut cursor = 0;
    while cursor < sql.len() {
        if let Some(next) = skip_sql_literal(sql, cursor) {
            cursor = next;
            continue;
        }
        if sql
            .get(cursor..cursor + " at (".len())
            .is_some_and(|chunk| chunk.eq_ignore_ascii_case(" at ("))
        {
            return true;
        }
        cursor += next_char_len(sql, cursor);
    }
    false
}

fn replace_catalog_placeholder_outside_literals(sql: &str) -> String {
    const PLACEHOLDER: &str = "{DUCKLAKE_CATALOG}";
    let mut rewritten = String::with_capacity(sql.len());
    let mut cursor = 0;
    while cursor < sql.len() {
        if let Some(next) = skip_sql_literal(sql, cursor) {
            rewritten.push_str(&sql[cursor..next]);
            cursor = next;
            continue;
        }
        if sql[cursor..].starts_with(PLACEHOLDER) {
            rewritten.push_str("ducklake");
            cursor += PLACEHOLDER.len();
        } else {
            let len = next_char_len(sql, cursor);
            rewritten.push_str(&sql[cursor..cursor + len]);
            cursor += len;
        }
    }
    rewritten
}

#[derive(Debug, Clone)]
struct SqlTablePath {
    start: usize,
    end: usize,
    parts: Vec<String>,
}

#[derive(Debug, Clone)]
struct DuckDbAtClause {
    end: usize,
    selector: SnapshotSelector,
}

fn read_sql_table_path(sql: &str, start: usize) -> Option<SqlTablePath> {
    let first = read_sql_identifier(sql, start)?;
    let mut parts = vec![first.value];
    let mut cursor = first.end;
    while parts.len() < 3 {
        let dot = skip_ascii_whitespace(sql, cursor);
        if sql.as_bytes().get(dot) != Some(&b'.') {
            break;
        }
        let next_start = skip_ascii_whitespace(sql, dot + 1);
        let next = read_sql_identifier(sql, next_start)?;
        parts.push(next.value);
        cursor = next.end;
    }
    Some(SqlTablePath {
        start,
        end: cursor,
        parts,
    })
}

fn read_duckdb_at_clause(sql: &str, start: usize) -> Result<Option<DuckDbAtClause>> {
    if !sql[start..].to_ascii_lowercase().starts_with("at") {
        return Ok(None);
    }
    let after_at = start + 2;
    if is_sql_identifier_char(sql.as_bytes().get(after_at).copied()) {
        return Ok(None);
    }
    let open = skip_ascii_whitespace(sql, after_at);
    if sql.as_bytes().get(open) != Some(&b'(') {
        return Ok(None);
    }
    let selector_start = skip_ascii_whitespace(sql, open + 1);
    let Some(selector) = read_sql_identifier(sql, selector_start) else {
        return Ok(None);
    };
    let arrow = skip_ascii_whitespace(sql, selector.end);
    if !sql[arrow..].starts_with("=>") {
        return Ok(None);
    }
    let value_start = skip_ascii_whitespace(sql, arrow + 2);
    let value_end = find_at_clause_value_end(sql, value_start)?;
    let close = value_end + 1;
    let selector = match selector.value.to_ascii_lowercase().as_str() {
        "version" | "snapshot_version" => {
            let value = sql[value_start..value_end]
                .trim()
                .parse::<i64>()
                .map_err(|err| {
                    DataFusionError::Plan(format!(
                        "invalid DuckLake view snapshot version in AT clause: {err}"
                    ))
                })?;
            SnapshotSelector::Version(SnapshotId(value))
        }
        "timestamp" | "snapshot_timestamp" | "as_of" => {
            SnapshotSelector::AsOf(parse_view_at_timestamp_value(&sql[value_start..value_end])?)
        }
        other => {
            return Err(DataFusionError::Plan(format!(
                "unsupported DuckLake view AT selector {other:?}"
            )));
        }
    };
    Ok(Some(DuckDbAtClause {
        end: close,
        selector,
    }))
}

fn find_at_clause_value_end(sql: &str, start: usize) -> Result<usize> {
    let mut cursor = start;
    let mut nested_parens = 0usize;
    while cursor < sql.len() {
        if let Some(next) = skip_sql_literal(sql, cursor) {
            cursor = next;
            continue;
        }
        match sql.as_bytes()[cursor] {
            b'(' => {
                nested_parens += 1;
                cursor += 1;
            }
            b')' if nested_parens == 0 => return Ok(cursor),
            b')' => {
                nested_parens -= 1;
                cursor += 1;
            }
            _ => cursor += next_char_len(sql, cursor),
        }
    }
    Err(DataFusionError::Plan(
        "unterminated DuckDB AT (...) clause".into(),
    ))
}

fn parse_view_at_timestamp_value(raw: &str) -> Result<i64> {
    let mut value = raw.trim();
    if let Ok(micros) = value.parse::<i64>() {
        return Ok(micros);
    }

    let lower = value.to_ascii_lowercase();
    for keyword in ["timestamptz", "timestamp"] {
        if lower.starts_with(keyword) {
            value = value[keyword.len()..].trim_start();
            break;
        }
    }
    if lower.starts_with("cast(") {
        let inner = value["cast(".len()..].trim_start();
        let (timestamp, _) = parse_sql_string_literal_prefix(inner).ok_or_else(|| {
            DataFusionError::Plan("invalid DuckLake view timestamp CAST expression".into())
        })?;
        return parse_timestamp_micros(&timestamp).ok_or_else(|| {
            DataFusionError::Plan(format!(
                "invalid DuckLake view snapshot timestamp {raw:?}; expected integer microseconds or timestamp literal"
            ))
        });
    }

    let timestamp = if value.starts_with('\'') {
        parse_sql_string_literal(value).ok_or_else(|| {
            DataFusionError::Plan("invalid DuckLake view timestamp string literal".into())
        })?
    } else {
        value.to_string()
    };
    parse_timestamp_micros(&timestamp).ok_or_else(|| {
        DataFusionError::Plan(format!(
            "invalid DuckLake view snapshot timestamp {raw:?}; expected integer microseconds or timestamp literal"
        ))
    })
}

fn parse_sql_string_literal(value: &str) -> Option<String> {
    let (parsed, end) = parse_sql_string_literal_prefix(value)?;
    value[end..].trim().is_empty().then_some(parsed)
}

fn parse_sql_string_literal_prefix(value: &str) -> Option<(String, usize)> {
    let bytes = value.as_bytes();
    if bytes.first() != Some(&b'\'') {
        return None;
    }
    let mut parsed = String::new();
    let mut cursor = 1;
    while cursor < value.len() {
        match bytes[cursor] {
            b'\'' if bytes.get(cursor + 1) == Some(&b'\'') => {
                parsed.push('\'');
                cursor += 2;
            }
            b'\'' => return Some((parsed, cursor + 1)),
            _ => {
                let len = next_char_len(value, cursor);
                parsed.push_str(&value[cursor..cursor + len]);
                cursor += len;
            }
        }
    }
    None
}

fn parse_timestamp_micros(raw: &str) -> Option<i64> {
    let value = raw.trim().replace('T', " ");
    if value.len() < 19 {
        return None;
    }

    let year = value.get(0..4)?.parse::<i64>().ok()?;
    let month = value.get(5..7)?.parse::<i64>().ok()?;
    let day = value.get(8..10)?.parse::<i64>().ok()?;
    let hour = value.get(11..13)?.parse::<i64>().ok()?;
    let minute = value.get(14..16)?.parse::<i64>().ok()?;
    let second = value.get(17..19)?.parse::<i64>().ok()?;

    let mut rest = value.get(19..).unwrap_or("").trim();
    let mut micros = 0;
    if let Some(fraction) = rest.strip_prefix('.') {
        let end = fraction
            .find(|ch: char| !ch.is_ascii_digit())
            .unwrap_or(fraction.len());
        let digits = &fraction[..end];
        let padded = format!("{digits:0<6}");
        micros = padded.get(..6)?.parse::<i64>().ok()?;
        rest = fraction[end..].trim();
    }

    let offset_seconds = parse_timezone_offset_seconds(rest).unwrap_or(0);
    let days = days_from_civil(year, month, day);
    let local_seconds = days
        .checked_mul(86_400)?
        .checked_add(hour.checked_mul(3_600)?)?
        .checked_add(minute.checked_mul(60)?)?
        .checked_add(second)?;
    local_seconds
        .checked_sub(offset_seconds)?
        .checked_mul(1_000_000)?
        .checked_add(micros)
}

fn parse_timezone_offset_seconds(raw: &str) -> Option<i64> {
    let value = raw.trim();
    if value.is_empty() || value.eq_ignore_ascii_case("z") {
        return Some(0);
    }

    let sign = match value.as_bytes().first()? {
        b'+' => 1,
        b'-' => -1,
        _ => return None,
    };
    let body = &value[1..];
    let hour = body.get(0..2)?.parse::<i64>().ok()?;
    let minute = if body.len() >= 5 && body.as_bytes().get(2) == Some(&b':') {
        body.get(3..5)?.parse::<i64>().ok()?
    } else if body.len() >= 4 {
        body.get(2..4)?.parse::<i64>().ok()?
    } else {
        0
    };
    Some(sign * (hour * 3_600 + minute * 60))
}

fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = year - i64::from(month <= 2);
    let era = if year >= 0 { year } else { year - 399 } / 400;
    let year_of_era = year - era * 400;
    let month_prime = month + if month > 2 { -3 } else { 9 };
    let day_of_year = (153 * month_prime + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

fn resolve_view_time_travel_table_path(
    parts: &[String],
    current_schema_name: &str,
) -> Result<(String, String)> {
    match parts {
        [table] => Ok((current_schema_name.to_string(), table.clone())),
        [schema_or_catalog, table]
            if schema_or_catalog.eq_ignore_ascii_case("ducklake")
                || schema_or_catalog.eq_ignore_ascii_case("datafusion") =>
        {
            Ok((current_schema_name.to_string(), table.clone()))
        }
        [schema, table] => Ok((schema.clone(), table.clone())),
        [catalog, schema, table]
            if catalog.eq_ignore_ascii_case("ducklake")
                || catalog.eq_ignore_ascii_case("datafusion") =>
        {
            Ok((schema.clone(), table.clone()))
        }
        [catalog, _, _] => Err(DataFusionError::Plan(format!(
            "unsupported DuckLake view catalog reference {catalog:?}"
        ))),
        _ => Err(DataFusionError::Plan(
            "invalid DuckLake view table reference before AT clause".into(),
        )),
    }
}

#[derive(Debug, Clone)]
struct SqlIdentifier {
    value: String,
    end: usize,
}

fn read_sql_identifier(sql: &str, start: usize) -> Option<SqlIdentifier> {
    let bytes = sql.as_bytes();
    match bytes.get(start).copied()? {
        b'"' => {
            let mut value = String::new();
            let mut cursor = start + 1;
            while cursor < sql.len() {
                match bytes[cursor] {
                    b'"' if bytes.get(cursor + 1) == Some(&b'"') => {
                        value.push('"');
                        cursor += 2;
                    }
                    b'"' => {
                        return Some(SqlIdentifier {
                            value,
                            end: cursor + 1,
                        });
                    }
                    _ => {
                        let len = next_char_len(sql, cursor);
                        value.push_str(&sql[cursor..cursor + len]);
                        cursor += len;
                    }
                }
            }
            None
        }
        byte if is_sql_identifier_start(Some(byte)) => {
            let mut cursor = start + 1;
            while cursor < sql.len() && is_sql_identifier_char(bytes.get(cursor).copied()) {
                cursor += 1;
            }
            Some(SqlIdentifier {
                value: sql[start..cursor].to_string(),
                end: cursor,
            })
        }
        _ => None,
    }
}

fn skip_sql_literal(sql: &str, start: usize) -> Option<usize> {
    match sql.as_bytes().get(start).copied()? {
        b'\'' => {
            let mut cursor = start + 1;
            while cursor < sql.len() {
                match sql.as_bytes()[cursor] {
                    b'\'' if sql.as_bytes().get(cursor + 1) == Some(&b'\'') => cursor += 2,
                    b'\'' => return Some(cursor + 1),
                    _ => cursor += next_char_len(sql, cursor),
                }
            }
            Some(sql.len())
        }
        _ => None,
    }
}

fn skip_ascii_whitespace(sql: &str, mut cursor: usize) -> usize {
    while cursor < sql.len()
        && sql
            .as_bytes()
            .get(cursor)
            .is_some_and(u8::is_ascii_whitespace)
    {
        cursor += 1;
    }
    cursor
}

fn next_char_len(sql: &str, cursor: usize) -> usize {
    sql[cursor..]
        .chars()
        .next()
        .map(char::len_utf8)
        .unwrap_or(1)
}

fn is_sql_identifier_start(byte: Option<u8>) -> bool {
    byte.is_some_and(|byte| byte.is_ascii_alphabetic() || byte == b'_')
}

fn is_sql_identifier_char(byte: Option<u8>) -> bool {
    byte.is_some_and(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

fn view_stack_contains(
    view_stack: &[(String, String)],
    schema_name: &str,
    view_name: &str,
) -> bool {
    view_stack.iter().any(|(schema, view)| {
        schema.eq_ignore_ascii_case(schema_name) && view.eq_ignore_ascii_case(view_name)
    })
}

async fn validate_metadata<B>(backend: &Arc<B>) -> Result<()>
where
    B: CatalogBackend + 'static,
{
    let metadata = backend.metadata().await.map_err(to_df_err)?;
    metadata
        .format_version()
        .map_err(|err| to_df_err(err.into()))?;
    Ok(())
}

async fn resolve_catalog_snapshot<B>(
    backend: &Arc<B>,
    selector: Option<SnapshotSelector>,
) -> Result<SnapshotId>
where
    B: CatalogBackend + 'static,
{
    let snapshots = backend.snapshots().await.map_err(to_df_err)?;
    resolve_snapshot(&snapshots, selector.unwrap_or(SnapshotSelector::Latest))
        .map_err(|err| to_df_err(err.into()))
}

fn to_df_err(err: StorageError) -> DataFusionError {
    DataFusionError::External(Box::new(err))
}

fn is_missing_metadata_table(err: &StorageError, table_name: &str) -> bool {
    let message = err.to_string().to_ascii_lowercase();
    message.contains(&table_name.to_ascii_lowercase())
        && (message.contains("no such table")
            || message.contains("does not exist")
            || message.contains("not found"))
}

fn read_lock<T>(lock: &RwLock<T>) -> RwLockReadGuard<'_, T> {
    lock.read().unwrap_or_else(|err| err.into_inner())
}

fn write_lock<T>(lock: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    lock.write().unwrap_or_else(|err| err.into_inner())
}

fn unique_case_insensitive_map_value<'a, T>(
    entries: &'a HashMap<String, T>,
    requested: &str,
) -> Option<&'a T> {
    let mut matches = entries
        .iter()
        .filter(|(name, _)| name.eq_ignore_ascii_case(requested))
        .map(|(_, value)| value);
    let first = matches.next()?;
    matches.next().is_none().then_some(first)
}

fn unique_case_insensitive_name<'a>(
    names: impl IntoIterator<Item = &'a str>,
    requested: &str,
) -> Option<&'a str> {
    let mut matches = names
        .into_iter()
        .filter(|name| name.eq_ignore_ascii_case(requested));
    let first = matches.next()?;
    matches.next().is_none().then_some(first)
}

fn resolve_catalog_entry<T>(
    mut entries: Vec<T>,
    requested: &str,
    kind: &str,
    identifier: impl Fn(&T) -> &str,
) -> Result<Option<T>> {
    if let Some(index) = entries
        .iter()
        .position(|entry| identifier(entry) == requested)
    {
        return Ok(Some(entries.swap_remove(index)));
    }

    let matches = entries
        .iter()
        .enumerate()
        .filter_map(|(index, entry)| {
            identifier(entry)
                .eq_ignore_ascii_case(requested)
                .then_some(index)
        })
        .collect::<Vec<_>>();
    match matches.as_slice() {
        [index] => Ok(Some(entries.swap_remove(*index))),
        [] => Ok(None),
        _ => Err(to_df_err(
            CatalogError::InvalidCatalog(format!(
                "ambiguous {kind} identifier {requested:?}: multiple entries differ only by ASCII case"
            ))
            .into(),
        )),
    }
}

pub(crate) fn is_catalog_not_found(err: &DataFusionError) -> bool {
    match err {
        DataFusionError::External(err) => matches!(
            err.downcast_ref::<StorageError>(),
            Some(StorageError::Catalog(CatalogError::NotFound(_)))
        ),
        DataFusionError::Context(_, err) | DataFusionError::Diagnostic(_, err) => {
            is_catalog_not_found(err)
        }
        DataFusionError::Shared(err) => is_catalog_not_found(err),
        _ => false,
    }
}

fn is_view_table_dependency_not_found(err: &DataFusionError) -> bool {
    if is_catalog_not_found(err) {
        return true;
    }
    match err {
        DataFusionError::Plan(message) | DataFusionError::Execution(message) => {
            message.contains("table '") && message.contains("not found")
        }
        DataFusionError::Context(_, err) | DataFusionError::Diagnostic(_, err) => {
            is_view_table_dependency_not_found(err)
        }
        DataFusionError::Shared(err) => is_view_table_dependency_not_found(err),
        _ => false,
    }
}
