#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
async fn ducklake_metadata_option_scope(
    backend: &dyn CatalogBackend,
    schema_name: Option<&str>,
    table_name: Option<&str>,
) -> Result<MetadataOptionScope> {
    let snapshot = current_snapshot_id(backend)
        .await
        .map_err(ducklake_storage_to_df_err)?;
    if let Some(table_name) = table_name {
        let schema_name = schema_name.unwrap_or("main");
        let schema = backend
            .schemas_at(snapshot)
            .await
            .map_err(ducklake_storage_to_df_err)?
            .into_iter()
            .find(|schema| schema.schema_name.eq_ignore_ascii_case(schema_name))
            .ok_or_else(|| {
                DataFusionError::Plan(format!("DuckLake schema {schema_name:?} not found"))
            })?;
        let table = backend
            .tables_at(schema.schema_id, snapshot)
            .await
            .map_err(ducklake_storage_to_df_err)?
            .into_iter()
            .find(|table| table.table_name.eq_ignore_ascii_case(table_name))
            .ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "DuckLake table {schema_name}.{table_name} not found"
                ))
            })?;
        return Ok(MetadataOptionScope::table(table.table_id));
    }
    if let Some(schema_name) = schema_name {
        let schema = backend
            .schemas_at(snapshot)
            .await
            .map_err(ducklake_storage_to_df_err)?
            .into_iter()
            .find(|schema| schema.schema_name.eq_ignore_ascii_case(schema_name))
            .ok_or_else(|| {
                DataFusionError::Plan(format!("DuckLake schema {schema_name:?} not found"))
            })?;
        return Ok(MetadataOptionScope::schema(schema.schema_id));
    }
    Ok(MetadataOptionScope::global())
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn set_ducklake_pending_commit_info(
    ctx: &SessionContext,
    info: DuckLakePendingCommitInfo,
) -> Result<()> {
    ensure_ducklake_config_options(ctx);
    let state_ref = ctx.state_ref();
    let state = state_ref.read();
    let Some(config) = state.config().options().extensions.get::<DuckLakeConfig>() else {
        return Err(DataFusionError::Configuration(
            "DuckLake config options are not registered".into(),
        ));
    };
    config.set_pending_commit_info(info)
}

#[cfg(feature = "sqlite")]
async fn refresh_ducklake_sqlite_transaction_catalog(
    ctx: &SessionContext,
    transaction: &DuckLakeSqliteTransaction,
) -> Result<()> {
    if let Some(catalog) = ctx.catalog(&transaction.catalog_name)
        && let Some(ducklake) = catalog.downcast_ref::<DuckLakeCatalog<SqliteCatalog>>()
    {
        ducklake.refresh_sqlite().await?;
    }
    Ok(())
}

#[cfg(feature = "sqlite")]
async fn refresh_ducklake_sqlite_transaction_contexts(
    transaction: &DuckLakeSqliteTransaction,
) -> Result<()> {
    refresh_sqlite_ducklake_catalogs(&transaction.ctx).await?;
    refresh_sqlite_ducklake_catalogs(&transaction.virtual_ctx).await
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
struct RegisteredDuckLakeCatalog {
    backend: Arc<dyn CatalogBackend>,
    snapshot: Option<SnapshotSelector>,
    read_only: bool,
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
impl RegisteredDuckLakeCatalog {
    fn ensure_mutable(&self, function_name: &str) -> Result<()> {
        if self.snapshot.is_some() {
            return Err(DataFusionError::Plan(format!(
                "cannot call DuckLake {function_name} through a snapshot-pinned catalog"
            )));
        }
        if self.read_only {
            return Err(DataFusionError::Plan(format!(
                "cannot call DuckLake {function_name} through a read-only catalog"
            )));
        }
        Ok(())
    }
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn registered_ducklake_catalog_by_name(
    ctx: &SessionContext,
    requested_catalog_name: &str,
) -> Result<RegisteredDuckLakeCatalog> {
    for catalog_name in ctx.catalog_names() {
        if !catalog_name.eq_ignore_ascii_case(requested_catalog_name) {
            continue;
        }
        let Some(catalog) = ctx.catalog(&catalog_name) else {
            continue;
        };

        #[cfg(feature = "sqlite")]
        if let Some(ducklake) = catalog.downcast_ref::<DuckLakeCatalog<SqliteCatalog>>() {
            return Ok(RegisteredDuckLakeCatalog {
                backend: ducklake.backend_dyn(),
                snapshot: ducklake.snapshot_selector(),
                read_only: ducklake.read_only(),
            });
        }

        #[cfg(feature = "duckdb")]
        if let Some(ducklake) =
            catalog.downcast_ref::<DuckLakeCatalog<ducklake_storage::duckdb_file::DuckDbCatalog>>()
        {
            return Ok(RegisteredDuckLakeCatalog {
                backend: ducklake.backend_dyn(),
                snapshot: ducklake.snapshot_selector(),
                read_only: ducklake.read_only(),
            });
        }

        #[cfg(feature = "postgres")]
        if let Some(ducklake) =
            catalog.downcast_ref::<DuckLakeCatalog<ducklake_storage::postgres::PostgresCatalog>>()
        {
            return Ok(RegisteredDuckLakeCatalog {
                backend: ducklake.backend_dyn(),
                snapshot: ducklake.snapshot_selector(),
                read_only: ducklake.read_only(),
            });
        }

        #[cfg(feature = "quack")]
        if let Some(ducklake) =
            catalog.downcast_ref::<DuckLakeCatalog<ducklake_storage::quack::QuackCatalog>>()
        {
            return Ok(RegisteredDuckLakeCatalog {
                backend: ducklake.backend_dyn(),
                snapshot: ducklake.snapshot_selector(),
                read_only: ducklake.read_only(),
            });
        }

        return Err(DataFusionError::Plan(format!(
            "DuckLake catalog {requested_catalog_name} is not a registered DuckLake catalog"
        )));
    }
    Err(DataFusionError::Plan(format!(
        "DuckLake catalog {requested_catalog_name} not found"
    )))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
async fn refresh_registered_ducklake_catalogs(ctx: &SessionContext) -> Result<()> {
    for catalog_name in ctx.catalog_names() {
        let Some(catalog) = ctx.catalog(&catalog_name) else {
            continue;
        };

        #[cfg(feature = "sqlite")]
        if let Some(ducklake) = catalog.downcast_ref::<DuckLakeCatalog<SqliteCatalog>>() {
            ducklake.refresh_sqlite().await?;
            continue;
        }

        #[cfg(feature = "duckdb")]
        if let Some(ducklake) =
            catalog.downcast_ref::<DuckLakeCatalog<ducklake_storage::duckdb_file::DuckDbCatalog>>()
        {
            ducklake.refresh().await?;
            continue;
        }

        #[cfg(feature = "postgres")]
        if let Some(ducklake) =
            catalog.downcast_ref::<DuckLakeCatalog<ducklake_storage::postgres::PostgresCatalog>>()
        {
            ducklake.refresh().await?;
            continue;
        }

        #[cfg(feature = "quack")]
        if let Some(ducklake) =
            catalog.downcast_ref::<DuckLakeCatalog<ducklake_storage::quack::QuackCatalog>>()
        {
            ducklake.refresh().await?;
        }
    }
    Ok(())
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn refresh_registered_ducklake_catalog_session_defaults(ctx: &SessionContext) {
    ensure_ducklake_config_options(ctx);
    let limit = ctx
        .state()
        .config_options()
        .extensions
        .get::<DuckLakeConfig>()
        .map(DuckLakeConfig::default_data_inlining_row_limit)
        .unwrap_or(crate::config::DUCKLAKE_DEFAULT_DATA_INLINING_ROW_LIMIT);
    for catalog_name in ctx.catalog_names() {
        let Some(catalog) = ctx.catalog(&catalog_name) else {
            continue;
        };

        #[cfg(feature = "sqlite")]
        if let Some(ducklake) = catalog.downcast_ref::<DuckLakeCatalog<SqliteCatalog>>() {
            ducklake.set_session_default_data_inlining_row_limit(limit);
            continue;
        }

        #[cfg(feature = "duckdb")]
        if let Some(ducklake) =
            catalog.downcast_ref::<DuckLakeCatalog<ducklake_storage::duckdb_file::DuckDbCatalog>>()
        {
            ducklake.set_session_default_data_inlining_row_limit(limit);
            continue;
        }

        #[cfg(feature = "postgres")]
        if let Some(ducklake) =
            catalog.downcast_ref::<DuckLakeCatalog<ducklake_storage::postgres::PostgresCatalog>>()
        {
            ducklake.set_session_default_data_inlining_row_limit(limit);
            continue;
        }

        #[cfg(feature = "quack")]
        if let Some(ducklake) =
            catalog.downcast_ref::<DuckLakeCatalog<ducklake_storage::quack::QuackCatalog>>()
        {
            ducklake.set_session_default_data_inlining_row_limit(limit);
        }
    }
}

#[cfg(not(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
)))]
async fn refresh_registered_ducklake_catalogs(_ctx: &SessionContext) -> Result<()> {
    Ok(())
}

#[cfg(feature = "sqlite")]
async fn refresh_sqlite_ducklake_catalogs(ctx: &SessionContext) -> Result<()> {
    for catalog_name in ctx.catalog_names() {
        let Some(catalog) = ctx.catalog(&catalog_name) else {
            continue;
        };
        if let Some(ducklake) = catalog.downcast_ref::<DuckLakeCatalog<SqliteCatalog>>() {
            ducklake.refresh_sqlite().await?;
        }
    }
    Ok(())
}

#[cfg(feature = "sqlite")]
async fn cleanup_ducklake_sqlite_transaction_staged_files(
    transaction: &DuckLakeSqliteTransaction,
) -> Result<()> {
    let cleanup_files = SqliteCatalog::new(&transaction.shadow_catalog_path)
        .transaction_staged_cleanup_files(transaction.initial_snapshot)
        .await
        .map_err(ducklake_storage_to_df_err)?;
    cleanup_transaction_catalog_files(&transaction.data_root, &cleanup_files)
}

#[cfg(feature = "sqlite")]
async fn cleanup_ducklake_sqlite_transaction_created_files(
    transaction: &DuckLakeSqliteTransaction,
) -> Result<()> {
    if !transaction.shadow_catalog_path.exists() {
        return Ok(());
    }
    let cleanup_files = SqliteCatalog::new(&transaction.shadow_catalog_path)
        .transaction_created_cleanup_files(transaction.initial_snapshot)
        .await
        .map_err(ducklake_storage_to_df_err)?;
    cleanup_transaction_catalog_files(&transaction.data_root, &cleanup_files)
}

#[cfg(feature = "sqlite")]
fn rollback_ducklake_sqlite_transaction(ctx: &SessionContext) -> Result<()> {
    let transaction = take_ducklake_sqlite_transaction(ctx)?;
    release_ducklake_sqlite_transaction_flush_claims(&transaction)?;
    cleanup_transaction_created_files(&transaction.data_root, &transaction.initial_files)?;
    remove_dir_if_exists(&transaction.scratch_dir)?;
    Ok(())
}

#[cfg(feature = "sqlite")]
fn active_ducklake_sqlite_transaction(
    ctx: &SessionContext,
) -> Result<Option<DuckLakeSqliteTransaction>> {
    let state_ref = ctx.state_ref();
    let state = state_ref.read();
    let Some(config) = state.config().options().extensions.get::<DuckLakeConfig>() else {
        return Ok(None);
    };
    let guard = config.sqlite_transaction.lock().map_err(|_| {
        DataFusionError::Execution("DuckLake transaction state lock is poisoned".into())
    })?;
    Ok(guard.clone())
}

#[cfg(feature = "sqlite")]
fn set_ducklake_sqlite_transaction(
    ctx: &SessionContext,
    transaction: Option<DuckLakeSqliteTransaction>,
) -> Result<()> {
    let state_ref = ctx.state_ref();
    let mut state = state_ref.write();
    let Some(config) = state
        .config_mut()
        .options_mut()
        .extensions
        .get_mut::<DuckLakeConfig>()
    else {
        return Err(DataFusionError::Configuration(
            "DuckLake config options are not registered".into(),
        ));
    };
    let mut guard = config.sqlite_transaction.lock().map_err(|_| {
        DataFusionError::Execution("DuckLake transaction state lock is poisoned".into())
    })?;
    *guard = transaction;
    Ok(())
}

#[cfg(feature = "sqlite")]
fn mark_ducklake_sqlite_transaction_aborted(ctx: &SessionContext) -> Result<()> {
    let state_ref = ctx.state_ref();
    let mut state = state_ref.write();
    let Some(config) = state
        .config_mut()
        .options_mut()
        .extensions
        .get_mut::<DuckLakeConfig>()
    else {
        return Err(DataFusionError::Configuration(
            "DuckLake config options are not registered".into(),
        ));
    };
    let mut guard = config.sqlite_transaction.lock().map_err(|_| {
        DataFusionError::Execution("DuckLake transaction state lock is poisoned".into())
    })?;
    let Some(transaction) = guard.as_mut() else {
        return Err(DataFusionError::Execution(
            "DuckLake transaction is not active".into(),
        ));
    };
    transaction.aborted = true;
    Ok(())
}

#[cfg(feature = "sqlite")]
fn record_ducklake_sqlite_transaction_statement(ctx: &SessionContext, sql: &str) -> Result<()> {
    let state_ref = ctx.state_ref();
    let mut state = state_ref.write();
    let Some(config) = state
        .config_mut()
        .options_mut()
        .extensions
        .get_mut::<DuckLakeConfig>()
    else {
        return Err(DataFusionError::Configuration(
            "DuckLake config options are not registered".into(),
        ));
    };
    let mut guard = config.sqlite_transaction.lock().map_err(|_| {
        DataFusionError::Execution("DuckLake transaction state lock is poisoned".into())
    })?;
    if let Some(transaction) = guard.as_mut() {
        transaction.statements.push(sql.to_string());
    }
    Ok(())
}

#[cfg(feature = "sqlite")]
fn take_ducklake_sqlite_transaction(ctx: &SessionContext) -> Result<DuckLakeSqliteTransaction> {
    ensure_ducklake_config_options(ctx);
    let state_ref = ctx.state_ref();
    let mut state = state_ref.write();
    let Some(config) = state
        .config_mut()
        .options_mut()
        .extensions
        .get_mut::<DuckLakeConfig>()
    else {
        return Err(DataFusionError::Configuration(
            "DuckLake config options are not registered".into(),
        ));
    };
    let mut guard = config.sqlite_transaction.lock().map_err(|_| {
        DataFusionError::Execution("DuckLake transaction state lock is poisoned".into())
    })?;
    guard
        .take()
        .ok_or_else(|| DataFusionError::Execution("DuckLake transaction is not active".into()))
}

#[cfg(feature = "sqlite")]
fn sqlite_ducklake_catalog(ctx: &SessionContext) -> Result<(String, PathBuf)> {
    let matches = ctx
        .catalog_names()
        .into_iter()
        .filter_map(|catalog_name| {
            let catalog = ctx.catalog(&catalog_name)?;
            let ducklake = catalog.downcast_ref::<DuckLakeCatalog<SqliteCatalog>>()?;
            Some((catalog_name, ducklake.sqlite_catalog_path().to_path_buf()))
        })
        .collect::<Vec<_>>();
    match matches.as_slice() {
        [(catalog_name, path)] => Ok((catalog_name.clone(), path.clone())),
        [] => Err(DataFusionError::Plan(
            "DuckLake transaction requires one registered SQLite DuckLake catalog".into(),
        )),
        _ => Err(DataFusionError::Plan(
            "DuckLake transaction with multiple registered SQLite DuckLake catalogs is not supported"
                .into(),
        )),
    }
}

#[cfg(feature = "sqlite")]
fn create_transaction_scratch_dir() -> Result<PathBuf> {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|err| DataFusionError::Execution(err.to_string()))?
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "datafusion-ducklake-provider-tx-{}-{nanos}",
        std::process::id()
    ));
    fs::create_dir_all(&dir).map_err(DataFusionError::IoError)?;
    Ok(dir)
}

#[cfg(feature = "sqlite")]
fn list_regular_files(root: &Path) -> Result<HashSet<PathBuf>> {
    let mut files = HashSet::new();
    if !root.exists() {
        return Ok(files);
    }
    collect_regular_files(root, &mut files)?;
    Ok(files)
}

#[cfg(feature = "sqlite")]
fn collect_regular_files(path: &Path, files: &mut HashSet<PathBuf>) -> Result<()> {
    for entry in fs::read_dir(path).map_err(DataFusionError::IoError)? {
        let entry = entry.map_err(DataFusionError::IoError)?;
        let path = entry.path();
        let file_type = entry.file_type().map_err(DataFusionError::IoError)?;
        if file_type.is_dir() {
            collect_regular_files(&path, files)?;
        } else if file_type.is_file() {
            files.insert(path);
        }
    }
    Ok(())
}

#[cfg(feature = "sqlite")]
fn cleanup_transaction_created_files(root: &Path, initial_files: &HashSet<PathBuf>) -> Result<()> {
    let current_files = list_regular_files(root)?;
    for path in current_files.difference(initial_files) {
        fs::remove_file(path).map_err(DataFusionError::IoError)?;
    }
    Ok(())
}

#[cfg(feature = "sqlite")]
fn cleanup_transaction_catalog_files(
    data_root: &Path,
    files: &[SqliteTransactionCleanupFile],
) -> Result<()> {
    for file in files {
        let path = if file.path_is_relative {
            data_root.join(&file.path)
        } else {
            PathBuf::from(&file.path)
        };
        if path.exists() {
            fs::remove_file(path).map_err(DataFusionError::IoError)?;
        }
    }
    Ok(())
}

#[cfg(feature = "sqlite")]
fn remove_dir_if_exists(path: &Path) -> Result<()> {
    if path.exists() {
        fs::remove_dir_all(path).map_err(DataFusionError::IoError)?;
    }
    Ok(())
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_storage_to_df_err(err: ducklake_storage::StorageError) -> DataFusionError {
    DataFusionError::External(Box::new(err))
}
