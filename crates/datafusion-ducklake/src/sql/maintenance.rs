#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
async fn ducklake_flush_inlined_data_dataframe(
    ctx: &SessionContext,
    sql: &str,
) -> Result<Option<DataFrame>> {
    let Some(flush) = ducklake_flush_inlined_data_sql(sql)? else {
        return Ok(None);
    };
    let registered = registered_ducklake_catalog_by_name(ctx, &flush.catalog_name)?;
    registered.ensure_mutable("ducklake_flush_inlined_data")?;
    let results = flush_inlined_data_for_catalog(
        &ctx.state(),
        registered.backend.as_ref(),
        flush.schema_name.as_deref(),
        flush.table_name.as_deref(),
    )
    .await?;
    refresh_registered_ducklake_catalogs(ctx).await?;
    let dataframe = ducklake_flush_inlined_data_results_dataframe(ctx, &results)?;
    ducklake_apply_maintenance_outer_query(ctx, sql, dataframe)
        .await
        .map(Some)
}

#[cfg(feature = "sqlite")]
async fn ducklake_transaction_flush_inlined_data_dataframe(
    ctx: &SessionContext,
    transaction: &DuckLakeSqliteTransaction,
    sql: &str,
) -> std::result::Result<Option<DataFrame>, DuckLakeSqliteTransactionShimError> {
    let Some(flush) = ducklake_flush_inlined_data_sql(sql)
        .map_err(DuckLakeSqliteTransactionShimError::Execution)?
    else {
        return Ok(None);
    };
    if !flush
        .catalog_name
        .eq_ignore_ascii_case(&transaction.catalog_name)
    {
        return Err(DuckLakeSqliteTransactionShimError::Execution(
            DataFusionError::Plan(format!(
                "DuckLake transaction flush references catalog {}, but active transaction catalog is {}",
                flush.catalog_name, transaction.catalog_name
            )),
        ));
    }

    let claim = claim_ducklake_sqlite_transaction_flush(transaction)
        .map_err(DuckLakeSqliteTransactionShimError::Conflict)?;
    let shadow = SqliteCatalog::new(&transaction.shadow_catalog_path);
    let before = latest_sqlite_snapshot(&shadow)
        .await
        .map_err(ducklake_storage_to_df_err)
        .map_err(DuckLakeSqliteTransactionShimError::Execution)?;
    let result = flush_inlined_data_for_catalog(
        &ctx.state(),
        &shadow,
        flush.schema_name.as_deref(),
        flush.table_name.as_deref(),
    )
    .await;
    let results = match result {
        Ok(results) => results,
        Err(err) => {
            if claim == DuckLakeSqliteFlushClaim::NewlyClaimed {
                release_ducklake_sqlite_transaction_flush_claims(transaction)
                    .map_err(DuckLakeSqliteTransactionShimError::Execution)?;
            }
            return Err(DuckLakeSqliteTransactionShimError::Execution(err));
        }
    };
    let after = latest_sqlite_snapshot(&shadow)
        .await
        .map_err(ducklake_storage_to_df_err)
        .map_err(DuckLakeSqliteTransactionShimError::Execution)?;

    if after > before {
        refresh_ducklake_sqlite_transaction_contexts(transaction)
            .await
            .map_err(DuckLakeSqliteTransactionShimError::Execution)?;
        record_ducklake_sqlite_transaction_statement(ctx, sql)
            .map_err(DuckLakeSqliteTransactionShimError::Execution)?;
    } else if claim == DuckLakeSqliteFlushClaim::NewlyClaimed {
        release_ducklake_sqlite_transaction_flush_claims(transaction)
            .map_err(DuckLakeSqliteTransactionShimError::Execution)?;
    }

    let dataframe = ducklake_flush_inlined_data_results_dataframe(ctx, &results)
        .map_err(DuckLakeSqliteTransactionShimError::Execution)?;
    ducklake_apply_maintenance_outer_query(ctx, sql, dataframe)
        .await
        .map(Some)
        .map_err(DuckLakeSqliteTransactionShimError::Execution)
}

#[cfg(feature = "sqlite")]
fn claim_ducklake_sqlite_transaction_flush(
    transaction: &DuckLakeSqliteTransaction,
) -> Result<DuckLakeSqliteFlushClaim> {
    let claims = SQLITE_TRANSACTION_FLUSH_CLAIMS.get_or_init(|| Mutex::new(HashMap::new()));
    let mut claims = claims
        .lock()
        .map_err(|_| DataFusionError::Execution("DuckLake flush claim lock is poisoned".into()))?;
    match claims.get(&transaction.real_catalog_path) {
        Some(owner) if owner == &transaction.scratch_dir => {
            Ok(DuckLakeSqliteFlushClaim::AlreadyOwned)
        }
        Some(_) => Err(DataFusionError::Execution(
            "DuckLake flush-inlined-data conflict detected".into(),
        )),
        None => {
            claims.insert(
                transaction.real_catalog_path.clone(),
                transaction.scratch_dir.clone(),
            );
            Ok(DuckLakeSqliteFlushClaim::NewlyClaimed)
        }
    }
}

#[cfg(feature = "sqlite")]
fn release_ducklake_sqlite_transaction_flush_claims(
    transaction: &DuckLakeSqliteTransaction,
) -> Result<()> {
    let claims = SQLITE_TRANSACTION_FLUSH_CLAIMS.get_or_init(|| Mutex::new(HashMap::new()));
    let mut claims = claims
        .lock()
        .map_err(|_| DataFusionError::Execution("DuckLake flush claim lock is poisoned".into()))?;
    claims.retain(|_, owner| owner != &transaction.scratch_dir);
    Ok(())
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
async fn ducklake_maintenance_dataframe_for_sql(
    ctx: &SessionContext,
    sql: &str,
) -> Result<Option<DataFrame>> {
    let Some(maintenance) = ducklake_maintenance_sql(sql)? else {
        return Ok(None);
    };
    let registered = registered_ducklake_catalog_by_name(ctx, maintenance.catalog_name())?;
    registered.ensure_mutable(maintenance.function_name())?;
    let dataframe =
        execute_ducklake_maintenance(ctx, registered.backend.as_ref(), maintenance).await?;
    refresh_registered_ducklake_catalogs(ctx).await?;
    ducklake_apply_maintenance_outer_query(ctx, sql, dataframe)
        .await
        .map(Some)
}

#[cfg(feature = "sqlite")]
async fn ducklake_transaction_maintenance_dataframe(
    ctx: &SessionContext,
    transaction: &DuckLakeSqliteTransaction,
    sql: &str,
) -> std::result::Result<Option<DataFrame>, DuckLakeSqliteTransactionShimError> {
    let Some(maintenance) =
        ducklake_maintenance_sql(sql).map_err(DuckLakeSqliteTransactionShimError::Execution)?
    else {
        return Ok(None);
    };
    if !maintenance
        .catalog_name()
        .eq_ignore_ascii_case(&transaction.catalog_name)
    {
        return Err(DuckLakeSqliteTransactionShimError::Execution(
            DataFusionError::Plan(format!(
                "DuckLake transaction maintenance references catalog {}, but active transaction catalog is {}",
                maintenance.catalog_name(),
                transaction.catalog_name
            )),
        ));
    }

    let shadow = SqliteCatalog::new(&transaction.shadow_catalog_path);
    let before = latest_sqlite_snapshot(&shadow)
        .await
        .map_err(ducklake_storage_to_df_err)
        .map_err(DuckLakeSqliteTransactionShimError::Execution)?;
    let dataframe = execute_ducklake_maintenance(ctx, &shadow, maintenance)
        .await
        .map_err(DuckLakeSqliteTransactionShimError::Execution)?;
    let after = latest_sqlite_snapshot(&shadow)
        .await
        .map_err(ducklake_storage_to_df_err)
        .map_err(DuckLakeSqliteTransactionShimError::Execution)?;

    if after > before {
        refresh_ducklake_sqlite_transaction_contexts(transaction)
            .await
            .map_err(DuckLakeSqliteTransactionShimError::Execution)?;
        record_ducklake_sqlite_transaction_statement(ctx, sql)
            .map_err(DuckLakeSqliteTransactionShimError::Execution)?;
    }

    ducklake_apply_maintenance_outer_query(ctx, sql, dataframe)
        .await
        .map(Some)
        .map_err(DuckLakeSqliteTransactionShimError::Execution)
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
async fn ducklake_apply_maintenance_outer_query(
    ctx: &SessionContext,
    sql: &str,
    dataframe: DataFrame,
) -> Result<DataFrame> {
    let Some((start, end)) = ducklake_maintenance_table_function_span(sql) else {
        return Ok(dataframe);
    };
    let batches = dataframe.collect().await?;
    let Some(schema) = batches.first().map(|batch| batch.schema()) else {
        return Err(DataFusionError::Execution(
            "DuckLake maintenance produced no result batch".into(),
        ));
    };
    let table_name = ducklake_maintenance_temp_table_name()?;
    let table = MemTable::try_new(schema, vec![batches])?;
    ctx.register_table(&table_name, Arc::new(table))?;

    let trimmed = sql.trim().trim_end_matches(';').trim();
    let rewritten = format!("{}{}{}", &trimmed[..start], table_name, &trimmed[end..]);
    ctx.sql(&rewritten).await
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_maintenance_temp_table_name() -> Result<String> {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|err| DataFusionError::Execution(err.to_string()))?
        .as_nanos();
    Ok(format!(
        "__ducklake_maintenance_result_{}_{}",
        std::process::id(),
        nanos
    ))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
async fn execute_ducklake_maintenance(
    ctx: &SessionContext,
    backend: &dyn CatalogBackend,
    maintenance: DuckLakeMaintenanceSql,
) -> Result<DataFrame> {
    match maintenance {
        DuckLakeMaintenanceSql::MergeAdjacent {
            schema_name,
            table_name,
            options,
            ..
        } => {
            let results = merge_adjacent_files_for_catalog(
                &ctx.state(),
                backend,
                schema_name.as_deref(),
                table_name.as_deref(),
                options,
            )
            .await?;
            ducklake_merge_adjacent_results_dataframe(ctx, &results)
        }
        DuckLakeMaintenanceSql::RewriteDataFiles {
            schema_name,
            table_name,
            options,
            ..
        } => {
            let results = rewrite_data_files_for_catalog(
                &ctx.state(),
                backend,
                schema_name.as_deref(),
                table_name.as_deref(),
                options,
            )
            .await?;
            ducklake_rewrite_data_files_results_dataframe(ctx, &results)
        }
        DuckLakeMaintenanceSql::CleanupOldFiles { options, .. } => {
            let files = cleanup_old_files(&ctx.state(), backend, options).await?;
            ducklake_cleanup_files_results_dataframe(ctx, files.into_iter().map(|file| file.path))
        }
        DuckLakeMaintenanceSql::DeleteOrphanedFiles { options, .. } => {
            let files = cleanup_orphan_files(&ctx.state(), backend, options).await?;
            ducklake_cleanup_files_results_dataframe(ctx, files.into_iter().map(|file| file.path))
        }
        DuckLakeMaintenanceSql::ExpireSnapshots { options, .. } => {
            let snapshots = expire_snapshots(backend, options).await?;
            ducklake_snapshots_results_dataframe(ctx, snapshots)
        }
    }
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_merge_adjacent_results_dataframe(
    ctx: &SessionContext,
    results: &[crate::provider::MergeAdjacentResult],
) -> Result<DataFrame> {
    ducklake_maintenance_results_dataframe(
        ctx,
        results.iter().flat_map(|result| {
            result.operations.iter().map(|operation| {
                (
                    result.schema_name.clone(),
                    result.table_name.clone(),
                    operation.files_processed,
                    operation.files_created,
                )
            })
        }),
    )
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_rewrite_data_files_results_dataframe(
    ctx: &SessionContext,
    results: &[crate::provider::RewriteDataFilesResult],
) -> Result<DataFrame> {
    ducklake_maintenance_results_dataframe(
        ctx,
        results.iter().flat_map(|result| {
            result.operations.iter().map(|operation| {
                (
                    result.schema_name.clone(),
                    result.table_name.clone(),
                    operation.files_processed,
                    operation.files_created,
                )
            })
        }),
    )
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_maintenance_results_dataframe<I>(ctx: &SessionContext, rows: I) -> Result<DataFrame>
where
    I: IntoIterator<Item = (String, String, usize, usize)>,
{
    let schema = Arc::new(Schema::new(vec![
        Field::new("schema_name", DataType::Utf8, false),
        Field::new("table_name", DataType::Utf8, false),
        Field::new("files_processed", DataType::Int64, false),
        Field::new("files_created", DataType::Int64, false),
    ]));
    let mut schema_names = Vec::new();
    let mut table_names = Vec::new();
    let mut files_processed = Vec::new();
    let mut files_created = Vec::new();
    for (schema_name, table_name, processed, created) in rows {
        schema_names.push(schema_name);
        table_names.push(table_name);
        files_processed.push(
            i64::try_from(processed)
                .map_err(|_| DataFusionError::Execution("files_processed overflow".into()))?,
        );
        files_created.push(
            i64::try_from(created)
                .map_err(|_| DataFusionError::Execution("files_created overflow".into()))?,
        );
    }
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(schema_names)) as ArrayRef,
            Arc::new(StringArray::from(table_names)) as ArrayRef,
            Arc::new(Int64Array::from(files_processed)) as ArrayRef,
            Arc::new(Int64Array::from(files_created)) as ArrayRef,
        ],
    )?;
    ctx.read_batches(vec![batch])
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_flush_inlined_data_results_dataframe(
    ctx: &SessionContext,
    results: &[crate::provider::FlushInlinedDataResult],
) -> Result<DataFrame> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("schema_name", DataType::Utf8, false),
        Field::new("table_name", DataType::Utf8, false),
        Field::new("rows_flushed", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(
                results
                    .iter()
                    .map(|result| result.schema_name.clone())
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(StringArray::from(
                results
                    .iter()
                    .map(|result| result.table_name.clone())
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(Int64Array::from(
                results
                    .iter()
                    .map(|result| result.rows_flushed)
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
        ],
    )?;
    ctx.read_batches(vec![batch])
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_cleanup_files_results_dataframe<I>(ctx: &SessionContext, paths: I) -> Result<DataFrame>
where
    I: IntoIterator<Item = String>,
{
    let schema = Arc::new(Schema::new(vec![Field::new("path", DataType::Utf8, false)]));
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(StringArray::from(paths.into_iter().collect::<Vec<_>>())) as ArrayRef],
    )?;
    ctx.read_batches(vec![batch])
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_snapshots_results_dataframe(
    ctx: &SessionContext,
    snapshots: Vec<ducklake_catalog::Snapshot>,
) -> Result<DataFrame> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("snapshot_id", DataType::Int64, false),
        Field::new("snapshot_time", DataType::Int64, false),
        Field::new("schema_version", DataType::Int64, false),
        Field::new("next_catalog_id", DataType::Int64, false),
        Field::new("next_file_id", DataType::Int64, false),
        Field::new("changes_made", DataType::Utf8, true),
        Field::new("author", DataType::Utf8, true),
        Field::new("commit_message", DataType::Utf8, true),
        Field::new("commit_extra_info", DataType::Utf8, true),
    ]));
    let snapshot_ids = snapshots
        .iter()
        .map(|snapshot| snapshot.snapshot_id.0)
        .collect::<Vec<_>>();
    let snapshot_times = snapshots
        .iter()
        .map(|snapshot| snapshot.snapshot_time)
        .collect::<Vec<_>>();
    let schema_versions = snapshots
        .iter()
        .map(|snapshot| snapshot.schema_version)
        .collect::<Vec<_>>();
    let next_catalog_ids = snapshots
        .iter()
        .map(|snapshot| snapshot.next_catalog_id)
        .collect::<Vec<_>>();
    let next_file_ids = snapshots
        .iter()
        .map(|snapshot| snapshot.next_file_id)
        .collect::<Vec<_>>();
    let null_strings = vec![None::<String>; snapshots.len()];
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(snapshot_ids)) as ArrayRef,
            Arc::new(Int64Array::from(snapshot_times)) as ArrayRef,
            Arc::new(Int64Array::from(schema_versions)) as ArrayRef,
            Arc::new(Int64Array::from(next_catalog_ids)) as ArrayRef,
            Arc::new(Int64Array::from(next_file_ids)) as ArrayRef,
            Arc::new(StringArray::from(null_strings.clone())) as ArrayRef,
            Arc::new(StringArray::from(null_strings.clone())) as ArrayRef,
            Arc::new(StringArray::from(null_strings.clone())) as ArrayRef,
            Arc::new(StringArray::from(null_strings)) as ArrayRef,
        ],
    )?;
    ctx.read_batches(vec![batch])
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_listed_snapshots_dataframe(
    ctx: &SessionContext,
    snapshots: Vec<ducklake_storage::ListedSnapshot>,
) -> Result<DataFrame> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("snapshot_id", DataType::Int64, false),
        Field::new("snapshot_time", DataType::Int64, false),
        Field::new("schema_version", DataType::Int64, false),
        Field::new("changes", DataType::Utf8, true),
        Field::new("author", DataType::Utf8, true),
        Field::new("commit_message", DataType::Utf8, true),
        Field::new("commit_extra_info", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(
                snapshots
                    .iter()
                    .map(|snapshot| snapshot.snapshot_id.0)
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(Int64Array::from(
                snapshots
                    .iter()
                    .map(|snapshot| snapshot.snapshot_time)
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(Int64Array::from(
                snapshots
                    .iter()
                    .map(|snapshot| snapshot.schema_version)
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(StringArray::from(
                snapshots
                    .iter()
                    .map(|snapshot| snapshot.changes_made.clone())
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(StringArray::from(
                snapshots
                    .iter()
                    .map(|snapshot| snapshot.author.clone())
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(StringArray::from(
                snapshots
                    .iter()
                    .map(|snapshot| snapshot.commit_message.clone())
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(StringArray::from(
                snapshots
                    .iter()
                    .map(|snapshot| snapshot.commit_extra_info.clone())
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
        ],
    )?;
    ctx.read_batches(vec![batch])
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_table_info_dataframe(
    ctx: &SessionContext,
    tables: Vec<ducklake_storage::TableInfo>,
) -> Result<DataFrame> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("table_name", DataType::Utf8, false),
        Field::new("schema_id", DataType::Int64, false),
        Field::new("table_id", DataType::Int64, false),
        Field::new("table_uuid", DataType::Utf8, false),
        Field::new("file_count", DataType::Int64, false),
        Field::new("file_size_bytes", DataType::Int64, false),
        Field::new("delete_file_count", DataType::Int64, false),
        Field::new("delete_file_size_bytes", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(
                tables
                    .iter()
                    .map(|table| table.table_name.clone())
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(Int64Array::from(
                tables
                    .iter()
                    .map(|table| table.schema_id.0)
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(Int64Array::from(
                tables
                    .iter()
                    .map(|table| table.table_id.0)
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(StringArray::from(
                tables
                    .iter()
                    .map(|table| table.table_uuid.clone())
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(Int64Array::from(
                tables
                    .iter()
                    .map(|table| table.file_count)
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(Int64Array::from(
                tables
                    .iter()
                    .map(|table| table.file_size_bytes)
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(Int64Array::from(
                tables
                    .iter()
                    .map(|table| table.delete_file_count)
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(Int64Array::from(
                tables
                    .iter()
                    .map(|table| table.delete_file_size_bytes)
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
        ],
    )?;
    ctx.read_batches(vec![batch])
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_list_files_dataframe(
    ctx: &SessionContext,
    files: Vec<ducklake_storage::ListedFile>,
) -> Result<DataFrame> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("data_file", DataType::Utf8, false),
        Field::new("data_file_size_bytes", DataType::Int64, false),
        Field::new("data_file_footer_size", DataType::Int64, true),
        Field::new("data_file_encryption_key", DataType::Utf8, true),
        Field::new("delete_file", DataType::Utf8, true),
        Field::new("delete_file_size_bytes", DataType::Int64, true),
        Field::new("delete_file_footer_size", DataType::Int64, true),
        Field::new("delete_file_encryption_key", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(
                files
                    .iter()
                    .map(|file| file.data_file.clone())
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(Int64Array::from(
                files
                    .iter()
                    .map(|file| file.data_file_size_bytes)
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(Int64Array::from(
                files
                    .iter()
                    .map(|file| file.data_file_footer_size)
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(StringArray::from(
                files
                    .iter()
                    .map(|file| file.data_file_encryption_key.clone())
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(StringArray::from(
                files
                    .iter()
                    .map(|file| file.delete_file.clone())
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(Int64Array::from(
                files
                    .iter()
                    .map(|file| file.delete_file_size_bytes)
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(Int64Array::from(
                files
                    .iter()
                    .map(|file| file.delete_file_footer_size)
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(StringArray::from(
                files
                    .iter()
                    .map(|file| file.delete_file_encryption_key.clone())
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
        ],
    )?;
    ctx.read_batches(vec![batch])
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_options_dataframe(
    ctx: &SessionContext,
    options: Vec<ducklake_storage::ListedOption>,
) -> Result<DataFrame> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("option_name", DataType::Utf8, false),
        Field::new("description", DataType::Utf8, true),
        Field::new("value", DataType::Utf8, false),
        Field::new("scope", DataType::Utf8, false),
        Field::new("scope_entry", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(
                options
                    .iter()
                    .map(|option| option.option_name.clone())
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(StringArray::from(
                options
                    .iter()
                    .map(|option| option.description.clone())
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(StringArray::from(
                options
                    .iter()
                    .map(|option| option.value.clone())
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(StringArray::from(
                options
                    .iter()
                    .map(|option| option.scope.clone())
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(StringArray::from(
                options
                    .iter()
                    .map(|option| option.scope_entry.clone())
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
        ],
    )?;
    ctx.read_batches(vec![batch])
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_settings_dataframe(
    ctx: &SessionContext,
    settings: ducklake_storage::CatalogSettings,
) -> Result<DataFrame> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("catalog_type", DataType::Utf8, false),
        Field::new("extension_version", DataType::Utf8, false),
        Field::new("data_path", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec![settings.catalog_type])) as ArrayRef,
            Arc::new(StringArray::from(vec![settings.extension_version])) as ArrayRef,
            Arc::new(StringArray::from(vec![settings.data_path])) as ArrayRef,
        ],
    )?;
    ctx.read_batches(vec![batch])
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_snapshot_id_dataframe(ctx: &SessionContext, snapshot_id: i64) -> Result<DataFrame> {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(Int64Array::from(vec![snapshot_id])) as ArrayRef],
    )?;
    ctx.read_batches(vec![batch])
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_success_dataframe(ctx: &SessionContext) -> Result<DataFrame> {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "Success",
        DataType::Boolean,
        false,
    )]));
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(BooleanArray::from(vec![true])) as ArrayRef],
    )?;
    ctx.read_batches(vec![batch])
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_add_data_files_result_dataframe(
    ctx: &SessionContext,
    filenames: Vec<String>,
) -> Result<DataFrame> {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "filename",
        DataType::Utf8,
        false,
    )]));
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(StringArray::from(filenames)) as ArrayRef],
    )?;
    ctx.read_batches(vec![batch])
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_flush_inlined_data_sql(sql: &str) -> Result<Option<DuckLakeFlushInlinedDataSql>> {
    let function_name = "ducklake_flush_inlined_data";
    let Some(args) = ducklake_maintenance_function_args(sql, function_name)? else {
        return Ok(None);
    };
    if args.is_empty() {
        return Err(DataFusionError::Plan(
            "DuckLake ducklake_flush_inlined_data requires arguments".into(),
        ));
    }
    let catalog_name = function_arg_string(&args[0], "ducklake_flush_inlined_data catalog")?;
    let mut schema_name = None;
    let mut table_name = None;
    for arg in args.iter().skip(1) {
        let Some((name, value)) = function_arg_named_expr(arg) else {
            return Err(DataFusionError::Plan(
                "DuckLake ducklake_flush_inlined_data optional arguments must be named".into(),
            ));
        };
        match name.to_ascii_lowercase().as_str() {
            "schema" | "schema_name" => schema_name = Some(sql_expr_string(value, "schema_name")?),
            "table" | "table_name" => table_name = Some(sql_expr_string(value, "table_name")?),
            _ => {
                return Err(DataFusionError::Plan(format!(
                    "DuckLake ducklake_flush_inlined_data unsupported argument {name}"
                )));
            }
        }
    }
    Ok(Some(DuckLakeFlushInlinedDataSql {
        catalog_name,
        schema_name,
        table_name,
    }))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_maintenance_sql(sql: &str) -> Result<Option<DuckLakeMaintenanceSql>> {
    if let Some(maintenance) = ducklake_merge_adjacent_sql(sql)? {
        return Ok(Some(maintenance));
    }
    if let Some(maintenance) = ducklake_rewrite_data_files_sql(sql)? {
        return Ok(Some(maintenance));
    }
    if let Some(maintenance) = ducklake_cleanup_old_files_sql(sql)? {
        return Ok(Some(maintenance));
    }
    if let Some(maintenance) = ducklake_delete_orphaned_files_sql(sql)? {
        return Ok(Some(maintenance));
    }
    ducklake_expire_snapshots_sql(sql)
}
