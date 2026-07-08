#[cfg(feature = "sqlite")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DuckLakeTransactionCommand {
    Begin,
    Commit,
    Rollback,
}

#[cfg(feature = "sqlite")]
async fn ducklake_sqlite_transaction_dataframe(
    ctx: &SessionContext,
    sql: &str,
) -> Result<Option<DataFrame>> {
    match ducklake_transaction_command(sql) {
        Some(DuckLakeTransactionCommand::Begin) => {
            begin_ducklake_sqlite_transaction(ctx).await?;
            Ok(Some(empty_dataframe(ctx)))
        }
        Some(DuckLakeTransactionCommand::Commit) => {
            if active_ducklake_sqlite_transaction(ctx)?
                .is_some_and(|transaction| transaction.aborted)
            {
                return Err(ducklake_transaction_aborted_err());
            }
            commit_ducklake_sqlite_transaction(ctx).await?;
            Ok(Some(empty_dataframe(ctx)))
        }
        Some(DuckLakeTransactionCommand::Rollback) => {
            rollback_ducklake_sqlite_transaction(ctx)?;
            Ok(Some(empty_dataframe(ctx)))
        }
        None => {
            if let Some(transaction) = active_ducklake_sqlite_transaction(ctx)? {
                if transaction.aborted {
                    return Err(ducklake_transaction_aborted_err());
                }
                match ducklake_transaction_flush_inlined_data_dataframe(ctx, &transaction, sql)
                    .await
                {
                    Ok(Some(dataframe)) => return Ok(Some(dataframe)),
                    Ok(None) => {}
                    Err(DuckLakeSqliteTransactionShimError::Conflict(err)) => return Err(err),
                    Err(DuckLakeSqliteTransactionShimError::Execution(err)) => {
                        mark_ducklake_sqlite_transaction_aborted(ctx)?;
                        return Err(err);
                    }
                }
                match ducklake_transaction_maintenance_dataframe(ctx, &transaction, sql).await {
                    Ok(Some(dataframe)) => return Ok(Some(dataframe)),
                    Ok(None) => {}
                    Err(DuckLakeSqliteTransactionShimError::Conflict(err)) => return Err(err),
                    Err(DuckLakeSqliteTransactionShimError::Execution(err)) => {
                        mark_ducklake_sqlite_transaction_aborted(ctx)?;
                        return Err(err);
                    }
                }
                if ducklake_transaction_statement_is_drop_table(&transaction.ctx, sql) {
                    let result = async {
                        ducklake_sql_without_transaction(&transaction.ctx, sql)
                            .await?
                            .collect()
                            .await
                    }
                    .await;
                    if let Err(err) = result {
                        mark_ducklake_sqlite_transaction_aborted(ctx)?;
                        return Err(err);
                    }
                    cleanup_ducklake_sqlite_transaction_staged_files(&transaction).await?;
                    refresh_ducklake_sqlite_transaction_contexts(&transaction).await?;
                    record_ducklake_sqlite_transaction_statement(ctx, sql)?;
                    return Ok(Some(empty_dataframe(ctx)));
                }
                match ducklake_transaction_alter_column_nullability_dataframe(&transaction.ctx, sql)
                    .await
                {
                    Ok(Some(dataframe)) => {
                        refresh_ducklake_sqlite_transaction_contexts(&transaction).await?;
                        record_ducklake_sqlite_transaction_statement(ctx, sql)?;
                        return Ok(Some(dataframe));
                    }
                    Ok(None) => {}
                    Err(err) => {
                        mark_ducklake_sqlite_transaction_aborted(ctx)?;
                        return Err(err);
                    }
                }
                let eager = ducklake_transaction_statement_is_eager(&transaction.ctx, sql);
                let execution_ctx = if eager {
                    &transaction.ctx
                } else {
                    &transaction.virtual_ctx
                };
                let dataframe = match ducklake_sql_without_transaction(execution_ctx, sql).await {
                    Ok(dataframe) => dataframe,
                    Err(err) => {
                        mark_ducklake_sqlite_transaction_aborted(ctx)?;
                        return Err(err);
                    }
                };
                if eager {
                    let batches = match dataframe.collect().await {
                        Ok(batches) => batches,
                        Err(err) => {
                            mark_ducklake_sqlite_transaction_aborted(ctx)?;
                            return Err(err);
                        }
                    };
                    refresh_ducklake_sqlite_transaction_contexts(&transaction).await?;
                    record_ducklake_sqlite_transaction_statement(ctx, sql)?;
                    return ctx.read_batches(batches).map(Some);
                }
                return Ok(Some(dataframe));
            }
            Ok(None)
        }
    }
}

#[cfg(feature = "sqlite")]
fn ducklake_transaction_aborted_err() -> DataFusionError {
    DataFusionError::Execution("Current transaction is aborted".into())
}

#[cfg(feature = "sqlite")]
fn ducklake_transaction_statement_is_drop_table(ctx: &SessionContext, sql: &str) -> bool {
    let Ok(DFStatement::Statement(statement)) =
        ctx.state().sql_to_statement(sql, &DFDialect::DuckDB)
    else {
        return true;
    };
    matches!(
        statement.as_ref(),
        SQLStatement::Drop {
            object_type: ObjectType::Table,
            ..
        }
    )
}

#[cfg(feature = "sqlite")]
fn ducklake_transaction_statement_is_eager(ctx: &SessionContext, sql: &str) -> bool {
    let Ok(DFStatement::Statement(statement)) =
        ctx.state().sql_to_statement(sql, &DFDialect::DuckDB)
    else {
        return ducklake_comment_on_view_statement(sql).is_some();
    };
    !matches!(statement.as_ref(), SQLStatement::Query(_))
}
