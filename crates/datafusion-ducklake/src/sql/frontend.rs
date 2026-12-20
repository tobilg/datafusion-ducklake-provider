/// Execute SQL with DuckLake compatibility shims before falling back to DataFusion.
///
/// DataFusion 55 requires extension configuration keys to use a dotted namespace
/// (`ducklake.target_file_size`) and does not route `RESET` to extension options.
/// DuckDB DuckLake exposes the same session option as
/// `ducklake_target_file_size`; this helper accepts that spelling for upstream
/// compatibility tests while delegating all other SQL to `SessionContext::sql`.
pub async fn ducklake_sql(ctx: &SessionContext, sql: &str) -> Result<DataFrame> {
    #[cfg(any(
        feature = "sqlite",
        feature = "duckdb",
        feature = "postgres",
        feature = "quack"
    ))]
    let rewritten_sql = ducklake_nested_schema_rewrite(ctx, sql);
    #[cfg(any(
        feature = "sqlite",
        feature = "duckdb",
        feature = "postgres",
        feature = "quack"
    ))]
    let sql = rewritten_sql.as_deref().unwrap_or(sql);

    #[cfg(any(
        feature = "sqlite",
        feature = "duckdb",
        feature = "postgres",
        feature = "quack"
    ))]
    if let Some(dataframe) = ducklake_attach_detach_dataframe(ctx, sql).await? {
        return Ok(dataframe);
    }

    #[cfg(any(
        feature = "sqlite",
        feature = "duckdb",
        feature = "postgres",
        feature = "quack"
    ))]

    #[cfg(feature = "sqlite")]
    if let Some(dataframe) = ducklake_sqlite_transaction_dataframe(ctx, sql).await? {
        return Ok(dataframe);
    }

    ducklake_sql_without_transaction(ctx, sql).await
}

async fn ducklake_sql_without_transaction(ctx: &SessionContext, sql: &str) -> Result<DataFrame> {
    #[cfg(any(
        feature = "sqlite",
        feature = "duckdb",
        feature = "postgres",
        feature = "quack"
    ))]
    if let Some(dataframe) = ducklake_schema_ddl_dataframe(ctx, sql).await? {
        return Ok(dataframe);
    }

    let statement = match ctx.state().sql_to_statement(sql, &DFDialect::DuckDB) {
        Ok(statement) => statement,
        Err(_) => {
            if let Some(dataframe) =
                ducklake_nested_alter_column_nullability_dataframe_for_sql(ctx, sql).await?
            {
                return Ok(dataframe);
            }
            if let Some(dataframe) =
                ducklake_nested_alter_column_default_dataframe_for_sql(ctx, sql).await?
            {
                return Ok(dataframe);
            }
            if let Some(dataframe) =
                ducklake_nested_alter_column_type_dataframe_for_sql(ctx, sql).await?
            {
                return Ok(dataframe);
            }
            if let Some(dataframe) =
                ducklake_map_type_alter_column_type_dataframe_for_sql(ctx, sql).await?
            {
                return Ok(dataframe);
            }
            if let Some(dataframe) =
                ducklake_nested_rename_column_dataframe_for_sql(ctx, sql).await?
            {
                return Ok(dataframe);
            }
            if let Some(dataframe) = ducklake_nested_drop_column_dataframe_for_sql(ctx, sql).await?
            {
                return Ok(dataframe);
            }
            if let Some(dataframe) = ducklake_nested_add_column_dataframe_for_sql(ctx, sql).await? {
                return Ok(dataframe);
            }
            if let Some(dataframe) = ducklake_partitioning_dataframe_for_sql(ctx, sql).await? {
                return Ok(dataframe);
            }
            if let Some(dataframe) = ducklake_sorted_by_dataframe_for_sql(ctx, sql).await? {
                return Ok(dataframe);
            }
            if let Some(dataframe) =
                ducklake_virtual_column_wildcard_dataframe_for_sql(ctx, sql).await?
            {
                return Ok(dataframe);
            }
            #[cfg(feature = "sqlite")]
            if let Some(dataframe) = ducklake_comment_on_view_dataframe_for_sql(ctx, sql).await? {
                return Ok(dataframe);
            }
            #[cfg(any(
                feature = "sqlite",
                feature = "duckdb",
                feature = "postgres",
                feature = "quack"
            ))]
            refresh_registered_ducklake_catalog_session_defaults(ctx);
            return ctx.sql(sql).await;
        }
    };

    reject_generated_column_create_table(&statement)?;
    reject_unsupported_constraint_create_table(&statement)?;

    match ducklake_setting_sql_action(&statement)? {
        DuckLakeSqlAction::SetConfig(rewritten_sql) => {
            // Settings such as the default catalog version are set before the
            // first ATTACH, which is what otherwise registers the namespace.
            crate::config::ensure_ducklake_config_options(ctx);
            ctx.sql(&rewritten_sql).await
        }
        DuckLakeSqlAction::ResetTargetFileSize => {
            reset_ducklake_target_file_size(ctx)?;
            Ok(empty_dataframe(ctx))
        }
        DuckLakeSqlAction::ResetMaxRetryCount => {
            reset_ducklake_max_retry_count(ctx)?;
            Ok(empty_dataframe(ctx))
        }
        DuckLakeSqlAction::ResetDefaultDataInliningRowLimit => {
            reset_ducklake_default_data_inlining_row_limit(ctx)?;
            Ok(empty_dataframe(ctx))
        }
        DuckLakeSqlAction::Delegate => {
            if let Some(dataframe) = ducklake_partitioning_dataframe_for_sql(ctx, sql).await? {
                return Ok(dataframe);
            }
            if let Some(dataframe) = ducklake_sorted_by_dataframe_for_sql(ctx, sql).await? {
                return Ok(dataframe);
            }
            if let Some(dataframe) =
                ducklake_virtual_column_wildcard_dataframe(ctx, &statement).await?
            {
                return Ok(dataframe);
            }
            if let Some(dataframe) =
                ducklake_virtual_column_wildcard_dataframe_for_sql(ctx, sql).await?
            {
                return Ok(dataframe);
            }
            if let Some(dataframe) =
                ducklake_alter_column_nullability_dataframe(ctx, &statement).await?
            {
                return Ok(dataframe);
            }
            if let Some(dataframe) =
                ducklake_alter_column_default_dataframe(ctx, &statement).await?
            {
                return Ok(dataframe);
            }
            if let Some(dataframe) = ducklake_alter_column_type_dataframe(ctx, &statement).await? {
                return Ok(dataframe);
            }
            if let Some(dataframe) = ducklake_rename_column_dataframe(ctx, &statement).await? {
                return Ok(dataframe);
            }
            if let Some(dataframe) = ducklake_alter_drop_column_dataframe(ctx, &statement).await? {
                return Ok(dataframe);
            }
            if let Some(dataframe) = ducklake_alter_add_column_dataframe(ctx, &statement).await? {
                return Ok(dataframe);
            }
            if let Some(dataframe) = ducklake_alter_table_rename_dataframe(ctx, &statement).await? {
                return Ok(dataframe);
            }
            if let Some(dataframe) = ducklake_drop_view_dataframe(ctx, &statement).await? {
                return Ok(dataframe);
            }
            #[cfg(any(
                feature = "sqlite",
                feature = "duckdb",
                feature = "postgres",
                feature = "quack"
            ))]
            if let Some(dataframe) = ducklake_user_function_dataframe_for_sql(ctx, sql).await? {
                return Ok(dataframe);
            }
            #[cfg(any(
                feature = "sqlite",
                feature = "duckdb",
                feature = "postgres",
                feature = "quack"
            ))]
            if let Some(dataframe) = ducklake_flush_inlined_data_dataframe(ctx, sql).await? {
                return Ok(dataframe);
            }
            #[cfg(any(
                feature = "sqlite",
                feature = "duckdb",
                feature = "postgres",
                feature = "quack"
            ))]
            if let Some(dataframe) = ducklake_maintenance_dataframe_for_sql(ctx, sql).await? {
                return Ok(dataframe);
            }
            #[cfg(any(
                feature = "sqlite",
                feature = "duckdb",
                feature = "postgres",
                feature = "quack"
            ))]
            ducklake_guard_remaining_user_function_sql(sql)?;
            #[cfg(feature = "sqlite")]
            if let Some(dataframe) = ducklake_comment_on_view_dataframe(ctx, &statement).await? {
                return Ok(dataframe);
            }
            if let Some(dataframe) = ducklake_update_from_dataframe(ctx, &statement).await? {
                return Ok(dataframe);
            }
            if let Some(dataframe) = ducklake_delete_using_dataframe(ctx, &statement).await? {
                return Ok(dataframe);
            }
            #[cfg(any(
                feature = "sqlite",
                feature = "duckdb",
                feature = "postgres",
                feature = "quack"
            ))]
            refresh_registered_ducklake_catalog_session_defaults(ctx);
            ctx.sql(sql).await
        }
    }
}
