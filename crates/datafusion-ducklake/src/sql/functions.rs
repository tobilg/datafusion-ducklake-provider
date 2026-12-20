#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_user_function_sql(sql: &str) -> Result<Option<DuckLakeUserFunctionSql>> {
    if let Some(args) =
        ducklake_table_change_function_args(sql, "ducklake_table_insertions", "table_insertions")?
    {
        return Ok(Some(DuckLakeUserFunctionSql::TableInsertions {
            catalog_name: args.catalog_name,
            schema_name: args.schema_name,
            table_name: args.table_name,
            start: args.start,
            end: args.end,
        }));
    }
    if let Some(args) =
        ducklake_table_change_function_args(sql, "ducklake_table_deletions", "table_deletions")?
    {
        return Ok(Some(DuckLakeUserFunctionSql::TableDeletions {
            catalog_name: args.catalog_name,
            schema_name: args.schema_name,
            table_name: args.table_name,
            start: args.start,
            end: args.end,
        }));
    }
    if let Some(args) =
        ducklake_table_change_function_args(sql, "ducklake_table_changes", "table_changes")?
    {
        return Ok(Some(DuckLakeUserFunctionSql::TableChanges {
            catalog_name: args.catalog_name,
            schema_name: args.schema_name,
            table_name: args.table_name,
            start: args.start,
            end: args.end,
        }));
    }
    if let Some(args) =
        ducklake_catalog_function_args(sql, "ducklake_add_data_files", "add_data_files")?
    {
        let add = ducklake_add_data_files_args(&args.args)?;
        return Ok(Some(DuckLakeUserFunctionSql::AddDataFiles {
            catalog_name: args.catalog_name,
            schema_name: add.schema_name,
            table_name: add.table_name,
            file_paths: add.file_paths,
            allow_missing: add.allow_missing,
            ignore_extra_columns: add.ignore_extra_columns,
            hive_partitioning: add.hive_partitioning,
        }));
    }
    if let Some(args) = ducklake_catalog_function_args(sql, "ducklake_snapshots", "snapshots")? {
        ducklake_no_remaining_function_args("ducklake_snapshots", &args.args)?;
        return Ok(Some(DuckLakeUserFunctionSql::Snapshots {
            catalog_name: args.catalog_name,
        }));
    }
    if let Some(args) = ducklake_catalog_function_args(sql, "ducklake_table_info", "table_info")? {
        ducklake_no_remaining_function_args("ducklake_table_info", &args.args)?;
        return Ok(Some(DuckLakeUserFunctionSql::TableInfo {
            catalog_name: args.catalog_name,
        }));
    }
    if let Some(args) = ducklake_catalog_function_args(sql, "ducklake_list_files", "list_files")? {
        let (schema_name, table_name, selector) = ducklake_list_files_args(&args.args)?;
        return Ok(Some(DuckLakeUserFunctionSql::ListFiles {
            catalog_name: args.catalog_name,
            schema_name,
            table_name,
            selector,
        }));
    }
    if let Some(args) = ducklake_catalog_function_args(sql, "ducklake_options", "options")? {
        ducklake_no_remaining_function_args("ducklake_options", &args.args)?;
        return Ok(Some(DuckLakeUserFunctionSql::Options {
            catalog_name: args.catalog_name,
        }));
    }
    if let Some(args) = ducklake_catalog_function_args(sql, "ducklake_settings", "settings")? {
        ducklake_no_remaining_function_args("ducklake_settings", &args.args)?;
        return Ok(Some(DuckLakeUserFunctionSql::Settings {
            catalog_name: args.catalog_name,
        }));
    }
    if let Some(args) =
        ducklake_catalog_function_args(sql, "ducklake_current_snapshot", "current_snapshot")?
    {
        ducklake_no_remaining_function_args("ducklake_current_snapshot", &args.args)?;
        return Ok(Some(DuckLakeUserFunctionSql::CurrentSnapshot {
            catalog_name: args.catalog_name,
        }));
    }
    if let Some(args) = ducklake_catalog_function_args(
        sql,
        "ducklake_last_committed_snapshot",
        "last_committed_snapshot",
    )? {
        ducklake_no_remaining_function_args("ducklake_last_committed_snapshot", &args.args)?;
        return Ok(Some(DuckLakeUserFunctionSql::LastCommittedSnapshot {
            catalog_name: args.catalog_name,
        }));
    }
    if let Some(args) = ducklake_catalog_function_args(sql, "ducklake_set_option", "set_option")? {
        let (key, value, schema_name, table_name) = ducklake_set_option_args(&args.args)?;
        return Ok(Some(DuckLakeUserFunctionSql::SetOption {
            catalog_name: args.catalog_name,
            key,
            value,
            schema_name,
            table_name,
        }));
    }
    if let Some(args) =
        ducklake_catalog_function_args(sql, "ducklake_set_commit_message", "set_commit_message")?
    {
        let (author, commit_message, commit_extra_info) =
            ducklake_set_commit_message_args(&args.args)?;
        return Ok(Some(DuckLakeUserFunctionSql::SetCommitMessage {
            catalog_name: args.catalog_name,
            author,
            commit_message,
            commit_extra_info,
        }));
    }
    Ok(None)
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
struct DuckLakeCatalogFunctionArgs {
    catalog_name: String,
    args: Vec<FunctionArg>,
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
struct DuckLakeTableChangeFunctionArgs {
    catalog_name: String,
    schema_name: String,
    table_name: String,
    start: SnapshotSelector,
    end: SnapshotSelector,
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_table_change_function_args(
    sql: &str,
    global_function_name: &str,
    catalog_function_name: &str,
) -> Result<Option<DuckLakeTableChangeFunctionArgs>> {
    if let Some(args) = ducklake_maintenance_function_args(sql, global_function_name)? {
        if args.len() != 5 {
            return Err(DataFusionError::Plan(format!(
                "DuckLake {global_function_name} requires catalog, schema, table, start, and end arguments"
            )));
        }
        return Ok(Some(DuckLakeTableChangeFunctionArgs {
            catalog_name: function_arg_string(
                &args[0],
                &format!("{global_function_name} catalog"),
            )?,
            schema_name: function_arg_string(&args[1], &format!("{global_function_name} schema"))?,
            table_name: function_arg_string(&args[2], &format!("{global_function_name} table"))?,
            start: function_arg_snapshot_selector(&args[3], "start_snapshot")?,
            end: function_arg_snapshot_selector(&args[4], "end_snapshot")?,
        }));
    }
    let Some((catalog_name, args)) = ducklake_qualified_function_args(sql, catalog_function_name)?
    else {
        return Ok(None);
    };
    if args.len() < 3 {
        return Err(DataFusionError::Plan(format!(
            "DuckLake {catalog_name}.{catalog_function_name} requires table, start, and end arguments"
        )));
    }
    let table_name = function_arg_string(&args[0], &format!("{catalog_function_name} table"))?;
    let start = function_arg_snapshot_selector(&args[1], "start_snapshot")?;
    let end = function_arg_snapshot_selector(&args[2], "end_snapshot")?;
    let mut schema_name = "main".to_string();
    for arg in args.iter().skip(3) {
        let Some((name, value)) = function_arg_named_expr(arg) else {
            return Err(DataFusionError::Plan(format!(
                "DuckLake {catalog_function_name} optional arguments must be named"
            )));
        };
        match name.to_ascii_lowercase().as_str() {
            "schema" | "schema_name" => schema_name = sql_expr_string(value, "schema")?,
            _ => {
                return Err(DataFusionError::Plan(format!(
                    "DuckLake {catalog_function_name} unsupported argument {name}"
                )));
            }
        }
    }
    Ok(Some(DuckLakeTableChangeFunctionArgs {
        catalog_name,
        schema_name,
        table_name,
        start,
        end,
    }))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_catalog_function_args(
    sql: &str,
    global_function_name: &str,
    catalog_function_name: &str,
) -> Result<Option<DuckLakeCatalogFunctionArgs>> {
    if let Some(args) = ducklake_maintenance_function_args(sql, global_function_name)? {
        if args.is_empty() {
            return Err(DataFusionError::Plan(format!(
                "DuckLake {global_function_name} requires a catalog argument"
            )));
        }
        let catalog_name =
            function_arg_string(&args[0], &format!("{global_function_name} catalog"))?;
        return Ok(Some(DuckLakeCatalogFunctionArgs {
            catalog_name,
            args: args.into_iter().skip(1).collect(),
        }));
    }
    if let Some((catalog_name, args)) =
        ducklake_qualified_function_args(sql, catalog_function_name)?
    {
        return Ok(Some(DuckLakeCatalogFunctionArgs { catalog_name, args }));
    }
    Ok(None)
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_qualified_function_args(
    sql: &str,
    function_name: &str,
) -> Result<Option<(String, Vec<FunctionArg>)>> {
    if let Some(result) = ducklake_qualified_call_function_args(sql, function_name)? {
        return Ok(Some(result));
    }
    let Some((catalog_name, raw_args)) =
        ducklake_qualified_from_table_function_args(sql, function_name)?
    else {
        return Ok(None);
    };
    let args = ducklake_parse_function_args(function_name, raw_args)?;
    Ok(Some((catalog_name, args)))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_qualified_call_function_args(
    sql: &str,
    function_name: &str,
) -> Result<Option<(String, Vec<FunctionArg>)>> {
    let Ok(mut statements) = Parser::parse_sql(&DuckDbDialect {}, sql) else {
        return Ok(None);
    };
    if statements.len() != 1 {
        return Ok(None);
    }
    let SQLStatement::Call(function) = statements.remove(0) else {
        return Ok(None);
    };
    let Some(parts) = object_name_ident_values(&function.name) else {
        return Ok(None);
    };
    let [catalog_name, found_function] = parts.as_slice() else {
        return Ok(None);
    };
    if !found_function.eq_ignore_ascii_case(function_name) {
        return Ok(None);
    }
    if !matches!(&function.parameters, FunctionArguments::None) {
        return Err(DataFusionError::Plan(format!(
            "DuckLake {catalog_name}.{function_name} parameters are not supported"
        )));
    }
    let FunctionArguments::List(args) = &function.args else {
        return Err(DataFusionError::Plan(format!(
            "DuckLake {catalog_name}.{function_name} requires arguments"
        )));
    };
    if !args.clauses.is_empty() || args.duplicate_treatment.is_some() {
        return Err(DataFusionError::Plan(format!(
            "DuckLake {catalog_name}.{function_name} supports only function arguments"
        )));
    }
    Ok(Some((catalog_name.clone(), args.args.clone())))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_qualified_from_table_function_args<'a>(
    sql: &'a str,
    function_name: &str,
) -> Result<Option<(String, &'a str)>> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let Some((_, args_start, args_end, catalog_name)) =
        ducklake_qualified_table_function_span_parts(trimmed, function_name)
    else {
        return Ok(None);
    };
    Ok(Some((catalog_name, &trimmed[args_start..args_end])))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_no_remaining_function_args(function_name: &str, args: &[FunctionArg]) -> Result<()> {
    if args.is_empty() {
        Ok(())
    } else {
        Err(DataFusionError::Plan(format!(
            "DuckLake {function_name} does not accept additional arguments"
        )))
    }
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
struct DuckLakeAddDataFilesArgs {
    schema_name: String,
    table_name: String,
    file_paths: Vec<String>,
    allow_missing: bool,
    ignore_extra_columns: bool,
    hive_partitioning: bool,
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_add_data_files_args(args: &[FunctionArg]) -> Result<DuckLakeAddDataFilesArgs> {
    if args.len() < 2 {
        return Err(DataFusionError::Plan(
            "DuckLake ducklake_add_data_files requires table and file arguments".into(),
        ));
    }
    let table_name = function_arg_string(&args[0], "ducklake_add_data_files table")?;
    let file_paths = vec![function_arg_string(
        &args[1],
        "ducklake_add_data_files file",
    )?];
    let mut schema_name = "main".to_string();
    let mut allow_missing = false;
    let mut ignore_extra_columns = false;
    let mut hive_partitioning = false;
    for arg in args.iter().skip(2) {
        let Some((name, value)) = function_arg_named_expr(arg) else {
            return Err(DataFusionError::Plan(
                "DuckLake ducklake_add_data_files optional arguments must be named".into(),
            ));
        };
        match name.to_ascii_lowercase().as_str() {
            "schema" | "schema_name" => schema_name = sql_expr_string(value, "schema")?,
            "allow_missing" => allow_missing = sql_expr_bool(value, "allow_missing")?,
            "ignore_extra_columns" => {
                ignore_extra_columns = sql_expr_bool(value, "ignore_extra_columns")?
            }
            "hive_partitioning" => hive_partitioning = sql_expr_bool(value, "hive_partitioning")?,
            _ => {
                return Err(DataFusionError::Plan(format!(
                    "DuckLake ducklake_add_data_files unsupported argument {name}"
                )));
            }
        }
    }
    Ok(DuckLakeAddDataFilesArgs {
        schema_name,
        table_name,
        file_paths,
        allow_missing,
        ignore_extra_columns,
        hive_partitioning,
    })
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_list_files_args(args: &[FunctionArg]) -> Result<(String, String, SnapshotSelector)> {
    if args.is_empty() {
        return Err(DataFusionError::Plan(
            "DuckLake ducklake_list_files requires a table argument".into(),
        ));
    }
    let table_name = function_arg_string(&args[0], "ducklake_list_files table")?;
    let mut schema_name = "main".to_string();
    let mut selector = SnapshotSelector::Latest;
    let mut has_snapshot_version = false;
    let mut has_snapshot_time = false;
    for arg in args.iter().skip(1) {
        let Some((name, value)) = function_arg_named_expr(arg) else {
            return Err(DataFusionError::Plan(
                "DuckLake ducklake_list_files optional arguments must be named".into(),
            ));
        };
        match name.to_ascii_lowercase().as_str() {
            "schema" | "schema_name" => schema_name = sql_expr_string(value, "schema")?,
            "snapshot_version" => {
                if has_snapshot_time {
                    return Err(DataFusionError::Plan(
                        "DuckLake ducklake_list_files accepts either snapshot_version OR snapshot_time, not both".into(),
                    ));
                }
                let version = sql_expr_nonnegative_i64_cast(value, "snapshot_version")?;
                selector = SnapshotSelector::Version(SnapshotId(version));
                has_snapshot_version = true;
            }
            "snapshot_time" => {
                if has_snapshot_version {
                    return Err(DataFusionError::Plan(
                        "DuckLake ducklake_list_files accepts either snapshot_version OR snapshot_time, not both".into(),
                    ));
                }
                selector =
                    SnapshotSelector::AsOf(sql_expr_timestamp_micros(value, "snapshot_time")?);
                has_snapshot_time = true;
            }
            _ => {
                return Err(DataFusionError::Plan(format!(
                    "DuckLake ducklake_list_files unsupported argument {name}"
                )));
            }
        }
    }
    Ok((schema_name, table_name, selector))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_set_option_args(
    args: &[FunctionArg],
) -> Result<(String, String, Option<String>, Option<String>)> {
    if args.len() < 2 {
        return Err(DataFusionError::Plan(
            "DuckLake ducklake_set_option requires option and value arguments".into(),
        ));
    }
    let key = function_arg_string(&args[0], "ducklake_set_option option")?.to_ascii_lowercase();
    let value_expr = function_arg_expr(&args[1], "ducklake_set_option value")?;
    let value = ducklake_set_option_value(&key, value_expr)?;
    let mut schema_name = None;
    let mut table_name = None;
    for arg in args.iter().skip(2) {
        let Some((name, value)) = function_arg_named_expr(arg) else {
            return Err(DataFusionError::Plan(
                "DuckLake ducklake_set_option optional arguments must be named".into(),
            ));
        };
        match name.to_ascii_lowercase().as_str() {
            "schema" | "schema_name" => schema_name = Some(sql_expr_string(value, "schema")?),
            "table" | "table_name" => table_name = Some(sql_expr_string(value, "table_name")?),
            _ => {
                return Err(DataFusionError::Plan(format!(
                    "DuckLake ducklake_set_option unsupported argument {name}"
                )));
            }
        }
    }
    Ok((key, value, schema_name, table_name))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_set_option_value(option: &str, expr: &SQLExpr) -> Result<String> {
    match option {
        "parquet_compression" => {
            let codec = sql_expr_scalar_string(expr, option)?.to_ascii_lowercase();
            match codec.as_str() {
                "uncompressed" | "snappy" | "gzip" | "zstd" | "brotli" | "lz4" | "lz4_raw" => {
                    Ok(codec)
                }
                _ => Err(DataFusionError::NotImplemented(format!(
                    "Unsupported codec {codec:?} for parquet, supported options are uncompressed, snappy, gzip, zstd, brotli, lz4, lz4_raw"
                ))),
            }
        }
        "parquet_version" => {
            let version = sql_expr_nonnegative_i64_cast(expr, option)?;
            if version != 1 && version != 2 {
                return Err(DataFusionError::NotImplemented(
                    "Only Parquet version 1 and 2 are supported".into(),
                ));
            }
            Ok(format!("V{version}"))
        }
        "parquet_compression_level" => Ok(sql_expr_nonnegative_i64_cast(expr, option)?.to_string()),
        "parquet_row_group_size" => Ok(sql_expr_positive_i64_cast(expr, option)?.to_string()),
        "parquet_row_group_size_bytes" => {
            let value = sql_expr_scalar_string(expr, option)?;
            parse_size_bytes(&value, option).map(|bytes| bytes.to_string())
        }
        "target_file_size" => {
            let value = sql_expr_scalar_string(expr, option)?;
            parse_size_bytes(&value, option).map(|bytes| bytes.to_string())
        }
        "data_inlining_row_limit" => Ok(sql_expr_nonnegative_i64_cast(expr, option)?.to_string()),
        "require_commit_message"
        | "hive_file_pattern"
        | "auto_compact"
        | "per_thread_output"
        | "write_deletion_vectors"
        | "sort_on_insert" => Ok(sql_expr_bool(expr, option)?.to_string()),
        "rewrite_delete_threshold" => {
            let threshold = sql_expr_f64_cast(expr, option)?;
            if !(0.0..=1.0).contains(&threshold) {
                return Err(DataFusionError::Plan(
                    "DuckLake rewrite_delete_threshold must be between 0 and 1".into(),
                ));
            }
            Ok(threshold.to_string())
        }
        "delete_older_than" | "expire_older_than" => sql_expr_scalar_string(expr, option),
        _ => Err(DataFusionError::NotImplemented(format!(
            "Unsupported DuckLake option {option}"
        ))),
    }
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_set_commit_message_args(
    args: &[FunctionArg],
) -> Result<(String, String, Option<String>)> {
    if args.len() < 2 {
        return Err(DataFusionError::Plan(
            "DuckLake ducklake_set_commit_message requires author and commit_message arguments"
                .into(),
        ));
    }
    let author = function_arg_string(&args[0], "ducklake_set_commit_message author")?;
    let commit_message =
        function_arg_string(&args[1], "ducklake_set_commit_message commit_message")?;
    let mut commit_extra_info = None;
    for arg in args.iter().skip(2) {
        let Some((name, value)) = function_arg_named_expr(arg) else {
            return Err(DataFusionError::Plan(
                "DuckLake ducklake_set_commit_message optional arguments must be named".into(),
            ));
        };
        match name.to_ascii_lowercase().as_str() {
            "extra_info" | "commit_extra_info" => {
                commit_extra_info = Some(sql_expr_string(value, "extra_info")?)
            }
            _ => {
                return Err(DataFusionError::Plan(format!(
                    "DuckLake ducklake_set_commit_message unsupported argument {name}"
                )));
            }
        }
    }
    Ok((author, commit_message, commit_extra_info))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_guard_remaining_user_function_sql(sql: &str) -> Result<()> {
    let function_name = "ducklake_commit";
    if ducklake_maintenance_function_args(sql, function_name)?.is_some() {
        return Err(DataFusionError::NotImplemented(format!(
            "DuckLake server-side commit helper is not implemented for {function_name}"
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
fn ducklake_merge_adjacent_sql(sql: &str) -> Result<Option<DuckLakeMaintenanceSql>> {
    let function_name = "ducklake_merge_adjacent_files";
    let Some(args) = ducklake_maintenance_function_args(sql, function_name)? else {
        return Ok(None);
    };
    if args.is_empty() {
        return Err(DataFusionError::Plan(
            "DuckLake ducklake_merge_adjacent_files requires arguments".into(),
        ));
    }
    let catalog_name = function_arg_string(&args[0], "ducklake_merge_adjacent_files catalog")?;
    let mut schema_name = None;
    let mut table_name = None;
    let mut options = MergeAdjacentOptions::default();
    let mut idx = 1;
    if idx < args.len() && matches!(args[idx], FunctionArg::Unnamed(_)) {
        table_name = Some(function_arg_string(
            &args[idx],
            "ducklake_merge_adjacent_files table",
        )?);
        idx += 1;
    }
    for arg in args.iter().skip(idx) {
        let Some((name, value)) = function_arg_named_expr(arg) else {
            return Err(DataFusionError::Plan(
                "DuckLake ducklake_merge_adjacent_files optional arguments must be named".into(),
            ));
        };
        match name.to_ascii_lowercase().as_str() {
            "schema" => schema_name = Some(sql_expr_string(value, "schema")?),
            "min_file_size" => {
                options.min_file_size_bytes =
                    Some(sql_expr_nonnegative_i64(value, "min_file_size")?);
            }
            "max_file_size" => {
                options.max_file_size_bytes =
                    Some(sql_expr_nonnegative_i64(value, "max_file_size")?);
            }
            "max_compacted_files" => {
                let value = sql_expr_positive_i64(value, "max_compacted_files")?;
                options.max_compacted_files = Some(usize::try_from(value).map_err(|_| {
                    DataFusionError::Plan(
                        "DuckLake max_compacted_files option is out of range".into(),
                    )
                })?);
            }
            _ => {
                return Err(DataFusionError::Plan(format!(
                    "DuckLake ducklake_merge_adjacent_files unsupported argument {name}"
                )));
            }
        }
    }
    options.validate()?;
    Ok(Some(DuckLakeMaintenanceSql::MergeAdjacent {
        catalog_name,
        schema_name,
        table_name,
        options,
    }))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_rewrite_data_files_sql(sql: &str) -> Result<Option<DuckLakeMaintenanceSql>> {
    let function_name = "ducklake_rewrite_data_files";
    let Some(args) = ducklake_maintenance_function_args(sql, function_name)? else {
        return Ok(None);
    };
    if args.is_empty() {
        return Err(DataFusionError::Plan(
            "DuckLake ducklake_rewrite_data_files requires arguments".into(),
        ));
    }
    let catalog_name = function_arg_string(&args[0], "ducklake_rewrite_data_files catalog")?;
    let mut schema_name = None;
    let mut table_name = None;
    let mut options = RewriteDataFilesOptions::default();
    let mut idx = 1;
    if idx < args.len() && matches!(args[idx], FunctionArg::Unnamed(_)) {
        table_name = Some(function_arg_string(
            &args[idx],
            "ducklake_rewrite_data_files table",
        )?);
        idx += 1;
    }
    for arg in args.iter().skip(idx) {
        let Some((name, value)) = function_arg_named_expr(arg) else {
            return Err(DataFusionError::Plan(
                "DuckLake ducklake_rewrite_data_files optional arguments must be named".into(),
            ));
        };
        match name.to_ascii_lowercase().as_str() {
            "schema" => schema_name = Some(sql_expr_string(value, "schema")?),
            "delete_threshold" => {
                options.delete_threshold = sql_expr_f64(value, "delete_threshold")?
            }
            _ => {
                return Err(DataFusionError::Plan(format!(
                    "DuckLake ducklake_rewrite_data_files unsupported argument {name}"
                )));
            }
        }
    }
    options.validate()?;
    Ok(Some(DuckLakeMaintenanceSql::RewriteDataFiles {
        catalog_name,
        schema_name,
        table_name,
        options,
    }))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_cleanup_old_files_sql(sql: &str) -> Result<Option<DuckLakeMaintenanceSql>> {
    let function_name = "ducklake_cleanup_old_files";
    let Some(args) = ducklake_maintenance_function_args(sql, function_name)? else {
        return Ok(None);
    };
    let (catalog_name, options) = ducklake_cleanup_options_from_args(function_name, &args)?;
    Ok(Some(DuckLakeMaintenanceSql::CleanupOldFiles {
        catalog_name,
        options,
    }))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_delete_orphaned_files_sql(sql: &str) -> Result<Option<DuckLakeMaintenanceSql>> {
    let function_name = "ducklake_delete_orphaned_files";
    let Some(args) = ducklake_maintenance_function_args(sql, function_name)? else {
        return Ok(None);
    };
    let (catalog_name, options) = ducklake_cleanup_options_from_args(function_name, &args)?;
    Ok(Some(DuckLakeMaintenanceSql::DeleteOrphanedFiles {
        catalog_name,
        options,
    }))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_cleanup_options_from_args(
    function_name: &str,
    args: &[FunctionArg],
) -> Result<(String, CleanupOldFilesOptions)> {
    if args.is_empty() {
        return Err(DataFusionError::Plan(format!(
            "DuckLake {function_name} requires arguments"
        )));
    }
    let catalog_name = function_arg_string(&args[0], &format!("{function_name} catalog"))?;
    let mut dry_run = false;
    let mut cleanup_all = false;
    let mut older_than_micros = None;
    for arg in args.iter().skip(1) {
        let Some((name, value)) = function_arg_named_expr(arg) else {
            return Err(DataFusionError::Plan(format!(
                "DuckLake {function_name} optional arguments must be named"
            )));
        };
        match name.to_ascii_lowercase().as_str() {
            "dry_run" => dry_run = sql_expr_bool(value, "dry_run")?,
            "cleanup_all" => cleanup_all = sql_expr_bool(value, "cleanup_all")?,
            "older_than" => {
                older_than_micros = Some(sql_expr_timestamp_micros(value, "older_than")?)
            }
            _ => {
                return Err(DataFusionError::Plan(format!(
                    "DuckLake {function_name} unsupported argument {name}"
                )));
            }
        }
    }
    let options = CleanupOldFilesOptions {
        dry_run,
        cleanup_all,
        older_than_micros,
    };
    Ok((catalog_name, options))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_expire_snapshots_sql(sql: &str) -> Result<Option<DuckLakeMaintenanceSql>> {
    let function_name = "ducklake_expire_snapshots";
    let Some(args) = ducklake_maintenance_function_args(sql, function_name)? else {
        return Ok(None);
    };
    if args.is_empty() {
        return Err(DataFusionError::Plan(
            "DuckLake ducklake_expire_snapshots requires arguments".into(),
        ));
    }
    let catalog_name = function_arg_string(&args[0], "ducklake_expire_snapshots catalog")?;
    let mut dry_run = false;
    let mut versions = Vec::new();
    let mut older_than_micros = None;
    for arg in args.iter().skip(1) {
        let Some((name, value)) = function_arg_named_expr(arg) else {
            return Err(DataFusionError::Plan(
                "DuckLake ducklake_expire_snapshots optional arguments must be named".into(),
            ));
        };
        match name.to_ascii_lowercase().as_str() {
            "dry_run" => dry_run = sql_expr_bool(value, "dry_run")?,
            "versions" => versions = sql_expr_snapshot_versions(value, "versions")?,
            "older_than" => {
                older_than_micros = Some(sql_expr_timestamp_micros(value, "older_than")?)
            }
            _ => {
                return Err(DataFusionError::Plan(format!(
                    "DuckLake ducklake_expire_snapshots unsupported argument {name}"
                )));
            }
        }
    }
    let options = ExpireSnapshotsOptions {
        dry_run,
        versions,
        older_than_micros,
    };
    Ok(Some(DuckLakeMaintenanceSql::ExpireSnapshots {
        catalog_name,
        options,
    }))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_maintenance_function_args(
    sql: &str,
    function_name: &str,
) -> Result<Option<Vec<FunctionArg>>> {
    if let Some(args) = ducklake_call_function_args(sql, function_name)? {
        return Ok(Some(args));
    }
    let Some(raw_args) = ducklake_from_table_function_args(sql, function_name)? else {
        return Ok(None);
    };
    ducklake_parse_function_args(function_name, raw_args).map(Some)
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_call_function_args(sql: &str, function_name: &str) -> Result<Option<Vec<FunctionArg>>> {
    let Ok(mut statements) = Parser::parse_sql(&DuckDbDialect {}, sql) else {
        return Ok(None);
    };
    if statements.len() != 1 {
        return Ok(None);
    }
    let SQLStatement::Call(function) = statements.remove(0) else {
        return Ok(None);
    };
    if !object_name_last_ident(&function.name)
        .is_some_and(|name| name.eq_ignore_ascii_case(function_name))
    {
        return Ok(None);
    }
    if !matches!(&function.parameters, FunctionArguments::None) {
        return Err(DataFusionError::Plan(format!(
            "DuckLake {function_name} parameters are not supported"
        )));
    }
    let FunctionArguments::List(args) = &function.args else {
        return Err(DataFusionError::Plan(format!(
            "DuckLake {function_name} requires arguments"
        )));
    };
    if !args.clauses.is_empty() || args.duplicate_treatment.is_some() {
        return Err(DataFusionError::Plan(format!(
            "DuckLake {function_name} supports only function arguments"
        )));
    }
    Ok(Some(args.args.clone()))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_from_table_function_args<'a>(
    sql: &'a str,
    function_name: &str,
) -> Result<Option<&'a str>> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let Some((args_start, args_end)) = ducklake_table_function_args_span(trimmed, function_name)
    else {
        return Ok(None);
    };
    Ok(Some(&trimmed[args_start..args_end]))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_maintenance_table_function_span(sql: &str) -> Option<(usize, usize)> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let global_span = [
        "ducklake_table_insertions",
        "ducklake_table_deletions",
        "ducklake_table_changes",
        "ducklake_add_data_files",
        "ducklake_snapshots",
        "ducklake_table_info",
        "ducklake_list_files",
        "ducklake_options",
        "ducklake_settings",
        "ducklake_current_snapshot",
        "ducklake_last_committed_snapshot",
        "ducklake_set_option",
        "ducklake_set_commit_message",
        "ducklake_flush_inlined_data",
        "ducklake_merge_adjacent_files",
        "ducklake_rewrite_data_files",
        "ducklake_cleanup_old_files",
        "ducklake_delete_orphaned_files",
        "ducklake_expire_snapshots",
    ]
    .into_iter()
    .find_map(|function_name| ducklake_table_function_call_span(trimmed, function_name));
    if global_span.is_some() {
        return global_span;
    }
    [
        "table_insertions",
        "table_deletions",
        "table_changes",
        "add_data_files",
        "snapshots",
        "table_info",
        "list_files",
        "options",
        "settings",
        "current_snapshot",
        "last_committed_snapshot",
        "set_option",
        "set_commit_message",
    ]
    .into_iter()
    .find_map(|function_name| ducklake_qualified_table_function_call_span(trimmed, function_name))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_table_function_call_span(
    trimmed_sql: &str,
    function_name: &str,
) -> Option<(usize, usize)> {
    let (function_pos, _args_start, args_end) =
        ducklake_table_function_span_parts(trimmed_sql, function_name)?;
    Some((function_pos, args_end + 1))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_table_function_args_span(
    trimmed_sql: &str,
    function_name: &str,
) -> Option<(usize, usize)> {
    let (_, args_start, args_end) = ducklake_table_function_span_parts(trimmed_sql, function_name)?;
    Some((args_start, args_end))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_qualified_table_function_call_span(
    trimmed_sql: &str,
    function_name: &str,
) -> Option<(usize, usize)> {
    let (function_start, _, args_end, _) =
        ducklake_qualified_table_function_span_parts(trimmed_sql, function_name)?;
    Some((function_start, args_end + 1))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_qualified_table_function_span_parts(
    trimmed_sql: &str,
    function_name: &str,
) -> Option<(usize, usize, usize, String)> {
    let lower = trimmed_sql.to_ascii_lowercase();
    let needle = format!(".{}", function_name.to_ascii_lowercase());
    let mut search_from = 0;
    while let Some(relative_dot_pos) = lower[search_from..].find(&needle) {
        let dot_pos = search_from + relative_dot_pos;
        let Some((catalog_start, catalog_name)) = sql_identifier_before_dot(trimmed_sql, dot_pos)
        else {
            search_from = dot_pos + needle.len();
            continue;
        };
        if !lower[..catalog_start].contains(" from ") {
            search_from = dot_pos + needle.len();
            continue;
        }
        let after_function = &trimmed_sql[dot_pos + needle.len()..];
        let open_rel = after_function.find('(')?;
        let args_start = dot_pos + needle.len() + open_rel + 1;
        let close_rel = find_matching_sql_paren(&trimmed_sql[args_start..])?;
        return Some((
            catalog_start,
            args_start,
            args_start + close_rel,
            catalog_name,
        ));
    }
    None
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn sql_identifier_before_dot(sql: &str, dot_pos: usize) -> Option<(usize, String)> {
    let before = &sql[..dot_pos];
    let trimmed_len = before.trim_end().len();
    if trimmed_len == 0 {
        return None;
    }
    let before = &before[..trimmed_len];
    if before.ends_with('"') {
        let content_end = before.len() - 1;
        let content_start = before[..content_end].rfind('"')? + 1;
        return Some((
            content_start - 1,
            before[content_start..content_end].replace("\"\"", "\""),
        ));
    }
    let bytes = before.as_bytes();
    let mut start = bytes.len();
    while start > 0 {
        let ch = bytes[start - 1];
        if ch.is_ascii_alphanumeric() || ch == b'_' {
            start -= 1;
        } else {
            break;
        }
    }
    if start == bytes.len() {
        return None;
    }
    Some((start, before[start..].to_string()))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_table_function_span_parts(
    trimmed_sql: &str,
    function_name: &str,
) -> Option<(usize, usize, usize)> {
    let lower = trimmed_sql.to_ascii_lowercase();
    let function_pos = lower.find(function_name)?;
    if !lower[..function_pos].contains(" from ") {
        return None;
    }
    let after_function = &trimmed_sql[function_pos + function_name.len()..];
    let open_rel = after_function.find('(')?;
    let args_start = function_pos + function_name.len() + open_rel + 1;
    let close_rel = find_matching_sql_paren(&trimmed_sql[args_start..])?;
    Some((function_pos, args_start, args_start + close_rel))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn find_matching_sql_paren(raw: &str) -> Option<usize> {
    let mut depth = 1_i32;
    let mut in_single_quote = false;
    let mut chars = raw.char_indices().peekable();
    while let Some((idx, ch)) = chars.next() {
        if in_single_quote {
            if ch == '\'' {
                if chars.peek().is_some_and(|(_, next)| *next == '\'') {
                    chars.next();
                } else {
                    in_single_quote = false;
                }
            }
            continue;
        }
        match ch {
            '\'' => in_single_quote = true,
            '(' => depth += 1,
            ')' => {
                depth -= 1;
                if depth == 0 {
                    return Some(idx);
                }
            }
            _ => {}
        }
    }
    None
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_parse_function_args(function_name: &str, raw_args: &str) -> Result<Vec<FunctionArg>> {
    let sql = format!("CALL {function_name}({raw_args})");
    let mut statements = Parser::parse_sql(&DuckDbDialect {}, &sql)?;
    let SQLStatement::Call(function) = statements.remove(0) else {
        unreachable!("constructed CALL statement should parse as CALL")
    };
    let FunctionArguments::List(args) = function.args else {
        return Err(DataFusionError::Plan(format!(
            "DuckLake {function_name} requires arguments"
        )));
    };
    if !args.clauses.is_empty() || args.duplicate_treatment.is_some() {
        return Err(DataFusionError::Plan(format!(
            "DuckLake {function_name} supports only function arguments"
        )));
    }
    Ok(args.args)
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn function_arg_string(arg: &FunctionArg, label: &str) -> Result<String> {
    let FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) = arg else {
        return Err(DataFusionError::Plan(format!(
            "DuckLake {label} argument must be positional"
        )));
    };
    sql_expr_string(expr, label)
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn function_arg_expr<'a>(arg: &'a FunctionArg, label: &str) -> Result<&'a SQLExpr> {
    let FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) = arg else {
        return Err(DataFusionError::Plan(format!(
            "DuckLake {label} argument must be positional"
        )));
    };
    Ok(expr)
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn function_arg_snapshot_selector(arg: &FunctionArg, label: &str) -> Result<SnapshotSelector> {
    let expr = function_arg_expr(arg, label)?;
    match expr {
        SQLExpr::Value(value) if matches!(&value.value, Value::Number(_, _)) => Ok(
            SnapshotSelector::Version(SnapshotId(sql_expr_i64_cast(expr, label)?)),
        ),
        SQLExpr::UnaryOp {
            op: UnaryOperator::Minus,
            ..
        } => Ok(SnapshotSelector::Version(SnapshotId(sql_expr_i64(
            expr, label,
        )?))),
        _ => Ok(SnapshotSelector::AsOf(sql_expr_timestamp_micros(
            expr, label,
        )?)),
    }
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn function_arg_named_expr(arg: &FunctionArg) -> Option<(String, &SQLExpr)> {
    match arg {
        FunctionArg::Named {
            name,
            arg: FunctionArgExpr::Expr(value),
            ..
        } => Some((name.value.clone(), value)),
        FunctionArg::ExprNamed {
            name: SQLExpr::Identifier(name),
            arg: FunctionArgExpr::Expr(value),
            ..
        } => Some((name.value.clone(), value)),
        _ => None,
    }
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn sql_expr_string(expr: &SQLExpr, label: &str) -> Result<String> {
    match expr {
        SQLExpr::Value(value) => value.clone().into_string().ok_or_else(|| {
            DataFusionError::Plan(format!(
                "DuckLake {label} argument must be a string literal"
            ))
        }),
        SQLExpr::Identifier(ident) => Ok(ident.value.clone()),
        _ => Err(DataFusionError::Plan(format!(
            "DuckLake {label} argument must be a string literal"
        ))),
    }
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn sql_expr_bool(expr: &SQLExpr, label: &str) -> Result<bool> {
    match expr {
        SQLExpr::Value(value) => match &value.value {
            Value::Boolean(value) => Ok(*value),
            Value::SingleQuotedString(value) | Value::DoubleQuotedString(value) => {
                sql_string_bool(value, label)
            }
            Value::Number(value, _) => match value.as_str() {
                "0" => Ok(false),
                "1" => Ok(true),
                _ => Err(DataFusionError::Plan(format!(
                    "DuckLake {label} argument must be boolean"
                ))),
            },
            _ => Err(DataFusionError::Plan(format!(
                "DuckLake {label} argument must be boolean"
            ))),
        },
        SQLExpr::Identifier(ident) => sql_string_bool(&ident.value, label),
        _ => Err(DataFusionError::Plan(format!(
            "DuckLake {label} argument must be boolean"
        ))),
    }
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn sql_expr_scalar_string(expr: &SQLExpr, label: &str) -> Result<String> {
    match expr {
        SQLExpr::Value(value) => {
            if let Some(value) = value.clone().into_string() {
                return Ok(value);
            }
            match &value.value {
                Value::Number(value, _) => Ok(value.to_string()),
                Value::Boolean(value) => Ok(value.to_string()),
                _ => Err(DataFusionError::Plan(format!(
                    "DuckLake {label} argument must be a scalar literal"
                ))),
            }
        }
        SQLExpr::Identifier(ident) => Ok(ident.value.clone()),
        SQLExpr::TypedString(value) => value.value.clone().into_string().ok_or_else(|| {
            DataFusionError::Plan(format!(
                "DuckLake {label} argument must be a scalar literal"
            ))
        }),
        _ => Err(DataFusionError::Plan(format!(
            "DuckLake {label} argument must be a scalar literal"
        ))),
    }
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn sql_expr_f64_cast(expr: &SQLExpr, label: &str) -> Result<f64> {
    sql_expr_scalar_string(expr, label)?
        .parse::<f64>()
        .map_err(|_| DataFusionError::Plan(format!("DuckLake {label} argument must be numeric")))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn sql_expr_nonnegative_i64_cast(expr: &SQLExpr, label: &str) -> Result<i64> {
    let value = sql_expr_i64_cast(expr, label)?;
    if value < 0 {
        return Err(DataFusionError::Plan(format!(
            "DuckLake {label} option must be non-negative"
        )));
    }
    Ok(value)
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn sql_expr_positive_i64_cast(expr: &SQLExpr, label: &str) -> Result<i64> {
    let value = sql_expr_i64_cast(expr, label)?;
    if value <= 0 {
        return Err(DataFusionError::Plan(format!(
            "DuckLake {label} option must be greater than zero"
        )));
    }
    Ok(value)
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn sql_expr_i64_cast(expr: &SQLExpr, label: &str) -> Result<i64> {
    sql_expr_scalar_string(expr, label)?
        .parse::<i64>()
        .map_err(|_| DataFusionError::Plan(format!("DuckLake {label} argument must be an integer")))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn sql_string_bool(value: &str, label: &str) -> Result<bool> {
    match value.to_ascii_lowercase().as_str() {
        "true" | "t" | "yes" | "1" => Ok(true),
        "false" | "f" | "no" | "0" => Ok(false),
        _ => Err(DataFusionError::Plan(format!(
            "DuckLake {label} argument must be boolean"
        ))),
    }
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn sql_expr_timestamp_micros(expr: &SQLExpr, label: &str) -> Result<i64> {
    match expr {
        SQLExpr::Value(value) => match &value.value {
            Value::Number(_, _) => sql_number_value_i64(&value.value, label),
            Value::SingleQuotedString(value) | Value::DoubleQuotedString(value) => {
                parse_timestamp_micros(value, label)
            }
            _ => Err(DataFusionError::Plan(format!(
                "DuckLake {label} argument must be a timestamp literal"
            ))),
        },
        SQLExpr::TypedString(value) => {
            let Some(value) = value.value.clone().into_string() else {
                return Err(DataFusionError::Plan(format!(
                    "DuckLake {label} argument must be a timestamp literal"
                )));
            };
            parse_timestamp_micros(&value, label)
        }
        _ => Err(DataFusionError::Plan(format!(
            "DuckLake {label} argument must be a timestamp literal"
        ))),
    }
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn parse_timestamp_micros(value: &str, label: &str) -> Result<i64> {
    if let Ok(value) = value.parse::<i64>() {
        return Ok(value);
    }
    if let Ok(timestamp) = DateTime::parse_from_rfc3339(value) {
        return Ok(timestamp.timestamp_micros());
    }
    for format in ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S%.f"] {
        if let Ok(timestamp) = NaiveDateTime::parse_from_str(value, format) {
            return Ok(timestamp.and_utc().timestamp_micros());
        }
    }
    if let Ok(date) = NaiveDate::parse_from_str(value, "%Y-%m-%d")
        && let Some(timestamp) = date.and_hms_opt(0, 0, 0)
    {
        return Ok(timestamp.and_utc().timestamp_micros());
    }
    Err(DataFusionError::Plan(format!(
        "DuckLake {label} argument must be a timestamp literal"
    )))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn sql_expr_snapshot_versions(expr: &SQLExpr, label: &str) -> Result<Vec<SnapshotId>> {
    let values = match expr {
        SQLExpr::Array(values) => values.elem.as_slice(),
        _ => {
            return Err(DataFusionError::Plan(format!(
                "DuckLake {label} argument must be a list of snapshot ids"
            )));
        }
    };
    values
        .iter()
        .map(|value| sql_expr_nonnegative_i64(value, label).map(SnapshotId))
        .collect()
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn sql_expr_f64(expr: &SQLExpr, label: &str) -> Result<f64> {
    let SQLExpr::Value(value) = expr else {
        return Err(DataFusionError::Plan(format!(
            "DuckLake {label} argument must be numeric"
        )));
    };
    let Value::Number(value, _) = &value.value else {
        return Err(DataFusionError::Plan(format!(
            "DuckLake {label} argument must be numeric"
        )));
    };
    value
        .to_string()
        .parse::<f64>()
        .map_err(|_| DataFusionError::Plan(format!("DuckLake {label} argument must be numeric")))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn sql_expr_nonnegative_i64(expr: &SQLExpr, label: &str) -> Result<i64> {
    let value = sql_expr_i64(expr, label)?;
    if value < 0 {
        return Err(DataFusionError::Plan(format!(
            "DuckLake {label} option must be non-negative"
        )));
    }
    Ok(value)
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn sql_expr_positive_i64(expr: &SQLExpr, label: &str) -> Result<i64> {
    let value = sql_expr_i64(expr, label)?;
    if value <= 0 {
        return Err(DataFusionError::Plan(format!(
            "DuckLake {label} option must be greater than zero"
        )));
    }
    Ok(value)
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn sql_expr_i64(expr: &SQLExpr, label: &str) -> Result<i64> {
    match expr {
        SQLExpr::Value(value) => sql_number_value_i64(&value.value, label),
        SQLExpr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => sql_number_value_i64_from_negative(expr, label),
        _ => Err(DataFusionError::Plan(format!(
            "DuckLake {label} argument must be an integer"
        ))),
    }
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn sql_number_value_i64(value: &Value, label: &str) -> Result<i64> {
    let Value::Number(value, _) = value else {
        return Err(DataFusionError::Plan(format!(
            "DuckLake {label} argument must be an integer"
        )));
    };
    value
        .to_string()
        .parse::<i64>()
        .map_err(|_| DataFusionError::Plan(format!("DuckLake {label} argument must be an integer")))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn sql_number_value_i64_from_negative(expr: &SQLExpr, label: &str) -> Result<i64> {
    let SQLExpr::Value(value) = expr else {
        return Err(DataFusionError::Plan(format!(
            "DuckLake {label} argument must be an integer"
        )));
    };
    sql_number_value_i64(&value.value, label).and_then(|value| {
        value.checked_neg().ok_or_else(|| {
            DataFusionError::Plan(format!("DuckLake {label} argument is out of range"))
        })
    })
}

#[cfg(feature = "sqlite")]
fn ducklake_transaction_command(sql: &str) -> Option<DuckLakeTransactionCommand> {
    let normalized = sql
        .trim()
        .trim_end_matches(';')
        .split_whitespace()
        .map(|part| part.to_ascii_lowercase())
        .collect::<Vec<_>>();
    match normalized.as_slice() {
        [begin] if begin == "begin" => Some(DuckLakeTransactionCommand::Begin),
        [begin, kind] if begin == "begin" && kind == "transaction" => {
            Some(DuckLakeTransactionCommand::Begin)
        }
        [start, transaction] if start == "start" && transaction == "transaction" => {
            Some(DuckLakeTransactionCommand::Begin)
        }
        [commit] if commit == "commit" => Some(DuckLakeTransactionCommand::Commit),
        [commit, kind] if commit == "commit" && kind == "transaction" => {
            Some(DuckLakeTransactionCommand::Commit)
        }
        [rollback] if rollback == "rollback" => Some(DuckLakeTransactionCommand::Rollback),
        [rollback, kind] if rollback == "rollback" && kind == "transaction" => {
            Some(DuckLakeTransactionCommand::Rollback)
        }
        _ => None,
    }
}

#[cfg(feature = "sqlite")]
async fn begin_ducklake_sqlite_transaction(ctx: &SessionContext) -> Result<()> {
    ensure_ducklake_config_options(ctx);
    if active_ducklake_sqlite_transaction(ctx)?.is_some() {
        return Err(DataFusionError::Execution(
            "DuckLake transaction is already active".into(),
        ));
    }

    set_ducklake_sqlite_transaction(ctx, Some(create_ducklake_sqlite_transaction(ctx).await?))
}

#[cfg(feature = "sqlite")]
async fn create_ducklake_sqlite_transaction(
    ctx: &SessionContext,
) -> Result<DuckLakeSqliteTransaction> {
    let (catalog_name, real_catalog_path) = sqlite_ducklake_catalog(ctx)?;
    let backend = SqliteCatalog::new(&real_catalog_path);
    let initial_snapshot = backend
        .snapshots()
        .await
        .map_err(ducklake_storage_to_df_err)?
        .into_iter()
        .map(|snapshot| snapshot.snapshot_id)
        .max_by_key(|snapshot| snapshot.0)
        .ok_or_else(|| DataFusionError::Execution("DuckLake catalog has no snapshots".into()))?;
    let metadata = backend
        .metadata()
        .await
        .map_err(ducklake_storage_to_df_err)?;
    let data_root = PathBuf::from(
        local_filesystem_path(&metadata.data_path).map_err(ducklake_storage_to_df_err)?,
    );
    let initial_files = list_regular_files(&data_root)?;
    let scratch_dir = create_transaction_scratch_dir()?;
    let shadow_catalog_path = scratch_dir.join("metadata.sqlite");
    fs::copy(&real_catalog_path, &shadow_catalog_path).map_err(DataFusionError::IoError)?;

    let tx_ctx =
        SessionContext::new_with_config(SessionConfig::new().with_information_schema(true));
    register_ducklake_config_options(&tx_ctx);
    register_ducklake_transaction_source_tables(ctx, &tx_ctx, &catalog_name).await?;
    register_ducklake_catalog(
        &tx_ctx,
        catalog_name.clone(),
        Arc::new(SqliteCatalog::new(&shadow_catalog_path)),
    )
    .await?;

    let tx_virtual_ctx =
        SessionContext::new_with_config(SessionConfig::new().with_information_schema(true));
    register_ducklake_config_options(&tx_virtual_ctx);
    register_ducklake_transaction_source_tables(ctx, &tx_virtual_ctx, &catalog_name).await?;
    register_ducklake_catalog_with_transaction_virtual_columns(
        &tx_virtual_ctx,
        catalog_name.clone(),
        Arc::new(SqliteCatalog::new(&shadow_catalog_path)),
        initial_snapshot,
    )
    .await?;

    Ok(DuckLakeSqliteTransaction {
        catalog_name,
        real_catalog_path,
        shadow_catalog_path,
        scratch_dir,
        data_root,
        initial_snapshot,
        aborted: false,
        initial_files,
        statements: Vec::new(),
        ctx: tx_ctx,
        virtual_ctx: tx_virtual_ctx,
    })
}

#[cfg(feature = "sqlite")]
async fn register_ducklake_transaction_source_tables(
    source_ctx: &SessionContext,
    transaction_ctx: &SessionContext,
    ducklake_catalog_name: &str,
) -> Result<()> {
    for catalog_name in source_ctx.catalog_names() {
        if catalog_name.eq_ignore_ascii_case(ducklake_catalog_name)
            || catalog_name.eq_ignore_ascii_case("information_schema")
        {
            continue;
        }
        let Some(catalog) = source_ctx.catalog(&catalog_name) else {
            continue;
        };
        if catalog
            .downcast_ref::<DuckLakeCatalog<SqliteCatalog>>()
            .is_some()
        {
            continue;
        }
        for schema_name in catalog.schema_names() {
            let Some(schema) = catalog.schema(&schema_name) else {
                continue;
            };
            for table_name in schema.table_names() {
                let Some(provider) = schema.table(&table_name).await? else {
                    continue;
                };
                let table_ref =
                    TableReference::full(catalog_name.clone(), schema_name.clone(), table_name);
                if transaction_ctx.table_exist(table_ref.clone())? {
                    continue;
                }
                transaction_ctx.register_table(table_ref, provider)?;
            }
        }
    }
    Ok(())
}

#[cfg(feature = "sqlite")]
async fn commit_ducklake_sqlite_transaction(ctx: &SessionContext) -> Result<()> {
    let transaction = take_ducklake_sqlite_transaction(ctx)?;
    let result = commit_ducklake_sqlite_transaction_inner(ctx, &transaction, true).await;
    let release_result = release_ducklake_sqlite_transaction_flush_claims(&transaction);
    if result.is_err() {
        let cleanup_result = cleanup_ducklake_sqlite_transaction_created_files(&transaction).await;
        let scratch_result = remove_dir_if_exists(&transaction.scratch_dir);
        cleanup_result?;
        scratch_result?;
    }
    release_result?;
    result
}

#[cfg(feature = "sqlite")]
async fn commit_ducklake_sqlite_transaction_inner(
    ctx: &SessionContext,
    transaction: &DuckLakeSqliteTransaction,
    allow_replay: bool,
) -> Result<()> {
    let shadow = SqliteCatalog::new(&transaction.shadow_catalog_path);
    let shadow_latest = latest_sqlite_snapshot(&shadow)
        .await
        .map_err(ducklake_storage_to_df_err)?;
    let real = SqliteCatalog::new(&transaction.real_catalog_path);
    let real_latest = latest_sqlite_snapshot(&real)
        .await
        .map_err(ducklake_storage_to_df_err)?;

    if shadow_latest <= transaction.initial_snapshot {
        refresh_ducklake_sqlite_transaction_catalog(ctx, transaction).await?;
        remove_dir_if_exists(&transaction.scratch_dir)?;
        return Ok(());
    }

    if real_latest != transaction.initial_snapshot {
        if !allow_replay {
            refresh_ducklake_sqlite_transaction_catalog(ctx, transaction).await?;
            return Err(ducklake_storage_to_df_err(StorageError::conflict(
                "transaction",
                transaction.initial_snapshot,
                real_latest.0,
            )));
        }
        return replay_ducklake_sqlite_transaction_from_latest(ctx, transaction, real_latest).await;
    }

    let cleanup_files = shadow
        .squash_transaction_snapshots(transaction.initial_snapshot)
        .await
        .map_err(ducklake_storage_to_df_err)?;
    cleanup_transaction_catalog_files(&transaction.data_root, &cleanup_files)?;
    fs::copy(
        &transaction.shadow_catalog_path,
        &transaction.real_catalog_path,
    )
    .map_err(DataFusionError::IoError)?;
    refresh_ducklake_sqlite_transaction_catalog(ctx, transaction).await?;
    remove_dir_if_exists(&transaction.scratch_dir)?;
    Ok(())
}

#[cfg(feature = "sqlite")]
async fn replay_ducklake_sqlite_transaction_from_latest(
    ctx: &SessionContext,
    transaction: &DuckLakeSqliteTransaction,
    real_latest: SnapshotId,
) -> Result<()> {
    if transaction.statements.is_empty() {
        refresh_ducklake_sqlite_transaction_catalog(ctx, transaction).await?;
        remove_dir_if_exists(&transaction.scratch_dir)?;
        return Ok(());
    }

    if transaction
        .statements
        .iter()
        .any(|sql| !ducklake_transaction_statement_can_replay(sql))
    {
        cleanup_ducklake_sqlite_transaction_created_files(transaction).await?;
        remove_dir_if_exists(&transaction.scratch_dir)?;
        refresh_ducklake_sqlite_transaction_catalog(ctx, transaction).await?;
        return Err(ducklake_storage_to_df_err(StorageError::conflict(
            "transaction",
            transaction.initial_snapshot,
            real_latest.0,
        )));
    }

    cleanup_ducklake_sqlite_transaction_created_files(transaction).await?;
    remove_dir_if_exists(&transaction.scratch_dir)?;

    let retry = create_ducklake_sqlite_transaction(ctx).await?;
    for sql in &transaction.statements {
        let result = async {
            ducklake_sql_without_transaction(&retry.ctx, sql)
                .await?
                .collect()
                .await
        }
        .await;
        if let Err(err) = result {
            cleanup_ducklake_sqlite_transaction_created_files(&retry).await?;
            remove_dir_if_exists(&retry.scratch_dir)?;
            refresh_ducklake_sqlite_transaction_catalog(ctx, &retry).await?;
            let found = latest_sqlite_snapshot(&SqliteCatalog::new(&retry.real_catalog_path))
                .await
                .map(|snapshot| snapshot.0)
                .unwrap_or(real_latest.0);
            let _ = err;
            return Err(ducklake_storage_to_df_err(StorageError::conflict(
                "transaction",
                transaction.initial_snapshot,
                found,
            )));
        }
    }

    Box::pin(commit_ducklake_sqlite_transaction_inner(ctx, &retry, false)).await
}

#[cfg(feature = "sqlite")]
fn ducklake_transaction_statement_can_replay(sql: &str) -> bool {
    let Ok(mut statements) = Parser::parse_sql(&DuckDbDialect {}, sql) else {
        return false;
    };
    if statements.len() != 1 {
        return false;
    }
    matches!(
        statements.remove(0),
        SQLStatement::CreateTable(_) | SQLStatement::CreateView(_) | SQLStatement::Insert(_)
    )
}

#[cfg(feature = "sqlite")]
async fn latest_sqlite_snapshot(catalog: &SqliteCatalog) -> ducklake_storage::Result<SnapshotId> {
    catalog
        .snapshots()
        .await?
        .into_iter()
        .map(|snapshot| snapshot.snapshot_id)
        .max_by_key(|snapshot| snapshot.0)
        .ok_or_else(|| StorageError::Backend("DuckLake catalog has no snapshots".into()))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
async fn ducklake_user_function_dataframe_for_sql(
    ctx: &SessionContext,
    sql: &str,
) -> Result<Option<DataFrame>> {
    let Some(function) = ducklake_user_function_sql(sql)? else {
        return Ok(None);
    };
    let refresh_after_execute = matches!(
        function,
        DuckLakeUserFunctionSql::AddDataFiles { .. } | DuckLakeUserFunctionSql::SetOption { .. }
    );
    let registered = registered_ducklake_catalog_by_name(ctx, function.catalog_name())?;
    if function.is_mutating() {
        registered.ensure_mutable(function.function_name())?;
    }
    let dataframe =
        execute_ducklake_user_function(ctx, Arc::clone(&registered.backend), function).await?;
    if refresh_after_execute {
        refresh_registered_ducklake_catalogs(ctx).await?;
    }
    ducklake_apply_maintenance_outer_query(ctx, sql, dataframe)
        .await
        .map(Some)
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
async fn execute_ducklake_user_function(
    ctx: &SessionContext,
    backend: Arc<dyn CatalogBackend>,
    function: DuckLakeUserFunctionSql,
) -> Result<DataFrame> {
    match function {
        DuckLakeUserFunctionSql::TableInsertions {
            schema_name,
            table_name,
            start,
            end,
            ..
        } => {
            ducklake_table_change_feed_dataframe(
                ctx,
                backend,
                DuckLakeChangeFeedKind::Insertions,
                &schema_name,
                &table_name,
                start,
                end,
            )
            .await
        }
        DuckLakeUserFunctionSql::TableDeletions {
            schema_name,
            table_name,
            start,
            end,
            ..
        } => {
            ducklake_table_change_feed_dataframe(
                ctx,
                backend,
                DuckLakeChangeFeedKind::Deletions,
                &schema_name,
                &table_name,
                start,
                end,
            )
            .await
        }
        DuckLakeUserFunctionSql::TableChanges {
            schema_name,
            table_name,
            start,
            end,
            ..
        } => {
            ducklake_table_change_feed_dataframe(
                ctx,
                backend,
                DuckLakeChangeFeedKind::Changes,
                &schema_name,
                &table_name,
                start,
                end,
            )
            .await
        }
        DuckLakeUserFunctionSql::AddDataFiles {
            schema_name,
            table_name,
            file_paths,
            allow_missing,
            ignore_extra_columns,
            hive_partitioning,
            ..
        } => {
            let filenames = ducklake_add_data_files(
                backend.as_ref(),
                &schema_name,
                &table_name,
                file_paths,
                allow_missing,
                ignore_extra_columns,
                hive_partitioning,
            )
            .await?;
            ducklake_add_data_files_result_dataframe(ctx, filenames)
        }
        DuckLakeUserFunctionSql::Snapshots { .. } => {
            let snapshots = list_snapshots(backend.as_ref())
                .await
                .map_err(ducklake_storage_to_df_err)?;
            ducklake_listed_snapshots_dataframe(ctx, snapshots)
        }
        DuckLakeUserFunctionSql::TableInfo { .. } => {
            let tables = list_table_info(backend.as_ref(), SnapshotSelector::Latest)
                .await
                .map_err(ducklake_storage_to_df_err)?;
            ducklake_table_info_dataframe(ctx, tables)
        }
        DuckLakeUserFunctionSql::ListFiles {
            schema_name,
            table_name,
            selector,
            ..
        } => {
            let files = list_table_files(backend.as_ref(), &schema_name, &table_name, selector)
                .await
                .map_err(ducklake_storage_to_df_err)?;
            ducklake_list_files_dataframe(ctx, files)
        }
        DuckLakeUserFunctionSql::Options { .. } => {
            let options = list_options(backend.as_ref(), SnapshotSelector::Latest)
                .await
                .map_err(ducklake_storage_to_df_err)?;
            ducklake_options_dataframe(ctx, options)
        }
        DuckLakeUserFunctionSql::Settings { .. } => {
            let settings = catalog_settings(backend.as_ref())
                .await
                .map_err(ducklake_storage_to_df_err)?;
            ducklake_settings_dataframe(ctx, settings)
        }
        DuckLakeUserFunctionSql::CurrentSnapshot { .. }
        | DuckLakeUserFunctionSql::LastCommittedSnapshot { .. } => {
            let snapshot = current_snapshot_id(backend.as_ref())
                .await
                .map_err(ducklake_storage_to_df_err)?;
            ducklake_snapshot_id_dataframe(ctx, snapshot.0)
        }
        DuckLakeUserFunctionSql::SetOption {
            key,
            value,
            schema_name,
            table_name,
            ..
        } => {
            let scope = ducklake_metadata_option_scope(
                backend.as_ref(),
                schema_name.as_deref(),
                table_name.as_deref(),
            )
            .await?;
            backend
                .set_metadata_option(key, value, scope)
                .await
                .map_err(ducklake_storage_to_df_err)?;
            ducklake_success_dataframe(ctx)
        }
        DuckLakeUserFunctionSql::SetCommitMessage {
            catalog_name,
            author,
            commit_message,
            commit_extra_info,
        } => {
            set_ducklake_pending_commit_info(
                ctx,
                DuckLakePendingCommitInfo {
                    catalog_name,
                    author,
                    commit_message,
                    commit_extra_info,
                },
            )?;
            ducklake_success_dataframe(ctx)
        }
    }
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
async fn ducklake_add_data_files(
    backend: &(dyn CatalogBackend + '_),
    schema_name: &str,
    table_name: &str,
    file_paths: Vec<String>,
    allow_missing: bool,
    ignore_extra_columns: bool,
    hive_partitioning: bool,
) -> Result<Vec<String>> {
    if file_paths.len() != 1 {
        return Err(DataFusionError::NotImplemented(
            "ducklake_add_data_files currently supports exactly one local Parquet file path".into(),
        ));
    }
    if hive_partitioning {
        return Err(DataFusionError::NotImplemented(
            "ducklake_add_data_files does not yet support Hive partition discovery".into(),
        ));
    }

    let plan = plan_table_scan(backend, schema_name, table_name, SnapshotSelector::Latest)
        .await
        .map_err(ducklake_storage_to_df_err)?;
    let partition_info = match backend
        .partition_info_at(plan.table.table_id, plan.snapshot)
        .await
    {
        Ok(partition_info) => partition_info,
        Err(err) if ducklake_missing_optional_partition_table(&err) => Vec::new(),
        Err(err) => return Err(ducklake_storage_to_df_err(err)),
    };
    if !partition_info.is_empty() {
        return Err(DataFusionError::NotImplemented(
            "ducklake_add_data_files does not yet support partitioned DuckLake tables".into(),
        ));
    }

    let snapshots = backend
        .snapshots()
        .await
        .map_err(ducklake_storage_to_df_err)?;
    let latest = snapshots
        .iter()
        .max_by_key(|snapshot| snapshot.snapshot_id.0)
        .ok_or_else(|| DataFusionError::Execution("DuckLake catalog has no snapshots".into()))?;
    if latest.snapshot_id != plan.snapshot {
        return Err(DataFusionError::Execution(format!(
            "DuckLake add-data-files resolved snapshot {}, but latest snapshot is {}",
            plan.snapshot.0, latest.snapshot_id.0
        )));
    }

    let raw_path = file_paths.into_iter().next().expect("checked length");
    if ducklake_add_data_files_path_looks_like_glob(&raw_path) {
        return Err(DataFusionError::NotImplemented(
            "ducklake_add_data_files does not yet support glob expansion".into(),
        ));
    }
    let local_path =
        ducklake_storage::local_filesystem_path(&raw_path).map_err(ducklake_storage_to_df_err)?;
    let canonical_path = std::fs::canonicalize(&local_path).map_err(DataFusionError::IoError)?;
    let stored_path = canonical_path.to_string_lossy().into_owned();
    let parquet_bytes = std::fs::read(&canonical_path).map_err(DataFusionError::IoError)?;
    let file_size_bytes = i64::try_from(parquet_bytes.len())
        .map_err(|_| DataFusionError::Execution("Parquet file size is out of range".into()))?;
    let footer_size = ducklake_add_data_files_parquet_footer_size_bytes(&parquet_bytes)?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(parquet_bytes))
        .map_err(|err| DataFusionError::External(Box::new(err)))?;
    let record_count = builder.metadata().file_metadata().num_rows();
    // DuckLake 1.1 catalogs record how many row groups the file has.
    let records_row_group_count = backend
        .metadata()
        .await
        .map_err(ducklake_storage_to_df_err)?
        .format_version()
        .is_ok_and(|version| version.supports_v1_1_metadata());
    let row_group_count = records_row_group_count
        .then(|| i64::try_from(builder.metadata().num_row_groups()))
        .transpose()
        .map_err(|_| DataFusionError::Execution("Parquet row group count is out of range".into()))?;
    ducklake_validate_added_parquet_schema(
        &plan.schema,
        builder.schema().as_ref(),
        allow_missing,
        ignore_extra_columns,
    )?;

    let file = AppendFile {
        table_id: plan.table.table_id,
        expected_snapshot: plan.snapshot,
        data_file_id: DataFileId(latest.next_file_id),
        begin_snapshot: None,
        path: stored_path.clone(),
        path_is_relative: false,
        record_count,
        file_size_bytes,
        footer_size: Some(footer_size),
        row_id_start: None,
        explicit_row_ids: false,
        column_stats: Vec::new(),
        variant_stats: Vec::new(),
        partition_id: None,
        partition_values: Vec::new(),
        encryption_key: None,
        mapping_id: None,
        partial_max: None,
        row_group_count,
    };
    backend
        .commit_append_files(vec![file])
        .await
        .map_err(ducklake_storage_to_df_err)?;
    Ok(vec![stored_path])
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_add_data_files_path_looks_like_glob(path: &str) -> bool {
    path.contains('*') || path.contains('?') || path.contains('[')
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_missing_optional_partition_table(err: &ducklake_storage::StorageError) -> bool {
    let lower = err.to_string().to_ascii_lowercase();
    lower.contains("ducklake_partition_info")
        && (lower.contains("no such table") || lower.contains("does not exist"))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_add_data_files_parquet_footer_size_bytes(bytes: &[u8]) -> Result<i64> {
    if bytes.len() < 8 || &bytes[bytes.len() - 4..] != b"PAR1" {
        return Err(DataFusionError::Plan(
            "DuckLake ducklake_add_data_files requires a valid Parquet file".into(),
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
            "DuckLake ducklake_add_data_files Parquet footer exceeds file size".into(),
        ));
    }
    i64::try_from(footer_size)
        .map_err(|_| DataFusionError::Execution("Parquet footer size overflow".into()))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_validate_added_parquet_schema(
    table_schema: &TableSchema,
    parquet_schema: &Schema,
    allow_missing: bool,
    ignore_extra_columns: bool,
) -> Result<()> {
    let mut parquet_fields = BTreeMap::new();
    for field in parquet_schema.fields() {
        let key = field.name().to_ascii_lowercase();
        if parquet_fields.insert(key.clone(), field).is_some() {
            return Err(DataFusionError::Plan(format!(
                "DuckLake ducklake_add_data_files found duplicate Parquet column name {key:?}"
            )));
        }
    }

    let mut matched = HashSet::new();
    for table_field in &table_schema.columns {
        ducklake_validate_added_parquet_field(
            table_field,
            &parquet_fields,
            &mut matched,
            allow_missing,
        )?;
    }

    if !ignore_extra_columns {
        let extras = parquet_fields
            .keys()
            .filter(|name| !matched.contains(*name))
            .cloned()
            .collect::<Vec<_>>();
        if !extras.is_empty() {
            return Err(DataFusionError::Plan(format!(
                "DuckLake ducklake_add_data_files found extra Parquet columns: {}",
                extras.join(", ")
            )));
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
fn ducklake_validate_added_parquet_field(
    table_field: &SchemaField,
    parquet_fields: &BTreeMap<String, &datafusion::arrow::datatypes::FieldRef>,
    matched: &mut HashSet<String>,
    allow_missing: bool,
) -> Result<()> {
    if !table_field.children.is_empty() {
        return Err(DataFusionError::NotImplemented(
            "ducklake_add_data_files does not yet support nested column mapping".into(),
        ));
    }
    let key = table_field.name.to_ascii_lowercase();
    let Some(parquet_field) = parquet_fields.get(&key) else {
        if allow_missing {
            return Err(DataFusionError::NotImplemented(
                "ducklake_add_data_files does not yet support materializing defaults for missing columns".into(),
            ));
        }
        return Err(DataFusionError::Plan(format!(
            "DuckLake ducklake_add_data_files missing required Parquet column {}",
            table_field.name
        )));
    };
    let parquet_type = ducklake_type_from_arrow_data_type(parquet_field.data_type())?;
    if !ducklake_add_data_files_type_compatible(&table_field.ducklake_type, &parquet_type) {
        return Err(DataFusionError::Plan(format!(
            "DuckLake ducklake_add_data_files cannot read Parquet column {} of type {} as DuckLake type {}",
            table_field.name,
            parquet_type.canonical_name(),
            table_field.ducklake_type.canonical_name()
        )));
    }
    matched.insert(key);
    Ok(())
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_add_data_files_type_compatible(
    table_type: &DuckLakeType,
    parquet_type: &DuckLakeType,
) -> bool {
    table_type == parquet_type
        || matches!(
            (table_type, parquet_type),
            (DuckLakeType::Timestamp, DuckLakeType::TimestampUs)
                | (DuckLakeType::TimestampUs, DuckLakeType::Timestamp)
                | (DuckLakeType::TimestampTz, DuckLakeType::TimestampTzNs)
                | (DuckLakeType::TimestampTzNs, DuckLakeType::TimestampTz)
        )
        || table_type.is_valid_file_read_cast_from(parquet_type)
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_type_from_arrow_data_type(data_type: &DataType) -> Result<DuckLakeType> {
    match data_type {
        DataType::Boolean => Ok(DuckLakeType::Boolean),
        DataType::Int8 => Ok(DuckLakeType::Int8),
        DataType::Int16 => Ok(DuckLakeType::Int16),
        DataType::Int32 => Ok(DuckLakeType::Int32),
        DataType::Int64 => Ok(DuckLakeType::Int64),
        DataType::UInt8 => Ok(DuckLakeType::UInt8),
        DataType::UInt16 => Ok(DuckLakeType::UInt16),
        DataType::UInt32 => Ok(DuckLakeType::UInt32),
        DataType::UInt64 => Ok(DuckLakeType::UInt64),
        DataType::Float32 => Ok(DuckLakeType::Float32),
        DataType::Float64 => Ok(DuckLakeType::Float64),
        DataType::Decimal128(width, scale) | DataType::Decimal256(width, scale) => {
            let scale = u8::try_from(*scale).map_err(|_| {
                DataFusionError::Plan(format!("DuckLake decimal scale {scale} is out of range"))
            })?;
            Ok(DuckLakeType::Decimal {
                width: *width,
                scale,
            })
        }
        DataType::Date32 => Ok(DuckLakeType::Date),
        DataType::Time64(TimeUnit::Microsecond) => Ok(DuckLakeType::Time),
        DataType::Time64(TimeUnit::Nanosecond) => Ok(DuckLakeType::TimeNs),
        DataType::Timestamp(TimeUnit::Second, None) => Ok(DuckLakeType::TimestampS),
        DataType::Timestamp(TimeUnit::Millisecond, None) => Ok(DuckLakeType::TimestampMs),
        DataType::Timestamp(TimeUnit::Microsecond, None) => Ok(DuckLakeType::Timestamp),
        DataType::Timestamp(TimeUnit::Nanosecond, None) => Ok(DuckLakeType::TimestampNs),
        DataType::Timestamp(TimeUnit::Nanosecond, Some(_)) => Ok(DuckLakeType::TimestampTzNs),
        DataType::Timestamp(_, Some(_)) => Ok(DuckLakeType::TimestampTz),
        DataType::Null => Ok(DuckLakeType::Null),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Ok(DuckLakeType::Varchar),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => Ok(DuckLakeType::Blob),
        DataType::FixedSizeBinary(16) => Ok(DuckLakeType::Uuid),
        other => Err(DataFusionError::NotImplemented(format!(
            "ducklake_add_data_files does not yet support Parquet column type {other}"
        ))),
    }
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DuckLakeChangeFeedKind {
    Insertions,
    Deletions,
    Changes,
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
async fn ducklake_table_change_feed_dataframe(
    ctx: &SessionContext,
    backend: Arc<dyn CatalogBackend>,
    kind: DuckLakeChangeFeedKind,
    schema_name: &str,
    table_name: &str,
    start: SnapshotSelector,
    end: SnapshotSelector,
) -> Result<DataFrame> {
    let snapshots = backend
        .snapshots()
        .await
        .map_err(ducklake_storage_to_df_err)?;
    let start = ducklake_change_feed_start_snapshot(&snapshots, start)?;
    let end = resolve_snapshot(&snapshots, end)
        .map_err(|err| ducklake_storage_to_df_err(ducklake_storage::StorageError::Catalog(err)))?;

    let scratch = SessionContext::new_with_config_rt(
        SessionConfig::new().with_information_schema(true),
        ctx.state().runtime_env().clone(),
    );
    register_ducklake_config_options(&scratch);

    let schema_table = ducklake_register_change_feed_table(
        &scratch,
        Arc::clone(&backend),
        schema_name,
        table_name,
        end,
    )
    .await?;
    let result_schema = ducklake_change_feed_schema(Arc::clone(&schema_table.schema), kind);
    if end.0 <= start.0 {
        return ducklake_empty_schema_dataframe(ctx, result_schema);
    }

    let mut snapshot_ids = snapshots
        .iter()
        .map(|snapshot| snapshot.snapshot_id)
        .filter(|snapshot| snapshot.0 > start.0 && snapshot.0 <= end.0)
        .collect::<Vec<_>>();
    snapshot_ids.sort_by_key(|snapshot| snapshot.0);
    let table_columns = ducklake_change_feed_table_columns(Arc::clone(&schema_table.schema));
    let mut batches = Vec::new();
    let mut previous_snapshot = snapshots
        .iter()
        .map(|snapshot| snapshot.snapshot_id)
        .filter(|snapshot| snapshot.0 <= start.0)
        .max_by_key(|snapshot| snapshot.0);

    for snapshot in snapshot_ids {
        let Some(current_table) = ducklake_try_register_change_feed_table(
            &scratch,
            Arc::clone(&backend),
            schema_name,
            table_name,
            snapshot,
        )
        .await?
        else {
            continue;
        };
        let current_name = current_table.name;

        let insertion_sql =
            ducklake_change_feed_insertions_sql(&current_name, snapshot, &table_columns);
        if kind == DuckLakeChangeFeedKind::Insertions {
            batches.extend(scratch.sql(&insertion_sql).await?.collect().await?);
        }

        if let Some(previous) = previous_snapshot {
            let Some(previous_table) = ducklake_try_register_change_feed_table(
                &scratch,
                Arc::clone(&backend),
                schema_name,
                table_name,
                previous,
            )
            .await?
            else {
                previous_snapshot = Some(snapshot);
                continue;
            };
            let deletion_sql = ducklake_change_feed_deletions_sql(
                &previous_table.name,
                &current_name,
                snapshot,
                &table_columns,
            );
            match kind {
                DuckLakeChangeFeedKind::Deletions => {
                    batches.extend(scratch.sql(&deletion_sql).await?.collect().await?);
                }
                DuckLakeChangeFeedKind::Changes => {
                    let changes_sql = ducklake_change_feed_changes_sql(
                        &insertion_sql,
                        &deletion_sql,
                        &table_columns,
                    );
                    batches.extend(scratch.sql(&changes_sql).await?.collect().await?);
                }
                DuckLakeChangeFeedKind::Insertions => {}
            }
        } else if kind == DuckLakeChangeFeedKind::Changes {
            let initial_insert_sql =
                ducklake_change_feed_initial_insert_changes_sql(&insertion_sql, &table_columns);
            batches.extend(scratch.sql(&initial_insert_sql).await?.collect().await?);
        }
        previous_snapshot = Some(snapshot);
    }

    if batches.is_empty() {
        return ducklake_empty_schema_dataframe(ctx, result_schema);
    }
    ctx.read_batches(batches)
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
struct DuckLakeChangeFeedTable {
    name: String,
    schema: Arc<Schema>,
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
async fn ducklake_register_change_feed_table(
    ctx: &SessionContext,
    backend: Arc<dyn CatalogBackend>,
    schema_name: &str,
    table_name: &str,
    snapshot: SnapshotId,
) -> Result<DuckLakeChangeFeedTable> {
    let table = DuckLakeTable::<dyn CatalogBackend>::try_new_with_virtual_columns(
        backend,
        schema_name,
        table_name,
        Some(SnapshotSelector::Version(snapshot)),
    )
    .await?;
    let schema = table.schema();
    let name = ducklake_maintenance_temp_table_name()?;
    ctx.register_table(&name, Arc::new(table))?;
    Ok(DuckLakeChangeFeedTable { name, schema })
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
async fn ducklake_try_register_change_feed_table(
    ctx: &SessionContext,
    backend: Arc<dyn CatalogBackend>,
    schema_name: &str,
    table_name: &str,
    snapshot: SnapshotId,
) -> Result<Option<DuckLakeChangeFeedTable>> {
    match ducklake_register_change_feed_table(ctx, backend, schema_name, table_name, snapshot).await
    {
        Ok(table) => Ok(Some(table)),
        Err(err) if ducklake_change_feed_table_not_found(&err, table_name) => Ok(None),
        Err(err) => Err(err),
    }
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_change_feed_table_not_found(err: &DataFusionError, table_name: &str) -> bool {
    let message = err.to_string();
    message.contains("not found") && message.contains(table_name)
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_change_feed_start_snapshot(
    snapshots: &[ducklake_catalog::Snapshot],
    selector: SnapshotSelector,
) -> Result<SnapshotId> {
    match selector {
        SnapshotSelector::Version(snapshot) if snapshot.0 <= 0 => Ok(snapshot),
        selector => resolve_snapshot(snapshots, selector).map_err(|err| {
            ducklake_storage_to_df_err(ducklake_storage::StorageError::Catalog(err))
        }),
    }
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_change_feed_schema(
    table_schema: Arc<Schema>,
    kind: DuckLakeChangeFeedKind,
) -> Arc<Schema> {
    let mut fields = vec![
        Arc::new(Field::new("snapshot_id", DataType::Int64, false)),
        Arc::new(Field::new("rowid", DataType::Int64, true)),
    ];
    if kind == DuckLakeChangeFeedKind::Changes {
        fields.push(Arc::new(Field::new("change_type", DataType::Utf8, false)));
    }
    fields.extend(
        table_schema
            .fields()
            .iter()
            .filter(|field| !ducklake_is_virtual_column(field.name()))
            .cloned(),
    );
    Arc::new(Schema::new(fields))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_change_feed_table_columns(table_schema: Arc<Schema>) -> Vec<String> {
    table_schema
        .fields()
        .iter()
        .filter(|field| !ducklake_is_virtual_column(field.name()))
        .map(|field| field.name().clone())
        .collect()
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_is_virtual_column(name: &str) -> bool {
    VIRTUAL_COLUMN_NAMES
        .iter()
        .any(|virtual_name| name.eq_ignore_ascii_case(virtual_name))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_change_feed_insertions_sql(
    current_table: &str,
    snapshot: SnapshotId,
    columns: &[String],
) -> String {
    let projected_columns = columns
        .iter()
        .map(|column| {
            format!(
                "c.{} AS {}",
                quote_sql_identifier(column),
                quote_sql_identifier(column)
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "SELECT CAST({} AS BIGINT) AS snapshot_id, c.rowid AS rowid{}{} \
         FROM {} c WHERE c.snapshot_id = {}",
        snapshot.0,
        if projected_columns.is_empty() {
            ""
        } else {
            ", "
        },
        projected_columns,
        quote_sql_identifier(current_table),
        snapshot.0
    )
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_change_feed_deletions_sql(
    previous_table: &str,
    current_table: &str,
    snapshot: SnapshotId,
    columns: &[String],
) -> String {
    let projected_columns = columns
        .iter()
        .map(|column| {
            format!(
                "p.{} AS {}",
                quote_sql_identifier(column),
                quote_sql_identifier(column)
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "SELECT CAST({} AS BIGINT) AS snapshot_id, p.rowid AS rowid{}{} \
         FROM {} p LEFT JOIN {} c ON p.rowid = c.rowid \
         WHERE c.rowid IS NULL OR c.snapshot_id = {}",
        snapshot.0,
        if projected_columns.is_empty() {
            ""
        } else {
            ", "
        },
        projected_columns,
        quote_sql_identifier(previous_table),
        quote_sql_identifier(current_table),
        snapshot.0
    )
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_change_feed_changes_sql(
    insertion_sql: &str,
    deletion_sql: &str,
    columns: &[String],
) -> String {
    let insertion_columns = columns
        .iter()
        .map(|column| format!("i.{}", quote_sql_identifier(column)))
        .collect::<Vec<_>>()
        .join(", ");
    let deletion_columns = columns
        .iter()
        .map(|column| format!("d.{}", quote_sql_identifier(column)))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "WITH i AS ({insertion_sql}), d AS ({deletion_sql}) \
         SELECT i.snapshot_id, i.rowid, \
                CASE WHEN d.rowid IS NOT NULL THEN 'update_postimage' ELSE 'insert' END AS change_type{}{} \
         FROM i LEFT JOIN d ON i.snapshot_id = d.snapshot_id AND i.rowid = d.rowid \
         UNION ALL \
         SELECT d.snapshot_id, d.rowid, \
                CASE WHEN i.rowid IS NOT NULL THEN 'update_preimage' ELSE 'delete' END AS change_type{}{} \
         FROM d LEFT JOIN i ON d.snapshot_id = i.snapshot_id AND d.rowid = i.rowid",
        if insertion_columns.is_empty() {
            ""
        } else {
            ", "
        },
        insertion_columns,
        if deletion_columns.is_empty() {
            ""
        } else {
            ", "
        },
        deletion_columns,
    )
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_change_feed_initial_insert_changes_sql(
    insertion_sql: &str,
    columns: &[String],
) -> String {
    let insertion_columns = columns
        .iter()
        .map(|column| format!("i.{}", quote_sql_identifier(column)))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "WITH i AS ({insertion_sql}) \
         SELECT i.snapshot_id, i.rowid, 'insert' AS change_type{}{} FROM i",
        if insertion_columns.is_empty() {
            ""
        } else {
            ", "
        },
        insertion_columns,
    )
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_empty_schema_dataframe(ctx: &SessionContext, schema: Arc<Schema>) -> Result<DataFrame> {
    ctx.read_batches(vec![RecordBatch::new_empty(schema)])
}
